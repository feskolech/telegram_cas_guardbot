import os
import tempfile
import unittest
from types import SimpleNamespace

from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import BanChatMember

from app import handlers
from app.cas import CASClient, CASAuthError, CASDisabled, CASCircuitOpen, CASUnavailable
from app.db import DB, MODE_NOTIFY, MODE_QUICKBAN
from app.handlers import (
    SlidingWindowLimiter,
    act_on_spammer,
    check_user,
    handle_sender_chat,
)
from app.health import SourceHealth, format_status_line
from app.texts import msg_banned, msg_notify, msg_channel_banned


class FakeResponse:
    def __init__(self, status: int, payload, headers=None):
        self.status = status
        self.payload = payload
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self, content_type=None):
        return self.payload

    async def text(self):
        return str(self.payload)


class FakeSession:
    """Returns the given responses in order; the last one repeats."""

    def __init__(self, *responses: FakeResponse):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, timeout=None, params=None, headers=None, allow_redirects=True):
        self.calls.append({"url": url, "params": params, "headers": headers, "allow_redirects": allow_redirects})
        return self.responses[min(len(self.calls) - 1, len(self.responses) - 1)]


class FakeClock:
    def __init__(self, now: float = 1_800_000_000):
        self.now = now

    def __call__(self):
        return self.now


class TempDBMixin:
    async def asyncSetUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix=".sqlite3")
        os.close(fd)
        self.db = DB(self.db_path)
        await self.db.open()

    async def asyncTearDown(self):
        await self.db.close()
        for suffix in ("", "-wal", "-shm"):
            if os.path.exists(self.db_path + suffix):
                os.remove(self.db_path + suffix)


class CASClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_sends_api_key_as_bearer_header(self):
        session = FakeSession(FakeResponse(200, {"ok": True, "result": {"offenses": 1}}))
        client = CASClient(session, api_key="secret-key")

        self.assertTrue(await client.is_banned(42))
        call = session.calls[0]
        self.assertEqual(call["headers"], {"Authorization": "Bearer secret-key", "Connection": "close"})
        self.assertEqual(call["params"], {"user_id": "42"})
        self.assertNotIn("secret-key", call["url"])

    async def test_record_not_found_is_clear(self):
        session = FakeSession(FakeResponse(200, {"ok": False, "description": "Record not found."}))
        client = CASClient(session, api_key="k")

        self.assertFalse(await client.is_banned(1))

    async def test_missing_key_is_disabled_without_network(self):
        session = FakeSession(FakeResponse(200, {}))
        client = CASClient(session, api_key="")

        with self.assertRaises(CASDisabled):
            await client.is_banned(1)
        self.assertEqual(session.calls, [])

    async def test_auth_error_opens_long_cooldown(self):
        session = FakeSession(FakeResponse(401, {"ok": False, "error_code": 401}))
        client = CASClient(session, api_key="bad", cooldown_seconds=60)

        with self.assertRaises(CASAuthError):
            await client.is_banned(1)
        with self.assertRaises(CASCircuitOpen):
            await client.is_banned(1)
        self.assertEqual(len(session.calls), 1)


REDIRECT = FakeResponse(302, "<html>302 Found</html>", {"Location": "https://combot.org/check?user_id=1"})
HTML_404 = FakeResponse(404, '<!DOCTYPE html>\n<html lang="en-US"><head><script>x</script></head></html>')


class CASRedirectTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        import app.cas
        self._delay = app.cas.RETRY_DELAYS_SEC
        app.cas.RETRY_DELAYS_SEC = (0, 0, 0)

    def tearDown(self):
        import app.cas
        app.cas.RETRY_DELAYS_SEC = self._delay

    async def test_redirect_is_retried_once_and_succeeds(self):
        session = FakeSession(REDIRECT, FakeResponse(200, {"ok": True, "result": {"offenses": 2}}))
        client = CASClient(session, api_key="k")

        self.assertTrue(await client.is_banned(1))
        self.assertEqual(len(session.calls), 2)
        self.assertTrue(all(c["allow_redirects"] is False for c in session.calls))
        # a recovered retry must not open the circuit breaker
        self.assertFalse(await CASClient(FakeSession(FakeResponse(200, {"ok": False})), api_key="k").is_banned(2))

    async def test_repeated_redirect_gives_short_error_and_opens_breaker(self):
        session = FakeSession(REDIRECT)
        client = CASClient(session, api_key="k")

        with self.assertRaises(CASUnavailable) as ctx:
            await client.is_banned(1)
        self.assertEqual(str(ctx.exception), "HTTP 302: redirect to combot.org")
        self.assertEqual(len(session.calls), 4)  # first try + 3 retries
        with self.assertRaises(CASCircuitOpen):
            await client.is_banned(1)

    async def test_html_error_body_is_not_logged(self):
        session = FakeSession(HTML_404)
        client = CASClient(session, api_key="k")

        with self.assertRaises(CASUnavailable) as ctx:
            await client.is_banned(1)
        self.assertEqual(str(ctx.exception), "HTTP 404: HTML page")
        self.assertEqual(len(session.calls), 1)  # 4xx is not retried

    async def test_server_error_then_success(self):
        session = FakeSession(FakeResponse(502, "<html>bad gateway</html>"), FakeResponse(200, {"ok": False}))
        client = CASClient(session, api_key="k")

        self.assertFalse(await client.is_banned(1))
        self.assertEqual(len(session.calls), 2)


class TextEscapingTests(unittest.TestCase):
    def test_user_name_cannot_inject_links(self):
        evil = '<a href="https://scam.example">FREE</a>'
        for text in (msg_banned(evil, 1, "r", "lols"), msg_notify(evil, 1, "r", "cas")):
            self.assertNotIn("<a href=\"https://scam", text)
            self.assertIn("&lt;a href=", text)

    def test_channel_title_is_escaped(self):
        self.assertIn("&lt;b&gt;", msg_channel_banned("<b>x</b>", -100))

    def test_cas_details_link_only_for_cas_source(self):
        self.assertIn("cas.chat/query?u=5", msg_banned("n", 5, "r", "cas"))
        self.assertNotIn("cas.chat", msg_banned("n", 5, "r", "lols"))


class SourceHealthTests(TempDBMixin, unittest.IsolatedAsyncioTestCase):
    async def test_alert_after_threshold_then_recovery(self):
        clock = FakeClock()
        health = SourceHealth(self.db, clock=clock)

        await health.record_failure("cas", "HTTP 401: API key required")
        self.assertEqual(health.pending_alerts(1800), [])

        clock.now += 1801
        await health.record_failure("cas", "HTTP 401: API key required")
        self.assertEqual(health.pending_alerts(1800), [("cas", "down")])

        await health.mark_alerted("cas", True)
        self.assertEqual(health.pending_alerts(1800), [])

        await health.record_ok("cas")
        self.assertEqual(health.pending_alerts(1800), [("cas", "recovered")])
        await health.mark_alerted("cas", False)
        self.assertEqual(health.pending_alerts(1800), [])

    async def test_state_survives_restart(self):
        clock = FakeClock()
        health = SourceHealth(self.db, clock=clock)
        await health.record_failure("lols", "TimeoutError")

        reloaded = SourceHealth(self.db, clock=clock)
        await reloaded.load()
        st = reloaded.states["lols"]
        self.assertEqual(st.status, "down")
        self.assertEqual(st.down_since, int(clock.now))
        self.assertIn("down", format_status_line(st.to_dict(), int(clock.now) + 120))

    async def test_check_user_marks_cas_disabled(self):
        class Lols:
            async def is_banned(self, user_id):
                return False

            def should_log_failure(self, *a, **k):
                return False

        health = SourceHealth(self.db)
        cas = CASClient(FakeSession(FakeResponse(200, {})), api_key="")

        flagged, _, _ = await check_user(-1, 7, Lols(), cas, self.db, 3600, 600, health=health)

        self.assertFalse(flagged)
        self.assertEqual(health.states["cas"].status, "disabled")
        self.assertEqual(health.states["lols"].status, "ok")


class FakeBot:
    def __init__(self, fail_ban: bool = False):
        self.fail_ban = fail_ban
        self.calls = []

    async def ban_chat_member(self, chat_id, user_id):
        self.calls.append(("ban", chat_id, user_id))
        if self.fail_ban:
            raise TelegramBadRequest(BanChatMember(chat_id=chat_id, user_id=user_id), "not enough rights")
        return True

    async def delete_messages(self, chat_id, message_ids):
        self.calls.append(("delete_messages", chat_id, list(message_ids)))
        return True

    async def delete_message(self, chat_id, message_id):
        self.calls.append(("delete_message", chat_id, message_id))
        return True

    async def send_message(self, chat_id, text, **kwargs):
        self.calls.append(("send", chat_id, text))
        return True

    async def ban_chat_sender_chat(self, chat_id, sender_chat_id):
        self.calls.append(("ban_sender_chat", chat_id, sender_chat_id))
        return True

    async def get_chat(self, chat_id):
        return SimpleNamespace(linked_chat_id=-100555)


class ActOnSpammerTests(TempDBMixin, unittest.IsolatedAsyncioTestCase):
    async def _act(self, bot, log_path):
        await act_on_spammer(
            bot=bot, db=self.db, chat_id=-10, user_id=42, full_name="spam",
            mode=MODE_QUICKBAN, reason="r", source="lols", log_path=log_path, cache_limit=50,
        )

    async def test_failed_ban_is_not_recorded_and_can_retry(self):
        with tempfile.TemporaryDirectory() as d:
            await self._act(FakeBot(fail_ban=True), os.path.join(d, "audit.txt"))

        self.assertFalse(await self.db.is_actioned(-10, 42))
        total, *_ = await self.db.get_action_stats(-10, 0)
        self.assertEqual(total, 0)

    async def test_successful_ban_deletes_messages_in_one_batch(self):
        for mid in (1, 2, 3):
            await self.db.add_message_id(-10, 42, mid, 50)
        bot = FakeBot()
        with tempfile.TemporaryDirectory() as d:
            await self._act(bot, os.path.join(d, "audit.txt"))

        self.assertTrue(await self.db.is_actioned(-10, 42))
        batch = [c for c in bot.calls if c[0] == "delete_messages"]
        self.assertEqual(len(batch), 1)
        self.assertEqual(sorted(batch[0][2]), [1, 2, 3])
        self.assertEqual(await self.db.get_cached_messages(-10, 42), [])


def _channel_message(chat_id, sender_id, auto_forward=False):
    return SimpleNamespace(
        chat=SimpleNamespace(id=chat_id, type="supergroup"),
        sender_chat=SimpleNamespace(id=sender_id, title="Promo", username=None),
        is_automatic_forward=auto_forward,
        message_id=99,
    )


class SenderChatTests(TempDBMixin, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        handlers._linked_chat_cache.clear()
        self.tmp = tempfile.TemporaryDirectory()
        self.log_path = os.path.join(self.tmp.name, "audit.txt")

    async def asyncTearDown(self):
        self.tmp.cleanup()
        await super().asyncTearDown()

    async def test_ignored_when_blocking_is_off(self):
        bot = FakeBot()
        await handle_sender_chat(_channel_message(-10, -100777), bot, self.db, self.log_path)
        self.assertEqual(bot.calls, [])

    async def test_foreign_channel_is_banned_in_quickban(self):
        await self.db.set_block_channels(-10, True)
        bot = FakeBot()
        await handle_sender_chat(_channel_message(-10, -100777), bot, self.db, self.log_path)

        kinds = [c[0] for c in bot.calls]
        self.assertIn("delete_message", kinds)
        self.assertIn("ban_sender_chat", kinds)

    async def test_anonymous_admin_and_linked_channel_are_skipped(self):
        await self.db.set_block_channels(-10, True)
        bot = FakeBot()
        await handle_sender_chat(_channel_message(-10, -10), bot, self.db, self.log_path)
        await handle_sender_chat(_channel_message(-10, -100555), bot, self.db, self.log_path)
        await handle_sender_chat(_channel_message(-10, -100999, auto_forward=True), bot, self.db, self.log_path)
        self.assertEqual(bot.calls, [])

    async def test_notify_mode_only_reports_once(self):
        await self.db.set_block_channels(-10, True)
        await self.db.set_mode(-10, MODE_NOTIFY)
        bot = FakeBot()
        await handle_sender_chat(_channel_message(-10, -100777), bot, self.db, self.log_path)
        await handle_sender_chat(_channel_message(-10, -100777), bot, self.db, self.log_path)
        self.assertEqual([c[0] for c in bot.calls], ["send"])


class LimiterAndPruneTests(TempDBMixin, unittest.IsolatedAsyncioTestCase):
    async def test_limiter_window(self):
        clock = FakeClock(0)
        limiter = SlidingWindowLimiter(2, 60, clock=clock)
        self.assertTrue(limiter.allow(1))
        self.assertTrue(limiter.allow(1))
        self.assertFalse(limiter.allow(1))
        self.assertTrue(limiter.allow(2))
        clock.now = 61
        self.assertTrue(limiter.allow(1))

    async def test_prune_logs_removes_old_errors(self):
        await self.db.add_error_log("cas", None, None, "old")
        await self.db.conn.execute("UPDATE error_log SET ts=1")
        await self.db.add_error_log("cas", None, None, "new")
        await self.db.prune_logs(error_min_ts=100, action_min_ts=None)

        cur = await self.db.conn.execute("SELECT message FROM error_log")
        self.assertEqual([r[0] for r in await cur.fetchall()], ["new"])


if __name__ == "__main__":
    unittest.main()
