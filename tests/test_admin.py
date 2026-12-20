import asyncio
import importlib
import os
import sqlite3
import tempfile
import time
import unittest

from fastapi.testclient import TestClient

from app.db import DB


def _seed(path: str):
    async def init():
        db = DB(path)
        await db.open()
        await db.upsert_chat_info(-100, "Test <b>Chat</b>")
        await db.touch_seen(-100, 42)
        await db.add_action_log(-100, 42, "quickban", "quickban", "lols.bot API (record found)", "lols")
        await db.add_action_log(-100, 43, "notify", "notify", "CAS API (record found)", "cas")
        await db.add_error_log("cas", None, None, "CAS down: HTTP 401")
        await db.upsert_source_health({
            "name": "cas", "status": "down", "last_ok_ts": 0, "last_attempt_ts": int(time.time()),
            "last_error": "HTTP 401", "last_error_ts": int(time.time()), "down_since": int(time.time()) - 600,
            "alerted": True,
        })
        await db.close()
    asyncio.run(init())


class AdminTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db_path = os.path.join(cls.tmp.name, "bot.sqlite3")
        _seed(cls.db_path)
        os.environ.update({
            "DB_PATH": cls.db_path,
            "ADMIN_ENABLED": "true",
            "ADMIN_AUTH_MODE": "both",
            "ADMIN_TOKEN": "correct-horse-battery",
            "ADMIN_SESSION_SECRET": "session-secret",
            "ADMIN_TELEGRAM_IDS": "1",
            "ADMIN_TELEGRAM_BOT_USERNAME": "test_bot",
            "ADMIN_TELEGRAM_BOT_TOKEN": "1:x",
            "ADMIN_PUBLIC_URL": "https://admin.example",
            "CAS_API_KEY": "abcd-1234-wxyz",
        })
        import admin.main
        cls.m = importlib.reload(admin.main)
        cls.bearer = {"Authorization": "Bearer correct-horse-battery"}

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def client(self):
        return TestClient(self.m.app, base_url="https://testserver", follow_redirects=False)

    def logged_in(self):
        c = self.client()
        r = c.post("/auth/token", data={"token": "correct-horse-battery"})
        self.assertEqual(r.status_code, 302)
        return c

    def test_dashboard_requires_login_and_sets_csp(self):
        c = self.client()
        self.assertEqual(c.get("/").status_code, 302)
        c = self.logged_in()
        r = c.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("script-src 'self'", r.headers["content-security-policy"])
        self.assertIn('name="csrf-token"', r.text)
        self.assertNotIn("{{", r.text)

    def test_login_page_renders(self):
        r = self.client().get("/login")
        self.assertEqual(r.status_code, 200)
        self.assertIn("telegram-widget.js", r.text)
        self.assertIn('action=\'/auth/token\'', r.text)
        self.assertNotIn("{{", r.text)

    def test_sources_masks_key_and_reports_ticks(self):
        r = self.client().get("/api/sources", headers=self.bearer).json()
        cas = next(s for s in r["sources"] if s["name"] == "cas")
        self.assertEqual(cas["status"], "down")
        self.assertEqual(cas["key_hint"], "••••wxyz")
        self.assertEqual(len(cas["ticks"]), 24)
        self.assertEqual(cas["ticks"][-1], "x")
        self.assertNotIn("abcd", str(r))

    def test_overview_windows_and_daily(self):
        r = self.client().get("/api/overview", headers=self.bearer).json()
        w = r["windows"]["24h"]
        self.assertEqual((w["total"], w["quickban"], w["notify"], w["lols"], w["cas"]), (2, 1, 1, 1, 1))
        self.assertEqual(len(r["daily"]), 30)
        self.assertEqual(r["daily"][-1]["quickban"] + r["daily"][-1]["notify"], 2)

    def test_chats_actions_errors(self):
        c = self.client()
        chats = c.get("/api/chats", headers=self.bearer).json()
        chat = chats["items"][0]
        self.assertEqual(chat["title"], "Test <b>Chat</b>")  # raw in JSON, escaped by the page
        self.assertEqual(len(chat["activity_24h"]), 24)
        self.assertEqual(chat["total_24h"], 2)
        actions = c.get("/api/actions", headers=self.bearer).json()["items"]
        self.assertEqual(actions[0]["chat_title"], "Test <b>Chat</b>")
        errors = c.get("/api/errors", headers=self.bearer).json()["items"]
        self.assertEqual(errors[0]["source"], "cas")

    def test_settings_update_all_fields(self):
        body = {
            "mode": "notify",
            "silent": True,
            "block_channels": True,
            "recheck": {"enabled": False, "interval_sec": 600, "window_hours": 24, "max_users": 10},
        }
        r = self.client().post("/api/chats/-100/settings", json=body, headers=self.bearer)
        self.assertEqual(r.status_code, 200, r.text)
        chat = r.json()["chat"]
        self.assertEqual(chat["mode"], "notify")
        self.assertTrue(chat["silent"])
        self.assertTrue(chat["block_channels"])
        self.assertFalse(chat["recheck"]["enabled"])
        self.assertEqual(chat["recheck"]["interval_sec"], 600)

        row = sqlite3.connect(self.db_path).execute(
            "SELECT mode, silent, block_channels FROM chat_settings WHERE chat_id=-100"
        ).fetchone()
        self.assertEqual(row, ("notify", 1, 1))

    def test_settings_validation(self):
        c = self.client()
        for body in (
            {"mode": "ban-everyone"},
            {"silent": "yes"},
            {"recheck": {"enabled": True, "interval_sec": 5}},
            {},
            {"mode": "quickban", "chat_id": 1},  # unknown keys are ignored, valid ones applied
        ):
            r = c.post("/api/chats/-100/settings", json=body, headers=self.bearer)
            expected = 200 if body.get("mode") == "quickban" else 400
            self.assertEqual(r.status_code, expected, (body, r.text))
        self.assertEqual(c.post("/api/chats/-999/settings", json={"silent": True}, headers=self.bearer).status_code, 404)

    def test_session_writes_need_csrf(self):
        c = self.logged_in()
        r = c.post("/api/chats/-100/settings", json={"silent": False})
        self.assertEqual(r.status_code, 403)
        page = c.get("/").text
        token = page.split('name="csrf-token" content="')[1].split('"')[0]
        r = c.post("/api/chats/-100/settings", json={"silent": False}, headers={"X-CSRF-Token": token})
        self.assertEqual(r.status_code, 200, r.text)

    def test_session_carries_display_name(self):
        m = self.m
        value = m._sign_session(7, int(time.time()), "@op<script>")
        self.assertEqual(m._read_session(value)["name"], "@op<script>")
        self.assertIsNone(m._read_session(value[:-1] + ("0" if value[-1] != "0" else "1")))
        c = self.client()
        c.cookies.set("admin_session", value)
        page = c.get("/").text
        self.assertIn("@op&lt;script&gt;", page)
        self.assertNotIn("@op<script>", page)

    def test_static_assets_served(self):
        c = self.client()
        self.assertEqual(c.get("/static/app.js").status_code, 200)
        self.assertEqual(c.get("/static/app.css").status_code, 200)


if __name__ == "__main__":
    unittest.main()
