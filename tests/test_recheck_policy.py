import os
import tempfile
import unittest

from app.db import DB
from app.recheck import resolve_recheck_policy, should_run_recheck


class RecheckPolicyTests(unittest.TestCase):
    def test_resolve_recheck_policy_uses_defaults(self):
        policy = resolve_recheck_policy(
            {
                "enabled": True,
                "interval_sec": None,
                "window_hours": None,
                "max_users": None,
                "last_run_ts": 0,
            },
            default_interval_sec=900,
            default_window_hours=168,
            default_max_users=0,
        )

        self.assertTrue(policy["enabled"])
        self.assertEqual(policy["interval_sec"], 900)
        self.assertEqual(policy["window_hours"], 168)
        self.assertEqual(policy["max_users"], 0)

    def test_resolve_recheck_policy_uses_overrides(self):
        policy = resolve_recheck_policy(
            {
                "enabled": False,
                "interval_sec": 120,
                "window_hours": 24,
                "max_users": 250,
                "last_run_ts": 30,
            },
            default_interval_sec=900,
            default_window_hours=168,
            default_max_users=0,
        )

        self.assertFalse(policy["enabled"])
        self.assertEqual(policy["interval_sec"], 120)
        self.assertEqual(policy["window_hours"], 24)
        self.assertEqual(policy["max_users"], 250)
        self.assertEqual(policy["last_run_ts"], 30)

    def test_should_run_recheck_honors_interval(self):
        self.assertFalse(should_run_recheck(now=100, last_run_ts=50, interval_sec=120))
        self.assertTrue(should_run_recheck(now=200, last_run_ts=50, interval_sec=120))


class DBRecheckSettingsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix=".sqlite3")
        os.close(fd)
        self.db = DB(self.db_path)
        await self.db.open()

    async def asyncTearDown(self):
        await self.db.close()
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    async def test_chat_recheck_settings_roundtrip(self):
        await self.db.set_chat_recheck_settings(
            chat_id=100,
            enabled=False,
            interval_sec=120,
            window_hours=24,
            max_users=300,
        )
        await self.db.mark_chat_recheck_run(100, 777)

        settings = await self.db.get_chat_recheck_settings(100)

        self.assertEqual(
            settings,
            {
                "enabled": False,
                "interval_sec": 120,
                "window_hours": 24,
                "max_users": 300,
                "last_run_ts": 777,
            },
        )

    async def test_list_seen_users_for_recheck_filters_by_first_seen_and_limit(self):
        await self.db.touch_seen(100, 1)
        await self.db.touch_seen(100, 2)
        await self.db.touch_seen(100, 3)
        assert self.db.conn
        await self.db.conn.execute(
            "UPDATE seen_users SET first_seen_ts=?, last_seen_ts=? WHERE chat_id=? AND user_id=?",
            (1000, 3000, 100, 1),
        )
        await self.db.conn.execute(
            "UPDATE seen_users SET first_seen_ts=?, last_seen_ts=? WHERE chat_id=? AND user_id=?",
            (2000, 5000, 100, 2),
        )
        await self.db.conn.execute(
            "UPDATE seen_users SET first_seen_ts=?, last_seen_ts=? WHERE chat_id=? AND user_id=?",
            (2500, 4000, 100, 3),
        )
        await self.db.conn.commit()

        rows = await self.db.list_seen_users_for_recheck(chat_id=100, min_first_seen_ts=1500, limit=2)

        self.assertEqual(rows, [(100, 2, 5000, 2000), (100, 3, 4000, 2500)])
