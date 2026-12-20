"""
Read/write helpers for the admin dashboard. Every function takes an open
sqlite3 connection with row_factory=sqlite3.Row and returns plain dicts.
"""
import sqlite3
import time

from app.recheck import resolve_recheck_policy

SOURCE_LABELS = {"lols": "lols.bot", "cas": "cas.api"}
SOURCE_KINDS = {"lols": "api · per-user", "cas": "api · per-user · key"}
WINDOWS = {"24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400}
MODES = ("quickban", "notify")

_CHAT_IDS_SQL = """
  SELECT chat_id FROM action_log
  UNION SELECT chat_id FROM seen_users
  UNION SELECT chat_id FROM chat_info
  UNION SELECT chat_id FROM chat_settings
"""


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()
    return row is not None


def percentile(values: list[int], pct: float) -> int | None:
    if not values:
        return None
    values = sorted(values)
    k = max(0, min(len(values) - 1, int(round((pct / 100) * (len(values) - 1)))))
    return int(values[k])


# ---------------------------------------------------------------------------
# sources
# ---------------------------------------------------------------------------

def hourly_error_ticks(conn: sqlite3.Connection, source: str, now: int, hours: int = 24) -> list[int]:
    """Error count per hour for the last `hours` hours, oldest first."""
    start = now - hours * 3600
    buckets = [0] * hours
    for (ts,) in conn.execute("SELECT ts FROM error_log WHERE source=? AND ts>=?", (source, start)):
        idx = min(hours - 1, max(0, (int(ts) - start) // 3600))
        buckets[idx] += 1
    return buckets


def source_health(conn: sqlite3.Connection, now: int | None = None) -> list[dict]:
    now = int(now or time.time())
    rows = {}
    if _table_exists(conn, "source_health"):
        for r in conn.execute(
            "SELECT name, status, last_ok_ts, last_attempt_ts, last_error, last_error_ts, down_since, alerted FROM source_health"
        ):
            rows[r["name"]] = r
    out = []
    for name in ("lols", "cas"):
        r = rows.get(name)
        ticks = hourly_error_ticks(conn, name, now)
        status = r["status"] if r else "unknown"
        out.append(
            {
                "name": name,
                "label": SOURCE_LABELS[name],
                "kind": SOURCE_KINDS[name],
                "status": status,
                "last_ok_ts": (int(r["last_ok_ts"]) or None) if r else None,
                "last_attempt_ts": (int(r["last_attempt_ts"]) or None) if r else None,
                "last_error": (r["last_error"] or "") if r else "",
                "last_error_ts": (int(r["last_error_ts"]) or None) if r else None,
                "down_since": (int(r["down_since"]) or None) if r else None,
                "alerted": bool(r["alerted"]) if r else False,
                "errors_24h": sum(ticks),
                # hourly state for the uptime strip: "x" errors seen, "n" no data, "" fine
                "ticks": ["n" if status == "disabled" else ("x" if n else "") for n in ticks],
            }
        )
    return out


# ---------------------------------------------------------------------------
# activity
# ---------------------------------------------------------------------------

def window_stats(conn: sqlite3.Connection, since_ts: int, chat_id: int | None = None) -> dict:
    where = "ts>=?"
    params: list = [since_ts]
    if chat_id is not None:
        where += " AND chat_id=?"
        params.append(chat_id)
    row = conn.execute(
        f"""
        SELECT COUNT(*) AS total,
               SUM(action='quickban') AS quickban,
               SUM(action='notify') AS notify,
               SUM(source='lols') AS lols,
               SUM(source='cas') AS cas,
               SUM(source='channel') AS channel,
               SUM(source IN ('export', 'local')) AS export,
               COUNT(DISTINCT user_id) AS unique_users
        FROM action_log WHERE {where}
        """,
        params,
    ).fetchone()
    return {k: int(row[k] or 0) for k in row.keys()}


def time_to_action(conn: sqlite3.Connection, since_ts: int) -> dict:
    deltas = [
        int(r[0])
        for r in conn.execute(
            """
            SELECT a.ts - s.first_seen_ts
            FROM action_log a
            JOIN seen_users s ON a.chat_id=s.chat_id AND a.user_id=s.user_id
            WHERE a.ts>=? AND s.first_seen_ts IS NOT NULL AND a.ts>=s.first_seen_ts
            """,
            (since_ts,),
        )
        if r[0] is not None
    ]
    return {"p50": percentile(deltas, 50), "p90": percentile(deltas, 90), "samples": len(deltas)}


def daily_actions(conn: sqlite3.Connection, now: int, days: int = 30) -> list[dict]:
    """Per UTC day, oldest first; the last element is today."""
    today = now - now % 86400
    start = today - (days - 1) * 86400
    out = [{"day_ts": start + i * 86400, "quickban": 0, "notify": 0} for i in range(days)]
    for r in conn.execute(
        "SELECT (ts - ?) / 86400 AS d, action, COUNT(*) AS n FROM action_log WHERE ts>=? GROUP BY d, action",
        (start, start),
    ):
        d = int(r["d"])
        if 0 <= d < days and r["action"] in ("quickban", "notify"):
            out[d][r["action"]] += int(r["n"])
    return out


def overview(conn: sqlite3.Connection, now: int | None = None) -> dict:
    now = int(now or time.time())
    windows = {}
    for key, seconds in WINDOWS.items():
        since = now - seconds
        windows[key] = {**window_stats(conn, since), **time_to_action(conn, since)}
    return {"windows": windows, "daily": daily_actions(conn, now), "server_ts": now}


def recent_actions(conn: sqlite3.Connection, limit: int = 15) -> list[dict]:
    return [
        {
            "ts": int(r["ts"]),
            "chat_id": int(r["chat_id"]),
            "chat_title": r["title"] or str(r["chat_id"]),
            "user_id": int(r["user_id"]),
            "action": r["action"],
            "source": r["source"],
            "reason": r["reason"],
        }
        for r in conn.execute(
            """
            SELECT a.ts, a.chat_id, a.user_id, a.action, a.source, a.reason, c.title
            FROM action_log a LEFT JOIN chat_info c ON c.chat_id=a.chat_id
            ORDER BY a.ts DESC LIMIT ?
            """,
            (limit,),
        )
    ]


def recent_errors(conn: sqlite3.Connection, since_ts: int, limit: int = 20) -> list[dict]:
    return [
        {
            "ts": int(r["ts"]),
            "source": r["source"],
            "chat_id": r["chat_id"],
            "user_id": r["user_id"],
            "message": r["message"],
        }
        for r in conn.execute(
            "SELECT ts, source, chat_id, user_id, message FROM error_log WHERE ts>=? ORDER BY ts DESC LIMIT ?",
            (since_ts, limit),
        )
    ]


# ---------------------------------------------------------------------------
# chats
# ---------------------------------------------------------------------------

def hourly_actions(conn: sqlite3.Connection, now: int, hours: int = 24) -> dict[int, list[int]]:
    start = now - hours * 3600
    out: dict[int, list[int]] = {}
    for r in conn.execute("SELECT chat_id, ts FROM action_log WHERE ts>=?", (start,)):
        buckets = out.setdefault(int(r["chat_id"]), [0] * hours)
        buckets[min(hours - 1, max(0, (int(r["ts"]) - start) // 3600))] += 1
    return out


def list_chats(conn: sqlite3.Connection, defaults: dict, now: int | None = None) -> list[dict]:
    now = int(now or time.time())
    activity = hourly_actions(conn, now)
    rows = conn.execute(
        f"""
        SELECT base.chat_id, c.title, s.mode, s.silent, s.block_channels,
               s.recheck_enabled, s.recheck_interval_sec, s.recheck_window_hours,
               s.recheck_max_users, s.recheck_last_run_ts
        FROM ({_CHAT_IDS_SQL}) base
        LEFT JOIN chat_info c ON c.chat_id=base.chat_id
        LEFT JOIN chat_settings s ON s.chat_id=base.chat_id
        WHERE base.chat_id < 0
        ORDER BY c.title COLLATE NOCASE, base.chat_id
        """
    ).fetchall()
    out = []
    for r in rows:
        recheck = {
            "enabled": True if r["recheck_enabled"] is None else bool(r["recheck_enabled"]),
            "interval_sec": r["recheck_interval_sec"],
            "window_hours": r["recheck_window_hours"],
            "max_users": r["recheck_max_users"],
            "last_run_ts": int(r["recheck_last_run_ts"] or 0),
        }
        effective = resolve_recheck_policy(
            recheck,
            default_interval_sec=defaults["interval_sec"],
            default_window_hours=defaults["window_hours"],
            default_max_users=defaults["max_users"],
        )
        hours = activity.get(int(r["chat_id"]), [0] * 24)
        out.append(
            {
                "chat_id": int(r["chat_id"]),
                "title": r["title"] or str(r["chat_id"]),
                "mode": r["mode"] or "quickban",
                "silent": bool(r["silent"]) if r["silent"] is not None else False,
                "block_channels": bool(r["block_channels"]) if r["block_channels"] is not None else False,
                "recheck": recheck,
                "effective_recheck": effective,
                "activity_24h": hours,
                "total_24h": sum(hours),
            }
        )
    return out


def chat_exists(conn: sqlite3.Connection, chat_id: int) -> bool:
    if chat_id >= 0:
        return False
    row = conn.execute(f"SELECT 1 FROM ({_CHAT_IDS_SQL}) base WHERE chat_id=? LIMIT 1", (chat_id,)).fetchone()
    return row is not None


def update_chat_settings(conn: sqlite3.Connection, chat_id: int, changes: dict):
    """
    `changes` holds only validated keys: mode, silent, block_channels,
    recheck_enabled, recheck_interval_sec, recheck_window_hours, recheck_max_users.
    """
    conn.execute(
        "INSERT OR IGNORE INTO chat_settings(chat_id, mode, silent) VALUES(?, 'quickban', 0)",
        (chat_id,),
    )
    if changes:
        cols = ", ".join(f"{k}=?" for k in changes)
        conn.execute(f"UPDATE chat_settings SET {cols} WHERE chat_id=?", (*changes.values(), chat_id))
    conn.commit()
