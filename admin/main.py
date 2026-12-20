import hashlib
import html
import hmac
import os
import sqlite3
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from urllib.parse import urlencode

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse
import uvicorn

from app.recheck import resolve_recheck_policy

DB_PATH = os.getenv("DB_PATH", "/data/bot.sqlite3")
ADMIN_ENABLED = os.getenv("ADMIN_ENABLED", "false").strip().lower() in {"1", "true", "yes"}
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "").strip()
ADMIN_PORT = int(os.getenv("ADMIN_PORT", "9005"))
ADMIN_AUTH_MODE = os.getenv("ADMIN_AUTH_MODE", "token").strip().lower()
ADMIN_TELEGRAM_IDS = os.getenv("ADMIN_TELEGRAM_IDS", "").strip()
ADMIN_TELEGRAM_BOT_USERNAME = os.getenv("ADMIN_TELEGRAM_BOT_USERNAME", "").strip()
ADMIN_TELEGRAM_BOT_TOKEN = os.getenv("ADMIN_TELEGRAM_BOT_TOKEN", "").strip() or os.getenv("BOT_TOKEN", "").strip()
ADMIN_SESSION_SECRET = os.getenv("ADMIN_SESSION_SECRET", "").strip() or ADMIN_TOKEN
ADMIN_SESSION_TTL_SEC = int(os.getenv("ADMIN_SESSION_TTL_SEC", "43200"))
ADMIN_PUBLIC_URL = os.getenv("ADMIN_PUBLIC_URL", "").strip().rstrip("/")
ADMIN_TELEGRAM_AUTH_MAX_AGE_SEC = int(os.getenv("ADMIN_TELEGRAM_AUTH_MAX_AGE_SEC", "86400"))
SEEN_TTL_DAYS = int(os.getenv("SEEN_TTL_DAYS", "7"))

# no public API docs: the dashboard is internet-facing
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

# token login brute-force guard: max attempts per client IP per window
LOGIN_MAX_FAILURES = 10
LOGIN_WINDOW_SEC = 900
_login_failures: dict[str, deque] = defaultdict(deque)


def _client_ip(request: Request) -> str:
    # nginx sets X-Real-IP; the app only listens on 127.0.0.1 behind it
    return request.headers.get("X-Real-IP") or (request.client.host if request.client else "unknown")


def _login_blocked(ip: str) -> bool:
    now = time.monotonic()
    q = _login_failures[ip]
    while q and now - q[0] >= LOGIN_WINDOW_SEC:
        q.popleft()
    return len(q) >= LOGIN_MAX_FAILURES


def _record_login_failure(ip: str):
    _login_failures[ip].append(time.monotonic())


def _token_matches(provided: str) -> bool:
    if not ADMIN_TOKEN or not provided:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), ADMIN_TOKEN.encode("utf-8"))


def _auth_modes() -> set[str]:
    if ADMIN_AUTH_MODE == "both":
        return {"token", "telegram"}
    return {ADMIN_AUTH_MODE}


def _require_auth(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    modes = _auth_modes()
    if "token" in modes and _check_token_auth(request):
        return
    if "telegram" in modes and _check_session_auth(request):
        return
    if "token" in modes:
        raise HTTPException(status_code=401, detail="Missing or invalid token")
    raise HTTPException(status_code=401, detail="Missing or invalid session")


def _check_token_auth(request: Request) -> bool:
    if not ADMIN_TOKEN:
        return False
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        return False
    token = auth.removeprefix("Bearer ").strip()
    return _token_matches(token)


def _check_session_auth(request: Request) -> bool:
    cookie = request.cookies.get("admin_session", "")
    if not cookie:
        return False
    return _verify_session(cookie)


def _connect():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _since(seconds: int) -> int:
    return int(time.time()) - seconds

def _parse_duration(s: str) -> int:
    s = (s or "").strip().lower()
    if not s:
        return 0
    num = ""
    unit = ""
    for ch in s:
        if ch.isdigit():
            num += ch
        else:
            unit += ch
    if not num or unit not in {"s", "m", "h", "d"}:
        return 0
    n = int(num)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
    return n * mult


def _csrf_token(request: Request) -> str:
    session_value = request.cookies.get("admin_session", "")
    if not session_value or not ADMIN_SESSION_SECRET:
        return ""
    return hmac.new(
        ADMIN_SESSION_SECRET.encode("utf-8"),
        session_value.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _require_write_auth(request: Request):
    _require_auth(request)
    if _check_session_auth(request):
        expected = _csrf_token(request)
        provided = request.headers.get("X-CSRF-Token", "")
        if not expected or not provided or not hmac.compare_digest(expected, provided):
            raise HTTPException(status_code=403, detail="Invalid CSRF token")


def _format_interval_short(seconds: int) -> str:
    if seconds <= 0:
        return "off"
    if seconds % 3600 == 0:
        return f"{seconds // 3600}h"
    if seconds % 60 == 0:
        return f"{seconds // 60}m"
    return f"{seconds}s"


RECHECK_INTERVAL_SEC = _parse_duration(os.getenv("RECHECK_INTERVAL", "15m")) or 900
RECHECK_WINDOW_HOURS = int(os.getenv("RECHECK_WINDOW_HOURS", str(SEEN_TTL_DAYS * 24)))
RECHECK_MAX_USERS = int(os.getenv("RECHECK_MAX_USERS", "0"))

SOURCE_LABELS = {"lols": "lols.bot API", "cas": "CAS API"}


def _get_source_health(conn: sqlite3.Connection) -> list[dict]:
    try:
        cur = conn.execute(
            "SELECT name, status, last_ok_ts, last_attempt_ts, last_error, last_error_ts, down_since, alerted "
            "FROM source_health ORDER BY name DESC"
        )
    except sqlite3.OperationalError:
        return []
    return [
        {
            "name": r["name"],
            "label": SOURCE_LABELS.get(r["name"], r["name"]),
            "status": r["status"],
            "last_ok_ts": int(r["last_ok_ts"] or 0) or None,
            "last_attempt_ts": int(r["last_attempt_ts"] or 0) or None,
            "last_error": r["last_error"] or "",
            "down_since": int(r["down_since"] or 0) or None,
            "alerted": bool(r["alerted"]),
        }
        for r in cur.fetchall()
    ]


def _render_source_health(sources: list[dict]) -> str:
    if not sources:
        return "No data yet"
    lines = []
    for s in sources:
        line = f"{_esc(s['label'])}: <b>{_esc(s['status'])}</b>"
        if s["status"] == "ok":
            line += f" · last answer {_esc(_fmt_ts(s['last_ok_ts']))}"
        elif s["status"] == "down":
            line += f" · since {_esc(_fmt_ts(s['down_since']))} · {_esc(s['last_error'][:120])}"
        elif s["status"] == "disabled":
            line += f" · {_esc(s['last_error'])}"
        lines.append(line)
    return "<br>".join(lines)

def _fmt_ts(ts: int | None) -> str:
    if not ts:
        return "-"
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S UTC")


def _percentile(values: list[int], pct: float) -> int | None:
    if not values:
        return None
    values = sorted(values)
    k = max(0, min(len(values) - 1, int(round((pct / 100.0) * (len(values) - 1)))))
    return values[k]


def _stats_for_chat(conn: sqlite3.Connection, chat_id: int, since_ts: int) -> dict:
    cur = conn.execute(
        """
        SELECT
          COUNT(*) AS total,
          SUM(CASE WHEN action='notify' THEN 1 ELSE 0 END) AS notify_count,
          SUM(CASE WHEN action='quickban' THEN 1 ELSE 0 END) AS quickban_count,
          SUM(CASE WHEN source IN ('export', 'local') THEN 1 ELSE 0 END) AS export_count,
          SUM(CASE WHEN source='lols' THEN 1 ELSE 0 END) AS lols_count,
          SUM(CASE WHEN source='cas' THEN 1 ELSE 0 END) AS cas_count,
          COUNT(DISTINCT user_id) AS unique_users
        FROM action_log
        WHERE chat_id=? AND ts>=?
        """,
        (chat_id, since_ts),
    )
    row = cur.fetchone() or {}
    return {
        "total": int(row["total"] or 0),
        "notify": int(row["notify_count"] or 0),
        "quickban": int(row["quickban_count"] or 0),
        "export": int(row["export_count"] or 0),
        "lols": int(row["lols_count"] or 0),
        "cas": int(row["cas_count"] or 0),
        "unique": int(row["unique_users"] or 0),
    }


def _stats_all(conn: sqlite3.Connection, since_ts: int) -> dict:
    cur = conn.execute(
        """
        SELECT
          COUNT(*) AS total,
          SUM(CASE WHEN action='notify' THEN 1 ELSE 0 END) AS notify_count,
          SUM(CASE WHEN action='quickban' THEN 1 ELSE 0 END) AS quickban_count,
          SUM(CASE WHEN source IN ('export', 'local') THEN 1 ELSE 0 END) AS export_count,
          SUM(CASE WHEN source='lols' THEN 1 ELSE 0 END) AS lols_count,
          SUM(CASE WHEN source='cas' THEN 1 ELSE 0 END) AS cas_count,
          COUNT(DISTINCT user_id) AS unique_users
        FROM action_log
        WHERE ts>=?
        """,
        (since_ts,),
    )
    row = cur.fetchone() or {}
    return {
        "total": int(row["total"] or 0),
        "notify": int(row["notify_count"] or 0),
        "quickban": int(row["quickban_count"] or 0),
        "export": int(row["export_count"] or 0),
        "lols": int(row["lols_count"] or 0),
        "cas": int(row["cas_count"] or 0),
        "unique": int(row["unique_users"] or 0),
    }


def _fetch_time_to_action(conn: sqlite3.Connection, since_ts: int) -> list[int]:
    cur = conn.execute(
        """
        SELECT (a.ts - s.first_seen_ts) AS delta
        FROM action_log a
        JOIN seen_users s ON a.chat_id=s.chat_id AND a.user_id=s.user_id
        WHERE a.ts>=? AND s.first_seen_ts IS NOT NULL AND a.ts>=s.first_seen_ts
        """,
        (since_ts,),
    )
    return [int(r["delta"]) for r in cur.fetchall() if r["delta"] is not None]


def _recent_actions(conn: sqlite3.Connection, limit: int = 25) -> list[sqlite3.Row]:
    cur = conn.execute(
        """
        SELECT chat_id, user_id, action, mode, reason, source, ts
        FROM action_log
        ORDER BY ts DESC
        LIMIT ?
        """,
        (limit,),
    )
    return cur.fetchall()


def _recent_errors(conn: sqlite3.Connection, limit: int = 20) -> list[sqlite3.Row]:
    cur = conn.execute(
        """
        SELECT source, chat_id, user_id, message, ts
        FROM error_log
        ORDER BY ts DESC
        LIMIT ?
        """,
        (limit,),
    )
    return cur.fetchall()


def _chat_recheck_settings(row: sqlite3.Row | None) -> dict:
    if row is None:
        return {
            "enabled": True,
            "interval_sec": None,
            "window_hours": None,
            "max_users": None,
            "last_run_ts": 0,
        }
    return {
        "enabled": True if row["recheck_enabled"] is None else bool(row["recheck_enabled"]),
        "interval_sec": int(row["recheck_interval_sec"]) if row["recheck_interval_sec"] is not None else None,
        "window_hours": int(row["recheck_window_hours"]) if row["recheck_window_hours"] is not None else None,
        "max_users": int(row["recheck_max_users"]) if row["recheck_max_users"] is not None else None,
        "last_run_ts": int(row["recheck_last_run_ts"] or 0),
    }


def _list_chats(conn: sqlite3.Connection) -> list[dict]:
    cur = conn.execute(
        """
        SELECT base.chat_id AS chat_id, c.title AS title, s.mode AS mode, s.silent AS silent,
               s.recheck_enabled AS recheck_enabled,
               s.recheck_interval_sec AS recheck_interval_sec,
               s.recheck_window_hours AS recheck_window_hours,
               s.recheck_max_users AS recheck_max_users,
               s.recheck_last_run_ts AS recheck_last_run_ts
        FROM (
          SELECT chat_id FROM action_log
          UNION
          SELECT chat_id FROM seen_users
          UNION
          SELECT chat_id FROM chat_info
          UNION
          SELECT chat_id FROM chat_settings
        ) base
        LEFT JOIN chat_info c ON base.chat_id=c.chat_id
        LEFT JOIN chat_settings s ON base.chat_id=s.chat_id
        WHERE base.chat_id < 0
        ORDER BY base.chat_id
        """
    )
    out = []
    for r in cur.fetchall():
        recheck = _chat_recheck_settings(r)
        effective = resolve_recheck_policy(
            recheck,
            default_interval_sec=RECHECK_INTERVAL_SEC,
            default_window_hours=RECHECK_WINDOW_HOURS,
            default_max_users=RECHECK_MAX_USERS,
        )
        out.append(
            {
                "chat_id": int(r["chat_id"]),
                "title": r["title"] or "-",
                "mode": r["mode"] if r["mode"] is not None else "quickban",
                "silent": bool(r["silent"]) if r["silent"] is not None else False,
                "recheck": recheck,
                "effective_recheck": effective,
            }
        )
    return out


def _fmt_stats_line(stats: dict) -> str:
    return (
        f"total {stats['total']} | notify {stats['notify']} | quickban {stats['quickban']} | "
        f"export {stats['export']} | lols {stats['lols']} | cas {stats['cas']} | unique {stats['unique']}"
    )


def _source_class(source: str) -> str:
    if source in {"export", "local"}:
        return "tag-export"
    if source == "lols":
        return "tag-lols"
    if source == "cas":
        return "tag-cas"
    return "muted"


def _serialize_chat(chat: dict) -> dict:
    return {
        "chat_id": int(chat["chat_id"]),
        "title": chat["title"],
        "mode": chat["mode"],
        "silent": bool(chat["silent"]),
        "recheck": dict(chat["recheck"]),
        "effective_recheck": dict(chat["effective_recheck"]),
    }


def _render_recheck_form(chat: dict) -> str:
    chat_id = int(chat["chat_id"])
    current = chat["recheck"]
    effective = chat["effective_recheck"]
    interval_minutes = "" if current["interval_sec"] is None else str(max(1, current["interval_sec"] // 60))
    window_hours = "" if current["window_hours"] is None else str(current["window_hours"])
    max_users = "" if current["max_users"] is None else str(current["max_users"])
    defaults = (
        f"Default: every {_format_interval_short(RECHECK_INTERVAL_SEC)} · "
        f"watch {RECHECK_WINDOW_HOURS}h · max {RECHECK_MAX_USERS if RECHECK_MAX_USERS > 0 else 'all'}"
    )
    effective_line = (
        f"Effective: {'on' if effective['enabled'] else 'off'} · every {_format_interval_short(effective['interval_sec'])} · "
        f"watch {effective['window_hours']}h · max {effective['max_users'] if effective['max_users'] > 0 else 'all'} · "
        f"last {_fmt_ts(effective['last_run_ts'])}"
    )
    return (
        f"<form class='recheck-form' data-chat-id='{chat_id}'>"
        f"<div class='recheck-topline'>"
        f"<label class='switchline'><input type='checkbox' name='enabled' {'checked' if current['enabled'] else ''}><span>Recheck enabled</span></label>"
        f"<button class='save-button' type='submit'>Save</button>"
        f"</div>"
        f"<div class='settings-grid'>"
        f"<label class='field'><span>Every, min</span><input class='settings-input' type='number' min='1' name='interval_minutes' value='{_esc(interval_minutes)}' placeholder='{max(1, RECHECK_INTERVAL_SEC // 60)}'></label>"
        f"<label class='field'><span>Watch, h</span><input class='settings-input' type='number' min='1' name='window_hours' value='{_esc(window_hours)}' placeholder='{RECHECK_WINDOW_HOURS}'></label>"
        f"<label class='field'><span>Max / run</span><input class='settings-input' type='number' min='0' name='max_users' value='{_esc(max_users)}' placeholder='{RECHECK_MAX_USERS}'></label>"
        f"</div>"
        f"<div class='form-actions'><span class='save-status muted'></span></div>"
        f"<div class='form-note muted small'>{_esc(defaults)}</div>"
        f"<div class='recheck-summary muted small'>{_esc(effective_line)}</div>"
        f"</form>"
    )


def _render_recheck_compact_form(chat: dict) -> str:
    chat_id = int(chat["chat_id"])
    current = chat["recheck"]
    effective = chat["effective_recheck"]
    interval_minutes = "" if current["interval_sec"] is None else str(max(1, current["interval_sec"] // 60))
    window_hours = "" if current["window_hours"] is None else str(current["window_hours"])
    max_users = "" if current["max_users"] is None else str(current["max_users"])
    return (
        f"<form class='compact-recheck-form' data-chat-id='{chat_id}'>"
        f"<label class='compact-check'><input type='checkbox' name='enabled' {'checked' if current['enabled'] else ''}><span>on</span></label>"
        f"<input class='compact-input' type='number' min='1' name='interval_minutes' value='{_esc(interval_minutes)}' placeholder='{max(1, RECHECK_INTERVAL_SEC // 60)}'>"
        f"<input class='compact-input' type='number' min='1' name='window_hours' value='{_esc(window_hours)}' placeholder='{RECHECK_WINDOW_HOURS}'>"
        f"<input class='compact-input' type='number' min='0' name='max_users' value='{_esc(max_users)}' placeholder='{RECHECK_MAX_USERS}'>"
        f"<button class='compact-save' type='submit'>Save</button>"
        f"<div class='compact-status muted'>{_esc(_format_interval_short(effective['interval_sec']))} · {effective['window_hours']}h · {effective['max_users'] if effective['max_users'] > 0 else 'all'} · last {_fmt_ts(effective['last_run_ts'])}</div>"
        f"<div class='save-status muted'></div>"
        f"</form>"
    )


def _render_chat_stats(chat: dict) -> str:
    return (
        "<div class='chat-stats-grid'>"
        f"<div class='chat-stat'><div class='chat-stat-label'>24h</div><div class='chat-stat-value'>{_esc(_fmt_stats_line(chat['day']))}</div></div>"
        f"<div class='chat-stat'><div class='chat-stat-label'>7d</div><div class='chat-stat-value'>{_esc(_fmt_stats_line(chat['week']))}</div></div>"
        f"<div class='chat-stat'><div class='chat-stat-label'>30d</div><div class='chat-stat-value'>{_esc(_fmt_stats_line(chat['month']))}</div></div>"
        "</div>"
    )


def _render_chat_card(chat: dict) -> str:
    return (
        "<article class='chat-card'>"
        "<div class='chat-card-top'>"
        "<div class='chat-card-head'>"
        f"<div class='chat-title'>{_esc(chat['title'])}</div>"
        f"<div class='chat-id'>Chat ID <span class='pill'>{chat['chat_id']}</span></div>"
        "</div>"
        "<div class='chat-badges'>"
        f"<span class='mini-badge'>Mode: {_esc(chat['mode'])}</span>"
        f"<span class='mini-badge'>Silent: {'on' if chat['silent'] else 'off'}</span>"
        "</div>"
        "</div>"
        "<div class='chat-card-body'>"
        "<div class='chat-policy'>"
        "<div class='chat-block-title'>Recheck policy</div>"
        f"{_render_recheck_form(chat)}"
        "</div>"
        "<div class='chat-stats'>"
        "<div class='chat-block-title'>Activity snapshot</div>"
        f"{_render_chat_stats(chat)}"
        "</div>"
        "</div>"
        "</article>"
    )


def _render_chat_list(chats: list[dict]) -> str:
    if not chats:
        return "<div class='chat-empty muted'>No chats tracked yet. The bot will list chats here after it sees members or actions.</div>"
    return ''.join(_render_chat_card(chat) for chat in chats)


def _render_chat_compact_table(chats: list[dict]) -> str:
    if not chats:
        return "<div class='chat-empty muted'>No chats tracked yet. The bot will list chats here after it sees members or actions.</div>"
    rows = []
    for chat in chats:
        rows.append(
            "<tr>"
            f"<td><div class='chat-row-title'>{_esc(chat['title'])}</div><div class='chat-row-sub'>{_esc(chat['chat_id'])}</div></td>"
            f"<td>{_esc(chat['mode'])}</td>"
            f"<td>{'on' if chat['silent'] else 'off'}</td>"
            f"<td>{_render_recheck_compact_form(chat)}</td>"
            f"<td class='chat-row-stats'>{_esc(_fmt_stats_line(chat['day']))}</td>"
            f"<td class='chat-row-stats'>{_esc(_fmt_stats_line(chat['week']))}</td>"
            f"<td class='chat-row-stats'>{_esc(_fmt_stats_line(chat['month']))}</td>"
            "</tr>"
        )
    return (
        "<div class='compact-table-wrap'><table class='compact-chat-table'><thead><tr>"
        "<th>Chat</th><th>Mode</th><th>Silent</th><th>Recheck</th><th>24h</th><th>7d</th><th>30d</th>"
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>"
    )


def _render_master_detail_layout(chats: list[dict]) -> str:
    if not chats:
        return "<div class='chat-empty muted'>No chats tracked yet. The bot will list chats here after it sees members or actions.</div>"

    items = []
    cards = []
    for idx, chat in enumerate(chats):
        active = idx == 0
        items.append(
            f"<button class='master-chat-item{' active' if active else ''}' type='button' data-chat-target='chat-{chat['chat_id']}'>"
            f"<span class='master-chat-title'>{_esc(chat['title'])}</span>"
            f"<span class='master-chat-id'>{_esc(chat['chat_id'])}</span>"
            f"<span class='master-chat-meta'>{_esc(chat['mode'])} · silent {'on' if chat['silent'] else 'off'}</span>"
            "</button>"
        )
        cards.append(
            f"<section class='master-detail-card{' active' if active else ''}' data-chat-panel='chat-{chat['chat_id']}'>"
            f"<div class='master-detail-head'><div><h4>{_esc(chat['title'])}</h4><div class='master-detail-id'>Chat ID <span class='pill'>{chat['chat_id']}</span></div></div><div class='master-detail-badges'><span class='mini-badge'>Mode: {_esc(chat['mode'])}</span><span class='mini-badge'>Silent: {'on' if chat['silent'] else 'off'}</span></div></div>"
            f"<div class='master-detail-body'><div class='master-detail-policy'><div class='chat-block-title'>Recheck policy</div>{_render_recheck_form(chat)}</div><div class='master-detail-stats'><div class='chat-block-title'>Activity snapshot</div>{_render_chat_stats(chat)}</div></div>"
            "</section>"
        )

    return (
        "<div class='master-detail-shell'>"
        f"<div class='master-chat-list'>{''.join(items)}</div>"
        f"<div class='master-detail-panels'>{''.join(cards)}</div>"
        "</div>"
    )


@app.get("/healthz", response_class=PlainTextResponse)
def healthz():
    return "ok"


@app.get("/api/sources")
def api_sources(request: Request):
    _require_auth(request)
    with _connect() as conn:
        sources = _get_source_health(conn)
    return {"sources": sources, "server_ts": int(time.time())}


@app.get("/api/actions")
def api_actions(request: Request):
    _require_auth(request)
    with _connect() as conn:
        rows = _recent_actions(conn, limit=25)
    return {
        "items": [
            {
                "ts": int(r["ts"]),
                "chat_id": int(r["chat_id"]),
                "user_id": int(r["user_id"]),
                "action": r["action"],
                "source": r["source"],
                "reason": r["reason"],
            }
            for r in rows
        ]
    }


@app.get("/api/stats")
def api_stats(request: Request):
    _require_auth(request)
    day = _since(86400)
    week = _since(7 * 86400)
    month = _since(30 * 86400)
    with _connect() as conn:
        global_day = _stats_all(conn, day)
        global_week = _stats_all(conn, week)
        global_month = _stats_all(conn, month)
    return {
        "day": global_day,
        "week": global_week,
        "month": global_month,
    }


@app.get("/api/chats")
def api_chats(request: Request):
    _require_auth(request)
    with _connect() as conn:
        chats = _list_chats(conn)
    return {
        "defaults": {
            "interval_sec": RECHECK_INTERVAL_SEC,
            "window_hours": RECHECK_WINDOW_HOURS,
            "max_users": RECHECK_MAX_USERS,
        },
        "items": [_serialize_chat(chat) for chat in chats],
    }


@app.post("/api/chats/{chat_id}/recheck")
async def api_chat_recheck(chat_id: int, request: Request):
    _require_write_auth(request)
    if chat_id == 0:
        raise HTTPException(status_code=400, detail="Invalid chat_id")
    payload = await request.json()

    enabled = payload.get("enabled", True)
    if not isinstance(enabled, bool):
        raise HTTPException(status_code=400, detail="enabled must be a boolean")
    interval_sec = payload.get("interval_sec")
    window_hours = payload.get("window_hours")
    max_users = payload.get("max_users")

    if interval_sec is not None:
        if not isinstance(interval_sec, int) or isinstance(interval_sec, bool):
            raise HTTPException(status_code=400, detail="Invalid interval_sec")
        if interval_sec < 60 or interval_sec > 86400:
            raise HTTPException(status_code=400, detail="interval_sec must be between 60 and 86400")

    if window_hours is not None:
        if not isinstance(window_hours, int) or isinstance(window_hours, bool):
            raise HTTPException(status_code=400, detail="Invalid window_hours")
        max_window_hours = max(1, SEEN_TTL_DAYS * 24)
        if window_hours < 1 or window_hours > max_window_hours:
            raise HTTPException(status_code=400, detail=f"window_hours must be between 1 and {max_window_hours}")

    if max_users is not None:
        if not isinstance(max_users, int) or isinstance(max_users, bool):
            raise HTTPException(status_code=400, detail="Invalid max_users")
        if max_users < 0 or max_users > 5000:
            raise HTTPException(status_code=400, detail="max_users must be between 0 and 5000")

    with _connect() as conn:
        cur = conn.execute(
            """
            SELECT 1
            FROM (
              SELECT chat_id FROM action_log
              UNION
              SELECT chat_id FROM seen_users
              UNION
              SELECT chat_id FROM chat_info
              UNION
              SELECT chat_id FROM chat_settings
            ) base
            WHERE chat_id=? AND chat_id < 0
            LIMIT 1
            """,
            (chat_id,),
        )
        if cur.fetchone() is None:
            raise HTTPException(status_code=404, detail="Chat not found")
        conn.execute(
            "INSERT OR IGNORE INTO chat_settings(chat_id, mode, silent) VALUES(?, ?, ?)",
            (chat_id, "quickban", 0),
        )
        conn.execute(
            "UPDATE chat_settings SET recheck_enabled=?, recheck_interval_sec=?, recheck_window_hours=?, recheck_max_users=? WHERE chat_id=?",
            (int(enabled), interval_sec, window_hours, max_users, chat_id),
        )
        conn.commit()
        chats = _list_chats(conn)

    chat = next((item for item in chats if item["chat_id"] == chat_id), None)
    if chat is None:
        raise HTTPException(status_code=404, detail="Chat not found")
    return {"ok": True, "chat": _serialize_chat(chat)}


def _parse_admin_ids(value: str) -> set[int]:
    out: set[int] = set()
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            out.add(int(item))
        except ValueError:
            continue
    return out


def _sign_session(user_id: int, issued_ts: int) -> str:
    msg = f"{user_id}:{issued_ts}".encode("utf-8")
    sig = hmac.new(ADMIN_SESSION_SECRET.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return f"{user_id}:{issued_ts}:{sig}"


def _verify_session(value: str) -> bool:
    if not ADMIN_SESSION_SECRET:
        return False
    parts = value.split(":")
    if len(parts) != 3:
        return False
    try:
        user_id = int(parts[0])
        issued_ts = int(parts[1])
    except ValueError:
        return False
    if int(time.time()) - issued_ts > ADMIN_SESSION_TTL_SEC:
        return False
    expected = _sign_session(user_id, issued_ts)
    return hmac.compare_digest(expected, value)


def _verify_telegram_payload(payload: dict) -> bool:
    if not ADMIN_TELEGRAM_BOT_TOKEN:
        return False
    if "hash" not in payload:
        return False
    payload = dict(payload)
    check_hash = payload.pop("hash")
    allowed = {
        "id",
        "first_name",
        "last_name",
        "username",
        "photo_url",
        "auth_date",
    }
    payload = {k: v for k, v in payload.items() if k in allowed}
    data_check_string = "\n".join(f"{k}={payload[k]}" for k in sorted(payload.keys()))
    secret_key = hashlib.sha256(ADMIN_TELEGRAM_BOT_TOKEN.encode("utf-8")).digest()
    hmac_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(hmac_hash, check_hash)

def _is_recent_auth_date(payload: dict) -> bool:
    auth_date = payload.get("auth_date")
    try:
        auth_ts = int(auth_date)
    except (TypeError, ValueError):
        return False
    now = int(time.time())
    return (now - auth_ts) <= ADMIN_TELEGRAM_AUTH_MAX_AGE_SEC

def _safe_next(value: str) -> str:
    if not value or not value.startswith("/") or value.startswith("//") or "://" in value:
        return "/"
    return value

def _esc(value: object) -> str:
    return html.escape(str(value), quote=True)

@app.get("/login", response_class=HTMLResponse)
def login(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    modes = _auth_modes()
    if "telegram" not in modes and "token" not in modes:
        raise HTTPException(status_code=404, detail="Login disabled")
    if "telegram" in modes:
        if not ADMIN_TELEGRAM_BOT_USERNAME:
            return HTMLResponse("ADMIN_TELEGRAM_BOT_USERNAME is not set", status_code=503)
        if not ADMIN_PUBLIC_URL:
            return HTMLResponse("ADMIN_PUBLIC_URL is not set", status_code=503)
        if not ADMIN_SESSION_SECRET:
            return HTMLResponse("ADMIN_SESSION_SECRET is not set", status_code=503)
        if not ADMIN_TELEGRAM_IDS:
            return HTMLResponse("ADMIN_TELEGRAM_IDS is not set", status_code=503)
    if "token" in modes and not ADMIN_TOKEN:
        return HTMLResponse("ADMIN_TOKEN is not set", status_code=503)
    next_url = _safe_next(request.query_params.get("next", "/"))
    query = urlencode({"next": next_url})
    error = (request.query_params.get("error") or "").strip()
    error_msg = "Invalid token. Please try again." if error == "invalid_token" else ""
    auth_url = f"{ADMIN_PUBLIC_URL}/auth/telegram?{query}" if "telegram" in modes else ""
    html = f"""
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Login · CAS Guard Admin</title>
  <style>
    body {{
      margin: 0;
      font-family: "Trebuchet MS", "Verdana", "Tahoma", sans-serif;
      background: #0f141b;
      color: #e9eef5;
      display: grid;
      place-items: center;
      height: 100vh;
    }}
    .card {{
      padding: 24px 28px;
      border-radius: 14px;
      border: 1px solid #223041;
      background: #141b23;
      text-align: center;
      max-width: 420px;
    }}
    form {{
      display: grid;
      gap: 12px;
      margin-bottom: 16px;
    }}
    input[type="password"] {{
      padding: 10px 12px;
      border-radius: 10px;
      border: 1px solid #223041;
      background: #0f141b;
      color: #e9eef5;
    }}
    button {{
      padding: 10px 12px;
      border-radius: 10px;
      border: 1px solid #223041;
      background: #18222d;
      color: #e9eef5;
      cursor: pointer;
      font: inherit;
    }}
    h1 {{
      margin: 0 0 8px;
      font-size: 22px;
    }}
    p {{
      margin: 0 0 20px;
      color: #9fb0c0;
      font-size: 14px;
    }}
    .error {{
      margin: 6px 0 12px;
      color: #ff6b6b;
      font-size: 13px;
    }}
  </style>
</head>
<body>
  <div class="card">
    <h1>CAS Guard Admin</h1>
    <p>Choose a login method to access the dashboard.</p>
    {f"<div class='error'>{error_msg}</div>" if error_msg else ""}
    {"""
    <form action="/auth/token" method="post">
      <input type="password" name="token" placeholder="Admin token" required>
      <input type="hidden" name="next" value="%s">
      <button type="submit">Login with token</button>
    </form>
    """ % _esc(next_url) if "token" in modes else ""}
    {"""
    <script async src="https://telegram.org/js/telegram-widget.js?22"
      data-telegram-login="%s"
      data-size="large"
      data-userpic="false"
      data-auth-url="%s"
      data-request-access="write"></script>
    """ % (ADMIN_TELEGRAM_BOT_USERNAME, auth_url) if "telegram" in modes else ""}
  </div>
</body>
</html>
"""
    return HTMLResponse(html)


@app.get("/auth/telegram")
def auth_telegram(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    if "telegram" not in _auth_modes():
        raise HTTPException(status_code=404, detail="Telegram login disabled")
    if not ADMIN_SESSION_SECRET:
        raise HTTPException(status_code=503, detail="ADMIN_SESSION_SECRET not set")
    if not ADMIN_TELEGRAM_IDS:
        raise HTTPException(status_code=503, detail="ADMIN_TELEGRAM_IDS not set")
    payload = dict(request.query_params)
    if not _verify_telegram_payload(payload):
        raise HTTPException(status_code=403, detail="Invalid auth payload")
    if not _is_recent_auth_date(payload):
        raise HTTPException(status_code=403, detail="Expired auth payload")
    user_id = payload.get("id")
    if not user_id:
        raise HTTPException(status_code=400, detail="Missing id")
    try:
        user_id_int = int(user_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid id")
    allowed_ids = _parse_admin_ids(ADMIN_TELEGRAM_IDS)
    # fail closed: an unparsable allow-list must not let every Telegram user in
    if user_id_int not in allowed_ids:
        raise HTTPException(status_code=403, detail="User not allowed")
    issued_ts = int(time.time())
    session_value = _sign_session(user_id_int, issued_ts)
    next_url = _safe_next(request.query_params.get("next", "/"))
    resp = RedirectResponse(url=next_url, status_code=302)
    resp.set_cookie(
        "admin_session",
        session_value,
        httponly=True,
        max_age=ADMIN_SESSION_TTL_SEC,
        samesite="lax",
        secure=True,
    )
    return resp


@app.post("/auth/token")
async def auth_token(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    if "token" not in _auth_modes():
        raise HTTPException(status_code=404, detail="Token login disabled")
    ip = _client_ip(request)
    if _login_blocked(ip):
        raise HTTPException(status_code=429, detail="Too many failed attempts, try again later")
    form = await request.form()
    token = (form.get("token") or "").strip()
    if not _token_matches(token):
        _record_login_failure(ip)
        return RedirectResponse(url="/login?error=invalid_token", status_code=302)
    if not ADMIN_SESSION_SECRET:
        raise HTTPException(status_code=503, detail="ADMIN_SESSION_SECRET not set")
    issued_ts = int(time.time())
    session_value = _sign_session(0, issued_ts)
    next_url = _safe_next(form.get("next") or "/")
    resp = RedirectResponse(url=next_url, status_code=302)
    resp.set_cookie(
        "admin_session",
        session_value,
        httponly=True,
        max_age=ADMIN_SESSION_TTL_SEC,
        samesite="lax",
        secure=True,
    )
    return resp


@app.get("/logout")
def logout(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    resp = RedirectResponse(url="/login", status_code=302)
    resp.delete_cookie("admin_session")
    return resp


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    try:
        _require_auth(request)
    except HTTPException as e:
        if e.status_code in (401, 403):
            return RedirectResponse(url="/login", status_code=302)
        raise
    with _connect() as conn:
        chats = _list_chats(conn)
        day = _since(86400)
        week = _since(7 * 86400)
        month = _since(30 * 86400)

        global_day = _stats_all(conn, day)
        global_week = _stats_all(conn, week)
        global_month = _stats_all(conn, month)

        deltas = _fetch_time_to_action(conn, week)
        p50 = _percentile(deltas, 50)
        p95 = _percentile(deltas, 95)

        recent_actions = _recent_actions(conn, limit=25)
        recent_errors = _recent_errors(conn, limit=20)
        source_health = _get_source_health(conn)

        per_chat = []
        for chat in chats:
            per_chat.append(
                {
                    **chat,
                    "day": _stats_for_chat(conn, chat["chat_id"], day),
                    "week": _stats_for_chat(conn, chat["chat_id"], week),
                    "month": _stats_for_chat(conn, chat["chat_id"], month),
                }
            )

    csrf_token = _csrf_token(request)

    html = f"""
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>CAS Guard Admin</title>
  <style>
    :root {{
      --bg: #0f141b;
      --card: #141b23;
      --muted: #9fb0c0;
      --text: #e9eef5;
      --accent: #36c2b4;
      --accent-2: #f0b65a;
      --danger: #ff6b6b;
      --border: #223041;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Trebuchet MS", "Verdana", "Tahoma", sans-serif;
      color: var(--text);
      background:
        radial-gradient(1200px 600px at 10% -10%, #1b2b3a 0%, transparent 60%),
        radial-gradient(900px 500px at 90% 0%, #142238 0%, transparent 65%),
        var(--bg);
    }}
    header {{
      padding: 32px 24px 8px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
    }}
    h1 {{
      margin: 0 0 6px;
      font-size: 28px;
      letter-spacing: 0.5px;
    }}
    .sub {{
      color: var(--muted);
      font-size: 14px;
    }}
    .actions {{
      display: flex;
      align-items: center;
      gap: 10px;
    }}
    .actions a,
    .actions button {{
      color: var(--text);
      text-decoration: none;
      padding: 8px 12px;
      border: 1px solid var(--border);
      border-radius: 10px;
      background: var(--card);
      cursor: pointer;
      font: inherit;
    }}
    .actions a:hover,
    .actions button:hover {{
      border-color: var(--accent);
    }}
    body.light {{
      --bg: #f4f1ea;
      --card: #ffffff;
      --muted: #4f5d6b;
      --text: #1a2230;
      --accent: #2b7a78;
      --accent-2: #8a5a11;
      --danger: #b0232a;
      --border: #d7dee6;
      background:
        radial-gradient(1200px 600px at 10% -10%, #e7e1d6 0%, transparent 60%),
        radial-gradient(900px 500px at 90% 0%, #efe9dd 0%, transparent 65%),
        var(--bg);
    }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 16px;
      padding: 16px 24px 24px;
    }}
    .card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 16px;
      box-shadow: 0 10px 30px rgba(0,0,0,0.25);
    }}
    body.light .card {{
      box-shadow: 0 10px 24px rgba(20, 30, 40, 0.08);
    }}
    .card h3 {{
      margin: 0 0 8px;
      font-size: 14px;
      text-transform: uppercase;
      letter-spacing: 1px;
      color: var(--muted);
    }}
    .card .value {{
      font-size: 18px;
      font-weight: 700;
    }}
    .section {{
      padding: 8px 24px 24px;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
    }}
    th, td {{
      padding: 10px 8px;
      border-bottom: 1px solid var(--border);
      text-align: left;
      vertical-align: top;
    }}
    th {{
      color: var(--muted);
      font-weight: 600;
      letter-spacing: 0.3px;
    }}
    .pill {{
      display: inline-block;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 12px;
      background: #1f2b38;
      color: var(--muted);
      border: 1px solid var(--border);
    }}
    body.light .pill {{
      background: #eef2f6;
      color: #40505f;
      border-color: #d3dde6;
    }}
    .tag-export {{ color: var(--accent); }}
    .tag-lols {{ color: #7fc46b; }}
    .tag-cas {{ color: var(--accent-2); }}
    .tag-err {{ color: var(--danger); }}
    .muted {{ color: var(--muted); }}
    .small {{ font-size: 12px; line-height: 1.4; }}
    .chats-panel {{ display: grid; gap: 14px; }}
    .chats-copy {{ display: flex; justify-content: space-between; gap: 16px; align-items: end; flex-wrap: wrap; margin-bottom: 4px; }}
    .chats-copy p {{ margin: 4px 0 0; color: var(--muted); font-size: 13px; max-width: 760px; }}
    .chat-list {{ display: grid; gap: 14px; }}
    .chat-empty {{ border: 1px dashed var(--border); border-radius: 14px; padding: 18px; background: rgba(255,255,255,0.02); }}
    .master-detail-shell {{ display: grid; grid-template-columns: 320px minmax(0, 1fr); gap: 14px; align-items: start; }}
    .master-chat-list {{ display: grid; gap: 10px; }}
    .master-chat-item {{ width: 100%; text-align: left; display: grid; gap: 6px; padding: 14px; border: 1px solid var(--border); border-radius: 16px; background: rgba(255,255,255,0.02); color: var(--text); font: inherit; cursor: pointer; }}
    .master-chat-item.active {{ border-color: var(--accent); background: linear-gradient(135deg, rgba(54,194,180,0.12), rgba(255,255,255,0.02)); }}
    .master-chat-title {{ font-weight: 700; line-height: 1.35; }}
    .master-chat-id, .master-chat-meta {{ color: var(--muted); font-size: 12px; }}
    .master-detail-panels {{ min-width: 0; }}
    .master-detail-card {{ display: none; border: 1px solid var(--border); border-radius: 18px; padding: 18px; background: linear-gradient(180deg, rgba(255,255,255,0.02), rgba(255,255,255,0.01)); }}
    body.light .master-detail-card {{ background: linear-gradient(180deg, rgba(43,122,120,0.04), rgba(255,255,255,0.76)); }}
    .master-detail-card.active {{ display: block; }}
    .master-detail-head {{ display: flex; justify-content: space-between; gap: 16px; align-items: start; margin-bottom: 16px; }}
    .master-detail-head h4 {{ margin: 0 0 8px; font-size: 22px; line-height: 1.25; }}
    .master-detail-id {{ color: var(--muted); font-size: 12px; }}
    .master-detail-badges {{ display: flex; gap: 8px; flex-wrap: wrap; }}
    .master-detail-body {{ display: grid; grid-template-columns: minmax(320px, 1.2fr) minmax(260px, 0.8fr); gap: 14px; }}
    .master-detail-policy, .master-detail-stats {{ border: 1px solid var(--border); border-radius: 14px; padding: 14px; background: rgba(0,0,0,0.08); }}
    body.light .master-detail-policy, body.light .master-detail-stats {{ background: rgba(255,255,255,0.64); }}
    .compact-table-wrap {{ border: 1px solid var(--border); border-radius: 16px; overflow: auto; background: rgba(0,0,0,0.08); }}
    body.light .compact-table-wrap {{ background: rgba(255,255,255,0.66); }}
    .compact-chat-table {{ width: 100%; border-collapse: collapse; font-size: 13px; min-width: 1180px; }}
    .compact-chat-table th, .compact-chat-table td {{ padding: 12px 10px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
    .compact-chat-table th {{ color: var(--muted); text-transform: uppercase; font-size: 11px; letter-spacing: 0.08em; background: rgba(255,255,255,0.02); position: sticky; top: 0; }}
    .chat-row-title {{ font-weight: 700; line-height: 1.3; margin-bottom: 4px; }}
    .chat-row-sub {{ color: var(--muted); font-size: 12px; }}
    .chat-row-stats {{ color: var(--muted); line-height: 1.5; min-width: 220px; }}
    .compact-recheck-form {{ display: grid; grid-template-columns: auto 72px 72px 78px auto; gap: 8px; align-items: center; min-width: 440px; }}
    .compact-check {{ display: inline-flex; align-items: center; gap: 6px; font-size: 12px; white-space: nowrap; }}
    .compact-input {{ width: 100%; padding: 8px 10px; border-radius: 10px; border: 1px solid var(--border); background: rgba(255,255,255,0.02); color: var(--text); font: inherit; }}
    body.light .compact-input {{ background: rgba(255,255,255,0.94); }}
    .compact-save {{ padding: 8px 12px; border-radius: 10px; border: 1px solid var(--accent); background: linear-gradient(135deg, rgba(54,194,180,0.18), rgba(240,182,90,0.12)); color: var(--text); font: inherit; cursor: pointer; white-space: nowrap; }}
    .compact-status {{ grid-column: 1 / -1; font-size: 12px; line-height: 1.4; }}
    .compact-recheck-form .save-status {{ grid-column: 1 / -1; font-size: 12px; min-height: 16px; }}
    .chat-card {{ border: 1px solid var(--border); border-radius: 16px; padding: 16px; background: linear-gradient(180deg, rgba(255,255,255,0.02), rgba(255,255,255,0.01)); }}
    body.light .chat-card {{ background: linear-gradient(180deg, rgba(43,122,120,0.04), rgba(255,255,255,0.7)); }}
    .chat-card-top {{ display: flex; justify-content: space-between; gap: 16px; align-items: start; margin-bottom: 14px; }}
    .chat-card-head {{ display: grid; gap: 6px; }}
    .chat-title {{ font-size: 18px; font-weight: 700; line-height: 1.25; }}
    .chat-id {{ color: var(--muted); font-size: 12px; }}
    .chat-badges {{ display: flex; gap: 8px; flex-wrap: wrap; }}
    .mini-badge {{ display: inline-flex; align-items: center; gap: 6px; padding: 6px 10px; border-radius: 999px; border: 1px solid var(--border); background: rgba(255,255,255,0.03); color: var(--text); font-size: 12px; }}
    body.light .mini-badge {{ background: rgba(43,122,120,0.06); }}
    .chat-card-body {{ display: grid; grid-template-columns: minmax(320px, 1.2fr) minmax(260px, 0.8fr); gap: 14px; }}
    .chat-policy, .chat-stats {{ border: 1px solid var(--border); border-radius: 14px; padding: 14px; background: rgba(0,0,0,0.08); }}
    body.light .chat-policy, body.light .chat-stats {{ background: rgba(255,255,255,0.66); }}
    .chat-block-title {{ font-size: 12px; text-transform: uppercase; letter-spacing: 0.08em; color: var(--muted); margin-bottom: 10px; }}
    .recheck-form {{ display: grid; gap: 10px; min-width: 0; }}
    .recheck-topline {{ display: flex; justify-content: space-between; gap: 10px; align-items: center; flex-wrap: wrap; }}
    .switchline {{ display: inline-flex; align-items: center; gap: 8px; font-size: 13px; }}
    .settings-grid {{ display: grid; grid-template-columns: repeat(3, minmax(80px, 1fr)); gap: 10px; }}
    .field {{ display: grid; gap: 6px; font-size: 12px; color: var(--muted); }}
    .settings-input {{ width: 100%; padding: 10px 12px; border-radius: 10px; border: 1px solid var(--border); background: rgba(255,255,255,0.02); color: var(--text); font: inherit; }}
    body.light .settings-input {{ background: rgba(255,255,255,0.9); }}
    .save-button {{ padding: 9px 14px; border-radius: 10px; border: 1px solid var(--accent); background: linear-gradient(135deg, rgba(54,194,180,0.18), rgba(240,182,90,0.12)); color: var(--text); font: inherit; cursor: pointer; }}
    .save-button:hover {{ border-color: var(--accent-2); }}
    .form-actions {{ display: flex; align-items: center; gap: 8px; min-height: 20px; }}
    .save-status {{ min-height: 18px; }}
    .form-note, .recheck-summary {{ padding-top: 2px; }}
    .chat-stats-grid {{ display: grid; gap: 10px; }}
    .chat-stat {{ border: 1px solid var(--border); border-radius: 12px; padding: 12px; background: rgba(255,255,255,0.02); }}
    body.light .chat-stat {{ background: rgba(248,250,252,0.9); }}
    .chat-stat-label {{ color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.08em; margin-bottom: 6px; }}
    .chat-stat-value {{ font-size: 13px; line-height: 1.45; word-break: break-word; }}
    @media (max-width: 820px) {{
      header {{
        flex-direction: column;
        align-items: flex-start;
      }}
      .grid {{
        grid-template-columns: 1fr;
        padding: 12px 16px 20px;
      }}
      .section {{
        padding: 8px 16px 20px;
      }}
      .card {{
        padding: 14px;
      }}
      .chat-card-body {{
        grid-template-columns: 1fr;
      }}
      .master-detail-shell {{
        grid-template-columns: 1fr;
      }}
      .master-detail-body {{
        grid-template-columns: 1fr;
      }}
      .master-detail-head {{
        flex-direction: column;
      }}
      .chat-card-top {{
        flex-direction: column;
      }}
      .compact-recheck-form {{
        grid-template-columns: 1fr 1fr;
        min-width: 280px;
      }}
      .compact-save {{
        grid-column: span 2;
      }}
      .compact-status, .compact-recheck-form .save-status {{
        grid-column: 1 / -1;
      }}
      .settings-grid {{
        grid-template-columns: 1fr;
      }}
      table {{
        display: block;
        overflow-x: auto;
        white-space: nowrap;
      }}
      .card .value {{
        font-size: 16px;
      }}
      h1 {{
        font-size: 24px;
      }}
    }}
    @media (max-width: 520px) {{
      .actions {{
        width: 100%;
        justify-content: flex-start;
        flex-wrap: wrap;
      }}
      .actions a,
      .actions button {{
        width: auto;
      }}
      .pill {{
        font-size: 11px;
      }}
      .chat-card {{
        padding: 14px;
      }}
    }}
  </style>
</head>
<body>
  <header>
    <div>
      <h1>CAS Guard Admin</h1>
      <div class="sub">Dashboard + chat recheck controls · data source: {_esc(DB_PATH)}</div>
    </div>
    <div class="actions">
      <button type="button" id="theme-toggle">Theme</button>
      <a href="/logout">Logout</a>
    </div>
  </header>

  <div class="grid">
    <div class="card">
      <h3>Last 24h</h3>
      <div class="value" id="stats-day">{_fmt_stats_line(global_day)}</div>
    </div>
    <div class="card">
      <h3>Last 7d</h3>
      <div class="value" id="stats-week">{_fmt_stats_line(global_week)}</div>
    </div>
    <div class="card">
      <h3>Last 30d</h3>
      <div class="value" id="stats-month">{_fmt_stats_line(global_month)}</div>
    </div>
    <div class="card">
      <h3>Time To Action (7d)</h3>
      <div class="value">p50: {p50 or '-'}s · p95: {p95 or '-'}s</div>
    </div>
    <div class="card">
      <h3>Sources</h3>
      <div class="value" id="sources-meta">
        {_render_source_health(source_health)}
      </div>
    </div>
  </div>

  <div class="section card">
    <div class="chats-panel">
      <div class="chats-copy">
        <div>
          <h3>Chats</h3>
          <p>Master-detail layout: pick a chat on the left and adjust one focused policy panel on the right. The watch window is based on first seen in chat, so it also covers commenters who never formally joined.</p>
        </div>
        <div class="muted small">{len(per_chat)} chats tracked</div>
      </div>
      {_render_master_detail_layout(per_chat)}
    </div>
  </div>

  <div class="section card">
    <h3>Recent Actions</h3>
    <table>
      <thead>
        <tr>
          <th>Time</th>
          <th>Chat</th>
          <th>User</th>
          <th>Action</th>
          <th>Source</th>
          <th>Reason</th>
        </tr>
      </thead>
      <tbody id="actions-body">
        {''.join(
            f"<tr>"
            f"<td class='muted'>{_fmt_ts(r['ts'])}</td>"
            f"<td>{r['chat_id']}</td>"
            f"<td>{r['user_id']}</td>"
            f"<td>{_esc(r['action'])}</td>"
            f"<td class='{_source_class(r['source'] or 'unknown')}'>{_esc(r['source'] or 'unknown')}</td>"
            f"<td class='muted'>{_esc(r['reason'])}</td>"
            f"</tr>"
            for r in recent_actions
        )}
      </tbody>
    </table>
  </div>

  <div class="section card">
    <h3>Recent Errors</h3>
    <table>
      <thead>
        <tr>
          <th>Time</th>
          <th>Source</th>
          <th>Chat</th>
          <th>User</th>
          <th>Message</th>
        </tr>
      </thead>
      <tbody>
        {''.join(
            f"<tr>"
            f"<td class='muted'>{_fmt_ts(e['ts'])}</td>"
            f"<td class='tag-err'>{_esc(e['source'])}</td>"
            f"<td>{e['chat_id'] or '-'}</td>"
            f"<td>{e['user_id'] or '-'}</td>"
            f"<td class='muted'>{_esc(e['message'])}</td>"
            f"</tr>"
            for e in recent_errors
        )}
      </tbody>
    </table>
  </div>
  <script>
    (function() {{
      const root = document.body;
      const btn = document.getElementById("theme-toggle");
      const key = "cas_admin_theme";
      const stored = localStorage.getItem(key);
      if (stored === "light") {{
        root.classList.add("light");
      }}
      btn.addEventListener("click", function () {{
        root.classList.toggle("light");
        localStorage.setItem(key, root.classList.contains("light") ? "light" : "dark");
      }});
    }})();

    const csrfToken = {csrf_token!r};

    function fmtTs(ts) {{
      if (!ts) return "-";
      const d = new Date(ts * 1000);
      return d.toISOString().replace("T", " ").slice(0, 19) + " UTC";
    }}
    function formatIntervalShort(seconds) {{
      if (!seconds) return "off";
      if (seconds % 3600 === 0) return (seconds / 3600) + "h";
      if (seconds % 60 === 0) return (seconds / 60) + "m";
      return seconds + "s";
    }}
    function effectiveRecheckSummary(recheck) {{
      return "Effective: " + (recheck.enabled ? "on" : "off")
        + " · every " + formatIntervalShort(recheck.interval_sec)
        + " · watch " + recheck.window_hours + "h"
        + " · max " + (recheck.max_users > 0 ? recheck.max_users : "all")
        + " · last " + fmtTs(recheck.last_run_ts);
    }}
    function refreshSources() {{
      fetch("/api/sources", {{ credentials: "same-origin" }})
        .then(r => r.ok ? r.json() : null)
        .then(data => {{
          if (!data) return;
          const meta = document.getElementById("sources-meta");
          if (!meta || !data.sources) return;
          meta.innerHTML = data.sources.map(s => {{
            let line = esc(s.label) + ": <b>" + esc(s.status) + "</b>";
            if (s.status === "ok") line += " · last answer " + fmtTs(s.last_ok_ts);
            else if (s.status === "down") line += " · since " + fmtTs(s.down_since) + " · " + esc((s.last_error || "").slice(0, 120));
            else if (s.status === "disabled") line += " · " + esc(s.last_error || "");
            return line;
          }}).join("<br>") || "No data yet";
        }})
        .catch(() => {{}});
    }}
    function refreshStats() {{
      fetch("/api/stats", {{ credentials: "same-origin" }})
        .then(r => r.ok ? r.json() : null)
        .then(data => {{
          if (!data) return;
          const day = document.getElementById("stats-day");
          const week = document.getElementById("stats-week");
          const month = document.getElementById("stats-month");
          if (day) day.textContent = fmtStats(data.day);
          if (week) week.textContent = fmtStats(data.week);
          if (month) month.textContent = fmtStats(data.month);
        }})
        .catch(() => {{}});
    }}
    function refreshActions() {{
      fetch("/api/actions", {{ credentials: "same-origin" }})
        .then(r => r.ok ? r.json() : null)
        .then(data => {{
          if (!data || !data.items) return;
          const body = document.getElementById("actions-body");
          if (!body) return;
          body.innerHTML = data.items.map(r => {{
            const sourceClass = (r.source === "export" || r.source === "local") ? "tag-export"
              : (r.source === "lols" ? "tag-lols" : (r.source === "cas" ? "tag-cas" : "muted"));
            return "<tr>"
              + "<td class='muted'>" + fmtTs(r.ts) + "</td>"
              + "<td>" + r.chat_id + "</td>"
              + "<td>" + r.user_id + "</td>"
              + "<td>" + esc(r.action) + "</td>"
              + "<td class='" + sourceClass + "'>" + esc(r.source || "unknown") + "</td>"
              + "<td class='muted'>" + esc(r.reason || "") + "</td>"
              + "</tr>";
          }}).join("");
        }})
        .catch(() => {{}});
    }}
    function bindRecheckForms() {{
      document.querySelectorAll(".recheck-form").forEach(function (form) {{
        if (form.dataset.bound === "1") return;
        form.dataset.bound = "1";
        form.addEventListener("submit", function (event) {{
          event.preventDefault();
          const chatId = form.dataset.chatId;
          const status = form.querySelector(".save-status");
          const summary = form.querySelector(".recheck-summary");
          const intervalRaw = (form.elements.interval_minutes.value || "").trim();
          const windowRaw = (form.elements.window_hours.value || "").trim();
          const maxRaw = (form.elements.max_users.value || "").trim();
          const payload = {{
            enabled: !!form.elements.enabled.checked,
            interval_sec: intervalRaw ? Number(intervalRaw) * 60 : null,
            window_hours: windowRaw ? Number(windowRaw) : null,
            max_users: maxRaw ? Number(maxRaw) : null,
          }};
          if (status) status.textContent = "Saving...";
          fetch("/api/chats/" + chatId + "/recheck", {{
            method: "POST",
            credentials: "same-origin",
            headers: {{
              "Content-Type": "application/json",
              "X-CSRF-Token": csrfToken,
            }},
            body: JSON.stringify(payload),
          }})
            .then(async function (response) {{
              const data = await response.json().catch(function () {{ return {{}}; }});
              if (!response.ok) throw new Error(data.detail || "Save failed");
              if (status) status.textContent = "Saved";
              if (summary && data.chat && data.chat.effective_recheck) {{
                summary.textContent = effectiveRecheckSummary(data.chat.effective_recheck);
              }}
            }})
            .catch(function (error) {{
              if (status) status.textContent = error.message || "Save failed";
            }});
        }});
      }});
    }}
    function bindMasterDetail() {{
      const items = Array.from(document.querySelectorAll(".master-chat-item"));
      const panels = Array.from(document.querySelectorAll(".master-detail-card"));
      if (!items.length || !panels.length) return;
      items.forEach(function (item) {{
        if (item.dataset.bound === "1") return;
        item.dataset.bound = "1";
        item.addEventListener("click", function () {{
          const target = item.dataset.chatTarget;
          items.forEach(function (node) {{
            node.classList.toggle("active", node === item);
          }});
          panels.forEach(function (panel) {{
            panel.classList.toggle("active", panel.dataset.chatPanel === target);
          }});
        }});
      }});
    }}
    function fmtStats(s) {{
      return "total " + s.total + " | notify " + s.notify + " | quickban " + s.quickban
        + " | export " + s.export + " | lols " + s.lols + " | cas " + s.cas + " | unique " + s.unique;
    }}
    function esc(value) {{
      return String(value || "").replace(/[&<>"']/g, function (m) {{
        return {{
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;"
        }}[m];
      }});
    }}
    refreshSources();
    refreshStats();
    refreshActions();
    bindRecheckForms();
    bindMasterDetail();
    setInterval(function () {{
      refreshSources();
      refreshStats();
      refreshActions();
    }}, 15000);
  </script>
</body>
</html>
"""
    return HTMLResponse(html)


if __name__ == "__main__":
    uvicorn.run("admin.main:app", host="0.0.0.0", port=ADMIN_PORT)
