import base64
import hashlib
import hmac
import html
import os
import sqlite3
import time
from collections import defaultdict, deque
from pathlib import Path
from urllib.parse import urlencode

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

from . import data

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
CAS_API_KEY = os.getenv("CAS_API_KEY", "").strip()


def _parse_duration(s: str) -> int:
    s = (s or "").strip().lower()
    num = "".join(ch for ch in s if ch.isdigit())
    unit = "".join(ch for ch in s if not ch.isdigit())
    if not num or unit not in {"s", "m", "h", "d"}:
        return 0
    return int(num) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]


RECHECK_DEFAULTS = {
    "interval_sec": _parse_duration(os.getenv("RECHECK_INTERVAL", "15m")) or 900,
    "window_hours": int(os.getenv("RECHECK_WINDOW_HOURS", str(SEEN_TTL_DAYS * 24))),
    "max_users": int(os.getenv("RECHECK_MAX_USERS", "0")),
}

STATIC_DIR = Path(__file__).parent / "static"


def _asset_version() -> str:
    h = hashlib.sha256()
    for name in ("app.css", "app.js", "login.css"):
        p = STATIC_DIR / name
        if p.exists():
            h.update(p.read_bytes())
    return h.hexdigest()[:10]


ASSET_VERSION = _asset_version()

# no public API docs: the dashboard is internet-facing
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

CSP_DASHBOARD = (
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
    "font-src https://fonts.gstatic.com; img-src 'self' data:; connect-src 'self'; "
    "frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
)
CSP_LOGIN = (
    "default-src 'self'; script-src 'self' https://telegram.org; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
    "font-src https://fonts.gstatic.com; img-src 'self' data: https://telegram.org; "
    "frame-src https://oauth.telegram.org; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
)


# ---------------------------------------------------------------------------
# auth
# ---------------------------------------------------------------------------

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


def _b64(value: str) -> str:
    return base64.urlsafe_b64encode(value.encode("utf-8")).decode("ascii").rstrip("=")


def _unb64(value: str) -> str:
    pad = "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(value + pad).decode("utf-8", errors="replace")


def _session_sig(payload: str) -> str:
    return hmac.new(ADMIN_SESSION_SECRET.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()


def _sign_session(user_id: int, issued_ts: int, name: str = "") -> str:
    payload = f"{user_id}:{issued_ts}:{_b64(name[:64])}"
    return f"{payload}:{_session_sig(payload)}"


def _read_session(value: str) -> dict | None:
    if not ADMIN_SESSION_SECRET or not value:
        return None
    parts = value.split(":")
    if len(parts) != 4:
        return None
    try:
        user_id = int(parts[0])
        issued_ts = int(parts[1])
    except ValueError:
        return None
    if int(time.time()) - issued_ts > ADMIN_SESSION_TTL_SEC:
        return None
    payload = ":".join(parts[:3])
    if not hmac.compare_digest(_session_sig(payload), parts[3]):
        return None
    return {"user_id": user_id, "issued_ts": issued_ts, "name": _unb64(parts[2])}


def _verify_session(value: str) -> bool:
    return _read_session(value) is not None


def _check_token_auth(request: Request) -> bool:
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        return False
    return _token_matches(auth.removeprefix("Bearer ").strip())


def _check_session_auth(request: Request) -> bool:
    return _verify_session(request.cookies.get("admin_session", ""))


def _require_auth(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    modes = _auth_modes()
    if "token" in modes and _check_token_auth(request):
        return
    if _check_session_auth(request):
        return
    raise HTTPException(status_code=401, detail="Missing or invalid credentials")


def _csrf_token(request: Request) -> str:
    session_value = request.cookies.get("admin_session", "")
    if not session_value or not ADMIN_SESSION_SECRET:
        return ""
    return hmac.new(
        ADMIN_SESSION_SECRET.encode("utf-8"),
        b"csrf:" + session_value.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _require_write_auth(request: Request):
    _require_auth(request)
    if _check_session_auth(request):
        expected = _csrf_token(request)
        provided = request.headers.get("X-CSRF-Token", "")
        if not expected or not provided or not hmac.compare_digest(expected, provided):
            raise HTTPException(status_code=403, detail="Invalid CSRF token")


def _verify_telegram_payload(payload: dict) -> bool:
    if not ADMIN_TELEGRAM_BOT_TOKEN or "hash" not in payload:
        return False
    payload = dict(payload)
    check_hash = payload.pop("hash")
    allowed = {"id", "first_name", "last_name", "username", "photo_url", "auth_date"}
    payload = {k: v for k, v in payload.items() if k in allowed}
    data_check_string = "\n".join(f"{k}={payload[k]}" for k in sorted(payload.keys()))
    secret_key = hashlib.sha256(ADMIN_TELEGRAM_BOT_TOKEN.encode("utf-8")).digest()
    hmac_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(hmac_hash, check_hash)


def _is_recent_auth_date(payload: dict) -> bool:
    try:
        auth_ts = int(payload.get("auth_date"))
    except (TypeError, ValueError):
        return False
    return (int(time.time()) - auth_ts) <= ADMIN_TELEGRAM_AUTH_MAX_AGE_SEC


def _safe_next(value: str) -> str:
    if not value or not value.startswith("/") or value.startswith("//") or "://" in value or "\\" in value:
        return "/"
    return value


def _esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def _session_response(next_url: str, user_id: int, name: str) -> RedirectResponse:
    resp = RedirectResponse(url=next_url, status_code=302)
    resp.set_cookie(
        "admin_session",
        _sign_session(user_id, int(time.time()), name),
        httponly=True,
        max_age=ADMIN_SESSION_TTL_SEC,
        samesite="lax",
        secure=True,
    )
    return resp


def _connect():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _render(name: str, values: dict, csp: str) -> HTMLResponse:
    text = (STATIC_DIR / name).read_text(encoding="utf-8")
    values = {"ASSET_VERSION": ASSET_VERSION, **values}
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    return HTMLResponse(
        text,
        headers={
            "Content-Security-Policy": csp,
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
        },
    )


# ---------------------------------------------------------------------------
# pages
# ---------------------------------------------------------------------------

@app.get("/healthz", response_class=PlainTextResponse)
def healthz():
    return "ok"


@app.get("/login", response_class=HTMLResponse)
def login(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    modes = _auth_modes()
    if not modes & {"telegram", "token"}:
        raise HTTPException(status_code=404, detail="Login disabled")
    if "telegram" in modes:
        for name, value in (
            ("ADMIN_TELEGRAM_BOT_USERNAME", ADMIN_TELEGRAM_BOT_USERNAME),
            ("ADMIN_PUBLIC_URL", ADMIN_PUBLIC_URL),
            ("ADMIN_SESSION_SECRET", ADMIN_SESSION_SECRET),
            ("ADMIN_TELEGRAM_IDS", ADMIN_TELEGRAM_IDS),
        ):
            if not value:
                return PlainTextResponse(f"{name} is not set", status_code=503)
    if "token" in modes and not ADMIN_TOKEN:
        return PlainTextResponse("ADMIN_TOKEN is not set", status_code=503)

    next_url = _safe_next(request.query_params.get("next", "/"))
    error = (request.query_params.get("error") or "").strip()
    error_html = "<p class='err'>Invalid token. Try again.</p>" if error == "invalid_token" else ""

    token_form = ""
    if "token" in modes:
        token_form = (
            "<form class='token' action='/auth/token' method='post'>"
            "<label for='token'>Admin token</label>"
            "<input id='token' type='password' name='token' autocomplete='current-password' required>"
            f"<input type='hidden' name='next' value='{_esc(next_url)}'>"
            "<button class='btn primary' type='submit'>Log in with token</button>"
            "</form>"
        )
    telegram_widget = ""
    if "telegram" in modes:
        auth_url = f"{ADMIN_PUBLIC_URL}/auth/telegram?{urlencode({'next': next_url})}"
        telegram_widget = (
            "<div class='tg-widget'><script async src='https://telegram.org/js/telegram-widget.js?22' "
            f"data-telegram-login='{_esc(ADMIN_TELEGRAM_BOT_USERNAME)}' data-size='large' data-userpic='false' "
            f"data-auth-url='{_esc(auth_url)}'></script></div>"
        )
    return _render(
        "login.html",
        {
            "ERROR": error_html,
            "TOKEN_FORM": token_form,
            "TELEGRAM_WIDGET": telegram_widget,
            "BOT": _esc(ADMIN_TELEGRAM_BOT_USERNAME or "-"),
            "TTL_H": str(ADMIN_SESSION_TTL_SEC // 3600),
        },
        CSP_LOGIN,
    )


@app.get("/auth/telegram")
def auth_telegram(request: Request):
    if not ADMIN_ENABLED:
        raise HTTPException(status_code=404, detail="Admin disabled")
    if "telegram" not in _auth_modes():
        raise HTTPException(status_code=404, detail="Telegram login disabled")
    if not ADMIN_SESSION_SECRET:
        raise HTTPException(status_code=503, detail="ADMIN_SESSION_SECRET not set")
    payload = dict(request.query_params)
    if not _verify_telegram_payload(payload):
        raise HTTPException(status_code=403, detail="Invalid auth payload")
    if not _is_recent_auth_date(payload):
        raise HTTPException(status_code=403, detail="Expired auth payload")
    try:
        user_id = int(payload.get("id", ""))
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid id")
    # fail closed: an unparsable allow-list must not let every Telegram user in
    if user_id not in _parse_admin_ids(ADMIN_TELEGRAM_IDS):
        raise HTTPException(status_code=403, detail="User not allowed")
    username = payload.get("username")
    name = f"@{username}" if username else (payload.get("first_name") or str(user_id))
    return _session_response(_safe_next(request.query_params.get("next", "/")), user_id, name)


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
    return _session_response(_safe_next(form.get("next") or "/"), 0, "token admin")


@app.get("/logout")
def logout():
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
        if e.status_code == 401:
            return RedirectResponse(url="/login", status_code=302)
        raise
    session = _read_session(request.cookies.get("admin_session", "")) or {}
    name = session.get("name") or "admin"
    return _render(
        "dashboard.html",
        {
            "CSRF": _esc(_csrf_token(request)),
            "USER": _esc(name),
            "AVATAR": _esc((name.lstrip("@")[:1] or "A").upper()),
        },
        CSP_DASHBOARD,
    )


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

def _mask_key(key: str) -> str:
    if not key:
        return ""
    return "••••" + key[-4:]


@app.get("/api/sources")
def api_sources(request: Request):
    _require_auth(request)
    with _connect() as conn:
        sources = data.source_health(conn)
    for s in sources:
        if s["name"] == "cas":
            s["key_hint"] = _mask_key(CAS_API_KEY)
    return {"sources": sources, "server_ts": int(time.time())}


@app.get("/api/overview")
def api_overview(request: Request):
    _require_auth(request)
    with _connect() as conn:
        return data.overview(conn)


@app.get("/api/actions")
def api_actions(request: Request):
    _require_auth(request)
    with _connect() as conn:
        return {"items": data.recent_actions(conn, limit=15)}


@app.get("/api/errors")
def api_errors(request: Request):
    _require_auth(request)
    with _connect() as conn:
        return {"items": data.recent_errors(conn, since_ts=int(time.time()) - 86400, limit=200)}


@app.get("/api/chats")
def api_chats(request: Request):
    _require_auth(request)
    with _connect() as conn:
        chats = data.list_chats(conn, RECHECK_DEFAULTS)
    return {
        "defaults": RECHECK_DEFAULTS,
        "limits": {"max_window_hours": max(1, SEEN_TTL_DAYS * 24)},
        "items": chats,
    }


def _int_or_none(payload: dict, key: str, lo: int, hi: int) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise HTTPException(status_code=400, detail=f"Invalid {key}")
    if value < lo or value > hi:
        raise HTTPException(status_code=400, detail=f"{key} must be between {lo} and {hi}")
    return value


def _bool(payload: dict, key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise HTTPException(status_code=400, detail=f"{key} must be a boolean")
    return int(value)


def validate_settings(payload: dict) -> dict:
    """Maps the JSON body to chat_settings columns; only keys present are changed."""
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="JSON object expected")
    changes: dict = {}
    if "mode" in payload:
        if payload["mode"] not in data.MODES:
            raise HTTPException(status_code=400, detail="mode must be quickban or notify")
        changes["mode"] = payload["mode"]
    if "silent" in payload:
        changes["silent"] = _bool(payload, "silent")
    if "block_channels" in payload:
        changes["block_channels"] = _bool(payload, "block_channels")
    if "recheck" in payload:
        recheck = payload["recheck"]
        if not isinstance(recheck, dict):
            raise HTTPException(status_code=400, detail="recheck must be an object")
        changes["recheck_enabled"] = _bool(recheck, "enabled")
        changes["recheck_interval_sec"] = _int_or_none(recheck, "interval_sec", 60, 86400)
        changes["recheck_window_hours"] = _int_or_none(recheck, "window_hours", 1, max(1, SEEN_TTL_DAYS * 24))
        changes["recheck_max_users"] = _int_or_none(recheck, "max_users", 0, 5000)
    if not changes:
        raise HTTPException(status_code=400, detail="Nothing to update")
    return changes


@app.post("/api/chats/{chat_id}/settings")
async def api_chat_settings(chat_id: int, request: Request):
    _require_write_auth(request)
    try:
        payload = await request.json()
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    changes = validate_settings(payload)
    with _connect() as conn:
        if not data.chat_exists(conn, chat_id):
            raise HTTPException(status_code=404, detail="Chat not found")
        data.update_chat_settings(conn, chat_id, changes)
        chat = next((c for c in data.list_chats(conn, RECHECK_DEFAULTS) if c["chat_id"] == chat_id), None)
    return {"ok": True, "chat": chat}


if __name__ == "__main__":
    uvicorn.run("admin.main:app", host="0.0.0.0", port=ADMIN_PORT)
