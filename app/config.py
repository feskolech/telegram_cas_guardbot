from dataclasses import dataclass
import os
from dotenv import load_dotenv

load_dotenv()


def parse_duration(s: str) -> int:
    """
    '30m' -> 1800, '1h' -> 3600, '1d' -> 86400, '45s' -> 45
    """
    s = (s or "").strip().lower()
    if not s:
        raise ValueError("Empty duration")

    num = ""
    unit = ""
    for ch in s:
        if ch.isdigit():
            num += ch
        else:
            unit += ch

    if not num or unit not in {"s", "m", "h", "d"}:
        raise ValueError(f"Invalid duration format: {s}")

    n = int(num)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
    return n * mult


def parse_bool(value: str | None, default: bool = False) -> bool:
    if value is None or not value.strip():
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def parse_id_list(value: str | None) -> tuple[int, ...]:
    out: list[int] = []
    for item in (value or "").split(","):
        item = item.strip()
        if not item:
            continue
        try:
            out.append(int(item))
        except ValueError:
            continue
    return tuple(out)


@dataclass(frozen=True)
class Config:
    bot_token: str
    db_path: str
    banned_log_path: str

    recheck_interval_sec: int
    recheck_window_hours: int
    recheck_max_users: int

    message_cache_limit: int
    seen_ttl_days: int

    http_timeout_seconds: int
    lols_cache_ttl_sec: int
    lols_cooldown_sec: int
    cas_cache_ttl_sec: int
    cas_cooldown_sec: int

    cas_api_key: str = ""

    alert_chat_ids: tuple[int, ...] = ()
    source_alert_after_sec: int = 1800
    source_probe_interval_sec: int = 600

    error_log_ttl_days: int = 14
    action_log_ttl_days: int = 180

    check_rate_limit_per_min: int = 5


def load_config() -> Config:
    seen_ttl_days = int(os.getenv("SEEN_TTL_DAYS", "7"))
    alert_ids = parse_id_list(os.getenv("ALERT_CHAT_IDS"))
    if not alert_ids:
        # fall back to dashboard admins: they are the people who own the bot
        alert_ids = parse_id_list(os.getenv("ADMIN_TELEGRAM_IDS"))
    return Config(
        bot_token=os.environ["BOT_TOKEN"],
        db_path=os.getenv("DB_PATH", "/data/bot.sqlite3"),
        banned_log_path=os.getenv("BANNED_LOG_PATH", "/data/banned.txt"),

        recheck_interval_sec=parse_duration(os.getenv("RECHECK_INTERVAL", "15m")),
        recheck_window_hours=int(os.getenv("RECHECK_WINDOW_HOURS", str(seen_ttl_days * 24))),
        recheck_max_users=int(os.getenv("RECHECK_MAX_USERS", "0")),

        message_cache_limit=int(os.getenv("MESSAGE_CACHE_LIMIT", "50")),
        seen_ttl_days=seen_ttl_days,

        http_timeout_seconds=int(os.getenv("HTTP_TIMEOUT_SECONDS", "15")),
        lols_cache_ttl_sec=parse_duration(os.getenv("LOLS_CACHE_TTL", "1h")),
        lols_cooldown_sec=int(os.getenv("LOLS_COOLDOWN_SEC", "60")),
        cas_cache_ttl_sec=parse_duration(os.getenv("CAS_CACHE_TTL", "10m")),
        cas_cooldown_sec=int(os.getenv("CAS_COOLDOWN_SEC", "60")),

        cas_api_key=os.getenv("CAS_API_KEY", "").strip(),

        alert_chat_ids=alert_ids,
        source_alert_after_sec=parse_duration(os.getenv("SOURCE_ALERT_AFTER", "30m")),
        source_probe_interval_sec=parse_duration(os.getenv("SOURCE_PROBE_INTERVAL", "10m")),

        error_log_ttl_days=int(os.getenv("ERROR_LOG_TTL_DAYS", "14")),
        action_log_ttl_days=int(os.getenv("ACTION_LOG_TTL_DAYS", "180")),

        check_rate_limit_per_min=int(os.getenv("CHECK_RATE_LIMIT_PER_MIN", "5")),
    )
