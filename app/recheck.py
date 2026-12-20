def resolve_recheck_policy(
    settings: dict,
    default_interval_sec: int,
    default_window_hours: int,
    default_max_users: int,
) -> dict:
    interval_sec = int(settings.get("interval_sec") or default_interval_sec)
    window_hours = int(settings.get("window_hours") or default_window_hours)
    max_users = settings.get("max_users")
    max_users = default_max_users if max_users is None else int(max_users)
    return {
        "enabled": bool(settings.get("enabled", True)),
        "interval_sec": max(60, interval_sec),
        "window_hours": max(1, window_hours),
        "max_users": max(0, max_users),
        "last_run_ts": int(settings.get("last_run_ts") or 0),
    }


def should_run_recheck(now: int, last_run_ts: int, interval_sec: int) -> bool:
    return last_run_ts <= 0 or (now - last_run_ts) >= max(60, int(interval_sec))
