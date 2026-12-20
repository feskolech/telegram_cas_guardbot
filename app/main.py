import asyncio
import logging
import os
import time
import aiohttp

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode

from .config import Config, load_config
from .db import DB
from .cas import CASClient, CASCircuitOpen, CASDisabled
from .lols import LolsClient, LolsCircuitOpen
from .health import SourceHealth, format_alert
from .recheck import resolve_recheck_policy, should_run_recheck
from .scheduler import run_periodic
from .handlers import router, check_user, act_on_spammer, tg_call, SlidingWindowLimiter

log = logging.getLogger("cas-guard")

HEARTBEAT_PATH = os.getenv("HEARTBEAT_PATH", "/tmp/cas-guard-heartbeat")
# Telegram's own service account: always exists, never banned; a cheap probe target
PROBE_USER_ID = 777000


def write_heartbeat():
    try:
        with open(HEARTBEAT_PATH, "w", encoding="utf-8") as f:
            f.write(str(int(time.time())))
    except OSError:
        pass


async def probe_sources(cfg: Config, health: SourceHealth, lols: LolsClient, cas: CASClient):
    """
    Detection calls only happen when users write, so a quiet bot would never notice
    a dead source. Probe each source when it has not been called for a while.
    """
    if health.needs_probe("lols", cfg.source_probe_interval_sec):
        try:
            await lols.is_banned(PROBE_USER_ID)
            await health.record_ok("lols")
        except LolsCircuitOpen:
            pass
        except Exception as e:
            await health.record_failure("lols", f"{type(e).__name__}: {e}")

    if not cas.enabled:
        await health.record_disabled("cas", "CAS_API_KEY is not set")
    elif health.needs_probe("cas", cfg.source_probe_interval_sec):
        try:
            await cas.is_banned(PROBE_USER_ID)
            await health.record_ok("cas")
        except (CASCircuitOpen, CASDisabled):
            pass
        except Exception as e:
            await health.record_failure("cas", f"{type(e).__name__}: {e}")


async def send_source_alerts(cfg: Config, bot: Bot, db: DB, health: SourceHealth):
    if not cfg.alert_chat_ids:
        return
    now = int(time.time())
    for name, kind in health.pending_alerts(cfg.source_alert_after_sec):
        st = health.states[name].to_dict()
        text = format_alert(st, kind, now)
        delivered = False
        for chat_id in cfg.alert_chat_ids:
            ok = await tg_call(db, chat_id, None, lambda c=chat_id: bot.send_message(c, text, parse_mode=ParseMode.HTML))
            delivered = delivered or ok
        if delivered:
            await health.mark_alerted(name, kind == "down")
            log.warning("Source alert sent: %s %s", name, kind)


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    cfg = load_config()

    bot = Bot(
        token=cfg.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )

    dp = Dispatcher()
    dp.include_router(router)

    db = DB(cfg.db_path)
    await db.open()

    health = SourceHealth(db)
    await health.load()

    session = aiohttp.ClientSession()
    lols = LolsClient(session, timeout_seconds=cfg.http_timeout_seconds, cooldown_seconds=cfg.lols_cooldown_sec)
    cas = CASClient(
        session,
        timeout_seconds=cfg.http_timeout_seconds,
        cooldown_seconds=cfg.cas_cooldown_sec,
        api_key=cfg.cas_api_key,
    )
    if not cas.enabled:
        log.warning("CAS_API_KEY is not set: CAS lookups are disabled, only lols.bot is used")
    if not cfg.alert_chat_ids:
        log.warning("ALERT_CHAT_IDS / ADMIN_TELEGRAM_IDS not set: source outage alerts are disabled")

    # DI values for handlers
    dp.workflow_data.update(
        db=db,
        cas=cas,
        lols=lols,
        health=health,
        check_limiter=SlidingWindowLimiter(cfg.check_rate_limit_per_min, 60),
        cache_limit=cfg.message_cache_limit,
        banned_log_path=cfg.banned_log_path,
        recheck_interval_sec=cfg.recheck_interval_sec,
        recheck_window_hours=cfg.recheck_window_hours,
        recheck_max_users=cfg.recheck_max_users,
        seen_ttl_days=cfg.seen_ttl_days,
        lols_cache_ttl_sec=cfg.lols_cache_ttl_sec,
        cas_cache_ttl_sec=cfg.cas_cache_ttl_sec,
    )

    async def task_health():
        write_heartbeat()
        await probe_sources(cfg, health, lols, cas)
        await send_source_alerts(cfg, bot, db, health)

    async def task_prune():
        now = int(time.time())
        await db.prune_seen_users(now - cfg.seen_ttl_days * 86400)
        await db.prune_logs(
            error_min_ts=now - cfg.error_log_ttl_days * 86400,
            action_min_ts=(now - cfg.action_log_ttl_days * 86400) if cfg.action_log_ttl_days > 0 else None,
        )

    async def task_recheck_seen():
        now = int(time.time())
        for chat in await db.list_recheck_chats():
            policy = resolve_recheck_policy(
                chat,
                default_interval_sec=cfg.recheck_interval_sec,
                default_window_hours=cfg.recheck_window_hours,
                default_max_users=cfg.recheck_max_users,
            )
            if not policy["enabled"]:
                continue
            if not should_run_recheck(now, policy["last_run_ts"], policy["interval_sec"]):
                continue

            chat_id = int(chat["chat_id"])
            first_seen_min_ts = now - policy["window_hours"] * 3600
            try:
                seen = await db.list_seen_users_for_recheck(chat_id, first_seen_min_ts, policy["max_users"])
                if seen:
                    log.debug(
                        "Recheck: chat=%s users=%s interval=%ss window=%sh limit=%s",
                        chat_id, len(seen), policy["interval_sec"], policy["window_hours"],
                        policy["max_users"] or "all",
                    )

                for _, user_id, _, _ in seen:
                    try:
                        if await db.is_whitelisted(chat_id, user_id):
                            continue
                        if await db.is_actioned(chat_id, user_id):
                            continue

                        flagged, reason, source = await check_user(
                            chat_id, user_id, lols, cas, db,
                            cfg.lols_cache_ttl_sec, cfg.cas_cache_ttl_sec, health=health,
                        )
                        if not flagged:
                            continue

                        full_name = str(user_id)
                        try:
                            member = await bot.get_chat_member(chat_id, user_id)
                            full_name = member.user.full_name or full_name
                        except Exception:
                            pass

                        await act_on_spammer(
                            bot=bot,
                            db=db,
                            chat_id=chat_id,
                            user_id=user_id,
                            full_name=full_name,
                            mode=await db.get_mode(chat_id),
                            reason=reason,
                            source=source,
                            log_path=cfg.banned_log_path,
                            cache_limit=cfg.message_cache_limit,
                        )
                    except Exception:
                        log.exception("Failed to recheck user chat=%s user=%s", chat_id, user_id)
                await db.mark_chat_recheck_run(chat_id, now)
            except Exception:
                log.exception("Failed to recheck chat=%s", chat_id)

    log.info("Starting bot polling...")
    write_heartbeat()

    tasks = [
        asyncio.create_task(run_periodic("health", 60, task_health)),
        asyncio.create_task(run_periodic("prune", 3600, task_prune)),
        asyncio.create_task(run_periodic("recheck_seen", 60, task_recheck_seen)),
    ]

    try:
        await dp.start_polling(bot)
    finally:
        for t in tasks:
            t.cancel()
        await session.close()
        await db.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
