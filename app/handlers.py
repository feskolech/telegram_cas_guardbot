import asyncio
import html
import time
from collections import defaultdict, deque
from typing import Awaitable, Callable

from aiogram import Router, F, Bot
from aiogram.types import Message, ChatMemberUpdated
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter

from .db import DB, MODE_NOTIFY, MODE_QUICKBAN
from .texts import (
    msg_notify,
    msg_banned,
    msg_channel_notify,
    msg_channel_banned,
    msg_mode_set,
    msg_unban_ok,
    msg_not_admin,
)
from .cas import CASClient, CASCircuitOpen, CASDisabled
from .lols import LolsClient, LolsCircuitOpen
from .health import SourceHealth, format_status_line
from .recheck import resolve_recheck_policy

router = Router()

# Telegram service account that posts on behalf of anonymous group admins
GROUP_ANONYMOUS_BOT_ID = 1087968824
DELETE_BATCH_SIZE = 100
MAX_RETRY_AFTER_SEC = 30
LINKED_CHAT_CACHE_TTL_SEC = 3600

REASON_LOLS = "lols.bot API (record found)"
REASON_CAS = "CAS API (record found)"
REASON_CHANNEL = "foreign channel post"


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------

def _source_result(state: str, cached: bool = False, detail: str = "") -> dict:
    return {"state": state, "cached": cached, "detail": detail}


def _parse_check_target(message: Message):
    usage = "Usage: /check <userid> or reply with /check"
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) > 1:
        try:
            target_id = int(parts[1].strip())
        except ValueError:
            return None, usage
        if target_id <= 0:
            return None, usage
        return target_id, None

    reply = message.reply_to_message
    if reply and reply.from_user:
        if reply.from_user.id > 0:
            return reply.from_user.id, None

    return None, usage


def _format_check_source(label: str, result: dict) -> str:
    state = result["state"]
    if state in ("banned", "clear"):
        suffix = "cache" if result["cached"] else "live"
        return f"{label}: <b>{state}</b> ({suffix})"
    detail = html.escape(result.get("detail") or state)
    if state == "disabled":
        return f"{label}: <b>disabled</b> ({detail})"
    return f"{label}: <b>unavailable</b> ({detail})"


def _is_moderated_chat(chat) -> bool:
    return getattr(chat, "type", None) in {"group", "supergroup"}


def _clean_log_field(value: str) -> str:
    return str(value).replace("\t", " ").replace("\r", " ").replace("\n", " ")


def append_audit_line(log_path: str, chat_id: int, user_id: int, full_name: str, mode: str, reason: str, action: str):
    """
    action: "notify" or "quickban"
    """
    ts = int(time.time())
    line = (
        f"{ts}\tchat={chat_id}\tuser={user_id}\tname={_clean_log_field(full_name)}"
        f"\tmode={mode}\taction={action}\treason={_clean_log_field(reason)}\n"
    )
    try:
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(line)
    except Exception:
        pass


def format_duration(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"


def format_stats_line(total: int, notify_count: int, quickban_count: int, unique_users: int) -> str:
    return (
        f"total={total}, notify={notify_count}, quickban={quickban_count}, unique_users={unique_users}"
    )


class SlidingWindowLimiter:
    """In-memory per-key rate limit: at most `limit` hits per `window_sec`."""

    def __init__(self, limit: int, window_sec: int = 60, clock=time.monotonic):
        self.limit = max(1, int(limit))
        self.window_sec = window_sec
        self.clock = clock
        self._hits: dict[int, deque] = defaultdict(deque)

    def allow(self, key: int) -> bool:
        now = self.clock()
        q = self._hits[key]
        while q and now - q[0] >= self.window_sec:
            q.popleft()
        if len(q) >= self.limit:
            return False
        q.append(now)
        return True


async def tg_call(
    db: DB,
    chat_id: int | None,
    user_id: int | None,
    call: Callable[[], Awaitable[object]],
    log_errors: bool = True,
) -> bool:
    """
    Runs a Telegram API call. Waits once on flood control, logs any other API error.
    Returns True on success.
    """
    for attempt in range(2):
        try:
            await call()
            return True
        except TelegramRetryAfter as e:
            if attempt == 0 and e.retry_after <= MAX_RETRY_AFTER_SEC:
                await asyncio.sleep(e.retry_after)
                continue
            if log_errors:
                await db.add_error_log("telegram", chat_id, user_id, f"{type(e).__name__}: {e}")
            return False
        except TelegramAPIError as e:
            if log_errors:
                await db.add_error_log("telegram", chat_id, user_id, f"{type(e).__name__}: {e}")
            return False
    return False


async def is_admin(bot: Bot, message: Message) -> bool:
    chat = message.chat
    # anonymous admins post as the group itself
    if message.sender_chat is not None and message.sender_chat.id == chat.id:
        return True
    if not message.from_user:
        return False
    try:
        m = await bot.get_chat_member(chat.id, message.from_user.id)
    except TelegramAPIError:
        return False
    return m.status in ("administrator", "creator")


async def _require_group_admin(message: Message, bot: Bot) -> bool:
    if not _is_moderated_chat(message.chat):
        await message.reply("This command works only in groups.")
        return False
    if not await is_admin(bot, message):
        await message.reply(msg_not_admin())
        return False
    return True


_linked_chat_cache: dict[int, tuple[float, int | None]] = {}


async def _linked_chat_id(bot: Bot, chat_id: int) -> int | None:
    now = time.monotonic()
    hit = _linked_chat_cache.get(chat_id)
    if hit and now - hit[0] < LINKED_CHAT_CACHE_TTL_SEC:
        return hit[1]
    try:
        info = await bot.get_chat(chat_id)
        linked = getattr(info, "linked_chat_id", None)
    except TelegramAPIError:
        linked = None
    _linked_chat_cache[chat_id] = (now, linked)
    return linked


# ---------------------------------------------------------------------------
# detection
# ---------------------------------------------------------------------------

async def check_user(
    chat_id: int,
    user_id: int,
    lols: LolsClient,
    cas: CASClient,
    db: DB,
    lols_cache_ttl_sec: int,
    cas_cache_ttl_sec: int,
    health: SourceHealth | None = None,
) -> tuple[bool, str, str]:
    """
    Returns (flagged, reason, source)
    """
    lols_result = await _check_lols_source(user_id, lols, db, lols_cache_ttl_sec, log_errors=True, health=health)
    if lols_result["state"] == "banned":
        return True, REASON_LOLS, "lols"

    cas_result = await _check_cas_source(user_id, cas, db, cas_cache_ttl_sec, log_errors=True, health=health)
    if cas_result["state"] == "banned":
        return True, REASON_CAS, "cas"
    return False, "", ""


async def _check_lols_source(
    user_id: int,
    lols: LolsClient,
    db: DB,
    cache_ttl_sec: int,
    log_errors: bool,
    health: SourceHealth | None = None,
) -> dict:
    now = int(time.time())
    cached = await db.get_lols_cache(user_id)
    if cached:
        last_ts, is_banned = cached
        if now - last_ts < cache_ttl_sec:
            return _source_result("banned" if is_banned else "clear", cached=True)

    try:
        is_banned = await lols.is_banned(user_id)
    except LolsCircuitOpen:
        return _source_result("unavailable", detail="cooldown active")
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        if health:
            await health.record_failure("lols", err)
        msg = f"LOLS down: {err}"
        if log_errors and lols.should_log_failure(msg, interval_sec=60):
            await db.add_error_log("lols", None, None, msg)
        return _source_result("unavailable", detail=msg)

    if health:
        await health.record_ok("lols")
    await db.set_lols_cache(user_id, is_banned)
    return _source_result("banned" if is_banned else "clear", cached=False)


async def _check_cas_source(
    user_id: int,
    cas: CASClient,
    db: DB,
    cache_ttl_sec: int,
    log_errors: bool,
    health: SourceHealth | None = None,
) -> dict:
    now = int(time.time())
    cached = await db.get_cas_cache(0, user_id)
    if cached:
        last_ts, is_banned = cached
        if now - last_ts < cache_ttl_sec:
            return _source_result("banned" if is_banned else "clear", cached=True)

    try:
        is_banned = await cas.is_banned(user_id)
    except CASDisabled as e:
        if health:
            await health.record_disabled("cas", str(e))
        return _source_result("disabled", detail=str(e))
    except CASCircuitOpen:
        return _source_result("unavailable", detail="cooldown active")
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        if health:
            await health.record_failure("cas", err)
        msg = f"CAS down: {err}"
        if log_errors and cas.should_log_failure(msg, interval_sec=60):
            await db.add_error_log("cas", None, None, msg)
        return _source_result("unavailable", detail=msg)

    if health:
        await health.record_ok("cas")
    await db.set_cas_cache(0, user_id, is_banned)
    return _source_result("banned" if is_banned else "clear", cached=False)


async def inspect_user(
    chat_id: int,
    user_id: int,
    lols: LolsClient,
    cas: CASClient,
    db: DB,
    lols_cache_ttl_sec: int,
    cas_cache_ttl_sec: int,
    health: SourceHealth | None = None,
) -> dict:
    lols_result = await _check_lols_source(user_id, lols, db, lols_cache_ttl_sec, log_errors=False, health=health)
    cas_result = await _check_cas_source(user_id, cas, db, cas_cache_ttl_sec, log_errors=False, health=health)
    whitelisted = await db.is_whitelisted(chat_id, user_id)
    actioned = await db.is_actioned(chat_id, user_id)

    flagged = lols_result["state"] == "banned" or cas_result["state"] == "banned"
    inconclusive = (not flagged) and (
        lols_result["state"] == "unavailable" or cas_result["state"] == "unavailable"
    )
    final_source = ""
    final_reason = ""
    if lols_result["state"] == "banned":
        final_source = "lols"
        final_reason = REASON_LOLS
    elif cas_result["state"] == "banned":
        final_source = "cas"
        final_reason = REASON_CAS

    return {
        "user_id": user_id,
        "lols": lols_result,
        "cas": cas_result,
        "whitelisted": whitelisted,
        "actioned": actioned,
        "flagged": flagged,
        "inconclusive": inconclusive,
        "final_source": final_source,
        "final_reason": final_reason,
        "would_act": flagged and not whitelisted and not actioned,
    }


# ---------------------------------------------------------------------------
# actions
# ---------------------------------------------------------------------------

async def delete_messages(bot: Bot, db: DB, chat_id: int, user_id: int, message_ids: list[int]):
    for i in range(0, len(message_ids), DELETE_BATCH_SIZE):
        chunk = message_ids[i:i + DELETE_BATCH_SIZE]
        ok = await tg_call(db, chat_id, user_id, lambda c=chunk: bot.delete_messages(chat_id, c))
        if ok:
            continue
        # batch rejected: fall back to one by one, without flooding error_log
        for mid in chunk:
            await tg_call(db, chat_id, user_id, lambda m=mid: bot.delete_message(chat_id, m), log_errors=False)


async def act_on_spammer(
    bot: Bot,
    db: DB,
    chat_id: int,
    user_id: int,
    full_name: str,
    mode: str,
    reason: str,
    source: str,
    log_path: str,
    cache_limit: int,
):
    if await db.is_whitelisted(chat_id, user_id):
        return
    if await db.is_actioned(chat_id, user_id):
        return
    # atomic guard against parallel handlers
    if not await db.try_mark_actioned(chat_id, user_id):
        return

    if mode == MODE_NOTIFY:
        append_audit_line(log_path, chat_id, user_id, full_name, mode, reason, action="notify")
        await db.add_action_log(chat_id, user_id, action="notify", mode=mode, reason=reason, source=source)
        await tg_call(
            db, chat_id, user_id,
            lambda: bot.send_message(
                chat_id,
                msg_notify(full_name, user_id, reason, source),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            ),
        )
        return

    # quickban: only record the action once Telegram accepted the ban,
    # otherwise release the mark so the next message retries it
    banned = await tg_call(db, chat_id, user_id, lambda: bot.ban_chat_member(chat_id, user_id))
    if not banned:
        await db.unmark_actioned(chat_id, user_id)
        return

    append_audit_line(log_path, chat_id, user_id, full_name, mode, reason, action="quickban")
    await db.add_action_log(chat_id, user_id, action="quickban", mode=mode, reason=reason, source=source)

    msg_ids = await db.get_cached_messages(chat_id, user_id)
    if msg_ids:
        await delete_messages(bot, db, chat_id, user_id, msg_ids)
    await db.clear_cached_messages(chat_id, user_id)

    if not await db.get_silent(chat_id):
        await tg_call(
            db, chat_id, user_id,
            lambda: bot.send_message(
                chat_id,
                msg_banned(full_name, user_id, reason, source),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            ),
        )


async def handle_sender_chat(message: Message, bot: Bot, db: DB, log_path: str):
    """
    Messages posted on behalf of a chat (anonymous admin, linked channel, or any
    public channel the sender owns). Only foreign channels are actioned, and only
    when the chat enabled /blockchannels.
    """
    chat_id = message.chat.id
    sender = message.sender_chat
    if sender is None or sender.id == chat_id:
        return  # anonymous admin
    if getattr(message, "is_automatic_forward", False):
        return  # auto-forward from the linked channel
    if not await db.get_block_channels(chat_id):
        return
    if sender.id == await _linked_chat_id(bot, chat_id):
        return
    if await db.is_whitelisted(chat_id, sender.id):
        return

    title = sender.title or sender.username or str(sender.id)
    mode = await db.get_mode(chat_id)

    if mode == MODE_NOTIFY:
        if not await db.try_mark_actioned(chat_id, sender.id):
            return
        append_audit_line(log_path, chat_id, sender.id, title, mode, REASON_CHANNEL, action="notify")
        await db.add_action_log(chat_id, sender.id, action="notify", mode=mode, reason=REASON_CHANNEL, source="channel")
        await tg_call(
            db, chat_id, sender.id,
            lambda: bot.send_message(chat_id, msg_channel_notify(title, sender.id), parse_mode=ParseMode.HTML),
        )
        return

    # quickban: always remove the post, ban the channel once
    await tg_call(db, chat_id, sender.id, lambda: bot.delete_message(chat_id, message.message_id))
    if not await db.try_mark_actioned(chat_id, sender.id):
        return
    banned = await tg_call(db, chat_id, sender.id, lambda: bot.ban_chat_sender_chat(chat_id, sender.id))
    if not banned:
        await db.unmark_actioned(chat_id, sender.id)
        return
    append_audit_line(log_path, chat_id, sender.id, title, mode, REASON_CHANNEL, action="quickban")
    await db.add_action_log(chat_id, sender.id, action="quickban", mode=mode, reason=REASON_CHANNEL, source="channel")
    if not await db.get_silent(chat_id):
        await tg_call(
            db, chat_id, sender.id,
            lambda: bot.send_message(chat_id, msg_channel_banned(title, sender.id), parse_mode=ParseMode.HTML),
        )


# ---------------------------------------------------------------------------
# commands
# ---------------------------------------------------------------------------

@router.message(Command("notify"))
async def cmd_notify(message: Message, bot: Bot, db: DB):
    if not await _require_group_admin(message, bot):
        return
    await db.set_mode(message.chat.id, MODE_NOTIFY)
    await message.reply(msg_mode_set(MODE_NOTIFY), parse_mode=ParseMode.HTML)


@router.message(Command("quickban"))
async def cmd_quickban(message: Message, bot: Bot, db: DB):
    if not await _require_group_admin(message, bot):
        return
    await db.set_mode(message.chat.id, MODE_QUICKBAN)
    await message.reply(msg_mode_set(MODE_QUICKBAN), parse_mode=ParseMode.HTML)


@router.message(Command("silent"))
async def cmd_silent(message: Message, bot: Bot, db: DB):
    if not await _require_group_admin(message, bot):
        return

    mode = await db.get_mode(message.chat.id)
    if mode != MODE_QUICKBAN:
        await message.reply("⛔ /silent is available only in quickban mode.")
        return

    new_val = not await db.get_silent(message.chat.id)
    await db.set_silent(message.chat.id, new_val)
    await message.reply(
        f"✅ Silent mode is now: <b>{'on' if new_val else 'off'}</b>",
        parse_mode=ParseMode.HTML,
    )


@router.message(Command("blockchannels"))
async def cmd_blockchannels(message: Message, bot: Bot, db: DB):
    if not await _require_group_admin(message, bot):
        return
    new_val = not await db.get_block_channels(message.chat.id)
    await db.set_block_channels(message.chat.id, new_val)
    await message.reply(
        f"✅ Blocking posts from foreign channels: <b>{'on' if new_val else 'off'}</b>\n"
        "Anonymous admins and the linked channel are never affected.",
        parse_mode=ParseMode.HTML,
    )


@router.message(Command("unban"))
async def cmd_unban(message: Message, bot: Bot, db: DB):
    if not await _require_group_admin(message, bot):
        return

    usage = "Usage: /unban <userid or channel id>"
    parts = (message.text or "").split()
    if len(parts) < 2:
        await message.reply(usage)
        return
    try:
        target_id = int(parts[1])
    except ValueError:
        await message.reply(usage)
        return

    chat_id = message.chat.id
    await db.add_whitelist(chat_id, target_id)
    if target_id < 0:
        await tg_call(db, chat_id, target_id, lambda: bot.unban_chat_sender_chat(chat_id, target_id), log_errors=False)
    else:
        await tg_call(
            db, chat_id, target_id,
            lambda: bot.unban_chat_member(chat_id, target_id, only_if_banned=True),
            log_errors=False,
        )

    await message.reply(msg_unban_ok(target_id), parse_mode=ParseMode.HTML)


@router.message(Command("check"))
async def cmd_check(
    message: Message,
    bot: Bot,
    db: DB,
    lols: LolsClient,
    cas: CASClient,
    health: SourceHealth,
    check_limiter: SlidingWindowLimiter,
    lols_cache_ttl_sec: int,
    cas_cache_ttl_sec: int,
):
    if not message.from_user:
        return
    if _is_moderated_chat(message.chat):
        if not await is_admin(bot, message):
            await message.reply(msg_not_admin())
            return
    elif not check_limiter.allow(message.from_user.id):
        await message.reply("⏳ Too many checks, try again in a minute.")
        return

    target_id, error_text = _parse_check_target(message)
    if error_text:
        await message.reply(error_text)
        return

    result = await inspect_user(
        message.chat.id,
        target_id,
        lols,
        cas,
        db,
        lols_cache_ttl_sec,
        cas_cache_ttl_sec,
        health=health,
    )

    if result["flagged"]:
        detection = f"<b>flagged</b> via <b>{html.escape(result['final_source'])}</b>"
        reason = html.escape(result["final_reason"])
    elif result["inconclusive"]:
        detection = "<b>inconclusive</b>"
        reason = "one or more remote sources are unavailable"
    else:
        detection = "<b>clean</b>"
        reason = "-"

    text = (
        "🔎 Check result\n"
        f"User: <code>{target_id}</code>\n"
        f"Detection: {detection}\n"
        f"Reason: <b>{reason}</b>\n"
        f"Whitelisted: <b>{'yes' if result['whitelisted'] else 'no'}</b>\n"
        f"Already actioned: <b>{'yes' if result['actioned'] else 'no'}</b>\n"
        f"Would act now: <b>{'yes' if result['would_act'] else 'no'}</b>\n"
        f"{_format_check_source('LOLS', result['lols'])}\n"
        f"{_format_check_source('CAS', result['cas'])}"
    )
    await message.reply(text, parse_mode=ParseMode.HTML)


@router.message(Command("status"))
async def cmd_status(
    message: Message,
    bot: Bot,
    db: DB,
    health: SourceHealth,
    recheck_interval_sec: int,
    recheck_window_hours: int,
    recheck_max_users: int,
    seen_ttl_days: int,
    lols_cache_ttl_sec: int,
    cas_cache_ttl_sec: int,
):
    if not message.from_user and not message.sender_chat:
        return
    now = int(time.time())
    sources = "\n".join(format_status_line(st, now) for st in health.snapshot())

    if not _is_moderated_chat(message.chat):
        await message.reply(f"🟢 Bot status: online\n\n<b>Sources</b>\n{sources}", parse_mode=ParseMode.HTML)
        return
    if not await is_admin(bot, message):
        await message.reply(msg_not_admin())
        return

    chat_id = message.chat.id
    mode = await db.get_mode(chat_id)
    silent = await db.get_silent(chat_id)
    block_channels = await db.get_block_channels(chat_id)
    recheck_policy = resolve_recheck_policy(
        await db.get_chat_recheck_settings(chat_id),
        default_interval_sec=recheck_interval_sec,
        default_window_hours=recheck_window_hours,
        default_max_users=recheck_max_users,
    )
    text = (
        "🟢 Bot status: online\n"
        f"Mode: <b>{mode}</b>\n"
        f"Silent: <b>{'on' if silent else 'off'}</b>\n"
        f"Block foreign channels: <b>{'on' if block_channels else 'off'}</b>\n"
        f"Recheck enabled: <b>{'yes' if recheck_policy['enabled'] else 'no'}</b>\n"
        f"Recheck interval: <b>{format_duration(recheck_policy['interval_sec'])}</b>\n"
        f"Recheck watch window: <b>{recheck_policy['window_hours']}h</b>\n"
        f"Recheck max users/run: <b>{recheck_policy['max_users'] if recheck_policy['max_users'] > 0 else 'all'}</b>\n"
        f"LOLS cache TTL: <b>{format_duration(lols_cache_ttl_sec)}</b>\n"
        f"CAS cache TTL: <b>{format_duration(cas_cache_ttl_sec)}</b>\n"
        f"Seen TTL: <b>{seen_ttl_days}d</b>\n\n"
        f"<b>Sources</b>\n{sources}"
    )
    await message.reply(text, parse_mode=ParseMode.HTML)


@router.message(Command("stats"))
async def cmd_stats(message: Message, bot: Bot, db: DB):
    if not await _require_group_admin(message, bot):
        return
    chat_id = message.chat.id
    now = int(time.time())
    day = now - 86400
    week = now - 7 * 86400
    month = now - 30 * 86400

    d_total, d_notify, d_quickban, d_users = await db.get_action_stats(chat_id, day)
    w_total, w_notify, w_quickban, w_users = await db.get_action_stats(chat_id, week)
    m_total, m_notify, m_quickban, m_users = await db.get_action_stats(chat_id, month)

    text = (
        "📊 Actions stats\n"
        f"Last 24h: <b>{format_stats_line(d_total, d_notify, d_quickban, d_users)}</b>\n"
        f"Last 7d: <b>{format_stats_line(w_total, w_notify, w_quickban, w_users)}</b>\n"
        f"Last 30d: <b>{format_stats_line(m_total, m_notify, m_quickban, m_users)}</b>"
    )
    await message.reply(text, parse_mode=ParseMode.HTML)


# ---------------------------------------------------------------------------
# events
# ---------------------------------------------------------------------------

@router.chat_member()
async def on_chat_member_update(
    event: ChatMemberUpdated,
    bot: Bot,
    db: DB,
    cas: CASClient,
    lols: LolsClient,
    health: SourceHealth,
    cache_limit: int,
    banned_log_path: str,
    lols_cache_ttl_sec: int,
    cas_cache_ttl_sec: int,
):
    if not _is_moderated_chat(event.chat):
        return

    # user joined becomes member/restricted
    if event.new_chat_member.status not in ("member", "restricted"):
        return

    joining = event.new_chat_member.user
    if joining.is_bot:
        return
    chat_id = event.chat.id
    if event.chat.title:
        await db.upsert_chat_info(chat_id, event.chat.title)
    user_id = joining.id
    full_name = joining.full_name or str(user_id)

    await db.touch_seen(chat_id, user_id)

    if await db.is_whitelisted(chat_id, user_id):
        return
    if await db.is_actioned(chat_id, user_id):
        return

    flagged, reason, source = await check_user(
        chat_id, user_id, lols, cas, db, lols_cache_ttl_sec, cas_cache_ttl_sec, health=health,
    )
    if not flagged:
        return

    await act_on_spammer(
        bot=bot,
        db=db,
        chat_id=chat_id,
        user_id=user_id,
        full_name=full_name,
        mode=await db.get_mode(chat_id),
        reason=reason,
        source=source,
        log_path=banned_log_path,
        cache_limit=cache_limit,
    )


@router.message(F.from_user)
async def on_any_message(
    message: Message,
    bot: Bot,
    db: DB,
    cas: CASClient,
    lols: LolsClient,
    health: SourceHealth,
    cache_limit: int,
    banned_log_path: str,
    lols_cache_ttl_sec: int,
    cas_cache_ttl_sec: int,
):
    if not _is_moderated_chat(message.chat):
        return

    chat_id = message.chat.id
    if message.chat.title:
        await db.upsert_chat_info(chat_id, message.chat.title)

    # posted on behalf of a chat: from_user is a Telegram service account, not a person
    if message.sender_chat is not None:
        await handle_sender_chat(message, bot, db, banned_log_path)
        return
    if message.from_user.is_bot or message.from_user.id == GROUP_ANONYMOUS_BOT_ID:
        return

    user_id = message.from_user.id
    full_name = message.from_user.full_name or str(user_id)

    await db.touch_seen(chat_id, user_id)

    # cache message_id for deletions
    await db.add_message_id(chat_id, user_id, message.message_id, cache_limit)

    if await db.is_whitelisted(chat_id, user_id):
        return
    if await db.is_actioned(chat_id, user_id):
        return

    flagged, reason, source = await check_user(
        chat_id, user_id, lols, cas, db, lols_cache_ttl_sec, cas_cache_ttl_sec, health=health,
    )
    if not flagged:
        return

    await act_on_spammer(
        bot=bot,
        db=db,
        chat_id=chat_id,
        user_id=user_id,
        full_name=full_name,
        mode=await db.get_mode(chat_id),
        reason=reason,
        source=source,
        log_path=banned_log_path,
        cache_limit=cache_limit,
    )
