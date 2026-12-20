import html


def _esc(value: object) -> str:
    # user-controlled strings (names, channel titles) must never be rendered as HTML:
    # a spammer named `<a href="...">` would otherwise get a clickable link from the bot
    return html.escape(str(value), quote=True)


def cas_link(user_id: int) -> str:
    return f"https://cas.chat/query?u={int(user_id)}"


def _details(user_id: int, source: str) -> str:
    if source == "cas":
        return f" Details: <a href=\"{cas_link(user_id)}\">CAS record</a>."
    return ""


def msg_notify(full_name: str, user_id: int, reason: str, source: str = "") -> str:
    return (
        f"⚠️ Suspicious account detected: <b>{_esc(full_name)}</b> (ID: <code>{int(user_id)}</code>). "
        f"Reason: <b>{_esc(reason)}</b>.{_details(user_id, source)}"
    )


def msg_banned(full_name: str, user_id: int, reason: str, source: str = "") -> str:
    return (
        f"🛡 Removed <b>{_esc(full_name)}</b> (ID: <code>{int(user_id)}</code>) — "
        f"Reason: <b>{_esc(reason)}</b>.{_details(user_id, source)}"
    )


def msg_channel_notify(title: str, channel_id: int) -> str:
    return (
        f"⚠️ Message posted on behalf of a foreign channel: <b>{_esc(title)}</b> "
        f"(ID: <code>{int(channel_id)}</code>)."
    )


def msg_channel_banned(title: str, channel_id: int) -> str:
    return (
        f"🛡 Blocked channel <b>{_esc(title)}</b> (ID: <code>{int(channel_id)}</code>) "
        "from posting in this chat."
    )


def msg_mode_set(mode: str) -> str:
    return f"✅ Mode set to: <b>{_esc(mode)}</b>"


def msg_unban_ok(target_id: int) -> str:
    return f"✅ <code>{int(target_id)}</code> added to whitelist for this chat (bot will ignore)."


def msg_not_admin() -> str:
    return "⛔ This command is available only for chat administrators."
