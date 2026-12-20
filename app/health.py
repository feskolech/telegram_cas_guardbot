"""
Tracks whether each detection source (lols.bot API, CAS API) is answering,
so an outage is visible in /status and the admin dashboard and is reported
to the bot owners instead of silently degrading protection.
"""
import html
import time
from dataclasses import dataclass, asdict

STATUS_OK = "ok"
STATUS_DOWN = "down"
STATUS_DISABLED = "disabled"
STATUS_UNKNOWN = "unknown"

SOURCE_LABELS = {
    "lols": "lols.bot API",
    "cas": "CAS API",
}

# write last_ok/last_attempt timestamps at most this often while nothing changes
PERSIST_THROTTLE_SEC = 60


@dataclass
class SourceState:
    name: str
    status: str = STATUS_UNKNOWN
    last_ok_ts: int = 0
    last_attempt_ts: int = 0
    last_error: str = ""
    last_error_ts: int = 0
    down_since: int = 0
    alerted: bool = False

    def to_dict(self) -> dict:
        return asdict(self)


class SourceHealth:
    def __init__(self, db, names=("lols", "cas"), clock=time.time):
        self.db = db
        self.clock = clock
        self.states: dict[str, SourceState] = {n: SourceState(n) for n in names}
        self._last_persist: dict[str, int] = {}

    def _now(self) -> int:
        return int(self.clock())

    async def load(self):
        if self.db is None:
            return
        for row in await self.db.get_source_health():
            name = row["name"]
            if name not in self.states:
                continue
            self.states[name] = SourceState(
                name=name,
                status=row["status"],
                last_ok_ts=row["last_ok_ts"],
                last_attempt_ts=row["last_attempt_ts"],
                last_error=row["last_error"],
                last_error_ts=row["last_error_ts"],
                down_since=row["down_since"],
                alerted=row["alerted"],
            )

    async def _persist(self, st: SourceState, force: bool):
        if self.db is None:
            return
        now = self._now()
        if not force and now - self._last_persist.get(st.name, 0) < PERSIST_THROTTLE_SEC:
            return
        self._last_persist[st.name] = now
        await self.db.upsert_source_health(st.to_dict())

    async def record_ok(self, name: str):
        st = self.states[name]
        now = self._now()
        changed = st.status != STATUS_OK
        st.status = STATUS_OK
        st.last_ok_ts = now
        st.last_attempt_ts = now
        st.down_since = 0
        # `alerted` stays set until the recovery message is sent
        await self._persist(st, force=changed)

    async def record_failure(self, name: str, error: str):
        st = self.states[name]
        now = self._now()
        error = (error or "unknown error")[:300]
        changed = st.status != STATUS_DOWN or st.last_error != error
        if st.status != STATUS_DOWN:
            st.down_since = now
        st.status = STATUS_DOWN
        st.last_attempt_ts = now
        st.last_error = error
        st.last_error_ts = now
        await self._persist(st, force=changed)

    async def record_disabled(self, name: str, reason: str):
        st = self.states[name]
        if st.status == STATUS_DISABLED and st.last_error == reason:
            return
        st.status = STATUS_DISABLED
        st.last_error = reason
        st.down_since = 0
        st.alerted = False
        await self._persist(st, force=True)

    def needs_probe(self, name: str, probe_interval_sec: int) -> bool:
        st = self.states[name]
        return self._now() - st.last_attempt_ts >= probe_interval_sec

    def pending_alerts(self, alert_after_sec: int) -> list[tuple[str, str]]:
        """
        Returns [(source, kind)] where kind is 'down' or 'recovered'.
        """
        now = self._now()
        out = []
        for st in self.states.values():
            if st.status == STATUS_DOWN and not st.alerted and st.down_since and now - st.down_since >= alert_after_sec:
                out.append((st.name, "down"))
            elif st.status == STATUS_OK and st.alerted:
                out.append((st.name, "recovered"))
        return out

    async def mark_alerted(self, name: str, alerted: bool):
        st = self.states[name]
        st.alerted = alerted
        await self._persist(st, force=True)

    def snapshot(self) -> list[dict]:
        return [st.to_dict() for st in self.states.values()]


def format_ago(seconds: int) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h {seconds % 3600 // 60}m"
    return f"{seconds // 86400}d {seconds % 86400 // 3600}h"


def format_status_line(st: dict, now: int) -> str:
    label = SOURCE_LABELS.get(st["name"], st["name"])
    status = st["status"]
    if status == STATUS_OK:
        ago = format_ago(now - st["last_ok_ts"]) if st["last_ok_ts"] else "-"
        return f"🟢 {label}: ok (last answer {ago} ago)"
    if status == STATUS_DOWN:
        since = format_ago(now - st["down_since"]) if st["down_since"] else "?"
        err = html.escape(st["last_error"][:120] or "unknown error")
        return f"🔴 {label}: <b>down for {since}</b> — <code>{err}</code>"
    if status == STATUS_DISABLED:
        return f"⚪ {label}: disabled ({html.escape(st['last_error'] or 'not configured')})"
    return f"⚪ {label}: no data yet"


def format_alert(st: dict, kind: str, now: int) -> str:
    label = SOURCE_LABELS.get(st["name"], st["name"])
    if kind == "down":
        since = format_ago(now - st["down_since"]) if st["down_since"] else "?"
        err = html.escape(st["last_error"][:300] or "unknown error")
        return (
            f"🚨 <b>{label} is down</b> for {since}.\n"
            f"Last error: <code>{err}</code>\n"
            "Spam detection is running with fewer sources until it recovers."
        )
    return f"✅ <b>{label} recovered</b>. Detection is back to full strength."
