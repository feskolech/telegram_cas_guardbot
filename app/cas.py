import aiohttp
import asyncio
import json
import time


class CASUnavailable(Exception):
    pass


class CASAuthError(CASUnavailable):
    """API key missing, invalid or revoked (HTTP 401/403). Retrying soon will not help."""


class CASCircuitOpen(Exception):
    pass


class CASDisabled(Exception):
    """CAS API lookups are not configured (no CAS_API_KEY)."""


AUTH_COOLDOWN_SEC = 600


class CASClient:
    API_URL = "https://api.cas.chat/check"

    def __init__(
        self,
        session: aiohttp.ClientSession,
        timeout_seconds: int = 7,
        cooldown_seconds: int = 60,
        api_key: str = "",
    ):
        self.session = session
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self.cooldown_seconds = max(1, int(cooldown_seconds))
        self.api_key = (api_key or "").strip()
        self._down_until_ts = 0
        self._last_failure_log_ts = 0
        self._last_failure_sig = ""

    @property
    def enabled(self) -> bool:
        return bool(self.api_key)

    def should_log_failure(self, message: str, interval_sec: int = 60) -> bool:
        """
        Best-effort in-process deduplication of CAS failure logs.
        Logs at most once per interval, or immediately if failure signature changes.
        """
        now = int(time.time())
        sig = (message or "")[:200]
        if sig != self._last_failure_sig:
            self._last_failure_sig = sig
            self._last_failure_log_ts = now
            return True
        if now - self._last_failure_log_ts >= max(1, int(interval_sec)):
            self._last_failure_log_ts = now
            return True
        return False

    def _trip(self, now: int, seconds: int | None = None):
        self._down_until_ts = now + (seconds or self.cooldown_seconds)

    async def is_banned(self, user_id: int) -> bool:
        if not self.enabled:
            raise CASDisabled("CAS_API_KEY is not set")

        now = int(time.time())
        if now < self._down_until_ts:
            raise CASCircuitOpen(f"CAS cooldown until {self._down_until_ts}")

        headers = {"Authorization": f"Bearer {self.api_key}"}
        try:
            async with self.session.get(
                self.API_URL,
                params={"user_id": str(user_id)},
                headers=headers,
                timeout=self.timeout,
            ) as resp:
                if resp.status in (401, 403):
                    body = await resp.text()
                    raise CASAuthError(f"HTTP {resp.status}: {body[:200]}")
                if resp.status != 200:
                    body = await resp.text()
                    raise CASUnavailable(f"HTTP {resp.status}: {body[:200]}")
                data = await resp.json(content_type=None)
        except CASAuthError:
            self._trip(now, max(self.cooldown_seconds, AUTH_COOLDOWN_SEC))
            raise
        except CASUnavailable:
            self._trip(now)
            raise
        except (asyncio.TimeoutError, aiohttp.ClientError, json.JSONDecodeError) as e:
            self._trip(now)
            raise CASUnavailable(f"{type(e).__name__}: {e}") from e
        except Exception as e:
            self._trip(now)
            raise CASUnavailable(f"{type(e).__name__}: {e}") from e

        if not isinstance(data, dict):
            self._trip(now)
            raise CASUnavailable(f"Invalid CAS payload type: {type(data).__name__}")

        if data.get("ok") is not True and data.get("error_code") in (401, 403):
            self._trip(now, max(self.cooldown_seconds, AUTH_COOLDOWN_SEC))
            raise CASAuthError(str(data.get("description") or "API key rejected")[:200])

        # CAS: ok==true + result => record found (CAS banned)
        return bool(data.get("ok") is True and data.get("result"))
