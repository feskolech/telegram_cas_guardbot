import aiohttp
import asyncio
import json
import time
from urllib.parse import urlsplit


class CASUnavailable(Exception):
    pass


class CASAuthError(CASUnavailable):
    """API key missing, invalid or revoked (HTTP 401/403). Retrying soon will not help."""


class CASCircuitOpen(Exception):
    pass


class CASDisabled(Exception):
    """CAS API lookups are not configured (no CAS_API_KEY)."""


class _Transient(Exception):
    """A failure worth one immediate retry (redirect, 5xx, network)."""


AUTH_COOLDOWN_SEC = 600
# delays before each retry of a transient failure
RETRY_DELAYS_SEC = (0.3, 1.0, 2.0)


def _describe_body(body: str) -> str:
    """Short, log-friendly description of a non-JSON response body."""
    text = (body or "").strip()
    if text[:200].lower().lstrip().startswith(("<!doctype", "<html")):
        return "HTML page"
    return text[:200]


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

    async def _request(self, user_id: int) -> dict:
        # Since 2026-12 CAS's edge redirects ~30% of new connections to the
        # combot.org website, and a keep-alive connection that got redirected
        # keeps getting redirected. A fresh connection per call avoids getting stuck.
        headers = {"Authorization": f"Bearer {self.api_key}", "Connection": "close"}
        try:
            async with self.session.get(
                self.API_URL,
                params={"user_id": str(user_id)},
                headers=headers,
                timeout=self.timeout,
                # a redirect here means CAS's edge sent us to the website, not an answer
                allow_redirects=False,
            ) as resp:
                status = resp.status
                if status in (401, 403):
                    raise CASAuthError(f"HTTP {status}: {_describe_body(await resp.text())}")
                if 300 <= status < 400:
                    location = resp.headers.get("Location", "")
                    host = urlsplit(location).hostname or "unknown host"
                    raise _Transient(f"HTTP {status}: redirect to {host}")
                if status >= 500:
                    raise _Transient(f"HTTP {status}: {_describe_body(await resp.text())}")
                if status != 200:
                    raise CASUnavailable(f"HTTP {status}: {_describe_body(await resp.text())}")
                data = await resp.json(content_type=None)
        except (CASUnavailable, _Transient):
            raise
        except json.JSONDecodeError as e:
            raise _Transient(f"invalid JSON: {e}") from e
        except (asyncio.TimeoutError, aiohttp.ClientError) as e:
            raise _Transient(f"{type(e).__name__}: {e}") from e
        except Exception as e:
            raise CASUnavailable(f"{type(e).__name__}: {e}") from e

        if not isinstance(data, dict):
            raise CASUnavailable(f"Invalid CAS payload type: {type(data).__name__}")
        if data.get("ok") is not True and data.get("error_code") in (401, 403):
            raise CASAuthError(str(data.get("description") or "API key rejected")[:200])
        return data

    async def is_banned(self, user_id: int) -> bool:
        if not self.enabled:
            raise CASDisabled("CAS_API_KEY is not set")

        now = int(time.time())
        if now < self._down_until_ts:
            raise CASCircuitOpen(f"CAS cooldown until {self._down_until_ts}")

        # redirects, 5xx and network errors are retried a few times before
        # giving up and opening the circuit breaker
        data: dict | None = None
        last_error: CASUnavailable | None = None
        for attempt in range(1 + len(RETRY_DELAYS_SEC)):
            if attempt:
                await asyncio.sleep(RETRY_DELAYS_SEC[attempt - 1])
            try:
                data = await self._request(user_id)
                last_error = None
                break
            except CASAuthError:
                self._trip(now, max(self.cooldown_seconds, AUTH_COOLDOWN_SEC))
                raise
            except _Transient as e:
                last_error = CASUnavailable(str(e))
            except CASUnavailable as e:
                last_error = e
                break

        if last_error is not None:
            self._trip(now)
            raise last_error

        # CAS: ok==true + result => record found (CAS banned)
        return bool(data.get("ok") is True and data.get("result"))
