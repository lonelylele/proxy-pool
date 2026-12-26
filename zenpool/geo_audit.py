"""Real exit-country and Google-clean ("防送中") auditing for active ZenPool slots.

Combining both checks eliminates two real-world blind spots:
1. Mislabeled subscription nodes (e.g. a node named ``US-Los Angeles`` whose real
   exit IP is in ``HK``) — caught by checking the actual exit IP country.
2. Google "送中" (an overseas IP whose Google internal geolocation was poisoned
   to ``CN`` or a restricted region) — caught with zero API quota by inspecting
   YouTube's ``INNERTUBE_CONTEXT_GL`` / Premium availability.
"""
from __future__ import annotations

import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable

import requests

from .mihomo import port_open
from .model import SlotState
from .store import PoolStore

__all__ = [
    "GOOGLE_BLOCKED_COUNTRIES",
    "DEFAULT_GOOGLE_PREFERRED",
    "GeoAuditResult",
    "GeoAuditMonitor",
    "parse_youtube_premium_html",
    "evaluate_google_clean",
    "audit_proxy",
]

GOOGLE_BLOCKED_COUNTRIES: frozenset[str] = frozenset({
    "HK", "CN", "MO", "RU", "BY", "IR", "KP", "CU", "SY",
})

DEFAULT_GOOGLE_PREFERRED: tuple[str, ...] = (
    "US", "JP", "TW", "KR", "SG", "GB", "DE", "NL", "FR", "CA", "AU",
)

IPINFO_URL = "https://ipinfo.io/json"
FALLBACK_GEO_URL = "https://api.country.is"
YOUTUBE_PREMIUM_URL = "https://www.youtube.com/premium"
_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_GL_PATTERNS = (
    re.compile(r'"INNERTUBE_CONTEXT_GL"\s*:\s*"([A-Za-z]{2})"'),
    re.compile(r'"gl"\s*:\s*"([A-Za-z]{2})"'),
)


@dataclass(frozen=True)
class GeoAuditResult:
    exit_ip: str = ""
    exit_country: str = ""
    google_gl: str = ""
    google_premium: bool | None = None
    google_clean: bool = False
    sent_to_cn: bool = False
    verdict: str = "UNKNOWN"
    rtt_ms: int = 0
    checked_at: float = 0.0
    error: str = ""


def parse_youtube_premium_html(html: str) -> tuple[str, bool | None]:
    """Extract ``(google_gl, premium_available)`` from YouTube Premium HTML."""
    if not html:
        return "", None
    gl = ""
    for pat in _GL_PATTERNS:
        match = pat.search(html)
        if match:
            gl = match.group(1).upper()
            break
    low = html.lower()
    if (
        "youtube premium is not available in your country" in low
        or "is not available in your country" in low
        or "尚未在您所在的国家/地区推出" in html
        or "在您所在的国家/地区尚未推出" in html
    ):
        return gl, False
    if gl:
        return gl, gl not in ("CN", "RU", "KP", "IR", "SY", "BY")
    return "", None


def evaluate_google_clean(
    exit_country: str,
    google_gl: str,
    google_premium: bool | None,
    *,
    blocked_countries: frozenset[str] = GOOGLE_BLOCKED_COUNTRIES,
) -> tuple[bool, bool, str]:
    """Return ``(google_clean, sent_to_cn, verdict)``.

    Requires BOTH the real exit country and Google's own ``gl`` region to be
    outside ``blocked_countries`` and YouTube Premium to be available.
    """
    cc = (exit_country or "").strip().upper()
    gl = (google_gl or "").strip().upper()

    if gl == "CN":
        return False, True, "SENT_TO_CN"
    if google_premium is False and cc and cc not in blocked_countries:
        return False, True, f"SENT_TO_CN({gl or 'NO_PREM'})"
    if cc in blocked_countries or gl in blocked_countries:
        return False, False, f"GEO_BLOCK({cc or '-'}/{gl or '-'})"
    if google_premium is False:
        return False, False, f"BLOCKED({gl or '-'})"
    if cc and gl and google_premium is True:
        return True, False, "CLEAN"
    return False, False, "UNKNOWN"


def audit_proxy(
    proxy_url: str,
    *,
    timeout: float = 8.0,
    blocked_countries: frozenset[str] = GOOGLE_BLOCKED_COUNTRIES,
    session: requests.Session | None = None,
    ipinfo_url: str = IPINFO_URL,
    fallback_geo_url: str = FALLBACK_GEO_URL,
    youtube_url: str = YOUTUBE_PREMIUM_URL,
) -> GeoAuditResult:
    """Audit one proxy URL for real exit country and Google 送中 status."""
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else {}
    own_session = session is None
    sess = session if session is not None else requests.Session()
    sess.trust_env = False
    now = time.time()
    try:
        # 1. Real exit IP & country (with automatic fallback if ipinfo rate-limits)
        t0 = time.monotonic()
        exit_ip = ""
        exit_cc = ""
        geo_err = ""
        geo_urls = [ipinfo_url]
        if fallback_geo_url and ipinfo_url == IPINFO_URL:
            geo_urls.append(fallback_geo_url)
        for url in geo_urls:
            try:
                r1 = sess.get(
                    url,
                    proxies=proxies,
                    timeout=timeout,
                    headers={"User-Agent": "curl/8.0"},
                )
                try:
                    if r1.ok:
                        data = r1.json()
                        if isinstance(data, dict):
                            exit_ip = str(data.get("ip") or exit_ip).strip()
                            exit_cc = str(data.get("country") or "").strip().upper()
                            if exit_cc:
                                geo_err = ""
                                break
                    else:
                        geo_err = f"geo_http_{r1.status_code}"
                finally:
                    r1.close()
            except Exception as exc:
                geo_err = f"geo:{type(exc).__name__}"

        if not exit_cc and geo_err:
            return GeoAuditResult(
                exit_ip=exit_ip,
                rtt_ms=int((time.monotonic() - t0) * 1000),
                checked_at=now,
                verdict="NET_ERROR",
                error=geo_err,
            )

        # 2. Google 送中 check via YouTube Premium GL (zero API quota)
        t1 = time.monotonic()
        google_gl = ""
        prem_ok: bool | None = None
        yt_err = ""
        try:
            r2 = sess.get(
                youtube_url,
                proxies=proxies,
                timeout=max(timeout, 10.0),
                headers={
                    "User-Agent": _BROWSER_UA,
                    "Accept-Language": "en-US,en;q=0.9",
                    "Cookie": "SOCS=CAI",
                },
            )
            try:
                if r2.ok:
                    google_gl, prem_ok = parse_youtube_premium_html(r2.text[:400_000])
                else:
                    yt_err = f"yt_http_{r2.status_code}"
            finally:
                r2.close()
        except Exception as exc:
            yt_err = f"yt:{type(exc).__name__}"

        rtt_ms = int((time.monotonic() - t1) * 1000)
        if yt_err and not exit_cc:
            return GeoAuditResult(
                exit_ip=exit_ip,
                rtt_ms=rtt_ms,
                checked_at=now,
                verdict="NET_ERROR",
                error=yt_err,
            )

        clean, sent_to_cn, verdict = evaluate_google_clean(
            exit_cc, google_gl, prem_ok, blocked_countries=blocked_countries,
        )
        if yt_err and verdict == "UNKNOWN":
            verdict = "NET_ERROR"
        return GeoAuditResult(
            exit_ip=exit_ip,
            exit_country=exit_cc,
            google_gl=google_gl,
            google_premium=prem_ok,
            google_clean=clean,
            sent_to_cn=sent_to_cn,
            verdict=verdict,
            rtt_ms=rtt_ms,
            checked_at=now,
            error=yt_err,
        )
    finally:
        if own_session:
            sess.close()


class GeoAuditMonitor(threading.Thread):
    """Background auditor populating ``exit_country`` and ``google_clean`` on active slots."""

    def __init__(
        self,
        pool: PoolStore,
        *,
        interval: float = 900.0,
        initial_delay: float = 5.0,
        timeout: float = 8.0,
        workers: int = 6,
        blocked_countries: frozenset[str] = GOOGLE_BLOCKED_COUNTRIES,
        auditor: Callable[[str], GeoAuditResult] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> None:
        super().__init__(name="slot-geo-audit", daemon=True)
        self.pool = pool
        self.interval = max(30.0, interval)
        self.initial_delay = max(0.0, initial_delay)
        self.timeout = max(2.0, timeout)
        self.workers = max(1, workers)
        self.blocked_countries = blocked_countries
        self._auditor = auditor
        self.log = log or (lambda _msg: None)
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._lock = threading.Lock()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def trigger_now(self) -> dict:
        """Run one audit pass synchronously (safe for control API / tests)."""
        return self.run_once()

    def run(self) -> None:
        if self.initial_delay > 0 and self._stop.wait(self.initial_delay):
            return
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception as exc:  # pragma: no cover - defensive loop
                self.log(f"geo audit error: {type(exc).__name__}: {exc}")
            self._wake.clear()
            self._wake.wait(self.interval)

    def _audit_one(self, port: int) -> GeoAuditResult:
        proxy_url = f"http://127.0.0.1:{port}"
        if self._auditor is not None:
            return self._auditor(proxy_url)
        if not port_open(port, timeout=1.0):
            return GeoAuditResult(checked_at=time.time(), verdict="PORT_CLOSED", error="port_closed")
        return audit_proxy(proxy_url, timeout=self.timeout, blocked_countries=self.blocked_countries)

    def run_once(self) -> dict:
        with self._lock:
            members = [
                m for m in self.pool.list_members(include_banned=False)
                if m.port is not None and m.state is SlotState.ACTIVE
            ]
            if not members:
                return {"total": 0, "clean": 0, "sent_to_cn": 0, "blocked": 0, "errors": 0}

            with ThreadPoolExecutor(max_workers=self.workers) as executor:
                results = list(executor.map(lambda m: (m, self._audit_one(m.port)), members))

            clean_cnt = 0
            sent_cn_cnt = 0
            blocked_cnt = 0
            err_cnt = 0
            flagged: list[str] = []

            for member, res in results:
                if res.verdict in ("NET_ERROR", "PORT_CLOSED"):
                    # Transient network glitch: keep previous known audit instead of wiping it.
                    err_cnt += 1
                    continue
                clean_flag = 1 if res.google_clean else 0
                self.pool.update_geo_audit(
                    member.node.id,
                    exit_country=res.exit_country,
                    google_gl=res.google_gl,
                    google_clean=clean_flag,
                    checked_at=res.checked_at or time.time(),
                )
                if res.google_clean:
                    clean_cnt += 1
                elif res.sent_to_cn:
                    sent_cn_cnt += 1
                    flagged.append(f"slot-{member.port}({res.exit_country or '-'}/{res.google_gl or '-'},CN)")
                else:
                    blocked_cnt += 1
                    flagged.append(f"slot-{member.port}({res.exit_country or '-'}/{res.google_gl or '-'})")

            extra = f" flagged=[{', '.join(flagged[:6])}]" if flagged else ""
            self.log(
                f"geo audit: {clean_cnt}/{len(members)} google-clean, "
                f"sent-to-cn={sent_cn_cnt}, blocked={blocked_cnt}, errors={err_cnt}{extra}"
            )
            return {
                "total": len(members),
                "clean": clean_cnt,
                "sent_to_cn": sent_cn_cnt,
                "blocked": blocked_cnt,
                "errors": err_cnt,
            }
