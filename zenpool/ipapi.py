"""出口 IP 采样与受配额保护的 geo 查询。"""
from __future__ import annotations

import ipaddress
import threading
import time
from dataclasses import replace
from typing import Callable

import requests

from .model import Geo
from .quota import IpApiQuota, _int_header

__all__ = ["ExitIPClient", "EXIT_URLS", "GEO_URL", "looks_like_ip"]

# 公共服务仍有使用限制；限制并发、采样次数和重试。ip-api 不作出口探测兜底。
EXIT_URLS = ("https://api.ipify.org", "https://icanhazip.com", "http://api.ipify.org")
GEO_URL = (
    "http://ip-api.com/json/{ip}"
    "?fields=status,message,country,countryCode,as,isp,org,hosting,proxy,mobile"
)
GEO_TTL = 7 * 24 * 3600.0


def looks_like_ip(text: str) -> bool:
    try:
        ipaddress.ip_address(text.strip())
        return True
    except ValueError:
        return False


class ExitIPClient:
    """出口采样每次使用独立连接；geo 查询和缓存串行受锁保护。"""

    def __init__(self, *, quota: IpApiQuota | None = None, timeout: float = 6.0,
                 session: requests.Session | None = None, exit_urls: tuple[str, ...] = EXIT_URLS,
                 clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.quota = quota or IpApiQuota()
        self.timeout = timeout
        self.exit_urls = exit_urls
        self._sleep = sleep
        self._clock = clock
        self._geo_cache: dict[str, tuple[float, Geo]] = {}
        self._geo_lock = threading.Lock()
        self._injected_session = session is not None
        self.session = session if session is not None else requests.Session()
        self.session.trust_env = False

    def detect(self, proxy: str | None, *, timeout: float | None = None,
               max_urls: int = 2) -> str:
        """通过指定 slot 探测出口。新采样建立新连接，失败返回空串。"""
        proxies = {"http": proxy, "https": proxy} if proxy else {}
        session = self.session if self._injected_session else requests.Session()
        session.trust_env = False
        try:
            for url in self.exit_urls[:max(1, max_urls)]:
                try:
                    resp = session.get(url, proxies=proxies, timeout=timeout or self.timeout)
                except requests.RequestException:
                    continue
                try:
                    if not resp.ok:
                        continue
                    lines = (resp.text or "").strip().splitlines()
                    candidate = lines[0].strip() if lines else ""
                    if looks_like_ip(candidate):
                        address = ipaddress.ip_address(candidate)
                        if address.is_global:
                            return str(address)
                finally:
                    if hasattr(resp, "close"):
                        resp.close()
            return ""
        finally:
            if not self._injected_session:
                session.close()

    def geo(self, ip: str) -> Geo:
        """命中缓存不发请求；长时间被限流时返回空元数据。"""
        with self._geo_lock:
            return self._geo_locked(ip)

    def _geo_locked(self, ip: str) -> Geo:
        if not looks_like_ip(ip):
            return Geo(ip=ip)
        hit = self._geo_cache.get(ip)
        if hit and hit[0] > self._clock():
            return replace(hit[1], cached=True)
        # 等待后必须重新占用令牌，不能直接发请求。
        for _ in range(100):
            wait = self.quota.acquire()
            if wait == 0:
                break
            if wait > 30:
                return Geo(ip=ip)
            self._sleep(wait)
        else:
            return Geo(ip=ip)
        geo = self._fetch_geo(ip)
        if geo is not None:
            self._geo_cache[ip] = (self._clock() + GEO_TTL, geo)
            return geo
        return Geo(ip=ip)

    def _fetch_geo(self, ip: str) -> Geo | None:
        try:
            resp = self.session.get(GEO_URL.format(ip=ip), timeout=self.timeout)
        except requests.RequestException:
            return None
        self.quota.observe(resp.headers)
        if resp.status_code == 429:
            self.quota.on_429(ttl=_int_header(resp.headers, "x-ttl"))
            return None
        if not resp.ok:
            return None
        try:
            data = resp.json()
        except ValueError:
            return None
        if not isinstance(data, dict) or data.get("status") != "success":
            return None
        return Geo(ip=ip, country=str(data.get("country") or ""),
                   country_code=str(data.get("countryCode") or ""),
                   asn=str(data.get("as") or ""),
                   isp=str(data.get("isp") or data.get("org") or ""),
                   is_hosting=bool(data.get("hosting")))
