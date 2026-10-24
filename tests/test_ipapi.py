"""出口 IP 客户端单测（§4.2(a) / P0-5）。

不发真实请求：注入 FakeSession。
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.ipapi import ExitIPClient, looks_like_ip  # noqa: E402
from zenpool.quota import IpApiQuota  # noqa: E402


class FakeResponse:
    def __init__(self, status=200, text="", payload=None, headers=None):
        self.status_code = status
        self.ok = 200 <= status < 400
        self.text = text
        self._payload = payload
        self.headers = headers or {}

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeSession:
    def __init__(self, routes):
        self.routes = routes          # url -> FakeResponse 或 可调用对象
        self.calls = []
        self.trust_env = True

    def get(self, url, proxies=None, timeout=None):
        self.calls.append((url, proxies))
        route = self.routes.get(url)
        if route is None:
            import requests

            raise requests.ConnectionError(f"no route for {url}")
        return route() if callable(route) else route


class TestLooksLikeIP(unittest.TestCase):
    def test_ipv4(self):
        self.assertTrue(looks_like_ip("104.28.163.234"))

    def test_ipv6(self):
        self.assertTrue(looks_like_ip("2606:4700::1"))

    def test_garbage(self):
        self.assertFalse(looks_like_ip("<html>"))
        self.assertFalse(looks_like_ip(""))


class TestDetect(unittest.TestCase):
    def test_uses_first_working_url(self):
        session = FakeSession({"https://api.ipify.org": FakeResponse(text="1.2.3.4\n")})
        client = ExitIPClient(session=session)
        self.assertEqual(client.detect("http://127.0.0.1:30000"), "1.2.3.4")

    def test_falls_through_to_next_url(self):
        session = FakeSession(
            {
                "https://api.ipify.org": FakeResponse(status=500, text="boom"),
                "https://icanhazip.com": FakeResponse(text="5.6.7.8"),
            }
        )
        client = ExitIPClient(session=session)
        self.assertEqual(client.detect(None), "5.6.7.8")

    def test_returns_empty_when_all_fail(self):
        client = ExitIPClient(session=FakeSession({}))
        self.assertEqual(client.detect(None), "")

    def test_rejects_non_ip_body(self):
        """有的节点会把拦截页 200 返回，不能被当成出口 IP。"""
        session = FakeSession(
            {
                "https://api.ipify.org": FakeResponse(text="<html>blocked</html>"),
                "https://icanhazip.com": FakeResponse(text="9.9.9.9"),
            }
        )
        client = ExitIPClient(session=session)
        self.assertEqual(client.detect(None), "9.9.9.9")

    def test_passes_proxy_to_session(self):
        session = FakeSession({"https://api.ipify.org": FakeResponse(text="1.1.1.1")})
        client = ExitIPClient(session=session)
        client.detect("http://127.0.0.1:30001")
        _, proxies = session.calls[0]
        self.assertEqual(proxies["http"], "http://127.0.0.1:30001")

    def test_direct_has_empty_proxies(self):
        """proxy=None 必须是直连，不能退回系统代理。"""
        session = FakeSession({"https://api.ipify.org": FakeResponse(text="1.1.1.1")})
        client = ExitIPClient(session=session)
        client.detect(None)
        _, proxies = session.calls[0]
        self.assertEqual(proxies, {})

    def test_injected_session_disables_env_proxy_too(self):
        client = ExitIPClient(session=FakeSession({}))
        self.assertFalse(client.session.trust_env)

    def test_private_address_is_not_an_exit(self):
        client = ExitIPClient(session=FakeSession({
            "https://api.ipify.org": FakeResponse(text="127.0.0.1"),
            "https://icanhazip.com": FakeResponse(text="8.8.8.8")}))
        self.assertEqual(client.detect(None), "8.8.8.8")

    def test_default_session_disables_env_proxy(self):
        """P0-5：不关 trust_env，出口探测会静默全错。"""
        client = ExitIPClient()
        self.assertFalse(client.session.trust_env)


class TestGeo(unittest.TestCase):
    GEO_OK = {
        "status": "success",
        "query": "1.2.3.4",
        "country": "United States",
        "countryCode": "US",
        "as": "AS13335 Cloudflare, Inc.",
        "isp": "Cloudflare",
        "org": "Cloudflare",
        "hosting": True,
    }

    def _client(self, routes, **kw):
        quota = kw.pop("quota", IpApiQuota())
        return ExitIPClient(
            session=FakeSession(routes),
            quota=quota,
            sleep=lambda _s: None,
            **kw,
        )

    def test_parses_fields(self):
        client = self._client(
            {"http://ip-api.com/json/1.2.3.4?fields=status,message,country,countryCode,"
             "as,isp,org,hosting,proxy,mobile": FakeResponse(payload=self.GEO_OK)}
        )
        geo = client.geo("1.2.3.4")
        self.assertEqual(geo.country_code, "US")
        self.assertTrue(geo.is_hosting)
        self.assertIn("Cloudflare", geo.asn)

    def test_cached_second_call_is_free(self):
        url = ("http://ip-api.com/json/1.2.3.4?fields=status,message,country,countryCode,"
               "as,isp,org,hosting,proxy,mobile")
        session = FakeSession({url: FakeResponse(payload=self.GEO_OK)})
        client = ExitIPClient(session=session, sleep=lambda _s: None)
        client.geo("1.2.3.4")
        geo = client.geo("1.2.3.4")
        self.assertTrue(geo.cached)
        self.assertEqual(len(session.calls), 1)

    def test_429_blocks_quota(self):
        url = ("http://ip-api.com/json/1.2.3.4?fields=status,message,country,countryCode,"
               "as,isp,org,hosting,proxy,mobile")
        quota = IpApiQuota()
        client = ExitIPClient(
            session=FakeSession({url: FakeResponse(status=429, headers={"X-Ttl": "30"})}),
            quota=quota,
            sleep=lambda _s: None,
        )
        geo = client.geo("1.2.3.4")
        self.assertEqual(geo.ip, "1.2.3.4")
        self.assertEqual(geo.country_code, "")
        self.assertEqual(quota.total_429, 1)
        self.assertGreater(quota.blocked_for(), 0)

    def test_waiting_for_quota_reacquires_token_before_fetch(self):
        from tests.test_quota import FakeClock
        clock = FakeClock()
        quota = IpApiQuota(clock=clock)
        quota.acquire()  # 用掉初始令牌
        url = ("http://ip-api.com/json/1.2.3.4?fields=status,message,country,countryCode,"
               "as,isp,org,hosting,proxy,mobile")
        client = ExitIPClient(session=FakeSession({url: FakeResponse(payload=self.GEO_OK)}),
                              quota=quota, sleep=clock.advance, clock=clock)
        client.geo("1.2.3.4")
        self.assertEqual(len(client.session.calls), 1)
        self.assertGreater(quota.acquire(), 0)

    def test_invalid_ip_never_calls_api(self):
        session = FakeSession({})
        client = ExitIPClient(session=session, sleep=lambda _s: None)
        geo = client.geo("not-an-ip")
        self.assertEqual(geo.ip, "not-an-ip")
        self.assertEqual(session.calls, [])


if __name__ == "__main__":
    unittest.main()
