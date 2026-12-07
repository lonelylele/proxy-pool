"""Control API and refresh-schedule tests."""
from __future__ import annotations

import json
import sys
import tempfile
import threading
import unittest
from datetime import datetime
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.pool_service import (  # noqa: E402
    ControlServer,
    load_subscription_urls,
    make_handler,
    next_refresh,
    refresh,
)
from tests.test_pool import result  # noqa: E402
from zenpool.mihomo import MihomoProcess
from zenpool.pool import PoolManager, PoolSettings
from zenpool.store import PoolStore
from zenpool.tenant import LeaseManager, TenantStore


class TestRefreshSchedule(unittest.TestCase):
    def test_chooses_next_same_day_hour(self):
        now = datetime(2026, 10, 20, 10, 0).astimezone()
        self.assertEqual(next_refresh([9, 15], now).hour, 15)

    def test_wraps_to_next_day(self):
        now = datetime(2026, 10, 20, 16, 0).astimezone()
        nxt = next_refresh([9, 15], now)
        self.assertEqual(nxt.day, 21)
        self.assertEqual(nxt.hour, 9)


class TestControlAPI(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.store = PoolStore(root / "pool.sqlite3")
        self.mihomo = Mock(spec=MihomoProcess)
        self.mihomo.apply.return_value = 0.0

        def proxies():
            config = self.mihomo.apply.call_args.args[0]
            return {"proxies": {node["name"]: {"name": node["name"]}
                                for node in config.get("proxies", [])}}

        self.mihomo.proxies.side_effect = proxies
        self._wait_patch = patch("zenpool.pool.wait_ports", return_value=True)
        self._port_patch = patch("zenpool.pool.port_open", return_value=True)
        self._wait_patch.start()
        self._port_patch.start()
        self.manager = PoolManager(self.store, self.mihomo, root / "proxies.txt",
                                   settings=PoolSettings(external_controller="127.0.0.1:19094"))
        with patch("zenpool.pool.wait_ports", return_value=True):
            self.manager.accept_probe([result("a", "8.8.8.8"), result("b", "1.1.1.1")])

        self.tenants = TenantStore(root / "tenants.sqlite3")
        self.project, self.key = self.tenants.create_project("project-a")
        self.tenants.create_target(self.project.id, "site-a")
        self.leases = LeaseManager(self.tenants, self.store, gateway_port=28080,
                                   gateway_password="pw")
        self.server = ControlServer(("127.0.0.1", 0), make_handler(self.manager, self.leases))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self._wait_patch.stop()
        self._port_patch.stop()
        self.tenants.close()
        self.store.close()
        self.temp.cleanup()

    def request(self, method, path, body=None, token=None):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=3)
        payload = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if payload else {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        conn.request(method, path, body=payload, headers=headers)
        response = conn.getresponse()
        raw = response.read()
        data = json.loads(raw) if raw else {}
        conn.close()
        return response.status, data

    def test_status_is_global_snapshot(self):
        status, body = self.request("GET", "/status")
        self.assertEqual(status, 200)
        self.assertEqual(body["active"], 2)
        self.assertNotIn("business_verified", body)

    def test_tenant_api_requires_project_key(self):
        status, _ = self.request("GET", "/v1/status")
        self.assertEqual(status, 401)
        status, _ = self.request("POST", "/v1/lease",
                                 {"target": "site-a", "session": "u"})
        self.assertEqual(status, 401)

    def test_lease_and_status_with_project_key(self):
        status, lease = self.request("POST", "/v1/lease",
                                     {"target": "site-a", "session": "u",
                                      "ttl_seconds": 60}, self.key)
        self.assertEqual(status, 200)
        self.assertTrue(lease["proxy"].startswith("http://slot-"))
        status, body = self.request("GET", "/v1/status?target=site-a", token=self.key)
        self.assertEqual(status, 200)
        self.assertEqual(body["leases"], 1)

    def test_status_url_decodes_target_query(self):
        status, body = self.request("GET", "/v1/status?target=site%2Da", token=self.key)
        self.assertEqual(status, 200)
        self.assertIn("site-a", body["targets"])

    def test_metrics_endpoint_and_status_with_gateway(self):
        fake_gateway = Mock()
        fake_gateway.metrics.return_value = {
            "active_tunnels": 3,
            "total_connections": 10,
            "total_connect": 8,
            "total_http": 2,
            "rejected_407": 1,
            "rejected_429": 0,
            "rejected_503": 0,
            "errors_502": 0,
            "inflight_by_slot": {"31000": 3},
        }
        server = ControlServer(
            ("127.0.0.1", 0),
            make_handler(self.manager, self.leases, fake_gateway),
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        port = server.server_address[1]
        try:
            conn = HTTPConnection("127.0.0.1", port, timeout=3)
            conn.request("GET", "/status")
            resp = conn.getresponse()
            body = json.loads(resp.read())
            self.assertEqual(resp.status, 200)
            self.assertEqual(body["gateway"]["active_tunnels"], 3)

            conn.request("GET", "/metrics")
            mresp = conn.getresponse()
            text = mresp.read().decode("utf-8")
            self.assertEqual(mresp.status, 200)
            self.assertIn("zenpool_slots_active 2", text)
            self.assertIn("zenpool_gateway_active_tunnels 3", text)
            self.assertIn('zenpool_gateway_rejected_total{code="407"} 1', text)
            conn.close()
        finally:
            server.shutdown()
            server.server_close()


class TestSubscriptionAndRefresh(unittest.TestCase):
    def test_load_subscription_urls_strips_bom_and_comments(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "subs.txt"
            path.write_text(
                "\ufeffhttps://sub1.example/a\n# hash comment\n// slash comment\n  https://sub2.example/b  \n",
                encoding="utf-8",
            )
            self.assertEqual(
                load_subscription_urls(path),
                ["https://sub1.example/a", "https://sub2.example/b"],
            )

    def test_refresh_stops_probe_core_when_start_fails(self):
        probe_core = Mock()
        probe_core.start.side_effect = RuntimeError("boom")
        args = Mock(target="https://www.gstatic.com/generate_204", stage1_rounds=1,
                    min_pass_rate=1.0, concurrency=1, samples=1, skip_geo=True)
        with patch("scripts.pool_service.fetch_nodes", return_value=[result("a", "8.8.8.8").node]):
            with self.assertRaises(RuntimeError):
                refresh(Mock(), probe_core, Mock(), Path("dummy.txt"), args)
        probe_core.stop.assert_called_once()

if __name__ == "__main__":
    unittest.main()
