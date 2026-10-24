"""HTTP API tests for the multi-tenant lease surface."""
from __future__ import annotations

import json
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import Mock, patch

from scripts.pool_service import ControlServer, LegacyConsumer, make_handler
from tests.test_pool import result
from zenpool.mihomo import MihomoProcess
from zenpool.pool import PoolManager, PoolSettings
from zenpool.store import PoolStore
from zenpool.tenant import LeaseManager, TenantStore


class TestTenantAPI(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.base = root / "base.txt"
        self.opencode = root / "opencode.txt"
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
        self.manager = PoolManager(self.store, self.mihomo, self.base,
                                   settings=PoolSettings(external_controller="127.0.0.1:19094"))
        self.manager.accept_probe([result("a", "8.8.8.8"), result("b", "1.1.1.1")])

        self.tenants = TenantStore(root / "tenants.sqlite3")
        self.project, self.key = self.tenants.create_project("project-a")
        self.tenants.create_target(self.project.id, "site-a")
        self.tenants.ensure_project("opencode", "opencode", "feedback-token")
        self.tenants.create_target("opencode", "opencode")
        self.leases = LeaseManager(self.tenants, self.store, gateway_port=28080,
                                   gateway_password="pw")
        self.token = "feedback-token"
        self.legacy = LegacyConsumer("opencode", "opencode", self.base, self.opencode)
        self.server = ControlServer(
            ("127.0.0.1", 0),
            make_handler(self.manager, self.token, self.leases, self.legacy),
        )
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
        conn = HTTPConnection("127.0.0.1", self.port, timeout=5)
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

    def test_lease_sticky_and_project_status(self):
        status, body = self.request("POST", "/v1/lease",
                                    {"target": "site-a", "session": "user-1",
                                     "ttl_seconds": 120}, self.key)
        self.assertEqual(status, 200)
        first = body
        self.assertEqual(first["project"], self.project.id)
        self.assertTrue(first["proxy"].startswith("http://slot-"))

        status, body = self.request("POST", "/v1/lease",
                                    {"target": "site-a", "session": "user-1"}, self.key)
        self.assertEqual(status, 200)
        self.assertEqual(body["lease_id"], first["lease_id"])
        self.assertTrue(body["reused"])

        status, body = self.request("GET", "/v1/status", token=self.key)
        self.assertEqual(status, 200)
        self.assertEqual(body["leases"], 1)
        self.assertEqual(body["slots"], 1)

    def test_report_ban_rotates_and_status_hides_other_projects(self):
        status, lease = self.request("POST", "/v1/lease",
                                     {"target": "site-a", "session": "user-1"},
                                     self.key)
        self.assertEqual(status, 200)
        status, body = self.request(
            "POST", f"/v1/leases/{lease['lease_id']}/report",
            {"action": "ban", "ttl_seconds": 60, "auto_rotate": True,
             "reason": "ip_abuse"}, self.key,
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["action"], "ban")
        self.assertEqual(len(body["rotated"]), 1)
        self.assertNotEqual(body["rotated"][0]["slot"], lease["slot"])

        status, body = self.request("GET", "/v1/status?target=site-a", token=self.key)
        self.assertEqual(status, 200)
        self.assertEqual(body["targets"]["site-a"]["states"]["ban"], 1)

    def test_invalid_key_and_unknown_target(self):
        status, _ = self.request("POST", "/v1/lease",
                                 {"target": "site-a", "session": "u"}, "bad")
        self.assertEqual(status, 401)
        status, body = self.request("POST", "/v1/lease",
                                    {"target": "missing", "session": "u"}, self.key)
        self.assertEqual(status, 404)
        self.assertEqual(body["error"], "unknown_target")

    def test_legacy_ok_marks_verified_and_filters_proxyfile(self):
        slot = next(m.port for m in self.store.list_members()
                    if m.state.value == "active")
        status, body = self.request(
            "POST", "/report",
            {"slot_port": slot, "status": 200, "ttft_ms": 123}, self.token)
        self.assertEqual(status, 200)
        self.assertEqual(body["action"], "ok")
        member = next(m for m in self.store.list_members() if m.port == slot)
        self.assertGreaterEqual(member.success_count, 1)
        lines = self.opencode.read_text(encoding="utf-8").splitlines()
        self.assertTrue(any(f"slot-{slot}:" in line and line.endswith("#verified")
                            for line in lines))

    def test_legacy_report_does_not_ban_global_slot(self):
        slot = next(m.port for m in self.store.list_members()
                    if m.state.value == "active")
        status, body = self.request(
            "POST", "/report",
            {"slot_port": slot, "status": 429, "headers": {}, "body": "rate limit"},
            self.token,
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["action"], "quota")
        self.assertEqual(self.store.snapshot()["banned"], 0)
        state = self.tenants.state("opencode", "opencode",
                                   next(m.node.id for m in self.store.list_members()
                                        if m.port == slot))
        self.assertIsNotNone(state)
        self.assertEqual(state.state, "quota")


if __name__ == "__main__":
    unittest.main()
