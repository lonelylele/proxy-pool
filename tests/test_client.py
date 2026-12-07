"""End-to-end tests for ZenPoolClient SDK against ControlServer."""
from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from scripts.pool_service import ControlServer, make_handler
from tests.test_pool import result
from zenpool.client import ZenPoolClient, ZenPoolError
from zenpool.mihomo import MihomoProcess
from zenpool.pool import PoolManager, PoolSettings
from zenpool.store import PoolStore
from zenpool.tenant import LeaseManager, TenantStore


class TestZenPoolClient(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.store = PoolStore(root / "pool.sqlite3")
        self.mihomo = Mock(spec=MihomoProcess)
        self.mihomo.apply.return_value = 0.0

        def proxies():
            config = self.mihomo.apply.call_args.args[0]
            return {
                "proxies": {
                    node["name"]: {"name": node["name"]}
                    for node in config.get("proxies", [])
                }
            }

        self.mihomo.proxies.side_effect = proxies
        self._wait_patch = patch("zenpool.pool.wait_ports", return_value=True)
        self._port_patch = patch("zenpool.pool.port_open", return_value=True)
        self._wait_patch.start()
        self._port_patch.start()

        self.manager = PoolManager(
            self.store, self.mihomo, root / "base.txt",
            settings=PoolSettings(
                external_controller="127.0.0.1:19094",
                gateway_host="10.0.0.1",
                gateway_port=28080,
                gateway_password="pw",
            ),
        )
        self.manager.accept_probe([result("a", "8.8.8.8"), result("b", "1.1.1.1")])

        self.tenants = TenantStore(root / "tenants.sqlite3")
        self.project, self.key = self.tenants.create_project("project-a")
        self.tenants.create_target(self.project.id, "site-a")
        self.leases = LeaseManager(
            self.tenants, self.store,
            gateway_host="10.0.0.1",
            gateway_port=28080,
            gateway_password="pw",
        )
        self.server = ControlServer(
            ("127.0.0.1", 0), make_handler(self.manager, self.leases),
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self._wait_patch.stop()
        self._port_patch.stop()
        self.tenants.close()
        self.store.close()
        self.temp.cleanup()

    def test_get_caches_and_uses_custom_gateway_host(self):
        with ZenPoolClient(self.base_url, self.key, target="site-a") as client:
            first = client.get("user-1")
            second = client.get("user-1")
            self.assertEqual(first.lease_id, second.lease_id)
            self.assertIn("@10.0.0.1:28080", first.proxy)
            self.assertTrue(first.lease_proxy.startswith(f"http://{first.lease_id}:pw@10.0.0.1:28080"))
            self.assertEqual(first.proxies["https"], first.lease_proxy)

    def test_report_ban_updates_cache_with_rotated_lease(self):
        with ZenPoolClient(self.base_url, self.key, target="site-a") as client:
            first = client.get("user-1")
            body = client.report(first, "ban", reason="ip_abuse", auto_rotate=True)
            self.assertEqual(len(body["rotated"]), 1)
            # Subsequent get() returns the rotated lease directly from cache.
            after = client.get("user-1")
            self.assertNotEqual(after.lease_id, first.lease_id)
            self.assertNotEqual(after.slot, first.slot)

    def test_rotate_release_and_410_evicts_cache(self):
        with ZenPoolClient(self.base_url, self.key, target="site-a") as client:
            first = client.get("user-1")
            rotated = client.rotate(first)
            self.assertNotEqual(rotated.slot, first.slot)
            self.assertEqual(client.get("user-1").lease_id, rotated.lease_id)

            self.assertTrue(client.release(rotated))
            with self.assertRaises(ZenPoolError) as caught:
                client.report(rotated, "ok")
            self.assertEqual(caught.exception.status, 410)
            self.assertEqual(caught.exception.code, "lease_revoked")

            status = client.status("site-a")
            self.assertEqual(status["leases"], 0)

    def test_direct_proxy_url_helper(self):
        with ZenPoolClient(self.base_url, self.key, target="site-a") as client:
            url = client.direct_proxy_url("user-1", proxy_host="10.0.0.1", proxy_port=28080)
            self.assertTrue(url.startswith("http://site-a~user-1:"))
            self.assertTrue(url.endswith("@10.0.0.1:28080"))


if __name__ == "__main__":
    unittest.main()
