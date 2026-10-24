"""Control API and twice-daily schedule tests."""
from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime
from http.client import HTTPConnection
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.pool_service import ControlServer, make_handler, next_refresh  # noqa: E402
from tests.test_pool import result  # noqa: E402
from zenpool.mihomo import MihomoProcess
from zenpool.pool import PoolManager, PoolSettings
from zenpool.store import PoolStore
from unittest.mock import Mock, patch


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
        self.token = "unit-test-feedback-token"
        self.server = ControlServer(("127.0.0.1", 0), make_handler(self.manager, self.token))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self._wait_patch.stop()
        self._port_patch.stop()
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
        data = json.loads(response.read())
        conn.close()
        return response.status, data

    def test_status_is_local_public_pool_snapshot(self):
        status, body = self.request("GET", "/status")
        self.assertEqual(status, 200)
        self.assertFalse(body["business_verified"])
        self.assertEqual(body["active"], 2)

    def test_report_requires_token(self):
        status, body = self.request("POST", "/report", {"slot_port": 31000, "status": 200})
        self.assertEqual(status, 401)

    def test_report_validates_slot_and_reports_s3_without_ban(self):
        slot = next(m.port for m in self.store.list_members() if m.state.value == "active")
        status, body = self.request(
            "POST", "/report",
            {"slot_port": slot, "status": 429, "headers": {}, "body": "rate limit", "model": "free-model"},
            self.token,
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["signal"], "s3")
        self.assertEqual(self.store.snapshot()["banned"], 0)

    def test_unassigned_slot_is_ignored_not_fatal(self):
        status, body = self.request("POST", "/report", {"slot_port": 1, "status": 200}, self.token)
        self.assertEqual(status, 200)
        self.assertEqual(body["ignored"], "unassigned_slot")


if __name__ == "__main__":
    unittest.main()
