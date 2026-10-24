"""Local HTTP CONNECT forward-proxy tests."""
from __future__ import annotations

import base64
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.gateway import ForwardProxy, GatewaySettings
from zenpool.model import ExitMode, Node, SlotState
from zenpool.store import PoolStore


class TestForwardProxy(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = PoolStore(Path(self.temp.name) / "pool.sqlite3")
        self.fake = socket.socket()
        self.fake.bind(("127.0.0.1", 0))
        self.fake.listen()
        self.fake.settimeout(0.5)
        self.slot_port = self.fake.getsockname()[1]
        node = Node(id="node-1", name="node-1", type="http", server="proxy.test", port=443)
        with self.store._db:
            self.store._db.execute(
                "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,exit_mode,delay_ms,state,slot_port,last_seen) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (node.id,node.name,node.type,node.server,node.port,"{}","8.8.8.8",
                 ExitMode.STATIC.value,100,SlotState.ACTIVE.value,self.slot_port,time.time()),
            )
        self.slot_conn = None
        self.slot_request = b""
        self.proxy = ForwardProxy(self.store, GatewaySettings(port=0, connect_timeout=1), log=lambda _: None)
        self.proxy.start()
        self.proxy.settings = GatewaySettings(port=self.proxy._server.getsockname()[1], connect_timeout=1)
        self.fake_thread = threading.Thread(target=self._accept_slot, daemon=True)
        self.fake_thread.start()

    def tearDown(self):
        self.proxy.stop()
        if self.slot_conn:
            self.slot_conn.close()
        self.fake.close()
        self.store.close()
        self.temp.cleanup()

    def _accept_slot(self):
        try:
            self.slot_conn, _ = self.fake.accept()
            self.slot_request = self.slot_conn.recv(4096)
            self.slot_conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
        except OSError:
            return

    def test_connect_pinned_to_active_slot(self):
        client = socket.create_connection(("127.0.0.1", self.proxy.settings.port), timeout=2)
        client.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
        deadline = time.time() + 2
        while not self.slot_request and time.time() < deadline:
            time.sleep(0.01)
        self.assertIn(b"CONNECT example.com:443 HTTP/1.1", self.slot_request)
        response = b""
        deadline = time.time() + 2
        while b"\r\n\r\n" not in response and time.time() < deadline:
            response += client.recv(1024)
        self.assertIn(b"200 Connection established", response)
        self.assertIn(b"Proxy-Agent: zenpool/", response)
        client.close()

    def test_bad_auth_rejected_locally(self):
        proxy = ForwardProxy(self.store, GatewaySettings(port=0, username="u", password="p"),
                             log=lambda _: None)
        proxy.start()
        port = proxy._server.getsockname()[1]
        try:
            client = socket.create_connection(("127.0.0.1", port), timeout=2)
            client.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic bad\r\n\r\n")
            response = client.recv(2048)
            self.assertIn(b"407 Proxy Authentication Required", response)
            client.close()
        finally:
            proxy.stop()

    def test_no_active_slot_returns_503(self):
        with self.store._db:
            self.store._db.execute("UPDATE members SET state='banned'")
        client = socket.create_connection(("127.0.0.1", self.proxy.settings.port), timeout=2)
        client.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
        response = client.recv(2048)
        self.assertIn(b"503 No active proxy slots", response)
        client.close()

    def test_proxy_auth_is_not_forwarded_upstream(self):
        client = socket.create_connection(("127.0.0.1", self.proxy.settings.port), timeout=2)
        auth = base64.b64encode(b"u:p").decode()
        client.sendall(("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n"
                        f"Proxy-Authorization: Basic {auth}\r\n\r\n").encode())
        deadline = time.time() + 2
        while not self.slot_request and time.time() < deadline:
            time.sleep(0.01)
        self.assertTrue(self.slot_request)
        self.assertNotIn(b"Proxy-Authorization", self.slot_request)
        client.close()


if __name__ == "__main__":
    unittest.main()
