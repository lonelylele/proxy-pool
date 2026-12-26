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

    def test_rate_limited_429_does_not_underflow_inflight(self):
        proxy = ForwardProxy(
            self.store,
            GatewaySettings(port=0, connect_timeout=1, max_qps_per_slot=1.0, queue_timeout=0.05),
            log=lambda _: None,
        )
        proxy.start()
        port = proxy._server.getsockname()[1]
        try:
            # First connection consumes the single token and stays open.
            c1 = socket.create_connection(("127.0.0.1", port), timeout=2)
            c1.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
            resp1 = b""
            while b"\r\n\r\n" not in resp1:
                resp1 += c1.recv(1024)
            self.assertIn(b"200 Connection established", resp1)

            # Second connection hits 429 rate limit; _inflight must stay 1, not drop to 0.
            c2 = socket.create_connection(("127.0.0.1", port), timeout=2)
            c2.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
            resp2 = c2.recv(2048)
            self.assertIn(b"429 Slot rate limit", resp2)
            c2.close()
            time.sleep(0.05)
            self.assertEqual(proxy._inflight.get(self.slot_port, 0), 1)
            c1.close()
        finally:
            proxy.stop()

    def test_tunnel_error_after_connect_200_does_not_inject_502(self):
        # Set up a custom fake upstream that sends 200, then resets abruptly.
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(4)
        srv_port = srv.getsockname()[1]
        with self.store._db:
            self.store._db.execute("UPDATE members SET slot_port=?", (srv_port,))

        def bad_upstream():
            conn, _ = srv.accept()
            conn.recv(4096)
            conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
            time.sleep(0.05)
            # Trigger RST / abrupt close during tunnel.
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
            conn.close()

        t = threading.Thread(target=bad_upstream, daemon=True)
        t.start()
        try:
            client = socket.create_connection(("127.0.0.1", self.proxy.settings.port), timeout=2)
            client.settimeout(2)
            client.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
            chunks = bytearray()
            while True:
                try:
                    data = client.recv(1024)
                except OSError:
                    break
                if not data:
                    break
                chunks.extend(data)
            self.assertIn(b"200 Connection established", chunks)
            self.assertNotIn(b"502 Proxy connection failed", chunks)
            client.close()
        finally:
            srv.close()

    def test_plain_http_forces_connection_close_and_strips_auth(self):
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(4)
        srv_port = srv.getsockname()[1]
        with self.store._db:
            self.store._db.execute("UPDATE members SET slot_port=?", (srv_port,))
        received = bytearray()

        def http_upstream():
            conn, _ = srv.accept()
            received.extend(conn.recv(4096))
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            conn.close()

        t = threading.Thread(target=http_upstream, daemon=True)
        t.start()
        try:
            client = socket.create_connection(("127.0.0.1", self.proxy.settings.port), timeout=2)
            auth = base64.b64encode(b"u:p").decode()
            client.sendall((
                "GET http://example.com/ HTTP/1.1\r\n"
                "Host: example.com\r\n"
                "Connection: keep-alive\r\n"
                f"Proxy-Authorization: Basic {auth}\r\n\r\n"
            ).encode())
            resp = client.recv(2048)
            self.assertIn(b"200 OK", resp)
            t.join(timeout=2)
            self.assertNotIn(b"Proxy-Authorization", received)
            self.assertNotIn(b"keep-alive", received.lower())
            self.assertIn(b"Connection: close", received)
            client.close()
        finally:
            srv.close()

    def test_lease_id_auth_and_require_lease_mode(self):
        leases = {"ls_valid": (self.slot_port, "node-1")}
        proxy = ForwardProxy(
            self.store,
            GatewaySettings(port=0, username="*", password="pw",
                            require_lease=True, connect_timeout=1),
            log=lambda _: None,
            lease_resolver=lambda lid: leases.get(lid),
        )
        proxy.start()
        port = proxy._server.getsockname()[1]
        try:
            # Direct slot-<port> auth is rejected when require_lease=True.
            slot_auth = base64.b64encode(f"slot-{self.slot_port}:pw".encode()).decode()
            c_slot = socket.create_connection(("127.0.0.1", port), timeout=2)
            c_slot.sendall((
                "CONNECT example.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {slot_auth}\r\n\r\n"
            ).encode())
            self.assertIn(b"407 Proxy Authentication Required", c_slot.recv(2048))
            c_slot.close()

            # Revoked / unknown lease id is rejected with 407.
            bad_auth = base64.b64encode(b"ls_revoked:pw").decode()
            c_bad = socket.create_connection(("127.0.0.1", port), timeout=2)
            c_bad.sendall((
                "CONNECT example.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {bad_auth}\r\n\r\n"
            ).encode())
            self.assertIn(b"407 Proxy Authentication Required", c_bad.recv(2048))
            c_bad.close()

            # Valid lease id routes to the bound slot.
            ok_auth = base64.b64encode(b"ls_valid:pw").decode()
            c_ok = socket.create_connection(("127.0.0.1", port), timeout=2)
            c_ok.sendall((
                "CONNECT example.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {ok_auth}\r\n\r\n"
            ).encode())
            resp = b""
            while b"\r\n\r\n" not in resp:
                resp += c_ok.recv(1024)
            self.assertIn(b"200 Connection established", resp)
            c_ok.close()

            metrics = proxy.metrics()
            self.assertEqual(metrics["rejected_407"], 2)
            self.assertEqual(metrics["total_connect"], 1)
        finally:
            proxy.stop()

    def test_direct_project_key_mode_zero_api_proxy(self):
        from zenpool.tenant import LeaseManager, TenantStore

        tenants = TenantStore(Path(self.temp.name) / "tenants.sqlite3")
        project, key = tenants.create_project("demo", max_slots=1, max_leases=1)
        tenants.create_target(project.id, "site-a")
        leases = LeaseManager(tenants, self.store, gateway_port=28080, gateway_password="gw-pw")
        proxy = ForwardProxy(
            self.store,
            GatewaySettings(port=0, username="*", password="gw-pw",
                            require_lease=True, connect_timeout=1),
            log=lambda _: None,
            lease_resolver=leases.resolve_lease,
            direct_auth=leases.resolve_direct_auth,
        )
        proxy.start()
        port = proxy._server.getsockname()[1]
        try:
            # Single-target project: username can be just "<session>" with password=PROJECT_KEY.
            auth_ok = base64.b64encode(f"user-1:{key}".encode()).decode()
            c1 = socket.create_connection(("127.0.0.1", port), timeout=2)
            c1.sendall((
                "CONNECT example.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {auth_ok}\r\n\r\n"
            ).encode())
            resp1 = b""
            while b"\r\n\r\n" not in resp1:
                resp1 += c1.recv(1024)
            self.assertIn(b"200 Connection established", resp1)
            c1.close()

            # A real sticky lease was created automatically in tenants.sqlite3.
            self.assertEqual(tenants.project_lease_count(project.id), 1)

            # Second session hits max_leases=1 -> returns 429 cleanly.
            auth_limit = base64.b64encode(f"site-a~user-2:{key}".encode()).decode()
            c2 = socket.create_connection(("127.0.0.1", port), timeout=2)
            c2.sendall((
                "CONNECT example.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {auth_limit}\r\n\r\n"
            ).encode())
            self.assertIn(b"429 ", c2.recv(2048))
            c2.close()

            # Invalid project key returns 407.
            auth_bad = base64.b64encode(b"site-a~user-1:wrong-key").decode()
            c3 = socket.create_connection(("127.0.0.1", port), timeout=2)
            c3.sendall((
                "CONNECT example.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {auth_bad}\r\n\r\n"
            ).encode())
            self.assertIn(b"407 Proxy Authentication Required", c3.recv(2048))
            c3.close()
        finally:
            proxy.stop()
            tenants.close()

    def test_best_region_routing_and_matching(self):
        from zenpool.gateway import _matches_region

        self.assertTrue(_matches_region("US-Los Angeles-123", "US"))
        self.assertTrue(_matches_region("美国-洛杉矶-01", "US"))
        self.assertFalse(_matches_region("SG-Singapore-123", "US"))
        self.assertFalse(_matches_region("HK-Hong Kong-123", "US"))

        with self.store._db:
            # Fast Cloudflare anycast IP mislabeled as US (50ms) must be skipped in favor of real US IP (120ms)
            self.store._db.execute(
                "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,exit_mode,delay_ms,state,slot_port,last_seen) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("node-cf-anycast", "US-Los Angeles-CF", "http", "1.1.1.3", 8080, "{}", "172.67.72.0",
                 ExitMode.STATIC.value, 50, SlotState.ACTIVE.value, self.slot_port + 2, time.time()),
            )
            self.store._db.execute(
                "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,exit_mode,delay_ms,state,slot_port,last_seen) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                ("node-us", "US-Los Angeles-1", "http", "1.1.1.2", 8080, "{}", "2.2.2.2",
                 ExitMode.STATIC.value, 120, SlotState.ACTIVE.value, self.slot_port + 1, time.time()),
            )

        proxy = ForwardProxy(
            self.store,
            GatewaySettings(port=0, username="*", password="pw",
                            require_lease=False, connect_timeout=1),
            log=lambda _: None,
        )
        picked_us = proxy._pick_slot(region_filter="US")
        self.assertIsNotNone(picked_us)
        self.assertEqual(picked_us.node_id, "node-us")
        self.assertIsNone(proxy._pick_slot(region_filter="FR"))

    def test_best_user_parser_and_real_country_google_clean_routing(self):
        from zenpool.gateway import _parse_best_user

        self.assertEqual(_parse_best_user("best"), (False, None))
        self.assertEqual(_parse_best_user("best-any"), (False, None))
        self.assertEqual(_parse_best_user("best-us"), (False, "US"))
        self.assertEqual(_parse_best_user("best-google"), (True, None))
        self.assertEqual(_parse_best_user("best-google-any"), (True, None))
        self.assertEqual(_parse_best_user("best-google-sg"), (True, "SG"))
        self.assertIsNone(_parse_best_user("slot-31000"))

        now = time.time()
        with self.store._db:
            # Remove default node-1 so slot selection is crystal clear.
            self.store._db.execute("DELETE FROM members")
            rows = [
                # Fast mislabeled US node whose real exit IP is HK (google_clean=0)
                ("n-fake-us", "US-Los Angeles-Fake", "2.2.2.1", 40, 31001, "HK", "HK", 0),
                # Fast US node poisoned ("送中") by Google (google_clean=0)
                ("n-us-cn", "US-SentToCN", "2.2.2.2", 50, 31002, "US", "CN", 0),
                # Clean NL node (faster than US, but lower Google country preference)
                ("n-nl-ok", "NL-Amsterdam", "2.2.2.3", 80, 31003, "NL", "NL", 1),
                # Clean US node (highest Google country preference)
                ("n-us-ok", "US-SanJose-Clean", "2.2.2.4", 150, 31004, "US", "US", 1),
                # Dirty SG node
                ("n-sg-bad", "SG-SentToCN", "2.2.2.5", 60, 31005, "SG", "CN", 0),
            ]
            for nid, name, ip, delay, port, cc, gl, gclean in rows:
                self.store._db.execute(
                    "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,"
                    "exit_mode,delay_ms,state,slot_port,last_seen,exit_country,google_gl,"
                    "google_clean,geo_checked_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (nid, name, "http", "1.1.1.1", 443, "{}", ip, ExitMode.STATIC.value,
                     delay, SlotState.ACTIVE.value, port, now, cc, gl, gclean, now),
                )

        proxy = ForwardProxy(
            self.store,
            GatewaySettings(port=0, username="*", password="pw",
                            require_lease=False, connect_timeout=1),
            log=lambda _: None,
        )

        # best-us must ignore fake-US (exit_country=HK) AND avoid dirty US/CN when clean US exists.
        picked_us = proxy._pick_slot(region_filter="US")
        self.assertIsNotNone(picked_us)
        self.assertEqual(picked_us.node_id, "n-us-ok")

        # best-google strictly skips HK/CN and prefers US over faster NL.
        picked_google = proxy._pick_slot(google_clean_only=True)
        self.assertIsNotNone(picked_google)
        self.assertEqual(picked_google.node_id, "n-us-ok")

        # best-google-nl picks clean NL.
        picked_gnl = proxy._pick_slot(region_filter="NL", google_clean_only=True)
        self.assertIsNotNone(picked_gnl)
        self.assertEqual(picked_gnl.node_id, "n-nl-ok")

        # best-google-sg must return None (503) rather than routing to dirty SG/CN.
        self.assertIsNone(proxy._pick_slot(region_filter="SG", google_clean_only=True))

    def test_best_google_startup_grace_and_connect_end_to_end(self):
        # When slots are not yet geo-audited (google_clean=-1), best-google skips
        # HK-named slots and connects cleanly to an unaudited non-blocked slot.
        with self.store._db:
            self.store._db.execute(
                "UPDATE members SET name='US-Startup', exit_country='', google_clean=-1 "
                "WHERE node_id='node-1'"
            )
            self.store._db.execute(
                "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,"
                "exit_mode,delay_ms,state,slot_port,last_seen,exit_country,google_clean) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("node-hk", "HK-Hong Kong-Fast", "http", "1.1.1.2", 443, "{}", "3.3.3.3",
                 ExitMode.STATIC.value, 10, SlotState.ACTIVE.value, self.slot_port + 50,
                 time.time(), "", -1),
            )

        proxy = ForwardProxy(
            self.store,
            GatewaySettings(port=0, username="*", password="pw",
                            require_lease=False, connect_timeout=1),
            log=lambda _: None,
        )
        proxy.start()
        port = proxy._server.getsockname()[1]
        try:
            auth = base64.b64encode(b"best-google:pw").decode()
            c = socket.create_connection(("127.0.0.1", port), timeout=2)
            c.sendall((
                "CONNECT generativelanguage.googleapis.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {auth}\r\n\r\n"
            ).encode())
            resp = b""
            while b"\r\n\r\n" not in resp:
                resp += c.recv(1024)
            self.assertIn(b"200 Connection established", resp)
            c.close()

            # Once node-1 is proven dirty (google_clean=0), best-google must reject with 503.
            self.store.update_geo_audit("node-1", exit_country="US", google_gl="CN", google_clean=0)
            self.store.update_geo_audit("node-hk", exit_country="HK", google_gl="HK", google_clean=0)
            c2 = socket.create_connection(("127.0.0.1", port), timeout=2)
            c2.sendall((
                "CONNECT generativelanguage.googleapis.com:443 HTTP/1.1\r\n"
                f"Proxy-Authorization: Basic {auth}\r\n\r\n"
            ).encode())
            self.assertIn(b"503 No active proxy slots", c2.recv(2048))
            c2.close()
        finally:
            proxy.stop()


if __name__ == "__main__":
    unittest.main()
