"""Offline smoke test for managed slot listeners and HTTP CONNECT proxy."""
from __future__ import annotations

import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from zenpool.gateway import ForwardProxy, GatewaySettings
from zenpool.mihomo import Listener, MihomoProcess, render_config
from zenpool.model import ExitMode, Node, ProbeResult
from zenpool.pool import PoolManager, PoolSettings
from zenpool.store import PoolStore


class Sink:
    def __init__(self):
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.port = self.listener.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        self.listener.settimeout(0.3)
        while not self._stop.is_set():
            try:
                conn, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    @staticmethod
    def _serve(conn):
        with conn:
            conn.settimeout(3)
            data = b""
            while b"\r\n\r\n" not in data:
                part = conn.recv(4096)
                if not part:
                    return
                data += part
            first = data.split(b"\r\n", 1)[0]
            if first.startswith(b"CONNECT"):
                conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
                tunnel = b""
                while b"\r\n\r\n" not in tunnel:
                    part = conn.recv(4096)
                    if not part:
                        return
                    tunnel += part
                body = b"ok"
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n" + body)
            else:
                body = b"ok"
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n" + body)

    def close(self):
        self._stop.set()
        self.listener.close()
        self._thread.join(timeout=2)


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="zenpool-smoke-") as td:
        root = Path(td)
        sink = Sink()
        probe_port, pool_api, probe_api, gateway_port = 19096, "127.0.0.1:19094", "127.0.0.1:19095", 18080
        node = Node(id="smoke-node", name="smoke-node", type="http", server="127.0.0.1",
                    port=sink.port, params={}, source="smoke")
        db = PoolStore(root / "pool.sqlite3")
        token = "smoke-feedback-secret"
        password = "smoke-gateway-secret"
        pool_core = MihomoProcess(ROOT / "tools/mihomo/mihomo.exe", root / "mihomo-pool", f"http://{pool_api}")
        manager = PoolManager(db, pool_core, root / "opencode2api-proxies.txt",
                              feedback_token=token,
                              settings=PoolSettings(base_port=31100, max_slots=4,
                                                    gateway_port=gateway_port, gateway_password=password,
                                                    external_controller=pool_api), log=print)
        proxy = ForwardProxy(db, GatewaySettings(port=gateway_port, username="*", password=password), log=print)
        probe_core = MihomoProcess(ROOT / "tools/mihomo/mihomo.exe", root / "mihomo-probe", f"http://{probe_api}")
        try:
            probe_cfg = render_config([node], [], external_controller=probe_api)
            probe_core.start(probe_cfg)
            probe_core.stop()

            # Probe once using an ephemeral listener through the real mihomo binary.
            probe_cfg["listeners"] = [{"name": "probe", "type": "mixed", "listen": "127.0.0.1",
                                       "port": probe_port, "proxy": node.name}]
            probe_cfg_path = root / "mihomo-probe/config.yaml"
            import yaml
            probe_cfg_path.write_text(yaml.safe_dump(probe_cfg, sort_keys=False), encoding="utf-8")
            probe_core.start()
            proxy_url = f"http://127.0.0.1:{probe_port}"
            import requests
            session = requests.Session(); session.trust_env = False
            response = session.get(f"http://127.0.0.1:{sink.port}/probe", proxies={"http": proxy_url}, timeout=5)
            assert response.status_code == 200 and response.text == "ok", response.text
            probe_core.stop()

            member = ProbeResult(node=node, delay_ms=100, exit_ip="8.8.8.8",
                                 exit_mode=ExitMode.STATIC, samples=("8.8.8.8", "8.8.8.8"))
            print("managed pool config:", manager.accept_probe([member]))
            proxy.start()
            auth = f"http://slot-31100:{password}@127.0.0.1:{gateway_port}"
            response = session.get(f"http://127.0.0.1:{sink.port}/business", proxies={"http": auth}, timeout=5)
            assert response.status_code == 200 and response.text == "ok", response.text
            print("proxyfile:", Path(manager.proxy_file).read_text(encoding="utf-8").strip())
            print("CONNECT/HTTP forward proxy smoke: PASS")
            return 0
        finally:
            proxy.stop()
            probe_core.stop()
            pool_core.stop()
            sink.close()
            db.close()


if __name__ == "__main__":
    raise SystemExit(main())
