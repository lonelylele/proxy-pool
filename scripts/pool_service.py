"""Run the persistent local proxy pool. Refresh subscriptions at startup and twice daily.

Subscription file format: one authenticated subscription URL per line. Never commit it.
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import requests

from zenpool.gateway import ForwardProxy, GatewaySettings
from zenpool.ipapi import ExitIPClient
from zenpool.mihomo import MihomoProcess, render_config
from zenpool.pool import PoolManager, PoolSettings
from zenpool.probe import ProbeSettings, Prober
from zenpool.quota import IpApiQuota
from zenpool.store import PoolStore
from zenpool.tenant import HealthMonitor, LeaseError, LeaseManager, TenantStore
from zenpool.subparse import UnsupportedSubscription, assign_unique_names, dedupe_nodes, parse_subscription


def load_subscription_urls(path: Path) -> list[str]:
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")]


def fetch_nodes(path: Path, timeout: float = 30) -> list:
    session = requests.Session()
    session.trust_env = False
    all_nodes = []
    urls = load_subscription_urls(path)
    if not urls:
        raise RuntimeError("subscription URL list is empty")
    for index, url in enumerate(urls, 1):
        try:
            response = session.get(url, timeout=timeout,
                                   headers={"User-Agent": "clash.meta/1.19.32"})
            response.raise_for_status()
            nodes = parse_subscription(response.text, source=f"subscription-{index}")
            print(f"subscription {index}: {len(nodes)} nodes")
            all_nodes.extend(nodes)
        except (requests.RequestException, UnsupportedSubscription) as exc:
            print(f"subscription {index} failed: {type(exc).__name__}: {exc}")
    if not all_nodes:
        raise RuntimeError("no subscription yielded parseable nodes; keeping existing pool")
    return assign_unique_names(dedupe_nodes(all_nodes))


def refresh(manager: PoolManager, probe_core: MihomoProcess, ip_client: ExitIPClient,
            urls_file: Path, args) -> dict:
    nodes = fetch_nodes(urls_file)
    base = render_config(nodes, [], external_controller="127.0.0.1:19095")
    probe_core.start(base)
    try:
        settings = ProbeSettings(
            target_url=args.target,
            stage1_rounds=args.stage1_rounds,
            min_pass_rate=args.min_pass_rate,
            stage1_concurrency=args.concurrency,
            samples=args.samples,
            batch_size=24,
            base_port=32000,
            lookup_geo=not args.skip_geo,
        )
        report = Prober(probe_core, ip_client, settings).run(nodes)
    finally:
        probe_core.stop()
    if not report.kept:
        raise RuntimeError("probe produced no pool candidates; keeping existing pool")
    result = manager.accept_probe(report.kept)
    summary = {
        "total": report.total,
        "stage1_stable": report.stage1_pass,
        "stage1_flaky": len(report.flaky),
        "kept": len(report.kept),
        "distinct_exit_ips": report.distinct_exit_ips,
        "elapsed_seconds": round(report.elapsed, 1),
        **result,
    }
    print("refresh complete:", json.dumps(summary, ensure_ascii=False))
    return summary


def next_refresh(hours: list[int], now: datetime | None = None) -> datetime:
    now = now or datetime.now().astimezone()
    candidates = [now.replace(hour=h, minute=0, second=0, microsecond=0) for h in hours]
    candidates.extend(item + timedelta(days=1) for item in list(candidates))
    return min(item for item in candidates if item > now)


class ControlServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_handler(manager: PoolManager, leases: LeaseManager | None = None):
    class Handler(BaseHTTPRequestHandler):
        server_version = "zenpool-control/2.0"

        def log_message(self, fmt, *args):
            print("control:", fmt % args)

        def _json(self, status: int, data: dict,
                  headers: dict[str, str] | None = None) -> None:
            payload = json.dumps(data, ensure_ascii=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(payload)

        def _read_json(self, *, required: bool = True) -> dict:
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError as exc:
                raise LeaseError(400, "invalid_content_length", "invalid Content-Length") from exc
            if length <= 0:
                if required:
                    raise LeaseError(400, "empty_body", "request body is required")
                return {}
            if length > 64 * 1024:
                raise LeaseError(413, "body_too_large", "request body exceeds 64 KiB")
            try:
                data = json.loads(self.rfile.read(length))
            except json.JSONDecodeError as exc:
                raise LeaseError(400, "invalid_json", "request body is not JSON") from exc
            if not isinstance(data, dict):
                raise LeaseError(400, "invalid_body", "request body must be a JSON object")
            return data

        def _project(self):
            if leases is None:
                raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
            auth = self.headers.get("Authorization", "")
            if not auth.lower().startswith("bearer "):
                raise LeaseError(401, "unauthorized", "missing project key")
            project = leases.authenticate(auth[7:].strip())
            if project is None:
                raise LeaseError(401, "unauthorized", "invalid project key")
            return project

        def do_GET(self):
            path = urlparse(self.path).path
            try:
                if path == "/status":
                    self._json(200, manager.status())
                    return
                if path == "/v1/status":
                    project = self._project()
                    if leases is None:
                        raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
                    target = None
                    query = urlparse(self.path).query
                    if query:
                        for part in query.split("&"):
                            if part.startswith("target="):
                                target = part.split("=", 1)[1]
                    self._json(200, leases.status(project, target))
                    return
                self._json(404, {"error": "not_found"})
            except LeaseError as exc:
                self._lease_error(exc)

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                if path == "/v1/lease":
                    project = self._project()
                    data = self._read_json()
                    if leases is None:
                        raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
                    result = leases.lease(
                        project, str(data.get("target") or ""),
                        str(data.get("session") or ""),
                        data.get("ttl_seconds"),
                    )
                    self._json(200, result)
                    return

                parts = path.strip("/").split("/")
                if len(parts) == 4 and parts[0] == "v1" and parts[1] == "leases" \
                        and parts[3] == "report":
                    project = self._project()
                    data = self._read_json()
                    if leases is None:
                        raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
                    result = leases.report(project, parts[2], data)
                    self._json(200, result)
                    return

                if len(parts) == 4 and parts[0] == "v1" and parts[1] == "leases" \
                        and parts[3] == "rotate":
                    project = self._project()
                    data = self._read_json(required=False)
                    if leases is None:
                        raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
                    result = leases.rotate(project, parts[2], data.get("ttl_seconds"))
                    self._json(200, result)
                    return

                self._json(404, {"error": "not_found"})
            except LeaseError as exc:
                self._lease_error(exc)
            except KeyError as exc:
                self._json(400, {"error": "invalid_request", "detail": str(exc)[:200]})
            except (TypeError, ValueError) as exc:
                self._json(400, {"error": "invalid_request", "detail": str(exc)[:200]})
            except Exception as exc:
                self._json(500, {"error": "request_failed", "detail": str(exc)[:200]})

        def do_DELETE(self):
            path = urlparse(self.path).path
            try:
                parts = path.strip("/").split("/")
                if len(parts) == 3 and parts[0] == "v1" and parts[1] == "leases":
                    project = self._project()
                    if leases is None:
                        raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
                    self._json(200, leases.release(project, parts[2]))
                    return
                self._json(404, {"error": "not_found"})
            except LeaseError as exc:
                self._lease_error(exc)

        def _lease_error(self, exc: LeaseError) -> None:
            headers = {}
            if exc.retry_after:
                headers["Retry-After"] = str(max(1, int(exc.retry_after)))
            self._json(exc.status, {"error": exc.code, "detail": exc.message}, headers)

    return Handler


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscriptions", default=str(ROOT / "订阅拉取地址.txt"))
    parser.add_argument("--state", default=str(ROOT / "work" / "pool"))
    parser.add_argument("--mihomo", default=str(ROOT / "tools" / "mihomo" / "mihomo.exe"))
    parser.add_argument("--stage1-rounds", type=int, default=3)
    parser.add_argument("--min-pass-rate", type=float, default=2 / 3)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--target", default="https://www.gstatic.com/generate_204")
    parser.add_argument("--skip-geo", action="store_true")
    parser.add_argument("--proxy-port", type=int, default=8080)
    parser.add_argument("--control-port", type=int, default=8082)
    parser.add_argument("--proxy-user", default="")
    parser.add_argument("--proxy-password", default="")
    parser.add_argument("--refresh-hours", default="9,15")
    parser.add_argument("--max-leases-per-slot", type=int, default=50)
    parser.add_argument("--slot-ready-timeout", type=float, default=30.0,
                        help="seconds the slot listeners may take to bind after a reload")
    parser.add_argument("--health-interval", type=float, default=30.0)
    parser.add_argument("--health-failures", type=int, default=3)
    parser.add_argument("--health-timeout", type=float, default=8.0)
    parser.add_argument("--health-workers", type=int, default=8)
    parser.add_argument("--health-target", default="https://www.gstatic.com/generate_204")
    args = parser.parse_args()

    state = Path(args.state)
    state.mkdir(parents=True, exist_ok=True)
    store = PoolStore(state / "pool.sqlite3")
    gateway_password_file = state / "gateway-password.txt"
    if gateway_password_file.exists():
        gateway_password = gateway_password_file.read_text(encoding="utf-8").strip()
    else:
        gateway_password = __import__("secrets").token_urlsafe(32)
        gateway_password_file.write_text(gateway_password, encoding="utf-8")
    base_proxy_file = state / "pool-proxies.txt"
    manager = PoolManager(
        store,
        MihomoProcess(Path(args.mihomo), state / "mihomo-pool", "http://127.0.0.1:19094"),
        base_proxy_file,
        settings=PoolSettings(external_controller="127.0.0.1:19094",
                              gateway_port=args.proxy_port, gateway_password=gateway_password,
                              slot_ready_timeout=max(5.0, args.slot_ready_timeout)),
    )
    probe_core = MihomoProcess(Path(args.mihomo), state / "mihomo-probe", "http://127.0.0.1:19095")
    ip_client = ExitIPClient(quota=IpApiQuota(rate_per_min=40))
    gateway = ForwardProxy(store, GatewaySettings(
        port=args.proxy_port,
        username="*",
        password=gateway_password,
    ))

    tenants = TenantStore(state / "tenants.sqlite3")
    leases = LeaseManager(tenants, store, gateway_port=args.proxy_port,
                          gateway_password=gateway_password,
                          max_leases_per_slot=args.max_leases_per_slot)
    control = ControlServer(("127.0.0.1", args.control_port),
                            make_handler(manager, leases))
    refresh_hours = sorted({int(x.strip()) for x in args.refresh_hours.split(",") if x.strip()})
    if not refresh_hours or any(hour < 0 or hour > 23 for hour in refresh_hours):
        raise SystemExit("--refresh-hours must be comma-separated hours 0..23")

    shutdown = threading.Event()
    scheduler: threading.Thread | None = None
    health: HealthMonitor | None = None
    try:
        # Start from the last persisted candidates for immediate availability.
        try:
            manager.reconcile(force=True)
        except RuntimeError as exc:
            print("no persisted pool to restore:", exc)
        # A first boot without persisted candidates must build a pool before the
        # public local proxy starts accepting business requests.
        if manager.status()["active"] == 0:
            refresh(manager, probe_core, ip_client, Path(args.subscriptions), args)

        gateway.start()
        threading.Thread(target=control.serve_forever, name="zenpool-control", daemon=True).start()
        health = HealthMonitor(store, leases, manager, interval=args.health_interval,
                               failures=args.health_failures, timeout=args.health_timeout,
                               workers=args.health_workers, target=args.health_target,
                               log=print)
        health.start()
        print(f"status: http://127.0.0.1:{args.control_port}/status")
        print(f"tenant status: http://127.0.0.1:{args.control_port}/v1/status")
        print(f"base proxyfile: {base_proxy_file}")

        def schedule_refreshes() -> None:
            while not shutdown.is_set():
                target = next_refresh(refresh_hours)
                delay = max(1.0, (target - datetime.now().astimezone()).total_seconds())
                print(f"next subscription+probe refresh: {target.isoformat()}")
                if shutdown.wait(delay):
                    return
                try:
                    refresh(manager, probe_core, ip_client, Path(args.subscriptions), args)
                except Exception as exc:
                    print(f"refresh failed; keeping existing pool: {type(exc).__name__}: {exc}")

        scheduler = threading.Thread(target=schedule_refreshes, name="zenpool-scheduler", daemon=True)
        scheduler.start()
        while not shutdown.wait(1):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        shutdown.set()
        if health is not None:
            health.stop()
            health.join(timeout=5)
        if scheduler is not None:
            scheduler.join(timeout=5)
        control.shutdown()
        gateway.stop()
        probe_core.stop()
        manager.mihomo.stop()
        tenants.close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
