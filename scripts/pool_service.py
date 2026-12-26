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
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import requests

from zenpool.gateway import ForwardProxy, GatewaySettings
from zenpool.geo_audit import GeoAuditMonitor
from zenpool.ipapi import ExitIPClient
from zenpool.mihomo import MihomoProcess, render_config
from zenpool.pool import PoolManager, PoolSettings
from zenpool.probe import ProbeSettings, Prober
from zenpool.quota import IpApiQuota
from zenpool.store import PoolStore
from zenpool.tenant import HealthMonitor, LeaseError, LeaseManager, TenantStore
from zenpool.subparse import (
    UnsupportedSubscription,
    assign_unique_names,
    dedupe_nodes,
    parse_subscription,
    strip_comment_prefix,
)


def load_subscription_urls(path: Path) -> list[str]:
    urls: list[str] = []
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        cleaned = strip_comment_prefix(line)
        if cleaned:
            urls.append(cleaned)
    return urls


def fetch_nodes(path: Path, timeout: float = 30) -> list:
    all_nodes = []
    urls = load_subscription_urls(path)
    if not urls:
        raise RuntimeError("subscription URL list is empty")
    with requests.Session() as session:
        session.trust_env = False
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
    try:
        probe_core.start(base)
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


def _render_prometheus(manager: PoolManager, leases: LeaseManager | None,
                       gateway: ForwardProxy | None) -> str:
    snap = manager.store.snapshot()
    active_slots = manager.store.active_slots()
    google_clean = sum(1 for s in active_slots if s.google_clean == 1)
    google_dirty = sum(1 for s in active_slots if s.google_clean == 0)
    lines = [
        "# TYPE zenpool_members_total gauge",
        f"zenpool_members_total {snap['members']}",
        "# TYPE zenpool_slots_active gauge",
        f"zenpool_slots_active {snap['active']}",
        "# TYPE zenpool_slots_ready gauge",
        f"zenpool_slots_ready {snap['ready']}",
        "# TYPE zenpool_slots_degraded gauge",
        f"zenpool_slots_degraded {snap['degraded']}",
        "# TYPE zenpool_slots_google_clean gauge",
        f"zenpool_slots_google_clean {google_clean}",
        "# TYPE zenpool_slots_google_dirty gauge",
        f"zenpool_slots_google_dirty {google_dirty}",
    ]
    if leases is not None:
        lines.extend([
            "# TYPE zenpool_leases_active gauge",
            f"zenpool_leases_active {leases.tenants.total_active_leases()}",
        ])
    if gateway is not None:
        gm = gateway.metrics()
        lines.extend([
            "# TYPE zenpool_gateway_active_tunnels gauge",
            f"zenpool_gateway_active_tunnels {gm['active_tunnels']}",
            "# TYPE zenpool_gateway_connections_total counter",
            f"zenpool_gateway_connections_total {gm['total_connections']}",
            "# TYPE zenpool_gateway_rejected_total counter",
            f'zenpool_gateway_rejected_total{{code="407"}} {gm["rejected_407"]}',
            f'zenpool_gateway_rejected_total{{code="429"}} {gm["rejected_429"]}',
            f'zenpool_gateway_rejected_total{{code="503"}} {gm["rejected_503"]}',
            "# TYPE zenpool_gateway_errors_total counter",
            f'zenpool_gateway_errors_total{{code="502"}} {gm["errors_502"]}',
        ])
    return "\n".join(lines) + "\n"


def make_handler(manager: PoolManager, leases: LeaseManager | None = None,
                 gateway: ForwardProxy | None = None,
                 geo_audit: GeoAuditMonitor | None = None, *,
                 request_timeout: float = 15.0):
    class Handler(BaseHTTPRequestHandler):
        server_version = "zenpool-control/2.1"

        def setup(self) -> None:
            self.request.settimeout(request_timeout)
            super().setup()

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

        def _text(self, status: int, body: str,
                  content_type: str = "text/plain; version=0.0.4; charset=utf-8") -> None:
            payload = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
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
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                if path == "/status":
                    payload = manager.status()
                    if gateway is not None:
                        payload["gateway"] = gateway.metrics()
                    self._json(200, payload)
                    return
                if path == "/metrics":
                    self._text(200, _render_prometheus(manager, leases, gateway))
                    return
                if path == "/v1/status":
                    project = self._project()
                    if leases is None:
                        raise LeaseError(503, "tenant_api_disabled", "tenant API is not configured")
                    params = parse_qs(parsed.query)
                    target = params.get("target", [None])[0] or None
                    self._json(200, leases.status(project, target))
                    return
                self._json(404, {"error": "not_found"})
            except LeaseError as exc:
                self._lease_error(exc)
            except Exception as exc:
                self._json(500, {"error": "request_failed", "detail": str(exc)[:200]})

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                if path == "/geo-audit":
                    if geo_audit is None:
                        self._json(503, {"error": "geo_audit_disabled"})
                        return
                    self.request.settimeout(max(request_timeout, 60.0))
                    self._json(200, geo_audit.trigger_now())
                    return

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
            except Exception as exc:
                self._json(500, {"error": "request_failed", "detail": str(exc)[:200]})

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
    parser.add_argument("--proxy-host", default="127.0.0.1",
                        help="listen host for the forward proxy gateway")
    parser.add_argument("--proxy-public-host", default="",
                        help="host advertised in lease proxy URLs (defaults to --proxy-host or 127.0.0.1)")
    parser.add_argument("--proxy-port", type=int, default=8080)
    parser.add_argument("--control-port", type=int, default=8082)
    parser.add_argument("--proxy-user", default="")
    parser.add_argument("--proxy-password", default="")
    parser.add_argument("--require-lease", action="store_true",
                        help="require active ls_<id> lease credentials on the proxy gateway")
    parser.add_argument("--refresh-hours", default="9,15")
    parser.add_argument("--max-slots", type=int, default=40)
    parser.add_argument("--max-leases-per-slot", type=int, default=50)
    parser.add_argument("--slot-ready-timeout", type=float, default=30.0,
                        help="seconds the slot listeners may take to bind after a reload")
    parser.add_argument("--health-interval", type=float, default=30.0)
    parser.add_argument("--health-failures", type=int, default=3)
    parser.add_argument("--health-timeout", type=float, default=8.0)
    parser.add_argument("--health-workers", type=int, default=8)
    parser.add_argument("--health-target", default="https://www.gstatic.com/generate_204")
    parser.add_argument("--health-fallback-target",
                        default="https://cp.cloudflare.com/generate_204")
    parser.add_argument("--health-max-fail-fraction", type=float, default=0.5)
    parser.add_argument("--geo-audit-interval", type=float, default=900.0,
                        help="seconds between real exit-country and Google-clean audits (0 disables)")
    parser.add_argument("--geo-audit-timeout", type=float, default=8.0)
    parser.add_argument("--geo-audit-workers", type=int, default=6)
    parser.add_argument("--retention-days", type=float, default=7.0)
    args = parser.parse_args()

    state = Path(args.state)
    state.mkdir(parents=True, exist_ok=True)
    store = PoolStore(state / "pool.sqlite3")
    gateway_password_file = state / "gateway-password.txt"
    if args.proxy_password:
        gateway_password = args.proxy_password
    elif gateway_password_file.exists():
        gateway_password = gateway_password_file.read_text(encoding="utf-8").strip()
    else:
        gateway_password = __import__("secrets").token_urlsafe(32)
        gateway_password_file.write_text(gateway_password, encoding="utf-8")
    gateway_username = args.proxy_user or "*"
    gateway_bind_host = (args.proxy_host or "127.0.0.1").strip()
    first_bind_host = gateway_bind_host.split(",")[0].strip() if gateway_bind_host else "127.0.0.1"
    gateway_public_host = (
        args.proxy_public_host.strip()
        or (first_bind_host if first_bind_host not in ("0.0.0.0", "::", "") else "127.0.0.1")
    )
    base_proxy_file = state / "pool-proxies.txt"
    tenants = TenantStore(state / "tenants.sqlite3")
    leases = LeaseManager(tenants, store,
                          gateway_host=gateway_public_host,
                          gateway_port=args.proxy_port,
                          gateway_password=gateway_password,
                          max_leases_per_slot=args.max_leases_per_slot,
                          require_lease=args.require_lease)
    manager = PoolManager(
        store,
        MihomoProcess(Path(args.mihomo), state / "mihomo-pool", "http://127.0.0.1:19094"),
        base_proxy_file,
        settings=PoolSettings(external_controller="127.0.0.1:19094",
                              max_slots=max(1, args.max_slots),
                              gateway_host=gateway_public_host,
                              gateway_port=args.proxy_port, gateway_password=gateway_password,
                              slot_ready_timeout=max(5.0, args.slot_ready_timeout)),
        on_evict=leases.evict_node,
    )
    probe_core = MihomoProcess(Path(args.mihomo), state / "mihomo-probe", "http://127.0.0.1:19095")
    ip_client = ExitIPClient(quota=IpApiQuota(rate_per_min=40))
    gateway = ForwardProxy(
        store,
        GatewaySettings(
            host=gateway_bind_host,
            port=args.proxy_port,
            username=gateway_username,
            password=gateway_password,
            require_lease=args.require_lease,
        ),
        lease_resolver=leases.resolve_lease,
        direct_auth=leases.resolve_direct_auth,
    )

    geo_audit: GeoAuditMonitor | None = None
    if args.geo_audit_interval > 0:
        geo_audit = GeoAuditMonitor(
            store,
            interval=args.geo_audit_interval,
            initial_delay=5.0,
            timeout=args.geo_audit_timeout,
            workers=args.geo_audit_workers,
            log=print,
        )

    control = ControlServer(("127.0.0.1", args.control_port),
                            make_handler(manager, leases, gateway, geo_audit))
    refresh_hours = sorted({int(x.strip()) for x in args.refresh_hours.split(",") if x.strip()})
    if not refresh_hours or any(hour < 0 or hour > 23 for hour in refresh_hours):
        raise SystemExit("--refresh-hours must be comma-separated hours 0..23")

    retention_seconds = max(3600.0, args.retention_days * 86400.0)
    shutdown = threading.Event()
    scheduler: threading.Thread | None = None
    health: HealthMonitor | None = None
    control_started = False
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

        # Sweep any orphaned active leases left behind from a prior crash/restart.
        active_node_ids = {s.node_id for s in store.active_slots()}
        swept = leases.reconcile_active_nodes(active_node_ids, "startup_reconcile")
        if swept:
            print(f"startup reconcile revoked {swept} orphaned leases")
        store.prune_events(retention_seconds=retention_seconds)
        tenants.prune_history(retention_seconds=retention_seconds)

        gateway.start()
        threading.Thread(target=control.serve_forever, name="zenpool-control", daemon=True).start()
        control_started = True
        health = HealthMonitor(store, leases, manager, interval=args.health_interval,
                               failures=args.health_failures, timeout=args.health_timeout,
                               workers=args.health_workers, target=args.health_target,
                               fallback_target=args.health_fallback_target,
                               max_fail_fraction=args.health_max_fail_fraction,
                               retention_seconds=retention_seconds,
                               log=print)
        health.start()
        if geo_audit is not None:
            geo_audit.start()
        print(f"status: http://127.0.0.1:{args.control_port}/status")
        print(f"metrics: http://127.0.0.1:{args.control_port}/metrics")
        print(f"geo-audit: POST http://127.0.0.1:{args.control_port}/geo-audit")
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
        if geo_audit is not None:
            geo_audit.stop()
            geo_audit.join(timeout=5)
        if health is not None:
            health.stop()
            health.join(timeout=5)
        if scheduler is not None:
            scheduler.join(timeout=5)
        if control_started:
            control.shutdown()
        control.server_close()
        gateway.stop()
        probe_core.stop()
        manager.mihomo.stop()
        tenants.close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
