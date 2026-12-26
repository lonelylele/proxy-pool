"""Asyncio local HTTP forward proxy pinning each TCP tunnel to one active mihomo slot.

The gateway deliberately does not inspect TLS payloads. Consumers report
per-target outcomes through the tenant API instead.

Authentication modes when ``settings.username == "*"``:
- ``ls_<id>:<password>``: validated against the active tenant lease table via
  ``lease_resolver`` (revoked, expired, or blocked leases are rejected immediately).
- ``slot-<port>:<password>``: direct slot pinning (disabled when ``require_lease=True``).
- ``best[:<password>]`` / ``best-<cc>:<password>``: lowest-load healthy slot
  (matching real audited ``exit_country`` when available, otherwise node name).
- ``best-google:<password>`` / ``best-google-<cc>:<password>``: strictly prefers
  geo-audited Google-clean slots (non-HK/CN/restricted and not Google "送中").
"""
from __future__ import annotations

import asyncio
import base64
import hmac
import ipaddress
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from typing import Callable

from .geo_audit import DEFAULT_GOOGLE_PREFERRED, GOOGLE_BLOCKED_COUNTRIES
from .store import ActiveSlot, PoolStore


@dataclass(frozen=True)
class GatewaySettings:
    host: str = "127.0.0.1"
    port: int = 8080
    username: str = ""
    password: str = ""
    require_lease: bool = False
    connect_timeout: float = 10.0
    max_header_bytes: int = 65536
    idle_timeout: float = 300.0
    max_inflight_per_slot: int = 64
    max_qps_per_slot: float = 5.0
    queue_timeout: float = 2.0


class ForwardProxy:
    def __init__(
        self,
        store: PoolStore,
        settings: GatewaySettings | None = None,
        log: Callable[[str], None] = print,
        *,
        lease_resolver: Callable[[str], tuple[int, str] | None] | None = None,
        direct_auth: Callable[[str, str], tuple[int, str] | None] | None = None,
    ) -> None:
        self.store = store
        self.settings = settings or GatewaySettings()
        self.log = log
        self.lease_resolver = lease_resolver
        self.direct_auth = direct_auth
        self._server = None  # listening socket for getsockname() compatibility
        self._async_server: asyncio.AbstractServer | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._tasks: set[asyncio.Task] = set()
        self._lock = threading.Lock()
        self._inflight: dict[int, int] = {}
        self._tokens: dict[int, float] = {}
        self._token_times: dict[int, float] = {}
        self._recent: deque[dict] = deque(maxlen=1000)
        self._stats: dict[str, int] = {
            "total_connections": 0,
            "total_connect": 0,
            "total_http": 0,
            "rejected_407": 0,
            "rejected_429": 0,
            "rejected_503": 0,
            "errors_502": 0,
        }

    def start(self) -> None:
        ready = threading.Event()
        startup_error: list[BaseException] = []

        def run_loop() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            try:
                server = loop.run_until_complete(self._start_server())
                self._async_server = server
                self._server = server.sockets[0] if server.sockets else None
            except BaseException as exc:  # pragma: no cover - startup failure path
                startup_error.append(exc)
                ready.set()
                loop.close()
                self._loop = None
                return
            ready.set()
            try:
                loop.run_forever()
            finally:
                loop.run_until_complete(self._shutdown_async())
                loop.close()
                self._loop = None

        self._thread = threading.Thread(target=run_loop, name="zenpool-proxy", daemon=True)
        self._thread.start()
        ready.wait(timeout=10.0)
        if startup_error:
            raise startup_error[0]
        if self._server is None:
            raise RuntimeError("HTTP proxy failed to start")
        host, port = self._server.getsockname()[:2]
        self.log(f"HTTP proxy listening on {host}:{port}")

    async def _start_server(self) -> asyncio.AbstractServer:
        hosts = [h.strip() for h in str(self.settings.host).split(",") if h.strip()]
        bind_host: str | list[str] = hosts if len(hosts) > 1 else (hosts[0] if hosts else "127.0.0.1")
        return await asyncio.start_server(
            self._accept_client,
            bind_host,
            self.settings.port,
            backlog=256,
        )

    async def _shutdown_async(self) -> None:
        if self._async_server is not None:
            self._async_server.close()
        tasks = [t for t in list(self._tasks) if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()
        if self._async_server is not None:
            try:
                await asyncio.wait_for(self._async_server.wait_closed(), timeout=2.0)
            except Exception:
                pass
            self._async_server = None

    def stop(self) -> None:
        loop = self._loop
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        self._server = None

    def _accept_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.create_task(self._handle(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _inc_stat(self, key: str) -> None:
        with self._lock:
            self._stats[key] = self._stats.get(key, 0) + 1

    async def _handle(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        upstream_writer: asyncio.StreamWriter | None = None
        slot_port: int | None = None
        request_id = uuid.uuid4().hex[:16]
        response_started = [False]
        self._inc_stat("total_connections")
        try:
            data = await _read_headers_async(
                client_reader,
                self.settings.max_header_bytes,
                self.settings.connect_timeout,
            )
            if not data:
                return
            head, rest = data
            lines = head.decode("iso-8859-1").split("\r\n")
            request = lines[0].split()
            if len(request) < 3:
                await _reply_async(client_writer, 400, "Bad Request")
                return
            method = request[0].upper()
            if method_not_supported(method):
                await _reply_async(client_writer, 405, "Method Not Allowed")
                return

            forced_port: int | None = None
            expected_node_id: str | None = None
            region_filter: str | None = None
            google_clean_only: bool = False
            if self.settings.username == "*":
                credentials = _basic_auth(lines[1:])
                if credentials is None:
                    self._inc_stat("rejected_407")
                    await _proxy_auth_required_async(client_writer)
                    return
                user, pwd = credentials
                if hmac.compare_digest(pwd, self.settings.password):
                    if user.startswith("ls_"):
                        if self.lease_resolver is None:
                            self._inc_stat("rejected_407")
                            await _proxy_auth_required_async(client_writer)
                            return
                        resolved = self.lease_resolver(user)
                        if resolved is None:
                            self._inc_stat("rejected_407")
                            await _proxy_auth_required_async(client_writer)
                            return
                        forced_port, expected_node_id = resolved
                    elif not self.settings.require_lease and user.startswith("slot-"):
                        forced_port = _parse_slot_user(user)
                        if forced_port is None:
                            self._inc_stat("rejected_407")
                            await _proxy_auth_required_async(client_writer)
                            return
                    elif not self.settings.require_lease and (
                        best_spec := _parse_best_user(user)
                    ) is not None:
                        google_clean_only, region_filter = best_spec
                    else:
                        self._inc_stat("rejected_407")
                        await _proxy_auth_required_async(client_writer)
                        return
                elif self.direct_auth is not None:
                    try:
                        resolved = self.direct_auth(user, pwd)
                    except Exception as exc:
                        status = getattr(exc, "status", 0)
                        if status == 429:
                            self._inc_stat("rejected_429")
                            await _reply_async(client_writer, 429, str(exc) or "Lease capacity exceeded")
                            return
                        if status == 503:
                            self._inc_stat("rejected_503")
                            await _reply_async(client_writer, 503, str(exc) or "No active proxy slots")
                            return
                        self._inc_stat("rejected_407")
                        await _proxy_auth_required_async(client_writer)
                        return
                    if resolved is None:
                        self._inc_stat("rejected_407")
                        await _proxy_auth_required_async(client_writer)
                        return
                    forced_port, expected_node_id = resolved
                else:
                    self._inc_stat("rejected_407")
                    await _proxy_auth_required_async(client_writer)
                    return
            elif self.settings.username and not _authorized(
                lines[1:], self.settings.username, self.settings.password
            ):
                self._inc_stat("rejected_407")
                await _proxy_auth_required_async(client_writer)
                return

            slot = self._pick_slot(
                forced_port,
                expected_node_id=expected_node_id,
                region_filter=region_filter,
                google_clean_only=google_clean_only,
                reserve=True,
            )
            if slot is None:
                self._inc_stat("rejected_503")
                await _reply_async(client_writer, 503, "No active proxy slots")
                return
            slot_port = slot.port
            if not await self._acquire_rate_async(slot_port):
                self._inc_stat("rejected_429")
                await _reply_async(client_writer, 429, "Slot rate limit")
                return
            with self._lock:
                self._recent.append({
                    "id": request_id,
                    "port": slot_port,
                    "node_id": slot.node_id,
                    "at": time.time(),
                    "target": _safe_target(request[1]),
                })

            self._inc_stat("total_connect" if method == "CONNECT" else "total_http")
            upstream_reader, upstream_writer = await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", slot_port),
                timeout=self.settings.connect_timeout,
            )
            drop_prefixes = ("proxy-authorization:", "proxy-connection:")
            if method != "CONNECT":
                drop_prefixes = ("proxy-authorization:", "proxy-connection:", "connection:")
            forwarded = [lines[0]] + [
                line for line in lines[1:]
                if not line.lower().startswith(drop_prefixes)
            ]
            if method != "CONNECT":
                forwarded.append("Connection: close")
            upstream_writer.write(
                "\r\n".join(forwarded).encode("iso-8859-1") + b"\r\n\r\n" + rest
            )
            await asyncio.wait_for(upstream_writer.drain(), timeout=self.settings.connect_timeout)

            if method == "CONNECT":
                response = await _read_headers_async(
                    upstream_reader,
                    self.settings.max_header_bytes,
                    self.settings.connect_timeout,
                )
                if response is None:
                    self._inc_stat("errors_502")
                    await _reply_async(client_writer, 502, "Slot did not respond")
                    return
                response_head, response_rest = response
                first_parts = response_head.split(b"\r\n", 1)[0].split(None, 2)
                if len(first_parts) < 2 or first_parts[1] != b"200":
                    response_started[0] = True
                    client_writer.write(response_head + b"\r\n\r\n" + response_rest)
                    await client_writer.drain()
                    return
                response_started[0] = True
                client_writer.write(
                    response_head
                    + b"\r\nProxy-Agent: zenpool/"
                    + request_id.encode()
                    + b"\r\n\r\n"
                    + response_rest
                )
                await client_writer.drain()

            await _tunnel_async(
                client_reader,
                client_writer,
                upstream_reader,
                upstream_writer,
                self.settings.idle_timeout,
                on_client_write=lambda: response_started.__setitem__(0, True),
            )
        except asyncio.CancelledError:
            raise
        except (OSError, TimeoutError, asyncio.TimeoutError, ValueError) as exc:
            if not response_started[0]:
                self._inc_stat("errors_502")
                try:
                    await _reply_async(client_writer, 502, "Proxy connection failed")
                except OSError:
                    pass
            self.log(f"proxy connection {request_id} failed: {type(exc).__name__}")
        finally:
            if upstream_writer is not None:
                upstream_writer.close()
            client_writer.close()
            if slot_port is not None:
                with self._lock:
                    remaining = max(0, self._inflight.get(slot_port, 1) - 1)
                    if remaining == 0:
                        self._inflight.pop(slot_port, None)
                    else:
                        self._inflight[slot_port] = remaining
            if upstream_writer is not None:
                await _wait_closed_quiet(upstream_writer)
            await _wait_closed_quiet(client_writer)

    async def _acquire_rate_async(self, port: int) -> bool:
        rate = self.settings.max_qps_per_slot
        if rate <= 0:
            return True
        deadline = time.monotonic() + self.settings.queue_timeout
        while True:
            with self._lock:
                now = time.monotonic()
                last = self._token_times.get(port, now)
                tokens = min(rate, self._tokens.get(port, rate) + max(0.0, now - last) * rate)
                if tokens >= 1.0:
                    self._tokens[port] = tokens - 1.0
                    self._token_times[port] = now
                    return True
                wait = (1.0 - tokens) / rate
                self._tokens[port] = tokens
                self._token_times[port] = now
                if now + wait > deadline:
                    return False
            await asyncio.sleep(wait)

    def _pick_slot(
        self,
        forced_port: int | None = None,
        *,
        expected_node_id: str | None = None,
        region_filter: str | None = None,
        google_clean_only: bool = False,
        reserve: bool = False,
    ) -> ActiveSlot | None:
        now = time.time()
        slots = self.store.active_slots()
        candidates = [
            s for s in slots
            if s.ban_until <= now
            and (forced_port is None or s.port == forced_port)
            and (expected_node_id is None or s.node_id == expected_node_id)
            and (region_filter is None or _slot_matches_region(s, region_filter))
        ]
        if (region_filter is not None or google_clean_only) and candidates:
            non_anycast = [s for s in candidates if not _is_anycast_cdn_ip(s.exit_ip)]
            if non_anycast:
                candidates = non_anycast
        if google_clean_only and candidates:
            clean = [s for s in candidates if s.google_clean == 1]
            if clean:
                candidates = clean
            else:
                # Startup grace period: before the first geo audit finishes,
                # allow unaudited slots (-1) that do not look blocked, while
                # strictly refusing slots already proven dirty/blocked (0).
                unaudited = [
                    s for s in candidates
                    if s.google_clean == -1 and not _looks_google_blocked(s)
                ]
                candidates = unaudited
        elif (
            region_filter is not None
            and region_filter not in GOOGLE_BLOCKED_COUNTRIES
            and candidates
        ):
            not_dirty = [s for s in candidates if s.google_clean != 0]
            if not_dirty:
                candidates = not_dirty
        with self._lock:
            candidates = [
                s for s in candidates
                if self._inflight.get(s.port, 0) < self.settings.max_inflight_per_slot
            ]
            if not candidates:
                return None
            if google_clean_only and region_filter is None:
                candidates.sort(
                    key=lambda s: (
                        self._inflight.get(s.port, 0),
                        _google_country_rank(s.exit_country),
                        s.delay_ms,
                        s.node_id,
                    )
                )
            else:
                candidates.sort(key=lambda s: (self._inflight.get(s.port, 0), s.delay_ms, s.node_id))
            picked = candidates[0]
            if reserve:
                self._inflight[picked.port] = self._inflight.get(picked.port, 0) + 1
            return picked

    def recent_connections(self) -> list[dict]:
        with self._lock:
            return list(self._recent)

    def metrics(self) -> dict:
        with self._lock:
            inflight = {str(p): c for p, c in sorted(self._inflight.items()) if c > 0}
            return {
                "active_tunnels": sum(self._inflight.values()),
                **self._stats,
                "inflight_by_slot": inflight,
            }


async def _read_headers_async(
    reader: asyncio.StreamReader,
    limit: int,
    timeout: float,
) -> tuple[bytes, bytes] | None:
    data = bytearray()
    marker = b"\r\n\r\n"
    deadline = time.monotonic() + timeout
    while marker not in data:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("HTTP header read timed out")
        chunk = await asyncio.wait_for(reader.read(4096), timeout=remaining)
        if not chunk:
            return None
        data.extend(chunk)
        if len(data) > limit:
            raise ValueError("HTTP headers too large")
    index = data.index(marker)
    return bytes(data[:index]), bytes(data[index + len(marker):])


async def _pipe_one_way(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    timeout: float,
    on_write: Callable[[], None] | None = None,
) -> None:
    while True:
        chunk = await asyncio.wait_for(reader.read(65536), timeout=timeout)
        if not chunk:
            if writer.can_write_eof():
                try:
                    writer.write_eof()
                except OSError:
                    pass
            return
        if on_write is not None:
            on_write()
        writer.write(chunk)
        await asyncio.wait_for(writer.drain(), timeout=timeout)


async def _tunnel_async(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    upstream_reader: asyncio.StreamReader,
    upstream_writer: asyncio.StreamWriter,
    timeout: float,
    on_client_write: Callable[[], None] | None = None,
) -> None:
    c2u = asyncio.create_task(_pipe_one_way(client_reader, upstream_writer, timeout))
    u2c = asyncio.create_task(
        _pipe_one_way(upstream_reader, client_writer, timeout, on_write=on_client_write)
    )
    try:
        done, pending = await asyncio.wait({c2u, u2c}, return_when=asyncio.FIRST_EXCEPTION)
        for task in done:
            exc = task.exception()
            if exc is not None:
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                raise exc
        if pending:
            await asyncio.gather(*pending)
    finally:
        for task in (c2u, u2c):
            if not task.done():
                task.cancel()


async def _wait_closed_quiet(writer: asyncio.StreamWriter) -> None:
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
    except (OSError, TimeoutError, asyncio.TimeoutError, asyncio.CancelledError):
        pass


def _basic_auth(lines: list[str]) -> tuple[str, str] | None:
    for line in lines:
        if line.lower().startswith("proxy-authorization:"):
            value = line.split(":", 1)[1].strip().split(None, 1)
            if len(value) != 2 or value[0].lower() != "basic":
                return None
            try:
                decoded = base64.b64decode(value[1], validate=True).decode("utf-8")
                return tuple(decoded.split(":", 1)) if ":" in decoded else None
            except (ValueError, UnicodeDecodeError):
                return None
    return None


async def _proxy_auth_required_async(writer: asyncio.StreamWriter) -> None:
    writer.write(
        b'HTTP/1.1 407 Proxy Authentication Required\r\n'
        b'Proxy-Authenticate: Basic realm="zenpool"\r\n'
        b'Content-Length: 0\r\n\r\n'
    )
    await writer.drain()


def _authorized(lines: list[str], username: str, password: str) -> bool:
    credentials = _basic_auth(lines)
    if credentials is None:
        return False
    return (
        hmac.compare_digest(credentials[0], username)
        and hmac.compare_digest(credentials[1], password)
    )


def _parse_slot_user(username: str) -> int | None:
    if not username.startswith("slot-"):
        return None
    try:
        return int(username[5:])
    except ValueError:
        return None


def _parse_best_user(username: str) -> tuple[bool, str | None] | None:
    """Parse ``best``, ``best-<cc>``, ``best-google``, or ``best-google-<cc>``."""
    raw = (username or "").strip()
    low = raw.lower()
    if low == "best":
        return False, None
    if not low.startswith("best-"):
        return None
    suffix = raw[5:].strip().upper()
    if not suffix or suffix == "ANY":
        return False, None
    if suffix == "GOOGLE":
        return True, None
    if suffix.startswith("GOOGLE-"):
        cc = suffix[7:].strip()
        if not cc or cc == "ANY":
            return True, None
        return True, cc
    return False, suffix


_GOOGLE_PREF_INDEX: dict[str, int] = {
    cc: idx for idx, cc in enumerate(DEFAULT_GOOGLE_PREFERRED)
}


def _google_country_rank(exit_country: str) -> int:
    cc = (exit_country or "").strip().upper()
    return _GOOGLE_PREF_INDEX.get(cc, len(_GOOGLE_PREF_INDEX))


def _slot_matches_region(slot: ActiveSlot, region: str) -> bool:
    code = (region or "").strip().upper()
    if not code:
        return True
    real_cc = (slot.exit_country or "").strip().upper()
    if real_cc:
        return real_cc == code
    return _matches_region(slot.name, code)


def _looks_google_blocked(slot: ActiveSlot) -> bool:
    real_cc = (slot.exit_country or "").strip().upper()
    if real_cc:
        return real_cc in GOOGLE_BLOCKED_COUNTRIES
    return any(_matches_region(slot.name, cc) for cc in GOOGLE_BLOCKED_COUNTRIES)


_REGION_ALIASES: dict[str, tuple[str, ...]] = {
    "US": ("美国", "洛杉矶", "圣何塞", "纽约", "西雅图", "达拉斯", "芝加哥", "迈阿密", "华盛顿", "阿什本"),
    "JP": ("日本", "东京", "大阪"),
    "SG": ("新加坡", "狮城"),
    "HK": ("香港",),
    "TW": ("台湾", "台北"),
    "GB": ("英国", "伦敦"),
    "DE": ("德国", "法兰克福"),
    "KR": ("韩国", "首尔"),
}


_CLOUDFLARE_ANYCAST_NETS = (
    ipaddress.ip_network("104.16.0.0/12"),
    ipaddress.ip_network("172.64.0.0/13"),
    ipaddress.ip_network("162.158.0.0/15"),
    ipaddress.ip_network("108.162.192.0/18"),
    ipaddress.ip_network("198.41.128.0/17"),
    ipaddress.ip_network("188.114.96.0/20"),
    ipaddress.ip_network("190.93.240.0/20"),
    ipaddress.ip_network("197.234.240.0/22"),
    ipaddress.ip_network("141.101.64.0/18"),
    ipaddress.ip_network("173.245.48.0/20"),
    ipaddress.ip_network("103.21.244.0/22"),
    ipaddress.ip_network("103.22.200.0/22"),
    ipaddress.ip_network("103.31.4.0/22"),
)


def _is_anycast_cdn_ip(ip_str: str) -> bool:
    raw = (ip_str or "").strip()
    if not raw:
        return False
    try:
        addr = ipaddress.ip_address(raw)
    except ValueError:
        return False
    if addr.version != 4:
        return False
    return any(addr in net for net in _CLOUDFLARE_ANYCAST_NETS)


def _matches_region(name: str, region: str) -> bool:
    if not name or not region:
        return False
    upper = name.strip().upper()
    code = region.strip().upper()
    if (
        upper == code
        or upper.startswith(f"{code}-")
        or upper.startswith(f"{code}_")
        or upper.startswith(f"{code} ")
        or f"[{code}]" in upper
        or f"-{code}-" in upper
    ):
        return True
    for alias in _REGION_ALIASES.get(code, ()):
        if alias in name:
            return True
    return False


def _slot_from_auth(lines: list[str]) -> int | None:
    credentials = _basic_auth(lines)
    if credentials is None:
        return None
    return _parse_slot_user(credentials[0])


def method_not_supported(method: str) -> bool:
    return method not in {"CONNECT", "GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"}


def _safe_target(value: str) -> str:
    if value.startswith(("http://", "https://")):
        parsed = value.split("/", 3)
        return "/".join(parsed[:3])[:256]
    return value.rsplit(":", 1)[0][:256]


async def _reply_async(writer: asyncio.StreamWriter, status: int, reason: str) -> None:
    body = (reason + "\n").encode()
    writer.write(
        f"HTTP/1.1 {status} {reason}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
        + body
    )
    await writer.drain()
