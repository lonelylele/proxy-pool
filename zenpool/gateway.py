"""Local HTTP forward proxy that pins each TCP tunnel to one active mihomo slot.

The gateway deliberately does not inspect TLS payloads. HTTPS error feedback must be
reported by an application that sees the decrypted response (for example, an
instrumented opencode2api instance) through the authenticated control endpoint.
"""
from __future__ import annotations

import base64
import json
import select
import socket
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from typing import Callable

from .model import SlotState
from .store import PoolStore


@dataclass(frozen=True)
class GatewaySettings:
    host: str = "127.0.0.1"
    port: int = 8080
    username: str = ""
    password: str = ""
    connect_timeout: float = 10.0
    max_header_bytes: int = 65536
    idle_timeout: float = 300.0
    max_inflight_per_slot: int = 64
    max_qps_per_slot: float = 5.0
    queue_timeout: float = 2.0


class ForwardProxy:
    def __init__(self, store: PoolStore, settings: GatewaySettings | None = None,
                 log: Callable[[str], None] = print) -> None:
        self.store = store
        self.settings = settings or GatewaySettings()
        self.log = log
        self._stop = threading.Event()
        self._server: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._inflight: dict[int, int] = {}
        self._tokens: dict[int, float] = {}
        self._token_times: dict[int, float] = {}
        self._recent: deque[dict] = deque(maxlen=1000)

    def start(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.settings.host, self.settings.port))
        server.listen(256)
        server.settimeout(1.0)
        self._server = server
        self._thread = threading.Thread(target=self._accept, name="zenpool-proxy", daemon=True)
        self._thread.start()
        self.log(f"HTTP proxy listening on {self.settings.host}:{self.settings.port}")

    def stop(self) -> None:
        self._stop.set()
        if self._server:
            self._server.close()
        if self._thread:
            self._thread.join(timeout=5)

    def _accept(self) -> None:
        assert self._server is not None
        while not self._stop.is_set():
            try:
                client, address = self._server.accept()
            except (socket.timeout, OSError):
                continue
            threading.Thread(target=self._handle, args=(client, address), daemon=True).start()

    def _handle(self, client: socket.socket, address) -> None:
        upstream: socket.socket | None = None
        slot_port: int | None = None
        request_id = uuid.uuid4().hex[:16]
        try:
            client.settimeout(self.settings.connect_timeout)
            data = _read_headers(client, self.settings.max_header_bytes)
            if not data:
                return
            head, rest = data
            lines = head.decode("iso-8859-1").split("\r\n")
            request = lines[0].split()
            if len(request) < 3:
                _reply(client, 400, "Bad Request")
                return
            method = request[0].upper()
            if method_not_supported(method):
                _reply(client, 405, "Method Not Allowed")
                return
            if self.settings.username == "*":
                credentials = _basic_auth(lines[1:])
                if credentials is None or credentials[1] != self.settings.password:
                    _proxy_auth_required(client)
                    return
            elif self.settings.username and not _authorized(lines[1:], self.settings.username, self.settings.password):
                _proxy_auth_required(client)
                return

            forced_port = _slot_from_auth(lines[1:]) if self.settings.username == "*" else None
            if self.settings.username == "*" and forced_port is None:
                _proxy_auth_required(client)
                return
            member = self._pick_slot(forced_port)
            if member is None:
                _reply(client, 503, "No active proxy slots")
                return
            slot_port = member.port
            if not self._acquire_rate(slot_port):
                _reply(client, 429, "Slot rate limit")
                return
            with self._lock:
                self._inflight[slot_port] = self._inflight.get(slot_port, 0) + 1
                self._recent.append({"id": request_id, "port": slot_port,
                                     "node_id": member.node.id, "at": time.time(),
                                     "target": _safe_target(request[1])})

            upstream = socket.create_connection(("127.0.0.1", slot_port), self.settings.connect_timeout)
            upstream.settimeout(self.settings.idle_timeout)
            client.settimeout(self.settings.idle_timeout)
            # Never forward credentials used to authenticate to this gateway.
            forwarded = [lines[0]] + [line for line in lines[1:]
                                       if not line.lower().startswith(("proxy-authorization:", "proxy-connection:"))]
            upstream.sendall("\r\n".join(forwarded).encode("iso-8859-1") + b"\r\n\r\n" + rest)
            if method == "CONNECT":
                # The slot listener performs its own CONNECT to the requested destination.
                response = _read_headers(upstream, self.settings.max_header_bytes)
                if response is None:
                    _reply(client, 502, "Slot did not respond")
                    return
                response_head, response_rest = response
                first = response_head.split(b"\r\n", 1)[0]
                if b" 200 " not in first:
                    client.sendall(response_head + b"\r\n\r\n" + response_rest)
                    return
                # Header is outside the encrypted TLS stream and can be used by
                # a custom caller to correlate a tunnel with this slot.
                client.sendall(response_head + b"\r\nProxy-Agent: zenpool/" + request_id.encode() + b"\r\n\r\n" + response_rest)
            else:
                if rest:
                    pass
            _tunnel(client, upstream, self.settings.idle_timeout)
        except (OSError, TimeoutError, ValueError) as exc:
            try:
                _reply(client, 502, "Proxy connection failed")
            except OSError:
                pass
            self.log(f"proxy connection {request_id} failed: {type(exc).__name__}")
        finally:
            if upstream:
                try:
                    upstream.close()
                except OSError:
                    pass
            try:
                client.close()
            except OSError:
                pass
            if slot_port is not None:
                with self._lock:
                    self._inflight[slot_port] = max(0, self._inflight.get(slot_port, 1) - 1)

    def _acquire_rate(self, port: int) -> bool:
        rate = self.settings.max_qps_per_slot
        if rate <= 0:
            return True
        deadline = time.monotonic() + self.settings.queue_timeout
        with self._lock:
            while True:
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
                self._lock.release()
                try:
                    time.sleep(wait)
                finally:
                    self._lock.acquire()

    def _pick_slot(self, forced_port: int | None = None):
        now = time.time()
        members = self.store.list_members(include_banned=False)
        candidates = [m for m in members
                      if m.port is not None and m.state is SlotState.ACTIVE
                      and m.ban_until <= now
                      and (forced_port is None or m.port == forced_port)]
        with self._lock:
            candidates = [m for m in candidates
                          if self._inflight.get(m.port, 0) < self.settings.max_inflight_per_slot]
            if not candidates:
                return None
            candidates.sort(key=lambda m: (self._inflight.get(m.port, 0), m.delay_ms, m.node.id))
            return candidates[0]

    def recent_connections(self) -> list[dict]:
        with self._lock:
            return list(self._recent)


def _read_headers(sock: socket.socket, limit: int) -> tuple[bytes, bytes] | None:
    data = bytearray()
    marker = b"\r\n\r\n"
    while marker not in data:
        chunk = sock.recv(4096)
        if not chunk:
            return None
        data.extend(chunk)
        if len(data) > limit:
            raise ValueError("HTTP headers too large")
    index = data.index(marker)
    return bytes(data[:index]), bytes(data[index + len(marker):])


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


def _proxy_auth_required(sock: socket.socket) -> None:
    sock.sendall(b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"zenpool\"\r\nContent-Length: 0\r\n\r\n")


def _authorized(lines: list[str], username: str, password: str) -> bool:
    return _basic_auth(lines) == (username, password)


def _slot_from_auth(lines: list[str]) -> int | None:
    credentials = _basic_auth(lines)
    if credentials is None or not credentials[0].startswith("slot-"):
        return None
    try:
        return int(credentials[0][5:])
    except ValueError:
        return None


def method_not_supported(method: str) -> bool:
    return method not in {"CONNECT", "GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"}


def _safe_target(value: str) -> str:
    if value.startswith(("http://", "https://")):
        parsed = value.split("/", 3)
        return "/".join(parsed[:3])[:256]
    return value.rsplit(":", 1)[0][:256]


def _reply(sock: socket.socket, status: int, reason: str) -> None:
    body = (reason + "\n").encode()
    sock.sendall(f"HTTP/1.1 {status} {reason}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)


def _tunnel(left: socket.socket, right: socket.socket, timeout: float) -> None:
    peers = [left, right]
    while True:
        readable, _, exceptional = select.select(peers, [], peers, timeout)
        if exceptional or not readable:
            return
        for source in readable:
            target = right if source is left else left
            data = source.recv(65536)
            if not data:
                return
            target.sendall(data)
