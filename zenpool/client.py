"""Lightweight client SDK for consuming ZenPool from Python projects.

Supports both:
- Full tenant API flow (sticky leases, local TTL caching, automatic cache updates
  on ``ok`` / ``rotate`` / ``ban`` / ``410``).
- Zero-API direct proxy URL helper (``direct_proxy_url``) for tools that only
  accept an ``HTTP_PROXY`` URL.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from urllib.parse import quote

import requests

__all__ = ["ZenPoolClient", "LeaseHandle", "ZenPoolError"]


class ZenPoolError(RuntimeError):
    """Error returned by the ZenPool control API."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(f"[{status} {code}] {message}")
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after


@dataclass(frozen=True)
class LeaseHandle:
    lease_id: str
    project: str
    target: str
    session: str
    slot: int
    node_id: str
    exit_ip: str
    proxy: str
    lease_proxy: str
    expires_at: float
    reused: bool = False

    @property
    def url(self) -> str:
        """Preferred proxy URL (uses lease-bound credentials when available)."""
        return self.lease_proxy or self.proxy

    @property
    def proxies(self) -> dict[str, str]:
        """Ready-to-pass dict for ``requests.get(..., proxies=lease.proxies)``."""
        target = self.url
        return {"http": target, "https": target}


def _parse_iso(value: str) -> float:
    try:
        return datetime.fromisoformat(value).timestamp()
    except (TypeError, ValueError):
        return 0.0


def _to_handle(data: dict[str, Any], *, use_lease_proxy: bool = True) -> LeaseHandle:
    proxy = str(data.get("proxy") or "")
    lease_proxy = str(data.get("lease_proxy") or proxy)
    return LeaseHandle(
        lease_id=str(data["lease_id"]),
        project=str(data.get("project") or ""),
        target=str(data.get("target") or ""),
        session=str(data.get("session") or ""),
        slot=int(data["slot"]),
        node_id=str(data.get("node_id") or ""),
        exit_ip=str(data.get("exit_ip") or ""),
        proxy=lease_proxy if use_lease_proxy else proxy,
        lease_proxy=lease_proxy,
        expires_at=_parse_iso(str(data.get("expires_at") or "")),
        reused=bool(data.get("reused", False)),
    )


class ZenPoolClient:
    """Thread-safe ZenPool control-plane client with local lease caching."""

    def __init__(
        self,
        base_url: str,
        project_key: str,
        *,
        target: str = "",
        timeout: float = 10.0,
        renew_before: float = 30.0,
        use_lease_proxy: bool = True,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.project_key = project_key
        self.default_target = target.strip()
        self.timeout = max(1.0, float(timeout))
        self.renew_before = max(0.0, float(renew_before))
        self.use_lease_proxy = use_lease_proxy
        self._owns_session = session is None
        self._session = session if session is not None else requests.Session()
        self._session.trust_env = False
        self._lock = threading.Lock()
        self._by_session: dict[tuple[str, str], LeaseHandle] = {}
        self._by_id: dict[str, tuple[str, str]] = {}

    def close(self) -> None:
        if self._owns_session:
            self._session.close()

    def __enter__(self) -> "ZenPoolClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def direct_proxy_url(
        self,
        session: str = "default",
        *,
        target: str | None = None,
        proxy_host: str = "127.0.0.1",
        proxy_port: int = 8080,
    ) -> str:
        """Build a zero-API proxy URL usable directly in ``HTTP_PROXY`` / curl / Playwright."""
        resolved_target = (target if target is not None else self.default_target).strip()
        clean_session = (session or "default").strip()
        user = f"{resolved_target}~{clean_session}" if resolved_target else clean_session
        return (
            f"http://{quote(user, safe='~+-_.')}:"
            f"{quote(self.project_key, safe='')}@{proxy_host}:{int(proxy_port)}"
        )

    def get(
        self,
        session: str,
        *,
        target: str | None = None,
        ttl_seconds: int | None = None,
        force_refresh: bool = False,
    ) -> LeaseHandle:
        """Get (or reuse) a sticky lease for ``(target, session)``."""
        resolved_target = self._resolve_target(target)
        key = (resolved_target, session.strip())
        now = time.time()
        if not force_refresh:
            with self._lock:
                cached = self._by_session.get(key)
                if cached is not None and cached.expires_at - now > self.renew_before:
                    return cached

        body: dict[str, Any] = {"target": resolved_target, "session": key[1]}
        if ttl_seconds is not None:
            body["ttl_seconds"] = int(ttl_seconds)
        data = self._request("POST", "/v1/lease", json_body=body)
        handle = _to_handle(data, use_lease_proxy=self.use_lease_proxy)
        self._cache_put(handle)
        return handle

    def report(
        self,
        lease: LeaseHandle | str,
        action: str,
        *,
        reason: str = "",
        status: int = 0,
        latency_ms: int = 0,
        ttl_seconds: int | None = None,
        auto_rotate: bool | None = None,
    ) -> dict[str, Any]:
        """Report an outcome (ok / ignore / rotate / cooldown / ban / quota) for a lease."""
        lease_id = lease.lease_id if isinstance(lease, LeaseHandle) else str(lease)
        payload: dict[str, Any] = {"action": action}
        if reason:
            payload["reason"] = reason
        if status:
            payload["status"] = int(status)
        if latency_ms:
            payload["latency_ms"] = int(latency_ms)
        if ttl_seconds is not None:
            payload["ttl_seconds"] = int(ttl_seconds)
        if auto_rotate is not None:
            payload["auto_rotate"] = bool(auto_rotate)

        try:
            data = self._request("POST", f"/v1/leases/{lease_id}/report", json_body=payload)
        except ZenPoolError as exc:
            if exc.status == 410:
                self._cache_evict_id(lease_id)
            raise

        normalized = action.strip().lower()
        if normalized == "ok" and isinstance(data.get("lease"), dict):
            self._cache_put(_to_handle(data["lease"], use_lease_proxy=self.use_lease_proxy))
        elif normalized == "rotate":
            self._cache_evict_id(lease_id)
            if isinstance(data.get("lease"), dict):
                self._cache_put(_to_handle(data["lease"], use_lease_proxy=self.use_lease_proxy))
        elif normalized in {"ban", "cooldown", "quota"}:
            self._cache_evict_id(lease_id)
            for item in data.get("revoked") or ():
                if isinstance(item, dict) and item.get("lease_id"):
                    self._cache_evict_id(str(item["lease_id"]))
            for item in data.get("rotated") or ():
                if isinstance(item, dict) and item.get("lease_id"):
                    self._cache_put(_to_handle(item, use_lease_proxy=self.use_lease_proxy))
        return data

    def rotate(
        self,
        lease: LeaseHandle | str,
        *,
        ttl_seconds: int | None = None,
    ) -> LeaseHandle:
        """Rotate a single lease onto a different slot and update the local cache."""
        lease_id = lease.lease_id if isinstance(lease, LeaseHandle) else str(lease)
        body = {"ttl_seconds": int(ttl_seconds)} if ttl_seconds is not None else {}
        try:
            data = self._request("POST", f"/v1/leases/{lease_id}/rotate", json_body=body)
        except ZenPoolError as exc:
            if exc.status == 410:
                self._cache_evict_id(lease_id)
            raise
        self._cache_evict_id(lease_id)
        handle = _to_handle(data["lease"], use_lease_proxy=self.use_lease_proxy)
        self._cache_put(handle)
        return handle

    def release(self, lease: LeaseHandle | str) -> bool:
        """Release an active lease and remove it from local cache."""
        lease_id = lease.lease_id if isinstance(lease, LeaseHandle) else str(lease)
        data = self._request("DELETE", f"/v1/leases/{lease_id}")
        self._cache_evict_id(lease_id)
        return bool(data.get("released"))

    def status(self, target: str | None = None) -> dict[str, Any]:
        """Fetch project-scoped pool status."""
        params = {"target": target} if target else None
        return self._request("GET", "/v1/status", params=params)

    # -- internals ---------------------------------------------------------

    def _resolve_target(self, target: str | None) -> str:
        resolved = (target if target is not None else self.default_target).strip()
        if not resolved:
            raise ValueError("target is required (pass target=... or set default target on client)")
        return resolved

    def _cache_put(self, handle: LeaseHandle) -> None:
        key = (handle.target, handle.session)
        with self._lock:
            previous = self._by_session.get(key)
            if previous is not None and previous.lease_id != handle.lease_id:
                self._by_id.pop(previous.lease_id, None)
            self._by_session[key] = handle
            self._by_id[handle.lease_id] = key

    def _cache_evict_id(self, lease_id: str) -> None:
        with self._lock:
            key = self._by_id.pop(lease_id, None)
            if key is not None:
                current = self._by_session.get(key)
                if current is not None and current.lease_id == lease_id:
                    self._by_session.pop(key, None)

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self.project_key}"}
        resp = self._session.request(
            method,
            f"{self.base_url}{path}",
            headers=headers,
            json=json_body,
            params=params,
            timeout=self.timeout,
        )
        try:
            data = resp.json() if resp.content else {}
        except ValueError:
            data = {"error": "invalid_response", "detail": resp.text[:200]}
        if not resp.ok:
            retry_after: float | None = None
            raw_retry = resp.headers.get("Retry-After")
            if raw_retry:
                try:
                    retry_after = float(raw_retry)
                except ValueError:
                    retry_after = None
            raise ZenPoolError(
                resp.status_code,
                str(data.get("error") or f"http_{resp.status_code}"),
                str(data.get("detail") or resp.reason or "request failed"),
                retry_after=retry_after,
            )
        return data
