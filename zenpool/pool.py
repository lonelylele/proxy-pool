"""Persistent slot pool manager around mihomo listeners and SQLite."""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable

from .mihomo import Listener, MihomoProcess, port_open, render_config, wait_ports
from .model import ExitMode, Node, ProbeResult, SlotState
from .store import PoolStore, StoredMember


@dataclass(frozen=True)
class PoolSettings:
    base_port: int = 31000
    max_slots: int = 40
    gateway_host: str = "127.0.0.1"
    gateway_port: int = 8080
    gateway_password: str = ""
    external_controller: str = "127.0.0.1:19094"
    inbound_auth: str = ""
    reload_debounce: float = 2.0
    slot_ready_timeout: float = 30.0   # how long the slot listeners may take to bind


class PoolManager:
    """Owns persistent membership, stable local ports, and slot reconciliation."""

    def __init__(self, store: PoolStore, mihomo: MihomoProcess,
                 proxy_file: str | Path, *, settings: PoolSettings | None = None,
                 on_evict: Callable[[str, str], object] | None = None,
                 log: Callable[[str], None] = print) -> None:
        self.store = store
        self.mihomo = mihomo
        self.proxy_file = Path(proxy_file)
        self.settings = settings or PoolSettings()
        self.on_evict = on_evict
        self.log = log
        self._lock = threading.RLock()
        self._last_reconcile = 0.0

    def accept_probe(self, results: list[ProbeResult]) -> dict:
        """Adopt a probe result, or roll the pool back to its previous state.

        `sync_candidates()` already rewrites the member table before any listener is
        touched, so a failure further down (mihomo reload, ports not binding) used to
        leave the pool with zero active slots - and nothing retried, because the health
        monitor only probes active ones. Measured 2026-11-21: one failed refresh took
        active 40 -> 0 and the gateway answered 503 for 90 minutes until a restart.
        """
        if not results:
            raise ValueError("refusing an empty probe result; existing pool remains active")
        with self._lock:
            snapshot = self.store.snapshot_states()
            self.store.sync_candidates(results)
            try:
                return self.reconcile(force=True)
            except Exception as exc:
                self.log("reconcile failed after probe (%s: %s); rolling back to the previous "
                         "%d members" % (type(exc).__name__, exc, len(snapshot)))
                self.store.restore_states(snapshot)
                try:
                    restored = self.reconcile(force=True)
                    self.log("rollback restored the pool: active=%s" % restored.get("active"))
                except Exception as rollback_exc:
                    self.log("rollback reconcile also failed (%s: %s); pool needs attention"
                             % (type(rollback_exc).__name__, rollback_exc))
                raise

    def _mihomo_running(self) -> bool:
        proc = getattr(self.mihomo, "_proc", None)
        if proc is None:
            return False
        poll = getattr(proc, "poll", None)
        if callable(poll):
            # Real Popen returns None while alive and an int exit code once exited;
            # unittest.mock.Mock returns a Mock (not int).
            return not isinstance(poll(), int)
        return True

    def reconcile(self, *, force: bool = False) -> dict:
        with self._lock:
            now = time.time()
            if not force and now - self._last_reconcile < self.settings.reload_debounce:
                return {"deferred": True, "reason": "reload debounce"}

            all_members = self.store.list_members()
            previous_port_nodes = {m.node.id for m in all_members if m.port is not None}
            members = [m for m in all_members if m.state is not SlotState.BANNED]
            candidates = [m for m in members if m.state in (SlotState.READY, SlotState.ACTIVE)]
            candidates = self._select_active(candidates)
            if not candidates:
                raise RuntimeError("no eligible proxy slots; previous config left unchanged")

            ports = self.store.assign_ports([m.node.id for m in candidates], self.settings.base_port)
            resolved = _disambiguate_nodes(candidates)
            listeners = [
                Listener(name=f"slot-{ports[m.node.id]}", port=ports[m.node.id], proxy=node.name)
                for m, node in resolved
            ]
            config = render_config(
                [node for _, node in resolved],
                listeners,
                external_controller=self.settings.external_controller,
            )
            if self.settings.inbound_auth:
                config["authentication"] = [self.settings.inbound_auth]
                config["skip-auth-prefixes"] = ["127.0.0.1/8", "::1/128"]

            proxy_text = "\n".join(
                f"http://slot-{ports[m.node.id]}:{self.settings.gateway_password}@{self.settings.gateway_host}:{self.settings.gateway_port}"
                for m in candidates
            ) + "\n"
            self.proxy_file.parent.mkdir(parents=True, exist_ok=True)
            temp_proxy = self.proxy_file.with_suffix(self.proxy_file.suffix + ".tmp")
            temp_proxy.write_text(proxy_text, encoding="utf-8")

            reloaded = False
            try:
                if not self._mihomo_running():
                    if getattr(self.mihomo, "_proc", None) is not None:
                        self.mihomo.stop()
                    self.mihomo.start(config)
                    elapsed_ms = 0.0
                else:
                    elapsed_ms = self.mihomo.apply(config)
                    reloaded = True
                if not wait_ports([ln.port for ln in listeners],
                                  timeout=self.settings.slot_ready_timeout):
                    missing = [ln.port for ln in listeners if not port_open(ln.port)]
                    raise RuntimeError(
                        "not all slot listeners became ready within %.0fs (missing: %s)"
                        % (self.settings.slot_ready_timeout,
                           ", ".join(str(p) for p in missing[:10]) or "unknown"))
                self._verify_bindings(resolved, ports)
                temp_proxy.replace(self.proxy_file)
            except Exception:
                temp_proxy.unlink(missing_ok=True)
                if reloaded:
                    try:
                        self.mihomo.rollback()
                    except Exception:
                        pass
                raise

            active_ids = {m.node.id for m in candidates}
            self.store.set_states(active_ids)
            self.store.release_unused_ports(active_ids)
            evicted_ids = previous_port_nodes - active_ids
            if self.on_evict and evicted_ids:
                for node_id in sorted(evicted_ids):
                    try:
                        self.on_evict(node_id, "pool_reconcile")
                    except Exception as exc:
                        self.log(f"lease eviction failed for {node_id}: {type(exc).__name__}: {exc}")
            self._last_reconcile = time.time()
            self.log(f"pool active={len(candidates)} reload={elapsed_ms:.0f}ms proxyfile={self.proxy_file}")
            return {"active": len(candidates), "reload_ms": round(elapsed_ms, 1),
                    "proxy_file": str(self.proxy_file)}

    def _verify_bindings(self, resolved: list[tuple[StoredMember, Node]],
                         ports: dict[str, int]) -> None:
        api = self.mihomo.proxies().get("proxies", {})
        for member, node in resolved:
            port = ports[member.node.id]
            if not port_open(port):
                raise RuntimeError(f"slot port {port} stopped listening")
            if node.name not in api:
                raise RuntimeError(f"mihomo API does not contain outbound {node.name}")

    def _select_active(self, members: list[StoredMember]) -> list[StoredMember]:
        # Keep static-IP backups, but collapse duplicate static exits beyond one backup.
        by_ip: dict[str, list[StoredMember]] = {}
        dynamic: list[StoredMember] = []
        unknown: list[StoredMember] = []
        for member in members:
            if member.exit_mode is ExitMode.DYNAMIC:
                dynamic.append(member)
            elif member.exit_mode is ExitMode.UNKNOWN or not member.exit_ip:
                unknown.append(member)
            else:
                by_ip.setdefault(member.exit_ip, []).append(member)
        selected: list[StoredMember] = []
        # Fastest exit first; ties broken by slot identity for stable ordering.
        priority = lambda m: (m.delay_ms, m.node.id)
        for group in by_ip.values():
            selected.extend(sorted(group, key=priority)[:2])
        selected.extend(sorted(dynamic, key=priority)[:5])
        selected.extend(sorted(unknown, key=priority)[:3])
        selected.sort(key=priority)
        return selected[: self.settings.max_slots]

    def status(self) -> dict:
        members = self.store.list_members()
        slots = [m for m in members if m.port is not None]
        return {
            **self.store.snapshot(),
            "slots": [
                {"node_id": m.node.id, "name": m.node.name, "port": m.port,
                 "exit_ip": m.exit_ip, "exit_mode": m.exit_mode.value,
                 "delay_ms": m.delay_ms, "state": m.state.value,
                 "ban_until": m.ban_until,
                 "last_seen": m.last_seen,
                 "exit_country": m.exit_country,
                 "google_gl": m.google_gl,
                 "google_clean": m.google_clean,
                 "geo_checked_at": m.geo_checked_at}
                for m in slots
            ],
        }


def _disambiguate_nodes(candidates: list[StoredMember]) -> list[tuple[StoredMember, Node]]:
    """Keep node names unique across distinct node_ids without dropping any slot."""
    used: set[str] = set()
    out: list[tuple[StoredMember, Node]] = []
    for member in candidates:
        name = member.node.name
        if name not in used:
            used.add(name)
            out.append((member, member.node))
            continue
        candidate = f"{name}#{member.node.id[:8]}"
        suffix = 2
        while candidate in used:
            candidate = f"{name}#{member.node.id[:8]}-{suffix}"
            suffix += 1
        used.add(candidate)
        out.append((member, replace(member.node, name=candidate)))
    return out
