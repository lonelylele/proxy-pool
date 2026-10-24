"""Persistent slot pool manager around mihomo listeners and SQLite."""
from __future__ import annotations

import secrets
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Mapping

from .mihomo import Listener, MihomoProcess, port_open, render_config, wait_ports
from .model import ExitMode, Node, ProbeResult, SlotState
from .store import PoolStore, StoredMember


@dataclass(frozen=True)
class PoolSettings:
    base_port: int = 31000
    max_slots: int = 40
    gateway_port: int = 8080
    gateway_password: str = ""
    external_controller: str = "127.0.0.1:19094"
    inbound_auth: str = ""
    reload_debounce: float = 2.0
    min_slots_for_bans: int = 3
    max_ban_fraction: float = 0.30
    cooldown_short_cap: float = 120.0
    dynamic_streak_limit: int = 5


class PoolManager:
    """Owns persistent membership, stable local ports, and risk feedback."""

    def __init__(self, store: PoolStore, mihomo: MihomoProcess,
                 proxy_file: str | Path, *, settings: PoolSettings | None = None,
                 feedback_token: str | None = None,
                 log: Callable[[str], None] = print) -> None:
        self.store = store
        self.mihomo = mihomo
        self.proxy_file = Path(proxy_file)
        self.settings = settings or PoolSettings()
        self.log = log
        self._lock = threading.RLock()
        self._last_reconcile = 0.0
        self._s1_streak: dict[str, int] = {}
        self._failures: dict[str, int] = {}
        self._reconcile_after = 0.0
        self._secret = feedback_token or secrets.token_urlsafe(32)

    @property
    def feedback_token(self) -> str:
        return self._secret

    def accept_probe(self, results: list[ProbeResult]) -> dict:
        if not results:
            raise ValueError("refusing an empty probe result; existing pool remains active")
        self.store.sync_candidates(results)
        return self.reconcile()

    def reconcile(self, *, force: bool = False) -> dict:
        with self._lock:
            now = time.time()
            if not force and now - self._last_reconcile < self.settings.reload_debounce:
                return {"deferred": True, "reason": "reload debounce"}

            members = self.store.list_members(include_banned=False)
            candidates = [m for m in members if m.state in (SlotState.READY, SlotState.ACTIVE)]
            candidates = self._select_active(candidates)
            if not candidates:
                raise RuntimeError("no eligible proxy slots; previous config left unchanged")

            ports = self.store.assign_ports([m.node.id for m in candidates], self.settings.base_port)
            listeners = [
                Listener(name=f"slot-{ports[m.node.id]}", port=ports[m.node.id], proxy=m.node.name)
                for m in candidates
            ]
            unique_nodes = _unique_nodes([m.node for m in candidates])
            config = render_config(
                unique_nodes,
                listeners,
                external_controller=self.settings.external_controller,
            )
            if self.settings.inbound_auth:
                config["authentication"] = [self.settings.inbound_auth]
                config["skip-auth-prefixes"] = ["127.0.0.1/8", "::1/128"]

            proxy_text = "\n".join(
                f"http://slot-{ports[m.node.id]}:{self.settings.gateway_password}@127.0.0.1:{self.settings.gateway_port}"
                + ("#verified" if m.verified else "")
                for m in candidates
            ) + "\n"
            self.proxy_file.parent.mkdir(parents=True, exist_ok=True)
            temp_proxy = self.proxy_file.with_suffix(self.proxy_file.suffix + ".tmp")
            temp_proxy.write_text(proxy_text, encoding="utf-8")

            try:
                if self.mihomo._proc is None:
                    self.mihomo.start(config)
                    elapsed_ms = 0.0
                else:
                    elapsed_ms = self.mihomo.apply(config)
                if not wait_ports([ln.port for ln in listeners], timeout=12):
                    raise RuntimeError("not all slot listeners became ready")
                self._verify_bindings(candidates, ports)
                temp_proxy.replace(self.proxy_file)
            except Exception:
                temp_proxy.unlink(missing_ok=True)
                raise

            active_ids = {m.node.id for m in candidates}
            self.store.set_states(active_ids)
            self.store.release_unused_ports(active_ids)
            self._last_reconcile = time.time()
            self.log(f"pool active={len(candidates)} reload={elapsed_ms:.0f}ms proxyfile={self.proxy_file}")
            return {"active": len(candidates), "reload_ms": round(elapsed_ms, 1),
                    "proxy_file": str(self.proxy_file)}

    def _verify_bindings(self, candidates: list[StoredMember], ports: dict[str, int]) -> None:
        api = self.mihomo.proxies().get("proxies", {})
        for member in candidates:
            port = ports[member.node.id]
            if not port_open(port):
                raise RuntimeError(f"slot port {port} stopped listening")
            if member.node.name not in api:
                raise RuntimeError(f"mihomo API does not contain outbound {member.node.name}")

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
        # Verified slots (a business request already returned 2xx) go first;
        # within each group the fastest wins. Unverified slots still fill the
        # remaining capacity so new exits can be discovered.
        priority = lambda m: (0 if m.verified else 1,
                              m.last_ttft_ms or m.delay_ms, m.delay_ms, m.node.id)
        for group in by_ip.values():
            selected.extend(sorted(group, key=priority)[:2])
        selected.extend(sorted(dynamic, key=priority)[:5])
        selected.extend(sorted(unknown, key=priority)[:3])
        selected.sort(key=priority)
        return selected[: self.settings.max_slots]

    def report(self, *, slot_port: int, status: int, headers: Mapping[str, str] | None = None,
               body: str = "", transport_error: str = "", model: str = "",
               ttft_ms: int = 0) -> dict:
        # Legacy OpenCode compatibility only; the generic core does not import
        # target-specific policy unless this path is actually used.
        from .contrib.opencode_policy import (
            Action, ExitMode as RiskExitMode, Signal, classify, decide,
        )
        members = self.store.list_members()
        member = next((m for m in members if m.port == slot_port), None)
        if member is None:
            raise KeyError(f"unknown or unassigned slot port {slot_port}")
        if transport_error:
            status = 0
        verdict = classify(status, headers, body)
        now = time.time()
        reason = verdict.matched or verdict.message or transport_error or verdict.signal.value

        if verdict.signal is Signal.OK:
            was_verified = member.verified
            self._failures.pop(member.node.id, None)
            self._s1_streak.pop(member.node.id, None)
            self.store.record_success(member.node.id, ttft_ms)
            self.store.event(member.node.id, member.exit_ip, verdict.signal.value, "none", "success", status)
            if not was_verified:
                # Publish the #verified marker once, so the gateway can start
                # cursors on exits that already served a real request.
                try:
                    self.reconcile(force=True)
                except Exception as exc:
                    self._reconcile_after = time.time() + 30
                    self.log(f"first success recorded; proxyfile refresh deferred: "
                             f"{type(exc).__name__}: {exc}")
            return {"signal": verdict.signal.value, "action": Action.NONE.value}

        if verdict.signal is Signal.S1_IP_BANNED:
            streak = self._s1_streak.get(member.node.id, 0) + 1
            self._s1_streak[member.node.id] = streak
            mode = RiskExitMode(member.exit_mode.value)
            # Unknown mode is conservative: short-cool and request a fresh sample.
            decision = decide(verdict, mode, prior_bans=member.ban_count, s1_streak=streak)
            if decision.action is Action.KICK_SLOT:
                active = max(self.store.snapshot()["active"], 1)
                recent_bans = self.store.recent_bans(now - 3600)
                affected_slots = (self.store.active_slots_for_ip(member.exit_ip)
                                  if member.exit_mode is ExitMode.STATIC else 1)
                if (active <= self.settings.min_slots_for_bans
                        or affected_slots >= active
                        or (recent_bans + affected_slots) / active > self.settings.max_ban_fraction):
                    self.store.event(member.node.id, member.exit_ip, verdict.signal.value,
                                     "circuit_break", "automatic ban circuit open", status)
                    return {"signal": verdict.signal.value, "action": "circuit_break",
                            "reason": "ban threshold exceeded; pool unchanged"}
                self.store.ban(member.node.id, member.exit_ip,
                               until=now + decision.cooldown, reason=reason,
                               ban_shared_ip=member.exit_mode is ExitMode.STATIC)
                try:
                    result = self.reconcile(force=True)
                except Exception:
                    self._reconcile_after = now + 30
                    raise
            elif decision.action is Action.DEGRADE_SLOT:
                self.store.short_cool(member.node.id, until=now + decision.cooldown,
                                      reason=reason, status=status, signal=verdict.signal.value)
                result = self.reconcile(force=True)
            else:
                result = {"deferred_sample": True, "s1_streak": streak}
            return {"signal": verdict.signal.value, "action": decision.action.value,
                    "reason": decision.reason, "reconcile": result}

        if verdict.signal is Signal.S3_QUOTA:
            # 429 is scoped to the egress IP, not to one model: the same IP
            # answers 429 for every model once its daily allowance is spent.
            # Cool the whole slot and let the pool replace it.
            decision = decide(verdict, RiskExitMode(member.exit_mode.value))
            until = now + decision.cooldown
            self.store.quota_cool(member.node.id, until=until, reason=reason, status=status)
            if model:
                self.log(f"slot {slot_port} quota cooled for all models "
                         f"(last model={model})")
            try:
                result = self.reconcile(force=True)
            except RuntimeError:
                self.log("all eligible slots are quota/degraded; keeping current mihomo config")
                result = {"deferred": True, "reason": "all slots unavailable"}
            return {"signal": verdict.signal.value, "action": Action.QUOTA_COOL.value,
                    "cooldown": decision.cooldown, "until": until, "reconcile": result}

        if verdict.signal is Signal.S2_PROTOCOL:
            self.store.event(member.node.id, member.exit_ip, verdict.signal.value,
                             Action.ALERT_AND_FREEZE.value, reason, status)
            return {"signal": verdict.signal.value, "action": Action.ALERT_AND_FREEZE.value}

        if verdict.signal is Signal.S4_TRANSPORT:
            failures = self._failures.get(member.node.id, 0) + 1
            self._failures[member.node.id] = failures
            decision = decide(verdict, RiskExitMode(member.exit_mode.value),
                              prior_failures=failures - 1)
            self.store.short_cool(member.node.id, until=now + decision.cooldown,
                                  reason=reason, status=status, signal=verdict.signal.value)
            try:
                self.reconcile(force=True)
            except RuntimeError:
                self.log("all eligible slots are cooling; keeping current mihomo config")
            return {"signal": verdict.signal.value, "action": decision.action.value,
                    "cooldown": decision.cooldown}

        decision = decide(verdict, RiskExitMode(member.exit_mode.value))
        self.store.event(member.node.id, member.exit_ip, verdict.signal.value,
                         decision.action.value, reason, status)
        return {"signal": verdict.signal.value, "action": decision.action.value,
                "needs_disambiguation": decision.needs_disambiguation}

    def status(self) -> dict:
        members = self.store.list_members()
        slots = [m for m in members if m.port is not None]
        return {
            **self.store.snapshot(),
            "slots": [
                {"node_id": m.node.id, "name": m.node.name, "port": m.port,
                 "exit_ip": m.exit_ip, "exit_mode": m.exit_mode.value,
                 "delay_ms": m.delay_ms, "state": m.state.value,
                 "ban_until": m.ban_until, "ban_count": m.ban_count,
                 "success_count": m.success_count, "last_success": m.last_success,
                 "last_ttft_ms": m.last_ttft_ms, "best_ttft_ms": m.best_ttft_ms,
                 "verified": m.verified,
                 "last_seen": m.last_seen}
                for m in slots
            ],
            "business_verified": any(m.verified for m in slots),
        }


def _unique_nodes(nodes: list[Node]) -> list[Node]:
    out: list[Node] = []
    seen: set[str] = set()
    for node in nodes:
        if node.name not in seen:
            seen.add(node.name)
            out.append(node)
    return out
