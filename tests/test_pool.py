"""Persistence and pool-manager tests."""
from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.model import ExitMode, Node, ProbeResult, SlotState
from zenpool.pool import PoolManager, PoolSettings
from zenpool.contrib.opencode_policy import Action
from zenpool.store import PoolStore


def result(name: str, ip: str, *, delay: int = 100, mode=ExitMode.STATIC) -> ProbeResult:
    node = Node(id=f"id-{name}", name=name, type="http", server="proxy.example",
                port=443, params={"tls": True}, source="test")
    return ProbeResult(node=node, exit_ip=ip, exit_mode=mode, delay_ms=delay, samples=(ip, ip))


class TestPoolStore(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = PoolStore(Path(self.temp.name) / "pool.sqlite3")

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_sync_persists_and_preserves_active_ban(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.ban(item.node.id, item.exit_ip, until=9999999999, reason="S1")
        changed = result("n1", "8.8.8.8", delay=200)
        self.store.sync_candidates([changed])
        member = self.store.list_members()[0]
        self.assertEqual(member.state, SlotState.BANNED)
        self.assertEqual(member.delay_ms, 200)

    def test_expired_ban_returns_ready_and_port_stays_stable(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        port1 = self.store.assign_ports([item.node.id], 31000)[item.node.id]
        self.store.ban(item.node.id, item.exit_ip, until=0, reason="expired")
        self.assertEqual(self.store.list_members()[0].state, SlotState.BANNED)
        self.store.sync_candidates([item])
        member = self.store.list_members()[0]
        port2 = self.store.assign_ports([item.node.id], 31000)[item.node.id]
        self.assertEqual(member.state, SlotState.READY)
        self.assertEqual(port1, port2)

    def test_static_ban_propagates_shared_ip_only(self):
        a, b, c = result("a", "8.8.8.8"), result("b", "8.8.8.8"), result("c", "1.1.1.1")
        self.store.sync_candidates([a, b, c])
        affected = self.store.ban(a.node.id, a.exit_ip, until=9999999999,
                                  reason="S1", ban_shared_ip=True)
        self.assertEqual(set(affected), {a.node.id, b.node.id})
        self.assertEqual(self.store.snapshot()["banned"], 2)

    def test_expired_degraded_recovers(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.short_cool(item.node.id, until=0, reason="timeout")
        self.assertEqual(self.store.list_members()[0].state, SlotState.READY)

    def test_removed_subscription_member_is_retired(self):
        a, b = result("a", "8.8.8.8"), result("b", "1.1.1.1")
        self.store.sync_candidates([a, b])
        self.store.sync_candidates([a])
        rows = {m.node.id: m for m in self.store.list_members()}
        self.assertEqual(rows[b.node.id].state, SlotState.RETIRED)

    def test_quota_cool_is_slot_wide_and_never_shortens(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.quota_cool(item.node.id, until=time.time() + 60, reason="http_429")
        self.store.quota_cool(item.node.id, until=time.time() + 30, reason="http_429")
        member = self.store.list_members()[0]
        self.assertIs(member.state, SlotState.DEGRADED)
        self.assertGreater(member.ban_until, time.time() + 50)
        self.assertEqual(self.store.snapshot()["quota_blocked"], 1)

    def test_probe_sync_preserves_active_quota_cool(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.quota_cool(item.node.id, until=time.time() + 60, reason="http_429")
        self.store.sync_candidates([item])
        member = self.store.list_members()[0]
        self.assertIs(member.state, SlotState.DEGRADED)
        self.assertEqual(self.store.snapshot()["quota_blocked"], 1)

    def test_record_success_marks_member_verified(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.record_success(item.node.id)
        member = self.store.list_members()[0]
        self.assertEqual(member.success_count, 1)
        self.assertTrue(member.verified)


class TestPoolManager(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = PoolStore(self.root / "pool.sqlite3")
        self.mihomo = Mock()
        self.mihomo._proc = object()
        self.mihomo.apply.return_value = 23.4
        from unittest.mock import patch
        self._wait_patch = patch("zenpool.pool.wait_ports", return_value=True)
        self._port_patch = patch("zenpool.pool.port_open", return_value=True)
        self._wait_patch.start()
        self._port_patch.start()
        from zenpool.pool import PoolSettings
        def proxies():
            config = self.mihomo.apply.call_args.args[0]
            return {"proxies": {node["name"]: {"name": node["name"]}
                                for node in config.get("proxies", [])}}
        self.mihomo.proxies.side_effect = proxies
        self.manager = PoolManager(
            self.store, self.mihomo, self.root / "proxies.txt",
            settings=PoolSettings(external_controller="127.0.0.1:19094", min_slots_for_bans=1),
            log=lambda _message: None,
        )

    def tearDown(self):
        self._wait_patch.stop()
        self._port_patch.stop()
        self.store.close()
        self.temp.cleanup()

    def test_reconcile_writes_static_proxy_entries_and_binds_listeners(self):
        items = [result("a", "8.8.8.8"), result("b", "1.1.1.1")]
        self.manager.accept_probe(items)
        proxyfile = (self.root / "proxies.txt").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(proxyfile), 2)
        self.assertTrue(all(line.startswith("http://slot-") for line in proxyfile))
        self.assertTrue(all("@127.0.0.1:8080" in line for line in proxyfile))
        self.assertTrue(all("#pool" not in line for line in proxyfile))
        config = self.mihomo.apply.call_args.args[0]
        self.assertEqual({listener["proxy"] for listener in config["listeners"]}, {"a", "b"})
        self.assertTrue(all(listener["listen"] == "127.0.0.1" for listener in config["listeners"]))

    def test_selects_fastest_static_per_ip_and_dynamic_slots(self):
        items = [
            result("slow", "8.8.8.8", delay=300),
            result("fast", "8.8.8.8", delay=100),
            result("dynamic", "2.2.2.2", delay=150, mode=ExitMode.DYNAMIC),
        ]
        self.store.sync_candidates(items)
        active = self.manager._select_active(self.store.list_members())
        self.assertEqual({m.node.name for m in active}, {"fast", "slow", "dynamic"})

    def test_s3_cools_whole_slot_for_every_model(self):
        item = result("a", "8.8.8.8")
        self.manager.accept_probe([item, result("b", "1.1.1.1")])
        port = next(m.port for m in self.store.list_members() if m.node.id == item.node.id)
        out = self.manager.report(slot_port=port, status=429, model="free-model")
        self.assertEqual(out["action"], Action.QUOTA_COOL.value)
        self.assertEqual(out["cooldown"], 60.0)
        members = {m.node.id: m for m in self.store.list_members()}
        self.assertIs(members[item.node.id].state, SlotState.DEGRADED)
        self.assertIsNot(members[item.node.id].state, SlotState.ACTIVE)
        self.assertEqual(self.store.snapshot()["quota_blocked"], 1)
        self.assertEqual(self.store.snapshot()["banned"], 0)
        self.assertNotIn("model_quotas", self.manager.status())

    def test_s2_never_modifies_slot(self):
        from tests.test_contrib_opencode_policy import S2_BODY_TOOLS
        self.manager.accept_probe([result("a", "8.8.8.8"), result("b", "1.1.1.1")])
        port = next(m.port for m in self.store.list_members() if m.state is SlotState.ACTIVE)
        out = self.manager.report(slot_port=port, status=403, body=S2_BODY_TOOLS)
        self.assertEqual(out["action"], Action.ALERT_AND_FREEZE.value)
        self.assertEqual(self.store.snapshot()["banned"], 0)

    def test_unknown_static_signal_does_not_long_ban(self):
        from tests.test_contrib_opencode_policy import S1_BODY_RAW
        item = result("a", "8.8.8.8", mode=ExitMode.UNKNOWN)
        self.manager.accept_probe([item, result("b", "1.1.1.1")])
        port = next(m.port for m in self.store.list_members() if m.node.id == item.node.id)
        out = self.manager.report(slot_port=port, status=403, body=S1_BODY_RAW)
        self.assertEqual(out["action"], Action.SHORT_COOL.value)
        self.assertEqual(self.store.snapshot()["banned"], 0)

    def test_status_never_claims_business_verified(self):
        self.manager.accept_probe([result("a", "8.8.8.8"), result("b", "1.1.1.1")])
        self.assertFalse(self.manager.status()["business_verified"])

    def test_success_marks_slot_verified_and_writes_fragment(self):
        a = result("a", "8.8.8.8", delay=300)
        b = result("b", "1.1.1.1", delay=100)
        self.manager.accept_probe([a, b])
        port = next(m.port for m in self.store.list_members() if m.node.id == a.node.id)
        out = self.manager.report(slot_port=port, status=200)
        self.assertEqual(out["action"], Action.NONE.value)
        self.manager.reconcile(force=True)
        lines = (self.root / "proxies.txt").read_text(encoding="utf-8").splitlines()
        self.assertEqual(sum(line.endswith("#verified") for line in lines), 1)
        self.assertTrue(self.manager.status()["business_verified"])

    def test_verified_slot_is_selected_before_faster_unverified(self):
        fast = result("fast", "8.8.8.8", delay=50)
        slow = result("slow", "1.1.1.1", delay=400)
        self.store.sync_candidates([fast, slow])
        self.store.record_success(slow.node.id)
        active = self.manager._select_active(self.store.list_members())
        self.assertEqual(active[0].node.name, "slow")

    def test_transport_error_short_cools_slot(self):
        item = result("a", "8.8.8.8")
        self.manager.accept_probe([item])
        port = next(m.port for m in self.store.list_members() if m.node.id == item.node.id)
        out = self.manager.report(slot_port=port, status=0, transport_error="TLS handshake timeout")
        self.assertEqual(out["signal"], "s4")
        self.assertEqual(out["action"], Action.SHORT_COOL.value)

    def test_verified_slots_sort_by_reported_ttft(self):
        a = result("a", "8.8.8.8", delay=100)
        b = result("b", "1.1.1.1", delay=200)
        self.store.sync_candidates([a, b])
        self.store.record_success(a.node.id, 3000)
        self.store.record_success(b.node.id, 800)
        active = self.manager._select_active(self.store.list_members())
        self.assertEqual(active[0].node.name, "b")
        self.assertEqual(active[0].last_ttft_ms, 800)


if __name__ == "__main__":
    unittest.main()
