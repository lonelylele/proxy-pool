"""Persistence and pool-manager tests (global layer only)."""
from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.model import ExitMode, Node, ProbeResult, SlotState
from zenpool.pool import PoolManager, PoolSettings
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

    def test_sync_persists_members(self):
        self.store.sync_candidates([result("n1", "8.8.8.8")])
        member = self.store.list_members()[0]
        self.assertEqual(member.node.id, "id-n1")
        self.assertEqual(member.state, SlotState.READY)
        self.assertEqual(member.exit_ip, "8.8.8.8")

    def test_short_cool_recovers_when_expired(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.short_cool(item.node.id, until=time.time() + 60, reason="timeout")
        self.assertEqual(self.store.list_members()[0].state, SlotState.DEGRADED)
        self.store.short_cool(item.node.id, until=0, reason="timeout")
        self.assertEqual(self.store.list_members()[0].state, SlotState.READY)

    def test_degraded_slot_is_kept_by_probe_sync(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        self.store.short_cool(item.node.id, until=time.time() + 60, reason="health")
        self.store.sync_candidates([result("n1", "8.8.8.8", delay=200)])
        member = self.store.list_members()[0]
        self.assertEqual(member.state, SlotState.DEGRADED)
        self.assertEqual(member.delay_ms, 200)

    def test_removed_subscription_member_is_retired(self):
        a, b = result("a", "8.8.8.8"), result("b", "1.1.1.1")
        self.store.sync_candidates([a, b])
        self.store.sync_candidates([a])
        rows = {m.node.id: m for m in self.store.list_members()}
        self.assertEqual(rows[b.node.id].state, SlotState.RETIRED)

    def test_port_stays_stable(self):
        item = result("n1", "8.8.8.8")
        self.store.sync_candidates([item])
        port1 = self.store.assign_ports([item.node.id], 31000)[item.node.id]
        self.store.sync_candidates([item])
        port2 = self.store.assign_ports([item.node.id], 31000)[item.node.id]
        self.assertEqual(port1, port2)

    def test_restore_states_handles_reassigned_ports_without_unique_error(self):
        a, b = result("a", "8.8.8.8"), result("b", "1.1.1.1")
        self.store.sync_candidates([a, b])
        ports = self.store.assign_ports([a.node.id, b.node.id], 31000)
        self.store.set_states({a.node.id, b.node.id})
        snap = self.store.snapshot_states()

        # Simulate ports being released and swapped to different nodes before restore.
        self.store.release_unused_ports(set())
        self.store.assign_ports([b.node.id, a.node.id], 31000)
        self.store.restore_states(snap)
        restored = {m.node.id: (m.state.value, m.port) for m in self.store.list_members()}
        self.assertEqual(restored[a.node.id], ("active", ports[a.node.id]))
        self.assertEqual(restored[b.node.id], ("active", ports[b.node.id]))

    def test_active_slots_cache_and_prune_events(self):
        a = result("a", "8.8.8.8", delay=120)
        self.store.sync_candidates([a])
        self.store.assign_ports([a.node.id], 31000)
        self.store.set_states({a.node.id})
        first = self.store.active_slots()
        second = self.store.active_slots()
        self.assertIs(first, second)  # served directly from in-memory cache
        self.assertEqual(len(first), 1)
        self.assertEqual(first[0].port, 31000)

        # Any DB write invalidates the cache immediately.
        self.store.short_cool(a.node.id, until=time.time() + 60, reason="down")
        self.assertEqual(self.store.active_slots(), [])

        # Insert an old event and verify prune_events removes only old rows.
        with self.store._lock, self.store._db:
            self.store._db.execute(
                "INSERT INTO events(at,node_id,signal,action,reason,status) VALUES(?,?,?,?,?,?)",
                (time.time() - 10 * 86400, a.node.id, "s4", "old", "old", 0),
            )
        pruned = self.store.prune_events(retention_seconds=7 * 86400)
        self.assertEqual(pruned, 1)
        self.assertEqual(self.store.snapshot()["events"], 1)

    def test_short_cool_penalizes_delay_until_fresh_probe(self):
        a = result("a", "8.8.8.8", delay=80)
        self.store.sync_candidates([a])
        self.store.short_cool(a.node.id, until=0, reason="health")
        recovered = self.store.list_members()[0]
        self.assertEqual(recovered.state, SlotState.READY)
        self.assertGreaterEqual(recovered.delay_ms, 5000)
        # Fresh probe restores real delay.
        self.store.sync_candidates([result("a", "8.8.8.8", delay=95)])
        self.assertEqual(self.store.list_members()[0].delay_ms, 95)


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

        def proxies():
            config = self.mihomo.apply.call_args.args[0]
            return {"proxies": {node["name"]: {"name": node["name"]}
                                for node in config.get("proxies", [])}}

        self.mihomo.proxies.side_effect = proxies
        self.manager = PoolManager(
            self.store, self.mihomo, self.root / "proxies.txt",
            settings=PoolSettings(external_controller="127.0.0.1:19094"),
            log=lambda _message: None,
        )

    def tearDown(self):
        self._wait_patch.stop()
        self._port_patch.stop()
        self.store.close()
        self.temp.cleanup()

    def test_sync_candidates_does_not_demote_active(self):
        """A refresh must not clear ACTIVE before the listeners are known to work."""
        from zenpool.store import PoolStore  # local import keeps the test self-contained
        items = [result("a", "8.8.8.8"), result("b", "1.1.1.1")]
        self.manager.accept_probe(items)
        active = {m.node.id for m in self.store.list_members() if m.state is SlotState.ACTIVE}
        self.assertEqual(active, {"id-a", "id-b"})

        # a second probe where one node is missing must not demote the survivor
        self.store.sync_candidates([result("a", "8.8.8.8")])
        states = {m.node.id: m.state for m in self.store.list_members(include_banned=False)}
        self.assertIs(states["id-a"], SlotState.ACTIVE)
        self.assertIs(states["id-b"], SlotState.RETIRED)

    def test_failed_reconcile_rolls_back_to_previous_pool(self):
        """2026-11-21: a bind failure left 0 active slots and the pool never recovered."""
        items = [result("a", "8.8.8.8"), result("b", "1.1.1.1")]
        self.manager.accept_probe(items)
        before = {m.node.id: m.state for m in self.store.list_members(include_banned=False)}

        # next probe brings a different node set, and the listener reload fails
        with patch("zenpool.pool.wait_ports", return_value=False):
            with self.assertRaises(RuntimeError):
                self.manager.accept_probe([result("c", "9.9.9.9")])

        after = {m.node.id: m.state for m in self.store.list_members(include_banned=False)}
        active = {node_id for node_id, state in after.items() if state is SlotState.ACTIVE}
        self.assertEqual(active, {"id-a", "id-b"}, "previous pool must stay active")
        self.assertEqual(before["id-a"], after["id-a"])
        # the node that only existed in the failed probe must not become a candidate
        self.assertIs(after["id-c"], SlotState.RETIRED)

    def test_reconcile_error_names_the_ports_that_did_not_bind(self):
        self.manager.accept_probe([result("a", "8.8.8.8")])
        with patch("zenpool.pool.wait_ports", return_value=False),                 patch("zenpool.pool.port_open", return_value=False):
            with self.assertRaises(RuntimeError) as caught:
                self.manager.reconcile(force=True)
        self.assertIn("missing:", str(caught.exception))

    def test_reconcile_writes_proxy_entries_and_binds_listeners(self):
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

    def test_status_has_no_target_specific_fields(self):
        self.manager.accept_probe([result("a", "8.8.8.8")])
        status = self.manager.status()
        self.assertNotIn("business_verified", status)
        self.assertNotIn("model_quotas", status)
        self.assertEqual(status["active"], 1)

    def test_reconcile_disambiguates_duplicate_names_across_distinct_node_ids(self):
        node1 = Node(id="id-1", name="HK-01", type="http", server="p1.example", port=443)
        node2 = Node(id="id-2", name="HK-01", type="http", server="p2.example", port=443)
        items = [
            ProbeResult(node=node1, exit_ip="8.8.8.8", exit_mode=ExitMode.STATIC, delay_ms=100, samples=("8.8.8.8", "8.8.8.8")),
            ProbeResult(node=node2, exit_ip="1.1.1.1", exit_mode=ExitMode.STATIC, delay_ms=110, samples=("1.1.1.1", "1.1.1.1")),
        ]
        self.manager.accept_probe(items)
        config = self.mihomo.apply.call_args.args[0]
        self.assertEqual(len(config["proxies"]), 2)
        self.assertEqual(len({ln["proxy"] for ln in config["listeners"]}), 2)

    def test_reconcile_evicts_leases_for_dropped_nodes(self):
        evicted: list[tuple[str, str]] = []
        self.manager.on_evict = lambda node_id, reason: evicted.append((node_id, reason))
        self.manager.accept_probe([result("a", "8.8.8.8"), result("b", "1.1.1.1")])
        self.assertEqual(evicted, [])
        self.manager.accept_probe([result("a", "8.8.8.8")])
        self.assertEqual(evicted, [("id-b", "pool_reconcile")])

    def test_reconcile_rolls_back_mihomo_when_wait_ports_fails(self):
        self.manager.accept_probe([result("a", "8.8.8.8")])
        self.mihomo.rollback.reset_mock()
        with patch("zenpool.pool.wait_ports", return_value=False):
            with self.assertRaises(RuntimeError):
                self.manager.reconcile(force=True)
        self.mihomo.rollback.assert_called_once()

    def test_reconcile_restarts_crashed_mihomo(self):
        self.manager.accept_probe([result("a", "8.8.8.8")])
        dead = Mock()
        dead.poll.return_value = 1
        self.mihomo._proc = dead
        self.mihomo.proxies.side_effect = lambda: {
            "proxies": {n["name"]: {"name": n["name"]}
                        for n in self.mihomo.start.call_args.args[0]["proxies"]}
        }
        self.manager.reconcile(force=True)
        self.mihomo.stop.assert_called_once()
        self.mihomo.start.assert_called_once()


if __name__ == "__main__":
    unittest.main()
