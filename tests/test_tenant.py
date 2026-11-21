"""Multi-tenant lease and isolation tests."""
from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from unittest.mock import Mock, patch

from tests.test_pool import result
from zenpool.store import PoolStore
from zenpool.tenant import (
    MAX_BAN_TTL,
    MAX_LEASE_TTL,
    HealthMonitor,
    LeaseError,
    LeaseManager,
    TenantStore,
)


class TestTenantLeases(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.pool = PoolStore(root / "pool.sqlite3")
        self.tenants = TenantStore(root / "tenants.sqlite3")
        self.a, _ = self.tenants.create_project("project-a", max_slots=10, max_leases=100)
        self.tenants.create_target(self.a.id, "site-a")
        self.b, _ = self.tenants.create_project("project-b", max_slots=10, max_leases=100)
        self.tenants.create_target(self.b.id, "site-b")
        self.manager = LeaseManager(
            self.tenants, self.pool, gateway_port=28080, gateway_password="pw",
            max_leases_per_slot=50,
        )

    def tearDown(self):
        self.tenants.close()
        self.pool.close()
        self.temp.cleanup()

    def activate(self, items):
        self.pool.sync_candidates(items)
        ids = {item.node.id for item in items}
        self.pool.assign_ports(ids, 31000)
        self.pool.set_states(ids)

    def test_ensure_project_can_sync_legacy_key(self):
        project = self.tenants.ensure_project("legacy", "legacy", "old-key")
        self.assertIsNotNone(self.tenants.authenticate("old-key"))
        self.tenants.ensure_project("legacy", "legacy", "new-key", sync_key=True)
        self.assertIsNotNone(self.tenants.authenticate("new-key"))
        self.assertIsNone(self.tenants.authenticate("old-key"))
        self.assertEqual(self.tenants.get_project("legacy").id, project.id)

    def test_leases_spread_across_slots(self):
        # Regression: a project asking for N leases must get N different slots, not N
        # copies of whichever slot probed fastest (that turned a 24-slot pool into one
        # exit IP and made every consumer fight the per-IP quota).
        self.activate([result("n1", "8.8.8.8", delay=10),
                       result("n2", "1.1.1.1", delay=20),
                       result("n3", "9.9.9.9", delay=30)])
        slots = [self.manager.lease(self.a, "site-a", "user-%d" % i)["slot"]
                 for i in range(3)]
        self.assertEqual(len(set(slots)), 3, slots)

    def test_leases_spread_across_exit_ips(self):
        # Two slots behind the same exit IP are still one quota bucket, so the second
        # lease should prefer a different IP even though the first slot is faster.
        self.activate([result("n1", "8.8.8.8", delay=10),
                       result("n2", "1.1.1.1", delay=20)])
        first = self.manager.lease(self.a, "site-a", "user-1")
        # make n1 cheap and plentiful on the IP axis by sharing its exit IP elsewhere
        second = self.manager.lease(self.a, "site-a", "user-2")
        self.assertNotEqual(first["exit_ip"], second["exit_ip"])

    def test_sticky_lease_reuses_same_slot_and_session(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        first = self.manager.lease(self.a, "site-a", "user-1")
        second = self.manager.lease(self.a, "site-a", "user-1")
        self.assertEqual(first["slot"], second["slot"])
        self.assertEqual(first["lease_id"], second["lease_id"])
        self.assertTrue(second["reused"])

    def test_project_a_ban_does_not_hide_slot_from_b(self):
        self.activate([result("n1", "8.8.8.8")])
        lease_a = self.manager.lease(self.a, "site-a", "user-1")
        self.manager.report(self.a, lease_a["lease_id"],
                            {"action": "ban", "ttl_seconds": 60,
                             "reason": "ip_abuse", "auto_rotate": False})

        with self.assertRaises(LeaseError) as caught:
            self.manager.lease(self.a, "site-a", "user-2")
        self.assertEqual(caught.exception.code, "no_eligible_slot")

        lease_b = self.manager.lease(self.b, "site-b", "user-1")
        self.assertEqual(lease_b["slot"], lease_a["slot"])
        state_a = self.tenants.state(self.a.id, "site-a", lease_a["node_id"])
        self.assertIsNotNone(state_a)
        self.assertEqual(state_a.state, "ban")
        self.assertIsNone(self.tenants.state(self.b.id, "site-b", lease_a["node_id"]))

    def test_ban_rotates_all_sessions_of_that_slot(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        # max_slots=1 forces both sessions onto the same slot.
        project, _ = self.tenants.create_project("project-c", max_slots=1,
                                                 max_leases=10)
        self.tenants.create_target(project.id, "site-c")
        first = self.manager.lease(project, "site-c", "user-1")
        second = self.manager.lease(project, "site-c", "user-2")
        self.assertEqual(first["slot"], second["slot"])

        result_payload = self.manager.report(
            project, first["lease_id"],
            {"action": "ban", "ttl_seconds": 60, "auto_rotate": True},
        )
        self.assertEqual(result_payload["affected_leases"], 2)
        self.assertEqual(len(result_payload["rotated"]), 2)
        self.assertTrue(all(item["slot"] != first["slot"]
                            for item in result_payload["rotated"]))

    def test_rotate_replaces_lease(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        first = self.manager.lease(self.a, "site-a", "user-1")
        rotated = self.manager.rotate(self.a, first["lease_id"])
        self.assertNotEqual(first["slot"], rotated["lease"]["slot"])
        self.assertEqual(rotated["lease"]["session"], "user-1")
        old = self.tenants.get_lease(first["lease_id"])
        self.assertEqual(old.state, "rotated")

    def test_project_capacity_and_slot_capacity(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        small, _ = self.tenants.create_project("small", max_slots=1, max_leases=1)
        self.tenants.create_target(small.id, "site")
        self.manager.lease(small, "site", "user-1")
        with self.assertRaises(LeaseError) as caught:
            self.manager.lease(small, "site", "user-2")
        self.assertEqual(caught.exception.code, "capacity_exceeded")

        tight = LeaseManager(self.tenants, self.pool, gateway_port=28080,
                             gateway_password="pw", max_leases_per_slot=1)
        lease_a = tight.lease(self.a, "site-a", "user-1")
        with self.assertRaises(LeaseError) as caught:
            tight.lease(self.b, "site-b", "user-1")
        self.assertEqual(caught.exception.code, "capacity_exceeded")
        self.assertIn(lease_a["slot"], {31000, 31001})

    def test_ttl_defaults_and_caps(self):
        self.activate([result("n1", "8.8.8.8")])
        before = time.time()
        lease = self.manager.lease(self.a, "site-a", "user-1")
        expires = time.mktime(time.strptime(lease["expires_at"][:19], "%Y-%m-%dT%H:%M:%S"))
        self.assertGreaterEqual(expires, before + 290)
        self.assertLessEqual(expires, time.time() + 310)

        long_lease = self.manager.lease(self.a, "site-a", "user-2", ttl_seconds=10**9)
        record = self.tenants.get_lease(long_lease["lease_id"])
        self.assertLessEqual(record.expires_at, time.time() + MAX_LEASE_TTL + 5)

    def test_report_ok_records_latency_and_status(self):
        self.activate([result("n1", "8.8.8.8")])
        lease = self.manager.lease(self.a, "site-a", "user-1")
        out = self.manager.report(self.a, lease["lease_id"],
                                  {"action": "ok", "latency_ms": 123})
        self.assertEqual(out["action"], "ok")
        state = self.tenants.state(self.a.id, "site-a", lease["node_id"])
        self.assertEqual(state.success_count, 1)
        self.assertEqual(state.last_latency_ms, 123)
        status = self.manager.status(self.a, "site-a")
        self.assertEqual(status["targets"]["site-a"]["states"]["ok"], 1)

    def test_health_monitor_reconciles_when_pool_is_empty(self):
        """No active slot must trigger a recovery attempt, not a silent return.

        2026-11-21: a failed refresh left 0 active slots; the monitor only probed active
        members, so it never retried and the gateway stayed down until a restart.
        """
        manager = Mock()
        manager.reconcile.return_value = {"active": 3}
        monitor = HealthMonitor(self.pool, self.manager, manager, log=lambda _m: None)
        monitor._tick()
        manager.reconcile.assert_called_once_with(force=True)

        # rate limiting: an immediate second tick must not hammer reconcile again
        manager.reconcile.reset_mock()
        monitor._tick()
        manager.reconcile.assert_not_called()

    def test_health_monitor_revokes_all_projects_for_dead_slot(self):
        self.activate([result("n1", "8.8.8.8")])
        lease_a = self.manager.lease(self.a, "site-a", "user-a")
        lease_b = self.manager.lease(self.b, "site-b", "user-b")
        runtime = Mock()
        monitor = HealthMonitor(self.pool, self.manager, runtime, failures=1,
                                log=lambda _message: None)
        with patch("zenpool.tenant.port_open", return_value=False):
            monitor._tick()
        self.assertEqual(self.tenants.get_lease(lease_a["lease_id"]).state, "revoked")
        self.assertEqual(self.tenants.get_lease(lease_b["lease_id"]).state, "revoked")
        self.assertEqual(self.pool.list_members()[0].state.value, "degraded")
        runtime.reconcile.assert_called_once_with(force=True)

    def test_ban_default_ttl_and_release(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        lease = self.manager.lease(self.a, "site-a", "user-1")
        before = time.time()
        self.manager.report(self.a, lease["lease_id"],
                            {"action": "cooldown", "auto_rotate": False})
        state = self.tenants.state(self.a.id, "site-a", lease["node_id"])
        self.assertGreaterEqual(state.until, before + 3590)
        self.assertLessEqual(state.until, time.time() + 3610)

        second = self.manager.lease(self.a, "site-a", "user-2", ttl_seconds=MAX_BAN_TTL)
        released = self.manager.release(self.a, second["lease_id"])
        self.assertTrue(released["released"])
        with self.assertRaises(LeaseError) as caught:
            self.manager.report(self.a, second["lease_id"], {"action": "ok"})
        self.assertEqual(caught.exception.code, "lease_revoked")


if __name__ == "__main__":
    unittest.main()
