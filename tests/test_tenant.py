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

    def test_first_failure_records_failure_count_one(self):
        self.activate([result("n1", "8.8.8.8")])
        lease = self.manager.lease(self.a, "site-a", "user-1")
        self.manager.report(self.a, lease["lease_id"],
                            {"action": "ban", "ttl_seconds": 60, "auto_rotate": False})
        state = self.tenants.state(self.a.id, "site-a", lease["node_id"])
        self.assertEqual(state.failure_count, 1)

    def test_concurrent_same_session_lease_reuses_without_integrity_error(self):
        from concurrent.futures import ThreadPoolExecutor

        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(
                lambda _: self.manager.lease(self.a, "site-a", "shared-session"),
                range(8),
            ))
        self.assertEqual(len({r["lease_id"] for r in results}), 1)

    def test_rotate_rejects_expired_lease(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        lease = self.manager.lease(self.a, "site-a", "user-1", ttl_seconds=60)
        with self.tenants._lock, self.tenants._db:
            self.tenants._db.execute(
                "UPDATE leases SET expires_at=? WHERE id=?",
                (time.time() - 5, lease["lease_id"]),
            )
        with self.assertRaises(LeaseError) as caught:
            self.manager.rotate(self.a, lease["lease_id"])
        self.assertEqual(caught.exception.status, 410)
        self.assertEqual(caught.exception.code, "lease_expired")

    def test_rotate_preserves_original_lease_when_no_replacement_exists(self):
        self.activate([result("n1", "8.8.8.8")])
        lease = self.manager.lease(self.a, "site-a", "user-1")
        with self.assertRaises(LeaseError):
            self.manager.rotate(self.a, lease["lease_id"])
        still_active = self.tenants.get_lease(lease["lease_id"])
        self.assertEqual(still_active.state, "active")

    def test_rotate_succeeds_at_max_slots_and_max_leases_one(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        small, _ = self.tenants.create_project("tiny", max_slots=1, max_leases=1)
        self.tenants.create_target(small.id, "site")
        first = self.manager.lease(small, "site", "user-1")
        rotated = self.manager.rotate(small, first["lease_id"])
        self.assertNotEqual(rotated["lease"]["slot"], first["slot"])

    def test_report_ok_rejects_retired_slot(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        lease = self.manager.lease(self.a, "site-a", "user-1")
        # Retire the leased node without evicting first.
        remaining = [r for r in [result("n1", "8.8.8.8"), result("n2", "1.1.1.1")]
                     if r.node.id != lease["node_id"]]
        self.pool.sync_candidates(remaining)
        with self.assertRaises(LeaseError) as caught:
            self.manager.report(self.a, lease["lease_id"], {"action": "ok"})
        self.assertEqual(caught.exception.code, "lease_revoked")

    def test_health_monitor_trips_again_after_recovery_and_batches_reconcile(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        runtime = Mock()
        monitor = HealthMonitor(self.pool, self.manager, runtime, failures=1,
                                log=lambda _m: None)
        # Both slots fail in the same tick -> reconcile should be called ONCE.
        with patch("zenpool.tenant.port_open", return_value=False):
            monitor._tick()
        runtime.reconcile.assert_called_once_with(force=True)

        # Simulate n1 recovering after cooldown and being promoted back to ACTIVE while still dead.
        self.pool.short_cool("id-n1", until=0, reason="expired")
        self.pool.list_members()  # transitions DEGRADED -> READY
        self.pool.set_states({"id-n1"})
        runtime.reconcile.reset_mock()

        with patch("zenpool.tenant.port_open", return_value=False):
            monitor._tick()
        runtime.reconcile.assert_called_once_with(force=True)
        n1 = next(m for m in self.pool.list_members() if m.node.id == "id-n1")
        self.assertEqual(n1.state.value, "degraded")

    def test_resolve_active_lease_respects_revoke_expiry_and_ban(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        lease = self.manager.lease(self.a, "site-a", "user-1")
        self.assertIn("lease_proxy", lease)
        self.assertEqual(
            self.manager.resolve_lease(lease["lease_id"]),
            (lease["slot"], lease["node_id"]),
        )
        # Banning the slot immediately invalidates cached resolution.
        self.manager.report(
            self.a, lease["lease_id"],
            {"action": "ban", "ttl_seconds": 60, "auto_rotate": False},
        )
        self.assertIsNone(self.manager.resolve_lease(lease["lease_id"]))

    def test_reconcile_active_nodes_and_prune_history(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        l1 = self.manager.lease(self.a, "site-a", "u1")
        l2 = self.manager.lease(self.a, "site-a", "u2")
        # Pretend only l1's node survived a restart.
        revoked = self.manager.reconcile_active_nodes({l1["node_id"]}, "startup_reconcile")
        self.assertEqual(revoked, 1)
        self.assertEqual(self.tenants.get_lease(l1["lease_id"]).state, "active")
        self.assertEqual(self.tenants.get_lease(l2["lease_id"]).state, "revoked")

        # Age the revoked lease and an event beyond retention, then prune.
        old = time.time() - 10 * 86400
        with self.tenants._lock, self.tenants._db:
            self.tenants._db.execute(
                "UPDATE leases SET last_seen=?, expires_at=? WHERE id=?",
                (old, old, l2["lease_id"]),
            )
            self.tenants._db.execute("UPDATE tenant_events SET at=?", (old,))
        pruned = self.tenants.prune_history(retention_seconds=7 * 86400)
        self.assertEqual(pruned["leases"], 1)
        self.assertGreaterEqual(pruned["events"], 1)
        # Active lease must remain untouched.
        self.assertIsNotNone(self.tenants.get_lease(l1["lease_id"]))
        self.assertIsNone(self.tenants.get_lease(l2["lease_id"]))

    def test_health_monitor_circuit_breaker_prevents_pool_wipeout(self):
        self.activate([
            result("n1", "8.8.8.8"),
            result("n2", "1.1.1.1"),
            result("n3", "9.9.9.9"),
            result("n4", "4.2.2.1"),
        ])
        runtime = Mock()
        monitor = HealthMonitor(self.pool, self.manager, runtime, failures=1,
                                max_fail_fraction=0.5, log=lambda _m: None)
        # All 4 slots fail in one tick (100% > 50%) -> circuit breaker skips strikes.
        with patch("zenpool.tenant.port_open", return_value=False):
            monitor._tick()
        runtime.reconcile.assert_not_called()
        self.assertEqual(len(self.pool.active_slots()), 4)

        # Only 1 of 4 fails (25% <= 50%) -> that single slot IS cooled.
        ports = {m.node.id: m.port for m in self.pool.list_members()}
        with patch.object(monitor, "_probe", side_effect=lambda p: p != ports["id-n1"]):
            monitor._tick()
        runtime.reconcile.assert_called_once_with(force=True)
        n1 = next(m for m in self.pool.list_members() if m.node.id == "id-n1")
        self.assertEqual(n1.state.value, "degraded")

    def test_health_monitor_uses_fallback_target_when_primary_fails(self):
        self.activate([result("n1", "8.8.8.8")])
        runtime = Mock()
        monitor = HealthMonitor(
            self.pool, self.manager, runtime, failures=1,
            target="https://primary.test/204",
            fallback_target="https://fallback.test/204",
            log=lambda _m: None,
        )
        ok_resp = Mock(status_code=204)
        calls = []

        def fake_get(url, proxies=None, timeout=None):
            calls.append(url)
            if "primary" in url:
                raise RuntimeError("primary down")
            return ok_resp

        fake_session = Mock()
        fake_session.get.side_effect = fake_get
        with patch("zenpool.tenant.port_open", return_value=True), \
                patch("zenpool.tenant.requests.Session", return_value=fake_session):
            self.assertTrue(monitor._probe(31000))
        self.assertEqual(calls, ["https://primary.test/204", "https://fallback.test/204"])

    def test_resolve_direct_auth_formats_and_sticky_reuse(self):
        self.activate([result("n1", "8.8.8.8"), result("n2", "1.1.1.1")])
        project, key = self.tenants.create_project("multi-target", max_slots=2, max_leases=10)
        self.tenants.create_target(project.id, "site-a")
        self.tenants.create_target(project.id, "site-b")

        # Ambiguous username without target prefix fails when project has multiple targets.
        self.assertIsNone(self.manager.resolve_direct_auth("user-1", key))
        # Explicit target~session works and stays sticky.
        first = self.manager.resolve_direct_auth("site-a~user-1", key)
        second = self.manager.resolve_direct_auth("site-a+user-1", key)
        self.assertIsNotNone(first)
        self.assertEqual(first, second)
        # Bare registered target uses session="default".
        bare = self.manager.resolve_direct_auth("site-b", key)
        self.assertIsNotNone(bare)
        self.assertIsNotNone(self.tenants.active_lease(project.id, "site-b", "default"))


if __name__ == "__main__":
    unittest.main()
