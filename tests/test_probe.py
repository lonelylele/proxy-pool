"""探测引擎纯逻辑单测（§4.2 / §2.1）。"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.model import ExitMode, Node, ProbeResult  # noqa: E402
from zenpool.probe import (  # noqa: E402
    Prober,
    ProbeSettings,
    aggregate_stage1,
    classify_exit_mode,
    select_dedup,
)


def node(name: str, port: int = 443) -> Node:
    return Node(id=f"id-{name}", name=name, type="ss", server="1.1.1.1", port=port)


def result(
    name: str,
    delay: int,
    exit_ip: str = "",
    mode: ExitMode = ExitMode.UNKNOWN,
    samples: tuple[str, ...] = (),
) -> ProbeResult:
    return ProbeResult(
        node=node(name),
        delay_ms=delay,
        exit_ip=exit_ip,
        exit_mode=mode,
        samples=samples,
    )


class TestClassifyExitMode(unittest.TestCase):
    def test_same_ip_is_static(self):
        self.assertIs(classify_exit_mode(["1.1.1.1", "1.1.1.1", "1.1.1.1"]), ExitMode.STATIC)

    def test_rotating_ip_is_dynamic(self):
        """实测过这种节点：4 次采样 4 个不同 IP。"""
        self.assertIs(
            classify_exit_mode(["1.1.1.1", "2.2.2.2", "3.3.3.3"]), ExitMode.DYNAMIC
        )

    def test_single_sample_is_unknown(self):
        """只采到 1 次无法区分，必须显式 UNKNOWN，不能猜成静态。"""
        self.assertIs(classify_exit_mode(["1.1.1.1"]), ExitMode.UNKNOWN)

    def test_failures_are_ignored(self):
        self.assertIs(classify_exit_mode(["1.1.1.1", "", "1.1.1.1"]), ExitMode.STATIC)

    def test_all_failed_is_unknown(self):
        self.assertIs(classify_exit_mode(["", ""]), ExitMode.UNKNOWN)

    def test_empty_is_unknown(self):
        self.assertIs(classify_exit_mode([]), ExitMode.UNKNOWN)


class TestSelectDedup(unittest.TestCase):
    def test_static_dedup_by_ip_keeps_fastest_plus_backup(self):
        items = [
            result("a", 300, "9.9.9.9", ExitMode.STATIC),
            result("b", 100, "9.9.9.9", ExitMode.STATIC),
            result("c", 200, "9.9.9.9", ExitMode.STATIC),
        ]
        kept = select_dedup(items, backup_per_ip=1)
        self.assertEqual([r.node.name for r in kept], ["b", "c"])

    def test_static_without_backup(self):
        items = [
            result("a", 300, "9.9.9.9", ExitMode.STATIC),
            result("b", 100, "9.9.9.9", ExitMode.STATIC),
        ]
        kept = select_dedup(items, backup_per_ip=0)
        self.assertEqual([r.node.name for r in kept], ["b"])

    def test_distinct_ips_are_all_kept(self):
        items = [
            result("a", 300, "9.9.9.9", ExitMode.STATIC),
            result("b", 100, "8.8.8.8", ExitMode.STATIC),
        ]
        kept = select_dedup(items)
        self.assertEqual(len(kept), 2)

    def test_dynamic_not_deduped_by_ip(self):
        """动态出口共享同一 IP 也不该折叠（各自是独立抗封层）。"""
        items = [
            result("a", 300, "9.9.9.9", ExitMode.DYNAMIC),
            result("b", 100, "9.9.9.9", ExitMode.DYNAMIC),
        ]
        kept = select_dedup(items, dynamic_keep=5)
        self.assertEqual(len(kept), 2)

    def test_dynamic_capped_by_delay(self):
        items = [
            result(f"n{i}", 100 + i, f"9.9.9.{i}", ExitMode.DYNAMIC) for i in range(8)
        ]
        kept = select_dedup(items, dynamic_keep=3)
        self.assertEqual(len(kept), 3)
        self.assertEqual([r.node.name for r in kept], ["n0", "n1", "n2"])

    def test_unknown_not_prematurely_deduped(self):
        """单次出口相同不能证明静态，避免提前丢掉动态出口。"""
        items = [
            result("a", 300, "9.9.9.9", ExitMode.UNKNOWN),
            result("b", 100, "9.9.9.9", ExitMode.UNKNOWN),
        ]
        kept = select_dedup(items, backup_per_ip=0)
        self.assertEqual([r.node.name for r in kept], ["b", "a"])

    def test_missing_exit_ip_is_dropped(self):
        items = [result("a", 100, "", ExitMode.UNKNOWN), result("b", 200, "1.1.1.1")]
        kept = select_dedup(items)
        self.assertEqual([r.node.name for r in kept], ["b"])

    def test_result_sorted_by_delay(self):
        items = [
            result("slow", 900, "1.1.1.1", ExitMode.STATIC),
            result("fast", 100, "2.2.2.2", ExitMode.STATIC),
        ]
        self.assertEqual([r.node.name for r in select_dedup(items)], ["fast", "slow"])


class TestAggregateStage1(unittest.TestCase):
    def test_all_rounds_pass_is_stable(self):
        stats = aggregate_stage1([300, 320, 310])
        self.assertTrue(stats.stable)
        self.assertEqual(stats.hits, 3)
        self.assertEqual(stats.delay_ms, 310)
        self.assertAlmostEqual(stats.pass_rate, 1.0)

    def test_median_ignores_single_slow_round(self):
        stats = aggregate_stage1([200, 250, 4000])
        self.assertEqual(stats.delay_ms, 250)
        self.assertEqual(stats.best_ms, 200)
        self.assertEqual(stats.worst_ms, 4000)

    def test_two_of_three_passes_is_stable_by_default(self):
        stats = aggregate_stage1([300, 0, 320])
        self.assertTrue(stats.stable)
        self.assertEqual(stats.delay_ms, 310)

    def test_one_of_three_is_flaky(self):
        stats = aggregate_stage1([300, 0, 0])
        self.assertFalse(stats.stable)
        self.assertEqual(stats.hits, 1)
        self.assertAlmostEqual(stats.pass_rate, 1 / 3)

    def test_all_failed(self):
        stats = aggregate_stage1([0, 0, 0])
        self.assertFalse(stats.stable)
        self.assertEqual(stats.delay_ms, 0)
        self.assertEqual(stats.hits, 0)

    def test_single_round_needs_one_pass(self):
        self.assertTrue(aggregate_stage1([250], min_pass_rate=1.0).stable)
        self.assertFalse(aggregate_stage1([0], min_pass_rate=1.0).stable)

    def test_threshold_boundary(self):
        samples = [100, 110, 0, 0]  # 2/4 = 0.5
        self.assertTrue(aggregate_stage1(samples, min_pass_rate=0.5).stable)
        self.assertFalse(aggregate_stage1(samples, min_pass_rate=0.51).stable)

    def test_empty_samples(self):
        stats = aggregate_stage1([])
        self.assertEqual(stats.rounds, 0)
        self.assertFalse(stats.stable)

    def test_rejects_bad_threshold(self):
        with self.assertRaises(ValueError):
            ProbeSettings(min_pass_rate=0)
        with self.assertRaises(ValueError):
            ProbeSettings(min_pass_rate=1.5)
        with self.assertRaises(ValueError):
            ProbeSettings(stage1_rounds=0)


class TestProbeSampling(unittest.TestCase):
    def prober(self, samples, **kwargs):
        class StubProber(Prober):
            def _probe_batch(self, batch, *, round_index):
                for item in batch:
                    ip = samples[item.node.name][round_index]
                    if round_index == 0:
                        item.exit_ip = ip
                        item.error = "" if ip else "exit probe failed"
                        item.samples = (ip,) if ip else ()
                    elif ip:
                        item.samples += (ip,)

            def _attach_geo(self, results):
                pass

        return StubProber(None, None, ProbeSettings(sample_gap=0, **kwargs),
                          log=lambda _: None)

    def test_shared_first_ip_does_not_discard_rotating_node(self):
        items = [result(name, 100 + i) for i, name in enumerate("abc")]
        samples = {"a": ("8.8.8.8",) * 3, "b": ("8.8.8.8",) * 3,
                   "c": ("8.8.8.8", "1.1.1.1", "9.9.9.9")}
        kept = self.prober(samples, backup_per_ip=0).stage2(items)
        self.assertEqual({r.node.name for r in kept}, {"a", "c"})
        self.assertIs(items[2].exit_mode, ExitMode.DYNAMIC)

    def test_one_success_is_unknown_not_dynamic(self):
        items = [result("a", 100)]
        kept = self.prober({"a": ("8.8.8.8", "", "")}).stage2(items)
        self.assertIs(kept[0].exit_mode, ExitMode.UNKNOWN)

    def test_successful_retry_clears_previous_exit_error(self):
        from unittest.mock import Mock, patch
        item = result("a", 100)
        item.error = "exit probe failed"
        ip_client = Mock()
        ip_client.detect.return_value = "8.8.8.8"
        core = Mock(api_base="http://127.0.0.1:19092")
        p = Prober(core, ip_client, log=lambda _: None)
        with patch("zenpool.probe.wait_ports", return_value=True), \
             patch("zenpool.probe.port_open", return_value=True):
            p._probe_batch([item], round_index=0)
        self.assertTrue(item.ok)
        self.assertEqual(item.exit_ip, "8.8.8.8")

    def test_invalid_settings_fail_before_network_requests(self):
        with self.assertRaises(ValueError):
            ProbeSettings(samples=0)
        with self.assertRaises(ValueError):
            ProbeSettings(base_port=65535, batch_size=2)


if __name__ == "__main__":
    unittest.main()
