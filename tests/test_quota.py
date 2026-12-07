"""配额治理单测（§4.2(a) / P0-6）。"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.quota import IpApiQuota, TokenBucket  # noqa: E402


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestTokenBucket(unittest.TestCase):
    def test_burst_then_throttle(self):
        clock = FakeClock()
        bucket = TokenBucket(60, capacity=2, clock=clock)  # 1/s, 容量 2
        self.assertEqual(bucket.reserve(), 0.0)
        self.assertEqual(bucket.reserve(), 0.0)
        wait = bucket.reserve()
        self.assertAlmostEqual(wait, 1.0, places=3)

    def test_refills_over_time(self):
        clock = FakeClock()
        bucket = TokenBucket(60, capacity=1, clock=clock)
        bucket.reserve()
        clock.advance(0.5)
        self.assertAlmostEqual(bucket.wait_for(), 0.5, places=3)
        clock.advance(0.5)
        self.assertEqual(bucket.reserve(), 0.0)

    def test_wait_for_does_not_consume(self):
        clock = FakeClock()
        bucket = TokenBucket(60, capacity=1, clock=clock)
        bucket.reserve()
        clock.advance(1.0)
        self.assertEqual(bucket.wait_for(), 0.0)
        self.assertEqual(bucket.reserve(), 0.0)

    def test_rejects_bad_rate(self):
        with self.assertRaises(ValueError):
            TokenBucket(0)


class TestIpApiQuota(unittest.TestCase):
    def test_observe_zero_remaining_blocks(self):
        clock = FakeClock()
        quota = IpApiQuota(rate_per_min=40, clock=clock)
        quota.observe({"X-Rl": "0", "X-Ttl": "30"})
        self.assertAlmostEqual(quota.blocked_for(), 30.0, places=3)
        self.assertGreater(quota.acquire(), 29.0)

    def test_observe_low_remaining_caps_burst(self):
        clock = FakeClock()
        quota = IpApiQuota(rate_per_min=40, clock=clock)
        quota.observe({"X-Rl": "1", "X-Ttl": "10"})
        # 容量被压到 1，第二次必须等
        self.assertEqual(quota.acquire(), 0.0)
        self.assertGreater(quota.acquire(), 0.0)

    def test_429_blocks_and_counts(self):
        clock = FakeClock()
        quota = IpApiQuota(clock=clock)
        quota.on_429(retry_after=15)
        self.assertEqual(quota.total_429, 1)
        self.assertAlmostEqual(quota.blocked_for(), 15.0, places=3)

    def test_429_defaults_to_60s(self):
        clock = FakeClock()
        quota = IpApiQuota(clock=clock)
        quota.on_429()
        self.assertAlmostEqual(quota.blocked_for(), 60.0, places=3)

    def test_429_does_not_shorten_existing_block(self):
        clock = FakeClock()
        quota = IpApiQuota(clock=clock)
        quota.on_429(retry_after=120)
        clock.advance(10)
        quota.on_429(retry_after=5)
        self.assertAlmostEqual(quota.blocked_for(), 110.0, places=3)

    def test_ignores_garbage_headers(self):
        clock = FakeClock()
        quota = IpApiQuota(clock=clock)
        quota.observe({"X-Rl": "abc", "X-Ttl": "xyz"})
        self.assertEqual(quota.blocked_for(), 0.0)

    def test_header_case_insensitive(self):
        clock = FakeClock()
        quota = IpApiQuota(clock=clock)
        quota.observe({"x-rl": "0", "x-ttl": "12"})
        self.assertAlmostEqual(quota.blocked_for(), 12.0, places=3)

    def test_observe_zero_remaining_without_ttl_syncs_refill_clock(self):
        clock = FakeClock()
        quota = IpApiQuota(rate_per_min=40, clock=clock)
        self.assertEqual(quota.acquire(), 0.0)
        # Time passes while request is in flight; server then reports X-Rl: 0 without X-Ttl.
        clock.advance(5.0)
        quota.observe({"X-Rl": "0"})
        # Next acquire must wait instead of getting refilled from stale _last.
        self.assertGreater(quota.acquire(), 0.0)


if __name__ == "__main__":
    unittest.main()
