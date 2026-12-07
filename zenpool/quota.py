"""配额治理。

ip-api.com 免费版限 45 req/min，超限 429，**持续超限会永久封禁调用方 IP**。
所以这里不是"限速"而是"不能超"，宁可慢。

对应设计文档 §4.2(a) / P0-6。
"""

from __future__ import annotations

import time
from typing import Callable, Mapping

__all__ = ["TokenBucket", "IpApiQuota"]


class TokenBucket:
    """简单的令牌桶。reserve() 不阻塞，返回"还要等几秒"。"""

    def __init__(
        self,
        rate_per_min: float,
        capacity: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate_per_min <= 0:
            raise ValueError("rate_per_min must be positive")
        self.rate_per_sec = rate_per_min / 60.0
        # 默认允许 10 秒的量作为突发
        self.capacity = capacity if capacity is not None else max(1.0, rate_per_min / 6.0)
        self._tokens = self.capacity
        self._last = clock()
        self._clock = clock

    def _refill(self) -> None:
        now = self._clock()
        elapsed = max(now - self._last, 0.0)
        self._last = now
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate_per_sec)

    def reserve(self, n: float = 1.0) -> float:
        """尽量取 n 个令牌。返回需等待的秒数（0 表示已取到）。"""
        self._refill()
        if self._tokens >= n:
            self._tokens -= n
            return 0.0
        return (n - self._tokens) / self.rate_per_sec

    def wait_for(self, n: float = 1.0) -> float:
        """只看还要等多久，不消耗令牌。"""
        self._refill()
        if self._tokens >= n:
            return 0.0
        return (n - self._tokens) / self.rate_per_sec

    @property
    def tokens(self) -> float:
        self._refill()
        return self._tokens


class IpApiQuota:
    """ip-api 专用配额：令牌桶 + 服务端回报（X-Rl / X-Ttl）自适应。"""

    def __init__(
        self,
        rate_per_min: float = 40.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.bucket = TokenBucket(min(rate_per_min, 40.0), capacity=1.0, clock=clock)
        self._clock = clock
        self._blocked_until = 0.0
        self.permanently_limited = False
        self.total_requests = 0
        self.total_429 = 0

    def wait_time(self) -> float:
        """还要等多久才能发下一次请求（不消耗额度）。"""
        now = self._clock()
        return max(0.0, self._blocked_until - now, self.bucket.wait_for(1.0))

    def acquire(self) -> float:
        """尝试占用一次请求额度。返回需等待秒数（0 = 可以立刻发）。"""
        now = self._clock()
        blocked = max(0.0, self._blocked_until - now)
        if blocked:
            return blocked
        return self.bucket.reserve()

    def observe(self, headers: Mapping[str, str]) -> None:
        """读响应头 X-Rl（剩余）/ X-Ttl（重置倒计时秒）自适应节流。"""
        self.total_requests += 1
        remaining = _int_header(headers, "x-rl")
        ttl = _int_header(headers, "x-ttl")
        if remaining is None:
            return
        # 剩余 0 次：把桶清空并按 X-Ttl 挡住，避免下一次直接吃 429
        if remaining <= 0:
            self.bucket._tokens = 0.0
            self.bucket._last = self._clock()
            if ttl:
                self._blocked_until = max(self._blocked_until, self._clock() + ttl)
        elif remaining <= 2:
            # 逼近上限时把桶的容量压到剩余量，防止突发打穿
            self.bucket._refill()
            self.bucket._tokens = min(self.bucket._tokens, float(remaining))

    def on_429(self, retry_after: float | None = None, ttl: int | None = None) -> None:
        """被限流。绝不重试打爆——那会导致永久封禁。"""
        self.total_429 += 1
        wait = retry_after or (float(ttl) if ttl else 60.0)
        self._blocked_until = max(self._blocked_until, self._clock() + wait)

    def blocked_for(self) -> float:
        return max(0.0, self._blocked_until - self._clock())


def _int_header(headers: Mapping[str, str], name: str) -> int | None:
    for key, value in headers.items():
        if key.lower() == name:
            try:
                return int(str(value).strip())
            except (TypeError, ValueError):
                return None
    return None
