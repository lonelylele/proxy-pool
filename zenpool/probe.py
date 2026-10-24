"""两阶段探测引擎（设计文档 §4.2）。

Stage 1  连通性 + RTT：`GET /proxies/{node}/delay`，走内核出口，**不消耗 ip-api 配额**，
         全量并发跑（实测 361 节点：串行 809s vs 并发 16 仅 59s）。
Stage 2  出口识别：为候选节点各开一个 listener 端口，经端口问 icanhazip，
         再多次采样判定**静态出口 / 动态出口**（实测同一节点可 4 次出 4 个 IP）。

完成多次采样后才去重；单次 IP 相同不足以证明两个节点出口固定。
"""

from __future__ import annotations

import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Iterable, Sequence

from .ipapi import ExitIPClient
from .mihomo import Listener, MihomoProcess, port_open, render_config, wait_ports
from .model import ExitMode, Node, ProbeResult, Stage1Stats

__all__ = [
    "ProbeSettings",
    "ProbeReport",
    "Prober",
    "aggregate_stage1",
    "classify_exit_mode",
    "select_dedup",
    "summarize",
]


@dataclass
class ProbeSettings:
    # Stage 1
    target_url: str = "https://www.gstatic.com/generate_204"
    expect_status: str = "200-399"
    delay_timeout_ms: int = 3000
    max_delay_ms: int = 8000
    stage1_concurrency: int = 16
    # 单轮探测不稳定（实测 ±13%），一天只跑一两次时必须靠多轮定稳
    stage1_rounds: int = 3
    stage1_round_gap: float = 3.0
    min_pass_rate: float = 2 / 3
    # Stage 2
    batch_size: int = 24
    base_port: int = 30000
    samples: int = 3
    sample_gap: float = 1.5
    exit_concurrency: int = 8
    exit_probe_timeout: float = 5.0
    exit_probe_urls: int = 2
    exit_retries: int = 1
    backup_per_ip: int = 1
    dynamic_keep: int = 5
    lookup_geo: bool = True

    def __post_init__(self) -> None:
        positive = (self.delay_timeout_ms, self.max_delay_ms, self.stage1_concurrency,
                    self.stage1_rounds, self.batch_size, self.samples, self.exit_concurrency,
                    self.exit_probe_timeout, self.exit_probe_urls)
        if any(value <= 0 for value in positive):
            raise ValueError("timeouts, samples, batch size and concurrency must be positive")
        if not 0 < self.min_pass_rate <= 1:
            raise ValueError("min_pass_rate must be in (0, 1]")
        if min(self.sample_gap, self.exit_retries, self.backup_per_ip, self.dynamic_keep) < 0:
            raise ValueError("gaps, retry count and retention counts cannot be negative")
        if self.stage1_round_gap < 0:
            raise ValueError("stage1_round_gap cannot be negative")
        if not 1 <= self.base_port <= 65536 - self.batch_size:
            raise ValueError("listener ports exceed the valid port range")


@dataclass
class ProbeReport:
    total: int = 0
    stage1_pass: int = 0
    probed: list[ProbeResult] = field(default_factory=list)
    kept: list[ProbeResult] = field(default_factory=list)
    # Stage1 通过但拿不到出口 IP 的节点：**不丢弃，单独列出**
    unrecognized: list[ProbeResult] = field(default_factory=list)
    # 部分轮次通过但未达 min_pass_rate：记下来但不入池
    flaky: list[ProbeResult] = field(default_factory=list)
    stage1_rounds: int = 0
    elapsed: float = 0.0

    @property
    def static(self) -> list[ProbeResult]:
        return [r for r in self.kept if r.exit_mode is ExitMode.STATIC]

    @property
    def dynamic(self) -> list[ProbeResult]:
        return [r for r in self.kept if r.exit_mode is ExitMode.DYNAMIC]

    @property
    def distinct_exit_ips(self) -> int:
        return len({r.exit_ip for r in self.kept if r.exit_ip})


# ---------------------------------------------------------------------------
# 纯逻辑（可单测）
# ---------------------------------------------------------------------------

def aggregate_stage1(samples: Sequence[int], min_pass_rate: float = 2 / 3) -> Stage1Stats:
    """把多轮延迟样本（0 = 该轮失败）聚合成一个判定。

    `delay_ms` 取**成功样本的中位数**：单轮最慢值常被队头阻塞放大，
    而最小值又容易高估质量。
    """
    rounds = len(samples)
    ok = [value for value in samples if value > 0]
    hits = len(ok)
    rate = hits / rounds if rounds else 0.0
    return Stage1Stats(
        delay_ms=int(statistics.median(ok)) if ok else 0,
        best_ms=min(ok) if ok else 0,
        worst_ms=max(ok) if ok else 0,
        hits=hits,
        rounds=rounds,
        stable=bool(ok) and rate >= min_pass_rate,
    )


def classify_exit_mode(samples: Sequence[str]) -> ExitMode:
    """由多次出口采样判断静态/动态。

    只取到 1 个有效样本时无法区分（可能恰好两次相同），返回 UNKNOWN。
    """
    valid = [s for s in samples if s]
    if len(valid) < 2:
        return ExitMode.UNKNOWN
    return ExitMode.STATIC if len(set(valid)) == 1 else ExitMode.DYNAMIC


def select_dedup(
    results: Iterable[ProbeResult],
    *,
    backup_per_ip: int = 1,
    dynamic_keep: int = 5,
) -> list[ProbeResult]:
    """去重选择。

    - 静态出口：按 exit_ip 分组，每组留延迟最低的 1 个主用 + `backup_per_ip` 个备用
    - 动态出口：不按 IP 去重（各自是独立抗封层），按延迟限 `dynamic_keep` 个
    - 没拿到出口 IP 的直接丢弃
    """
    if backup_per_ip < 0 or dynamic_keep < 0:
        raise ValueError("retention counts cannot be negative")
    static_groups: dict[str, list[ProbeResult]] = {}
    dynamic: list[ProbeResult] = []
    unknown: list[ProbeResult] = []

    for item in results:
        if not item.exit_ip or not item.ok:
            continue
        if item.exit_mode is ExitMode.DYNAMIC:
            dynamic.append(item)
        elif item.exit_mode is ExitMode.STATIC:
            static_groups.setdefault(item.exit_ip, []).append(item)
        else:
            unknown.append(item)

    kept: list[ProbeResult] = list(unknown)
    for group in static_groups.values():
        group.sort(key=lambda r: r.delay_ms)
        kept.extend(group[: 1 + backup_per_ip])

    dynamic.sort(key=lambda r: r.delay_ms)
    kept.extend(dynamic[:dynamic_keep])
    kept.sort(key=lambda r: r.delay_ms)
    return kept


def summarize(report: ProbeReport) -> str:
    pct = f"（{report.stage1_pass / report.total * 100:.0f}%）" if report.total else ""
    lines = [
        f"节点总数      : {report.total}",
        f"Stage1 稳定   : {report.stage1_pass}{pct}"
        f"（{report.stage1_rounds} 轮通过率达标）",
        f"不稳定丢弃    : {len(report.flaky)} 个（部分轮次通过，未达阈值）",
        f"入池候选      : {len(report.kept)}",
        f"不同出口 IP   : {report.distinct_exit_ips}",
        f"静态出口      : {len(report.static)} 个节点 / {len({r.exit_ip for r in report.static})} 个 IP",
        f"动态出口      : {len(report.dynamic)} 个节点",
        f"样本不足      : {sum(r.exit_mode is ExitMode.UNKNOWN for r in report.kept)} 个节点",
        "说明          : 候选池仅通过网络探测，尚未验证 OpenCode 模型调用。",
    ]
    if report.unrecognized:
        lines.append(
            f"未识别出口    : {len(report.unrecognized)} 个节点"
            f"（Stage1 通过但探测不到出口 IP，未入池）"
        )
    lines.append(f"耗时          : {report.elapsed:.1f}s")
    countries = {}
    for item in report.kept:
        if item.geo and item.geo.country_code:
            countries[item.geo.country_code] = countries.get(item.geo.country_code, 0) + 1
    if countries:
        top = sorted(countries.items(), key=lambda kv: -kv[1])
        lines.append("地区分布      : " + ", ".join(f"{k}×{v}" for k, v in top))
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 编排
# ---------------------------------------------------------------------------

class Prober:
    def __init__(
        self,
        mihomo: MihomoProcess,
        ip_client: ExitIPClient,
        settings: ProbeSettings | None = None,
        *,
        log: Callable[[str], None] = print,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.mihomo = mihomo
        self.ip = ip_client
        self.settings = settings or ProbeSettings()
        self.log = log
        self._sleep = sleep
        self.flaky: list[ProbeResult] = []

    # -- Stage 1 ---------------------------------------------------------

    def stage1(self, nodes: Sequence[Node]) -> list[ProbeResult]:
        """多轮延迟扫描，按通过率筛出稳定节点。"""
        s = self.settings
        rounds = max(s.stage1_rounds, 1)
        self.log(
            f"[Stage1] {len(nodes)} 个节点 × {rounds} 轮，并发={s.stage1_concurrency} "
            f"（要求通过率 ≥ {s.min_pass_rate:.0%}）…"
        )
        started = time.time()
        samples: dict[str, list[int]] = {node.id: [] for node in nodes}

        def one(node: Node) -> tuple[Node, int]:
            delay = self.mihomo.delay(
                node.name, s.target_url, s.delay_timeout_ms, expected=s.expect_status
            )
            return node, (delay if 0 < delay <= s.max_delay_ms else 0)

        for index in range(rounds):
            if index:
                self._sleep(s.stage1_round_gap)
            round_started = time.time()
            with ThreadPoolExecutor(max_workers=max(s.stage1_concurrency, 1)) as pool:
                for node, delay in pool.map(one, nodes):
                    samples[node.id].append(delay)
            hits = sum(1 for values in samples.values() if values[-1] > 0)
            self.log(
                f"    第 {index + 1}/{rounds} 轮：通过 {hits}/{len(nodes)}"
                f"，{time.time() - round_started:.1f}s"
            )

        stable: list[ProbeResult] = []
        flaky: list[ProbeResult] = []
        for node in nodes:
            stats = aggregate_stage1(samples[node.id], s.min_pass_rate)
            if stats.hits == 0:
                continue
            result = ProbeResult(node=node, delay_ms=stats.delay_ms, stage1=stats)
            if stats.stable:
                stable.append(result)
            else:
                result.error = f"unstable ({stats.hits}/{stats.rounds})"
                flaky.append(result)

        stable.sort(key=lambda r: r.delay_ms)
        flaky.sort(key=lambda r: r.stage1.hits if r.stage1 else 0, reverse=True)
        self.log(
            f"[Stage1] 稳定 {len(stable)} 个，不稳定 {len(flaky)} 个"
            f"（至少通过 1 轮共 {len(stable) + len(flaky)} 个），耗时 {time.time() - started:.1f}s"
        )
        self.flaky = flaky
        return stable

    # -- Stage 2 ---------------------------------------------------------

    def stage2(self, results: list[ProbeResult]) -> list[ProbeResult]:
        s = self.settings
        if not results:
            return []

        self.log(f"[Stage2a] 首轮出口探测 {len(results)} 个节点，batch={s.batch_size} …")
        chunks = _chunks(results, s.batch_size)
        for index, chunk in enumerate(chunks, 1):
            self._probe_batch(chunk, round_index=0)
            got = sum(1 for r in chunk if r.exit_ip)
            self.log(f"    batch {index}/{len(chunks)} → {got}/{len(chunk)} 拿到出口 IP")

        # Stage2 失败 ≠ 节点不可用：可能只是那一次没连上探测靶点。
        # 不重试就直接丢，会静默丢掉一半容量（实测 110 存活 → 53 拿到 IP）。
        for attempt in range(1, s.exit_retries + 1):
            failed = [r for r in results if not r.exit_ip]
            if not failed:
                break
            self.log(f"[Stage2a] 出口探测重试 {attempt}：{len(failed)} 个节点")
            self._sleep(s.sample_gap)
            for chunk in _chunks(failed, s.batch_size):
                self._probe_batch(chunk, round_index=0)

        # 所有识别成功的节点都完成采样，再决定是否共享静态出口。
        survivors = [r for r in results if r.exit_ip]
        if not survivors:
            self.log("[Stage2a] 没有任何节点拿到出口 IP")
            return []
        provisional = survivors
        self.log(
            f"[Stage2a] {len(survivors)} 个节点识别成功，"
            f"首轮观察到 {len({r.exit_ip for r in survivors})} 个出口 IP"
        )

        # 补充采样走新连接，不能用同一条持久连接证明出口稳定。
        extra = max(s.samples - 1, 0)
        if extra:
            self.log(f"[Stage2b] 补充采样 ×{extra} 用于判定静态/动态 …")
            for round_index in range(1, extra + 1):
                self._sleep(s.sample_gap)
                chunks = _chunks(provisional, s.batch_size)
                for index, chunk in enumerate(chunks, 1):
                    self._probe_batch(chunk, round_index=round_index)
                    self.log(f"    round {round_index} batch {index}/{len(chunks)} 完成")

        for item in provisional:
            item.exit_mode = classify_exit_mode(item.samples)

        final = select_dedup(
            provisional, backup_per_ip=s.backup_per_ip, dynamic_keep=s.dynamic_keep
        )
        if s.lookup_geo:
            self._attach_geo(final)

        self.log(
            f"[Stage2] 静态 {len([r for r in final if r.exit_mode is ExitMode.STATIC])}"
            f" / 动态 {len([r for r in final if r.exit_mode is ExitMode.DYNAMIC])}"
        )
        return final

    def _probe_batch(self, batch: list[ProbeResult], *, round_index: int) -> None:
        s = self.settings
        listeners = [
            Listener(
                name=f"probe-{index:02d}",
                port=s.base_port + index,
                proxy=item.node.name,
            )
            for index, item in enumerate(batch)
        ]
        config = render_config(
            [item.node for item in batch],
            listeners,
            external_controller=_host_port(self.mihomo.api_base),
        )
        self.mihomo.apply(config)
        ports = [ln.port for ln in listeners]
        if not wait_ports(ports, timeout=12):
            closed = [p for p in ports if not port_open(p)]
            self.log(f"    batch 端口未就绪: {closed[:5]}")

        def one(pair: tuple[ProbeResult, int]) -> None:
            item, port = pair
            if not port_open(port):
                if round_index == 0:
                    item.error = "port closed"
                return
            ip = self.ip.detect(
                f"http://127.0.0.1:{port}",
                timeout=s.exit_probe_timeout,
                max_urls=s.exit_probe_urls,
            )
            if round_index == 0:
                item.exit_ip = ip
                item.samples = (ip,) if ip else ()
                item.error = "" if ip else "exit probe failed"
            elif ip:
                item.samples = item.samples + (ip,)

        pairs = list(zip(batch, ports))
        with ThreadPoolExecutor(max_workers=max(s.exit_concurrency, 1)) as pool:
            list(pool.map(one, pairs))

    def _attach_geo(self, results: list[ProbeResult]) -> None:
        ips = sorted({r.exit_ip for r in results if r.exit_ip})
        if not ips:
            return
        self.log(f"[Geo] 查询 {len(ips)} 个出口 IP 的 geo（走 ip-api 配额）…")
        cache: dict[str, object] = {}
        for item in results:
            if not item.exit_ip:
                continue
            geo = cache.get(item.exit_ip)
            if geo is None:
                geo = self.ip.geo(item.exit_ip)
                cache[item.exit_ip] = geo
            item.geo = geo  # type: ignore[assignment]

    # -- 入口 -----------------------------------------------------------

    def run(self, nodes: Sequence[Node]) -> ProbeReport:
        started = time.time()
        report = ProbeReport(total=len(nodes), stage1_rounds=self.settings.stage1_rounds)
        alive = self.stage1(nodes)
        report.stage1_pass = len(alive)
        report.probed = alive
        report.flaky = self.flaky
        report.kept = self.stage2(alive)
        kept_ids = {r.node.id for r in report.kept}
        report.unrecognized = [
            r for r in alive if not r.exit_ip and r.node.id not in kept_ids
        ]
        report.elapsed = time.time() - started
        return report


def _chunks(items: Sequence[ProbeResult], size: int) -> list[list[ProbeResult]]:
    size = max(size, 1)
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def _host_port(api_base: str) -> str:
    return api_base.replace("http://", "").replace("https://", "").rstrip("/")
