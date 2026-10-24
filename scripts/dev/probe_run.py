"""跑一次完整探测，输出"这个订阅到底有多少个可用出口"。

用法：
  python scripts/dev/probe_run.py                       # 用 subs/ 下全部订阅
  python scripts/dev/probe_run.py --limit 40 --samples 2
  python scripts/dev/probe_run.py --target https://opencode.ai/

产物：
  work/probe/report.json    结构化结果（后续池子直接吃这份）
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

from zenpool.ipapi import ExitIPClient  # noqa: E402
from zenpool.mihomo import MihomoProcess, render_config  # noqa: E402
from zenpool.model import ExitMode  # noqa: E402
from zenpool.probe import Prober, ProbeSettings, summarize  # noqa: E402
from zenpool.quota import IpApiQuota  # noqa: E402
from zenpool.subparse import (  # noqa: E402
    UnsupportedSubscription,
    assign_unique_names,
    dedupe_nodes,
    parse_subscription,
)


def log(msg: str) -> None:
    print(msg, flush=True)


def load_nodes(subs_dir: Path, limit: int | None) -> list:
    files = sorted(subs_dir.glob("*.txt")) + sorted(subs_dir.glob("*.yaml"))
    if not files:
        raise SystemExit(f"{subs_dir} 下没有订阅文件")

    all_nodes = []
    for path in files:
        text = path.read_text(encoding="utf-8", errors="replace")
        try:
            nodes = parse_subscription(text, source=path.name)
        except UnsupportedSubscription as exc:
            log(f"  [跳过] {exc}")
            continue
        log(f"  {path.name}: {len(nodes)} 个节点")
        all_nodes.extend(nodes)

    unique = dedupe_nodes(all_nodes)
    log(f"跨订阅去重: {len(all_nodes)} → {len(unique)}")
    named = assign_unique_names(unique)
    if limit:
        named = named[:limit]
        log(f"限制到前 {len(named)} 个节点（--limit）")
    return named


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--subs", default=str(ROOT / "subs"))
    parser.add_argument("--mihomo", default=str(ROOT / "tools" / "mihomo" / "mihomo.exe"))
    parser.add_argument("--work", default=str(ROOT / "work" / "probe"))
    parser.add_argument("--limit", type=int, default=0, help="只测前 N 个节点（调试用）")
    parser.add_argument("--samples", type=int, default=3, help="每个节点采样次数（判定静态/动态）")
    parser.add_argument("--batch", type=int, default=24, help="Stage2 每批开多少个 listener")
    parser.add_argument("--concurrency", type=int, default=16, help="Stage1 并发")
    parser.add_argument(
        "--stage1-rounds",
        type=int,
        default=3,
        help="Stage1 重复轮数；单轮波动约 ±13%%，一天只跑一两次时要靠多轮定稳",
    )
    parser.add_argument(
        "--min-pass-rate",
        type=float,
        default=2 / 3,
        help="入池所需 Stage1 通过率（默认 2/3）",
    )
    parser.add_argument("--skip-geo", action="store_true", help="不查地理信息，减少额外请求")
    parser.add_argument(
        "--expect-status",
        default="200-399",
        help="Stage1 认可的状态码范围；留空则不校验状态码（不建议）",
    )
    parser.add_argument(
        "--target",
        default="https://www.gstatic.com/generate_204",
        help="Stage1 延迟靶点；做单站点时应改成目标站自身的轻量页",
    )
    args = parser.parse_args()

    log(f"加载订阅: {args.subs}")
    nodes = load_nodes(Path(args.subs), args.limit or None)
    if not nodes:
        log("没有可用节点")
        return 2

    workdir = Path(args.work)
    settings = ProbeSettings(
        target_url=args.target,
        expect_status=args.expect_status,
        batch_size=args.batch,
        stage1_concurrency=args.concurrency,
        stage1_rounds=args.stage1_rounds,
        min_pass_rate=args.min_pass_rate,
        samples=max(args.samples, 1),
    )

    mihomo = MihomoProcess(
        binary=Path(args.mihomo),
        workdir=workdir,
        api_base="http://127.0.0.1:19092",
        log=log,
    )
    quota = IpApiQuota(rate_per_min=40)
    ip_client = ExitIPClient(quota=quota)
    prober = Prober(mihomo, ip_client, settings, log=log)
    if args.skip_geo:
        prober.settings.lookup_geo = False

    log(f"\n启动 mihomo（{len(nodes)} 个节点，暂无 listener）…")
    base_config = render_config(nodes, [], external_controller="127.0.0.1:19092")
    try:
        mihomo.start(base_config)
        report = prober.run(nodes)
    finally:
        mihomo.stop()

    log("\n" + "=" * 66)
    log(summarize(report))
    log("=" * 66)

    kept = report.kept
    if kept:
        log(f"\n{'#':>3} {'延迟ms':>6} {'模式':<7} {'出口IP':<16} {'地区':<4} 节点")
        for index, item in enumerate(kept, 1):
            geo = item.geo
            log(
                f"{index:>3} {item.delay_ms:>6} {item.exit_mode.value:<7} "
                f"{item.exit_ip:<16} {(geo.country_code if geo else '-'):<4} "
                f"{item.node.name[:44]}"
            )

    out = Path(args.work) / "report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    temporary = out.with_suffix(".json.tmp")
    temporary.write_text(
        json.dumps(
            {
                "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "target": args.target,
                "expect_status": args.expect_status,
                "validation": "network_only",
                "business_verified": False,
                "elapsed_seconds": round(report.elapsed, 1),
                "samples_requested": settings.samples,
                "total": report.total,
                "stage1_pass": report.stage1_pass,
                "stage1_rounds": report.stage1_rounds,
                "stage1_flaky": len(report.flaky),
                "distinct_exit_ips": report.distinct_exit_ips,
                "ip_api_calls": quota.total_requests,
                "ip_api_429": quota.total_429,
                "kept": [
                    {
                        "name": item.node.name,
                        "node_id": item.node.id,
                        "source": item.node.source,
                        "type": item.node.type,
                        "server": item.node.server,
                        "port": item.node.port,
                        "delay_ms": item.delay_ms,
                        "stage1_hits": item.stage1.hits if item.stage1 else 0,
                        "stage1_rounds": item.stage1.rounds if item.stage1 else 0,
                        "stage1_pass_rate": round(item.stage1.pass_rate, 3) if item.stage1 else 0,
                        "worst_ms": item.stage1.worst_ms if item.stage1 else 0,
                        "exit_ip": item.exit_ip,
                        "exit_mode": item.exit_mode.value,
                        "samples": list(item.samples),
                        "country": item.geo.country if item.geo else "",
                        "country_code": item.geo.country_code if item.geo else "",
                        "asn": item.geo.asn if item.geo else "",
                        "is_hosting": item.geo.is_hosting if item.geo else None,
                    }
                    for item in report.kept
                ],
                "dropped": [
                    {"name": r.node.name, "delay_ms": r.delay_ms, "exit_ip": r.exit_ip,
                     "exit_mode": r.exit_mode.value, "error": r.error}
                    for r in report.probed
                    if all(r.node.id != k.node.id for k in report.kept)
                ],
                "unrecognized": [
                    {"name": r.node.name, "node_id": r.node.id,
                     "type": r.node.type, "server": r.node.server,
                     "port": r.node.port, "source": r.node.source,
                     "delay_ms": r.delay_ms,
                     "error": r.error}
                    for r in report.unrecognized
                ],
                "flaky": [
                    {"name": r.node.name, "node_id": r.node.id,
                     "type": r.node.type, "server": r.node.server,
                     "port": r.node.port, "source": r.node.source,
                     "hits": r.stage1.hits if r.stage1 else 0,
                     "rounds": r.stage1.rounds if r.stage1 else 0,
                     "delay_ms": r.delay_ms}
                    for r in report.flaky
                ],
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    temporary.replace(out)
    log(f"\n报告已写: {out}")
    log(f"ip-api 调用 {quota.total_requests} 次，429 {quota.total_429} 次")
    if report.dynamic and report.static:
        log(
            f"\n提示: 静态出口 {len(report.static)} 个（可去重、可按 IP 封禁），"
            f"动态出口 {len(report.dynamic)} 个（本轮观察到出口变化）"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
