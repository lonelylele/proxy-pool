"""诊断：Stage1 是否校验状态码，会差多少节点。

背景：mihomo 的 `/proxies/{name}/delay` 只在传了 `expected` 参数时才校验状态码
（adapter/adapter.go 的 URLTest：`expectedStatus == nil` 则任何响应都算成功）。

注意：单轮 A/B 对比会被节点本身的抖动污染（上一版脚本就踩到了：
有节点只在"严格"那轮通过，而严格判据不可能比宽松多通过）。
所以这里**交替多轮**跑，按节点统计：
  - 宽松通过、严格从未通过  → 真正的非 2xx/3xx 响应
  - 严格通过、宽松从未通过  → 不可能发生，说明是抖动

用法： python scripts/dev/check_stage1_criteria.py [--rounds 2]
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

from zenpool.ipapi import ExitIPClient  # noqa: E402
from zenpool.mihomo import MihomoProcess, render_config  # noqa: E402
from zenpool.probe import Prober, ProbeSettings  # noqa: E402
from scripts.probe_run import load_nodes  # noqa: E402


def log(msg: str) -> None:
    print(msg, flush=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=2, help="每种判据跑几轮")
    args = parser.parse_args()

    nodes = load_nodes(ROOT / "subs", None)
    workdir = ROOT / "work" / "stage1-criteria"
    mihomo = MihomoProcess(
        binary=ROOT / "tools" / "mihomo" / "mihomo.exe",
        workdir=workdir,
        api_base="http://127.0.0.1:19093",
        log=log,
    )
    ip_client = ExitIPClient()

    hits: dict[str, dict[str, list[bool]]] = defaultdict(lambda: {"loose": [], "strict": []})
    modes = [("loose", ""), ("strict", "204")]

    try:
        mihomo.start(render_config(nodes, [], external_controller="127.0.0.1:19093"))
        for round_index in range(1, args.rounds + 1):
            for label, expect in modes:
                settings = ProbeSettings(
                    target_url="https://www.gstatic.com/generate_204",
                    expect_status=expect,
                    stage1_concurrency=16,
                )
                passed = {
                    r.node.name
                    for r in Prober(mihomo, ip_client, settings, log=log).stage1(nodes)
                }
                for node in nodes:
                    hits[node.name][label].append(node.name in passed)
                log(f"    round {round_index} [{label}] 通过 {len(passed)}")

        log("\n" + "=" * 62)
        loose_any = [n for n, h in hits.items() if any(h["loose"])]
        strict_any = [n for n, h in hits.items() if any(h["strict"])]
        log(f"宽松至少通过一次 : {len(loose_any)}")
        log(f"严格至少通过一次 : {len(strict_any)}")

        loose_only = [n for n, h in hits.items() if any(h["loose"]) and not any(h["strict"])]
        strict_only = [n for n, h in hits.items() if any(h["strict"]) and not any(h["loose"])]
        log(f"仅宽松通过（真非 204 候选）: {len(loose_only)}")
        for name in sorted(loose_only)[:20]:
            log(f"    - {name[:56]}")
        log(f"仅严格通过（不可能 → 抖动）: {len(strict_only)}")
        for name in sorted(strict_only)[:10]:
            log(f"    ! {name[:56]}")
        log("=" * 62)

        if loose_only and not strict_only:
            log("结论：确实存在返回非 204 但旧判据会放行的节点，expected 不能省。")
        elif strict_only and not loose_only:
            log("结论：差异全部来自抖动，本实验未能隔离出状态码的影响。")
        elif loose_only and strict_only:
            log("结论：两个方向都有，抖动仍占主导；expected 仍应保留（零成本且逻辑正确），"
                "但不能宣称它带来了可测量的通过数变化。")
        else:
            log("结论：两类判据无差异，这些节点返回的就是 204。")
        return 0
    finally:
        mihomo.stop()


if __name__ == "__main__":
    sys.exit(main())
