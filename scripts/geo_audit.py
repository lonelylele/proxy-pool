"""Audit ZenPool slots for real exit country and Google 送中 status.

Examples:
    # Show latest geo-audit table from a running ZenPool control server
    python scripts/geo_audit.py --control-url http://127.0.0.1:28082

    # Trigger a fresh audit pass on the server first, then print the table
    python scripts/geo_audit.py --control-url http://127.0.0.1:28082 --refresh

    # Audit one proxy URL directly (e.g. best-google gateway route)
    python scripts/geo_audit.py --proxy http://best-google:<pw>@127.0.0.1:28080
"""
from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import requests

from zenpool.geo_audit import audit_proxy


def _clean_label(flag: int) -> str:
    if flag == 1:
        return "CLEAN"
    if flag == 0:
        return "BLOCK/CN"
    return "UNAUDITED"


def _print_status_table(slots: list[dict]) -> None:
    header = (
        f"{'SLOT':<11} {'IPINFO':<6} {'YT_GL':<6} {'GOOGLE':<10} "
        f"{'DELAY':>6} {'STATE':<9} {'EXIT_IP':<16} NODE"
    )
    print(header)
    print("-" * len(header) + "--------------------")
    for s in sorted(slots, key=lambda x: (-(int(x.get("google_clean", -1))), int(x.get("delay_ms", 0)), int(x.get("port", 0)))):
        port = s.get("port", "-")
        cc = s.get("exit_country") or "-"
        gl = s.get("google_gl") or "-"
        gflag = _clean_label(int(s.get("google_clean", -1)))
        delay = f"{s.get('delay_ms', 0)}ms"
        state = s.get("state") or "-"
        ip = s.get("exit_ip") or "-"
        name = s.get("name") or "-"
        print(
            f"slot-{port:<6} {cc:<6} {gl:<6} {gflag:<10} "
            f"{delay:>6} {state:<9} {ip:<16} {name}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="ZenPool real exit-country and Google-clean audit CLI")
    parser.add_argument("--control-url", default="http://127.0.0.1:28082",
                        help="ZenPool control API base URL")
    parser.add_argument("--refresh", action="store_true",
                        help="trigger POST /geo-audit on the control server before displaying status")
    parser.add_argument("--direct", action="store_true",
                        help="audit every active slot directly via http://127.0.0.1:<port>")
    parser.add_argument("--proxy", default="",
                        help="audit a single proxy URL directly and exit")
    parser.add_argument("--timeout", type=float, default=8.0)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--json", action="store_true", dest="as_json",
                        help="output machine-readable JSON")
    args = parser.parse_args()

    if args.proxy:
        res = audit_proxy(args.proxy, timeout=args.timeout)
        if args.as_json:
            print(json.dumps(asdict(res), ensure_ascii=False, indent=2))
        else:
            print(
                f"verdict={res.verdict} clean={res.google_clean} sent_to_cn={res.sent_to_cn} "
                f"exit_ip={res.exit_ip or '-'} ipinfo={res.exit_country or '-'} "
                f"yt_gl={res.google_gl or '-'} rtt={res.rtt_ms}ms"
                + (f" err={res.error}" if res.error else "")
            )
        return 0 if res.google_clean else 2

    base = args.control_url.rstrip("/")
    sess = requests.Session()
    sess.trust_env = False
    try:
        if args.refresh and not args.direct:
            resp = sess.post(f"{base}/geo-audit", timeout=60)
            resp.raise_for_status()
            if not args.as_json:
                print("geo-audit triggered:", json.dumps(resp.json(), ensure_ascii=False))

        resp = sess.get(f"{base}/status", timeout=15)
        resp.raise_for_status()
        status = resp.json()
        slots = status.get("slots", [])

        if args.direct:
            def _check(slot: dict) -> dict:
                res = audit_proxy(f"http://127.0.0.1:{slot['port']}", timeout=args.timeout)
                return {
                    **slot,
                    "exit_ip": res.exit_ip or slot.get("exit_ip", ""),
                    "exit_country": res.exit_country,
                    "google_gl": res.google_gl,
                    "google_clean": 1 if res.google_clean else 0,
                    "verdict": res.verdict,
                    "audit_rtt_ms": res.rtt_ms,
                    "audit_error": res.error,
                }

            with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
                slots = list(pool.map(_check, slots))

        if args.as_json:
            print(json.dumps(slots, ensure_ascii=False, indent=2))
        else:
            _print_status_table(slots)
            clean = sum(1 for s in slots if int(s.get("google_clean", -1)) == 1)
            dirty = sum(1 for s in slots if int(s.get("google_clean", -1)) == 0)
            unaudited = len(slots) - clean - dirty
            print(f"\nsummary: total={len(slots)} google_clean={clean} blocked_or_cn={dirty} unaudited={unaudited}")
    finally:
        sess.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
