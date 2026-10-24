"""
第 1b 步验证（重做）：
  Q5  exit_ip 稳定性：同一 slot 反复问，出口 IP 会不会变？
  Q6  单端口 + PUT /proxies/{组} 竞态：必须选**出口 IP 不同**的两个节点才观测得到。

配套改进：
  - 纯 exit_ip 探测改用无配额服务（icanhazip / ipify），把 ip-api 的 45/min 额度
    全部留给 geo/asn 查询。这是配额治理的关键一条。
  - 先开 8 个探针 slot 测出口，再按需重排配置（顺带再次验证 listener 变更式 reload）。

用法： python scripts/dev/step1b_stability_race.py
"""
from __future__ import annotations

import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import requests
import yaml

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parents[2]
MIHOMO = ROOT / "tools" / "mihomo" / "mihomo.exe"
WORK = ROOT / "work" / "step1b"
CFG = WORK / "config.yaml"
API = "http://127.0.0.1:19091"

SCAN_PORTS = [30300 + i for i in range(8)]
STAB_PORTS = [30200, 30201, 30202]
RACE_PORT = 30210

# 纯出口 IP 探测：优先无配额服务，ip-api 只做兜底
EXIT_URLS = [
    "http://icanhazip.com",
    "http://api.ipify.org",
    "http://ip-api.com/line/?fields=query",
]

SESSION = requests.Session()
SESSION.trust_env = False  # 关键：否则被 HTTP_PROXY=127.0.0.1:7897 劫持


def log(msg: str) -> None:
    print(msg, flush=True)


def pick_nodes(n: int) -> list[dict]:
    picked, seen = [], set()
    for f in sorted((ROOT / "subs").glob("*.txt")):
        data = yaml.safe_load(f.read_text(encoding="utf-8", errors="replace")) or {}
        for p in data.get("proxies") or []:
            if not isinstance(p, dict) or "server" not in p or "name" not in p:
                continue
            if p.get("type") in {"direct", "reject"}:
                continue
            if str(p["server"]) in seen:
                continue
            seen.add(str(p["server"]))
            picked.append(p)
            if len(picked) >= n:
                return picked
    return picked


def base_cfg(proxies: list[dict], listeners: list[dict], groups: list[dict] | None = None) -> dict:
    # 去重：同名节点只能出现一次，否则 mihomo 会拒绝整份配置（reload 静默失败）
    seen: set[str] = set()
    uniq: list[dict] = []
    for p in proxies:
        if p["name"] in seen:
            continue
        seen.add(p["name"])
        uniq.append(p)
    return {
        "log-level": "warning",
        "mode": "rule",
        "external-controller": "127.0.0.1:19091",
        "proxies": uniq,
        "proxy-groups": groups or [],
        "rules": ["MATCH,DIRECT"],
        "listeners": listeners,
    }


def scan_cfg(nodes: list[dict]) -> dict:
    return base_cfg(
        nodes,
        [{"name": f"scan-{i}", "type": "mixed", "port": p, "listen": "127.0.0.1",
          "proxy": n["name"]} for i, (n, p) in enumerate(zip(nodes, SCAN_PORTS))],
    )


def final_cfg(stab: list[dict], race: list[dict]) -> dict:
    listeners = [
        {"name": f"stab-{i}", "type": "mixed", "port": p, "listen": "127.0.0.1",
         "proxy": n["name"]} for i, (n, p) in enumerate(zip(stab, STAB_PORTS))
    ]
    listeners.append({"name": "slot-race", "type": "mixed", "port": RACE_PORT,
                      "listen": "127.0.0.1", "proxy": "RACE_POOL"})
    return base_cfg(
        list(stab) + list(race),
        listeners,
        [{"name": "RACE_POOL", "type": "select", "proxies": [n["name"] for n in race]}],
    )


def write_cfg(cfg: dict) -> None:
    CFG.write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")


def wait_api(timeout: float = 20.0) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        try:
            if SESSION.get(f"{API}/version", timeout=1).ok:
                return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def port_open(port: int, timeout: float = 0.3) -> bool:
    with socket.socket() as s:
        s.settimeout(timeout)
        return s.connect_ex(("127.0.0.1", port)) == 0


def reload_config() -> tuple[float, int]:
    t0 = time.time()
    code = -1
    try:
        r = SESSION.put(f"{API}/configs", params={"force": "true"},
                        json={"path": str(CFG)}, timeout=20)
        code = r.status_code
        if not r.ok:
            log(f"     reload 返回 {code}: {r.text[:200]}")
    except Exception as e:
        log(f"     reload 异常: {type(e).__name__}: {e}")
    return (time.time() - t0) * 1000, code


def exit_ip(port: int, timeout: float = 12.0) -> str:
    proxy = f"http://127.0.0.1:{port}"
    for url in EXIT_URLS:
        try:
            r = SESSION.get(url, proxies={"http": proxy, "https": proxy}, timeout=timeout)
            if r.ok:
                t = r.text.strip()
                cand = t.splitlines()[0].strip() if t else ""
                if cand and len(cand) <= 45:
                    return cand
        except Exception:
            continue
    return ""


def q5_stability(nodes: list[dict], rounds: int = 4) -> None:
    log(f"\n[Q5] exit_ip 稳定性（每 slot 采样 {rounds} 次，间隔 2.5s）")
    table: dict[int, list[str]] = {p: [] for p in STAB_PORTS}
    for _ in range(rounds):
        for port in STAB_PORTS:
            table[port].append(exit_ip(port) or "FAIL")
        time.sleep(2.5)

    drift = []
    for i, port in enumerate(STAB_PORTS):
        ips = table[port]
        uniq = sorted({x for x in ips if x != "FAIL"})
        if len(uniq) > 1:
            drift.append((i, port, uniq))
            tag = f"漂移({len(uniq)} 个)"
        elif not uniq:
            tag = "全失败"
        else:
            tag = "静态稳定"
        log(f"  stab-{i} :{port}  [{nodes[i]['type']:8s}] {tag}")
        log(f"     采样: {' , '.join(ips)}")
    if drift:
        log("  → 结论：存在**动态出口**节点（同一 slot 每次出不同 IP）")
        log("     这类节点：「按 exit_ip 去重」无意义、「按 IP 封禁」无效")
        log("     ⇒ 封禁单元应改为 slot(节点)，exit_ip 仅作观测元数据")


def q6_race(a: dict, b: dict, a_ip: str, b_ip: str, iterations: int = 6) -> None:
    log(f"\n[Q6] 单端口 + PUT /proxies/RACE_POOL 竞态")
    log(f"  节点A 出口 {a_ip}  ({a['name'][:42]})")
    log(f"  节点B 出口 {b_ip}  ({b['name'][:42]})")

    results: list[tuple[str, str]] = []
    lock = threading.Lock()

    def worker(node: dict, tag: str) -> None:
        for _ in range(iterations):
            SESSION.put(f"{API}/proxies/RACE_POOL", json={"name": node["name"]}, timeout=5)
            ip = exit_ip(RACE_PORT)
            with lock:
                results.append((tag, ip))

    ths = [threading.Thread(target=worker, args=(a, "A")),
           threading.Thread(target=worker, args=(b, "B"))]
    for t in ths:
        t.start()
    for t in ths:
        t.join()

    expect = {"A": a_ip, "B": b_ip}
    mismatch = [(tag, ip) for tag, ip in results if ip and ip != expect[tag]]
    log(f"  样本 {len(results)}，符号与预期不符 {len(mismatch)} 次 "
        f"（错配率 {len(mismatch) / max(len(results), 1) * 100:.0f}%）")
    log(f"  出口分布: {dict(Counter(ip or 'FAIL' for _, ip in results).most_common())}")
    if mismatch:
        for tag, ip in mismatch[:6]:
            log(f"     错配: 以为走 {tag}({expect[tag]}) 实际 {ip}")
        log("  [CONFIRMED] 方案 A（单端口+切组）并发下记录错出口 → 必须排除")
    else:
        log("  [INCONCLUSIVE] 本次未观察到错配（时序窗口小）；"
            "但组状态是全局可变状态，架构上不可依赖")


def main() -> int:
    if not MIHOMO.exists():
        log(f"找不到 mihomo: {MIHOMO}")
        return 2
    WORK.mkdir(parents=True, exist_ok=True)

    cands = pick_nodes(8)
    if len(cands) < 5:
        log("节点不足")
        return 2

    # ---- 阶段 0：8 个探针 slot，测出口
    write_cfg(scan_cfg(cands))
    logf = (WORK / "mihomo.log").open("w", encoding="utf-8", errors="replace")
    proc = subprocess.Popen([str(MIHOMO), "-d", str(WORK), "-f", str(CFG)],
                            stdout=logf, stderr=subprocess.STDOUT)
    try:
        if not wait_api():
            log("mihomo API 未就绪")
            return 3
        log(f"mihomo 已启动 (pid={proc.pid})")

        log("\n[阶段0] 探针各节点出口 IP")
        probe: list[tuple[dict, str]] = []
        for i, node in enumerate(cands):
            port = SCAN_PORTS[i]
            if not port_open(port):
                log(f"  scan-{i} :{port} 端口未监听")
                continue
            ip = exit_ip(port)
            probe.append((node, ip))
            log(f"  scan-{i} :{port} [{node['type']:8s}] {ip or 'FAIL'}")

        # 选两个出口不同的节点做竞态
        seen: dict[str, dict] = {}
        for node, ip in probe:
            if ip and ip not in seen:
                seen[ip] = node
        distinct = list(seen.items())
        if len(distinct) < 2:
            log("\n  可用出口不足 2 个，跳过 Q6")
            return 0
        (a_ip, a), (b_ip, b) = distinct[0], distinct[1]

        # ---- 阶段 1：重排配置（stab 3 个 + race 组），再次验证 listener 变更式 reload
        stab = [n for n, _ in probe[:3]] or [a, b, cands[0]]
        write_cfg(final_cfg(stab, [a, b]))
        t0 = time.time()
        _, code = reload_config()
        ok = None
        end = time.time() + 10
        while time.time() < end:
            if port_open(RACE_PORT) and port_open(STAB_PORTS[0]):
                ok = (time.time() - t0) * 1000
                break
            time.sleep(0.02)
        log(f"\n[阶段1] listener 全量重排 reload: "
            f"{f'新端口就绪 {ok:.0f} ms' if ok is not None else '超时'}")
        if ok is None:
            log(f"     最后一行日志: {log_tail()}")

        q5_stability(stab)
        q6_race(a, b, a_ip, b_ip)
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        log("\nmihomo 已停止")
        logf.close()


def log_tail(n: int = 6) -> str:
    try:
        lines = (WORK / "mihomo.log").read_text(encoding="utf-8", errors="replace").strip().splitlines()
        return " | ".join(lines[-n:])
    except Exception:
        return "(无日志)"


if __name__ == "__main__":
    sys.exit(main())
