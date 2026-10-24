"""
第 1 步验证：mihomo listeners[].proxy 能否把"端口"绑定成"独立出口"。

回答四个问题（结论决定整个架构走方案 B 还是 C）：
  Q1  不同 slot 端口是否真的走不同节点、拿到不同 exit_ip？
  Q2  /proxies/{node}/delay 做 Stage1 全量筛，串行 vs 并发耗时？
  Q3  同配置 reload 对在途连接的影响？
  Q4  **listener 增删** 后的 reload：旧 slot 是否存活、新端口多久可用？（方案 B 的真实痛点）

用法： python scripts/dev/step1_bind_test.py
"""
from __future__ import annotations

import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
import yaml

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parents[2]
MIHOMO = ROOT / "tools" / "mihomo" / "mihomo.exe"
WORK = ROOT / "work" / "step1"
CFG = WORK / "config.yaml"
API = "http://127.0.0.1:19090"
NSLOTS = 6
BASE_PORT = 30000
EXTRA_PORT = 30099  # Q4 用：动态增删的槽位

# ip-api 免费版仅 HTTP、45 req/min。本脚本只发少量请求，且强制 trust_env=False，
# 避免被本机 HTTP_PROXY=127.0.0.1:7897 劫持（P0-5）。
SESSION = requests.Session()
SESSION.trust_env = False


def log(msg: str) -> None:
    print(msg, flush=True)


# ---------------------------------------------------------------- 配置与解析

def pick_nodes(sub_files: list[Path], n: int) -> list[dict]:
    """从订阅里挑 n 个 server 互不相同的节点。"""
    picked: list[dict] = []
    seen: set[str] = set()
    for f in sub_files:
        data = yaml.safe_load(f.read_text(encoding="utf-8", errors="replace")) or {}
        for p in data.get("proxies") or []:
            if not isinstance(p, dict) or "name" not in p or "server" not in p:
                continue
            if p.get("type") in {"direct", "reject"}:
                continue
            srv = str(p["server"])
            if srv in seen:
                continue
            seen.add(srv)
            picked.append(p)
            if len(picked) >= n:
                return picked
    return picked


def build_config(nodes: list[dict], extra: dict | None = None) -> dict:
    listeners = [
        {
            "name": f"slot-{i:02d}",
            "type": "mixed",
            "port": BASE_PORT + i,
            "listen": "127.0.0.1",
            "proxy": node["name"],
        }
        for i, node in enumerate(nodes)
    ]
    proxies = list(nodes)
    if extra:
        proxies.append(extra)
        listeners.append(
            {
                "name": "slot-extra",
                "type": "mixed",
                "port": EXTRA_PORT,
                "listen": "127.0.0.1",
                "proxy": extra["name"],
            }
        )
    return {
        "log-level": "warning",
        "mode": "rule",
        "external-controller": "127.0.0.1:19090",
        "proxies": proxies,
        "proxy-groups": [],
        "rules": ["MATCH,DIRECT"],
        "listeners": listeners,
    }


def write_cfg(cfg: dict) -> None:
    CFG.write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")


# ---------------------------------------------------------------- 基础工具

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


def exit_ip(port: int, timeout: float = 20.0) -> tuple[str, float, str]:
    """经指定 slot 端口问 ip-api，返回 (exit_ip, rtt_ms, err)。

    注意：ip-api 的 /line/ 端点按自己的内部顺序输出字段，不按 fields 参数顺序，
    所以只请求单个 query 字段，避免按位置解析错位。
    """
    proxy = f"http://127.0.0.1:{port}"
    t0 = time.time()
    try:
        r = SESSION.get(
            "http://ip-api.com/line/?fields=query",
            proxies={"http": proxy, "https": proxy},
            timeout=timeout,
        )
        ms = (time.time() - t0) * 1000
        if not r.ok:
            return "", ms, f"HTTP {r.status_code}"
        txt = r.text.strip()
        return (txt.splitlines()[0].strip() if txt else ""), ms, ""
    except Exception as e:
        return "", (time.time() - t0) * 1000, f"{type(e).__name__}: {e}"[:120]


# ---------------------------------------------------------------- Q2

def q2_stage1_scan(nodes: list[dict], concurrency: int = 16,
                   target: str = "http://www.gstatic.com/generate_204") -> None:
    def one(node: dict) -> bool:
        name = requests.utils.quote(node["name"], safe="")
        try:
            r = SESSION.get(f"{API}/proxies/{name}/delay",
                            params={"url": target, "timeout": 3000}, timeout=8)
            return bool(r.ok and r.json().get("delay"))
        except Exception:
            return False

    for conc in (1, concurrency):
        log(f"\n[Q2] Stage1 /delay 全量筛（{len(nodes)} 节点，并发={conc}）…")
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=conc) as ex:
            alive = sum(ex.map(one, nodes))
        dur = time.time() - t0
        log(f"     存活 {alive}/{len(nodes)}，耗时 {dur:.1f}s "
            f"→ 361 节点估算 {dur / max(len(nodes), 1) * 361:.0f}s")


# ---------------------------------------------------------------- Q3/Q4

class Hammer:
    """持续经某个 slot 端口打流，统计成功/失败。"""

    def __init__(self, port: int, label: str = "") -> None:
        self.port = port
        self.label = label
        self.ok = 0
        self.err = 0
        self.errs: list[str] = []
        self._stop = threading.Event()
        self._th = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> "Hammer":
        self._th.start()
        time.sleep(1.5)
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._th.join(timeout=12)

    def _run(self) -> None:
        proxy = f"http://127.0.0.1:{self.port}"
        while not self._stop.is_set():
            try:
                r = SESSION.get("http://ip-api.com/line/?fields=query",
                                proxies={"http": proxy, "https": proxy}, timeout=8)
                if r.ok:
                    self.ok += 1
                else:
                    self.err += 1
                    self.errs.append(f"HTTP {r.status_code}")
            except Exception as e:
                self.err += 1
                self.errs.append(type(e).__name__)

    def report(self) -> None:
        tag = f" [{self.label}]" if self.label else ""
        log(f"     请求 ok={self.ok} err={self.err}{tag}")
        if self.errs:
            log(f"     失败类型: {dict(Counter(self.errs).most_common(5))}")


def reload_config() -> None:
    try:
        SESSION.put(f"{API}/configs", params={"force": "true"},
                    json={"path": str(CFG)}, timeout=20)
    except Exception as e:
        log(f"     reload 调用异常: {type(e).__name__}: {e}")


def q3_same_reload(port: int) -> None:
    log(f"\n[Q3] 同配置 reload（打 slot-00:{port} 的同时触发）…")
    with Hammer(port, "slot-00") as h:
        t0 = time.time()
        reload_config()
        reload_ms = (time.time() - t0) * 1000
        down_ms = 0.0
        end = time.time() + 3
        while time.time() < end:
            if not port_open(port):
                down_ms += 10
            time.sleep(0.01)
        time.sleep(1.5)
    log(f"     reload 返回耗时 {reload_ms:.0f} ms，端口不可连窗口 ≈ {down_ms:.0f} ms")
    h.report()


def q4_listener_change(nodes: list[dict], extra: dict, port: int) -> None:
    log(f"\n[Q4] listener 增删式 reload（方案 B 的真实痛点）…")

    # --- 增加一个 listener：旧 slot-00 会不会断？新端口多久可用？
    log("  (1) 新增 slot-extra:%d" % EXTRA_PORT)
    write_cfg(build_config(nodes, extra=extra))
    with Hammer(port, "旧 slot-00") as h:
        t0 = time.time()
        reload_config()
        took = None
        end = time.time() + 10
        while time.time() < end:
            if port_open(EXTRA_PORT):
                took = (time.time() - t0) * 1000
                break
            time.sleep(0.02)
        time.sleep(1.5)
    log(f"     新端口可用耗时: {f'{took:.0f} ms' if took is not None else '未起来(>10s)'}")
    h.report()
    if took is not None:
        ip, ms, err = exit_ip(EXTRA_PORT)
        log(f"     新 slot 出口 ip={ip or 'FAIL'} rtt={ms:.0f}ms {err}")

    # --- 移除该 listener：端口是否及时关闭？
    log("  (2) 移除 slot-extra")
    write_cfg(build_config(nodes))
    with Hammer(port, "旧 slot-00") as h:
        t0 = time.time()
        reload_config()
        closed = None
        end = time.time() + 10
        while time.time() < end:
            if not port_open(EXTRA_PORT):
                closed = (time.time() - t0) * 1000
                break
            time.sleep(0.02)
        time.sleep(1.5)
    log(f"     端口关闭耗时: {f'{closed:.0f} ms' if closed is not None else '仍在监听(>10s)'}")
    h.report()


# ---------------------------------------------------------------- main

def main() -> int:
    if not MIHOMO.exists():
        log(f"找不到 mihomo: {MIHOMO}")
        return 2

    WORK.mkdir(parents=True, exist_ok=True)
    subs = sorted((ROOT / "subs").glob("*.txt"))
    if not subs:
        log("subs/ 下没有订阅文件")
        return 2

    pool = pick_nodes(subs, NSLOTS + 1)
    if len(pool) < 2:
        log("可用节点不足")
        return 2
    nodes, extra = pool[:NSLOTS], pool[NSLOTS]

    write_cfg(build_config(nodes))
    log(f"配置已写: {CFG}\n槽位绑定:")
    for i, n in enumerate(nodes):
        log(f"  slot-{i:02d} :{BASE_PORT + i} -> [{n['type']:8s}] {n['name'][:52]}")

    proc = subprocess.Popen(
        [str(MIHOMO), "-d", str(WORK), "-f", str(CFG)],
        stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
    )
    try:
        if not wait_api():
            log("mihomo API 未就绪，启动失败")
            return 3
        log(f"\nmihomo 已启动 (pid={proc.pid})")

        # ---- Q1
        log("\n[Q1] 各 slot 端口 → exit_ip")
        results: list[tuple[int, str]] = []
        for i in range(len(nodes)):
            port = BASE_PORT + i
            if not port_open(port):
                log(f"  slot-{i:02d} :{port}  端口未监听 [FAIL]")
                continue
            ip, ms, err = exit_ip(port)
            results.append((i, ip))
            log(f"  slot-{i:02d} :{port}  {'OK  ' if ip else 'FAIL'} "
                f"ip={ip or '-':<16} rtt={ms:6.0f}ms {err}")

        good = [(i, ip) for i, ip in results if ip]
        uniq = {ip for _, ip in good}
        log(f"\n[Q1 结论] 存活 {len(good)}/{len(nodes)}，不同 exit_ip {len(uniq)} 个")
        for ip in uniq:
            who = [f"slot-{i:02d}" for i, x in good if x == ip]
            log(f"     {ip:<16} ← {', '.join(who)}")
        if len(uniq) >= 2:
            log("  [PASS] 端口 = 独立出口 成立 → 方案 B（listeners 槽位）可行")
        elif len(uniq) == 1:
            log("  [WARN] 存活 slot 出口 IP 全相同，需换节点复测")
        else:
            log("  [FAIL] 全部失败：检查节点可用性 / 本机代理干扰")

        # ---- Q2
        q2_stage1_scan(nodes)

        # ---- Q3 / Q4
        q3_same_reload(BASE_PORT)
        q4_listener_change(nodes, extra, BASE_PORT)

        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
        log("\nmihomo 已停止")


if __name__ == "__main__":
    sys.exit(main())
