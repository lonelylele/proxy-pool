"""mihomo 进程与配置管理（设计文档 §1 方案 B / §4.4）。

核心思路：**端口 = 出口**。每个 slot 是一个 `listeners[]` 条目，
用 `proxy: <节点名>` 把该入站的流量直接钉死在某个节点上，
不看 `rules`、不看 `mode`，因此并发安全（方案 A 的 `PUT /proxies` 实测 50% 错配）。

实测（§0.5）：listener 全量重排 reload 约 28ms，在途请求 0 失败。
"""

from __future__ import annotations

import shutil
import socket
import subprocess
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Sequence

import requests
import yaml

from .model import Node

__all__ = ["Listener", "MihomoProcess", "MihomoError", "render_config"]


class MihomoError(RuntimeError):
    pass


@dataclass(frozen=True)
class Listener:
    """一个 slot：端口 ↔ 节点绑定。"""

    name: str
    port: int
    proxy: str            # 节点名或策略组名
    type: str = "mixed"
    listen: str = "127.0.0.1"


def render_config(
    nodes: Sequence[Node],
    listeners: Sequence[Listener],
    *,
    external_controller: str = "127.0.0.1:19090",
    log_level: str = "warning",
) -> dict:
    """生成 mihomo 配置。

    刻意不生成 rules/geo 相关内容：listeners 已用 `proxy` 钉死出口，
    规则不参与决策，也就不需要下载 GeoIP 数据库。
    """
    names = [n.name for n in nodes]
    if len(set(names)) != len(names):
        dupes = sorted({n for n in names if names.count(n) > 1})
        raise MihomoError(f"节点名重复，mihomo 会拒绝整份配置: {dupes[:5]}")

    known = set(names)
    for listener in listeners:
        if listener.proxy not in known:
            raise MihomoError(
                f"listener {listener.name} 绑定了不存在的节点 {listener.proxy!r}"
            )

    ports = [ln.port for ln in listeners]
    if len(set(ports)) != len(ports):
        raise MihomoError(f"listener 端口重复: {ports}")

    return {
        "log-level": log_level,
        "mode": "rule",
        "ipv6": False,
        "external-controller": external_controller,
        "proxies": [_node_payload(n) for n in nodes],
        "proxy-groups": [],
        "rules": ["MATCH,DIRECT"],
        "listeners": [
            {
                "name": ln.name,
                "type": ln.type,
                "port": ln.port,
                "listen": ln.listen,
                "proxy": ln.proxy,
            }
            for ln in listeners
        ],
    }


def _node_payload(node: Node) -> dict:
    payload = {"name": node.name, "type": node.type, "server": node.server, "port": node.port}
    payload.update(node.params)
    payload.setdefault("ip-version", "ipv4")
    return payload


@dataclass
class MihomoProcess:
    """管理一个 mihomo 实例：写配置、启动、热重载、回滚、测延迟。"""

    binary: Path
    workdir: Path
    api_base: str = "http://127.0.0.1:19090"
    timeout: float = 15.0
    log: Callable[[str], None] = lambda _msg: None
    _proc: subprocess.Popen | None = field(default=None, init=False, repr=False)
    _config: Path = field(init=False, repr=False)
    _prev: Path = field(init=False, repr=False)
    _logfile: object = field(default=None, init=False, repr=False)
    _default_session: requests.Session = field(init=False, repr=False)
    _thread_local: threading.local = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.binary = Path(self.binary).resolve()
        self.workdir = Path(self.workdir).resolve()
        self.workdir.mkdir(parents=True, exist_ok=True)
        self._config = self.workdir / "config.yaml"
        self._prev = self.workdir / "config.prev.yaml"
        self.session = requests.Session()
        self.session.trust_env = False  # 不继承系统代理
        self._default_session = self.session
        self._thread_local = threading.local()

    def _http(self) -> requests.Session:
        """返回线程隔离的 Session；若调用方/测试替换了 self.session 则直接使用。"""
        if self.session is not self._default_session:
            return self.session
        sess = getattr(self._thread_local, "session", None)
        if sess is None:
            sess = requests.Session()
            sess.trust_env = False
            self._thread_local.session = sess
        return sess

    def is_running(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    # -- 配置 ------------------------------------------------------------

    def write_config(self, config: dict) -> Path:
        """写新配置，并把旧的留作回滚副本。"""
        text = yaml.safe_dump(config, allow_unicode=True, sort_keys=False)
        if self._config.exists():
            shutil.copy2(self._config, self._prev)
        self._config.write_text(text, encoding="utf-8")
        return self._config

    # -- 生命周期 --------------------------------------------------------

    def start(self, config: dict | None = None) -> None:
        if self.is_running():
            raise MihomoError("mihomo 已在运行")
        if self._proc is not None:
            self.stop()
        if not self.binary.exists():
            raise MihomoError(f"找不到 mihomo 可执行文件: {self.binary}")
        if config is not None:
            self.write_config(config)

        self._logfile = (self.workdir / "mihomo.log").open("w", encoding="utf-8", errors="replace")
        try:
            self._proc = subprocess.Popen(
                [str(self.binary), "-d", str(self.workdir), "-f", str(self._config)],
                stdout=self._logfile,
                stderr=subprocess.STDOUT,
            )
            self.wait_api()
        except Exception:
            self.stop()
            raise

    def wait_api(self, timeout: float = 25.0) -> None:
        end = time.time() + timeout
        while time.time() < end:
            if self._proc is not None and self._proc.poll() is not None:
                raise MihomoError(f"mihomo 启动即退出，日志: {self.log_tail()}")
            try:
                if self._http().get(f"{self.api_base}/version", timeout=1).ok:
                    return
            except requests.RequestException:
                pass
            time.sleep(0.2)
        raise MihomoError(f"mihomo API 未就绪: {self.log_tail()}")

    def reload(self) -> float:
        """热重载当前配置文件，返回耗时 ms。失败自动回滚。"""
        started = time.time()
        try:
            resp = self._http().put(
                f"{self.api_base}/configs",
                params={"force": "true"},
                json={"path": str(self._config)},
                timeout=30,
            )
        except requests.RequestException as exc:
            self.rollback()
            raise MihomoError(f"reload 请求失败，已回滚: {exc}") from exc

        if not resp.ok:
            self.rollback()
            raise MihomoError(
                f"reload 被拒绝 ({resp.status_code}: {resp.text[:200]})，已回滚。"
                f" 常见原因：节点重名。日志: {self.log_tail()}"
            )
        return (time.time() - started) * 1000

    def apply(self, config: dict) -> float:
        """写配置 + 热重载。返回 reload 耗时 ms。"""
        self.write_config(config)
        return self.reload()

    def rollback(self) -> None:
        if not self._prev.exists():
            return
        shutil.copy2(self._prev, self._config)
        try:
            self._http().put(
                f"{self.api_base}/configs",
                params={"force": "true"},
                json={"path": str(self._config)},
                timeout=30,
            )
        except requests.RequestException:
            pass

    def stop(self) -> None:
        if self._proc is not None:
            if self._proc.poll() is None:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
                    self._proc.wait(timeout=8)
            self._proc = None
        if self._logfile is not None:
            try:
                self._logfile.close()  # type: ignore[union-attr]
            except Exception:
                pass
            self._logfile = None

    def __enter__(self) -> "MihomoProcess":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.stop()

    # -- API -------------------------------------------------------------

    def delay(
        self,
        proxy_name: str,
        target: str,
        timeout_ms: int = 3000,
        expected: str = "200-399",
    ) -> int:
        """`GET /proxies/{name}/delay`：测节点延迟（毫秒），失败返回 0。

        mihomo 的实际行为（adapter/adapter.go 的 URLTest）：
          经该节点建隧道 → 到 target 完成 TLS 握手（会校验证书）→ 发 HEAD
          请求 → 拿到响应头即计时结束。

        `expected` 不能省。mihomo 只在传了该参数时才校验状态码；
        不传（`expectedStatus == nil`）则**任何响应都算成功**，包括 403/503。
        默认 `200-399` 排除 4xx/5xx，同时兼容非 204 的自定义靶点。

        走的是内核出口，**不消耗 ip-api 配额**，可以全量跑。
        """
        name = requests.utils.quote(proxy_name, safe="")
        params = {"url": target, "timeout": timeout_ms}
        if expected:
            params["expected"] = expected
        try:
            resp = self._http().get(
                f"{self.api_base}/proxies/{name}/delay",
                params=params,
                timeout=(timeout_ms / 1000.0) + 6,
            )
        except requests.RequestException:
            return 0
        if not resp.ok:
            return 0
        try:
            data = resp.json()
        except ValueError:
            return 0
        value = data.get("delay") if isinstance(data, dict) else None
        return int(value) if isinstance(value, (int, float)) and value > 0 else 0

    def proxies(self) -> dict:
        resp = self._http().get(f"{self.api_base}/proxies", timeout=10)
        resp.raise_for_status()
        return resp.json()

    def log_tail(self, lines: int = 6) -> str:
        path = self.workdir / "mihomo.log"
        try:
            content = path.read_text(encoding="utf-8", errors="replace").strip().splitlines()
        except OSError:
            return "(无日志)"
        return " | ".join(content[-lines:])


def port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.3) -> bool:
    with socket.socket() as sock:
        sock.settimeout(timeout)
        return sock.connect_ex((host, port)) == 0


def wait_ports(ports: Iterable[int], timeout: float = 10.0) -> bool:
    pending = list(ports)
    end = time.time() + timeout
    while time.time() < end:
        pending = [p for p in pending if not port_open(p)]
        if not pending:
            return True
        time.sleep(0.02)
    return False
