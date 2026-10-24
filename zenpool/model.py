"""共享数据模型。"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum

__all__ = ["ExitMode", "SlotState", "Node", "Geo", "ProbeResult", "Stage1Stats", "node_id"]


class ExitMode(str, Enum):
    """§2.1：静态出口 vs 动态出口。"""

    STATIC = "static"
    DYNAMIC = "dynamic"
    UNKNOWN = "unknown"


class SlotState(str, Enum):
    """§4.3 slot 状态机。"""

    CANDIDATE = "candidate"
    READY = "ready"
    ACTIVE = "active"
    DEGRADED = "degraded"
    BANNED = "banned"
    RETIRED = "retired"


@dataclass(frozen=True)
class Node:
    """订阅解析产物。name 会变，id 不会。"""

    id: str
    name: str
    type: str
    server: str
    port: int
    params: dict = field(default_factory=dict)
    source: str = ""

    @property
    def endpoint(self) -> str:
        return f"{self.server}:{self.port}"


@dataclass(frozen=True)
class Geo:
    ip: str
    country: str = ""
    country_code: str = ""
    asn: str = ""
    isp: str = ""
    is_hosting: bool = False
    cached: bool = False


@dataclass(frozen=True)
class Stage1Stats:
    """Stage1 多轮聚合结果。单轮不稳定（实测 ±13%），所以要看通过率。"""

    delay_ms: int = 0      # 成功样本的中位数
    best_ms: int = 0
    worst_ms: int = 0
    hits: int = 0
    rounds: int = 0
    stable: bool = False

    @property
    def pass_rate(self) -> float:
        return self.hits / self.rounds if self.rounds else 0.0


@dataclass
class ProbeResult:
    """一个节点的探测结论。"""

    node: Node
    delay_ms: int = 0
    exit_ip: str = ""
    exit_mode: ExitMode = ExitMode.UNKNOWN
    samples: tuple[str, ...] = ()
    geo: Geo | None = None
    error: str = ""
    stage1: Stage1Stats | None = None

    @property
    def ok(self) -> bool:
        return not self.error and self.delay_ms > 0

    @property
    def dedup_key(self) -> str:
        """仅观察为静态的出口按 IP 去重；未知样本不合并。"""
        if self.exit_mode is not ExitMode.STATIC or not self.exit_ip:
            return f"node:{self.node.id}"
        return f"ip:{self.exit_ip}"


def node_id(node_type: str, server: str, port: int, secret: str = "") -> str:
    """跨订阅周期稳定的节点 ID。

    只取"决定是不是同一个出口"的字段：类型、地址、端口、凭据。
    刻意忽略 name / udp / skip-cert-verify 等装饰性字段，
    这样同一节点在两个订阅里参数略有差异时不会重复入池。
    """
    key = json.dumps(
        {
            "type": (node_type or "").strip().lower(),
            "server": (server or "").strip().lower(),
            "port": int(port or 0),
            "secret": (secret or "").strip(),
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
