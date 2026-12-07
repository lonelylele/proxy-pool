"""订阅拉取与解析（设计文档 §4.1）。

要点：
- 机场既可能返回 clash YAML，也可能返回 base64 的 URI 列表。
  本模块**完整支持 YAML**；遇到 base64 URI 列表会**明确报错而不是静默丢弃**，
  因为静默丢弃节点是这类系统最典型的"看起来正常但池子是空的"故障。
- 节点名不可靠（机场会改名），所以用 `node_id()` 做稳定标识。
- 节点名必须唯一，否则 mihomo 会拒绝整份配置、reload 静默失败（已实测踩到）。
"""

from __future__ import annotations

import base64
import binascii
import re
from dataclasses import replace
from pathlib import Path

import yaml

from .model import Node, node_id

__all__ = [
    "UnsupportedSubscription",
    "parse_subscription",
    "parse_yaml",
    "load_file",
    "dedupe_nodes",
    "assign_unique_names",
    "strip_comment_prefix",
]

# 这些不是真实出站
_SKIP_TYPES = frozenset({"direct", "reject", "reject-drop", "pass", "dns"})

_SECRET_KEYS = ("password", "uuid", "username", "auth", "psk")


class UnsupportedSubscription(ValueError):
    """订阅格式无法解析（例如 base64 URI 列表）。"""


def parse_subscription(text: str, source: str = "") -> list[Node]:
    """解析订阅正文。先按 YAML，再尝试 base64→YAML。"""
    text = _strip_bom(text)
    if not text.strip():
        raise UnsupportedSubscription(f"{source or '<inline>'}: 订阅内容为空")

    nodes = _try_yaml(text, source)
    if nodes is not None:
        return nodes

    decoded = _try_base64(text)
    if decoded is not None:
        nodes = _try_yaml(decoded, source)
        if nodes is not None:
            return nodes
        # base64 解出来是 URI 列表
        lines = [ln.strip() for ln in decoded.splitlines() if ln.strip()]
        schemes = {ln.split("://", 1)[0].lower() for ln in lines if "://" in ln}
        raise UnsupportedSubscription(
            f"{source or '<inline>'}: 订阅是 base64 的 URI 列表（{len(lines)} 条，"
            f"scheme={sorted(schemes)}），需要 URI 解析器，当前未实现。"
            "请改用 client=clash 的 YAML 订阅地址。"
        )

    raise UnsupportedSubscription(
        f"{source or '<inline>'}: 既不是 clash YAML 也不是 base64（前 80 字符: {text[:80]!r}）"
    )


def parse_yaml(text: str, source: str = "") -> list[Node]:
    """只按 YAML 解析，失败抛 UnsupportedSubscription。"""
    nodes = _try_yaml(_strip_bom(text), source)
    if nodes is None:
        raise UnsupportedSubscription(f"{source or '<inline>'}: 不是合法的 clash YAML")
    return nodes


def load_file(path: str | Path) -> list[Node]:
    p = Path(path)
    return parse_subscription(p.read_text(encoding="utf-8", errors="replace"), source=p.name)


# ---------------------------------------------------------------------------


def _try_yaml(text: str, source: str) -> list[Node] | None:
    if "proxies:" not in text:
        return None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    if not isinstance(data, dict):
        return None
    raw = data.get("proxies")
    if not isinstance(raw, list):
        return None

    nodes: list[Node] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            continue
        node = _to_node(item, source, index)
        if node is not None:
            nodes.append(node)
    return nodes


def _to_node(item: dict, source: str, index: int) -> Node | None:
    node_type = str(item.get("type") or "").strip().lower()
    if not node_type or node_type in _SKIP_TYPES:
        return None
    server = str(item.get("server") or "").strip()
    if not server:
        return None
    try:
        port = int(item.get("port") or 0)
    except (TypeError, ValueError):
        return None
    if not (0 < port < 65536):
        return None

    name = str(item.get("name") or "").strip() or f"{node_type}-{server}:{port}"
    params = {k: v for k, v in item.items() if k not in {"name", "type", "server", "port"}}
    secret = _secret_of(params)

    return Node(
        id=node_id(node_type, server, port, secret),
        name=name,
        type=node_type,
        server=server,
        port=port,
        params=params,
        source=source or f"#{index}",
    )


def _secret_of(params: dict) -> str:
    for key in _SECRET_KEYS:
        value = params.get(key)
        if value:
            return str(value)
    return ""


def _strip_bom(text: str) -> str:
    return text.lstrip("\ufeff")


def _try_base64(text: str) -> str | None:
    compact = re.sub(r"\s+", "", text)
    if not compact or not re.fullmatch(r"[A-Za-z0-9+/=_-]+", compact):
        return None
    padded = compact + "=" * (-len(compact) % 4)
    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            raw = decoder(padded)
        except (binascii.Error, ValueError):
            continue
        try:
            decoded = raw.decode("utf-8")
        except UnicodeDecodeError:
            continue
        if "://" in decoded or "proxies:" in decoded:
            return decoded
    return None


def dedupe_nodes(nodes: list[Node]) -> list[Node]:
    """按稳定 id 去重；参数更丰富的那个胜出。"""
    best: dict[str, Node] = {}
    for node in nodes:
        current = best.get(node.id)
        if current is None or len(node.params) > len(current.params):
            best[node.id] = node
    return list(best.values())


def assign_unique_names(nodes: list[Node]) -> list[Node]:
    """保证节点名唯一（mihomo 遇重名会拒绝整份配置）。"""
    used: set[str] = set()
    out: list[Node] = []
    for node in nodes:
        name = node.name
        if name not in used:
            used.add(name)
            out.append(node)
            continue
        suffix = 2
        while f"{name}#{suffix}" in used:
            suffix += 1
        candidate = f"{name}#{suffix}"
        used.add(candidate)
        out.append(replace(node, name=candidate))
    return out


def strip_comment_prefix(line: str) -> str:
    """订阅文件里常见的注释行处理（供 load_many 用）。"""
    value = line.strip().lstrip("\ufeff")
    if not value or value.startswith("#") or value.startswith("//"):
        return ""
    return value
