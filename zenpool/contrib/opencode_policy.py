"""OpenCode 目标的 legacy 风控分类（S1–S5）。

通用池核心不需要这个模块；它只服务旧 `/report` 兼容入口和 OpenCode 消费者。
新项目请直接传 `action`，不要依赖这里。

对应设计文档 `docs/architecture-review.md` §2.2「风控信号规范」。

设计约束（务必遵守，否则会静默把池子封空）：
  1. `FreeTierError` 不是 IP 封禁专用码，必须匹配 message 里的网络措辞才算 S1。
  2. 额度/限流（S3）是**出口 IP 的每日额度**问题：冷却整个 slot，不再按模型拆分。
  3. 处置还要看出⼝类型（静态/动态），同一个 S1 动作相反。

本模块只有纯函数，不发网络请求，便于单测。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from enum import Enum
from typing import Mapping

from ..model import ExitMode

__all__ = [
    "Signal",
    "Verdict",
    "Action",
    "Decision",
    "classify",
    "decide",
    "parse_retry_after",
    "ExitMode",
    "S1_MARKERS",
    "S3_MARKERS",
]


class Signal(str, Enum):
    """§2.2.1 的四条信号 + 未归类。"""

    S1_IP_BANNED = "s1"      # 出口 IP 被上游标记
    S2_PROTOCOL = "s2"       # 自己的客户端协议不合规
    S3_QUOTA = "s3"          # 出口 IP 的每日免费额度 / 限流
    S4_TRANSPORT = "s4"      # 出口可用性（5xx / 超时）
    S5_UNKNOWN = "s5"        # 模糊 4xx，需要消歧
    OK = "ok"


class Action(str, Enum):
    """§2.2.4 处置矩阵的输出。"""

    NONE = "none"
    KICK_SLOT = "kick_slot"            # 踢出池，长冷却，且必须复探才能回池
    SHORT_COOL = "short_cool"          # 短冷却，不踢
    QUOTA_COOL = "quota_cool"          # 429 额度耗尽，整个 slot 冷却到 reset
    DEGRADE_SLOT = "degrade_slot"      # 动态出口连续 S1 才降级
    ALERT_AND_FREEZE = "alert_and_freeze"  # S2：告警 + 熔断，不动池


# ---------------------------------------------------------------------------
# 匹配串（已对照上游实现与 opencode2api 源码核实，勿凭印象修改）
# ---------------------------------------------------------------------------

# §2.2.1 S1：message 里出现这些措辞才说明是"IP 被标记"
S1_MARKERS: tuple[str, ...] = (
    "abusive traffic from this ip address",
    "abusive traffic from this ip",
    "aren't available from your current network",
    "available from your current network",
)

# §2.2.1 S3：与 opencode2api/rotation.go:60 的 quotaError() 保持同源
S3_MARKERS: tuple[str, ...] = (
    "insufficient_quota",
    "quota_exceeded",
    "quota exceeded",
    "quota exhausted",
    "rate_limit",
    "rate limit",
    "rate-limit",
    "usage_limit",
    "usage limit",
    "insufficient balance",
    "credit balance is too low",
    "额度不足",
    "配额已用尽",
)

# 错误种类（type 字段）里直接判为 S3 的取值
_S3_ERROR_TYPES = frozenset({"freeusagelimiterror", "usagelimiterror", "quotaexceedederror"})

_TYPE_RE = re.compile(r'"type"\s*:\s*"([^"\\]{1,64})"')
_MSG_RE = re.compile(r'"message"\s*:\s*"((?:[^"\\]|\\.)*)"', re.S)

# 弯引号归一化，避免上游用 U+2019 时匹配失败
_QUOTE_MAP = str.maketrans({"\u2019": "'", "\u2018": "'", "\u201c": '"', "\u201d": '"'})


@dataclass(frozen=True)
class Verdict:
    """一次响应（或一次传输失败）的分类结果。"""

    signal: Signal
    http_status: int
    retry_after: float | None = None
    matched: str = ""          # 命中的匹配串，便于事后审计
    error_type: str = ""       # FreeTierError / FreeUsageLimitError / ...
    message: str = ""          # 截断后的 message，仅用于日志

    @property
    def is_ip_attributable(self) -> bool:
        """只有 S1 可以归因到出口 IP。"""
        return self.signal is Signal.S1_IP_BANNED


@dataclass(frozen=True)
class Decision:
    """§2.2.4 + §2.2.6 的处置决定。"""

    action: Action
    cooldown: float = 0.0
    reason: str = ""
    needs_disambiguation: bool = False
    record_banned_ip: bool = False
    tags: tuple[str, ...] = field(default=())


# ---------------------------------------------------------------------------
# 解析
# ---------------------------------------------------------------------------

def _normalize(text: str) -> str:
    return " ".join(text.translate(_QUOTE_MAP).lower().split())


def _extract(body: str) -> tuple[str, str]:
    """从响应体里取出 (error_type, message)。

    优先按 JSON 解析；上游偶尔会在字符串里塞真实换行导致 JSON 非法，
    此时退化为正则提取（只用于分类，不用于业务）。
    """
    if not body:
        return "", ""

    import json

    try:
        data = json.loads(body)
    except Exception:
        data = None

    if isinstance(data, dict):
        inner = data.get("error")
        if isinstance(inner, dict):
            err_type = str(inner.get("type") or inner.get("code") or "")
            message = str(inner.get("message") or "")
            if err_type or message:
                return err_type, message
        # 少数协议把 type/message 放在顶层
        err_type = str(data.get("type") or "")
        if err_type and err_type.lower() != "error":
            return err_type, str(data.get("message") or "")

    types = _TYPE_RE.findall(body)
    err_type = next((t for t in types if t.lower() != "error"), "")
    match = _MSG_RE.search(body)
    message = match.group(1) if match else ""
    if message:
        message = message.replace('\\"', '"').replace("\\n", " ").replace("\\t", " ")
    return err_type, message


def parse_retry_after(value: str | None) -> float | None:
    """解析 Retry-After：秒数或 HTTP-date。无法解析返回 None。"""
    if not value:
        return None
    value = value.strip()
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        pass
    else:
        return max(seconds, 0.0)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max((when - datetime.now(timezone.utc)).total_seconds(), 0.0)


# ---------------------------------------------------------------------------
# 分类：§2.2.1
# ---------------------------------------------------------------------------

def classify(
    status: int,
    headers: Mapping[str, str] | None = None,
    body: str = "",
    *,
    allow_soft_ban: bool = False,
) -> Verdict:
    """把一次响应归类成 S1~S5 / OK。

    Args:
        status: HTTP 状态码。传输层失败请传 0。
        headers: 响应头，用于取 Retry-After（大小写不敏感）。
        body: 响应体（可截断，分类只需要错误段）。
        allow_soft_ban: SSE 场景下错误可能以 200 + 错误帧到达，
            置 True 才会在 status < 400 时继续检查响应体。
    """
    headers = headers or {}
    retry_after = parse_retry_after(_header(headers, "retry-after"))
    err_type, message = _extract(body)
    type_lower = err_type.strip().lower()
    haystack = _normalize(body)

    def verdict(signal: Signal, matched: str = "") -> Verdict:
        return Verdict(
            signal=signal,
            http_status=status,
            retry_after=retry_after,
            matched=matched,
            error_type=err_type,
            message=message[:200],
        )

    # 传输层失败：没有 HTTP 状态
    if status == 0:
        return verdict(Signal.S4_TRANSPORT, "transport_error")

    if status < 400 and not allow_soft_ban:
        return verdict(Signal.OK)

    # --- S1：必须是 FreeTierError + 网络措辞，二者缺一不可
    if type_lower == "freetiererror":
        for marker in S1_MARKERS:
            if marker in haystack:
                return verdict(Signal.S1_IP_BANNED, marker)

    # --- S3：额度/限流。先看专用错误种类，再看 429，最后看正文标记
    if type_lower in _S3_ERROR_TYPES:
        return verdict(Signal.S3_QUOTA, f"type={err_type}")
    if status == 429:
        return verdict(Signal.S3_QUOTA, "http_429")
    for marker in S3_MARKERS:
        if marker in haystack:
            return verdict(Signal.S3_QUOTA, marker)

    # --- S2：FreeTierError 但措辞不是网络问题 → 自己的协议 bug
    if type_lower == "freetiererror":
        return verdict(Signal.S2_PROTOCOL, f"type={err_type}")

    # --- S4：服务端/网关故障
    if status >= 500:
        return verdict(Signal.S4_TRANSPORT, f"http_{status}")

    # --- 其余 4xx：归因不清，交给消歧流程 §2.2.5
    return verdict(Signal.S5_UNKNOWN, f"http_{status}")


def _header(headers: Mapping[str, str], name: str) -> str | None:
    for key, value in headers.items():
        if key.lower() == name:
            return value
    return None


# ---------------------------------------------------------------------------
# 处置：§2.2.4 矩阵 + §2.2.6 冷却时长
# ---------------------------------------------------------------------------

S1_STATIC_BASE = 3600.0
S1_STATIC_CAP = 21600.0
S1_DYNAMIC_STREAK_KICK = 5
S1_DYNAMIC_DEGRADE = 900.0
S4_BASE = 15.0
S4_CAP = 120.0
S3_DEFAULT_COOLDOWN = 60.0
S3_MAX_COOLDOWN = 86400.0
RETRY_AFTER_WAIT_MAX = 120.0


def decide(
    verdict: Verdict,
    exit_mode: ExitMode,
    *,
    prior_bans: int = 0,
    prior_failures: int = 0,
    s1_streak: int = 0,
) -> Decision:
    """按信号 × 出口类型给出处置。

    Args:
        prior_bans: 该 slot 历史被封次数，用于 S1 静态出口的指数退避。
        prior_failures: 连续传输失败次数，用于 S4 指数退避。
        s1_streak: 动态出口连续 S1 次数（含本次）。
    """
    signal = verdict.signal

    if signal is Signal.S1_IP_BANNED:
        if exit_mode is ExitMode.UNKNOWN:
            return Decision(
                action=Action.SHORT_COOL,
                cooldown=S4_BASE,
                reason="出口模式样本不足，短冷却并补采样，禁止记录 IP 长期封禁",
                needs_disambiguation=True,
                tags=("s1", "unknown"),
            )
        if exit_mode is ExitMode.DYNAMIC:
            if s1_streak >= S1_DYNAMIC_STREAK_KICK:
                return Decision(
                    action=Action.DEGRADE_SLOT,
                    cooldown=S1_DYNAMIC_DEGRADE,
                    reason=f"动态出口连续 {s1_streak} 次 S1，疑似整段被标记",
                    tags=("s1", "dynamic", "streak"),
                )
            return Decision(
                action=Action.NONE,
                reason=f"动态出口下次连接即换 IP，不踢（streak={s1_streak}）",
                tags=("s1", "dynamic"),
            )
        cooldown = min(S1_STATIC_BASE * (2 ** min(prior_bans, 4)), S1_STATIC_CAP)
        return Decision(
            action=Action.KICK_SLOT,
            cooldown=cooldown,
            reason=f"S1 静态出口被标记，第 {prior_bans + 1} 次，需复探回池",
            record_banned_ip=True,
            tags=("s1", "static"),
        )

    if signal is Signal.S3_QUOTA:
        # The free tier's 429 is scoped to the egress IP, not to one model:
        # the same IP gets 429 for every model after its allowance is spent.
        # Cool the whole slot so the pool stops walking it for every model.
        cooldown = min(verdict.retry_after or S3_DEFAULT_COOLDOWN, S3_MAX_COOLDOWN)
        return Decision(
            action=Action.QUOTA_COOL,
            cooldown=cooldown,
            reason="S3 额度/限流：出口 IP 当日额度耗尽，冷却整个 slot",
            tags=("s3",),
        )

    if signal is Signal.S4_TRANSPORT:
        cooldown = min(S4_BASE * (2 ** min(prior_failures, 3)), S4_CAP)
        return Decision(
            action=Action.SHORT_COOL,
            cooldown=cooldown,
            reason=f"S4 出口可用性，连续第 {prior_failures + 1} 次",
            tags=("s4",),
        )

    if signal is Signal.S2_PROTOCOL:
        return Decision(
            action=Action.ALERT_AND_FREEZE,
            reason="S2 协议不合规：是客户端 bug，禁止踢 IP",
            tags=("s2",),
        )

    if signal is Signal.S5_UNKNOWN:
        # Retry-After 很短时优先原地等待，不要浪费一次换 slot
        if verdict.retry_after is not None and verdict.retry_after <= RETRY_AFTER_WAIT_MAX:
            return Decision(
                action=Action.SHORT_COOL,
                cooldown=verdict.retry_after,
                reason=f"模糊 {verdict.http_status}，按 Retry-After 原地等待",
                tags=("s5", "retry_after"),
            )
        return Decision(
            action=Action.NONE,
            reason=f"模糊 {verdict.http_status}，需换 slot 重放消歧",
            needs_disambiguation=True,
            tags=("s5",),
        )

    return Decision(action=Action.NONE, reason="正常响应")
