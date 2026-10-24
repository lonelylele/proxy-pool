"""§2.2 风控信号规范的单测。

S1 / S3 的 fixture 是**真实抓到**的上游响应体（原样粘贴，含其中的换行）。
S2 的 fixture 是合成的：我们还没有抓到过"协议不合规"的原始报错，
但它必须被分类成 S2 而不是 S1 —— 这是本文件最重要的回归保护。
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.contrib.opencode_policy import (  # noqa: E402
    Action,
    ExitMode,
    Signal,
    classify,
    decide,
    parse_retry_after,
)

# --- 真实抓取：IP 被标记。注意 message 里有真实换行，JSON 本身是非法的，
#     这条就是用来防止解析退化后漏判的。
S1_BODY_RAW = """{"type":"error","error":{
     "type":"FreeTierError",
     "message":"OpenCode's free models aren't available from your current network because we've detected abusive
 traffic from this IP address. This isn't related to your account. If you're on a VPN or proxy, turn it off and try
 again, or subscribe to OpenCode Go at https://opencode.ai/go to keep building."}}"""

# 同一条报错的合法 JSON 形态（换行被转义成 \\n）
S1_BODY_VALID = (
    '{"type":"error","error":{"type":"FreeTierError","message":"OpenCode\'s free models '
    "aren't available from your current network because we've detected abusive traffic "
    'from this IP address. This isn\'t related to your account."}}'
)

# 上游换成弯引号的情形（U+2019）
S1_BODY_CURLY = (
    '{"type":"error","error":{"type":"FreeTierError","message":'
    '"OpenCode\u2019s free models aren\u2019t available from your current network"}}'
)

# --- 合成：FreeTierError 但属于协议闸门（工具/形状/session id），绝不能当 IP 封禁
S2_BODY_TOOLS = (
    '{"type":"error","error":{"type":"FreeTierError","message":'
    '"The free tier requires the following core tools: read, write, edit, bash, grep"}}'
)
S2_BODY_SESSION = (
    '{"type":"error","error":{"type":"FreeTierError","message":'
    '"Invalid session id: expected a ses_ prefixed identifier"}}'
)

# --- 额度/限流（形态参考上游 FreeUsageLimitError）
S3_BODY_LIMIT = (
    '{"type":"error","error":{"type":"FreeUsageLimitError","message":'
    '"Free usage limit reached for this model. Please try again later."}}'
)
S3_BODY_OPENAI = (
    '{"error":{"message":"You exceeded your current quota","type":"insufficient_quota",'
    '"param":null,"code":"quota_exceeded"}}'
)
S3_BODY_CN = '{"error":{"message":"配额已用尽，请稍后再试","type":"rate_limit"}}'


class TestClassify(unittest.TestCase):
    def test_s1_raw_newlines(self):
        """真实抓包：message 内嵌真实换行导致 JSON 非法，仍须识别为 S1。"""
        v = classify(403, {}, S1_BODY_RAW)
        self.assertIs(v.signal, Signal.S1_IP_BANNED)
        self.assertEqual(v.error_type, "FreeTierError")
        self.assertIn("abusive traffic", v.matched)
        self.assertTrue(v.is_ip_attributable)

    def test_s1_valid_json(self):
        v = classify(403, {}, S1_BODY_VALID)
        self.assertIs(v.signal, Signal.S1_IP_BANNED)

    def test_s1_curly_apostrophe(self):
        v = classify(403, {}, S1_BODY_CURLY)
        self.assertIs(v.signal, Signal.S1_IP_BANNED)

    def test_s2_tools_gate_is_not_ip_ban(self):
        """最重要的回归：协议闸门的 FreeTierError 绝不能被判成 IP 封禁。"""
        v = classify(403, {}, S2_BODY_TOOLS)
        self.assertIs(v.signal, Signal.S2_PROTOCOL)
        self.assertFalse(v.is_ip_attributable)

    def test_s2_session_gate(self):
        v = classify(403, {}, S2_BODY_SESSION)
        self.assertIs(v.signal, Signal.S2_PROTOCOL)

    def test_s3_free_usage_limit(self):
        v = classify(403, {}, S3_BODY_LIMIT)
        self.assertIs(v.signal, Signal.S3_QUOTA)

    def test_s3_openai_quota(self):
        v = classify(400, {}, S3_BODY_OPENAI)
        self.assertIs(v.signal, Signal.S3_QUOTA)

    def test_s3_chinese_marker(self):
        v = classify(429, {}, S3_BODY_CN)
        self.assertIs(v.signal, Signal.S3_QUOTA)

    def test_s3_bare_429(self):
        """任何 429 都算 S3，即使没有 body。"""
        v = classify(429, {}, "")
        self.assertIs(v.signal, Signal.S3_QUOTA)
        self.assertEqual(v.matched, "http_429")

    def test_s4_5xx(self):
        v = classify(502, {}, "<html>Bad Gateway</html>")
        self.assertIs(v.signal, Signal.S4_TRANSPORT)

    def test_s4_transport_error(self):
        v = classify(0, {}, "")
        self.assertIs(v.signal, Signal.S4_TRANSPORT)

    def test_s5_ambiguous_403(self):
        """不认识文案的 403 不能猜，必须进消歧。"""
        v = classify(403, {}, "<html>Forbidden</html>")
        self.assertIs(v.signal, Signal.S5_UNKNOWN)

    def test_ok_status(self):
        self.assertIs(classify(200, {}, '{"ok":true}').signal, Signal.OK)

    def test_ok_ignores_body_markers(self):
        """正常响应体里出现 quota 字样不该误判。"""
        v = classify(200, {}, '{"text":"your rate limit is 100/min"}')
        self.assertIs(v.signal, Signal.OK)

    def test_soft_ban_in_stream(self):
        """SSE 场景：错误帧可能以 200 到达，需 allow_soft_ban 才会检查。"""
        self.assertIs(classify(200, {}, S3_BODY_LIMIT).signal, Signal.OK)
        v = classify(200, {}, S3_BODY_LIMIT, allow_soft_ban=True)
        self.assertIs(v.signal, Signal.S3_QUOTA)

    def test_retry_after_on_verdict(self):
        v = classify(429, {"Retry-After": "42"}, "")
        self.assertEqual(v.retry_after, 42.0)


class TestRetryAfter(unittest.TestCase):
    def test_seconds(self):
        self.assertEqual(parse_retry_after("30"), 30.0)

    def test_float(self):
        self.assertEqual(parse_retry_after("1.5"), 1.5)

    def test_http_date(self):
        value = parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT")
        self.assertIsNotNone(value)
        self.assertEqual(value, 0.0)  # 过去时间钳到 0

    def test_garbage(self):
        self.assertIsNone(parse_retry_after("nonsense"))
        self.assertIsNone(parse_retry_after(""))
        self.assertIsNone(parse_retry_after(None))


class TestDecide(unittest.TestCase):
    def _v(self, status, headers=None, body=""):
        return classify(status, headers or {}, body)

    # --- S1：静态出口踢，动态出口不踢
    def test_s1_static_kicks(self):
        d = decide(self._v(403, {}, S1_BODY_RAW), ExitMode.STATIC)
        self.assertIs(d.action, Action.KICK_SLOT)
        self.assertEqual(d.cooldown, 3600.0)
        self.assertTrue(d.record_banned_ip)

    def test_unknown_exit_cannot_be_assumed_static(self):
        d = decide(self._v(403, {}, S1_BODY_RAW), ExitMode.UNKNOWN)
        self.assertIs(d.action, Action.SHORT_COOL)
        self.assertFalse(d.record_banned_ip)
        self.assertTrue(d.needs_disambiguation)

    def test_s1_static_backoff(self):
        d = decide(self._v(403, {}, S1_BODY_RAW), ExitMode.STATIC, prior_bans=2)
        self.assertEqual(d.cooldown, 14400.0)

    def test_s1_static_capped(self):
        d = decide(self._v(403, {}, S1_BODY_RAW), ExitMode.STATIC, prior_bans=99)
        self.assertEqual(d.cooldown, 21600.0)

    def test_s1_dynamic_does_not_kick(self):
        d = decide(self._v(403, {}, S1_BODY_RAW), ExitMode.DYNAMIC, s1_streak=1)
        self.assertIs(d.action, Action.NONE)

    def test_s1_dynamic_degrades_on_streak(self):
        d = decide(self._v(403, {}, S1_BODY_RAW), ExitMode.DYNAMIC, s1_streak=5)
        self.assertIs(d.action, Action.DEGRADE_SLOT)
        self.assertEqual(d.cooldown, 900.0)

    # --- S2：不碰池
    def test_s2_never_kicks(self):
        for mode in (ExitMode.STATIC, ExitMode.DYNAMIC):
            d = decide(self._v(403, {}, S2_BODY_TOOLS), mode)
            self.assertIs(d.action, Action.ALERT_AND_FREEZE)

    # --- S3：按出口 IP 冷却整个 slot，不再区分模型
    def test_s3_cools_slot_with_retry_after(self):
        d = decide(self._v(429, {"Retry-After": "42"}, ""), ExitMode.STATIC)
        self.assertIs(d.action, Action.QUOTA_COOL)
        self.assertEqual(d.cooldown, 42.0)

    def test_s3_defaults_to_60s(self):
        d = decide(self._v(403, {}, S3_BODY_LIMIT), ExitMode.STATIC)
        self.assertIs(d.action, Action.QUOTA_COOL)
        self.assertEqual(d.cooldown, 60.0)

    def test_s3_same_for_both_modes(self):
        for mode in (ExitMode.STATIC, ExitMode.DYNAMIC):
            d = decide(self._v(403, {}, S3_BODY_LIMIT), mode)
            self.assertIs(d.action, Action.QUOTA_COOL)

    def test_s3_caps_retry_after_at_24h(self):
        d = decide(self._v(429, {"Retry-After": "999999"}, ""), ExitMode.STATIC)
        self.assertIs(d.action, Action.QUOTA_COOL)
        self.assertEqual(d.cooldown, 86400.0)

    # --- S4：短冷却指数退避
    def test_s4_backoff_and_cap(self):
        self.assertEqual(decide(self._v(502), ExitMode.STATIC).cooldown, 15.0)
        self.assertEqual(
            decide(self._v(502), ExitMode.STATIC, prior_failures=3).cooldown, 120.0
        )
        self.assertEqual(
            decide(self._v(502), ExitMode.STATIC, prior_failures=99).cooldown, 120.0
        )

    # --- S5：消歧
    def test_s5_waits_when_retry_after_short(self):
        d = decide(self._v(403, {"Retry-After": "10"}, "<html>?</html>"), ExitMode.STATIC)
        self.assertIs(d.action, Action.SHORT_COOL)
        self.assertEqual(d.cooldown, 10.0)
        self.assertFalse(d.needs_disambiguation)

    def test_s5_needs_disambiguation_otherwise(self):
        d = decide(self._v(403, {}, "<html>?</html>"), ExitMode.STATIC)
        self.assertIs(d.action, Action.NONE)
        self.assertTrue(d.needs_disambiguation)

    def test_ok_is_noop(self):
        d = decide(self._v(200, {}, "{}"), ExitMode.STATIC)
        self.assertIs(d.action, Action.NONE)
        self.assertFalse(d.needs_disambiguation)


if __name__ == "__main__":
    unittest.main()
