"""订阅解析单测（§4.1）。

重点保护两条"静默失败"：
1. 节点名重名 → mihomo 拒绝整份配置（已实测踩到）
2. base64 URI 列表 → 必须明确报错，不能静默返回空列表
"""

from __future__ import annotations

import base64
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.subparse import (  # noqa: E402
    UnsupportedSubscription,
    assign_unique_names,
    dedupe_nodes,
    parse_subscription,
    parse_yaml,
)

YAML_SUB = """
mixed-port: 7890
proxies:
  - name: "SG-01"
    type: ss
    server: 1.2.3.4
    port: 443
    cipher: aes-256-gcm
    password: secret
    udp: true
  - name: "US-01"
    type: http
    server: 5.6.7.8
    port: 9002
    username: u
    tls: true
  - {name: DIRECT-ISH, type: direct, server: 0.0.0.0, port: 1}
  - name: "BAD"
    type: ss
    server: ""
    port: 443
proxy-groups:
  - name: auto
    type: url-test
    proxies: [SG-01, US-01]
"""


class TestParseYaml(unittest.TestCase):
    def test_parses_valid_nodes(self):
        nodes = parse_yaml(YAML_SUB)
        self.assertEqual(len(nodes), 2)
        names = [n.name for n in nodes]
        self.assertEqual(names, ["SG-01", "US-01"])

    def test_skips_direct_and_invalid(self):
        nodes = parse_yaml(YAML_SUB)
        self.assertNotIn("DIRECT-ISH", [n.name for n in nodes])
        self.assertNotIn("BAD", [n.name for n in nodes])

    def test_keeps_params(self):
        nodes = parse_yaml(YAML_SUB)
        sg = nodes[0]
        self.assertEqual(sg.params["cipher"], "aes-256-gcm")
        self.assertTrue(sg.params["udp"])

    def test_rejects_non_yaml(self):
        with self.assertRaises(UnsupportedSubscription):
            parse_yaml("<html>404</html>")


class TestParseSubscription(unittest.TestCase):
    def test_yaml_passthrough(self):
        self.assertEqual(len(parse_subscription(YAML_SUB)), 2)

    def test_base64_of_yaml(self):
        encoded = base64.b64encode(YAML_SUB.encode()).decode()
        self.assertEqual(len(parse_subscription(encoded)), 2)

    def test_base64_uri_list_raises_loudly(self):
        """不能静默返回空列表——这是最典型的"看起来正常但池子是空的"故障。"""
        payload = "ss://abc@1.2.3.4:443#JP\nvmess://xyz\n"
        encoded = base64.b64encode(payload.encode()).decode()
        with self.assertRaises(UnsupportedSubscription) as ctx:
            parse_subscription(encoded)
        self.assertIn("URI", str(ctx.exception))

    def test_empty_raises(self):
        with self.assertRaises(UnsupportedSubscription):
            parse_subscription("   ")

    def test_bom_stripped(self):
        self.assertEqual(len(parse_subscription("\ufeff" + YAML_SUB)), 2)


class TestNodeIdentity(unittest.TestCase):
    def test_id_stable_across_name_change(self):
        a = parse_yaml(YAML_SUB)[0]
        renamed = YAML_SUB.replace('"SG-01"', '"SG-01-renamed"')
        b = parse_yaml(renamed)[0]
        self.assertEqual(a.id, b.id)

    def test_id_ignores_cosmetic_fields(self):
        base = 'proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: p}\n'
        with_udp = (
            "proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: p, udp: true}\n"
        )
        self.assertEqual(parse_yaml(base)[0].id, parse_yaml(with_udp)[0].id)

    def test_id_differs_on_secret(self):
        a = parse_yaml("proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: p}\n")[0]
        b = parse_yaml("proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: q}\n")[0]
        self.assertNotEqual(a.id, b.id)

    def test_id_differs_on_port(self):
        a = parse_yaml("proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: p}\n")[0]
        b = parse_yaml("proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 8443, password: p}\n")[0]
        self.assertNotEqual(a.id, b.id)


class TestDedupeAndNaming(unittest.TestCase):
    def test_dedupe_keeps_richer_params(self):
        lean = parse_yaml("proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: p}\n")
        rich = parse_yaml(
            "proxies:\n- {name: A, type: ss, server: 1.1.1.1, port: 443, password: p, "
            "udp: true, cipher: aes-128-gcm}\n"
        )
        merged = dedupe_nodes(lean + rich)
        self.assertEqual(len(merged), 1)
        self.assertIn("cipher", merged[0].params)

    def test_unique_names_makes_suffixes(self):
        """重名会让 mihomo 拒绝整份配置 → reload 静默失败。"""
        text = (
            "proxies:\n"
            "- {name: JP, type: ss, server: 1.1.1.1, port: 1, password: a}\n"
            "- {name: JP, type: ss, server: 2.2.2.2, port: 2, password: b}\n"
            "- {name: JP, type: ss, server: 3.3.3.3, port: 3, password: c}\n"
        )
        nodes = assign_unique_names(parse_yaml(text))
        names = [n.name for n in nodes]
        self.assertEqual(len(set(names)), 3)
        self.assertEqual(names[0], "JP")
        self.assertEqual(names[1], "JP#2")
        self.assertEqual(names[2], "JP#3")

    def test_unique_names_preserves_id(self):
        text = (
            "proxies:\n"
            "- {name: JP, type: ss, server: 1.1.1.1, port: 1, password: a}\n"
            "- {name: JP, type: ss, server: 2.2.2.2, port: 2, password: b}\n"
        )
        before = parse_yaml(text)
        after = assign_unique_names(before)
        self.assertEqual([n.id for n in before], [n.id for n in after])


if __name__ == "__main__":
    unittest.main()
