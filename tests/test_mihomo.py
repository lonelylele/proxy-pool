"""mihomo 配置与 API 封装单测。"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.mihomo import (  # noqa: E402
    Listener,
    MihomoError,
    MihomoProcess,
    render_config,
)
from zenpool.model import Node  # noqa: E402


def node(name: str, port: int = 443) -> Node:
    return Node(id=f"id-{name}", name=name, type="ss", server="1.1.1.1", port=port)


class FakeResponse:
    def __init__(self, status=200, payload=None):
        self.status_code = status
        self.ok = 200 <= status < 400
        self._payload = payload
        self.text = ""

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        return self.response


def make_process(tmpdir: Path, response) -> MihomoProcess:
    proc = MihomoProcess(binary=tmpdir / "mihomo.exe", workdir=tmpdir, api_base="http://127.0.0.1:19090")
    proc.session = FakeSession(response)
    return proc


class TestRenderConfig(unittest.TestCase):
    def test_listener_binds_node_by_name(self):
        cfg = render_config(
            [node("A")], [Listener(name="slot-00", port=30000, proxy="A")]
        )
        self.assertEqual(cfg["listeners"][0]["proxy"], "A")
        self.assertEqual(cfg["rules"], ["MATCH,DIRECT"])
        self.assertEqual(cfg["proxy-groups"], [])
        self.assertFalse(cfg["ipv6"])
        self.assertEqual(cfg["proxies"][0]["ip-version"], "ipv4")

    def test_duplicate_node_names_rejected(self):
        """重名会让 mihomo 拒绝整份配置、reload 静默失败（实测踩过）。"""
        with self.assertRaises(MihomoError):
            render_config([node("A"), node("A")], [])

    def test_unknown_listener_proxy_rejected(self):
        with self.assertRaises(MihomoError):
            render_config([node("A")], [Listener(name="s", port=30000, proxy="B")])

    def test_duplicate_ports_rejected(self):
        with self.assertRaises(MihomoError):
            render_config(
                [node("A"), node("B")],
                [
                    Listener(name="s1", port=30000, proxy="A"),
                    Listener(name="s2", port=30000, proxy="B"),
                ],
            )


class TestDelay(unittest.TestCase):
    def test_forwards_expected_status(self):
        """不传 expected 时 mihomo 不校验状态码，403 也算通过。"""
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            proc = make_process(Path(tmp), FakeResponse(payload={"delay": 120}))
            proc.delay("A", "https://www.gstatic.com/generate_204", 3000)
            _, params = proc.session.calls[0]
            self.assertEqual(params["expected"], "200-399")

    def test_omits_expected_when_empty(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            proc = make_process(Path(tmp), FakeResponse(payload={"delay": 120}))
            proc.delay("A", "https://x/204", 3000, expected="")
            _, params = proc.session.calls[0]
            self.assertNotIn("expected", params)

    def test_returns_delay(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            proc = make_process(Path(tmp), FakeResponse(payload={"delay": 321}))
            self.assertEqual(proc.delay("A", "https://x/204", 3000), 321)

    def test_returns_zero_on_gateway_timeout(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            proc = make_process(Path(tmp), FakeResponse(status=504, payload={}))
            self.assertEqual(proc.delay("A", "https://x/204", 3000), 0)

    def test_returns_zero_when_delay_missing(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            proc = make_process(Path(tmp), FakeResponse(payload={"message": "no"}))
            self.assertEqual(proc.delay("A", "https://x/204", 3000), 0)

    def test_quotes_proxy_name(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            proc = make_process(Path(tmp), FakeResponse(payload={"delay": 5}))
            proc.delay("SG 01/x", "https://x/204", 3000)
            url, _ = proc.session.calls[0]
            self.assertIn("SG%2001%2Fx", url)


class TestConfigBackup(unittest.TestCase):
    def test_write_config_keeps_previous_version(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            workdir = Path(tmp)
            proc = MihomoProcess(binary=workdir / "mihomo.exe", workdir=workdir)
            proc.write_config(render_config([node("A")], []))
            self.assertFalse((workdir / "config.prev.yaml").exists())
            proc.write_config(render_config([node("B")], []))
            self.assertTrue((workdir / "config.prev.yaml").exists())
            self.assertIn("B", (workdir / "config.yaml").read_text(encoding="utf-8"))
            self.assertIn("A", (workdir / "config.prev.yaml").read_text(encoding="utf-8"))

    def test_start_failure_cleans_up_proc_and_logfile(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            workdir = Path(tmp)
            binary = workdir / "mihomo.exe"
            binary.write_bytes(b"fake")
            proc = MihomoProcess(binary=binary, workdir=workdir)
            fake_popen = Mock()
            fake_popen.poll.return_value = 1
            with patch("zenpool.mihomo.subprocess.Popen", return_value=fake_popen):
                with self.assertRaises(MihomoError):
                    proc.start(render_config([node("A")], []))
            self.assertIsNone(proc._proc)
            self.assertIsNone(proc._logfile)
            self.assertFalse(proc.is_running())


if __name__ == "__main__":
    unittest.main()
