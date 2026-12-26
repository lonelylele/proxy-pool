"""Unit tests for real exit-country and Google-clean ("防送中") auditing."""
from __future__ import annotations

import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from zenpool.geo_audit import (
    GeoAuditMonitor,
    GeoAuditResult,
    audit_proxy,
    evaluate_google_clean,
    parse_youtube_premium_html,
)
from zenpool.model import ExitMode, SlotState
from zenpool.store import PoolStore


class TestGeoAuditLogic(unittest.TestCase):
    def test_parse_youtube_premium_html_variants(self):
        gl, ok = parse_youtube_premium_html('{"INNERTUBE_CONTEXT_GL":"US","hl":"en"}')
        self.assertEqual((gl, ok), ("US", True))

        gl, ok = parse_youtube_premium_html('{"INNERTUBE_CONTEXT_GL":"CN"}')
        self.assertEqual((gl, ok), ("CN", False))

        gl, ok = parse_youtube_premium_html(
            '{"INNERTUBE_CONTEXT_GL":"US"} YouTube Premium is not available in your country.'
        )
        self.assertEqual((gl, ok), ("US", False))

        gl, ok = parse_youtube_premium_html(
            '{"gl":"SG"} 尚未在您所在的国家/地区推出'
        )
        self.assertEqual((gl, ok), ("SG", False))

        self.assertEqual(parse_youtube_premium_html(""), ("", None))

    def test_evaluate_google_clean_matrix(self):
        # Verified clean US node
        self.assertEqual(evaluate_google_clean("US", "US", True), (True, False, "CLEAN"))
        # Real HK IP whose YouTube GL resolved to TW must still be blocked
        clean, sent_cn, verdict = evaluate_google_clean("HK", "TW", True)
        self.assertFalse(clean)
        self.assertFalse(sent_cn)
        self.assertIn("GEO_BLOCK", verdict)
        # Overseas US IP sent to CN by Google
        clean, sent_cn, verdict = evaluate_google_clean("US", "CN", False)
        self.assertFalse(clean)
        self.assertTrue(sent_cn)
        self.assertEqual(verdict, "SENT_TO_CN")
        # Overseas SG IP denied Premium (sent to CN without GL=CN)
        clean, sent_cn, verdict = evaluate_google_clean("SG", "US", False)
        self.assertFalse(clean)
        self.assertTrue(sent_cn)
        self.assertIn("SENT_TO_CN", verdict)
        # Blocked exit country even when YouTube lookup failed
        clean, sent_cn, verdict = evaluate_google_clean("CN", "", None)
        self.assertFalse(clean)
        self.assertFalse(sent_cn)
        self.assertIn("GEO_BLOCK", verdict)

    def test_audit_proxy_falls_back_when_ipinfo_rate_limits(self):
        resp_429 = MagicMock(ok=False, status_code=429)
        resp_fallback = MagicMock(ok=True, status_code=200)
        resp_fallback.json.return_value = {"ip": "203.0.113.10", "country": "JP"}
        resp_yt = MagicMock(ok=True, status_code=200, text='{"INNERTUBE_CONTEXT_GL":"JP"}')

        sess = MagicMock()
        sess.get.side_effect = [resp_429, resp_fallback, resp_yt]

        res = audit_proxy("http://127.0.0.1:31001", session=sess)
        self.assertTrue(res.google_clean)
        self.assertFalse(res.sent_to_cn)
        self.assertEqual(res.exit_ip, "203.0.113.10")
        self.assertEqual(res.exit_country, "JP")
        self.assertEqual(res.google_gl, "JP")
        self.assertEqual(res.verdict, "CLEAN")
        self.assertEqual(sess.get.call_count, 3)


class TestGeoAuditStoreAndMonitor(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "pool.sqlite3"

    def tearDown(self):
        self.temp.cleanup()

    def test_legacy_db_schema_migrates_cleanly(self):
        # Create an old-schema members table without the 4 geo-audit columns.
        conn = sqlite3.connect(self.db_path)
        conn.executescript(
            """
            CREATE TABLE members (
                node_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                type TEXT NOT NULL,
                server TEXT NOT NULL,
                port INTEGER NOT NULL,
                params_json TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT '',
                exit_ip TEXT NOT NULL DEFAULT '',
                exit_mode TEXT NOT NULL DEFAULT 'unknown',
                delay_ms INTEGER NOT NULL DEFAULT 0,
                samples_json TEXT NOT NULL DEFAULT '[]',
                state TEXT NOT NULL DEFAULT 'candidate',
                ban_until REAL NOT NULL DEFAULT 0,
                ban_reason TEXT NOT NULL DEFAULT '',
                slot_port INTEGER UNIQUE,
                last_seen REAL NOT NULL,
                last_error TEXT NOT NULL DEFAULT ''
            );
            """
        )
        conn.execute(
            "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,exit_mode,"
            "delay_ms,state,slot_port,last_seen) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            ("n1", "US-1", "http", "1.1.1.1", 443, "{}", "2.2.2.2",
             ExitMode.STATIC.value, 90, SlotState.ACTIVE.value, 31000, time.time()),
        )
        conn.commit()
        conn.close()

        store = PoolStore(self.db_path)
        try:
            slots = store.active_slots()
            self.assertEqual(len(slots), 1)
            self.assertEqual(slots[0].exit_country, "")
            self.assertEqual(slots[0].google_clean, -1)

            store.update_geo_audit("n1", exit_country="US", google_gl="US", google_clean=1)
            slots_after = store.active_slots()
            self.assertEqual(slots_after[0].exit_country, "US")
            self.assertEqual(slots_after[0].google_gl, "US")
            self.assertEqual(slots_after[0].google_clean, 1)
            self.assertGreater(slots_after[0].geo_checked_at, 0.0)
        finally:
            store.close()

    def test_monitor_updates_and_preserves_state_on_transient_error(self):
        store = PoolStore(self.db_path)
        try:
            now = time.time()
            with store._db:
                for nid, name, port in (
                    ("n-us", "US-Real", 31001),
                    ("n-fake", "US-Fake-HK", 31002),
                    ("n-cn", "SG-SentCN", 31003),
                ):
                    store._db.execute(
                        "INSERT INTO members(node_id,name,type,server,port,params_json,exit_ip,"
                        "exit_mode,delay_ms,state,slot_port,last_seen) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                        (nid, name, "http", "1.1.1.1", 443, "{}", "2.2.2.2",
                         ExitMode.STATIC.value, 100, SlotState.ACTIVE.value, port, now),
                    )

            first_results = {
                "http://127.0.0.1:31001": GeoAuditResult(
                    exit_country="US", google_gl="US", google_premium=True,
                    google_clean=True, sent_to_cn=False, verdict="CLEAN", checked_at=now,
                ),
                "http://127.0.0.1:31002": GeoAuditResult(
                    exit_country="HK", google_gl="HK", google_premium=True,
                    google_clean=False, sent_to_cn=False, verdict="GEO_BLOCK(HK/HK)", checked_at=now,
                ),
                "http://127.0.0.1:31003": GeoAuditResult(
                    exit_country="SG", google_gl="CN", google_premium=False,
                    google_clean=False, sent_to_cn=True, verdict="SENT_TO_CN", checked_at=now,
                ),
            }
            mon = GeoAuditMonitor(store, auditor=lambda u: first_results[u], workers=2)
            summary = mon.run_once()
            self.assertEqual(summary, {"total": 3, "clean": 1, "sent_to_cn": 1, "blocked": 1, "errors": 0})

            by_id = {s.node_id: s for s in store.active_slots()}
            self.assertEqual((by_id["n-us"].exit_country, by_id["n-us"].google_clean), ("US", 1))
            self.assertEqual((by_id["n-fake"].exit_country, by_id["n-fake"].google_clean), ("HK", 0))
            self.assertEqual((by_id["n-cn"].exit_country, by_id["n-cn"].google_clean), ("SG", 0))

            # Second pass: transient YouTube timeout on n-us MUST NOT wipe google_clean=1!
            second_results = {
                **first_results,
                "http://127.0.0.1:31001": GeoAuditResult(
                    exit_country="US", google_gl="", google_premium=None,
                    google_clean=False, sent_to_cn=False, verdict="NET_ERROR",
                    error="yt:ReadTimeout", checked_at=now + 10,
                ),
            }
            mon2 = GeoAuditMonitor(store, auditor=lambda u: second_results[u], workers=2)
            summary2 = mon2.run_once()
            self.assertEqual(summary2["errors"], 1)
            by_id2 = {s.node_id: s for s in store.active_slots()}
            self.assertEqual(by_id2["n-us"].google_clean, 1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
