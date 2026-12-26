"""SQLite persistence for proxy candidates and active slots.

The global layer tracks a node's lifecycle only: membership, a stable local
port, and health-based cooldown. Per-project bans, quota exhaustion and
reputation live in :mod:`zenpool.tenant`, never here, so one project's target
can never hide a slot from another.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from .model import ExitMode, Node, ProbeResult, SlotState


@dataclass(frozen=True)
class StoredMember:
    node: Node
    exit_ip: str
    exit_mode: ExitMode
    delay_ms: int
    samples: tuple[str, ...]
    state: SlotState
    ban_until: float
    ban_reason: str
    port: int | None
    last_seen: float
    exit_country: str = ""
    google_gl: str = ""
    google_clean: int = -1
    geo_checked_at: float = 0.0


@dataclass(frozen=True)
class ActiveSlot:
    """Lightweight read-only view of an active slot for the proxy hot path."""

    node_id: str
    port: int
    delay_ms: int
    ban_until: float
    name: str = ""
    exit_ip: str = ""
    exit_country: str = ""
    google_gl: str = ""
    google_clean: int = -1
    geo_checked_at: float = 0.0


class PoolStore:
    """Transactional store. Keep subscription credentials local to the DB."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA foreign_keys=ON")
        self._create_schema()
        self._active_cache: list[ActiveSlot] | None = None
        self._active_cache_ver: int = -1

    def _create_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS members (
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
                last_error TEXT NOT NULL DEFAULT '',
                exit_country TEXT NOT NULL DEFAULT '',
                google_gl TEXT NOT NULL DEFAULT '',
                google_clean INTEGER NOT NULL DEFAULT -1,
                geo_checked_at REAL NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS members_exit_ip ON members(exit_ip);
            CREATE INDEX IF NOT EXISTS members_state ON members(state, ban_until);
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                at REAL NOT NULL,
                node_id TEXT NOT NULL DEFAULT '',
                exit_ip TEXT NOT NULL DEFAULT '',
                signal TEXT NOT NULL,
                action TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                status INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        self._migrate_schema()
        self._db.commit()

    def _migrate_schema(self) -> None:
        cols = {
            row["name"]
            for row in self._db.execute("PRAGMA table_info(members)").fetchall()
        }
        migrations = (
            ("exit_country", "ALTER TABLE members ADD COLUMN exit_country TEXT NOT NULL DEFAULT ''"),
            ("google_gl", "ALTER TABLE members ADD COLUMN google_gl TEXT NOT NULL DEFAULT ''"),
            ("google_clean", "ALTER TABLE members ADD COLUMN google_clean INTEGER NOT NULL DEFAULT -1"),
            ("geo_checked_at", "ALTER TABLE members ADD COLUMN geo_checked_at REAL NOT NULL DEFAULT 0"),
        )
        for col, stmt in migrations:
            if col not in cols:
                self._db.execute(stmt)

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def sync_candidates(self, results: list[ProbeResult]) -> None:
        now = time.time()
        seen_ids = {result.node.id for result in results}
        with self._lock, self._db:
            existing = self._db.execute(
                "SELECT node_id FROM members WHERE state!='degraded' OR ban_until<=?",
                (now,),
            ).fetchall()
            for row in existing:
                if row["node_id"] not in seen_ids:
                    self._db.execute(
                        "UPDATE members SET state='retired',"
                        "last_error='absent from latest successful probe' WHERE node_id=?",
                        (row["node_id"],),
                    )
            for result in results:
                node = result.node
                geo_cc = (result.geo.country_code.strip().upper()
                          if result.geo and result.geo.country_code else "")
                self._db.execute(
                    """INSERT INTO members (
                         node_id,name,type,server,port,params_json,source,exit_ip,exit_mode,
                         delay_ms,samples_json,state,last_seen,last_error,exit_country)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(node_id) DO UPDATE SET
                         name=excluded.name, type=excluded.type, server=excluded.server,
                         port=excluded.port, params_json=excluded.params_json,
                         source=excluded.source, exit_ip=excluded.exit_ip,
                         exit_mode=excluded.exit_mode, delay_ms=excluded.delay_ms,
                         samples_json=excluded.samples_json, last_seen=excluded.last_seen,
                         last_error='',
                         exit_country=CASE
                           WHEN excluded.exit_country!='' THEN excluded.exit_country
                           ELSE members.exit_country END,
                         -- Keep an existing ACTIVE slot active: reconcile() is what
                         -- decides what actually runs. Demoting here used to leave the
                         -- pool with zero active members whenever the listener reload
                         -- that follows failed (measured 2026-11-21: active 40 -> 0).
                         state=CASE
                           WHEN members.state='degraded' AND members.ban_until>?
                           THEN members.state
                           WHEN members.state='active' THEN 'active'
                           ELSE 'ready' END""",
                    (node.id, node.name, node.type, node.server, node.port,
                     json.dumps(node.params, ensure_ascii=False), node.source,
                     result.exit_ip, result.exit_mode.value, result.delay_ms,
                     json.dumps(result.samples), SlotState.READY.value, now, result.error,
                     geo_cc, now),
                )

    def list_members(self, *, include_banned: bool = True) -> list[StoredMember]:
        now = time.time()
        with self._lock, self._db:
            rows = self._db.execute(
                "SELECT * FROM members ORDER BY delay_ms ASC"
            ).fetchall()
            members: list[StoredMember] = []
            for row in rows:
                state = SlotState(row["state"])
                ban_until = row["ban_until"]
                if state is SlotState.DEGRADED and ban_until <= now:
                    state = SlotState.READY
                    ban_until = 0.0
                    self._db.execute(
                        "UPDATE members SET state='ready', ban_until=0, last_error='' "
                        "WHERE node_id=?",
                        (row["node_id"],),
                    )
                if not include_banned and state is SlotState.BANNED:
                    continue
                node = Node(
                    id=row["node_id"], name=row["name"], type=row["type"],
                    server=row["server"], port=row["port"],
                    params=json.loads(row["params_json"]), source=row["source"],
                )
                members.append(StoredMember(
                    node=node, exit_ip=row["exit_ip"],
                    exit_mode=ExitMode(row["exit_mode"]), delay_ms=row["delay_ms"],
                    samples=tuple(json.loads(row["samples_json"])), state=state,
                    ban_until=ban_until, ban_reason=row["ban_reason"],
                    port=row["slot_port"], last_seen=row["last_seen"],
                    exit_country=str(row["exit_country"] or ""),
                    google_gl=str(row["google_gl"] or ""),
                    google_clean=int(row["google_clean"]) if row["google_clean"] is not None else -1,
                    geo_checked_at=float(row["geo_checked_at"] or 0.0),
                ))
            return members

    def assign_ports(self, node_ids: list[str], base_port: int) -> dict[str, int]:
        """Keep port assignments stable; allocate unused ports without collision."""
        now = time.time()
        with self._lock, self._db:
            rows = self._db.execute(
                "SELECT node_id,slot_port FROM members WHERE slot_port IS NOT NULL"
            ).fetchall()
            assigned = {r["node_id"]: r["slot_port"] for r in rows}
            used = {int(p) for p in assigned.values()}
            for node_id in node_ids:
                if node_id in assigned:
                    continue
                port = base_port
                while port in used:
                    port += 1
                if port > 65535:
                    raise RuntimeError("no free localhost listener ports")
                assigned[node_id] = port
                used.add(port)
                self._db.execute("UPDATE members SET slot_port=? WHERE node_id=?", (port, node_id))
                self._db.execute("UPDATE members SET last_seen=? WHERE node_id=?", (now, node_id))
            return {node_id: int(assigned[node_id]) for node_id in node_ids}

    def release_unused_ports(self, active_ids: set[str]) -> None:
        with self._lock, self._db:
            rows = self._db.execute("SELECT node_id FROM members WHERE slot_port IS NOT NULL").fetchall()
            for row in rows:
                if row["node_id"] not in active_ids:
                    self._db.execute("UPDATE members SET slot_port=NULL WHERE node_id=?", (row["node_id"],))

    def snapshot_states(self) -> dict[str, tuple[str, int | None]]:
        """Capture every member's (state, port) so a failed refresh can be rolled back."""
        with self._lock:
            rows = self._db.execute(
                "SELECT node_id,state,slot_port FROM members"
            ).fetchall()
        return {row["node_id"]: (row["state"], row["slot_port"]) for row in rows}

    def restore_states(self, snapshot: dict[str, tuple[str, int | None]]) -> None:
        """Undo a failed refresh: put the captured states back.

        Members that only exist because of the failed probe are retired rather than
        deleted, so a later reconcile cannot promote nodes that never passed a probe.
        """
        with self._lock, self._db:
            rows = self._db.execute("SELECT node_id FROM members").fetchall()
            # Clear slot_port first inside this transaction so restoring swapped or
            # reassigned ports cannot collide with the UNIQUE constraint on slot_port.
            self._db.execute("UPDATE members SET slot_port=NULL WHERE slot_port IS NOT NULL")
            for row in rows:
                if row["node_id"] not in snapshot:
                    self._db.execute(
                        "UPDATE members SET state='retired', slot_port=NULL "
                        "WHERE node_id=? AND state!='retired'",
                        (row["node_id"],),
                    )
            for node_id, (state, port) in snapshot.items():
                self._db.execute(
                    "UPDATE members SET state=?, slot_port=? WHERE node_id=?",
                    (state, port, node_id),
                )

    def set_states(self, active_ids: set[str]) -> None:
        with self._lock, self._db:
            rows = self._db.execute(
                "SELECT node_id FROM members WHERE state='active'"
            ).fetchall()
            for row in rows:
                if row["node_id"] not in active_ids:
                    self._db.execute(
                        "UPDATE members SET state='ready' WHERE node_id=?",
                        (row["node_id"],),
                    )
            self._db.executemany(
                "UPDATE members SET state='active' WHERE node_id=? AND state NOT IN ('degraded','banned')",
                [(node_id,) for node_id in active_ids],
            )

    def active_slots(self) -> list[ActiveSlot]:
        """Fast in-memory cached snapshot of ACTIVE slots (zero SQL when unchanged).

        Uses `Connection.total_changes` so any write — even direct SQL on `_db` —
        invalidates the snapshot immediately without scanning `params_json`.
        """
        with self._lock:
            ver = self._db.total_changes
            if self._active_cache is not None and self._active_cache_ver == ver:
                return self._active_cache
            rows = self._db.execute(
                "SELECT node_id, name, exit_ip, slot_port, delay_ms, ban_until, "
                "exit_country, google_gl, google_clean, geo_checked_at FROM members "
                "WHERE state='active' AND slot_port IS NOT NULL ORDER BY delay_ms ASC"
            ).fetchall()
            slots = [
                ActiveSlot(
                    node_id=row["node_id"],
                    port=int(row["slot_port"]),
                    delay_ms=int(row["delay_ms"]),
                    ban_until=float(row["ban_until"]),
                    name=str(row["name"] or ""),
                    exit_ip=str(row["exit_ip"] or ""),
                    exit_country=str(row["exit_country"] or ""),
                    google_gl=str(row["google_gl"] or ""),
                    google_clean=int(row["google_clean"]) if row["google_clean"] is not None else -1,
                    geo_checked_at=float(row["geo_checked_at"] or 0.0),
                )
                for row in rows
            ]
            self._active_cache = slots
            self._active_cache_ver = ver
            return slots

    def update_geo_audit(
        self,
        node_id: str,
        *,
        exit_country: str = "",
        google_gl: str = "",
        google_clean: int = -1,
        checked_at: float | None = None,
    ) -> None:
        ts = float(checked_at if checked_at is not None else time.time())
        with self._lock, self._db:
            self._db.execute(
                "UPDATE members SET exit_country=?, google_gl=?, google_clean=?, geo_checked_at=? "
                "WHERE node_id=?",
                (
                    (exit_country or "").strip().upper(),
                    (google_gl or "").strip().upper(),
                    int(google_clean),
                    ts,
                    node_id,
                ),
            )

    def short_cool(self, node_id: str, *, until: float, reason: str,
                   status: int = 0, signal: str = "s4") -> None:
        """Global health cooldown: drop the slot until it recovers or is replaced.

        Penalizes `delay_ms` while cooled so a revived unverified node will not
        immediately displace healthy active slots before passing the next real probe.
        """
        with self._lock, self._db:
            self._db.execute(
                "UPDATE members SET state='degraded',ban_until=?,last_error=?,"
                "delay_ms=CASE WHEN delay_ms<5000 THEN delay_ms+5000 ELSE delay_ms END "
                "WHERE node_id=?",
                (until, reason, node_id),
            )
            self._db.execute(
                "INSERT INTO events(at,node_id,signal,action,reason,status) VALUES(?,?,?,?,?,?)",
                (time.time(), node_id, signal, "short_cool", reason, status),
            )

    def prune_events(self, *, retention_seconds: float = 7 * 86400) -> int:
        """Delete old event log rows so the SQLite DB does not grow unbounded."""
        cutoff = time.time() - max(60.0, retention_seconds)
        with self._lock, self._db:
            cur = self._db.execute("DELETE FROM events WHERE at<?", (cutoff,))
            return int(cur.rowcount)

    def event(self, node_id: str, exit_ip: str, signal: str, action: str,
              reason: str, status: int) -> None:
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO events(at,node_id,exit_ip,signal,action,reason,status) "
                "VALUES(?,?,?,?,?,?,?)",
                (time.time(), node_id, exit_ip, signal, action, reason, status),
            )

    def snapshot(self) -> dict:
        members = self.list_members()
        with self._lock:
            events = self._db.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
        return {
            "members": len(members),
            "active": sum(m.state is SlotState.ACTIVE for m in members),
            "ready": sum(m.state is SlotState.READY for m in members),
            "banned": sum(m.state is SlotState.BANNED for m in members),
            "degraded": sum(m.state is SlotState.DEGRADED for m in members),
            "events": events,
        }
