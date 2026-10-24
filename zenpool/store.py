"""SQLite persistence for proxy candidates, bans, and active slots."""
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
    ban_count: int
    success_count: int = 0
    last_success: float = 0.0
    last_ttft_ms: int = 0
    best_ttft_ms: int = 0

    @property
    def verified(self) -> bool:
        """A slot is verified once a business request through it returned 2xx."""
        return self.success_count > 0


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
                ban_count INTEGER NOT NULL DEFAULT 0,
                success_count INTEGER NOT NULL DEFAULT 0,
                last_success REAL NOT NULL DEFAULT 0,
                last_ttft_ms INTEGER NOT NULL DEFAULT 0,
                best_ttft_ms INTEGER NOT NULL DEFAULT 0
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
        columns = {row["name"] for row in self._db.execute("PRAGMA table_info(members)")}
        if "ban_count" not in columns:
            self._db.execute("ALTER TABLE members ADD COLUMN ban_count INTEGER NOT NULL DEFAULT 0")
        if "success_count" not in columns:
            self._db.execute("ALTER TABLE members ADD COLUMN success_count INTEGER NOT NULL DEFAULT 0")
        if "last_success" not in columns:
            self._db.execute("ALTER TABLE members ADD COLUMN last_success REAL NOT NULL DEFAULT 0")
        if "last_ttft_ms" not in columns:
            self._db.execute("ALTER TABLE members ADD COLUMN last_ttft_ms INTEGER NOT NULL DEFAULT 0")
        if "best_ttft_ms" not in columns:
            self._db.execute("ALTER TABLE members ADD COLUMN best_ttft_ms INTEGER NOT NULL DEFAULT 0")
        self._db.commit()
        self._migrate_legacy_quota()

    def _migrate_legacy_quota(self) -> None:
        """Convert old per-model 429 blocks into slot-level cooldowns, once."""
        with self._lock, self._db:
            tables = {row["name"] for row in self._db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )}
            if "slot_model_quota" in tables:
                now = time.time()
                rows = self._db.execute(
                    "SELECT node_id, MAX(until) AS until FROM slot_model_quota "
                    "WHERE until>? GROUP BY node_id",
                    (now,),
                ).fetchall()
                for row in rows:
                    self._db.execute(
                        "UPDATE members SET state='degraded',"
                        "ban_until=CASE WHEN ban_until>? THEN ban_until ELSE ? END,"
                        "last_error='quota: migrated from per-model block' "
                        "WHERE node_id=? AND state NOT IN ('banned','retired')",
                        (row["until"], row["until"], row["node_id"]),
                    )
                self._db.execute("DROP TABLE IF EXISTS slot_model_quota")
            self._db.execute("DROP TABLE IF EXISTS model_pauses")

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def sync_candidates(self, results: list[ProbeResult]) -> None:
        now = time.time()
        seen_ids = {result.node.id for result in results}
        with self._lock, self._db:
            existing = self._db.execute("SELECT node_id FROM members WHERE state!='banned'").fetchall()
            for row in existing:
                if row["node_id"] not in seen_ids:
                    self._db.execute(
                        "UPDATE members SET state='retired',last_error='absent from latest successful probe' WHERE node_id=?",
                        (row["node_id"],),
                    )
            for result in results:
                node = result.node
                self._db.execute(
                    """INSERT INTO members (
                         node_id,name,type,server,port,params_json,source,exit_ip,exit_mode,
                         delay_ms,samples_json,state,last_seen,last_error)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(node_id) DO UPDATE SET
                         name=excluded.name, type=excluded.type, server=excluded.server,
                         port=excluded.port, params_json=excluded.params_json,
                         source=excluded.source, exit_ip=excluded.exit_ip,
                         exit_mode=excluded.exit_mode, delay_ms=excluded.delay_ms,
                         samples_json=excluded.samples_json, last_seen=excluded.last_seen,
                         last_error=CASE
                           WHEN members.state='degraded' AND members.ban_until>?
                                AND members.last_error LIKE 'quota:%'
                           THEN members.last_error ELSE '' END,
                         state=CASE
                           WHEN members.state='banned' AND members.ban_until>?
                           THEN members.state
                           WHEN members.state='degraded' AND members.ban_until>?
                                AND members.last_error LIKE 'quota:%'
                           THEN members.state
                           ELSE 'ready' END""",
                    (node.id, node.name, node.type, node.server, node.port,
                     json.dumps(node.params, ensure_ascii=False), node.source,
                     result.exit_ip, result.exit_mode.value, result.delay_ms,
                     json.dumps(result.samples), SlotState.READY.value, now, result.error,
                     now, now, now),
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
                if state is SlotState.DEGRADED and row["ban_until"] <= now:
                    state = SlotState.READY
                    self._db.execute(
                        "UPDATE members SET state='ready', ban_until=0, last_error='' WHERE node_id=?",
                        (row["node_id"],),
                    )
                elif state is SlotState.BANNED and row["ban_until"] <= now:
                    # Long bans require a successful fresh probe before re-entry.
                    pass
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
                    ban_until=row["ban_until"], ban_reason=row["ban_reason"],
                    port=row["slot_port"], last_seen=row["last_seen"],
                    ban_count=row["ban_count"],
                    success_count=row["success_count"], last_success=row["last_success"],
                    last_ttft_ms=row["last_ttft_ms"], best_ttft_ms=row["best_ttft_ms"],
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

    def set_states(self, active_ids: set[str]) -> None:
        with self._lock, self._db:
            rows = self._db.execute(
                "SELECT node_id FROM members WHERE state IN ('active','banned') AND ban_until>0 AND ban_until<=?",
                (time.time(),),
            ).fetchall()
            for row in rows:
                self._db.execute(
                    "UPDATE members SET state='candidate',ban_until=0,ban_reason='probe required after ban' WHERE node_id=?",
                    (row["node_id"],),
                )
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
                "UPDATE members SET state='active' WHERE node_id=? AND state!='banned'",
                [(node_id,) for node_id in active_ids],
            )

    def recent_bans(self, since: float) -> int:
        with self._lock:
            row = self._db.execute(
                "SELECT count(*) AS n FROM events WHERE action='kick_slot' AND at>=?",
                (since,),
            ).fetchone()
        return int(row["n"])

    def active_slots_for_ip(self, exit_ip: str) -> int:
        if not exit_ip:
            return 1
        with self._lock:
            row = self._db.execute(
                "SELECT count(*) AS n FROM members WHERE exit_ip=? AND state='active'",
                (exit_ip,),
            ).fetchone()
        return max(int(row["n"]), 1)

    def ban(self, node_id: str, exit_ip: str, *, until: float, reason: str,
            ban_shared_ip: bool = True) -> list[str]:
        now = time.time()
        affected: list[str] = []
        with self._lock, self._db:
            if ban_shared_ip and exit_ip:
                rows = self._db.execute("SELECT node_id FROM members WHERE exit_ip=?", (exit_ip,)).fetchall()
                affected = [row["node_id"] for row in rows]
            else:
                affected = [node_id]
            if node_id and node_id not in affected:
                affected.append(node_id)
            self._db.executemany(
                "UPDATE members SET state='banned',ban_until=?,ban_reason=?,last_error=?,ban_count=ban_count+1 WHERE node_id=?",
                [(until, reason, reason, member_id) for member_id in affected],
            )
            self._db.execute(
                "INSERT INTO events(at,node_id,exit_ip,signal,action,reason) VALUES(?,?,?,?,?,?)",
                (now, node_id, exit_ip, "s1", "kick_slot", reason),
            )
        return affected

    def record_success(self, node_id: str, ttft_ms: int = 0) -> None:
        with self._lock, self._db:
            self._db.execute(
                "UPDATE members SET success_count=success_count+1,last_success=?,"
                "last_ttft_ms=?,best_ttft_ms=CASE "
                "WHEN ?<=0 THEN best_ttft_ms "
                "WHEN best_ttft_ms=0 OR ?<best_ttft_ms THEN ? ELSE best_ttft_ms END "
                "WHERE node_id=?",
                (time.time(), ttft_ms, ttft_ms, ttft_ms, ttft_ms, node_id),
            )

    def short_cool(self, node_id: str, *, until: float, reason: str,
                   status: int = 0, signal: str = "s4") -> None:
        with self._lock, self._db:
            self._db.execute(
                "UPDATE members SET state='degraded',ban_until=?,last_error=? WHERE node_id=? AND state!='banned'",
                (until, reason, node_id),
            )
            self._db.execute(
                "INSERT INTO events(at,node_id,signal,action,reason,status) VALUES(?,?,?,?,?,?)",
                (time.time(), node_id, signal, "short_cool", reason, status),
            )

    def quota_cool(self, node_id: str, *, until: float, reason: str,
                   status: int = 429) -> None:
        """Cool the whole slot after a 429; quota is scoped to its egress IP."""
        reason = "quota: " + reason
        with self._lock, self._db:
            self._db.execute(
                "UPDATE members SET state='degraded',"
                "ban_until=CASE WHEN ban_until>? THEN ban_until ELSE ? END,"
                "last_error=? WHERE node_id=? AND state NOT IN ('banned','retired')",
                (until, until, reason, node_id),
            )
            self._db.execute(
                "INSERT INTO events(at,node_id,signal,action,reason,status) VALUES(?,?,?,?,?,?)",
                (time.time(), node_id, "s3", "quota_cool", reason, status),
            )

    def event(self, node_id: str, exit_ip: str, signal: str, action: str,
              reason: str, status: int) -> None:
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO events(at,node_id,exit_ip,signal,action,reason,status) VALUES(?,?,?,?,?,?,?)",
                (time.time(), node_id, exit_ip, signal, action, reason, status),
            )

    def snapshot(self) -> dict:
        members = self.list_members()
        now = time.time()
        with self._lock:
            events = self._db.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
            quota_blocked = self._db.execute(
                "SELECT count(*) AS n FROM members WHERE state='degraded' "
                "AND ban_until>? AND last_error LIKE 'quota:%'",
                (now,),
            ).fetchone()["n"]
        return {
            "members": len(members),
            "active": sum(m.state is SlotState.ACTIVE for m in members),
            "ready": sum(m.state is SlotState.READY for m in members),
            "banned": sum(m.state is SlotState.BANNED for m in members),
            "degraded": sum(m.state is SlotState.DEGRADED for m in members),
            "quota_blocked": int(quota_blocked),
            "events": events,
        }
