"""Multi-tenant leases and per-project target reputation.

The shared pool owns nodes and slots.  Each project gets an independent view:
a slot that project A burned for its target is still leaseable by project B.
Project reports carry an explicit action; the pool never guesses another
project's target semantics.
"""
from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

import requests

from .mihomo import port_open
from .model import SlotState
from .store import PoolStore, StoredMember

__all__ = [
    "TenantStore",
    "LeaseManager",
    "LeaseError",
    "HealthMonitor",
    "Project",
    "Target",
    "Lease",
    "SlotStateRecord",
    "DEFAULT_LEASE_TTL",
    "DEFAULT_BAN_TTL",
    "MAX_LEASE_TTL",
    "MAX_BAN_TTL",
    "DEFAULT_MAX_SLOTS",
    "DEFAULT_MAX_LEASES",
    "DEFAULT_MAX_LEASES_PER_SLOT",
]

DEFAULT_LEASE_TTL = 300
DEFAULT_BAN_TTL = 3600
MAX_LEASE_TTL = 7 * 86400
MAX_BAN_TTL = 7 * 86400
DEFAULT_MAX_SLOTS = 10
DEFAULT_MAX_LEASES = 100
DEFAULT_MAX_LEASES_PER_SLOT = 50

_TARGET_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_BLOCKING_STATES = ("ban", "cooldown", "quota")


def _key_hash(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="seconds")


@dataclass(frozen=True)
class Project:
    id: str
    name: str
    key_hash: str
    max_slots: int
    max_leases: int
    lease_ttl_seconds: int
    ban_ttl_seconds: int
    auto_rotate: bool
    created_at: float


@dataclass(frozen=True)
class Target:
    project_id: str
    id: str
    name: str
    config: dict


@dataclass(frozen=True)
class Lease:
    id: str
    project_id: str
    target_id: str
    session: str
    node_id: str
    slot_port: int
    state: str
    created_at: float
    expires_at: float
    last_seen: float


@dataclass(frozen=True)
class SlotStateRecord:
    project_id: str
    target_id: str
    node_id: str
    state: str
    until: float
    reason: str
    success_count: int
    failure_count: int
    last_latency_ms: int
    updated_at: float


class LeaseError(Exception):
    """An API error with an HTTP status, stable code, and optional Retry-After."""

    def __init__(self, status: int, code: str, message: str,
                 retry_after: float | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after


class TenantStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS projects (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                key_hash TEXT NOT NULL UNIQUE,
                max_slots INTEGER NOT NULL DEFAULT 10,
                max_leases INTEGER NOT NULL DEFAULT 100,
                lease_ttl_seconds INTEGER NOT NULL DEFAULT 300,
                ban_ttl_seconds INTEGER NOT NULL DEFAULT 3600,
                auto_rotate INTEGER NOT NULL DEFAULT 1,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS targets (
                project_id TEXT NOT NULL,
                id TEXT NOT NULL,
                name TEXT NOT NULL,
                config_json TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY (project_id, id)
            );
            CREATE TABLE IF NOT EXISTS leases (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                target_id TEXT NOT NULL,
                session TEXT NOT NULL,
                node_id TEXT NOT NULL,
                slot_port INTEGER NOT NULL,
                state TEXT NOT NULL,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                last_seen REAL NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS leases_active_session
                ON leases(project_id, target_id, session) WHERE state='active';
            CREATE INDEX IF NOT EXISTS leases_slot ON leases(slot_port, state);
            CREATE INDEX IF NOT EXISTS leases_project ON leases(project_id, state);
            CREATE TABLE IF NOT EXISTS project_target_slot_state (
                project_id TEXT NOT NULL,
                target_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                state TEXT NOT NULL,
                until REAL NOT NULL DEFAULT 0,
                reason TEXT NOT NULL DEFAULT '',
                success_count INTEGER NOT NULL DEFAULT 0,
                failure_count INTEGER NOT NULL DEFAULT 0,
                last_latency_ms INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL,
                PRIMARY KEY (project_id, target_id, node_id)
            );
            CREATE INDEX IF NOT EXISTS project_slot_state_lookup
                ON project_target_slot_state(project_id, target_id, until);
            CREATE TABLE IF NOT EXISTS tenant_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                at REAL NOT NULL,
                project_id TEXT NOT NULL DEFAULT '',
                target_id TEXT NOT NULL DEFAULT '',
                node_id TEXT NOT NULL DEFAULT '',
                slot_port INTEGER NOT NULL DEFAULT 0,
                action TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                status INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        self._db.commit()
        self._lease_cache_ver: int = -1
        self._active_lease_cache: dict[str, tuple[int, str, float, str, str]] = {}
        self._session_lease_cache: dict[tuple[str, str, str], tuple[str, int, str, float]] = {}
        self._blocked_cache: dict[tuple[str, str, str], float] = {}
        self._key_cache: dict[str, Project] = {}
        self._targets_cache: dict[str, list[str]] = {}

    def close(self) -> None:
        with self._lock:
            self._db.close()

    # -- projects / targets -------------------------------------------------

    @staticmethod
    def _project(row: sqlite3.Row) -> Project:
        return Project(
            id=row["id"], name=row["name"], key_hash=row["key_hash"],
            max_slots=int(row["max_slots"]), max_leases=int(row["max_leases"]),
            lease_ttl_seconds=int(row["lease_ttl_seconds"]),
            ban_ttl_seconds=int(row["ban_ttl_seconds"]),
            auto_rotate=bool(row["auto_rotate"]), created_at=float(row["created_at"]),
        )

    @staticmethod
    def _target(row: sqlite3.Row) -> Target:
        return Target(project_id=row["project_id"], id=row["id"], name=row["name"],
                      config=json.loads(row["config_json"] or "{}"))

    @staticmethod
    def _lease(row: sqlite3.Row) -> Lease:
        return Lease(
            id=row["id"], project_id=row["project_id"], target_id=row["target_id"],
            session=row["session"], node_id=row["node_id"], slot_port=int(row["slot_port"]),
            state=row["state"], created_at=float(row["created_at"]),
            expires_at=float(row["expires_at"]), last_seen=float(row["last_seen"]),
        )

    @staticmethod
    def _state(row: sqlite3.Row) -> SlotStateRecord:
        return SlotStateRecord(
            project_id=row["project_id"], target_id=row["target_id"],
            node_id=row["node_id"], state=row["state"], until=float(row["until"]),
            reason=row["reason"], success_count=int(row["success_count"]),
            failure_count=int(row["failure_count"]),
            last_latency_ms=int(row["last_latency_ms"]), updated_at=float(row["updated_at"]),
        )

    def ensure_project(self, project_id: str, name: str, key: str, *,
                       max_slots: int = DEFAULT_MAX_SLOTS,
                       max_leases: int = DEFAULT_MAX_LEASES,
                       lease_ttl_seconds: int = DEFAULT_LEASE_TTL,
                       ban_ttl_seconds: int = DEFAULT_BAN_TTL,
                       auto_rotate: bool = True,
                       sync_key: bool = False) -> Project:
        """Create a fixed-id project once."""
        existing = self.get_project(project_id)
        if existing is not None:
            if sync_key and existing.key_hash != _key_hash(key):
                self.set_key(project_id, key)
                existing = self.get_project(project_id)
            return existing
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO projects(id,name,key_hash,max_slots,max_leases,"
                "lease_ttl_seconds,ban_ttl_seconds,auto_rotate,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (project_id, name, _key_hash(key), max_slots, max_leases,
                 max(1, min(lease_ttl_seconds, MAX_LEASE_TTL)),
                 max(1, min(ban_ttl_seconds, MAX_BAN_TTL)),
                 1 if auto_rotate else 0, time.time()),
            )
            row = self._db.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        return self._project(row)

    def create_project(
        self, name: str, *, key: str | None = None,
        max_slots: int = DEFAULT_MAX_SLOTS, max_leases: int = DEFAULT_MAX_LEASES,
        lease_ttl_seconds: int = DEFAULT_LEASE_TTL,
        ban_ttl_seconds: int = DEFAULT_BAN_TTL,
        auto_rotate: bool = True,
    ) -> tuple[Project, str]:
        name = name.strip()
        if not name:
            raise ValueError("project name is required")
        if max_slots < 0 or max_leases < 0:
            raise ValueError("project limits must be >= 0")
        key = key or secrets.token_urlsafe(32)
        project_id = "prj_" + secrets.token_hex(6)
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO projects(id,name,key_hash,max_slots,max_leases,"
                "lease_ttl_seconds,ban_ttl_seconds,auto_rotate,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (project_id, name, _key_hash(key), max_slots, max_leases,
                 max(1, min(lease_ttl_seconds, MAX_LEASE_TTL)),
                 max(1, min(ban_ttl_seconds, MAX_BAN_TTL)),
                 1 if auto_rotate else 0, time.time()),
            )
            row = self._db.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        return self._project(row), key

    def create_target(self, project_id: str, target_id: str, *,
                      name: str | None = None, config: dict | None = None) -> Target:
        target_id = target_id.strip()
        if not _TARGET_RE.match(target_id):
            raise ValueError("target id must match [A-Za-z0-9._-]{1,64}")
        with self._lock, self._db:
            if self._db.execute("SELECT 1 FROM projects WHERE id=?", (project_id,)).fetchone() is None:
                raise KeyError(f"unknown project {project_id}")
            self._db.execute(
                "INSERT INTO targets(project_id,id,name,config_json) VALUES(?,?,?,?) "
                "ON CONFLICT(project_id,id) DO UPDATE SET name=excluded.name,"
                "config_json=excluded.config_json",
                (project_id, target_id, (name or target_id).strip(),
                 json.dumps(config or {}, ensure_ascii=False)),
            )
            row = self._db.execute(
                "SELECT * FROM targets WHERE project_id=? AND id=?", (project_id, target_id)
            ).fetchone()
        return self._target(row)

    def get_project(self, project_id: str) -> Project | None:
        with self._lock:
            row = self._db.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        return self._project(row) if row else None

    def authenticate(self, key: str) -> Project | None:
        if not key:
            return None
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM projects WHERE key_hash=?", (_key_hash(key),)
            ).fetchone()
        return self._project(row) if row else None

    def set_key(self, project_id: str, key: str) -> None:
        with self._lock, self._db:
            cur = self._db.execute(
                "UPDATE projects SET key_hash=? WHERE id=?", (_key_hash(key), project_id)
            )
            if cur.rowcount == 0:
                raise KeyError(f"unknown project {project_id}")

    def rotate_key(self, project_id: str) -> str:
        key = secrets.token_urlsafe(32)
        with self._lock, self._db:
            cur = self._db.execute(
                "UPDATE projects SET key_hash=? WHERE id=?", (_key_hash(key), project_id)
            )
            if cur.rowcount == 0:
                raise KeyError(f"unknown project {project_id}")
        return key

    def get_target(self, project_id: str, target_id: str) -> Target | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM targets WHERE project_id=? AND id=?", (project_id, target_id)
            ).fetchone()
        return self._target(row) if row else None

    def list_projects(self) -> list[Project]:
        with self._lock:
            rows = self._db.execute("SELECT * FROM projects ORDER BY name").fetchall()
        return [self._project(row) for row in rows]

    def list_targets(self, project_id: str) -> list[Target]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM targets WHERE project_id=? ORDER BY id", (project_id,)
            ).fetchall()
        return [self._target(row) for row in rows]

    # -- lease lifecycle ----------------------------------------------------

    def cleanup(self, now: float | None = None) -> None:
        now = now or time.time()
        with self._lock, self._db:
            self._db.execute(
                "UPDATE leases SET state='expired' WHERE state='active' AND expires_at<=?",
                (now,),
            )

    def active_lease(self, project_id: str, target_id: str, session: str) -> Lease | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM leases WHERE project_id=? AND target_id=? AND session=? "
                "AND state='active' ORDER BY created_at DESC LIMIT 1",
                (project_id, target_id, session),
            ).fetchone()
        return self._lease(row) if row else None

    def get_lease(self, lease_id: str) -> Lease | None:
        with self._lock:
            row = self._db.execute("SELECT * FROM leases WHERE id=?", (lease_id,)).fetchone()
        return self._lease(row) if row else None

    def create_lease(self, project_id: str, target_id: str, session: str,
                     node_id: str, slot_port: int, expires_at: float) -> Lease:
        lease_id = "ls_" + secrets.token_hex(12)
        now = time.time()
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO leases(id,project_id,target_id,session,node_id,slot_port,"
                "state,created_at,expires_at,last_seen) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (lease_id, project_id, target_id, session, node_id, slot_port,
                 "active", now, expires_at, now),
            )
            row = self._db.execute("SELECT * FROM leases WHERE id=?", (lease_id,)).fetchone()
        return self._lease(row)

    def extend_lease(self, lease_id: str, expires_at: float) -> Lease | None:
        now = time.time()
        with self._lock, self._db:
            self._db.execute(
                "UPDATE leases SET expires_at=?,last_seen=? WHERE id=? AND state='active'",
                (expires_at, now, lease_id),
            )
            row = self._db.execute("SELECT * FROM leases WHERE id=?", (lease_id,)).fetchone()
        return self._lease(row) if row else None

    def revoke_lease(self, lease_id: str, state: str = "revoked") -> bool:
        with self._lock, self._db:
            cur = self._db.execute(
                "UPDATE leases SET state=? WHERE id=? AND state='active'", (state, lease_id)
            )
            return cur.rowcount > 0

    def active_leases(self, project_id: str, target_id: str) -> list[Lease]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM leases WHERE project_id=? AND target_id=? AND state='active'",
                (project_id, target_id),
            ).fetchall()
        return [self._lease(row) for row in rows]

    def active_leases_for_node(self, project_id: str, target_id: str,
                               node_id: str) -> list[Lease]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM leases WHERE project_id=? AND target_id=? AND node_id=? "
                "AND state='active' ORDER BY created_at",
                (project_id, target_id, node_id),
            ).fetchall()
        return [self._lease(row) for row in rows]

    def revoke_node_leases(self, node_id: str, reason: str) -> int:
        with self._lock, self._db:
            rows = self._db.execute(
                "SELECT * FROM leases WHERE node_id=? AND state='active'", (node_id,)
            ).fetchall()
            for row in rows:
                self._db.execute("UPDATE leases SET state='revoked' WHERE id=?", (row["id"],))
                self._db.execute(
                    "INSERT INTO tenant_events(at,project_id,target_id,node_id,slot_port,"
                    "action,reason) VALUES(?,?,?,?,?,?,?)",
                    (time.time(), row["project_id"], row["target_id"], node_id,
                     row["slot_port"], "revoke", reason),
                )
            return len(rows)

    def slot_lease_counts(self) -> dict[int, int]:
        with self._lock:
            rows = self._db.execute(
                "SELECT slot_port,COUNT(*) AS n FROM leases WHERE state='active' "
                "GROUP BY slot_port"
            ).fetchall()
        return {int(row["slot_port"]): int(row["n"]) for row in rows}

    def project_lease_count(self, project_id: str) -> int:
        with self._lock:
            row = self._db.execute(
                "SELECT COUNT(*) AS n FROM leases WHERE project_id=? AND state='active'",
                (project_id,),
            ).fetchone()
        return int(row["n"])

    def project_nodes(self, project_id: str) -> set[str]:
        with self._lock:
            rows = self._db.execute(
                "SELECT DISTINCT node_id FROM leases WHERE project_id=? AND state='active'",
                (project_id,),
            ).fetchall()
        return {row["node_id"] for row in rows}

    # -- project x target x slot reputation --------------------------------

    def state(self, project_id: str, target_id: str, node_id: str) -> SlotStateRecord | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM project_target_slot_state WHERE project_id=? AND target_id=? "
                "AND node_id=?", (project_id, target_id, node_id),
            ).fetchone()
        return self._state(row) if row else None

    def states(self, project_id: str, target_id: str) -> dict[str, SlotStateRecord]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM project_target_slot_state WHERE project_id=? AND target_id=?",
                (project_id, target_id),
            ).fetchall()
        return {row["node_id"]: self._state(row) for row in rows}

    def set_state(self, project_id: str, target_id: str, node_id: str, state: str,
                  until: float, reason: str) -> None:
        now = time.time()
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO project_target_slot_state(project_id,target_id,node_id,state,"
                "until,reason,success_count,failure_count,last_latency_ms,updated_at) "
                "VALUES(?,?,?,?,?,?,0,1,0,?) "
                "ON CONFLICT(project_id,target_id,node_id) DO UPDATE SET "
                "state=excluded.state,"
                "until=CASE WHEN project_target_slot_state.until>excluded.until "
                "THEN project_target_slot_state.until ELSE excluded.until END,"
                "reason=excluded.reason,"
                "failure_count=project_target_slot_state.failure_count+1,"
                "updated_at=excluded.updated_at",
                (project_id, target_id, node_id, state, until, reason, now),
            )

    def record_ok(self, project_id: str, target_id: str, node_id: str,
                  latency_ms: int = 0) -> None:
        now = time.time()
        with self._lock, self._db:
            row = self._db.execute(
                "SELECT state,until FROM project_target_slot_state "
                "WHERE project_id=? AND target_id=? AND node_id=?",
                (project_id, target_id, node_id),
            ).fetchone()
            blocked = row is not None and row["state"] in _BLOCKING_STATES and row["until"] > now
            if blocked:
                self._db.execute(
                    "UPDATE project_target_slot_state SET success_count=success_count+1,"
                    "last_latency_ms=CASE WHEN ?>0 THEN ? ELSE last_latency_ms END,"
                    "updated_at=? WHERE project_id=? AND target_id=? AND node_id=?",
                    (latency_ms, latency_ms, now, project_id, target_id, node_id),
                )
            else:
                self._db.execute(
                    "INSERT INTO project_target_slot_state(project_id,target_id,node_id,state,"
                    "until,reason,success_count,failure_count,last_latency_ms,updated_at) "
                    "VALUES(?,?,?,'ok',0,'',1,0,?,?) "
                    "ON CONFLICT(project_id,target_id,node_id) DO UPDATE SET "
                    "state='ok',until=0,success_count=success_count+1,"
                    "last_latency_ms=CASE WHEN ?>0 THEN ? ELSE last_latency_ms END,"
                    "updated_at=?",
                    (project_id, target_id, node_id, max(0, latency_ms), now,
                     latency_ms, latency_ms, now),
                )

    def state_counts(self, project_id: str, target_id: str) -> dict[str, int]:
        now = time.time()
        with self._lock:
            rows = self._db.execute(
                "SELECT state,until,COUNT(*) AS n FROM project_target_slot_state "
                "WHERE project_id=? AND target_id=? GROUP BY state,until",
                (project_id, target_id),
            ).fetchall()
        counts: dict[str, int] = {}
        for row in rows:
            effective = "ok" if row["state"] == "ok" or row["until"] <= now else row["state"]
            counts[effective] = counts.get(effective, 0) + int(row["n"])
        return counts

    def event(self, project_id: str, target_id: str, node_id: str, slot_port: int,
              action: str, reason: str, status: int = 0) -> None:
        with self._lock, self._db:
            self._db.execute(
                "INSERT INTO tenant_events(at,project_id,target_id,node_id,slot_port,"
                "action,reason,status) VALUES(?,?,?,?,?,?,?,?)",
                (time.time(), project_id, target_id, node_id, slot_port, action, reason, status),
            )

    def _refresh_lease_cache_locked(self) -> None:
        ver = self._db.total_changes
        if self._lease_cache_ver == ver:
            return
        lease_rows = self._db.execute(
            "SELECT id, slot_port, node_id, expires_at, project_id, target_id, session "
            "FROM leases WHERE state='active'"
        ).fetchall()
        self._active_lease_cache = {}
        self._session_lease_cache = {}
        for row in lease_rows:
            slot_port = int(row["slot_port"])
            node_id = row["node_id"]
            expires_at = float(row["expires_at"])
            project_id = row["project_id"]
            target_id = row["target_id"]
            self._active_lease_cache[row["id"]] = (
                slot_port, node_id, expires_at, project_id, target_id,
            )
            self._session_lease_cache[(project_id, target_id, row["session"])] = (
                row["id"], slot_port, node_id, expires_at,
            )
        state_rows = self._db.execute(
            "SELECT project_id, target_id, node_id, until FROM project_target_slot_state "
            "WHERE state IN ('ban','cooldown','quota') AND until>0"
        ).fetchall()
        self._blocked_cache = {
            (row["project_id"], row["target_id"], row["node_id"]): float(row["until"])
            for row in state_rows
        }
        project_rows = self._db.execute("SELECT * FROM projects").fetchall()
        self._key_cache = {row["key_hash"]: self._project(row) for row in project_rows}
        target_rows = self._db.execute(
            "SELECT project_id, id FROM targets ORDER BY id"
        ).fetchall()
        targets_map: dict[str, list[str]] = {}
        for row in target_rows:
            targets_map.setdefault(row["project_id"], []).append(row["id"])
        self._targets_cache = targets_map
        self._lease_cache_ver = ver

    def cached_authenticate(self, key: str) -> Project | None:
        if not key:
            return None
        key_hash = _key_hash(key)
        with self._lock:
            self._refresh_lease_cache_locked()
            return self._key_cache.get(key_hash)

    def cached_target_ids(self, project_id: str) -> list[str]:
        with self._lock:
            self._refresh_lease_cache_locked()
            return list(self._targets_cache.get(project_id, ()))

    def cached_session_lease(
        self,
        project_id: str,
        target_id: str,
        session: str,
        now: float | None = None,
    ) -> tuple[str, int, str, float] | None:
        """Fast in-memory lookup of an active, unblocked session lease."""
        now = time.time() if now is None else now
        with self._lock:
            self._refresh_lease_cache_locked()
            entry = self._session_lease_cache.get((project_id, target_id, session))
            if entry is None:
                return None
            lease_id, slot_port, node_id, expires_at = entry
            if expires_at <= now:
                return None
            blocked_until = self._blocked_cache.get((project_id, target_id, node_id), 0.0)
            if blocked_until > now:
                return None
            return lease_id, slot_port, node_id, expires_at

    def resolve_active_lease(self, lease_id: str, now: float | None = None) -> tuple[int, str] | None:
        """Fast in-memory lookup for the proxy data plane (zero SQL when unchanged)."""
        now = time.time() if now is None else now
        with self._lock:
            self._refresh_lease_cache_locked()
            entry = self._active_lease_cache.get(lease_id)
            if entry is None:
                return None
            slot_port, node_id, expires_at, project_id, target_id = entry
            if expires_at <= now:
                return None
            blocked_until = self._blocked_cache.get((project_id, target_id, node_id), 0.0)
            if blocked_until > now:
                return None
            return slot_port, node_id

    def reconcile_active_nodes(self, active_node_ids: set[str],
                               reason: str = "startup_reconcile") -> int:
        """Revoke active leases whose node is no longer ACTIVE in the global pool."""
        now = time.time()
        with self._lock, self._db:
            rows = self._db.execute(
                "SELECT id, project_id, target_id, node_id, slot_port "
                "FROM leases WHERE state='active'"
            ).fetchall()
            revoked = 0
            for row in rows:
                if row["node_id"] not in active_node_ids:
                    self._db.execute(
                        "UPDATE leases SET state='revoked' WHERE id=? AND state='active'",
                        (row["id"],),
                    )
                    self._db.execute(
                        "INSERT INTO tenant_events(at,project_id,target_id,node_id,slot_port,"
                        "action,reason) VALUES(?,?,?,?,?,?,?)",
                        (now, row["project_id"], row["target_id"], row["node_id"],
                         row["slot_port"], "revoke", reason),
                    )
                    revoked += 1
            return revoked

    def prune_history(self, *, retention_seconds: float = 7 * 86400) -> dict[str, int]:
        """Remove expired/revoked leases and old tenant events beyond the retention window."""
        now = time.time()
        cutoff = now - max(60.0, retention_seconds)
        with self._lock, self._db:
            self._db.execute(
                "UPDATE leases SET state='expired' WHERE state='active' AND expires_at<=?",
                (now,),
            )
            cur_leases = self._db.execute(
                "DELETE FROM leases WHERE state!='active' AND last_seen<? AND expires_at<?",
                (cutoff, cutoff),
            )
            cur_events = self._db.execute(
                "DELETE FROM tenant_events WHERE at<?",
                (cutoff,),
            )
            return {"leases": int(cur_leases.rowcount), "events": int(cur_events.rowcount)}

    def total_active_leases(self) -> int:
        with self._lock:
            row = self._db.execute(
                "SELECT COUNT(*) AS n FROM leases WHERE state='active'"
            ).fetchone()
        return int(row["n"])


class LeaseManager:
    def __init__(self, tenants: TenantStore, pool: PoolStore, *,
                 gateway_host: str = "127.0.0.1",
                 gateway_port: int = 8080, gateway_password: str = "",
                 max_leases_per_slot: int = DEFAULT_MAX_LEASES_PER_SLOT,
                 require_lease: bool = False,
                 log=None) -> None:
        self.tenants = tenants
        self.pool = pool
        self.gateway_host = (gateway_host or "127.0.0.1").strip()
        self.gateway_port = gateway_port
        self.gateway_password = gateway_password
        self.max_leases_per_slot = max(1, max_leases_per_slot)
        self.require_lease = require_lease
        self.log = log or (lambda _message: None)
        self._lock = threading.RLock()

    def authenticate(self, key: str) -> Project | None:
        return self.tenants.authenticate(key)

    def lease(self, project: Project, target_id: str, session: str,
              ttl_seconds: int | None = None) -> dict:
        with self._lock:
            target = self.tenants.get_target(project.id, target_id)
            if target is None:
                raise LeaseError(404, "unknown_target", f"unknown target {target_id}")
            session = (session or "").strip()
            if not session or len(session) > 256:
                raise LeaseError(400, "invalid_session", "session must be 1..256 characters")
            ttl = self._lease_ttl(project, ttl_seconds)
            now = time.time()
            self.tenants.cleanup(now)

            existing = self.tenants.active_lease(project.id, target.id, session)
            if existing is not None:
                member = self._member_by_node(existing.node_id)
                if (member is not None and member.port == existing.slot_port
                        and member.state is SlotState.ACTIVE
                        and not self._blocked(project.id, target.id, member.node.id, now)):
                    updated = self.tenants.extend_lease(existing.id, now + ttl)
                    return self._lease_json(updated or existing, member, reused=True)
                self.tenants.revoke_lease(existing.id, "replaced")

            member = self._select(project, target, now, exclude=set())
            lease = self.tenants.create_lease(project.id, target.id, session,
                                             member.node.id, member.port, now + ttl)
            self.tenants.event(project.id, target.id, member.node.id, member.port,
                               "lease", "created", 0)
            return self._lease_json(lease, member, reused=False)

    def report(self, project: Project, lease_id: str, payload: Mapping[str, Any]) -> dict:
        with self._lock:
            lease = self.tenants.get_lease(lease_id)
            if lease is None or lease.project_id != project.id:
                raise LeaseError(404, "lease_not_found", "unknown lease")
            now = time.time()
            if lease.state != "active":
                raise LeaseError(410, "lease_revoked", f"lease is {lease.state}")
            if lease.expires_at <= now:
                self.tenants.cleanup(now)
                raise LeaseError(410, "lease_expired", "lease expired")

            action = str(payload.get("action") or "").strip().lower()
            if action == "ok":
                member = self._member_by_node(lease.node_id)
                if (member is None or member.state is not SlotState.ACTIVE
                        or member.port != lease.slot_port):
                    self.tenants.revoke_lease(lease.id, "slot_unavailable")
                    raise LeaseError(410, "lease_revoked", "lease slot is no longer active")
                self.tenants.record_ok(project.id, lease.target_id, lease.node_id,
                                       self._latency(payload))
                updated = self.tenants.extend_lease(
                    lease.id, now + self._lease_ttl(project, payload.get("ttl_seconds")))
                return {"action": "ok", "lease": self._lease_json(updated or lease, member, True)}
            if action == "ignore":
                self.tenants.extend_lease(
                    lease.id, now + self._lease_ttl(project, payload.get("ttl_seconds")))
                self.tenants.event(project.id, lease.target_id, lease.node_id, lease.slot_port,
                                   "ignore", self._reason(payload), self._status(payload))
                return {"action": "ignore", "lease_id": lease.id}
            if action == "rotate":
                return self._rotate(project, lease, payload)
            if action in _BLOCKING_STATES:
                return self._block(project, lease, action, payload)
            raise LeaseError(400, "invalid_action",
                             "action must be ok, ignore, rotate, cooldown, ban, or quota")

    def rotate(self, project: Project, lease_id: str,
               ttl_seconds: int | None = None) -> dict:
        with self._lock:
            lease = self.tenants.get_lease(lease_id)
            if lease is None or lease.project_id != project.id:
                raise LeaseError(404, "lease_not_found", "unknown lease")
            now = time.time()
            if lease.state != "active":
                raise LeaseError(410, "lease_revoked", f"lease is {lease.state}")
            if lease.expires_at <= now:
                self.tenants.cleanup(now)
                raise LeaseError(410, "lease_expired", "lease expired")
            return self._rotate(project, lease, {"ttl_seconds": ttl_seconds})

    def release(self, project: Project, lease_id: str) -> dict:
        with self._lock:
            lease = self.tenants.get_lease(lease_id)
            if lease is None or lease.project_id != project.id:
                raise LeaseError(404, "lease_not_found", "unknown lease")
            released = self.tenants.revoke_lease(lease.id, "released")
            return {"released": released, "lease_id": lease.id}

    def status(self, project: Project, target_id: str | None = None) -> dict:
        with self._lock:
            now = time.time()
            self.tenants.cleanup(now)
            target_ids = [target_id] if target_id else [t.id for t in self.tenants.list_targets(project.id)]
            targets = {}
            for item in target_ids:
                target = self.tenants.get_target(project.id, item)
                if target is None:
                    raise LeaseError(404, "unknown_target", f"unknown target {item}")
                targets[item] = {
                    "states": self.tenants.state_counts(project.id, target.id),
                    "leases": sum(1 for lease in self._active_leases(project.id, target.id)),
                }
            active = self.tenants.project_lease_count(project.id)
            return {
                "project": project.id,
                "name": project.name,
                "targets": targets,
                "leases": active,
                "slots": len(self.tenants.project_nodes(project.id)),
                "capacity": {"max_slots": project.max_slots, "max_leases": project.max_leases,
                             "max_leases_per_slot": self.max_leases_per_slot},
            }

    def evict_node(self, node_id: str, reason: str) -> int:
        with self._lock:
            return self.tenants.revoke_node_leases(node_id, reason)

    def resolve_lease(self, lease_id: str) -> tuple[int, str] | None:
        return self.tenants.resolve_active_lease(lease_id)

    def resolve_direct_auth(self, username: str, project_key: str) -> tuple[int, str] | None:
        """Authenticate a zero-API proxy connection using ``<target>~<session>:<project_key>``.

        Supported username forms when ``password`` is a valid project key:
        - ``<target>~<session>`` or ``<target>+<session>``
        - ``<target>`` (uses session ``"default"``)
        - ``<session>`` (when the project has exactly one registered target)

        Returns ``(slot_port, node_id)`` on success, ``None`` if authentication or target
        resolution fails, or raises ``LeaseError`` (429/503) when the pool is saturated.
        """
        project = self.tenants.cached_authenticate(project_key)
        if project is None:
            return None
        user = (username or "").strip()
        if not user:
            return None

        target_ids = self.tenants.cached_target_ids(project.id)
        if not target_ids:
            return None

        target_id = ""
        session = ""
        for sep in ("~", "+"):
            if sep in user:
                left, right = user.split(sep, 1)
                target_id = left.strip()
                session = right.strip() or "default"
                break
        else:
            if user in target_ids:
                target_id = user
                session = "default"
            elif len(target_ids) == 1:
                target_id = target_ids[0]
                session = user
            else:
                return None

        if target_id not in target_ids or not session or len(session) > 256:
            return None

        now = time.time()
        cached = self.tenants.cached_session_lease(project.id, target_id, session, now)
        if cached is not None:
            lease_id, slot_port, node_id, expires_at = cached
            active = {s.node_id: s.port for s in self.pool.active_slots() if s.ban_until <= now}
            if active.get(node_id) == slot_port:
                # Avoid writing SQLite on every TCP connect; renew only when past half TTL.
                if expires_at - now <= project.lease_ttl_seconds * 0.5:
                    with self._lock:
                        self.tenants.extend_lease(lease_id, now + project.lease_ttl_seconds)
                return slot_port, node_id

        result = self.lease(project, target_id, session)
        return int(result["slot"]), str(result["node_id"])

    def reconcile_active_nodes(self, active_node_ids: set[str],
                               reason: str = "startup_reconcile") -> int:
        with self._lock:
            return self.tenants.reconcile_active_nodes(active_node_ids, reason)

    # -- internals ----------------------------------------------------------

    def _active_leases(self, project_id: str, target_id: str) -> list[Lease]:
        # Kept small: the status endpoint only needs a count.
        return self.tenants.active_leases(project_id, target_id)

    def _lease_ttl(self, project: Project, requested: Any) -> int:
        ttl = project.lease_ttl_seconds if requested in (None, "") else int(requested)
        return max(1, min(ttl, MAX_LEASE_TTL))

    def _ban_ttl(self, project: Project, requested: Any) -> int:
        ttl = project.ban_ttl_seconds if requested in (None, "") else int(requested)
        return max(1, min(ttl, MAX_BAN_TTL))

    @staticmethod
    def _latency(payload: Mapping[str, Any]) -> int:
        try:
            return max(0, int(payload.get("latency_ms") or 0))
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _status(payload: Mapping[str, Any]) -> int:
        try:
            return int(payload.get("status") or 0)
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _reason(payload: Mapping[str, Any]) -> str:
        return str(payload.get("reason") or "")[:256]

    def _member_by_node(self, node_id: str) -> StoredMember | None:
        return next((m for m in self.pool.list_members(include_banned=False)
                     if m.node.id == node_id), None)

    def _blocked(self, project_id: str, target_id: str, node_id: str, now: float) -> bool:
        state = self.tenants.state(project_id, target_id, node_id)
        return bool(state and state.state in _BLOCKING_STATES and state.until > now)

    def _select(self, project: Project, target: Target, now: float,
                exclude: set[str], *, replacing_lease: Lease | None = None) -> StoredMember:
        members = [m for m in self.pool.list_members(include_banned=False)
                   if m.port is not None and m.state is SlotState.ACTIVE]
        if not members:
            raise LeaseError(503, "no_healthy_slot", "no globally healthy slot")

        slot_counts = self.tenants.slot_lease_counts()
        # Lease counts per EXIT IP. Several slots can share one exit IP (e.g. WARP nodes
        # behind the same Cloudflare anycast), and quota is per exit IP, so spreading by
        # slot alone is not enough.
        ip_counts: dict[str, int] = {}
        port_ips = {m.port: (m.exit_ip or "") for m in members if m.port is not None}
        for port, count in slot_counts.items():
            ip = port_ips.get(port)
            if ip:
                ip_counts[ip] = ip_counts.get(ip, 0) + int(count)
        project_nodes = self.tenants.project_nodes(project.id)
        project_leases = self.tenants.project_lease_count(project.id)
        effective_leases = max(0, project_leases - (1 if replacing_lease is not None else 0))
        if project.max_leases > 0 and effective_leases >= project.max_leases:
            raise LeaseError(429, "capacity_exceeded", "project lease limit reached")
        states = self.tenants.states(project.id, target.id)
        eligible_project_nodes = {
            node_id for node_id in project_nodes
            if node_id not in exclude and not (
                states.get(node_id)
                and states[node_id].state in _BLOCKING_STATES
                and states[node_id].until > now
            )
        }

        candidates: list[tuple[tuple, StoredMember]] = []
        earliest = 0.0
        capacity_blocked = False
        for member in members:
            if member.node.id in exclude:
                continue
            state = states.get(member.node.id)
            if state and state.state in _BLOCKING_STATES and state.until > now:
                if earliest == 0 or state.until < earliest:
                    earliest = state.until
                continue
            if slot_counts.get(member.port, 0) >= self.max_leases_per_slot:
                capacity_blocked = True
                continue
            if (project.max_slots > 0 and member.node.id not in eligible_project_nodes
                    and len(eligible_project_nodes) >= project.max_slots):
                capacity_blocked = True
                continue
            latency = (state.last_latency_ms if state and state.last_latency_ms > 0
                       else member.delay_ms)
            # Rank LOAD FIRST, quality second. Latency-first used to hand every lease of a
            # project to whichever slot probed fastest (measured: 24 leases on one slot of
            # 33, i.e. 24 "egress IPs" that were really one), because a slot may hold up to
            # max_leases_per_slot leases. Leases should fan out over slots/exit IPs and only
            # then prefer the proven/faster one.
            score = (slot_counts.get(member.port, 0),
                     ip_counts.get(member.exit_ip or "", 0) if member.exit_ip else 0,
                     0 if state and state.success_count > 0 else 1,
                     latency, member.delay_ms, member.port)
            candidates.append((score, member))
        if not candidates:
            if earliest > now:
                raise LeaseError(429, "no_eligible_slot",
                                 "all candidate slots are cooling for this target",
                                 retry_after=max(1.0, earliest - now))
            if capacity_blocked:
                raise LeaseError(429, "capacity_exceeded",
                                 "project or slot lease capacity reached")
            raise LeaseError(503, "no_healthy_slot", "no eligible slot for this target")
        candidates.sort(key=lambda item: item[0])
        return candidates[0][1]

    def _lease_json(self, lease: Lease, member: StoredMember | None, reused: bool) -> dict:
        port = lease.slot_port
        auth = f":{self.gateway_password}" if self.gateway_password else ""
        lease_proxy = f"http://{lease.id}{auth}@{self.gateway_host}:{self.gateway_port}"
        proxy = (lease_proxy if self.require_lease
                 else f"http://slot-{port}{auth}@{self.gateway_host}:{self.gateway_port}")
        return {
            "lease_id": lease.id,
            "project": lease.project_id,
            "target": lease.target_id,
            "session": lease.session,
            "slot": port,
            "node_id": lease.node_id,
            "exit_ip": member.exit_ip if member else "",
            "proxy": proxy,
            "lease_proxy": lease_proxy,
            "expires_at": _iso(lease.expires_at),
            "reused": reused,
        }

    def _rotate(self, project: Project, lease: Lease, payload: Mapping[str, Any]) -> dict:
        target = self.tenants.get_target(project.id, lease.target_id)
        if target is None:
            raise LeaseError(404, "unknown_target", f"unknown target {lease.target_id}")
        now = time.time()
        ttl = self._lease_ttl(project, payload.get("ttl_seconds"))
        # Pick the replacement BEFORE revoking the old lease so a failed rotation
        # (e.g. no other eligible slot) does not destroy the caller's healthy lease.
        member = self._select(project, target, now, exclude={lease.node_id},
                              replacing_lease=lease)
        self.tenants.revoke_lease(lease.id, "rotated")
        new_lease = self.tenants.create_lease(project.id, target.id, lease.session,
                                             member.node.id, member.port, now + ttl)
        self.tenants.event(project.id, target.id, member.node.id, member.port,
                           "rotate", self._reason(payload), self._status(payload))
        return {"action": "rotate", "old_lease_id": lease.id,
                "lease": self._lease_json(new_lease, member, False)}

    def _block(self, project: Project, lease: Lease, action: str,
               payload: Mapping[str, Any]) -> dict:
        target = self.tenants.get_target(project.id, lease.target_id)
        if target is None:
            raise LeaseError(404, "unknown_target", f"unknown target {lease.target_id}")
        now = time.time()
        ttl = self._ban_ttl(project, payload.get("ttl_seconds"))
        until = now + ttl
        reason = self._reason(payload) or action
        self.tenants.set_state(project.id, target.id, lease.node_id, action, until, reason)

        affected = self.tenants.active_leases_for_node(project.id, target.id, lease.node_id)
        auto = payload.get("auto_rotate")
        auto = project.auto_rotate if auto is None else bool(auto)
        rotated: list[dict] = []
        revoked: list[dict] = []
        for item in affected:
            self.tenants.revoke_lease(item.id, "state_change")
            if not auto:
                revoked.append({"lease_id": item.id, "session": item.session,
                                "reason": "auto_rotate_disabled"})
                continue
            try:
                member = self._select(project, target, now, exclude={lease.node_id})
                new_lease = self.tenants.create_lease(
                    project.id, target.id, item.session, member.node.id,
                    member.port, now + self._lease_ttl(project, None))
                rotated.append(self._lease_json(new_lease, member, False))
            except LeaseError as exc:
                revoked.append({"lease_id": item.id, "session": item.session,
                                "reason": exc.code})
        self.tenants.event(project.id, target.id, lease.node_id, lease.slot_port,
                           action, reason, self._status(payload))
        return {
            "action": action,
            "state": {"slot": lease.slot_port, "state": action, "until": _iso(until)},
            "affected_leases": len(affected),
            "rotated": rotated,
            "revoked": revoked,
        }


class HealthMonitor(threading.Thread):
    """Global node health: project reports never remove a shared slot."""

    def __init__(self, pool: PoolStore, leases: LeaseManager, manager,
                 *, interval: float = 30.0, failures: int = 3,
                 cooldown: float = 3600.0,
                 target: str = "https://www.gstatic.com/generate_204",
                 fallback_target: str = "",
                 max_fail_fraction: float = 0.5,
                 prune_interval: float = 3600.0,
                 retention_seconds: float = 7 * 86400,
                 timeout: float = 8.0, workers: int = 8, log=None) -> None:
        super().__init__(name="slot-health", daemon=True)
        self.pool = pool
        self.leases = leases
        self.manager = manager
        self.interval = max(5.0, interval)
        self.failures = max(1, failures)
        self.cooldown = max(60.0, cooldown)
        self.target = target
        self.fallback_target = (fallback_target or "").strip()
        self.max_fail_fraction = max(0.0, min(1.0, max_fail_fraction))
        self.prune_interval = max(60.0, prune_interval)
        self.retention_seconds = max(60.0, retention_seconds)
        self.timeout = max(1.0, timeout)
        self.workers = max(1, workers)
        self.log = log or (lambda _message: None)
        self._stop = threading.Event()
        self._strikes: dict[str, int] = {}
        self._last_empty_reconcile = 0.0
        self._last_prune = time.time()

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self._tick()
            except Exception as exc:  # pragma: no cover - defensive loop
                self.log(f"health monitor error: {type(exc).__name__}: {exc}")

    def _probe(self, port: int) -> bool:
        """Check a real CONNECT + TLS + HTTP path, not just the listener."""
        if not port_open(port, timeout=1.0):
            return False
        proxy = f"http://127.0.0.1:{port}"
        urls = [self.target]
        if self.fallback_target and self.fallback_target != self.target:
            urls.append(self.fallback_target)
        session = requests.Session()
        session.trust_env = False
        try:
            for url in urls:
                try:
                    response = session.get(
                        url,
                        proxies={"http": proxy, "https": proxy},
                        timeout=self.timeout,
                    )
                    if 200 <= response.status_code < 400:
                        return True
                except Exception:
                    continue
            return False
        finally:
            session.close()

    def _maybe_prune(self, now: float) -> None:
        if now - self._last_prune < self.prune_interval:
            return
        self._last_prune = now
        try:
            pruned_pool = self.pool.prune_events(retention_seconds=self.retention_seconds)
            pruned_tenant = self.leases.tenants.prune_history(
                retention_seconds=self.retention_seconds
            )
            if pruned_pool or pruned_tenant["leases"] or pruned_tenant["events"]:
                self.log(
                    f"db retention prune: pool_events={pruned_pool} "
                    f"leases={pruned_tenant['leases']} tenant_events={pruned_tenant['events']}"
                )
        except Exception as exc:
            self.log(f"db retention prune failed: {type(exc).__name__}: {exc}")

    def _tick(self) -> None:
        now = time.time()
        self._maybe_prune(now)
        members = [
            m for m in self.pool.list_members(include_banned=False)
            if m.port is not None and m.state is SlotState.ACTIVE
        ]
        if not members:
            # Nothing is active: the pool is down (a failed refresh, a broken reload).
            # Idling here is what made the 2026-11-21 outage permanent - reconcile is
            # only otherwise triggered by this monitor or by the daily refresh, and both
            # need an active slot to start from. Stored READY members can be promoted,
            # so try to recover instead of returning silently.
            if now - self._last_empty_reconcile >= self.interval:
                self._last_empty_reconcile = now
                try:
                    result = self.manager.reconcile(force=True)
                    self.log("pool had no active slot; reconcile recovered active=%s"
                             % result.get("active"))
                except Exception as exc:
                    self.log("empty-pool reconcile failed: %s: %s"
                             % (type(exc).__name__, exc))
            return
        active_ids = {m.node.id for m in members}
        for stale_id in list(self._strikes):
            if stale_id not in active_ids:
                self._strikes.pop(stale_id, None)
        with ThreadPoolExecutor(max_workers=self.workers) as executor:
            results = list(executor.map(lambda m: (m, self._probe(m.port)), members))
        failed_count = sum(1 for _, healthy in results if not healthy)
        if (len(members) >= 3 and self.max_fail_fraction < 1.0
                and (failed_count / len(members)) > self.max_fail_fraction):
            self.log(
                f"global health circuit breaker: {failed_count}/{len(members)} slots failed "
                f"in one tick (> {self.max_fail_fraction:.0%}); skipping strikes to avoid pool wipeout"
            )
            return
        tripped_any = False
        for member, healthy in results:
            if healthy:
                self._strikes.pop(member.node.id, None)
                continue
            strikes = self._strikes.get(member.node.id, 0) + 1
            self._strikes[member.node.id] = strikes
            if strikes < self.failures:
                continue
            self._strikes.pop(member.node.id, None)
            evicted = self.leases.evict_node(member.node.id, "global_health")
            self.log(f"global health: slot {member.port} ({member.exit_ip}) failed "
                     f"HTTPS probe {strikes} times; revoked {evicted} leases")
            self.pool.short_cool(member.node.id, until=time.time() + self.cooldown,
                                 reason="global health: HTTPS probe failed", signal="s4")
            tripped_any = True
        if tripped_any:
            try:
                self.manager.reconcile(force=True)
            except Exception as exc:
                self.log(f"global health reconcile deferred: {type(exc).__name__}: {exc}")
