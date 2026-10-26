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
        """Create a fixed-id project (the legacy OpenCode consumer) once."""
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
                "VALUES(?,?,?,?,?,?,0,0,0,?) "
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


class LeaseManager:
    def __init__(self, tenants: TenantStore, pool: PoolStore, *,
                 gateway_port: int = 8080, gateway_password: str = "",
                 max_leases_per_slot: int = DEFAULT_MAX_LEASES_PER_SLOT,
                 log=None) -> None:
        self.tenants = tenants
        self.pool = pool
        self.gateway_port = gateway_port
        self.gateway_password = gateway_password
        self.max_leases_per_slot = max(1, max_leases_per_slot)
        self.log = log or (lambda _message: None)

    def authenticate(self, key: str) -> Project | None:
        return self.tenants.authenticate(key)

    def lease(self, project: Project, target_id: str, session: str,
              ttl_seconds: int | None = None) -> dict:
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
            self.tenants.record_ok(project.id, lease.target_id, lease.node_id,
                                   self._latency(payload))
            updated = self.tenants.extend_lease(
                lease.id, now + self._lease_ttl(project, payload.get("ttl_seconds")))
            member = self._member_by_node(lease.node_id)
            return {"action": "ok", "lease": self._lease_json(updated or lease, member, True)
                    if member else None}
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
        lease = self.tenants.get_lease(lease_id)
        if lease is None or lease.project_id != project.id:
            raise LeaseError(404, "lease_not_found", "unknown lease")
        if lease.state != "active":
            raise LeaseError(410, "lease_revoked", f"lease is {lease.state}")
        return self._rotate(project, lease, {"ttl_seconds": ttl_seconds})

    def release(self, project: Project, lease_id: str) -> dict:
        lease = self.tenants.get_lease(lease_id)
        if lease is None or lease.project_id != project.id:
            raise LeaseError(404, "lease_not_found", "unknown lease")
        released = self.tenants.revoke_lease(lease.id, "released")
        return {"released": released, "lease_id": lease.id}

    def status(self, project: Project, target_id: str | None = None) -> dict:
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
        return self.tenants.revoke_node_leases(node_id, reason)

    def report_slot(self, project_id: str, target_id: str, slot_port: int,
                    action: str, *, ttl_seconds: int | None = None,
                    reason: str = "", status: int = 0,
                    latency_ms: int = 0) -> dict:
        """Record a slot-level report for a consumer that does not use leases."""
        target = self.tenants.get_target(project_id, target_id)
        if target is None:
            raise LeaseError(404, "unknown_target", f"unknown target {target_id}")
        member = next((m for m in self.pool.list_members(include_banned=False)
                       if m.port == slot_port), None)
        if member is None:
            raise LeaseError(404, "unknown_slot", f"unknown slot {slot_port}")
        project = self.tenants.get_project(project_id)
        if project is None:
            raise LeaseError(404, "unknown_project", f"unknown project {project_id}")
        now = time.time()
        action = action.lower()
        if action == "ok":
            self.tenants.record_ok(project_id, target_id, member.node.id, latency_ms)
            if project_id == "opencode":
                # Preserve the gateway's #verified/TTFT ranking for its own
                # proxyfile without making this a global health signal.
                self.pool.record_success(member.node.id, latency_ms)
            self.tenants.event(project_id, target_id, member.node.id, slot_port,
                               "ok", reason, status)
            return {"action": "ok", "slot": slot_port, "node_id": member.node.id}
        if action == "ignore":
            self.tenants.event(project_id, target_id, member.node.id, slot_port,
                               "ignore", reason, status)
            return {"action": "ignore", "slot": slot_port, "node_id": member.node.id}
        if action in _BLOCKING_STATES:
            ttl = self._ban_ttl(project, ttl_seconds)
            until = now + ttl
            self.tenants.set_state(project_id, target_id, member.node.id,
                                   action, until, reason or action)
            self.tenants.event(project_id, target_id, member.node.id, slot_port,
                               action, reason, status)
            return {"action": action, "slot": slot_port, "node_id": member.node.id,
                    "until": _iso(until)}
        raise LeaseError(400, "invalid_action", "invalid slot report action")

    def report_legacy(self, project_id: str, target_id: str, slot_port: int, *,
                      status: int = 0, headers: Mapping[str, str] | None = None,
                      body: str = "", transport_error: str = "",
                      model: str = "", ttft_ms: int = 0) -> dict:
        """Compatibility adapter for a consumer that reports raw responses."""
        from .contrib.opencode_policy import Signal, classify

        verdict = classify(status, headers, body)
        reason = verdict.matched or verdict.message or transport_error or verdict.signal.value
        if verdict.signal is Signal.OK:
            action, ttl = "ok", None
        elif verdict.signal is Signal.S1_IP_BANNED:
            action, ttl = "ban", verdict.retry_after or 3600
        elif verdict.signal is Signal.S3_QUOTA:
            action, ttl = "quota", verdict.retry_after or 3600
        elif verdict.signal is Signal.S4_TRANSPORT:
            action, ttl = "cooldown", 15
        else:
            action, ttl = "ignore", None
        if model:
            reason = f"{reason} ({model})"
        try:
            return self.report_slot(project_id, target_id, slot_port, action,
                                    ttl_seconds=ttl, reason=reason, status=status,
                                    latency_ms=ttft_ms)
        except LeaseError as exc:
            if exc.code == "unknown_slot":
                return {"ignored": "unassigned_slot", "detail": exc.message}
            raise

    def refresh_proxyfile(self, project_id: str, target_id: str,
                          base_path: Path, out_path: Path) -> int:
        """Write a project-filtered proxyfile from the pool's base proxyfile."""
        if not base_path.exists():
            return 0
        states = self.tenants.states(project_id, target_id)
        by_port = {m.port: m for m in self.pool.list_members(include_banned=False)
                   if m.port is not None}
        now = time.time()
        kept: list[str] = []
        for line in base_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            match = re.search(r"slot-(\d+)", line)
            if match is None:
                kept.append(line)
                continue
            port = int(match.group(1))
            member = by_port.get(port)
            if member is None:
                continue
            state = states.get(member.node.id)
            if state and state.state in _BLOCKING_STATES and state.until > now:
                continue
            if member.verified and not line.endswith("#verified"):
                line += "#verified"
            kept.append(line)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        text = "\n".join(kept) + ("\n" if kept else "")
        if out_path.exists() and out_path.read_text(encoding="utf-8") == text:
            return len(kept)
        temp = out_path.with_suffix(out_path.suffix + ".tmp")
        temp.write_text(text, encoding="utf-8")
        temp.replace(out_path)
        return len(kept)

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
                exclude: set[str]) -> StoredMember:
        members = [m for m in self.pool.list_members(include_banned=False)
                   if m.port is not None and m.state is SlotState.ACTIVE]
        if not members:
            raise LeaseError(503, "no_healthy_slot", "no globally healthy slot")

        slot_counts = self.tenants.slot_lease_counts()
        project_nodes = self.tenants.project_nodes(project.id)
        project_leases = self.tenants.project_lease_count(project.id)
        if project.max_leases > 0 and project_leases >= project.max_leases:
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
            score = (0 if state and state.success_count > 0 else 1, latency,
                     slot_counts.get(member.port, 0), member.delay_ms, member.port)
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
        proxy = f"http://slot-{port}{auth}@127.0.0.1:{self.gateway_port}"
        return {
            "lease_id": lease.id,
            "project": lease.project_id,
            "target": lease.target_id,
            "session": lease.session,
            "slot": port,
            "node_id": lease.node_id,
            "exit_ip": member.exit_ip if member else "",
            "proxy": proxy,
            "expires_at": _iso(lease.expires_at),
            "reused": reused,
        }

    def _rotate(self, project: Project, lease: Lease, payload: Mapping[str, Any]) -> dict:
        target = self.tenants.get_target(project.id, lease.target_id)
        if target is None:
            raise LeaseError(404, "unknown_target", f"unknown target {lease.target_id}")
        now = time.time()
        ttl = self._lease_ttl(project, payload.get("ttl_seconds"))
        self.tenants.revoke_lease(lease.id, "rotated")
        member = self._select(project, target, now, exclude={lease.node_id})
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
                 timeout: float = 8.0, workers: int = 8, log=None) -> None:
        super().__init__(name="slot-health", daemon=True)
        self.pool = pool
        self.leases = leases
        self.manager = manager
        self.interval = max(5.0, interval)
        self.failures = max(1, failures)
        self.cooldown = max(60.0, cooldown)
        self.target = target
        self.timeout = max(1.0, timeout)
        self.workers = max(1, workers)
        self.log = log or (lambda _message: None)
        self._stop = threading.Event()
        self._strikes: dict[str, int] = {}
        self._tripped: set[str] = set()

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
        session = requests.Session()
        session.trust_env = False
        try:
            response = session.get(
                self.target,
                proxies={"http": proxy, "https": proxy},
                timeout=self.timeout,
            )
            return 200 <= response.status_code < 400
        except Exception:
            return False
        finally:
            session.close()

    def _tick(self) -> None:
        members = [
            m for m in self.pool.list_members(include_banned=False)
            if m.port is not None and m.state is SlotState.ACTIVE
        ]
        if not members:
            return
        with ThreadPoolExecutor(max_workers=self.workers) as executor:
            results = list(executor.map(lambda m: (m, self._probe(m.port)), members))
        for member, healthy in results:
            if healthy:
                self._strikes.pop(member.node.id, None)
                self._tripped.discard(member.node.id)
                continue
            strikes = self._strikes.get(member.node.id, 0) + 1
            self._strikes[member.node.id] = strikes
            if strikes < self.failures or member.node.id in self._tripped:
                continue
            self._tripped.add(member.node.id)
            evicted = self.leases.evict_node(member.node.id, "global_health")
            self.log(f"global health: slot {member.port} ({member.exit_ip}) failed "
                     f"HTTPS probe {strikes} times; revoked {evicted} leases")
            self.pool.short_cool(member.node.id, until=time.time() + self.cooldown,
                                 reason="global health: HTTPS probe failed", signal="s4")
            try:
                self.manager.reconcile(force=True)
            except Exception as exc:
                self.log(f"global health reconcile deferred: {type(exc).__name__}: {exc}")
