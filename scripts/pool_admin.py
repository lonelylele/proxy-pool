"""Admin CLI for the multi-tenant proxy pool."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from zenpool.tenant import (  # noqa: E402
    DEFAULT_BAN_TTL,
    DEFAULT_LEASE_TTL,
    DEFAULT_MAX_LEASES,
    DEFAULT_MAX_SLOTS,
    TenantStore,
    _TARGET_RE,
)


def _project(store: TenantStore, value: str):
    project = store.get_project(value)
    if project is not None:
        return project
    return next((p for p in store.list_projects() if p.name == value), None)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=str(ROOT / "work" / "pool" / "tenants.sqlite3"))
    sub = parser.add_subparsers(dest="command", required=True)

    create = sub.add_parser("create-project")
    create.add_argument("--name", required=True)
    create.add_argument("--target", default="", help="optional first target id")
    create.add_argument("--max-slots", type=int, default=DEFAULT_MAX_SLOTS)
    create.add_argument("--max-leases", type=int, default=DEFAULT_MAX_LEASES)
    create.add_argument("--lease-ttl", type=int, default=DEFAULT_LEASE_TTL)
    create.add_argument("--ban-ttl", type=int, default=DEFAULT_BAN_TTL)
    create.add_argument("--auto-rotate", choices=("true", "false"), default="true")

    add_target = sub.add_parser("add-target")
    add_target.add_argument("--project", required=True)
    add_target.add_argument("--id", required=True)
    add_target.add_argument("--name", default="")

    rotate = sub.add_parser("rotate-key")
    rotate.add_argument("--project", required=True)

    sub.add_parser("list")

    args = parser.parse_args()
    store = TenantStore(args.db)
    try:
        if args.command == "create-project":
            target_id = args.target.strip()
            if target_id and not _TARGET_RE.match(target_id):
                raise SystemExit("target id must match [A-Za-z0-9._-]{1,64}")
            project, key = store.create_project(
                args.name,
                max_slots=args.max_slots,
                max_leases=args.max_leases,
                lease_ttl_seconds=args.lease_ttl,
                ban_ttl_seconds=args.ban_ttl,
                auto_rotate=args.auto_rotate == "true",
            )
            if target_id:
                store.create_target(project.id, target_id)
            print(f"project_id={project.id}")
            print(f"name={project.name}")
            print(f"key={key}")
            print("store this key now; it is not shown again")
            return 0

        if args.command == "add-target":
            project = _project(store, args.project)
            if project is None:
                raise SystemExit(f"unknown project {args.project}")
            target = store.create_target(project.id, args.id, name=args.name or None)
            print(f"target={target.project_id}/{target.id}")
            return 0

        if args.command == "rotate-key":
            project = _project(store, args.project)
            if project is None:
                raise SystemExit(f"unknown project {args.project}")
            key = store.rotate_key(project.id)
            print(f"project_id={project.id}")
            print(f"key={key}")
            print("store this key now; it is not shown again")
            return 0

        projects = store.list_projects()
        if not projects:
            print("no projects")
            return 0
        for project in projects:
            targets = ",".join(t.id for t in store.list_targets(project.id)) or "-"
            print(f"{project.id}\t{project.name}\ttargets={targets}\t"
                  f"max_slots={project.max_slots}\tmax_leases={project.max_leases}\t"
                  f"lease_ttl={project.lease_ttl_seconds}\tban_ttl={project.ban_ttl_seconds}\t"
                  f"auto_rotate={project.auto_rotate}")
        return 0
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())
