"""Database backup and reset commands."""

from __future__ import annotations

import json
import re
import shlex
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import yaml

from .. import config as config_module
from ..config import get_data_dir
from ..db import _connected_main_db_path, backup_database, resolve_target, wipe_runtime_data
from ..ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, count_key, preview_plan, write_counts


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("db", parents=[format_parent], help="Database maintenance commands")
    db_sub = parser.add_subparsers(dest="db_command", required=True)

    p_status = db_sub.add_parser("status", parents=[format_parent], help="Show DB status overview")
    p_status.set_defaults(func=handle_status, command_name="db.status")

    p_seed = db_sub.add_parser("seed", parents=[format_parent], help="Review and manage seed/demo data")
    seed_sub = p_seed.add_subparsers(dest="seed_command", required=True)
    p_scan = seed_sub.add_parser("scan", parents=[format_parent], help="Report possible placeholder data")
    p_scan.add_argument("--year", type=int)
    p_scan.set_defaults(func=handle_seed_scan, command_name="db.seed.scan")

    p_mark = seed_sub.add_parser("mark", parents=[format_parent], help="Preview or mark explicit rows' origin")
    p_mark.add_argument("--table", choices=["mileage_log", "contractors"])
    ids_group = p_mark.add_mutually_exclusive_group(required=True)
    ids_group.add_argument("--ids", help="Comma-separated row IDs (table may be omitted if unambiguous)")
    ids_group.add_argument("--ids-file", help="JSON array or comma/newline-separated row IDs")
    p_mark.add_argument("--origin", choices=["user", "seed", "demo"], required=True)
    p_mark.add_argument("--reason")
    p_mark.add_argument("--commit", action="store_true")
    p_mark.add_argument("--expect-plan")
    p_mark.set_defaults(func=handle_seed_mark, command_name="db.seed.mark")

    p_purge = seed_sub.add_parser("purge", parents=[format_parent], help="Preview or purge explicitly marked seed/demo rows")
    p_purge.add_argument("--table", choices=["mileage_log", "contractors"])
    p_purge.add_argument("--year", type=int, help="Limit dated rows; contractors are not year-specific")
    p_purge.add_argument("--reason")
    p_purge.add_argument("--commit", action="store_true")
    p_purge.add_argument("--expect-plan")
    p_purge.set_defaults(func=handle_seed_purge, command_name="db.seed.purge")

    p_backup = db_sub.add_parser("backup", parents=[format_parent], help="Create a timestamped backup bundle")
    p_backup.add_argument(
        "--output",
        help="Backup destination file or directory (defaults to the data backups/ directory)",
    )
    backup_mode = p_backup.add_mutually_exclusive_group()
    backup_mode.add_argument("--portable", action="store_true", help="Embed db-dek.enc recovery payload when v3 is available")
    backup_mode.add_argument("--compact", action="store_true", help="Omit db-dek.enc recovery payload when v3 is available")
    p_backup.set_defaults(func=handle_backup, command_name="db.backup")

    p_backup_list = db_sub.add_parser("backup-list", parents=[format_parent], help="List recent backup bundles")
    p_backup_list.add_argument("--type", choices=["local", "offhost", "all"], default="all")
    p_backup_list.add_argument("--limit", type=int, default=20)
    p_backup_list.set_defaults(func=handle_backup_list, command_name="db.backup-list")

    p_verify = db_sub.add_parser("verify-backup", parents=[format_parent], help="Verify a backup bundle")
    p_verify.add_argument("path", help="Path to the backup bundle")
    p_verify.add_argument("--user-id", help="Refuse a bundle that belongs to a different user")
    p_verify.set_defaults(func=handle_verify_backup, command_name="db.verify-backup")

    p_restore = db_sub.add_parser(
        "restore",
        parents=[format_parent],
        help="Restore from a backup bundle (dry-run by default; if the live DB is corrupt, delete it first)",
    )
    p_restore.add_argument("--file", required=True, help="Path to the backup bundle")
    p_restore.add_argument("--yes", action="store_true", help="Apply the restore (without this, dry-run only)")
    # Replaces the ledger file: the dispatcher runs it in the stopped program's place (as the `db_restore` tool's
    # registry entry `replaces_ledger` does for MCP).
    p_restore.set_defaults(func=handle_restore, command_name="db.restore", replaces_ledger=True)

    p_prune = db_sub.add_parser("backup-prune", parents=[format_parent], help="Apply tiered retention to old backups")
    p_prune.add_argument("--yes", action="store_true", help="Actually delete backups (without this, dry-run only)")
    p_prune.add_argument("--user-id", help="User ID for encrypted backup key cleanup")
    p_prune.set_defaults(func=handle_backup_prune, command_name="db.backup-prune")

    p_export_preferences = db_sub.add_parser(
        "export-preferences",
        parents=[format_parent],
        help="Export preferences bundle (rules, budgets, goals, vendor memory, etc.)",
    )
    p_export_preferences.add_argument("--output", help="Output path for .tar.gz bundle")
    p_export_preferences.set_defaults(
        func=handle_export_preferences,
        command_name="db.export-preferences",
    )

    p_import_preferences = db_sub.add_parser(
        "import-preferences",
        parents=[format_parent],
        help="Import preferences from a .tar.gz bundle",
    )
    p_import_preferences.add_argument("--file", required=True, help="Path to the .tar.gz bundle")
    p_import_preferences.add_argument("--mode", choices=["merge", "overwrite"], default="merge")
    p_import_preferences.add_argument("--create-missing-categories", action="store_true")
    p_import_preferences.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Preview changes without applying (default)",
    )
    p_import_preferences.add_argument(
        "--yes",
        action="store_true",
        help="Actually apply changes (disables dry-run)",
    )
    p_import_preferences.set_defaults(
        func=handle_import_preferences,
        command_name="db.import-preferences",
    )

    p_reset = db_sub.add_parser(
        "reset",
        parents=[format_parent],
        help="Wipe runtime data while optionally preserving Plaid item credentials",
    )
    p_reset.add_argument("--yes", action="store_true", help="Required confirmation for destructive reset")
    p_reset.add_argument(
        "--drop-plaid-items",
        action="store_true",
        help="Also delete plaid_items instead of preserving access-token references",
    )
    p_reset.add_argument(
        "--full",
        action="store_true",
        help="Also clear preference tables (budgets, goals, vendor_memory, manual_loans, category_mappings)",
    )
    p_reset.add_argument(
        "--no-backup",
        action="store_true",
        help="Skip pre-reset backup (not recommended)",
    )
    p_reset.add_argument(
        "--backup-output",
        help="Backup destination file or directory used before reset",
    )
    p_reset.set_defaults(func=handle_reset, command_name="db.reset")


def scan_seed_data(conn, year: int | None = None) -> dict[str, Any]:
    """Read-only review candidates; fingerprints never authorize a mutation.

    Contractors have no tax year, so remain visible for any year. Only trips
    and report-only manual transactions are restricted by ``year``.
    ``total_candidates`` counts only markable contractors and trips; manual
    transactions are report-only. Inactive marked contractors are already purged.
    """
    fingerprint_path = Path(__file__).resolve().parents[1] / "data" / "seed_fingerprints.yaml"
    fingerprints = yaml.safe_load(fingerprint_path.read_text(encoding="utf-8"))
    candidates: dict[str, Any] = {}
    already_marked: dict[str, int] = {}
    for table, fields in (
        ("contractors", ("name",)),
        ("mileage_log", ("destination", "business_purpose")),
    ):
        patterns = [
            re.compile(r"(?<!\w)" + re.escape(pattern) + r"(?!\w)", re.IGNORECASE)
            for pattern in fingerprints[table]
        ]
        year_sql = " AND tax_year = ?" if table == "mileage_log" and year is not None else ""
        params = (year,) if year_sql else ()
        rows = conn.execute(f"SELECT * FROM {table} WHERE 1=1{year_sql} ORDER BY id", params).fetchall()
        already_marked[table] = sum(
            row["data_origin"] in ("seed", "demo")
            and (table != "contractors" or row["is_active"] == 1)
            for row in rows
        )
        candidates[table] = [
            dict(row)
            for row in rows
            if row["data_origin"] == "user"
            and any(pattern.search(str(row[field] or "")) for pattern in patterns for field in fields)
        ]
    transaction_criteria = fingerprints["transactions"]
    # Current ledgers do not link transactions to import batches. Honor the
    # linkage when present, without adding transaction columns for seed data.
    transaction_columns = {row[1] for row in conn.execute("PRAGMA table_info(transactions)")}
    batch_sql = " AND import_batch_id IS NULL" if "import_batch_id" in transaction_columns else ""
    year_sql = " AND substr(date, 1, 4) = ?" if year is not None else ""
    params = (transaction_criteria["source"], str(year)) if year is not None else (transaction_criteria["source"],)
    candidates["manual_unbatched_transactions"] = [
        dict(row)
        for row in conn.execute(
            "SELECT * FROM transactions WHERE is_active = 1 AND LOWER(TRIM(COALESCE(source, ''))) = ?"
            + batch_sql + year_sql + " ORDER BY id",
            params,
        ).fetchall()
    ]
    return {
        **candidates,
        "already_marked": already_marked,
        "total_candidates": len(candidates["contractors"]) + len(candidates["mileage_log"]),
    }


def handle_seed_scan(args, conn) -> dict[str, Any]:
    return {"data": scan_seed_data(conn, year=getattr(args, "year", None))}


def _seed_ids(args) -> list[str]:
    raw = getattr(args, "ids", None)
    if getattr(args, "ids_file", None):
        raw = Path(args.ids_file).expanduser().read_text(encoding="utf-8").strip()
        if raw.startswith("["):
            values = json.loads(raw)
            if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
                raise ValueError("--ids-file JSON must be an array of row ID strings")
        else:
            values = re.split(r"[\s,]+", raw)
    else:
        values = str(raw or "").split(",")
    ids = sorted({value.strip() for value in values if value.strip()})
    if not ids:
        raise ValueError("at least one row ID is required")
    return ids


def _seed_apply(args, conn, plan: LedgerPlan, command: list[str]) -> dict[str, Any]:
    label = " ".join(command[1:4])
    by_table: dict[str, int] = {}
    for row in plan.rows:
        by_table[row.table_name] = by_table.get(row.table_name, 0) + 1
    rows = ", ".join(f"{name} {count}" for name, count in sorted(by_table.items())) or "none"
    if getattr(args, "commit", False):
        data = commit_plan(conn, plan, expect_plan=getattr(args, "expect_plan", None))
        report = f"{label}: changed {data['changed']} row(s) ({rows}) as {data['batch_id']}. Undo: {data['next']}"
        return {"data": data, "cli_report": report}
    command.extend(["--commit", "--reason", getattr(args, "reason", None) or "<reason>", "--expect-plan", plan.hash])
    data = preview_plan(plan, next_command=shlex.join(command))
    if plan.rows:
        report = f"[PREVIEW] {label}: would change {len(plan.rows)} row(s) ({rows}). Nothing saved.\nNext: {data['next']}"
    else:
        report = f"[PREVIEW] {label}: nothing to change. Nothing saved."
    return {"data": data, "cli_report": report}


def handle_seed_mark(args, conn) -> dict[str, Any]:
    ids = _seed_ids(args)
    table = getattr(args, "table", None)
    tables = (table,) if table else ("contractors", "mileage_log")
    plan = LedgerPlan(
        op="db.seed.mark",
        selector={"table": table, "ids": ids, "origin": args.origin},
        reason=getattr(args, "reason", None),
    )
    for row_id in ids:
        matches = [
            (name, row)
            for name in tables
            if (row := conn.execute(f"SELECT data_origin FROM {name} WHERE id = ?", (row_id,)).fetchone()) is not None
        ]
        if not matches:
            raise ValueError(f"seed row ID {row_id!r} not found")
        if len(matches) != 1:
            raise ValueError(f"seed row ID {row_id!r} is ambiguous; specify --table")
        name, row = matches[0]
        if row["data_origin"] != args.origin:
            plan.rows.append(LedgerRowChange(
                table_name=name, row_pk=row_id,
                old={"data_origin": row["data_origin"]}, new={"data_origin": args.origin},
            ))
    command = ["finance_cli", "db", "seed", "mark", "--ids", ",".join(ids), "--origin", args.origin]
    if table:
        command.extend(["--table", table])
    return _seed_apply(args, conn, plan, command)


def handle_seed_purge(args, conn) -> dict[str, Any]:
    table = getattr(args, "table", None)
    year = getattr(args, "year", None)
    plan = LedgerPlan(
        op="db.seed.purge", selector={"table": table, "year": year},
        reason=getattr(args, "reason", None),
    )
    for name in ((table,) if table else ("contractors", "mileage_log")):
        predicate = "data_origin IN ('seed', 'demo')"
        params: tuple[Any, ...] = ()
        if name == "contractors":
            predicate += " AND is_active = 1"
        elif year is not None:
            predicate += " AND tax_year = ?"
            params = (year,)
        for row in conn.execute(f"SELECT * FROM {name} WHERE {predicate} ORDER BY id", params).fetchall():
            if name == "contractors":
                old = {"is_active": row["is_active"], "data_origin": row["data_origin"]}
                new = {"is_active": 0, "data_origin": row["data_origin"]}
            else:
                old, new = dict(row), None
            plan.rows.append(LedgerRowChange(table_name=name, row_pk=row["id"], old=old, new=new))
    command = ["finance_cli", "db", "seed", "purge"]
    if table:
        command.extend(["--table", table])
    if year is not None:
        command.extend(["--year", str(year)])
    return _seed_apply(args, conn, plan, command)


def _as_path(raw: str | None) -> Path | None:
    value = str(raw or "").strip()
    return Path(value).expanduser() if value else None


def _backup_user_id(args) -> str:
    value = str(getattr(args, "user_id", "") or "").strip()
    if value:
        return value
    return str(config_module.default_user_id)


def handle_backup(args, conn) -> dict[str, Any]:
    from finance_cli.backup import create_backup

    result = create_backup(
        conn,
        destination=_as_path(args.output) if args.output else None,
        backup_type="local",
        portable=bool(getattr(args, "portable", False)),
        compact=bool(getattr(args, "compact", False)),
    )

    return {
        "data": {
            "backup_path": str(result.bundle_path),
            "bundle_path": str(result.bundle_path),
            "bundle_sha256": result.bundle_sha256,
            "size_bytes": result.bundle_size,
            "db_sha256": result.db_sha256,
            "migration_version": result.migration_ver,
            "duration_ms": result.duration_ms,
            "file_count": len(result.files),
        },
        "summary": {"size_bytes": result.bundle_size, "file_count": len(result.files)},
        "cli_report": (
            f"Backup created: {result.bundle_path} "
            f"({result.bundle_size:,} bytes, {len(result.files)} files)"
        ),
    }


def handle_export_preferences(args, conn) -> dict[str, Any]:
    from finance_cli.preferences import export_preferences

    result = export_preferences(
        conn,
        destination=_as_path(args.output) if getattr(args, "output", None) else None,
    )
    total_rows = int(sum(result.table_counts.values()))
    return {
        "data": {
            "bundle_path": str(result.bundle_path),
            "bundle_size": result.bundle_size,
            "table_counts": result.table_counts,
            "file_count": result.file_count,
            "categories_referenced": result.categories_referenced,
        },
        "summary": {
            "bundle_size": result.bundle_size,
            "total_rows": total_rows,
        },
        "cli_report": (
            f"Preferences exported to {result.bundle_path} "
            f"({result.bundle_size:,} bytes, "
            f"{total_rows} rows across {len(result.table_counts)} tables)"
        ),
    }


def handle_import_preferences(args, conn) -> dict[str, Any]:
    from finance_cli.preferences import import_preferences

    if args.mode == "overwrite" and not getattr(args, "yes", False):
        raise ValueError("overwrite mode requires --yes for safety (auto-backs up first)")

    dry_run = not getattr(args, "yes", False)
    result = import_preferences(
        Path(args.file),
        conn,
        mode=args.mode,
        create_missing_categories=getattr(args, "create_missing_categories", False),
        dry_run=dry_run,
    )
    total_imported = int(sum(result.tables_imported.values()))
    total_skipped = int(sum(result.tables_skipped.values()))
    report = (
        f"{'DRY RUN: ' if result.dry_run else ''}"
        f"Imported {total_imported} rows, skipped {total_skipped} conflicts "
        f"({len(result.categories_missing)} missing categories, "
        f"{result.accounts_unresolved} unresolved accounts)"
    )
    return {
        "data": {
            "dry_run": result.dry_run,
            "mode": result.mode,
            "tables_imported": result.tables_imported,
            "tables_skipped": result.tables_skipped,
            "categories_missing": result.categories_missing,
            "categories_created": result.categories_created,
            "accounts_resolved": result.accounts_resolved,
            "accounts_unresolved": result.accounts_unresolved,
            "files_copied": result.files_copied,
            "warnings": result.warnings,
        },
        "summary": {
            "total_imported": total_imported,
            "total_skipped": total_skipped,
        },
        "cli_report": report,
    }


def handle_reset(args, conn) -> dict[str, Any]:
    if not args.yes:
        raise ValueError("db reset is destructive; rerun with --yes to proceed")

    from finance_cli.backup import install_subscriber_lock_path, is_canonical_install_db_path
    from finance_cli.sync.subscriber_lock import acquire_install_lock_for_destructive_op

    db_path = _connected_main_db_path(conn)
    lock_context = (
        acquire_install_lock_for_destructive_op(install_subscriber_lock_path(), "reset")
        if db_path is not None and is_canonical_install_db_path(db_path)
        else nullcontext()
    )

    with lock_context:
        preserve_plaid_items = not bool(args.drop_plaid_items)
        backup_path: Path | None = None
        if not args.no_backup:
            backup_path = backup_database(conn=conn, destination=_as_path(args.backup_output))

        full = bool(getattr(args, "full", False))
        wipe_report = wipe_runtime_data(conn, preserve_plaid_items=preserve_plaid_items, full=full)
        conn.commit()

    rows_affected = int(sum(wipe_report.values()))
    data: dict[str, Any] = {
        "preserve_plaid_items": preserve_plaid_items,
        "full": full,
        "wipe_report": wipe_report,
        "rows_affected": rows_affected,
    }
    if backup_path is not None:
        data["backup_path"] = str(backup_path)

    return {
        "data": data,
        "summary": {
            "rows_affected": rows_affected,
            "preserve_plaid_items": preserve_plaid_items,
        },
        "cli_report": (
            f"Database reset complete: rows_affected={rows_affected} "
            f"preserve_plaid_items={preserve_plaid_items}"
        ),
    }


def handle_backup_list(args, conn) -> dict[str, Any]:
    from finance_cli.backup import list_backups

    backup_type = None if args.type == "all" else args.type
    entries = list_backups(conn, backup_type=backup_type, limit=args.limit)

    if not entries:
        cli_report = "No backups found"
    else:
        lines = [f"{'Created At':<20} {'Type':<14} {'Size (bytes)':>14}  Path"]
        for entry in entries:
            created_at = str(entry.get("created_at", ""))
            item_type = str(entry.get("backup_type", ""))
            size_bytes = int(entry.get("bundle_size") or 0)
            bundle_path = str(entry.get("bundle_path", ""))
            lines.append(f"{created_at:<20} {item_type:<14} {size_bytes:>14,}  {bundle_path}")
        cli_report = "\n".join(lines)

    return {
        "data": entries,
        "summary": {
            "count": len(entries),
            "backup_type": backup_type or "all",
            "limit": int(args.limit),
        },
        "cli_report": cli_report,
    }


def handle_verify_backup(args, conn) -> dict[str, Any]:
    from finance_cli.backup import verify_backup

    user_id = str(getattr(args, "user_id", "") or "").strip() or None
    result = verify_backup(Path(args.path), conn=conn, user_id=user_id)
    status = "VALID" if result.valid else "INVALID"
    error_count = len(result.errors)
    warning_count = len(result.warnings)
    manifest = result.manifest if isinstance(result.manifest, dict) else {}
    manifest_files = manifest.get("files")
    file_count = len(manifest_files) if isinstance(manifest_files, list) else 0
    if manifest.get("schema_version") == 2 and result.valid:
        cli_report = (
            f"{status}: header OK, decrypt OK, signature OK, {file_count} files listed in manifest"
        )
    else:
        cli_report = f"{status}: {error_count} errors, {warning_count} warnings"
    cli_report += "".join(f"\n  error: {error}" for error in result.errors)
    cli_report += "".join(f"\n  warning: {warning}" for warning in result.warnings)

    return {
        "data": {
            "valid": result.valid,
            "manifest": result.manifest,
            "errors": result.errors,
            "warnings": result.warnings,
        },
        "summary": {
            "valid": result.valid,
            "error_count": error_count,
            "warning_count": warning_count,
        },
        "cli_report": cli_report,
    }


def restore_cli_report(data: dict[str, Any]) -> str:
    """``db restore``'s report: what it did or would do, then each warning on its own line."""
    dry_run = bool(data.get("dry_run"))
    status = "DRY RUN: would restore" if dry_run else ("Restored" if data.get("restored") else "Restore skipped")
    warnings = data.get("warnings") if isinstance(data.get("warnings"), list) else []
    return f"{status} from {data.get('bundle_path')}" + "".join(f"\n  warning: {warning}" for warning in warnings)


def handle_restore(args, conn) -> dict[str, Any]:
    from finance_cli.backup import restore_backup
    from finance_cli.db import ledger_facts

    dry_run = not getattr(args, "yes", False)
    # The target ledger's tenant decides which bundles may replace it; an unmarked one has none yet.
    result = restore_backup(
        Path(args.file),
        dry_run=dry_run,
        conn=conn,
        expected_user_id=ledger_facts(conn).tenant_id,
    )
    data = {
        "restored": result.restored,
        "dry_run": result.dry_run,
        "bundle_path": str(result.bundle_path),
        "warnings": result.warnings,
    }
    return {
        "data": data,
        "summary": {
            "restored": result.restored,
            "dry_run": result.dry_run,
            "warning_count": len(result.warnings),
        },
        "cli_report": restore_cli_report(data),
    }


def handle_backup_prune(args, conn) -> dict[str, Any]:
    from finance_cli.backup import prune_backups

    user_id = _backup_user_id(args)
    result = prune_backups(conn, dry_run=not args.yes, data_dir=get_data_dir(), user_id=user_id)
    prefix = "DRY RUN: " if result.dry_run else ""
    return {
        "data": {
            "dry_run": result.dry_run,
            "kept": result.kept,
            "deleted": result.deleted,
            "deleted_paths": result.deleted_paths,
            "freed_bytes": result.freed_bytes,
            "scheduled_key_deletions": result.scheduled_key_deletions,
        },
        "summary": {
            "dry_run": result.dry_run,
            "kept": result.kept,
            "deleted": result.deleted,
            "freed_bytes": result.freed_bytes,
            "scheduled_key_deletions": result.scheduled_key_deletions,
        },
        "cli_report": (
            f"{prefix}Kept {result.kept}, deleted {result.deleted}, "
            f"freed {result.freed_bytes:,} bytes"
            + (
                f", scheduled key deletion for {result.scheduled_key_deletions} bundles"
                if result.scheduled_key_deletions
                else ""
            )
        ),
    }


def handle_status(args, conn) -> dict[str, Any]:
    txn_counts_row = conn.execute(
        """
        SELECT COUNT(*) AS total_count,
               SUM(CASE WHEN is_active = 1 THEN 1 ELSE 0 END) AS active_count,
               SUM(CASE WHEN is_active = 0 THEN 1 ELSE 0 END) AS inactive_count
          FROM transactions
        """
    ).fetchone()
    total_count = int(txn_counts_row["total_count"] or 0)
    active_count = int(txn_counts_row["active_count"] or 0)
    inactive_count = int(txn_counts_row["inactive_count"] or 0)

    date_range_row = conn.execute(
        "SELECT MIN(date) AS earliest, MAX(date) AS latest FROM transactions WHERE is_active = 1"
    ).fetchone()
    earliest = date_range_row["earliest"]
    latest = date_range_row["latest"]

    accounts_row = conn.execute("SELECT COUNT(*) AS account_count FROM accounts WHERE is_active = 1").fetchone()
    account_count = int(accounts_row["account_count"] or 0)

    uncategorized_row = conn.execute(
        "SELECT COUNT(*) AS uncategorized_count FROM transactions WHERE is_active = 1 AND category_id IS NULL"
    ).fetchone()
    uncategorized_count = int(uncategorized_row["uncategorized_count"] or 0)

    source_rows = conn.execute(
        """
        SELECT COALESCE(category_source, 'uncategorized') AS category_source,
               COUNT(*) AS count
          FROM transactions
         WHERE is_active = 1
         GROUP BY COALESCE(category_source, 'uncategorized')
         ORDER BY count DESC, category_source ASC
        """
    ).fetchall()
    source_distribution = [
        {"category_source": row["category_source"], "count": int(row["count"])}
        for row in source_rows
    ]

    category_rows = conn.execute(
        """
        SELECT COALESCE(c.name, 'Uncategorized') AS category_name,
               COUNT(*) AS count
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.is_active = 1
         GROUP BY COALESCE(c.name, 'Uncategorized')
         ORDER BY count DESC, category_name ASC
         LIMIT 15
        """
    ).fetchall()
    top_categories = [{"category_name": row["category_name"], "count": int(row["count"])} for row in category_rows]

    last_import_row = conn.execute("SELECT MAX(created_at) AS last_import_at FROM import_batches").fetchone()
    last_import_at = last_import_row["last_import_at"]

    payment_row = conn.execute(
        "SELECT COUNT(*) AS payment_count FROM transactions WHERE is_active = 1 AND is_payment = 1"
    ).fetchone()
    payment_count = int(payment_row["payment_count"] or 0)

    try:
        target = resolve_target(conn, year=getattr(args, "year", None))
    except Exception:
        target = {
            "db_path": str(_connected_main_db_path(conn) or ""),
            "storage_mode": "local",
            "txn_total": total_count,
            "env_source": "platform_default",
            "accounts": account_count,
            "source_mix": {},
            "candidate_data_dir": None,
            "next_step": None,
        }
    data = {
        "ledger_target": target,
        "transaction_counts": {
            "total": total_count,
            "active": active_count,
            "inactive": inactive_count,
        },
        "date_range": {
            "earliest": earliest,
            "latest": latest,
        },
        "active_account_count": account_count,
        "uncategorized_count": uncategorized_count,
        "payment_count": payment_count,
        "category_source_distribution": source_distribution,
        "top_categories": top_categories,
        "last_import_at": last_import_at,
    }
    cli_report_lines = [
        f"Active DB: {target.get('db_path')} ({target.get('storage_mode')}), txn_total={target.get('txn_total')}, env_source={target.get('env_source')}",
        "Database Status",
        "",
        f"  Transactions:  {active_count:,} active ({inactive_count:,} inactive)",
        f"  Date Range:    {earliest or '-'} to {latest or '-'}",
        f"  Accounts:      {account_count:,} active",
        f"  Uncategorized: {uncategorized_count:,}",
        f"  Payments:      {payment_count:,}",
        f"  Last Import:   {last_import_at or 'never'}",
    ]
    if top_categories:
        cli_report_lines.append("")
        cli_report_lines.append("Top Categories:")
        for cat in top_categories[:5]:
            cli_report_lines.append(f"  {cat['category_name']}: {cat['count']:,}")

    return {
        "data": data,
        "summary": {
            "total_transactions": total_count,
            "active_transactions": active_count,
            "active_accounts": account_count,
        },
        "cli_report": "\n".join(cli_report_lines),
    }
