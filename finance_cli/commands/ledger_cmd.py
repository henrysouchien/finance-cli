"""Ledger batch commands."""

from __future__ import annotations

import json
import shlex
from datetime import date
from pathlib import Path
from typing import Any

from ..ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, preview_plan, undo_batch
from .. import dedup, rulings, tax_bridge
from ..user_rules import load_rules


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("ledger", parents=[format_parent], help="Ledger batch commands")
    sub = parser.add_subparsers(dest="ledger_command", required=True)

    p_batches = sub.add_parser("batches", parents=[format_parent], help="List ledger batches")
    p_batches.add_argument("--op")
    p_batches.add_argument("--since")
    p_batches.add_argument("--status")
    p_batches.add_argument("--limit", type=int, default=50)
    p_batches.set_defaults(func=handle_batches, command_name="ledger.batches")

    p_show = sub.add_parser("show", parents=[format_parent], help="Show a ledger batch")
    p_show.add_argument("batch_id", nargs="?")
    p_show.add_argument("--id", dest="id_opt")
    p_show.set_defaults(func=handle_show, command_name="ledger.show")

    p_undo = sub.add_parser("undo", parents=[format_parent], help="Undo a ledger batch")
    p_undo.add_argument("batch_id", nargs="?")
    p_undo.add_argument("--id", dest="id_opt")
    p_undo.add_argument("--commit", action="store_true", default=False)
    p_undo.add_argument("--reason")
    p_undo.add_argument("--reuse-backup-minutes", type=int, default=10)
    p_undo.set_defaults(func=handle_undo, command_name="ledger.undo")

    p_apply = sub.add_parser("apply", parents=[format_parent], help="Preview or commit a ledger plan from file")
    p_apply.add_argument("--from-file", dest="from_file", required=True)
    p_apply.add_argument("--reason")
    p_apply.add_argument("--expect-plan", dest="expect_plan")
    p_apply.add_argument("--expect-rows", dest="expect_rows", type=int)
    p_apply.add_argument("--reuse-backup-minutes", type=int, default=10)
    p_apply.add_argument("--commit", action="store_true", default=False)
    p_apply.set_defaults(func=handle_apply, command_name="ledger.apply")

    p_replay = sub.add_parser(
        "replay-delta",
        parents=[format_parent],
        help="Preview or commit a `cashnerd replication compare --delta-out` delta into this ledger (undoable)",
    )
    p_replay.add_argument("delta_file", help="delta.json written by `cashnerd replication compare --delta-out`")
    p_replay.add_argument("--commit", action="store_true", default=False)
    p_replay.add_argument("--reason")
    p_replay.add_argument("--expect-plan", dest="expect_plan", help="Abort unless the plan_hash still equals this preview")
    p_replay.add_argument(
        "--accept-overlap", dest="accept_overlap", action="append", default=[], metavar="LOCAL_KEY[=REMOTE_KEY[:keep-remote]]",
        help="Treat this overlap candidate as one transaction. By default the replayed local row is kept and the remote row "
        "is retired as a dedup; the kept row takes over the remote row's Plaid id, so later Plaid updates land on it. "
        "With =REMOTE_KEY:keep-remote the remote row is kept instead. Name the remote key when the local row has several candidates",
    )
    p_replay.add_argument(
        "--reject-overlap", dest="reject_overlap", action="append", default=[], metavar="LOCAL_KEY",
        help="Treat this overlap candidate as a different transaction: both rows count. Undecided candidates are imported "
        "inactive with a replay-owned `overlap_pending:<remote key>` note line, listed by `compare`, until decided",
    )
    p_replay.add_argument(
        "--add-category", dest="add_category", action="append", default=[], metavar="LOCAL_ID=NAME",
        help="Resolve a category_missing conflict so compare converges: create the category on this ledger under the local id (undoable: recorded with the first replayed batch whose rows carry it, else the edit set)",
    )
    p_replay.add_argument("--reuse-backup-minutes", type=int, default=10)
    p_replay.set_defaults(func=handle_replay_delta, command_name="ledger.replay-delta")

    p_health = sub.add_parser("health", parents=[format_parent], help="Check whether the tax-year books are clean")
    p_health.add_argument("--year", type=int, required=True)
    p_health.set_defaults(func=handle_health, command_name="ledger.health")


def _row_dict(row) -> dict[str, Any]:
    try:
        return dict(row)
    except Exception:
        return {}


def _resolve_batch_id(args) -> str:
    batch_id = getattr(args, "batch_id", None) or getattr(args, "id_opt", None)
    if not batch_id:
        raise ValueError("batch_id is required")
    return str(batch_id)


def handle_batches(args, conn) -> dict[str, Any]:
    clauses: list[str] = []
    params: list[Any] = []
    if getattr(args, "op", None):
        clauses.append("op = ?")
        params.append(args.op)
    if getattr(args, "since", None):
        clauses.append("created_at >= ?")
        params.append(args.since)
    if getattr(args, "status", None):
        clauses.append("status = ?")
        params.append(args.status)
    limit = int(getattr(args, "limit", 50) or 50)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = conn.execute(
        f"SELECT * FROM ledger_batches {where} ORDER BY created_at DESC, id DESC LIMIT ?",
        (*params, limit),
    ).fetchall()
    batches = [_row_dict(r) for r in rows]
    for b in batches:
        # ensure json fields stay as strings for CLI consumers; keep raw
        pass
    return {
        "data": {"batches": batches, "count": len(batches)},
        "summary": {"count": len(batches)},
        "cli_report": f"{len(batches)} ledger batch(es)",
    }


def handle_show(args, conn) -> dict[str, Any]:
    batch_id = _resolve_batch_id(args)
    row = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (batch_id,)).fetchone()
    if row is None:
        raise ValueError(f"Unknown ledger batch: {batch_id}")
    batch = _row_dict(row)
    try:
        batch["selector"] = json.loads(batch.get("selector_json") or "{}")
    except Exception:
        batch["selector"] = {}
    rows = conn.execute(
        "SELECT * FROM ledger_batch_rows WHERE batch_id = ? ORDER BY seq ASC", (batch_id,)
    ).fetchall()
    row_dicts: list[dict[str, Any]] = []
    for r in rows:
        d = _row_dict(r)
        for key in ("old_json", "new_json"):
            raw = d.get(key)
            if isinstance(raw, str):
                try:
                    d[key.replace("_json", "")] = json.loads(raw)
                except Exception:
                    d[key.replace("_json", "")] = raw
            else:
                d[key.replace("_json", "")] = raw
        row_dicts.append(d)
    batch["rows"] = row_dicts
    return {
        "data": {"batch": batch, "rows": row_dicts},
        "summary": {"batch_id": batch_id, "rows": len(row_dicts)},
        "cli_report": f"Ledger batch {batch_id}: {len(row_dicts)} row(s), status={batch.get('status')}",
    }


def handle_undo(args, conn) -> dict[str, Any]:
    batch_id = _resolve_batch_id(args)
    commit = bool(getattr(args, "commit", False))
    result = undo_batch(
        conn,
        batch_id,
        commit=commit,
        reason=getattr(args, "reason", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
        reuse_backup_minutes=int(getattr(args, "reuse_backup_minutes", 10) or 0),
    )
    return {
        "data": result,
        "summary": {"batch_id": result.get("batch_id"), "target_batch_id": batch_id, "dry_run": result.get("dry_run")},
        "cli_report": (
            f"Undid ledger batch {batch_id} as {result.get('batch_id')}"
            if not result.get("dry_run")
            else f"Preview undo of ledger batch {batch_id}: {result.get('would_change')} row(s) would change"
        ),
    }


def _load_plan(args) -> LedgerPlan:
    path = Path(str(args.from_file)).expanduser()
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("plan file must contain a JSON object")
    rows_raw = payload.get("rows") or []
    rows: list[Any] = []
    for item in rows_raw:
        if isinstance(item, dict):
            table = item.get("table") or item.get("table_name")
            pk = item.get("pk", item.get("row_pk"))
            old = item.get("old", item.get("old_json"))
            new = item.get("new", item.get("new_json"))
            if isinstance(old, str):
                old = json.loads(old) if old else None
            if isinstance(new, str):
                new = json.loads(new) if new else None
            rows.append(LedgerRowChange(table_name=str(table), row_pk=pk, old=old, new=new))
        elif isinstance(item, (list, tuple)):
            table, pk, old, new = item
            rows.append(LedgerRowChange(table_name=str(table), row_pk=pk, old=old, new=new))
        else:
            raise ValueError("plan rows must be objects or [table, pk, old, new] arrays")
    reason = getattr(args, "reason", None) or payload.get("reason")
    return LedgerPlan(
        op=str(payload.get("op") or "ledger.apply"),
        selector=payload.get("selector") or {},
        reason=reason,
        rows=rows,
    )


def handle_apply(args, conn) -> dict[str, Any]:
    plan = _load_plan(args)
    if not getattr(args, "commit", False):
        result = preview_plan(plan, next_command=f"finance_cli ledger apply --from-file {args.from_file} --commit")
        return {
            "data": result,
            "summary": {"dry_run": True, "would_change": result.get("would_change")},
            "cli_report": f"Preview ledger plan {plan.op}: {result.get('would_change')} row(s), plan_hash={result.get('plan_hash')}",
        }
    result = commit_plan(
        conn,
        plan,
        expect_plan=getattr(args, "expect_plan", None),
        expect_rows=getattr(args, "expect_rows", None),
        reuse_backup_minutes=int(getattr(args, "reuse_backup_minutes", 10) or 0),
    )
    return {
        "data": result,
        "summary": {"batch_id": result.get("batch_id"), "dry_run": False},
        "cli_report": f"Committed ledger plan {plan.op} as {result.get('batch_id')} ({result.get('would_change')} row(s))",
    }


def handle_replay_delta(args, conn, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ledger_replay import load_delta, replay_delta

    delta_file = Path(str(args.delta_file)).expanduser()
    commit = bool(getattr(args, "commit", False))
    result = replay_delta(
        conn,
        load_delta(delta_file),
        commit=commit,
        reason=getattr(args, "reason", None),
        accept_overlap=getattr(args, "accept_overlap", None) or [],
        reject_overlap=getattr(args, "reject_overlap", None) or [],
        add_category=getattr(args, "add_category", None) or [],
        expect_plan=getattr(args, "expect_plan", None),
        rules_path=rules_path,
        surface=str(getattr(args, "surface", "cli") or "cli"),
        reuse_backup_minutes=int(getattr(args, "reuse_backup_minutes", 10) or 0),
    )
    edits = result["edits"]
    overlaps = result["overlaps"]
    counts = (
        f"{result['batches_to_replay']} batch(es) / {result['transactions_to_insert']} txn(s) to import, "
        f"{result['batches_present']} present, {result['batches_blocked']} blocked; edits apply={edits['apply']} "
        f"already_applied={edits['already_applied']} conflict={edits['conflict']}; overlaps unresolved={len(overlaps['unresolved'])} "
        f"(undecided={overlaps['undecided']} conflict={overlaps['conflict']}) merge={overlaps['merge']} "
        f"keep_remote={overlaps['keep_remote']} keep_both={overlaps['keep_both']} already_merged={overlaps['already_merged']}; "
        f"superseded={len(result['superseded']['entries'])} (apply={result['superseded']['apply']} "
        f"conflict={result['superseded']['conflict'] + result['superseded']['unproven']})"
    )
    if result.get("missing_categories"):
        ids = ", ".join(m["local_id"] for m in result["missing_categories"])
        counts += f"; missing categories: {ids} (--add-category LOCAL_ID=NAME creates them here under the local id)"
    if result["dry_run"]:
        report = f"[PREVIEW] replay {delta_file.name}: {counts}. plan_hash={result['plan_hash']}"
    elif not result.get("ledger_batches"):
        report = f"Nothing to replay from {delta_file.name}: {counts}"
    else:
        ids = ", ".join(b["ledger_batch_id"] for b in result["ledger_batches"])
        report = f"Replayed {delta_file.name}: {counts}. Ledger batches: {ids}"
    return {
        "data": result,
        "summary": {
            "dry_run": result["dry_run"],
            "would_change": result["would_change"],
            "batches_to_replay": result["batches_to_replay"],
            "transactions_to_insert": result["transactions_to_insert"],
            "edits_apply": edits["apply"],
            "edits_conflict": edits["conflict"],
            "overlaps_unresolved": len(overlaps["unresolved"]),
            "ledger_batches": [b["ledger_batch_id"] for b in result.get("ledger_batches") or []],
        },
        "cli_report": report,
    }


def compute_ledger_health(conn, year: int, rules_path: Path | None = None) -> dict[str, Any]:
    """Evaluate the deterministic, read-only books-clean gate for a tax year."""
    from .db_cmd import scan_seed_data

    start, end = date(year, 1, 1), date(year, 12, 31)
    bounds = (start.isoformat(), end.isoformat())
    checks: dict[str, dict[str, Any]] = {}
    blockers: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    def record(check_id, count, sample_ids, next_command, detail=None):
        check = {
            "ok": count == 0,
            "count": count,
            "sample_ids": sorted(set(sample_ids))[:20],
            "next": next_command,
        }
        checks[check_id] = check
        if count:
            blocker = {"id": check_id, **{key: value for key, value in check.items() if key != "ok"}}
            if detail is not None:
                blocker["detail"] = detail
            blockers.append(blocker)

    active = [dict(row) for row in conn.execute(
        """SELECT t.id, t.use_type, t.is_payment, t.category_id,
                  COALESCE(a.account_type_override, a.account_type, 'unknown') AS account_type,
                  EXISTS (SELECT 1 FROM transfer_links tl WHERE tl.status = 'matched'
                          AND (tl.leg_a_txn_id = t.id OR tl.leg_b_txn_id = t.id)) AS matched
             FROM transactions t LEFT JOIN accounts a ON a.id = t.account_id
            WHERE t.is_active = 1 AND t.date >= ? AND t.date <= ?
            ORDER BY t.id""", bounds,
    ).fetchall()]
    null_use = [row for row in active if row["is_payment"] == 0 and not row["matched"] and row["use_type"] is None]
    account_types: dict[str, int] = {}
    for row in null_use:
        key = row["account_type"]
        account_types[key] = account_types.get(key, 0) + 1
    record(
        "null_use_type_active", len(null_use), [row["id"] for row in null_use],
        f'finance_cli txn set-use-type --from {bounds[0]} --to {bounds[1]} --current NULL '
        '--use-type Personal --reason "classify missing use type"',
        {"by_account_type": dict(sorted(account_types.items()))},
    )

    review = [dict(row) for row in conn.execute(
        """SELECT tl.id, tl.evidence FROM transfer_links tl
            WHERE tl.status = 'review' AND EXISTS (
                SELECT 1 FROM transactions t
                 WHERE (t.id = tl.leg_a_txn_id OR t.id = tl.leg_b_txn_id)
                   AND t.date >= ? AND t.date <= ?)
            ORDER BY tl.id""", bounds,
    ).fetchall()]
    missing_processors = _missing_processor_sources(conn, year, bounds)
    record(
        "transfer_unpaired", len(review) + len(missing_processors),
        [row["id"] for row in review] + [f"processor:{name}" for name in missing_processors],
        f"finance_cli txn transfers review --year {year}",
        {"review_links": review, "counterpart_not_ingested": missing_processors},
    )
    counted = [row["id"] for row in active if row["matched"] and row["is_payment"] == 0]
    record("transfer_linked_counted", len(counted), counted, f"finance_cli txn transfers review --year {year}")

    has_decisions = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'dedup_pair_decisions'"
    ).fetchone() is not None
    decisions = {
        tuple(sorted((row["txn_a"], row["txn_b"])))
        for row in conn.execute("SELECT txn_a, txn_b FROM dedup_pair_decisions")
    } if has_decisions else set()
    unresolved = [
        match for match in dedup.find_cross_format_duplicates(conn, date_from=bounds[0], date_to=bounds[1]).matches
        if match.tier in {"auto", "likely", "review"}
        and tuple(sorted((match.keep_id, match.remove_id))) not in decisions
    ]
    record(
        "dedup_unresolved", len(unresolved),
        [txn_id for match in unresolved for txn_id in (match.keep_id, match.remove_id)],
        f"finance_cli dedup cross-format --from {bounds[0]} --to {bounds[1]} --explain",
    )

    memory_columns = {row["name"] for row in conn.execute("PRAGMA table_info(vendor_memory)")}
    confirmed_column = "is_confirmed" if "is_confirmed" in memory_columns else "confirmed"
    # Legacy memory has no source column: unconfirmed rows are the AI proposal path.
    source_filter = " AND source = 'ai'" if "source" in memory_columns else ""
    memory_ids = [row["id"] for row in conn.execute(
        f"SELECT id FROM vendor_memory WHERE {confirmed_column} = 0 "
        f"AND COALESCE(is_enabled, 1) = 1{source_filter} ORDER BY id"
    )]
    split_rules = load_rules(path=rules_path).split_rules
    record(
        "rules_armed_unconfirmed", len(memory_ids) + len(split_rules), memory_ids,
        'finance_cli rules migrate-splits --commit --reason "migrate split rules"' if split_rules
        else f"finance_cli cat memory confirm {shlex.quote(str(memory_ids[0]))}" if memory_ids
        else "finance_cli cat memory list",
        {"unconfirmed_memory": len(memory_ids), "yaml_split_rules": len(split_rules)},
    )
    proposed = [row["id"] for row in conn.execute(
        """SELECT id FROM rulings WHERE status = 'proposed'
            AND (effective_from IS NULL OR effective_from <= ?)
            AND (effective_to IS NULL OR effective_to >= ?) ORDER BY id""",
        (bounds[1], bounds[0]),
    )]
    record(
        "rulings_proposed_pending", len(proposed), proposed,
        'finance_cli rulings confirm --all-proposed --reason "confirm proposed rulings" --commit',
    )
    conflicts = rulings.match_rulings_for_year(conn, year)["conflicts"]
    record(
        "ruling_conflicts", len(conflicts), [conflict["transaction_id"] for conflict in conflicts],
        f"finance_cli rulings preview --year {year}", conflicts,
    )

    seed_scan = scan_seed_data(conn, year=year)
    seed_candidates = [
        {"table": table, "id": row["id"]}
        for table in ("contractors", "mileage_log") for row in seed_scan[table]
        if table != "contractors" or row["is_active"] == 1
    ]
    if seed_candidates:
        warnings.append({
            "id": "seed_candidates",
            "count": len(seed_candidates),
            "sample_ids": sorted({row["id"] for row in seed_candidates})[:20],
            "next": f"finance_cli db seed scan --year {year}",
            "detail": seed_candidates,
        })
    seed_ids = []
    for table in ("contractors", "mileage_log"):
        where = " AND is_active = 1" if table == "contractors" else " AND tax_year = ?"
        params = () if table == "contractors" else (year,)
        seed_ids.extend(row["id"] for row in conn.execute(
            f"SELECT id FROM {table} WHERE data_origin IN ('seed', 'demo'){where}", params,
        ))
    record(
        "seed_rows", len(seed_ids), seed_ids,
        f'finance_cli db seed purge --year {year} --commit --reason "purge seed data"',
    )
    unmapped = tax_bridge.schedule_c_unmapped_rows(conn, start=start, end=end, tax_year=year)
    # The canonical helper groups categories, so use its row loader for sample IDs.
    unmapped_categories = {row["category_name"] for row in unmapped}
    unmapped_ids = [
        row["row_id"] for row in tax_bridge._business_rows(conn, start=start, end=end, tax_year=year)
        if row["category_name"] in unmapped_categories
    ] if unmapped else []
    record(
        "schedule_c_unmapped", sum(row["txn_count"] for row in unmapped), unmapped_ids,
        f"finance_cli tax map rollover --to {year}", unmapped,
    )
    uncategorized = [row["id"] for row in active if row["use_type"] == "Business"
                     and row["is_payment"] == 0 and row["category_id"] is None]
    record(
        "uncategorized_business", len(uncategorized), uncategorized,
        f"finance_cli txn list --use-type Business --from {bounds[0]} --to {bounds[1]}",
    )
    return {"ok": not blockers, "year": year, "blockers": blockers, "warnings": warnings, "checks": checks}


def _missing_processor_sources(conn, year: int, bounds: tuple[str, str]) -> list[str]:
    """An inventory row alone is not evidence that processor activity was ingested."""
    platforms: set[str] = set()

    def platform_key(value: Any) -> str:
        if isinstance(value, dict):
            value = value.get("name") or value.get("platform")
        return "".join(char for char in str(value or "").casefold() if char.isalnum())

    for row in conn.execute(
        """SELECT value_json FROM tax_profile WHERE tax_year = ? AND fact_key = 'business.revenue_platforms'
            AND supersedes_id IS NULL AND status NOT IN ('unknown', 'declined')""", (year,),
    ):
        platforms.update(key for value in (json.loads(row["value_json"]) or []) if (key := platform_key(value)))
    covered: set[str] = set()
    for row in conn.execute(
        """SELECT s.institution_name FROM tax_sources s
            WHERE s.tax_year = ? AND s.kind IN ('payment_processor', 'platform', 'wallet')
              AND s.status IN ('active', 'closed') AND (
                EXISTS (SELECT 1 FROM tax_source_evidence e WHERE e.source_id = s.id
                         AND e.supersedes_id IS NULL AND (
                            (e.evidence_kind = 'activity_export' AND e.state IN ('acquired', 'reconciled'))
                            OR (e.evidence_kind = 'statement_month' AND e.state = 'reconciled')))
                OR EXISTS (SELECT 1 FROM tax_source_accounts sa JOIN transactions t ON t.account_id = sa.account_id
                            WHERE sa.source_id = s.id AND t.is_active = 1 AND t.date >= ? AND t.date <= ?))""",
        (year, *bounds),
    ):
        covered.add(platform_key(row["institution_name"]))
    return sorted(platforms - covered)


def handle_health(args, conn, rules_path: Path | None = None) -> dict[str, Any]:
    result = compute_ledger_health(conn, args.year, rules_path=rules_path)
    return {
        "data": result,
        "summary": {"year": result["year"], "ok": result["ok"], "blockers": len(result["blockers"])},
        "cli_report": f"Ledger health {result['year']}: "
                      + ("books clean" if result["ok"] else f"{len(result['blockers'])} blocker(s)"),
    }
