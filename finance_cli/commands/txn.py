"""Transaction commands."""

from __future__ import annotations

import json
import re
import shlex
import sqlite3
import uuid
from datetime import date as _date
from pathlib import Path
from typing import Any

from finance_cli.exceptions import NotFoundError, ValidationError

from ..categorizer import normalize_description
from ..importers import import_csv, import_income_csv
from ..ledger_guard import (
    require_reason,
    STALE_PLAN,
    LedgerPlan,
    LedgerRowChange,
    canonical_mutation_envelope,
    commit_plan,
    count_key,
    preview_plan,
    record_inserts,
    resolve_backup,
    write_counts,
)
from ..models import dollars_to_cents
from ..rulings import RulesOnImport, rule_effects_in_words
from ..use_type_plan import (
    _ID_CHUNK,
    _matched_transfer_link_id,
    _table_exists,
    build_use_type_plan,
    make_decision,
    use_type_applies_sql,
)
from ..user_rules import load_rules, match_keyword_rule
from .. import txn_evidence
from .account_cmd import _fetch_account_or_raise
from .common import fmt_dollars, get_category_id_by_name, today_iso, txn_row_to_dict

_TRANSFER_KINDS: tuple[str, ...] = ("own_account", "card_payment", "processor_payout", "wallet_funding")

_DEFAULT_FIELDS: tuple[str, ...] = (
    "id",
    "date",
    "description",
    "amount_cents",
    "category_id",
    "category_source",
    "use_type",
    "is_payment",
    "is_reviewed",
    "is_recurring",
    "source",
    "account_id",
    "project_id",
    "notes",
    "source_category",
)

_VERBOSE_FIELDS: tuple[str, ...] = (
    *_DEFAULT_FIELDS,
    "plaid_txn_id",
    "dedupe_key",
    "category_confidence",
    "category_rule_id",
    "raw_plaid_json",
    "split_group_id",
    "parent_transaction_id",
    "split_pct",
    "split_note",
    "is_active",
    "removed_at",
    "inactive_reason",
    "created_at",
    "updated_at",
)

_LIST_EXTRA_FIELDS: tuple[str, ...] = ("category_name", "project_name", "amount")
_LIST_FIELD_CHOICES: tuple[str, ...] = (*_VERBOSE_FIELDS, *_LIST_EXTRA_FIELDS)

# One default per `txn list` parser dest, so callers that build a partial namespace (MCP, tests)
# resolve the same filter set the parser does. Parity with `register()` is asserted in test_cli_mcp_parity.py.
_LIST_DEFAULTS: dict[str, Any] = {
    "date_from": None,
    "date_to": None,
    "category": None,
    "uncategorized": False,
    "unreviewed": False,
    "project": None,
    "verbose": False,
    "limit": 50,
    "offset": 0,
    "account_id": None,
    "use_type": None,
    "source": None,
    "is_payment": None,
    "include_inactive": False,
    "fields": None,
    "ids": None,
    "ids_file": None,
}


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("txn", parents=[format_parent], help="Transaction commands")
    txn_sub = parser.add_subparsers(dest="txn_command", required=True)

    p_list = txn_sub.add_parser("list", parents=[format_parent], help="List transactions")
    p_list.add_argument("--from", dest="date_from")
    p_list.add_argument("--to", dest="date_to")
    p_list.add_argument("--category")
    p_list.add_argument("--uncategorized", action="store_true")
    p_list.add_argument("--unreviewed", action="store_true")
    p_list.add_argument("--project")
    p_list.add_argument("--verbose", action="store_true")
    p_list.add_argument("--limit", type=int, default=50)
    p_list.add_argument("--offset", type=int, default=0)
    p_list.add_argument("--account-id", dest="account_id", help="Only transactions on this account id")
    p_list.add_argument(
        "--use-type",
        dest="use_type",
        help="Filter by use_type: Business, Personal, or NULL (unclassified); card payments and matched "
        "transfer legs have no use type and are not listed",
    )
    p_list.add_argument("--source", help="Only transactions from this source (plaid, csv_import, manual, ...)")
    p_list.add_argument(
        "--is-payment",
        dest="is_payment",
        nargs="?",
        const="1",
        default=None,
        help="Filter by is_payment: 1/true or 0/false (bare flag means 1)",
    )
    p_list.add_argument(
        "--include-inactive",
        dest="include_inactive",
        action="store_true",
        help="Include inactive transactions (is_active = 0)",
    )
    p_list.add_argument(
        "--fields",
        help=f"Comma-separated fields to return, any of: {', '.join(_LIST_FIELD_CHOICES)}",
    )
    p_list.add_argument("--ids", help="Comma-separated transaction ids")
    p_list.add_argument("--ids-file", dest="ids_file", help="JSON list or newline-separated file of transaction ids")
    p_list.set_defaults(func=handle_list, command_name="txn.list")

    p_show = txn_sub.add_parser("show", parents=[format_parent], help="Show transaction")
    p_show.add_argument("id")
    p_show.set_defaults(func=handle_show, command_name="txn.show")

    p_explain = txn_sub.add_parser("explain", parents=[format_parent], help="Explain transaction categorization")
    p_explain.add_argument("id")
    p_explain.set_defaults(func=handle_explain, command_name="txn.explain")

    p_search = txn_sub.add_parser("search", parents=[format_parent], help="FTS transaction search")
    p_search.add_argument("--query", required=True)
    p_search.add_argument("--category", default=None, help="Filter by category name")
    p_search.add_argument("--limit", type=int, default=None, help="Return at most this many matches")
    p_search.set_defaults(func=handle_search, command_name="txn.search")

    p_cat = txn_sub.add_parser(
        "categorize",
        parents=[format_parent],
        help="Categorize transaction(s); bulk modes preview by default and need --commit",
    )
    p_cat.add_argument("txn_id", nargs="?")
    p_cat.add_argument("--category")
    p_cat.add_argument("--use-type", dest="use_type", help="Also set use_type: Business, Personal, or NULL")
    p_cat.add_argument("--remember", action="store_true")
    p_cat.add_argument("--bulk", action="store_true")
    p_cat.add_argument("--ids")
    p_cat.add_argument("--ids-file", dest="ids_file", help="JSON list or newline-separated file of transaction ids")
    p_cat.add_argument("--from", dest="date_from")
    p_cat.add_argument("--to", dest="date_to")
    p_cat.add_argument("--query")
    p_cat.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_cat.add_argument(
        "--commit",
        action="store_true",
        help="Bulk: write the previewed plan (required). Single id: accepted, writing is the default",
    )
    p_cat.add_argument("--reason", help="Reason for the change (bulk commit; required for NULL/--allow-transfer)")
    p_cat.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from the bulk preview")
    p_cat.add_argument("--expect-rows", dest="expect_rows", type=int, help="Expected number of changed rows")
    p_cat.add_argument("--include-reviewed", dest="include_reviewed", action="store_true")
    p_cat.add_argument("--include-splits", dest="include_splits", action="store_true")
    p_cat.add_argument("--allow-transfer", dest="allow_transfer", action="store_true")
    p_cat.set_defaults(func=handle_categorize, command_name="txn.categorize", _dual_path_leaf=True)

    p_sut = txn_sub.add_parser(
        "set-use-type",
        parents=[format_parent],
        help="Preview or commit use_type edits on existing transactions (undoable); filters select the rows "
        "`txn list --use-type` shows (never card payments or matched transfer legs)",
    )
    p_sut.add_argument("--ids", help="Comma-separated transaction ids")
    p_sut.add_argument("--ids-file", dest="ids_file", help="JSON list or newline-separated file of transaction ids")
    p_sut.add_argument("--from", dest="date_from", help="Start date (YYYY-MM-DD)")
    p_sut.add_argument("--to", dest="date_to", help="End date (YYYY-MM-DD)")
    p_sut.add_argument("--account-id", dest="account_id", help="Only transactions on this account id")
    p_sut.add_argument("--category", help="Only transactions currently in this category name")
    p_sut.add_argument("--query", help="Description LIKE pattern (* is a wildcard)")
    p_sut.add_argument("--source", help="Only transactions from this source")
    p_sut.add_argument("--current", help="Only rows whose use_type is NULL, Business, or Personal")
    p_sut.add_argument("--from-file", dest="from_file", help="Decisions file (schema ledger-decisions/v1)")
    p_sut.add_argument("--use-type", dest="use_type", help="Target use_type: Business, Personal, or NULL")
    p_sut.add_argument("--reason", help="Reason for the change (required with --commit and for NULL)")
    p_sut.add_argument("--include-reviewed", dest="include_reviewed", action="store_true")
    p_sut.add_argument("--include-splits", dest="include_splits", action="store_true")
    p_sut.add_argument("--allow-transfer", dest="allow_transfer", action="store_true")
    p_sut.add_argument("--commit", action="store_true", help="Write (default is preview)")
    p_sut.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_sut.add_argument("--expect-rows", dest="expect_rows", type=int, help="Expected number of changed rows")
    p_sut.set_defaults(func=handle_set_use_type, command_name="txn.set-use-type")

    p_edit = txn_sub.add_parser("edit", parents=[format_parent], help="Edit a transaction")
    p_edit.add_argument("id")
    p_edit.add_argument("--amount")
    p_edit.add_argument("--date")
    p_edit.add_argument("--description")
    p_edit.add_argument("--notes")
    p_edit.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_edit.set_defaults(func=handle_edit, command_name="txn.edit", _dual_path_leaf=True)

    p_deactivate = txn_sub.add_parser(
        "deactivate",
        parents=[format_parent],
        help="Deactivate transaction(s); one id commits, several ids preview by default and need --commit",
    )
    p_deactivate.add_argument("id", nargs="?", help="Transaction id (several ids: use --ids/--ids-file)")
    p_deactivate.add_argument("--ids", help="Comma-separated transaction ids (multi-id: preview by default)")
    p_deactivate.add_argument(
        "--ids-file", dest="ids_file", help="JSON list or newline-separated file of transaction ids"
    )
    p_deactivate.add_argument("--reason", help="Reason recorded on the ledger batch (multi-id commit)")
    p_deactivate.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_deactivate.add_argument(
        "--commit",
        action="store_true",
        help="Multi-id: write the previewed plan (required). Single id: accepted, writing is the default",
    )
    p_deactivate.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from the multi-id preview")
    p_deactivate.add_argument(
        "--expect-rows", dest="expect_rows", type=int, help="Expected number of rows to deactivate (multi-id)"
    )
    p_deactivate.set_defaults(func=handle_deactivate, command_name="txn.deactivate", _dual_path_leaf=True)

    p_tag = txn_sub.add_parser("tag", parents=[format_parent], help="Tag transaction with a project")
    p_tag.add_argument("id")
    p_tag.add_argument("--project", required=True)
    p_tag.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_tag.set_defaults(func=handle_tag, command_name="txn.tag", _dual_path_leaf=True)

    p_review = txn_sub.add_parser("review", parents=[format_parent], help="Mark reviewed")
    p_review.add_argument(
        "txn_id",
        nargs="?",
        help="Transaction id, or comma-separated ids marked together (all or none)",
    )
    p_review.add_argument("--all-today", action="store_true")
    p_review.add_argument("--before", help="Review all transactions before this date (YYYY-MM-DD)")
    p_review.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_review.set_defaults(func=handle_review, command_name="txn.review", _dual_path_leaf=True)

    p_add = txn_sub.add_parser("add", parents=[format_parent], help="Add manual transaction")
    p_add.add_argument("--date", required=True)
    p_add.add_argument("--description", required=True)
    p_add.add_argument("--amount", required=True)
    p_add.add_argument("--category")
    p_add.add_argument("--account-id", dest="account_id", help="Account id the transaction belongs to")
    p_add.set_defaults(func=handle_add, command_name="txn.add")

    p_coverage = txn_sub.add_parser("coverage", parents=[format_parent], help="Show data coverage by account")
    p_coverage.add_argument("--from", dest="date_from", help="Start of analysis window")
    p_coverage.add_argument("--to", dest="date_to", help="End of analysis window")
    p_coverage.set_defaults(func=handle_coverage, command_name="txn.coverage")

    p_import = txn_sub.add_parser("import", parents=[format_parent], help="Import CSV/PDF transactions")
    p_import.add_argument("--file")
    p_import.add_argument("--source")
    p_import.add_argument("--income-source")
    p_import.add_argument("--dry-run", action="store_true")
    p_import.add_argument(
        "--account-type",
        choices=["checking", "savings", "credit_card"],
        help="The account type for rows without an Account Type column",
    )
    p_import.set_defaults(func=handle_import, command_name="txn.import")

    txn_evidence.register(txn_sub, format_parent)

    p_transfers = txn_sub.add_parser(
        "transfers",
        parents=[format_parent],
        help="Pair transfer, card-payment, and payout legs (never deletes)",
    )
    transfers_sub = p_transfers.add_subparsers(dest="transfers_command", required=True)

    p_tr_detect = transfers_sub.add_parser(
        "detect", parents=[format_parent], help="Preview or commit transfer pairing"
    )
    p_tr_detect.add_argument("--year", type=int, help="Calendar year to scan")
    p_tr_detect.add_argument("--from", dest="date_from", help="Start date (YYYY-MM-DD); overrides --year")
    p_tr_detect.add_argument("--to", dest="date_to", help="End date (YYYY-MM-DD); overrides --year")
    p_tr_detect.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_tr_detect.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_tr_detect.add_argument("--commit", action="store_true", help="Write links (default is dry-run preview)")
    p_tr_detect.set_defaults(func=handle_transfers_detect, command_name="txn.transfers.detect")

    p_tr_review = transfers_sub.add_parser("review", parents=[format_parent], help="List the transfer review queue")
    p_tr_review.add_argument("--year", type=int, help="Only items whose first leg is in this year")
    p_tr_review.set_defaults(func=handle_transfers_review, command_name="txn.transfers.review")

    p_tr_link = transfers_sub.add_parser(
        "link", parents=[format_parent], help="Link two legs (or a leg and an external payout ref)"
    )
    p_tr_link.add_argument("--a", required=True, help="First leg transaction id")
    p_tr_link.add_argument("--b", help="Second leg transaction id")
    p_tr_link.add_argument("--external-ref", dest="external_ref", help="External payout reference (e.g. po_123)")
    p_tr_link.add_argument("--kind", choices=_TRANSFER_KINDS, help="Link kind (derived when omitted)")
    p_tr_link.add_argument("--reason", required=True, help="Reason for the link")
    p_tr_link.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from a --dry-run")
    p_tr_link.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_tr_link.add_argument("--commit", action="store_true", help="Write (this is the default)")
    p_tr_link.set_defaults(func=handle_transfers_link, command_name="txn.transfers.link", _dual_path_leaf=True)

    p_tr_reject = transfers_sub.add_parser(
        "reject", parents=[format_parent], help="Reject a proposed pair; it is never re-proposed"
    )
    p_tr_reject.add_argument("link_id", nargs="?", help="Review link id")
    p_tr_reject.add_argument("--a", help="First leg id (reject a pair without a link id)")
    p_tr_reject.add_argument("--b", help="Second leg id (reject a pair without a link id)")
    p_tr_reject.add_argument("--reason", required=True, help="Reason for the rejection")
    p_tr_reject.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from a --dry-run")
    p_tr_reject.add_argument("--dry-run", action="store_true", help="Preview without writing")
    p_tr_reject.add_argument("--commit", action="store_true", help="Write (this is the default)")
    p_tr_reject.set_defaults(func=handle_transfers_reject, command_name="txn.transfers.reject", _dual_path_leaf=True)

    p_tr_unlink = transfers_sub.add_parser(
        "unlink", parents=[format_parent], help="Preview or delete a link and restore its legs"
    )
    p_tr_unlink.add_argument("link_id")
    p_tr_unlink.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_tr_unlink.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_tr_unlink.add_argument("--commit", action="store_true", help="Write (default is dry-run preview)")
    p_tr_unlink.set_defaults(func=handle_transfers_unlink, command_name="txn.transfers.unlink")

    p_tr_pattern = transfers_sub.add_parser(
        "pattern", parents=[format_parent], help="Inspect or extend transfer descriptor patterns"
    )
    pattern_sub = p_tr_pattern.add_subparsers(dest="transfers_pattern_command", required=True)

    p_tr_pattern_add = pattern_sub.add_parser(
        "add", parents=[format_parent], help="Preview or add a per-user descriptor pattern"
    )
    p_tr_pattern_add.add_argument("--kind", required=True, choices=_TRANSFER_KINDS)
    p_tr_pattern_add.add_argument("--contains", required=True, help="Case-insensitive descriptor substring")
    p_tr_pattern_add.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_tr_pattern_add.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_tr_pattern_add.add_argument("--commit", action="store_true", help="Write (default is dry-run preview)")
    p_tr_pattern_add.set_defaults(func=handle_transfers_pattern_add, command_name="txn.transfers.pattern.add")

    p_tr_pattern_list = pattern_sub.add_parser("list", parents=[format_parent], help="List effective patterns")
    p_tr_pattern_list.set_defaults(func=handle_transfers_pattern_list, command_name="txn.transfers.pattern.list")

    p_tr_migrate = transfers_sub.add_parser(
        "migrate-stripe-dedup",
        parents=[format_parent],
        help="Preview or re-activate and link deposits the old Stripe dedup deactivated",
    )
    p_tr_migrate.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_tr_migrate.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_tr_migrate.add_argument("--commit", action="store_true", help="Write (default is dry-run preview)")
    p_tr_migrate.set_defaults(
        func=handle_transfers_migrate_stripe_dedup, command_name="txn.transfers.migrate-stripe-dedup"
    )


def _project_id_by_name(conn: sqlite3.Connection, project_name: str) -> str:
    row = conn.execute("SELECT id FROM projects WHERE name = ?", (project_name,)).fetchone()
    if row:
        return row["id"]

    project_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO projects (id, name, is_active) VALUES (?, ?, 1)",
        (project_id, project_name),
    )
    return project_id


def handle_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    if args.limit < 1:
        raise ValidationError("--limit must be >= 1")
    if args.offset < 0:
        raise ValidationError("--offset must be >= 0")

    for key, default in _LIST_DEFAULTS.items():
        vars(args).setdefault(key, default)

    where = [] if args.include_inactive else ["t.is_active = 1"]
    params: list[Any] = []

    if args.date_from:
        where.append("t.date >= ?")
        params.append(args.date_from)
    if args.date_to:
        where.append("t.date <= ?")
        params.append(args.date_to)
    if args.uncategorized:
        where.append("t.category_id IS NULL")
    if args.unreviewed:
        where.append("t.is_reviewed = 0")
    if args.category:
        where.append("c.name = ?")
        params.append(args.category)
    if args.account_id:
        where.append("t.account_id = ?")
        params.append(args.account_id)
    if args.use_type is not None and str(args.use_type).strip():
        parsed_use_type = _parse_use_type(args.use_type)
        where.append(use_type_applies_sql(conn))
        if parsed_use_type is None:
            where.append("t.use_type IS NULL")
        else:
            where.append("t.use_type = ?")
            params.append(parsed_use_type)
    if args.source:
        where.append("t.source = ?")
        params.append(args.source)
    if args.is_payment is not None and str(args.is_payment).strip() != "":
        where.append("t.is_payment = ?")
        params.append(_parse_bool_flag(args.is_payment, flag="--is-payment"))
    if args.project:
        where.append("p.name = ?")
        params.append(args.project)
    ids = _split_ids(args.ids)
    if args.ids_file:
        ids.extend(_read_ids_file(args.ids_file))
    if ids:
        where.append("t.id IN (SELECT value FROM json_each(?))")
        params.append(json.dumps(list(dict.fromkeys(ids))))

    requested_fields = _parse_list_fields(args.fields)
    if requested_fields is None:
        selected_fields = _VERBOSE_FIELDS if args.verbose else _DEFAULT_FIELDS
    else:
        # amount_cents feeds the totals; id/date/description feed the cli_report.
        needed = {
            *(field for field in requested_fields if field in _VERBOSE_FIELDS), "id", "amount_cents", "date", "description",
        }
        selected_fields = tuple(field for field in _VERBOSE_FIELDS if field in needed)
    select_clause = ", ".join(f"t.{field}" for field in selected_fields)
    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    base_query = f"""
        FROM transactions t
        LEFT JOIN categories c ON c.id = t.category_id
        LEFT JOIN projects p ON p.id = t.project_id
        {where_sql}
    """

    total_count = int(
        conn.execute(
            f"SELECT COUNT(*) AS total_count {base_query}",
            tuple(params),
        ).fetchone()["total_count"]
        or 0
    )

    query = f"""
        SELECT {select_clause}, c.name AS category_name, p.name AS project_name
        {base_query}
        ORDER BY t.date DESC, t.created_at DESC
        LIMIT ? OFFSET ?
    """
    rows = conn.execute(query, tuple([*params, args.limit, args.offset])).fetchall()
    txns = [txn_row_to_dict(row) for row in rows]
    total_cents = sum(int(row["amount_cents"]) for row in rows)
    returned_count = len(txns)
    has_more = args.offset + returned_count < total_count

    # Every row the query returned (``--limit`` bounds it), so the count below is the count shown.
    cli_lines = []
    for row in txns:
        desc = (row.get("description") or "")[:22].ljust(22)
        cat = (row.get("category_name") or "\u2014")[:16].ljust(16)
        amt = fmt_dollars(abs(row["amount"]))
        sign = "-" if row["amount"] < 0 else ""
        # The id is what every follow-up command (`txn categorize <id>`, `--ids`) takes.
        cli_lines.append(f"{row['id']}  {row['date']}  {desc}  {cat}  {sign}{amt:>10s}")
    cli_report = "\n".join(cli_lines) if cli_lines else "No transactions"

    if txns:
        cli_report = f"{cli_report}\nreturned={returned_count} total={total_count}"
        if has_more:
            cli_report += (
                f"; the next rows: the same command with --offset {args.offset + returned_count}"
                f" (or a higher --limit)"
            )

    output_txns = (
        txns if requested_fields is None else [{field: txn[field] for field in requested_fields} for txn in txns]
    )

    return {
        "data": {
            "transactions": output_txns,
            "pagination": {
                "total_count": total_count,
                "limit": int(args.limit),
                "offset": int(args.offset),
                "has_more": has_more,
            },
        },
        "summary": {
            "total_transactions": returned_count,
            "total_amount": total_cents / 100,
            "total_count": total_count,
            "returned": returned_count,
        },
        "cli_report": cli_report,
    }


def handle_show(args, conn: sqlite3.Connection) -> dict[str, Any]:
    row = conn.execute(
        """
        SELECT t.*, c.name AS category_name, p.name AS project_name
        FROM transactions t
        LEFT JOIN categories c ON c.id = t.category_id
        LEFT JOIN projects p ON p.id = t.project_id
        WHERE t.id = ?
        """,
        (args.id,),
    ).fetchone()
    if not row:
        raise NotFoundError(f"Transaction {args.id} not found")

    txn = txn_row_to_dict(row)
    evidence = txn_evidence.linked_evidence(conn, txn["id"])
    return {
        "data": {"transaction": txn, "evidence": evidence},
        "summary": {"total_transactions": 1, "total_amount": txn["amount"]},
        "cli_report": "\n".join(
            [
                f"{txn['id']} | {txn['date']} | {txn['description']} | {txn['amount']:.2f}",
                *txn_evidence.evidence_lines(txn["id"], evidence),
            ]
        ),
    }


def handle_explain(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    row = conn.execute(
        """
        SELECT t.id,
               t.date,
               t.description,
               t.amount_cents,
               t.category_source,
               t.category_confidence,
               t.category_rule_id,
               t.source_category,
               c.name AS category_name
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.id = ?
        """,
        (args.id,),
    ).fetchone()
    if not row:
        raise NotFoundError(f"Transaction {args.id} not found")

    txn = txn_row_to_dict(row)
    category_source = row["category_source"]
    category_rule_id = row["category_rule_id"]

    vendor_memory_rule = None
    if category_rule_id:
        rule_row = conn.execute(
            """
            SELECT vm.id,
                   vm.description_pattern,
                   vm.use_type,
                   vm.is_confirmed,
                   vm.match_count,
                   vm.priority,
                   c.name AS category_name
              FROM vendor_memory vm
              LEFT JOIN categories c ON c.id = vm.category_id
             WHERE vm.id = ?
            """,
            (category_rule_id,),
        ).fetchone()
        if rule_row:
            vendor_memory_rule = {
                "id": rule_row["id"],
                "description_pattern": rule_row["description_pattern"],
                "use_type": rule_row["use_type"],
                "is_confirmed": bool(int(rule_row["is_confirmed"] or 0)),
                "match_count": int(rule_row["match_count"] or 0),
                "priority": int(rule_row["priority"] or 0),
                "category_name": rule_row["category_name"],
            }

    keyword_rule_match = None
    if category_source == "keyword_rule":
        keyword_match = match_keyword_rule(txn["description"], load_rules(path=rules_path))
        if keyword_match:
            keyword_rule_match = {
                "matched_keyword": keyword_match.matched_keyword,
                "category": keyword_match.category,
                "use_type": keyword_match.use_type,
                "rule_index": keyword_match.rule_index,
            }

    ai_reasoning = None
    if category_source == "ai":
        ai_row = conn.execute(
            """
            SELECT provider, model, category_name, use_type, confidence, reasoning, created_at
              FROM ai_categorization_log
             WHERE transaction_id = ?
             ORDER BY created_at DESC
             LIMIT 1
            """,
            (args.id,),
        ).fetchone()
        if ai_row:
            ai_reasoning = {
                "provider": ai_row["provider"],
                "model": ai_row["model"],
                "category_name": ai_row["category_name"],
                "use_type": ai_row["use_type"],
                "confidence": ai_row["confidence"],
                "reasoning": ai_row["reasoning"],
                "created_at": ai_row["created_at"],
            }

    data = {
        "transaction": txn,
        "final_category": row["category_name"],
        "category_source": category_source,
        "category_confidence": row["category_confidence"],
        "category_rule_id": category_rule_id,
        "source_category": row["source_category"],
        "vendor_memory_rule": vendor_memory_rule,
        "keyword_rule_match": keyword_rule_match,
        "ai_reasoning": ai_reasoning,
    }

    lines = [
        f"Transaction: {txn['id']}",
        f"Final category: {row['category_name'] or 'Uncategorized'}",
        f"Source: {category_source or 'unknown'}",
        f"Confidence: {row['category_confidence'] if row['category_confidence'] is not None else 'n/a'}",
    ]
    if row["source_category"]:
        lines.append(f"Provider category: {row['source_category']}")
    if keyword_rule_match:
        lines.append(
            f"Keyword rule matched '{keyword_rule_match['matched_keyword']}' "
            f"-> {keyword_rule_match['category']}"
        )
    if vendor_memory_rule:
        lines.append(
            f"Vendor memory: pattern='{vendor_memory_rule['description_pattern']}' "
            f"confirmed={vendor_memory_rule['is_confirmed']} matches={vendor_memory_rule['match_count']}"
        )
    if ai_reasoning:
        lines.append(f"AI model: {ai_reasoning['provider']}/{ai_reasoning['model']}")
        if ai_reasoning["reasoning"]:
            lines.append(f"AI reasoning: {ai_reasoning['reasoning']}")

    return {
        "data": data,
        "summary": {"total_transactions": 1, "total_amount": txn["amount"]},
        "cli_report": "\n".join(lines),
    }


def handle_search(args, conn: sqlite3.Connection) -> dict[str, Any]:
    category_filter = getattr(args, "category", None)
    limit = getattr(args, "limit", None)
    if limit is not None and int(limit) < 1:
        raise ValidationError("--limit must be >= 1")
    cat_clause = ""
    cat_params: list[Any] = []
    if category_filter:
        cat_clause = "AND c.name = ?"
        cat_params = [category_filter]

    try:
        rows = conn.execute(
            f"""
            SELECT t.*, c.name AS category_name
              FROM txn_fts f
              JOIN transactions t ON t.rowid = f.rowid
              LEFT JOIN categories c ON c.id = t.category_id
             WHERE txn_fts MATCH ?
               AND t.is_active = 1
               {cat_clause}
             ORDER BY t.date DESC
            """,
            (args.query, *cat_params),
        ).fetchall()
    except sqlite3.Error as exc:
        # Fallback keeps search usable when user query contains FTS syntax
        # characters that would otherwise raise parser errors.
        fallback_term = args.query.replace("*", " ").replace('"', " ").strip()
        if not fallback_term:
            raise ValidationError(f"Invalid search query: {exc}") from exc
        rows = conn.execute(
            f"""
            SELECT t.*, c.name AS category_name
              FROM transactions t
              LEFT JOIN categories c ON c.id = t.category_id
             WHERE t.is_active = 1
               AND lower(t.description) LIKE lower(?)
               {cat_clause}
             ORDER BY t.date DESC
            """,
            (f"%{fallback_term}%", *cat_params),
        ).fetchall()

    # A query that reads as a dollar amount ("45", "$1,800.00", "-120") also matches
    # transactions of that size in either direction.
    amount_text = args.query.strip().lstrip("+-").lstrip("$").replace(",", "")
    if re.fullmatch(r"\d+(\.\d{1,2})?", amount_text):
        amount_rows = conn.execute(
            f"""
            SELECT t.*, c.name AS category_name
              FROM transactions t
              LEFT JOIN categories c ON c.id = t.category_id
             WHERE t.is_active = 1
               AND ABS(t.amount_cents) = ?
               {cat_clause}
            """,
            (dollars_to_cents(amount_text), *cat_params),
        ).fetchall()
        text_ids = {row["id"] for row in rows}
        rows = sorted(
            [*rows, *(row for row in amount_rows if row["id"] not in text_ids)],
            key=lambda row: str(row["date"]),
            reverse=True,
        )

    if limit is not None:
        rows = rows[: int(limit)]
    txns = [txn_row_to_dict(row) for row in rows]
    total_cents = sum(int(row["amount_cents"]) for row in rows)
    cli_report = "\n".join(f"{row['date']} | {row['description']} | {row['amount']:.2f}" for row in txns) if txns else "No matches"
    return {
        "data": {"transactions": txns, "query": args.query},
        "summary": {"total_transactions": len(txns), "total_amount": total_cents / 100},
        "cli_report": cli_report,
    }


def _upsert_vendor_memory_rule(
    conn: sqlite3.Connection,
    *,
    pattern: str,
    use_type: str,
    category_id: str,
) -> str:
    existing = conn.execute(
        "SELECT id FROM vendor_memory WHERE description_pattern = ? AND use_type = ?",
        (pattern, use_type),
    ).fetchone()
    if existing:
        rule_id = existing["id"]
        conn.execute(
            """
            UPDATE vendor_memory
               SET category_id = ?,
                   confidence = 1.0,
                   is_enabled = 1,
                   is_confirmed = 1
             WHERE id = ?
            """,
            (category_id, rule_id),
        )
        return rule_id

    rule_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO vendor_memory (
            id,
            description_pattern,
            category_id,
            use_type,
            confidence,
            priority,
            is_enabled,
            is_confirmed,
            match_count
        ) VALUES (?, ?, ?, ?, 1.0, 0, 1, 1, 0)
        """,
        (rule_id, pattern, category_id, use_type),
    )
    return rule_id


# ---------------------------------------------------------------------------
# use_type editing: txn set-use-type and bulk txn categorize share one plan
# ---------------------------------------------------------------------------

_USE_TYPES: dict[str, str] = {"business": "Business", "personal": "Personal"}
_DECISIONS_SCHEMA = "ledger-decisions/v1"
_SELECTOR_TEXT_KEYS: tuple[str, ...] = (
    "description_contains",
    "query",
    "account_id",
    "category",
    "date_from",
    "date_to",
    "source",
)
_SELECTOR_KEYS: tuple[str, ...] = ("ids", *_SELECTOR_TEXT_KEYS, "current")
_SET_KEYS: frozenset[str] = frozenset({"use_type", "category"})
_SET_USE_TYPE_OP = "txn.set-use-type"
_CATEGORIZE_OP = "txn.categorize"
_CATEGORIZE_DEFAULT_REASON = "txn categorize bulk"
_UNDO_REASON_PLACEHOLDER = '"..."'


def _parse_use_type(value: Any, *, flag: str = "--use-type") -> str | None:
    """Return ``Business``/``Personal``, or ``None`` for NULL."""
    if value is None:
        return None
    text = str(value).strip()
    if text.upper() == "NULL":
        return None
    canonical = _USE_TYPES.get(text.lower())
    if canonical is None:
        raise ValidationError(f"{flag} must be Business, Personal, or NULL (got {value!r})")
    return canonical


def _parse_current(value: Any) -> str:
    use_type = _parse_use_type(value, flag="--current")
    return "NULL" if use_type is None else use_type


def _parse_bool_flag(value: Any, *, flag: str) -> int:
    if isinstance(value, bool):
        return int(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes"}:
        return 1
    if text in {"0", "false", "no"}:
        return 0
    raise ValidationError(f"{flag} must be 1, 0, true, or false (got {value!r})")


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _parse_list_fields(value: Any) -> list[str] | None:
    """Validate ``txn list --fields``; ``None`` means the default field set."""
    if value is None:
        return None
    fields = list(dict.fromkeys(_split_ids(value)))
    if not fields:
        raise ValidationError("--fields must name at least one field")
    unknown = [field for field in fields if field not in _LIST_FIELD_CHOICES]
    if unknown:
        raise ValidationError(
            f"Unknown --fields: {', '.join(unknown)}; valid fields: {', '.join(_LIST_FIELD_CHOICES)}"
        )
    return fields


def _split_ids(value: Any) -> list[str]:
    if value is None:
        return []
    parts = value.split(",") if isinstance(value, str) else [str(item) for item in value]
    return [part.strip() for part in parts if part.strip()]


def _read_ids_file(path_text: Any) -> list[str]:
    path = Path(str(path_text)).expanduser()
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValidationError(f"Cannot read --ids-file {path}: {exc}") from exc
    stripped = text.strip()
    if stripped.startswith("["):
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"--ids-file {path} is not valid JSON: {exc}") from exc
        if not all(isinstance(item, str) for item in payload):
            raise ValidationError(f"--ids-file {path} must be a JSON list of id strings")
        ids = [item.strip() for item in payload if item.strip()]
    else:
        ids = [line.strip() for line in text.splitlines() if line.strip()]
    if not ids:
        raise ValidationError(f"--ids-file {path} contains no transaction ids")
    return ids


def _check_iso_date(value: str, *, where: str, key: str) -> None:
    try:
        _date.fromisoformat(value)
    except ValueError as exc:
        raise ValidationError(f"{where}: {key} must be YYYY-MM-DD (got {value!r})") from exc


def _normalize_selector(raw: Any, *, where: str) -> dict[str, Any]:
    """Validate a selector mapping and drop empty keys; an empty selector is refused."""
    if not isinstance(raw, dict):
        raise ValidationError(f"{where}: selector must be an object")
    unknown = sorted(set(raw) - set(_SELECTOR_KEYS))
    if unknown:
        raise ValidationError(f"{where}: unknown selector keys: {', '.join(unknown)}")
    selector: dict[str, Any] = {}
    if raw.get("ids") is not None:
        ids = list(dict.fromkeys(_split_ids(raw["ids"])))
        if not ids:
            raise ValidationError(f"{where}: ids must include at least one transaction id")
        selector["ids"] = ids
    for key in _SELECTOR_TEXT_KEYS:
        text = _clean_text(raw.get(key))
        if text is not None:
            selector[key] = text
    for key in ("date_from", "date_to"):
        if key in selector:
            _check_iso_date(selector[key], where=where, key=key)
    if _clean_text(raw.get("current")) is not None:
        selector["current"] = _parse_current(raw["current"])
    if not selector:
        raise ValidationError(f"{where}: selector is empty; name transaction ids or at least one filter")
    return selector


def _resolve_target_category(conn: sqlite3.Connection, name: str) -> dict[str, Any]:
    row = conn.execute("SELECT id, name, is_income FROM categories WHERE name = ?", (name,)).fetchone()
    if row is None:
        raise NotFoundError(f"Category '{name}' not found")
    return {
        "id": str(row["id"]),
        "name": str(row["name"]),
        "is_income": bool(row["is_income"]),
        "is_payment": 1 if str(name).lower() == "payments & transfers" else 0,
    }


def _finish_use_type_plan(
    conn: sqlite3.Connection,
    plan: LedgerPlan,
    info: dict[str, Any],
    *,
    commit: bool,
    expect_plan: str | None,
    expect_rows: int | None,
    actor: str,
    surface: str,
    next_preview: Any,
) -> dict[str, Any]:
    extra = {
        "op": plan.op,
        "matched": info["matched"],
        "unchanged": info["unchanged"],
        "skipped": info["skipped"],
        "by_group": info["by_group"],
    }
    if not commit:
        return preview_plan(
            plan,
            next_command=next_preview(plan.hash) if plan.rows else None,
            extra=extra,
        )
    transfer_skips = [item for item in info["skipped"] if item["why"] == "transfer_link"]
    if transfer_skips:
        first = transfer_skips[0]
        raise ValidationError(
            f"{len(transfer_skips)} transfer-linked row(s) cannot be tagged Business or income, or "
            "recategorized away from Payments & Transfers "
            f"(e.g. {first['id']}, link {first['link_id']}); run "
            f'`txn transfers unlink {first["link_id"]} --commit --reason "..."` or pass --allow-transfer --reason "..."'
        )
    require_reason(plan.reason, message="--reason is required for --commit")
    if not plan.rows:
        if expect_plan is not None and expect_plan != plan.hash:
            raise ValueError(STALE_PLAN)
        if expect_rows is not None and int(expect_rows) != 0:
            raise ValueError(f"expected {expect_rows} rows to change, got 0; re-run preview")
        return canonical_mutation_envelope(
            dry_run=False,
            would_change=0,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=None,
            extra=extra,
        )
    result = commit_plan(
        conn,
        plan,
        expect_plan=expect_plan,
        expect_rows=expect_rows,
        actor=actor,
        surface=surface,
        extra=extra,
    )
    result["next"] = f"finance_cli ledger undo {result['batch_id']} --commit --reason {_UNDO_REASON_PLACEHOLDER}"
    return result


def _selector_flag_tokens(args, flags: tuple[tuple[str, str], ...]) -> list[str]:
    tokens: list[str] = []
    for flag, attr in flags:
        value = getattr(args, attr, None)
        if value is None or value == "" or value == []:
            continue
        if not isinstance(value, str) and attr == "ids":
            value = ",".join(str(item) for item in value)
        tokens.extend([flag, str(value)])
    return tokens


def _use_type_result(envelope: dict[str, Any], *, verb: str) -> dict[str, Any]:
    would_change = int(envelope["would_change"])
    sum_cents = sum(int(group["sum_cents"]) for group in envelope.get("by_group", []))
    if envelope["dry_run"]:
        report = (
            f"[PREVIEW] {verb}: {envelope['matched']} matched, {would_change} would change, "
            f"{envelope['unchanged']} unchanged, {len(envelope['skipped'])} skipped. "
            f"Next: {envelope['next'] or 'nothing to commit'}"
        )
    elif envelope["batch_id"] is None:
        report = f"No rows changed ({envelope['matched']} matched, {envelope['unchanged']} unchanged)"
    else:
        report = f"Committed {would_change} row(s) as {envelope['batch_id']}. Undo: {envelope['next']}"
    return {
        "data": envelope,
        "summary": {
            "total_transactions": would_change,
            "total_amount": sum_cents / 100,
            "dry_run": envelope["dry_run"],
            "batch_id": envelope["batch_id"],
        },
        "cli_report": report,
    }


def _load_decisions_file(conn: sqlite3.Connection, path_text: Any) -> tuple[list[dict[str, Any]], str | None]:
    path = Path(str(path_text)).expanduser()
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ValidationError(f"Cannot read --from-file {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ValidationError(f"--from-file {path} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValidationError(f"--from-file {path} must contain a JSON object")
    if payload.get("schema") != _DECISIONS_SCHEMA:
        raise ValidationError(f"--from-file schema must be {_DECISIONS_SCHEMA!r} (got {payload.get('schema')!r})")
    raw_decisions = payload.get("decisions")
    if not isinstance(raw_decisions, list) or not raw_decisions:
        raise ValidationError("--from-file decisions must be a non-empty list")
    decisions: list[dict[str, Any]] = []
    for index, item in enumerate(raw_decisions, start=1):
        where = f"decisions[{index}]"
        if not isinstance(item, dict):
            raise ValidationError(f"{where} must be an object")
        selector = _normalize_selector(item.get("selector"), where=where)
        setting = item.get("set")
        if not isinstance(setting, dict) or "use_type" not in setting:
            raise ValidationError(f"{where}: set.use_type is required (Business, Personal, or NULL)")
        unknown = sorted(set(setting) - _SET_KEYS)
        if unknown:
            raise ValidationError(f"{where}: unknown set keys: {', '.join(unknown)}")
        use_type = _parse_use_type(setting["use_type"], flag=f"{where}.set.use_type")
        category_name = _clean_text(setting.get("category"))
        decisions.append(
            make_decision(
                selector,
                use_type_set=True,
                use_type=use_type,
                category=_resolve_target_category(conn, category_name) if category_name else None,
                note=_clean_text(item.get("note")),
            )
        )
    return decisions, _clean_text(payload.get("reason"))


_SET_USE_TYPE_SELECTOR_FLAGS: tuple[tuple[str, str], ...] = (
    ("--ids", "ids"),
    ("--ids-file", "ids_file"),
    ("--from", "date_from"),
    ("--to", "date_to"),
    ("--account-id", "account_id"),
    ("--category", "category"),
    ("--query", "query"),
    ("--source", "source"),
    ("--current", "current"),
)


def handle_set_use_type(args, conn: sqlite3.Connection) -> dict[str, Any]:
    commit = bool(getattr(args, "commit", False))
    reason = _clean_text(getattr(args, "reason", None))
    from_file = _clean_text(getattr(args, "from_file", None))
    use_type_raw = getattr(args, "use_type", None)
    allow_transfer = bool(getattr(args, "allow_transfer", False))

    if from_file is not None:
        conflicting = [
            flag
            for flag, attr in _SET_USE_TYPE_SELECTOR_FLAGS
            if getattr(args, attr, None) not in (None, "", [])
        ]
        if use_type_raw is not None:
            conflicting.append("--use-type")
        if conflicting:
            raise ValidationError(f"--from-file cannot be combined with {', '.join(conflicting)}")
        decisions, file_reason = _load_decisions_file(conn, from_file)
        reason = reason or file_reason
        next_tokens = ["--from-file", from_file]
    else:
        if use_type_raw is None:
            raise ValidationError("--use-type (Business, Personal, or NULL) is required unless --from-file is used")
        ids = _split_ids(getattr(args, "ids", None))
        ids_file = getattr(args, "ids_file", None)
        if ids_file:
            ids.extend(_read_ids_file(ids_file))
        selector = _normalize_selector(
            {
                "ids": ids or None,
                **{
                    key: getattr(args, key, None)
                    for key in (*_SELECTOR_TEXT_KEYS, "current")
                    if key != "description_contains"
                },
            },
            where="txn set-use-type",
        )
        decisions = [
            make_decision(
                selector,
                use_type_set=True,
                use_type=_parse_use_type(use_type_raw),
                category=None,
            )
        ]
        next_tokens = [
            *_selector_flag_tokens(args, _SET_USE_TYPE_SELECTOR_FLAGS),
            "--use-type",
            str(use_type_raw),
        ]

    sets_null = any(decision["use_type_set"] and decision["use_type"] is None for decision in decisions)
    if (commit or sets_null or allow_transfer) and reason is None:
        raise ValidationError("--reason is required with --commit, --use-type NULL, and --allow-transfer")

    include_reviewed = bool(getattr(args, "include_reviewed", False))
    include_splits = bool(getattr(args, "include_splits", False))
    expect_plan = getattr(args, "expect_plan", None)
    expect_rows = getattr(args, "expect_rows", None)
    plan, info = build_use_type_plan(
        conn,
        op=_SET_USE_TYPE_OP,
        decisions=decisions,
        reason=reason,
        include_reviewed=include_reviewed,
        include_splits=include_splits,
        allow_transfer=allow_transfer,
        strict_ids=True,
    )

    def next_preview(plan_hash: str) -> str:
        tokens = ["finance_cli", "txn", "set-use-type", *next_tokens, "--reason", reason or "<reason>"]
        for flag, enabled in (
            ("--include-reviewed", include_reviewed),
            ("--include-splits", include_splits),
            ("--allow-transfer", allow_transfer),
        ):
            if enabled:
                tokens.append(flag)
        tokens.extend(["--commit", "--expect-plan", plan_hash])
        return " ".join(shlex.quote(token) for token in tokens)

    envelope = _finish_use_type_plan(
        conn,
        plan,
        info,
        commit=commit,
        expect_plan=expect_plan,
        expect_rows=expect_rows,
        actor=str(getattr(args, "actor", "agent") or "agent"),
        surface=str(getattr(args, "surface", "cli") or "cli"),
        next_preview=next_preview,
    )
    return _use_type_result(envelope, verb="use_type edit")


_CATEGORIZE_SELECTOR_FLAGS: tuple[tuple[str, str], ...] = (
    ("--ids", "ids"),
    ("--ids-file", "ids_file"),
    ("--query", "query"),
    ("--from", "date_from"),
    ("--to", "date_to"),
)


def _categorize_bulk(
    args,
    conn: sqlite3.Connection,
    *,
    category: dict[str, Any] | None,
    use_type_given: bool,
    use_type: str | None,
    reason: str | None,
    commit: bool,
    single_txn_id: str | None = None,
) -> dict[str, Any]:
    if single_txn_id is not None:
        selector = {"ids": [single_txn_id]}
    elif str(getattr(args, "ids", "") or "").strip() or getattr(args, "ids_file", None):
        ids = _split_ids(getattr(args, "ids", None))
        if getattr(args, "ids_file", None):
            ids.extend(_read_ids_file(args.ids_file))
        ids = list(dict.fromkeys(ids))
        if not ids:
            raise ValidationError("--ids must include at least one transaction id")
        selector = {"ids": ids}
    else:
        query = getattr(args, "query", None)
        date_from = getattr(args, "date_from", None)
        date_to = getattr(args, "date_to", None)
        if not any([query, date_from, date_to]):
            raise ValidationError(
                "Bulk categorize requires at least one filter: --ids, --ids-file, --query, --from, or --to"
            )
        selector = _normalize_selector(
            {"query": query, "date_from": date_from, "date_to": date_to},
            where="txn categorize",
        )

    allow_transfer = bool(getattr(args, "allow_transfer", False))
    sets_null = use_type_given and use_type is None
    if reason is None:
        if sets_null or allow_transfer:
            raise ValidationError("--reason is required with --use-type NULL and --allow-transfer")
        reason = _CATEGORIZE_DEFAULT_REASON

    # A single explicit id never needed --include-reviewed; keep that when it is routed through the plan.
    include_reviewed = single_txn_id is not None or bool(getattr(args, "include_reviewed", False))
    include_splits = bool(getattr(args, "include_splits", False))
    plan, info = build_use_type_plan(
        conn,
        op=_CATEGORIZE_OP,
        decisions=[make_decision(selector, use_type_set=use_type_given, use_type=use_type, category=category)],
        reason=reason,
        include_reviewed=include_reviewed,
        include_splits=include_splits,
        allow_transfer=allow_transfer,
        strict_ids=False,
        remember=bool(getattr(args, "remember", False)),
    )
    explicit_reason = _clean_text(getattr(args, "reason", None))

    def next_preview(plan_hash: str) -> str:
        selector_tokens = (
            [single_txn_id]
            if single_txn_id is not None
            else _selector_flag_tokens(args, _CATEGORIZE_SELECTOR_FLAGS)
        )
        # The command as the user ran it, --bulk included.
        tokens = ["finance_cli", "txn", "categorize", *(["--bulk"] if getattr(args, "bulk", False) else []), *selector_tokens]
        if category is not None:
            tokens.extend(["--category", category["name"]])
        if use_type_given:
            tokens.extend(["--use-type", "NULL" if use_type is None else use_type])
        if getattr(args, "remember", False):
            tokens.append("--remember")
        if explicit_reason is not None:
            tokens.extend(["--reason", explicit_reason])
        for flag, enabled in (
            ("--include-reviewed", include_reviewed),
            ("--include-splits", include_splits),
            ("--allow-transfer", allow_transfer),
        ):
            if enabled:
                tokens.append(flag)
        tokens.extend(["--commit", "--expect-plan", plan_hash])
        return " ".join(shlex.quote(token) for token in tokens)

    txn_row_count = sum(row.table_name == "transactions" for row in plan.rows)
    expect_rows = getattr(args, "expect_rows", None)
    if expect_rows is not None and int(expect_rows) != txn_row_count:
        raise ValueError(f"expected {int(expect_rows)} rows to change, got {txn_row_count}; re-run preview")

    envelope = _finish_use_type_plan(
        conn,
        plan,
        info,
        commit=commit,
        expect_plan=getattr(args, "expect_plan", None),
        expect_rows=None,
        actor=str(getattr(args, "actor", "agent") or "agent"),
        surface=str(getattr(args, "surface", "cli") or "cli"),
        next_preview=next_preview,
    )
    # Ledger plans also include remembered rules; public categorize counts are transactions only.
    envelope["would_change"] = txn_row_count
    envelope.update(write_counts(saved=commit, updated=txn_row_count))
    if not commit:
        # The transactions a commit of this preview changes, as its approval card lists them (the first 25, by date).
        changing = [str(row.row_pk) for row in plan.rows if row.table_name == "transactions"]
        envelope["rows"] = [
            dict(row)
            for row in conn.execute(
                f"""SELECT t.id, t.date, t.description, t.amount_cents / 100.0 AS amount, c.name AS category
                      FROM transactions t LEFT JOIN categories c ON c.id = t.category_id
                     WHERE t.id IN ({','.join('?' for _ in changing)})
                     ORDER BY t.date, t.id LIMIT 25""",
                changing,
            ).fetchall()
        ] if changing else []
    if commit:
        if getattr(args, "remember", False) and category is not None:
            envelope["remembered_count"] = info["remembered_count"]
            if single_txn_id is not None:
                envelope["remembered_rule_id"] = info["rule_by_txn"].get(single_txn_id)
    return _use_type_result(envelope, verb="categorize")


def handle_categorize(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    commit = bool(getattr(args, "commit", False))
    if dry_run and commit:
        raise ValidationError("--dry-run and --commit are mutually exclusive")
    category_name = _clean_text(getattr(args, "category", None))
    use_type_raw = getattr(args, "use_type", None)
    use_type_given = use_type_raw is not None
    if category_name is None and not use_type_given:
        raise ValidationError("--category or --use-type is required")
    use_type = _parse_use_type(use_type_raw) if use_type_given else None
    category = _resolve_target_category(conn, category_name) if category_name is not None else None
    remember = bool(getattr(args, "remember", False))
    if remember and category is None:
        raise ValidationError("--remember requires --category")
    reason = _clean_text(getattr(args, "reason", None))
    if use_type_given and use_type is None and reason is None:
        raise ValidationError("--reason is required with --use-type NULL")

    ids_csv = str(getattr(args, "ids", "") or "").strip()
    ids_file = _clean_text(getattr(args, "ids_file", None))
    has_bulk_filter = any(getattr(args, key, None) for key in ("query", "date_from", "date_to"))
    if bool(
        getattr(args, "bulk", False)
        or ids_csv
        or ids_file
        or (not getattr(args, "txn_id", None) and has_bulk_filter)
    ):
        return _categorize_bulk(
            args,
            conn,
            category=category,
            use_type_given=use_type_given,
            use_type=use_type,
            reason=reason,
            commit=commit,
        )

    txn_id = getattr(args, "txn_id", None)
    if not txn_id:
        raise ValidationError("txn_id is required unless --bulk or --ids is used")

    txn = conn.execute(
        """
        SELECT id, description, use_type, category_id, category_source, category_confidence, category_rule_id
          FROM transactions
         WHERE id = ?
        """,
        (txn_id,),
    ).fetchone()
    if not txn:
        raise NotFoundError(f"Transaction {txn_id} not found")

    if use_type_given or (_table_exists(conn, "transfer_links") and _matched_transfer_link_id(conn, str(txn_id)) is not None):
        # use_type edits and transfer-linked legs share the bulk guards (inactive, split, reviewed,
        # transfer link) and are recorded as a ledger batch.
        allow_transfer = bool(getattr(args, "allow_transfer", False))
        result = _categorize_bulk(
            args,
            conn,
            category=category,
            use_type_given=use_type_given,
            use_type=use_type,
            reason=reason if reason is not None or allow_transfer else f"txn categorize {txn_id}",
            commit=not dry_run,
            single_txn_id=str(txn_id),
        )
        previous: dict[str, Any] = {}
        updated: dict[str, Any] = {}
        if category is not None:
            previous.update(
                category_id=txn["category_id"],
                category_source=txn["category_source"],
                category_confidence=txn["category_confidence"],
                category_rule_id=txn["category_rule_id"],
            )
            updated.update(
                category_id=category["id"],
                category_source="user",
                category_confidence=1.0,
                category_rule_id=result["data"].get("remembered_rule_id") if remember else None,
            )
        if use_type_given:
            previous["use_type"] = txn["use_type"]
            updated["use_type"] = use_type
        result["data"].update(
            transaction_id=txn_id,
            category=category["name"] if category is not None else None,
            remembered=remember and "remembered_count" in result["data"],
            remembered_rule_id=result["data"].get("remembered_rule_id") if remember else None,
            previous=previous,
            updated=updated if int(result["data"]["would_change"]) else {},
        )
        if not dry_run:
            # Single-id leaves keep their legacy shape: only a preview carries the dry_run flag.
            result["data"].pop("dry_run", None)
        return result

    rule_id = None
    sets: list[str] = []
    params: list[Any] = []
    previous: dict[str, Any] = {}
    updated: dict[str, Any] = {}
    if category is not None:
        if remember:
            pattern = normalize_description(str(txn["description"] or ""))
            use_type_for_rule = use_type if use_type_given else txn["use_type"]
            rule_use_type = use_type_for_rule if use_type_for_rule in {"Business", "Personal"} else "Any"
            rule_id = _upsert_vendor_memory_rule(
                conn, pattern=pattern, use_type=rule_use_type, category_id=category["id"]
            )
        sets.extend(
            [
                "category_id = ?",
                "category_source = 'user'",
                "category_confidence = 1.0",
                "category_rule_id = ?",
                "is_payment = ?",
            ]
        )
        params.extend([category["id"], rule_id, category["is_payment"]])
        previous.update(
            category_id=txn["category_id"],
            category_source=txn["category_source"],
            category_confidence=txn["category_confidence"],
            category_rule_id=txn["category_rule_id"],
        )
        updated.update(
            category_id=category["id"],
            category_source="user",
            category_confidence=1.0,
            category_rule_id=rule_id,
        )
    if use_type_given:
        sets.append("use_type = ?")
        params.append(use_type)
        previous["use_type"] = txn["use_type"]
        updated["use_type"] = use_type
    sets.append("updated_at = datetime('now')")
    params.append(txn_id)
    conn.execute(f"UPDATE transactions SET {', '.join(sets)} WHERE id = ?", tuple(params))

    what = " and ".join(
        part
        for part in (
            f"as {category['name']}" if category is not None else None,
            f"use_type {'NULL' if use_type is None else use_type}" if use_type_given else None,
        )
        if part
    )
    result = {
        "data": {
            "transaction_id": txn_id,
            "category": category["name"] if category is not None else None,
            "remembered": remember,
            "remembered_rule_id": rule_id,
            "previous": previous,
            "updated": updated,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_transactions": 1, "total_amount": 0},
        "cli_report": (
            f"[DRY RUN] Would categorize {txn_id} {what}" if dry_run else f"Categorized {txn_id} {what}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_edit(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    sets = []
    params: list[Any] = []

    if args.amount is not None:
        cents = dollars_to_cents(args.amount)
        if cents == 0:
            raise ValidationError("Transaction amount cannot be zero")
        sets.append("amount_cents = ?")
        params.append(cents)
    if args.date is not None:
        sets.append("date = ?")
        params.append(args.date)
    if args.description is not None:
        if not str(args.description).strip():
            raise ValidationError("Transaction description cannot be empty")
        sets.append("description = ?")
        params.append(args.description)
    if args.notes is not None:
        sets.append("notes = ?")
        params.append(args.notes)

    if not sets:
        raise ValidationError("No fields provided for edit")

    sets.append("updated_at = datetime('now')")
    params.append(args.id)

    cursor = conn.execute(
        f"UPDATE transactions SET {', '.join(sets)} WHERE id = ?",
        tuple(params),
    )
    if cursor.rowcount == 0:
        raise NotFoundError(f"Transaction {args.id} not found")

    result = {
        "data": {
            "transaction_id": args.id,
            **write_counts(saved=not dry_run, updated_fields=len(sets) - 1),
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_transactions": 1, "total_amount": 0},
        "cli_report": (
            f"[DRY RUN] Would update transaction {args.id}"
            if dry_run
            else f"Updated transaction {args.id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


_DEACTIVATE_OP = "txn.deactivate"
_DEACTIVATE_DEFAULT_REASON = "txn deactivate"
_DEACTIVATE_SELECTOR_FLAGS: tuple[tuple[str, str], ...] = (
    ("--ids", "ids"),
    ("--ids-file", "ids_file"),
)


def handle_deactivate(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    commit = bool(getattr(args, "commit", False))
    if dry_run and commit:
        raise ValidationError("--dry-run and --commit are mutually exclusive")
    positional = _clean_text(getattr(args, "id", None))
    ids_csv = _clean_text(getattr(args, "ids", None))
    ids_file = _clean_text(getattr(args, "ids_file", None))
    multi = bool(ids_csv or ids_file or (positional is not None and "," in positional))
    if multi:
        return _deactivate_many(args, conn, positional=positional, ids_csv=ids_csv, ids_file=ids_file, commit=commit)
    if positional is None:
        raise ValidationError("txn id is required unless --ids or --ids-file is used")
    if getattr(args, "expect_plan", None) is not None or getattr(args, "expect_rows", None) is not None:
        raise ValidationError("--expect-plan and --expect-rows apply only to multi-id deactivate")
    return _deactivate_one(args, conn, txn_id=positional, dry_run=dry_run)


def _deactivate_one(args, conn: sqlite3.Connection, *, txn_id: str, dry_run: bool) -> dict[str, Any]:
    """Declared dual-path leaf: a single explicit id commits by default and previews with --dry-run."""
    row = conn.execute(
        """
        SELECT id, date, description, amount_cents, is_active, removed_at
          FROM transactions
         WHERE id = ?
        """,
        (txn_id,),
    ).fetchone()
    if not row:
        raise NotFoundError(f"Transaction {txn_id} not found")

    was_active = bool(row["is_active"])
    cursor = conn.execute(
        """
        UPDATE transactions
           SET is_active = 0,
               inactive_reason = 'user',
               removed_at = COALESCE(removed_at, datetime('now')),
               updated_at = datetime('now')
         WHERE id = ?
           AND is_active = 1
        """,
        (txn_id,),
    )
    deactivated = bool(cursor.rowcount)
    amount = (int(row["amount_cents"] or 0)) / 100
    result = {
        "data": {
            "transaction_id": txn_id,
            **write_counts(saved=not dry_run, deactivated=deactivated),
            "previous": {
                "is_active": was_active,
                "removed_at": row["removed_at"],
                "date": row["date"],
                "description": row["description"],
                "amount": amount,
            },
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {
            "total_transactions": 1,
            count_key("deactivated_count", saved=not dry_run): int(deactivated),
            "total_amount": amount,
        },
        "cli_report": (
            f"[DRY RUN] Would deactivate transaction {txn_id}"
            if dry_run and deactivated
            else (
                f"Transaction {txn_id} deactivated"
                if deactivated
                else f"Transaction {txn_id} already inactive"
            )
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def _deactivate_many(
    args,
    conn: sqlite3.Connection,
    *,
    positional: str | None,
    ids_csv: str | None,
    ids_file: str | None,
    commit: bool,
) -> dict[str, Any]:
    """Multi-id deactivate: preview by default, ``--commit`` writes one undoable ledger batch."""
    ids = [*_split_ids(positional), *_split_ids(ids_csv)]
    if ids_file:
        ids.extend(_read_ids_file(ids_file))
    ids = list(dict.fromkeys(ids))
    if not ids:
        raise ValidationError("--ids must include at least one transaction id")

    rows: list[sqlite3.Row] = []
    for start in range(0, len(ids), _ID_CHUNK):
        chunk = ids[start : start + _ID_CHUNK]
        rows.extend(
            conn.execute(
                f"""
                SELECT t.id, t.amount_cents, t.account_id, t.is_active, t.inactive_reason, t.removed_at,
                       c.name AS category_name
                  FROM transactions t
                  LEFT JOIN categories c ON c.id = t.category_id
                 WHERE t.id IN ({','.join('?' for _ in chunk)})
                """,
                tuple(chunk),
            ).fetchall()
        )
    found = {str(row["id"]) for row in rows}
    missing = [txn_id for txn_id in ids if txn_id not in found]
    if missing:
        raise NotFoundError(f"{len(missing)} transaction id(s) not found: {', '.join(missing[:10])}")

    # Day-granular stamp keeps the plan hash stable between the preview and the --commit call.
    stamp = str(conn.execute("SELECT date('now') || ' 00:00:00' AS stamp").fetchone()["stamp"])
    changes: list[LedgerRowChange] = []
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    unchanged = 0
    for row in sorted(rows, key=lambda item: str(item["id"])):
        if not row["is_active"]:
            unchanged += 1
            continue
        changes.append(
            LedgerRowChange(
                table_name="transactions",
                row_pk=str(row["id"]),
                old={
                    "is_active": 1,
                    "inactive_reason": row["inactive_reason"],
                    "removed_at": row["removed_at"],
                },
                new={
                    "is_active": 0,
                    "inactive_reason": "user",
                    "removed_at": row["removed_at"] or stamp,
                },
            )
        )
        group = groups.setdefault(
            (str(row["category_name"] or ""), str(row["account_id"] or "")),
            {"category": row["category_name"], "account_id": row["account_id"], "rows": 0, "sum_cents": 0},
        )
        group["rows"] += 1
        group["sum_cents"] += int(row["amount_cents"] or 0)

    explicit_reason = _clean_text(getattr(args, "reason", None))
    plan = LedgerPlan(
        op=_DEACTIVATE_OP,
        selector={"ids": ids},
        reason=explicit_reason or _DEACTIVATE_DEFAULT_REASON,
        rows=changes,
    )
    info = {
        "matched": len(rows),
        "unchanged": unchanged,
        "skipped": [],
        "by_group": [groups[key] for key in sorted(groups)],
        "eligible_ids": [str(change.row_pk) for change in changes],
    }

    def next_preview(plan_hash: str) -> str:
        tokens = ["finance_cli", "txn", "deactivate"]
        if positional is not None:
            tokens.append(positional)
        tokens.extend(_selector_flag_tokens(args, _DEACTIVATE_SELECTOR_FLAGS))
        if explicit_reason is not None:
            tokens.extend(["--reason", explicit_reason])
        tokens.extend(["--commit", "--expect-plan", plan_hash])
        return " ".join(shlex.quote(token) for token in tokens)

    expect_rows = getattr(args, "expect_rows", None)
    envelope = _finish_use_type_plan(
        conn,
        plan,
        info,
        commit=commit,
        expect_plan=getattr(args, "expect_plan", None),
        # The rowcount guard is always on: an omitted --expect-rows pins the plan's own row count.
        expect_rows=len(plan.rows) if expect_rows is None else expect_rows,
        actor=str(getattr(args, "actor", "agent") or "agent"),
        surface=str(getattr(args, "surface", "cli") or "cli"),
        next_preview=next_preview,
    )
    return _use_type_result(envelope, verb="deactivate")


def handle_tag(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    project_id = _project_id_by_name(conn, args.project)
    cursor = conn.execute(
        "UPDATE transactions SET project_id = ?, updated_at = datetime('now') WHERE id = ?",
        (project_id, args.id),
    )
    if cursor.rowcount == 0:
        raise NotFoundError(f"Transaction {args.id} not found")

    result = {
        "data": {
            "transaction_id": args.id,
            "project": args.project,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_transactions": 1, "total_amount": 0},
        "cli_report": (
            f"[DRY RUN] Would tag {args.id} with project '{args.project}'"
            if dry_run
            else f"Tagged {args.id} with project '{args.project}'"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_review(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    if args.before:
        cursor = conn.execute(
            "UPDATE transactions SET is_reviewed = 1, updated_at = datetime('now') "
            "WHERE date < ? AND is_active = 1 AND is_reviewed = 0",
            (args.before,),
        )
        result = {
            "data": {
                **write_counts(saved=not dry_run, updated=cursor.rowcount),
                "before": args.before,
                **({"dry_run": True} if dry_run else {}),
            },
            "summary": {"total_transactions": cursor.rowcount, "total_amount": 0},
            "cli_report": (
                f"[DRY RUN] Would mark {cursor.rowcount} transactions before {args.before} as reviewed"
                if dry_run
                else f"Marked {cursor.rowcount} transactions before {args.before} as reviewed"
            ),
        }
        if dry_run:
            conn.rollback()
        else:
            conn.commit()
        return result

    if args.all_today:
        today = today_iso()
        cursor = conn.execute(
            "UPDATE transactions SET is_reviewed = 1, updated_at = datetime('now') WHERE date = ? AND is_active = 1",
            (today,),
        )
        result = {
            "data": {
                **write_counts(saved=not dry_run, updated=cursor.rowcount),
                "date": today,
                **({"dry_run": True} if dry_run else {}),
            },
            "summary": {"total_transactions": cursor.rowcount, "total_amount": 0},
            "cli_report": (
                f"[DRY RUN] Would mark {cursor.rowcount} transactions reviewed for {today}"
                if dry_run
                else f"Marked {cursor.rowcount} transactions reviewed for {today}"
            ),
        }
        if dry_run:
            conn.rollback()
        else:
            conn.commit()
        return result

    # A single id is a set of one. Every id must name an active transaction before anything is
    # written, so a set is marked in one UPDATE and one commit, or not at all.
    txn_ids = list(dict.fromkeys(_split_ids(args.txn_id)))
    if not txn_ids:
        raise ValidationError("txn_id is required unless --all-today or --before is used")
    ids_json = json.dumps(txn_ids)
    active_ids = {
        row["id"]
        for row in conn.execute(
            "SELECT id FROM transactions WHERE is_active = 1 AND id IN (SELECT value FROM json_each(?))",
            (ids_json,),
        )
    }
    missing = [txn_id for txn_id in txn_ids if txn_id not in active_ids]
    if missing:
        raise NotFoundError(f"Active transaction not found: {', '.join(missing)}")

    conn.execute(
        "UPDATE transactions SET is_reviewed = 1, updated_at = datetime('now') "
        "WHERE id IN (SELECT value FROM json_each(?))",
        (ids_json,),
    )
    label = ", ".join(txn_ids)
    result = {
        "data": {
            "transaction_ids": txn_ids,
            **write_counts(saved=not dry_run, updated=len(txn_ids)),
            "is_reviewed": True,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_transactions": len(txn_ids), "total_amount": 0},
        "cli_report": f"[DRY RUN] Would mark {label} reviewed" if dry_run else f"Marked {label} reviewed",
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_add(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    idempotency_key = getattr(args, "idempotency_key", None)
    desc = args.description
    if desc is None or not str(desc).strip():
        raise ValidationError("Transaction description cannot be empty")
    if dollars_to_cents(args.amount) == 0:
        raise ValidationError("Transaction amount cannot be zero")
    category_id = None
    if args.category:
        category_id = get_category_id_by_name(conn, args.category)
        if not category_id:
            raise NotFoundError(f"Category '{args.category}' not found")
    account_id = getattr(args, "account_id", None) or None
    if account_id is not None:
        _fetch_account_or_raise(conn, account_id)

    backup_path = None if dry_run else resolve_backup(conn)
    txn_id = uuid.uuid4().hex
    try:
        conn.execute(
            """
            INSERT INTO transactions (
                id,
                account_id,
                date,
                description,
                amount_cents,
                category_id,
                category_source,
                category_confidence,
                idempotency_key,
                source
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'manual')
            """,
            (
                txn_id,
                account_id,
                args.date,
                args.description,
                dollars_to_cents(args.amount),
                category_id,
                "user" if category_id else None,
                1.0 if category_id else None,
                idempotency_key,
            ),
        )
    except sqlite3.IntegrityError as exc:
        if idempotency_key and "idempotency_key" in str(exc):
            conn.rollback()
            existing = conn.execute(
                "SELECT id FROM transactions WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if existing is None:
                raise
            return {
                "data": {
                    "transaction_id": existing["id"],
                    "already_existed": True,
                    **({"dry_run": True} if dry_run else {}),
                },
                "summary": {"total_transactions": 1, "total_amount": float(args.amount)},
                "cli_report": f"Transaction {existing['id']} already exists (idempotent retry)",
            }
        raise
    # The user's active rules apply to the added row in its own ledger batch (`rulings.RulesOnImport`): undoing the
    # batch removes the row with what the rules did to it.
    rulings = RulesOnImport(conn)
    rulings.add({
        "id": txn_id, "account_id": account_id, "date": args.date, "description": args.description,
        "amount_cents": dollars_to_cents(args.amount), "category_id": category_id,
        "category_source": "user" if category_id else None, "is_payment": 0, "source": "manual",
    })
    batch_ids: list[str] = []
    if not dry_run:
        batch_ids = record_inserts(
            conn,
            op="txn.add",
            reason=f"Add transaction {args.description}",
            selector={"transaction_id": txn_id},
            inserted=[("transactions", txn_id)],
            changes=rulings.apply(),
            backup_path=str(backup_path),
            actor="user",
        )
    applied = rulings.result(saved=not dry_run)
    rules_line = rule_effects_in_words(applied["rule_effects"], saved=not dry_run, arrived="added")
    result = {
        "data": {
            "transaction_id": txn_id, **applied, **({"batch_ids": batch_ids} if not dry_run else {"dry_run": True}),
        },
        "summary": {"total_transactions": 1, "total_amount": float(args.amount)},
        "cli_report": (
            f"[DRY RUN] Would add transaction {txn_id}"
            if dry_run
            else f"Added transaction {txn_id}"
        ) + (f"\nYour rules: {rules_line}" if rules_line else "")
        + "".join(f"\nUndo: finance_cli ledger undo {batch_id} --commit" for batch_id in batch_ids),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_import(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    if args.income_source:
        if not args.file:
            raise ValidationError("--file is required when using --income-source")
        rules = load_rules(path=rules_path)
        report = import_income_csv(
            conn,
            file_path=args.file,
            source_name=args.income_source,
            rules=rules,
            dry_run=args.dry_run,
            rules_path=rules_path,
        )
        return _import_result(report, saved=not args.dry_run)

    if not args.file or not args.source:
        raise ValidationError("--file and --source are required for CSV import")

    report = import_csv(
        conn,
        file_path=args.file,
        source_name=args.source,
        dry_run=args.dry_run,
        rules_path=rules_path,
        account_type=getattr(args, "account_type", None),
    )
    return _import_result(report, saved=not args.dry_run)


def _import_result(report: Any, *, saved: bool) -> dict[str, Any]:
    """A ``txn import`` result: ``saved``, ``inserted`` and ``rules_applied`` (``would_insert``/``would_apply_rules`` in
    a --dry-run) from ``write_counts``, and what the user's rules did to the new rows (``rule_effects``)."""
    data = report.as_dict()
    data = {
        **write_counts(
            saved=saved, inserted=data.pop("inserted"),
            rules_applied=int((report.rule_effects or {}).get("count") or 0),
        ),
        **data,
    }
    if not saved:
        data.pop("batch_ids", None)
    inserted_key = count_key("inserted", saved=saved)
    lead = "" if saved else "[DRY RUN] Nothing saved. "
    lines = [
        f"{lead}{inserted_key}={report.inserted} skipped_duplicates={report.skipped_duplicates} "
        f"errors={report.errors}"
    ]
    rules_line = rule_effects_in_words(report.rule_effects, saved=saved)
    if rules_line:
        lines.append(f"Your rules: {rules_line}")
    lines.extend(f"Undo: finance_cli ledger undo {batch_id} --commit" for batch_id in report.batch_ids)
    from .cat import ai_categorize_hint  # cat imports this module

    hint = ai_categorize_hint(list(data.get("uncategorized_ids") or [])) if saved else None
    if hint:
        lines.append(f"Needs a category: {data.get('uncategorized')} of the new transactions")
        lines.append(hint)
    return {
        "data": data,
        "summary": {
            "total_transactions": report.inserted,
            "total_amount": 0,
        },
        "cli_report": "\n".join(lines),
    }


def handle_coverage(args, conn: sqlite3.Connection) -> dict[str, Any]:
    """Show date range coverage per institution/account with gap detection."""
    rows = conn.execute(
        """
        SELECT a.institution_name,
               a.account_name,
               a.account_type,
               t.source,
               MIN(t.date) AS earliest,
               MAX(t.date) AS latest,
               COUNT(*)    AS txn_count
          FROM transactions t
          JOIN accounts a ON t.account_id = a.id
         WHERE t.is_active = 1
         GROUP BY a.institution_name, a.account_name, t.source
         ORDER BY earliest ASC, a.institution_name
        """
    ).fetchall()

    overall = conn.execute(
        "SELECT MIN(date) AS earliest, MAX(date) AS latest, COUNT(*) AS total FROM transactions WHERE is_active = 1"
    ).fetchone()

    accounts = []
    for r in rows:
        accounts.append({
            "institution": r["institution_name"],
            "account": r["account_name"],
            "account_type": r["account_type"],
            "source": r["source"],
            "earliest": r["earliest"],
            "latest": r["latest"],
            "txn_count": r["txn_count"],
        })

    # Detect gaps: accounts missing data before the reference date.
    # Use --from if given, otherwise the global earliest transaction date.
    window_from = args.date_from
    window_to = args.date_to
    reference_start = window_from or (overall["earliest"] if overall else None)

    gaps = []
    if reference_start:
        # Collapse to one gap per institution (use earliest account start)
        inst_earliest: dict[str, str] = {}
        for acct in accounts:
            key = f"{acct['institution']} ({acct['source']})"
            if key not in inst_earliest or acct["earliest"] < inst_earliest[key]:
                inst_earliest[key] = acct["earliest"]
        for key, earliest in sorted(inst_earliest.items(), key=lambda x: x[1]):
            if earliest > reference_start:
                gaps.append({"label": key, "missing_before": earliest})

    # Mark incomplete accounts when a window is specified
    if window_from or window_to:
        for acct in accounts:
            has_gap = False
            if window_from and acct["earliest"] > window_from:
                has_gap = True
            if window_to and acct["latest"] < window_to:
                has_gap = True
            acct["incomplete"] = has_gap

    # CLI report
    lines = []
    lines.append(f"{'Institution':<22} {'Account':<28} {'Source':<12} {'Earliest':<12} {'Latest':<12} {'Count':>6}")
    lines.append("-" * 95)
    for acct in accounts:
        marker = " *" if acct.get("incomplete") else ""
        lines.append(
            f"{acct['institution']:<22} "
            f"{(acct['account'] or '')[:27]:<28} "
            f"{acct['source']:<12} "
            f"{acct['earliest']:<12} "
            f"{acct['latest']:<12} "
            f"{acct['txn_count']:>6}{marker}"
        )

    if gaps and args.date_from:
        lines.append("")
        lines.append(f"Gaps (no data before {reference_start}):")
        for g in gaps:
            lines.append(f"  {g['label']}: starts {g['missing_before']}")

    return {
        "data": {
            "accounts": accounts,
            "gaps": gaps,
            "overall_earliest": overall["earliest"] if overall else None,
            "overall_latest": overall["latest"] if overall else None,
            "total_transactions": overall["total"] if overall else 0,
        },
        "summary": {
            "total_accounts": len(accounts),
            "total_transactions": overall["total"] if overall else 0,
            "accounts_with_gaps": len(gaps),
        },
        "cli_report": "\n".join(lines),
    }


# ---------------------------------------------------------------------------
# txn transfers
# ---------------------------------------------------------------------------

def _transfer_envelope(result: dict[str, Any], cli_report: str) -> dict[str, Any]:
    return {
        "data": result,
        "summary": {
            "dry_run": result.get("dry_run"),
            "would_change": result.get("would_change", 0),
            "batch_id": result.get("batch_id"),
        },
        "cli_report": cli_report,
    }


def _transfer_commit_check(args) -> bool:
    commit = bool(getattr(args, "commit", False))
    if commit:
        require_reason(getattr(args, "reason", None),
                       message="--commit requires --reason (reason is required for ledger commit)")
    return commit


def handle_transfers_detect(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import detect_transfers

    commit = _transfer_commit_check(args)
    year = getattr(args, "year", None)
    result = detect_transfers(
        conn,
        getattr(args, "date_from", None),
        getattr(args, "date_to", None),
        commit=commit,
        reason=getattr(args, "reason", None),
        expect_plan=getattr(args, "expect_plan", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
        year=int(year) if year is not None else None,
    )
    verb = "Committed" if commit else "Preview:"
    lines = [
        f"{verb} transfer detection: {result['matched_count']} matched, {result['review_count']} for review "
        f"({result['would_change']} row(s))."
    ]
    lines.extend(_transfer_detect_lines(result, linked="Linked" if commit else "To link"))
    if result.get("next"):
        lines.append(f"Next: {result['next']}")
    return _transfer_envelope(result, "\n".join(lines))


def _transfer_money(cents: int) -> str:
    return f"{'-' if cents < 0 else '+'}${abs(cents) / 100:,.2f}"


def _transfer_kind(kind: str) -> str:
    return str(kind).replace("_", " ")


# Why a detection is a question for the user, not a link (`transfer_pairs` review evidence ``reason``).
_TRANSFER_REVIEW_WHY = {
    "ambiguous_candidates": "more than one row could be the other side of this movement; link the right pair "
                            "(txn transfers link) or reject it (txn transfers reject)",
    "counterpart_not_ingested": "the description reads as a transfer, but no row for the other side is in the ledger "
                                "(that account's statement may not be imported yet)",
}


def _transfer_detect_lines(result: dict[str, Any], *, linked: str) -> list[str]:
    """The proposed links and review questions of a detection, each with its rows (date · description · amount ·
    account), from the result's ``matched``, ``review``, ``unmatched`` and ``rows``."""
    rows = result.get("rows") or {}

    def row(txn_id: str) -> str:
        txn = rows[txn_id]
        return " · ".join([txn["date"], txn["description"], _transfer_money(int(txn["amount_cents"])), txn["account"]])

    def payout(external: dict[str, Any]) -> str:
        return f"payout {external['external_ref']} of ${int(external['amount_cents']) / 100:,.2f} arriving {external['date']}"

    lines: list[str] = []
    if result.get("matched"):
        lines.append(f"{linked}:")
    for link in result.get("matched") or []:
        evidence = link["evidence"]
        if link["leg_b_txn_id"]:
            lines.append(f"  {_transfer_kind(link['kind'])} ({evidence.get('lag_days_apart', 0)} day(s) apart):")
            lines.append(f"    out: {row(link['leg_a_txn_id'])}")
            lines.append(f"    in:  {row(link['leg_b_txn_id'])}")
        else:
            lines.append(f"  {_transfer_kind(link['kind'])}: {payout(evidence['external'])}")
            lines.append(f"    deposit: {row(link['leg_a_txn_id'])}")
    if result.get("review"):
        lines.append("For review:")
    for link in result.get("review") or []:
        evidence = link["evidence"]
        reason = str(evidence.get("reason") or "")
        subject = f"{payout(evidence['external'])}: " if evidence.get("external") else ""
        lines.append(
            f"  {_transfer_kind(link['kind'])}, {link['id']}: {subject}{_TRANSFER_REVIEW_WHY.get(reason, reason)}"
        )
        if evidence.get("pattern"):
            lines.append(f"    matched the description pattern \"{evidence['pattern']}\"")
        legs = [] if evidence.get("external") else [link["leg_a_txn_id"]]
        legs += [str(cand["txn_id"]) for cand in evidence.get("candidates") or []]
        lines.extend(f"    {row(txn_id)}" for txn_id in legs)
    for leg in result.get("unmatched") or []:
        lines.append(f"Not in the ledger: {payout(leg)} (no deposit of that amount within the lag window)")
    return lines


def handle_transfers_review(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import review_transfers

    result = review_transfers(conn, year=getattr(args, "year", None))
    lines = [f"{result['count']} transfer item(s) need review"]
    for item in result["items"]:
        lines.append(f"- {item['link_id']} {item['kind']} {item['reason']} {item['amount_cents']}c")
    return {"data": result, "summary": {"count": result["count"]}, "cli_report": "\n".join(lines)}


def handle_transfers_link(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import link_transfer

    dry_run = bool(getattr(args, "dry_run", False))
    if dry_run and getattr(args, "commit", False):
        raise ValidationError("--dry-run and --commit are mutually exclusive")
    if not dry_run:
        require_reason(getattr(args, "reason", None), message="--reason is required")
    result = link_transfer(
        conn,
        a=args.a,
        b=getattr(args, "b", None),
        external_ref=getattr(args, "external_ref", None),
        kind=getattr(args, "kind", None),
        reason=getattr(args, "reason", None),
        dry_run=dry_run,
        expect_plan=getattr(args, "expect_plan", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
    )
    link = result["link"]
    report = (
        f"Preview: would link {link['id']} ({link['kind']})"
        if dry_run
        else f"Linked {link['id']} ({link['kind']}); undo with: {result.get('next')}"
    )
    return _transfer_envelope(result, report)


def handle_transfers_reject(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import reject_transfer

    dry_run = bool(getattr(args, "dry_run", False))
    if dry_run and getattr(args, "commit", False):
        raise ValidationError("--dry-run and --commit are mutually exclusive")
    if not dry_run:
        require_reason(getattr(args, "reason", None), message="--reason is required")
    result = reject_transfer(
        conn,
        link_id=getattr(args, "link_id", None),
        a=getattr(args, "a", None),
        b=getattr(args, "b", None),
        reason=getattr(args, "reason", None),
        dry_run=dry_run,
        expect_plan=getattr(args, "expect_plan", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
    )
    link = result["link"]
    report = (
        f"Preview: would reject {link['id']}"
        if dry_run
        else f"Rejected {link['id']}; it will not be re-proposed"
    )
    return _transfer_envelope(result, report)


def handle_transfers_unlink(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import unlink_transfer

    commit = _transfer_commit_check(args)
    result = unlink_transfer(
        conn,
        args.link_id,
        commit=commit,
        reason=getattr(args, "reason", None),
        expect_plan=getattr(args, "expect_plan", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
    )
    report = (
        f"Unlinked {args.link_id}"
        if commit
        else f"Preview: would unlink {args.link_id} ({result['would_change']} row(s)). Next: {result.get('next')}"
    )
    return _transfer_envelope(result, report)


def handle_transfers_pattern_add(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import add_transfer_pattern

    commit = _transfer_commit_check(args)
    result = add_transfer_pattern(
        conn,
        kind=args.kind,
        contains=args.contains,
        commit=commit,
        reason=getattr(args, "reason", None),
        expect_plan=getattr(args, "expect_plan", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
    )
    report = (
        f"Added {result['kind']} pattern {result['contains']!r}"
        if commit
        else f"Preview: would add {result['kind']} pattern {result['contains']!r}. Next: {result.get('next')}"
    )
    return _transfer_envelope(result, report)


def handle_transfers_migrate_stripe_dedup(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import migrate_stripe_dedup

    commit = _transfer_commit_check(args)
    result = migrate_stripe_dedup(
        conn,
        commit=commit,
        reason=getattr(args, "reason", None),
        expect_plan=getattr(args, "expect_plan", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
    )
    count = result["legacy_count"]
    report = (
        f"Re-activated and linked {count} legacy Stripe payout deposit(s); undo with: {result.get('next')}"
        if commit
        else f"Preview: would re-activate and link {count} legacy Stripe payout deposit(s). Next: {result.get('next')}"
    )
    return _transfer_envelope(result, report)


def handle_transfers_pattern_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    from ..transfer_pairs import list_transfer_patterns

    result = list_transfer_patterns(conn)
    total = sum(len(v) for v in result["effective"].values())
    return {
        "data": result,
        "summary": {"patterns": total},
        "cli_report": f"{total} effective transfer pattern(s); lag_days={result['config']['lag_days']}",
    }
