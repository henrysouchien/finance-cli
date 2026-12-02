"""Shared, read-only business-ledger aggregation before filing adjustments.

Schedule C, transaction detail, P&L and contractor coverage consume the same
business-row query. Explain contributions are signed: expense refunds reduce
expenses, and derived lines negate their subtracted inputs. Their integer-cent
sums always equal the line's actual and deductible amounts. Mileage row IDs
refer to mileage_log; a configured home-office amount has no ledger row ID.
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import sqlite3
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

from . import tax_profile
from .advisory.tax_tables import UnsupportedTaxYear, load_year
from .commands.common import default_prep_year, fmt_dollars
from .models import cents_to_dollars
from .user_rules import load_rules


def _round_cents(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _line_key(value: str) -> tuple[int, str]:
    match = re.fullmatch(r"(\d+)([A-Za-z]*)", value.strip())
    return (int(match.group(1)), match.group(2).lower()) if match else (10_000, value)


def _business_rows(conn: sqlite3.Connection, *, start: date, end: date, tax_year: int) -> list[dict[str, Any]]:
    """Load eligible rows once, without multiplying rows across mapping joins.

    Matched transfers (including processor payouts) set is_payment in the ledger.
    The link exclusion also honors the pairing record if a leg's flag is stale.
    Review/rejected links do not exclude an otherwise eligible ledger row.
    """
    return [dict(row) for row in conn.execute(
        """
        SELECT t.id AS row_id, t.amount_cents, t.category_id,
               COALESCE(c.name, 'Uncategorized') AS category_name,
               COALESCE(c.is_income, 0) AS is_income,
               sm.id AS map_row_id, sm.line_number, sm.schedule_c_line,
               sm.deduction_pct, pm.pl_section, pm.display_order,
               cp.id AS contractor_payment_id
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
          LEFT JOIN schedule_c_map sm ON sm.category_id = c.id AND sm.tax_year = ?
          LEFT JOIN pl_section_map pm ON pm.category_id = c.id
          LEFT JOIN contractor_payments cp ON cp.transaction_id = t.id AND cp.tax_year = ?
         WHERE t.is_active = 1
           AND t.use_type = 'Business'
           AND t.is_payment = 0
           AND t.date >= ? AND t.date <= ?
           AND NOT EXISTS (
               SELECT 1 FROM transfer_links tl
                WHERE tl.status = 'matched'
                  AND (tl.leg_a_txn_id = t.id OR tl.leg_b_txn_id = t.id)
           )
         ORDER BY t.date, t.id
        """,
        (tax_year, tax_year, start.isoformat(), end.isoformat()),
    ).fetchall()]


def _line(number: str, contributions: list[dict[str, Any]], rule: dict[str, Any], **fields: Any) -> dict[str, Any]:
    return {
        "line_number": number,
        "actual_cents": sum(item["actual_cents"] for item in contributions),
        "deductible_cents": sum(item["deductible_cents"] for item in contributions),
        "row_ids": sorted({item["row_id"] for item in contributions if item["row_id"] is not None}),
        "rule": rule,
        "contributions": contributions,
        **fields,
    }


def _amount_contribution(row_id: str | None, actual: int, deductible: int | None = None) -> dict[str, Any]:
    return {"row_id": row_id, "actual_cents": actual, "deductible_cents": actual if deductible is None else deductible}


def _expense_line(rows: list[dict[str, Any]], *, label: str | None, cogs: bool = False) -> dict[str, Any]:
    first = rows[0]
    pct = Decimal("1") if cogs else Decimal(str(first["deduction_pct"] or 0))
    net = sum(int(row["amount_cents"]) for row in rows)
    contributions = []
    running = Decimal(0)
    rounded = 0
    for row in rows:
        actual = -int(row["amount_cents"]) if net < 0 else 0
        running += actual * pct
        next_rounded = _round_cents(running)
        contributions.append(_amount_contribution(str(row["row_id"]), actual, next_rounded - rounded))
        rounded = next_rounded
    return _line(
        str(first["line_number"]), contributions,
        {"kind": "schedule_c_map", "map_row_ids": sorted({str(row["map_row_id"]) for row in rows}),
         "deduction_pct": float(pct), "calculation": "max(-net_cents, 0) * deduction_pct; half_up"},
        line_label=label, deduction_pct=float(pct),
        txn_count=len(rows), total_cents=net,
    )


def _expense_groups(rows: list[dict[str, Any]], line_labels: dict[str, str]) -> list[dict[str, Any]]:
    """Group mapped rows by line and deduction percentage; the year's tax table names each line."""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        if row["line_number"] is not None:
            key = (str(row["line_number"]), str(row["deduction_pct"]))
            groups.setdefault(key, []).append(row)
    return sorted(
        (_expense_line(group, label=line_labels.get(key[0]), cogs=key[0] == "42") for key, group in groups.items()),
        key=lambda item: (_line_key(item["line_number"]), item["deduction_pct"]),
    )


def needs_schedule_c_line(category_name: str) -> bool:
    """Whether a business row in this category needs a Schedule C line (a map row) to reach the return.

    Every business expense category does, except those the Schedule C seed declares off the form
    (``db.SCHEDULE_C_OFF_FORM_CATEGORIES``: income-tax payments, which the return credits as payments).
    """
    from .db import SCHEDULE_C_OFF_FORM_CATEGORIES

    wanted = str(category_name or "").strip().lower()
    return all(name.lower() != wanted for name in SCHEDULE_C_OFF_FORM_CATEGORIES)


def _unmapped(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Business rows that reach no Schedule C line but need one, grouped by category."""
    groups: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row["category_id"] is not None and (
            row["is_income"] or row["map_row_id"] is not None or not needs_schedule_c_line(row["category_name"])
        ):
            continue
        name = str(row["category_name"])
        group = groups.setdefault(name, {"category_name": name, "total_cents": 0, "txn_count": 0})
        group["total_cents"] += int(row["amount_cents"])
        group["txn_count"] += 1
    return sorted(groups.values(), key=lambda item: (-abs(item["total_cents"]), item["category_name"]))


def schedule_c_unmapped_rows(conn: sqlite3.Connection, *, start: date, end: date, tax_year: int) -> list[dict[str, Any]]:
    return _unmapped(_business_rows(conn, start=start, end=end, tax_year=tax_year))


def schedule_c_map_disagreements(conn: sqlite3.Connection, *, tax_year: int) -> list[dict[str, Any]]:
    """The year's Schedule C map rows whose label and line disagree with the year's form, each with its fix.

    The year's tax table decides agreement (``YearTaxTables.schedule_c_row_disagreement``). The fix sets the row
    to the line its label names; a label no line carries leaves the line to the user. A year without shipped
    tables has no form to check rows against (readiness reports the unshipped year itself).
    """
    try:
        tables = load_year(tax_year)
    except UnsupportedTaxYear:
        return []
    found = []
    for row in conn.execute(
        """SELECT sm.id, c.name AS category_name, sm.schedule_c_line, sm.line_number
             FROM schedule_c_map sm JOIN categories c ON c.id = sm.category_id
            WHERE sm.tax_year = ? ORDER BY c.name, sm.id""",
        (tax_year,),
    ).fetchall():
        disagreement = tables.schedule_c_row_disagreement(row["schedule_c_line"], row["line_number"])
        if disagreement is None:
            continue
        line = disagreement["label_line"] or "'<line>'"
        found.append({
            "map_row_id": str(row["id"]), "category_name": str(row["category_name"]),
            "schedule_c_line": row["schedule_c_line"], "line_number": str(row["line_number"]), **disagreement,
            "next": f"finance_cli tax map set-line --year {tax_year} --category {shlex.quote(str(row['category_name']))} "
                    f"--line {line}",
        })
    return found


def describe_map_disagreement(item: dict[str, Any], *, tax_year: int) -> str:
    """One sentence naming a disagreeing map row and what the year's form says instead."""
    line_label = (f"TY{tax_year} line {item['line_number']} is {item['line_label']!r}" if item["line_label"]
                  else f"TY{tax_year} has no line {item['line_number']!r}")
    label_line = (f"{item['schedule_c_line']!r} is line {item['label_line']}" if item["label_line"]
                  else f"no TY{tax_year} line is labelled {item['schedule_c_line']!r}")
    return (f"Category {item['category_name']!r} is mapped to {item['schedule_c_line']!r} on line "
            f"{item['line_number']}, but {line_label} and {label_line}.")


def schedule_c_map_rows(conn: sqlite3.Connection, *, tax_year: int) -> list[dict[str, Any]]:
    """The year's Schedule C map as the return reads it: each category's line, the form's label for that line,
    its deduction percentage and, on the other-expenses line, its Part V description (the category name, as
    :func:`_part_v_rows` labels it). A row whose label and line disagree with the form carries the fix command.
    """
    tables = load_year(tax_year)
    other_expenses = tables.schedule_c_line_for("Other expenses")
    fixes = {item["map_row_id"]: item["next"] for item in schedule_c_map_disagreements(conn, tax_year=tax_year)}
    rows = []
    for row in conn.execute(
        """SELECT sm.id, c.name AS category_name, sm.schedule_c_line, sm.line_number, sm.deduction_pct
             FROM schedule_c_map sm JOIN categories c ON c.id = sm.category_id
            WHERE sm.tax_year = ? ORDER BY c.name""",
        (tax_year,),
    ).fetchall():
        line = str(row["line_number"])
        rows.append({
            "map_row_id": str(row["id"]), "category_name": str(row["category_name"]), "line_number": line,
            "line_label": tables.schedule_c_lines.get(line), "schedule_c_line": row["schedule_c_line"],
            "deduction_pct": float(row["deduction_pct"]),
            "part_v_description": str(row["category_name"]) if line == other_expenses else None,
            "disagrees_next": fixes.get(str(row["id"])),
        })
    return sorted(rows, key=lambda item: (_line_key(item["line_number"]), item["category_name"]))


def pl_rows(conn: sqlite3.Connection, start: date, end: date) -> list[dict[str, Any]]:
    groups: dict[tuple[str, int, str], dict[str, Any]] = {}
    for row in _business_rows(conn, start=start, end=end, tax_year=start.year):
        if row["pl_section"] is None:
            continue
        key = (str(row["pl_section"]), int(row["display_order"]), str(row["category_name"]))
        group = groups.setdefault(key, {
            "pl_section": key[0], "display_order": key[1], "category_name": key[2],
            "total_cents": 0, "txn_count": 0,
        })
        group["total_cents"] += int(row["amount_cents"])
        group["txn_count"] += 1
    return sorted(groups.values(), key=lambda item: (item["display_order"], -abs(item["total_cents"]), item["category_name"]))


def unlinked_contract_labor(conn: sqlite3.Connection, *, tax_year: int) -> dict[str, Any]:
    rows = [row for row in _business_rows(conn, start=date(tax_year, 1, 1), end=date(tax_year, 12, 31), tax_year=tax_year)
            if row["line_number"] == "11" and row["contractor_payment_id"] is None]
    total = sum((Decimal(max(-int(row["amount_cents"]), 0)) * Decimal(str(row["deduction_pct"] or 0)) for row in rows), Decimal(0))
    return {"txn_count": len(rows), "total_cents": _round_cents(total),
            "transaction_ids": [str(row["row_id"]) for row in rows]}


# A Form 1099 the business issued, or the IRS receipt for filing it, is linked to one of the contractor's payments
# with `txn evidence add --kind other`; the payments are what the form reports.
ISSUED_FORM_EVIDENCE_KIND = "other"


def contractor_rows_for_year(conn: sqlite3.Connection, *, tax_year: int, include_inactive: bool) -> list[dict[str, Any]]:
    """Contractors with the year's payments, whether a Form 1099-NEC is required, and the issued-form documents
    linked to their payments (a document on file, not a verified filing)."""
    where_clause = "WHERE COALESCE(c.data_origin, 'user') = 'user'"
    if not include_inactive:
        where_clause += " AND c.is_active = 1"
    rows = conn.execute(
        f"""
        SELECT c.id,
               c.name,
               c.tin_last4,
               c.entity_type,
               c.is_active,
               c.notes,
               COALESCE(SUM(CASE WHEN cp.tax_year = ? AND t.is_active = 1 THEN ABS(t.amount_cents) ELSE 0 END), 0) AS total_paid_cents,
               COALESCE(SUM(CASE WHEN cp.tax_year = ? AND t.is_active = 1 AND cp.paid_via_card = 0 THEN ABS(t.amount_cents) ELSE 0 END), 0) AS non_card_paid_cents,
               COALESCE(SUM(CASE WHEN cp.tax_year = ? AND t.is_active = 1 AND cp.paid_via_card = 1 THEN ABS(t.amount_cents) ELSE 0 END), 0) AS card_paid_cents,
               COALESCE(SUM(CASE WHEN cp.tax_year = ? AND t.is_active = 1 THEN 1 ELSE 0 END), 0) AS payment_count
          FROM contractors c
          LEFT JOIN contractor_payments cp ON cp.contractor_id = c.id
          LEFT JOIN transactions t ON t.id = cp.transaction_id
          {where_clause}
         GROUP BY c.id, c.name, c.tin_last4, c.entity_type, c.is_active, c.notes
         ORDER BY c.name ASC
        """,
        (tax_year, tax_year, tax_year, tax_year),
    ).fetchall()
    threshold_cents = int(load_year(tax_year).form_1099_thresholds["nec_cents"])
    contractor_rows: list[dict[str, Any]] = []
    for row in rows:
        non_card_paid_cents = int(row["non_card_paid_cents"] or 0)
        entity_type = str(row["entity_type"] or "individual")
        payments = [str(payment[0]) for payment in conn.execute(
            "SELECT cp.transaction_id FROM contractor_payments cp JOIN transactions t ON t.id = cp.transaction_id "
            "WHERE cp.contractor_id = ? AND cp.tax_year = ? AND t.is_active = 1 ORDER BY t.date, t.id",
            (row["id"], tax_year),
        ).fetchall()]
        documents = [dict(document) for document in conn.execute(
            """
            SELECT a.id AS artifact_id, a.name, a.sha256, MIN(e.transaction_id) AS transaction_id
              FROM contractor_payments cp
              JOIN transaction_evidence e ON e.transaction_id = cp.transaction_id AND e.kind = ?
              JOIN agent_artifacts a ON a.id = e.artifact_id
             WHERE cp.contractor_id = ? AND cp.tax_year = ?
             GROUP BY a.id, a.name, a.sha256
             ORDER BY a.name, a.id
            """,
            (ISSUED_FORM_EVIDENCE_KIND, row["id"], tax_year),
        ).fetchall()]
        contractor_rows.append(
            {
                "id": str(row["id"]),
                "name": str(row["name"] or ""),
                "tin_last4": (str(row["tin_last4"]) if row["tin_last4"] is not None else None),
                "entity_type": entity_type,
                "is_active": int(row["is_active"] or 0),
                "notes": (str(row["notes"]) if row["notes"] is not None else None),
                "payment_count": int(row["payment_count"] or 0),
                "total_paid_cents": int(row["total_paid_cents"] or 0),
                "non_card_paid_cents": non_card_paid_cents,
                "card_paid_cents": int(row["card_paid_cents"] or 0),
                "requires_1099": non_card_paid_cents >= threshold_cents and entity_type != "corporation",
                "payment_transaction_ids": payments,
                "issued_form_documents": documents,
            }
        )
    return contractor_rows


def contract_labor_next_commands(conn: sqlite3.Connection, *, tax_year: int, contractor_id: str | None = None) -> list[str]:
    """The steps that put the year's contract labor behind contractors and their issued Forms 1099: name the
    contractor, link each unlinked Contract Labor payment, then link the issued form or its IRS receipt.

    ``contractor_id`` is the contractor the user just named; with several contractors and none named, which one
    was paid is the user's decision (``<contractor_id>``, from ``biz contractor list``)."""
    unlinked = unlinked_contract_labor(conn, tax_year=tax_year)
    contractors = contractor_rows_for_year(conn, tax_year=tax_year, include_inactive=False)
    commands: list[str] = []
    if unlinked["transaction_ids"]:
        if not contractors:
            # `biz contractor add` prints the link commands with the new contractor's id.
            return [f"finance_cli biz contractor add --name '<contractor name>' --year {tax_year}"]
        if contractor_id is None:
            contractor_id = contractors[0]["id"] if len(contractors) == 1 else "<contractor_id>"
        commands += [f"finance_cli biz contractor link --contractor-id {contractor_id} --transaction-id {txn_id}"
                     for txn_id in unlinked["transaction_ids"]]
    for row in contractors:
        if row["requires_1099"] and not row["issued_form_documents"]:
            commands.append(
                f"finance_cli txn evidence add --txn {row['payment_transaction_ids'][0]} --artifact <artifact_id> "
                f"--kind {ISSUED_FORM_EVIDENCE_KIND}"
            )
    return commands


def _income_lines(rows: list[dict[str, Any]], line_labels: dict[str, str]) -> tuple[dict[str, Any], dict[str, Any]]:
    positive, negative = [], []
    for row in rows:
        if row["is_income"]:
            amount = int(row["amount_cents"])
            if amount > 0:
                positive.append(_amount_contribution(str(row["row_id"]), amount))
            elif amount < 0:
                negative.append(_amount_contribution(str(row["row_id"]), -amount))
    return (
        _line("1", positive, {"kind": "gross_receipts", "calculation": "positive income-category business rows"}, line_label=line_labels.get("1"), txn_count=len(positive)),
        _line("2", negative, {"kind": "returns", "calculation": "magnitude of negative income-category business rows"}, line_label=line_labels.get("2"), txn_count=len(negative)),
    )


def _line_labels(tax_year: int) -> dict[str, str]:
    """Schedule C line labels from the year's tax table, the one owner of line numbers and labels.

    A year without shipped tables has no labels (``line_label`` None); its amounts still compute, which the
    flat-rate estimate relies on.
    """
    try:
        return load_year(tax_year).schedule_c_lines
    except UnsupportedTaxYear:
        return {}


def schedule_c_transaction_groups(conn: sqlite3.Connection, *, start: date, end: date, tax_year: int) -> dict[str, Any]:
    rows = _business_rows(conn, start=start, end=end, tax_year=tax_year)
    line_labels = _line_labels(tax_year)
    income, returns = _income_lines(rows, line_labels)
    return {
        "income": {**income, "total_cents": income["actual_cents"]},
        "returns": {**returns, "total_cents": returns["actual_cents"]},
        "line_groups": _expense_groups(rows, line_labels), "unmapped": _unmapped(rows),
    }


def mileage_rate_cents(conn: sqlite3.Connection, tax_year: int) -> int:
    try:
        row = conn.execute("SELECT rate_cents FROM mileage_rates WHERE tax_year = ?", (tax_year,)).fetchone()
    except sqlite3.Error:
        row = None
    return int(row["rate_cents"]) if row and row["rate_cents"] is not None else int(load_year(tax_year).mileage_rate_cents)


def _mileage_rows(conn: sqlite3.Connection, *, tax_year: int, start: date | None = None, end: date | None = None, vehicle: str | None = None) -> list[dict[str, Any]]:
    clauses = ["tax_year = ?", "COALESCE(data_origin, 'user') = 'user'"]
    params: list[Any] = [tax_year]
    if start is not None:
        clauses.append("trip_date >= ?")
        params.append(start.isoformat())
    if end is not None:
        clauses.append("trip_date <= ?")
        params.append(end.isoformat())
    if str(vehicle or "").strip():
        clauses.append("vehicle_name = ?")
        params.append(str(vehicle).strip())
    return [dict(row) for row in conn.execute(
        f"SELECT id, miles FROM mileage_log WHERE {' AND '.join(clauses)} ORDER BY trip_date, id", tuple(params)
    ).fetchall()]


def mileage_totals(conn: sqlite3.Connection, *, tax_year: int, start: date | None = None, end: date | None = None, vehicle: str | None = None) -> dict[str, Any]:
    rows = _mileage_rows(conn, tax_year=tax_year, start=start, end=end, vehicle=vehicle)
    return {"trip_count": len(rows), "total_miles": float(sum((Decimal(str(row["miles"])) for row in rows), Decimal(0)))}


def _line_9_from_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    selected = [row for row in rows if row["line_number"] == "9"]
    pct = max((Decimal(str(row["deduction_pct"] or 0)) for row in selected), default=Decimal(1)) or Decimal(1)
    actual = max(-sum(int(row["amount_cents"]) for row in selected), 0)
    return {"actual_cents": actual, "deductible_cents": _round_cents(actual * pct), "deduction_pct": float(pct), "txn_count": len(selected)}


def line_9_transaction_deduction(conn: sqlite3.Connection, *, start: date, end: date, tax_year: int) -> dict[str, Any]:
    return _line_9_from_rows(_business_rows(conn, start=start, end=end, tax_year=tax_year))


def _mileage_summary(conn: sqlite3.Connection, rows: list[dict[str, Any]], *, tax_year: int, start: date, end: date, vehicle: str | None = None) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    trips = _mileage_rows(conn, tax_year=tax_year, start=start, end=end, vehicle=vehicle)
    rate = mileage_rate_cents(conn, tax_year)
    running = Decimal(0)
    rounded = 0
    contributions = []
    for trip in trips:
        running += Decimal(str(trip["miles"])) * rate
        next_rounded = _round_cents(running)
        contributions.append(_amount_contribution(str(trip["id"]), next_rounded - rounded))
        rounded = next_rounded
    transactions = _line_9_from_rows(rows)
    return {
        "tax_year": int(tax_year), "start_date": start.isoformat(), "end_date": end.isoformat(),
        "vehicle": str(vehicle or "").strip() or None, "rate_cents": rate, "trip_count": len(trips),
        "total_miles": float(sum((Decimal(str(trip["miles"])) for trip in trips), Decimal(0))),
        "total_deduction_cents": rounded,
        "transaction_based_line_9_cents": transactions["deductible_cents"],
        "transaction_based_line_9_txn_count": transactions["txn_count"],
    }, contributions


def mileage_summary_payload(conn: sqlite3.Connection, *, tax_year: int, start: date | None = None, end: date | None = None, vehicle: str | None = None) -> dict[str, Any]:
    start_date, end_date = start or date(tax_year, 1, 1), end or date(tax_year, 12, 31)
    rows = _business_rows(conn, start=start_date, end=end_date, tax_year=tax_year)
    summary, _ = _mileage_summary(conn, rows, tax_year=tax_year, start=start_date, end=end_date, vehicle=vehicle)
    return summary


def has_home_split_rule_conflict(rules_path: Path | None = None) -> bool:
    try:
        split_rules = load_rules(path=rules_path).split_rules if rules_path is not None else load_rules().split_rules
    except Exception:
        return False
    target_categories = {"rent", "utilities"}
    return any((rule.match_category or "").strip().lower() in target_categories
               or (rule.business_category or "").strip().lower() in target_categories for rule in split_rules)


def compute_home_office(config: dict[str, str], line_31_before_home_office: int, rules_path: Path | None = None, tax_year: int | None = None, *, conn: sqlite3.Connection | None = None) -> dict[str, Any]:
    """Compute either method without changing facts or carryforward balances.

    Current square footage comes from the legacy-shaped config. Extra inputs
    come from usable current-year facts; a prior-year ratio is reference only.
    Allowed casualty losses are reported separately for Form 4684: Form 8829
    line 34 removes them before line 35 flows to Schedule C line 30.
    """
    year = default_prep_year() if tax_year is None else tax_year
    method = str(config.get("home_office_method", "") or "").strip().lower()
    cap = max(0, int(line_31_before_home_office))
    facts: dict[str, Any] = {}
    carryforwards: list[dict[str, Any]] = []
    if conn is not None:
        tables = {row["name"] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('tax_profile', 'carryforwards')"
        ).fetchall()}
        if "tax_profile" in tables:
            facts = {fact["fact_key"]: fact["value"]
                     for fact in tax_profile.list_facts(conn, year, prefix="home_office.")
                     if fact["status"] not in {"unknown", "declined"}}
        if "carryforwards" in tables:
            from .tax_prior_year import list_live_carryforwards

            carryforwards = [row for row in list_live_carryforwards(conn, year)
                             if row["item"] == "home_office_8829"
                             and row["jurisdiction"] == "US-FED" and row["included_in_filing"]]
    prior = sum(int(row["amount_cents"]) for row in carryforwards)
    # A user who answered "no home office" has a method: none, not an unconfigured one.
    declared_none = str(facts.get("home_office.method") or "").strip().lower() == "none"
    result: dict[str, Any] = {
        "method": method if method in {"actual", "simplified"} else ("none" if declared_none else "not_configured"),
        "gross_income_cap_cents": cap, "tentative_deduction_cents": 0,
        "deduction_cents": 0, "income_limit_reduction_cents": 0, "blockers": [],
        "casualty_loss_deduction_cents": 0,
        "prior_carryover_cents": prior, "carryover_used_cents": 0,
        "carryover_remaining_cents": prior,
        "carryforward_ids": [row["id"] for row in carryforwards],
        "prior_8829_ratio_bp": facts.get("home_office.prior_8829_ratio_bp"),
    }
    if method in {"actual", "simplified"} and has_home_split_rule_conflict(rules_path=rules_path):
        raise ValueError(f"{method.capitalize()} home office cannot be combined with Rent/Utilities split rules; disable split rules first.")
    if method != "actual":
        office_sqft = max(0, int(str(config.get("home_office_sqft") or "0").strip() or "0"))
        result["office_sqft"] = office_sqft
        if method == "simplified":
            params = load_year(year).home_office
            eligible = min(office_sqft, int(params["simplified_max_sqft"]))
            tentative = eligible * int(params["simplified_rate_cents_per_sqft"])
            deduction = min(tentative, cap)
            result.update(eligible_sqft=eligible, tentative_deduction_cents=tentative,
                          deduction_cents=deduction, income_limit_reduction_cents=tentative - deduction,
                          display=f"${Decimal(deduction) / 100:,.2f}")
        else:
            result["display"] = "None (no home office)" if declared_none else "N/A (not yet configured)"
        return result

    def block(code: str, key: str, message: str) -> None:
        result["blockers"].append({
            "code": code, "fact_key": key, "message": message,
            "next_command": (f"finance_cli tax profile set --year {year} --fact-key {key} --value '<value>' "
                             "--commit --reason '<reason>'"),
        })

    for legacy_key, field, fact_key in (
        ("home_office_sqft", "office_sqft", "home_office.office_sqft"),
        ("home_total_sqft", "total_sqft", "home_office.total_sqft"),
    ):
        raw = config.get(legacy_key)
        try:
            sqft = int(str(raw).strip()) if raw is not None else 0
        except (TypeError, ValueError):
            sqft = 0
        result[field] = sqft
        if sqft <= 0:
            block("home_office_actual_missing_sqft", fact_key,
                  f"Actual home office requires a positive current-year {fact_key}.")
    if result["office_sqft"] > result["total_sqft"] > 0:
        block("home_office_actual_invalid_sqft", "home_office.office_sqft",
              "home_office.office_sqft cannot exceed home_office.total_sqft.")
    raw_expenses = facts.get("home_office.expenses")
    expenses: dict[str, dict[str, Any]] = {}
    tier_names = tax_profile.HOME_OFFICE_EXPENSE_TIERS
    if raw_expenses is None:
        block("home_office_actual_missing_expenses", "home_office.expenses",
              f"Actual home office requires home_office.expenses: {tax_profile.HOME_OFFICE_EXPENSES_SHAPE}.")
    elif problems := tax_profile.home_office_expense_problems(raw_expenses):
        for problem in problems:
            block("home_office_actual_invalid_expenses", "home_office.expenses",
                  f"{problem}. The value is {tax_profile.HOME_OFFICE_EXPENSES_SHAPE}.")
    else:
        for name, amounts in raw_expenses.items():
            expenses[name] = {"direct_cents": amounts["direct_cents"],
                              "indirect_cents": amounts["indirect_cents"]}
            if "row_ids" in amounts:
                expenses[name]["row_ids"] = amounts["row_ids"]
    result.update(expenses=expenses, tiers={}, business_ratio_bp=None)
    if result["blockers"]:
        result.update(tentative_deduction_cents=None, deduction_cents=None,
                      income_limit_reduction_cents=None, casualty_loss_deduction_cents=None,
                      display=None)
        return result

    ratio = Decimal(result["office_sqft"]) / Decimal(result["total_sqft"])
    result["business_ratio_bp"] = _round_cents(ratio * 10_000)
    totals = {"otherwise_deductible": 0, "operating": 0, "depreciation": 0}
    for name, amounts in expenses.items():
        amounts["business_cents"] = amounts["direct_cents"] + _round_cents(Decimal(amounts["indirect_cents"]) * ratio)
        totals[tier_names[name]] += amounts["business_cents"]
    remaining_income = cap
    for name, current in totals.items():
        opening = prior if name == "operating" else 0
        tentative = current + opening
        # Form 8829's otherwise-deductible tier can create a loss. Only
        # operating expenses and depreciation consume the remaining limit.
        allowed = tentative if name == "otherwise_deductible" else min(tentative, remaining_income)
        remaining_income = max(0, remaining_income - allowed)
        prior_used = min(opening, max(0, allowed - current))
        result["tiers"][name] = {
            "current_expenses_cents": current, "prior_carryover_cents": opening,
            "tentative_deduction_cents": tentative, "deduction_cents": allowed,
            "income_limit_reduction_cents": tentative - allowed,
            "carryover_used_cents": prior_used, "carryover_remaining_cents": tentative - allowed,
        }
    tentative = sum(tier["tentative_deduction_cents"] for tier in result["tiers"].values())
    allowed = sum(tier["deduction_cents"] for tier in result["tiers"].values())
    casualty = expenses.get("casualty_losses", {}).get("business_cents", 0)
    deduction = allowed - casualty
    result.update(tentative_deduction_cents=tentative, deduction_cents=deduction,
                  casualty_loss_deduction_cents=casualty,
                  income_limit_reduction_cents=tentative - allowed,
                  carryover_used_cents=result["tiers"]["operating"]["carryover_used_cents"],
                  carryover_remaining_cents=tentative - allowed,
                  display=f"${Decimal(deduction) / 100:,.2f}")
    return result


def _derived(number: str, inputs: list[tuple[dict[str, Any], int]], calculation: str) -> dict[str, Any]:
    contributions: dict[str | None, dict[str, Any]] = {}
    for line, sign in inputs:
        for item in line["contributions"]:
            row_id = item["row_id"]
            contribution = contributions.setdefault(row_id, _amount_contribution(row_id, 0))
            contribution["actual_cents"] += sign * item["actual_cents"]
            contribution["deductible_cents"] += sign * item["deductible_cents"]
    return _line(number, list(contributions.values()), {"kind": "derived", "calculation": calculation})


def schedule_c_snapshot(conn: sqlite3.Connection, *, start: date, end: date, tax_year: int, config: dict[str, str] | None = None, rules_path: Path | None = None) -> dict[str, Any]:
    """Return pre-adjustment Schedule C values and exact row-level explain data.

    Expense actuals are net outlays before deduction percentages; derived actuals
    use those actuals and derived deductibles use allowed deductions. A null
    contribution row_id denotes a configured (not ledger-derived) deduction.

    This computational snapshot always retains row explanations. Command payloads
    must omit row_ids and contributions unless the caller opts in with --explain.
    """
    rows = _business_rows(conn, start=start, end=end, tax_year=tax_year)
    line_labels = _line_labels(tax_year)
    income, returns = _income_lines(rows, line_labels)
    groups = _expense_groups(rows, line_labels)
    cogs_rows = [row for row in rows if row["line_number"] == "42"]
    # COGS is capped once across its mappings, matching the Schedule C total.
    cogs = (_expense_line(cogs_rows, label=line_labels.get("42"), cogs=True) if cogs_rows
            else _line("42", [], {"kind": "cost_of_goods_sold"}))
    cogs = {**cogs, "line_number": "4"}
    line_items = [item for item in groups if item["line_number"] != "42"]
    warnings: list[str] = []
    mileage_method = str((config or {}).get("mileage_method", "actual") or "actual").strip().lower()
    if mileage_method not in {"standard", "actual"}:
        mileage_method = "actual"
    mileage_summary = None
    if mileage_method == "standard":
        mileage_summary, contributions = _mileage_summary(conn, rows, tax_year=tax_year, start=start, end=end)
        if mileage_summary["trip_count"] == 0:
            warnings.append(f"Standard mileage method selected but no trips logged for {tax_year}.")
        label = line_labels.get("9")
        line_items = [item for item in line_items if item["line_number"] != "9"]
        line_items.append(_line("9", contributions, {"kind": "standard_mileage", "source_table": "mileage_log",
                                                  "rate_cents": mileage_summary["rate_cents"]},
                                line_label=label, deduction_pct=1.0, txn_count=mileage_summary["trip_count"]))
    line_items.sort(key=lambda item: _line_key(item["line_number"]))
    # Explain has one entry per line even when mappings have different percentages.
    expense_lines: dict[str, list[dict[str, Any]]] = {}
    for item in line_items:
        expense_lines.setdefault(item["line_number"], []).append(item)
    explained_expenses = []
    for number, items in expense_lines.items():
        if len(items) == 1:
            explained_expenses.append(items[0])
        else:
            line = _derived(number, [(item, 1) for item in items], "sum mapped expense groups")
            line["rule"]["mappings"] = [item["rule"] for item in items]
            explained_expenses.append(line)
    line_3 = _derived("3", [(income, 1), (returns, -1)], "line_1 - line_2")
    line_5 = _derived("5", [(line_3, 1), (cogs, -1)], "line_3 - line_4")
    line_6 = _line("6", [], {"kind": "other_income", "calculation": "no separately modeled other income"})
    line_7 = _derived("7", [(line_5, 1), (line_6, 1)], "line_5 + line_6")
    line_28 = _derived("28", [(item, 1) for item in line_items], "sum deductible expense lines")
    line_29 = _derived("29", [(line_7, 1), (line_28, -1)], "line_7 - line_28")
    home_office = compute_home_office(config or {}, line_29["deductible_cents"], rules_path=rules_path, tax_year=tax_year, conn=conn)
    home_amount = home_office["deduction_cents"]
    fact_keys = ["home_office.method", "home_office.office_sqft"]
    if home_office["method"] == "actual":
        fact_keys.extend(["home_office.total_sqft", "home_office.expenses"])
    line_30 = _line("30", [_amount_contribution(None, home_amount)] if home_amount else [],
                    {"kind": "home_office", "method": home_office["method"], "fact_keys": fact_keys})
    if home_amount is None:
        line_30.update(actual_cents=None, deductible_cents=None, blockers=home_office["blockers"])
        line_31 = _line("31", [], {"kind": "derived", "calculation": "line_29 - line_30"})
        line_31.update(actual_cents=None, deductible_cents=None, blockers=home_office["blockers"])
    else:
        line_31 = _derived("31", [(line_29, 1), (line_30, -1)], "line_29 - line_30")
    unmapped = _unmapped(rows)
    lines = [income, returns, line_3, cogs, line_5, line_6, line_7, *explained_expenses, line_28, line_29, line_30, line_31]
    lines.sort(key=lambda item: _line_key(item["line_number"]))
    return {
        "line_1_gross_receipts_cents": income["actual_cents"], "line_2_returns_cents": returns["actual_cents"],
        "line_4_cogs_cents": cogs["deductible_cents"], "line_7_gross_income_cents": line_7["deductible_cents"],
        "line_items": line_items, "lines": lines,
        "line_28_total_expenses_cents": line_28["deductible_cents"],
        "line_30_home_office": home_office["display"], "line_30_home_office_method": str(home_office["method"]),
        "line_30_home_office_cents": home_amount, "line_31_before_home_office_cents": line_29["deductible_cents"],
        "line_31_net_profit_cents": line_31["deductible_cents"], "home_office": home_office,
        "mileage_method": mileage_method, "mileage_summary": mileage_summary, "warnings": warnings,
        "unmapped": unmapped, "unmapped_count": sum(row["txn_count"] for row in unmapped),
    }


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _fingerprint(value: Any) -> str:
    return "sha256:" + hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _stable_export_value(value: Any) -> Any:
    """Keep source facts, not storage/audit timestamps, in a reproducible export."""
    if isinstance(value, dict):
        return {key: _stable_export_value(item) for key, item in value.items()
                if not key.endswith("_at") and key not in {"fetched_at", "last_checked_at"}}
    if isinstance(value, (list, tuple)):
        return [_stable_export_value(item) for item in value]
    return value


def _export_ledger_rows(conn, year: int) -> list[dict[str, Any]]:
    rows = [dict(row) for row in conn.execute(
        """SELECT id, date, amount_cents, category_id, use_type, is_active,
                  is_payment, parent_transaction_id, split_pct, account_id
             FROM transactions WHERE date >= ? AND date <= ? ORDER BY id""",
        (f"{year}-01-01", f"{year}-12-31"),
    ).fetchall()]
    for row in rows:
        if row["split_pct"] is not None:
            row["split_pct"] = str(Decimal(str(row["split_pct"])).normalize())
    return rows


def _export_entry(key: str, kind: str, *, provenance: list[str], status: str = "CONFIRMED",
                  jurisdiction: str = "US-FED", section: str = "Schedule C",
                  precision: str = "whole_dollar", do_not_enter: bool = False, **fields: Any) -> dict[str, Any]:
    do_not_enter = do_not_enter or status not in {"CONFIRMED", "DERIVED"}
    return {
        "entry_key": key, "kind": kind, "jurisdiction": jurisdiction, "section": section,
        "precision": precision, "status": status,
        "provenance_ids": sorted(set(provenance or [f"calculation:{key}"])),
        "do_not_enter": do_not_enter,
        "entry_ready": status in {"CONFIRMED", "DERIVED"} and not do_not_enter, **fields,
    }


def _entry_token(value: Any) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", str(value))


def _export_blocker(kind: str, detail: Any, next_command: str, **fields: Any) -> dict[str, Any]:
    return {"id": kind, "kind": kind, "code": kind, "severity": "block", "detail": detail,
            "next_command": next_command, **fields}


def _export_other_forms(conn, year: int, facts: list[dict[str, Any]]) -> tuple[dict, list[dict], list[dict]]:
    from types import SimpleNamespace

    from . import tax_doc_reconcile, tax_payments, tax_prior_year, taxdocs

    entries: list[dict] = []
    blockers: list[dict] = []
    matrix = tax_doc_reconcile.expected(SimpleNamespace(year=year), conn)["data"]["expectations"]
    document_ids = sorted({doc_id for item in matrix for doc_id in item["document_ids"]})
    documents = []
    for document_id in document_ids:
        doc = taxdocs.get_document(conn, document_id)
        if doc["status"] == "attested_none":
            documents.append(_stable_export_value(doc))
            continue
        documents.append(_stable_export_value(doc))
        for box in doc["boxes"]:
            status = "CONFIRMED" if doc["status"] == "verified" and box["verified_by"] != "unverified" else "PENDING_DOC"
            key = f"doc.{doc['doc_type']}.{_entry_token(document_id)}.{_entry_token(box['box_code'])}.page_{box['page']}"
            fields = {"amount_cents": int(box["value_cents"])} if box["value_cents"] is not None else {"text": box["value_text"]}
            if box["value_cents"] is None and not box["value_text"]:
                continue
            entries.append(_export_entry(
                key, "document_box" if box["value_cents"] is not None else "text",
                provenance=[document_id, box["id"]], status=status, section=doc["doc_type"],
                precision="cents" if box["value_cents"] is not None else "none", **fields,
            ))
        for line in doc["lines"]:
            for field in ("proceeds_cents", "basis_cents", "adj_cents", "gain_loss_cents"):
                if line[field] is None:
                    continue
                entries.append(_export_entry(
                    f"doc.{doc['doc_type']}.{_entry_token(document_id)}.line_{line['line_no']}.{field}",
                    "document_box", provenance=[document_id, line["id"]],
                    status="CONFIRMED" if doc["status"] == "verified" else "PENDING_DOC",
                    section=doc["doc_type"], precision="cents", amount_cents=int(line[field]),
                    statement_rows=[{key: value for key, value in line.items()
                                     if key not in {"id", "document_id"} and value is not None}],
                ))
        if doc["status"] != "verified":
            blockers.append(_export_blocker(
                f"document_unverified_{document_id}", f"Document {document_id} is {doc['status']}.",
                f"finance_cli tax doc verify --id {document_id} --commit --reason '<reason>'",
            ))
    for item in matrix:
        if item["status"] in {"missing", "conditional"}:
            blockers.append(_export_blocker(
                f"document_{item['status']}_{_entry_token(item['issuer_key'])}_{item['doc_type']}",
                item["summary"], f"finance_cli tax doc expected --year {year}",
                expectation={key: item.get(key) for key in ("issuer_key", "doc_type", "account_id", "source_id", "status")},
            ))
    payments = tax_payments.list_live_payments(conn, year)
    for payment in payments:
        if not tax_payments.compute_included_in_filing(payment):
            continue
        entries.append(_export_entry(
            f"payment.{_entry_token(payment['id'])}", "payment", provenance=[payment["id"]],
            jurisdiction=payment["jurisdiction"], section="Extension and Other Tax Payments",
            amount_cents=int(payment["amount_cents"]), payment_kind=payment["kind"], included_in_filing=True,
            period_label=payment["period_label"], paid_on=payment["paid_on"],
        ))
    blockers.extend(tax_payments.payment_readiness_blockers(conn, year))
    carryforwards = tax_prior_year.list_live_carryforwards(conn, year)
    for carry in carryforwards:
        included = tax_prior_year.compute_included_in_filing(carry)
        evidence = carry["evidence_class"]
        status = ("DERIVED" if evidence == "DER" else "CONFIRMED") if included else ("INFERENCE" if evidence == "INF" else "OPEN")
        entries.append(_export_entry(
            f"carryforward.{carry['item']}.{_entry_token(carry['id'])}", "carryforward",
            provenance=[carry["id"]], status=status, jurisdiction=carry["jurisdiction"],
            section="Carryforwards", amount_cents=int(carry["amount_cents"]),
            item=carry["item"], evidence_class=evidence, from_tax_year=int(carry["from_tax_year"]),
        ))
    for fact in facts:
        if not fact["fact_key"].startswith("elections."):
            continue
        value = fact["value"]
        choice = value.get("choice") if isinstance(value, dict) else value
        if not isinstance(choice, (str, bool)) or choice == "":
            blockers.append(_export_blocker(
                f"election_unanswered_{_entry_token(fact['fact_key'])}", fact["fact_key"],
                f"finance_cli tax profile set --year {year} --fact-key {fact['fact_key']} --value '<choice>' --commit --reason '<reason>'",
            ))
            continue
        status = {"inferred": "INFERENCE", "unknown": "OPEN", "declined": "OPEN",
                  "needs_reconfirm": "OPEN"}.get(fact["status"], "CONFIRMED")
        fields = {key: value[key] for key in ("attachment", "statement_rows")
                  if isinstance(value, dict) and key in value}
        entries.append(_export_entry(
            "election." + _entry_token(fact["fact_key"][len("elections."):]), "election",
            provenance=[f"fact:{fact['fact_key']}"], status=status, section="Elections",
            precision="none", choice=choice,
            jurisdiction=value.get("jurisdiction", "US-FED") if isinstance(value, dict) else "US-FED", **fields,
        ))
    return {"documents": documents, "document_expectations": matrix,
            "payments": _stable_export_value(payments),
            "carryforwards": _stable_export_value(carryforwards)}, entries, blockers


def _canonical_line_number(line: Any) -> str:
    """Strip line_/L prefixes; Part III COGS (42) is Schedule C line 4 in the export."""
    number = re.sub(r"^(?:line_|L)", "", str(line or ""), flags=re.IGNORECASE)
    return "4" if number == "42" else number


def _ruling_deduction_pct(conn, year: int, number: str, category_id: str | None) -> Decimal:
    """Deduction percentage a ruling's business cents take on its line.

    Uses the same schedule_c_map the ledger rows use: the ruling category's own
    mapping when it sits on that line, else the line's mappings (the lowest if
    they differ, so a ruling never deducts more than the ledger would). COGS
    and lines with no mapping take 100%.
    """
    if number == "4":
        return Decimal(1)
    rows = conn.execute(
        "SELECT category_id, deduction_pct FROM schedule_c_map WHERE tax_year = ? AND line_number = ?",
        (year, number),
    ).fetchall()
    own = [row for row in rows if row["category_id"] == category_id]
    pcts = [Decimal(str(row["deduction_pct"] if row["deduction_pct"] is not None else 0)) for row in (own or rows)]
    return min(pcts) if pcts else Decimal(1)


def _part_v_rows(conn, line: dict[str, Any], ledger_by_id: dict[str, dict[str, Any]],
                 ruling_sources: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Schedule C Part V (other expenses): one row per description, summing to the other-expenses line.

    A category on the other-expenses line is described by its name; its rows' deductible cents and any included
    ruling adjustment for that category add up under it. A ruling with no category is described by its label and a
    manual adjustment by its reason.
    """
    names = {str(row["id"]): str(row["name"]) for row in conn.execute("SELECT id, name FROM categories")}
    groups: dict[str, dict[str, Any]] = {}

    def add(label: str, cents: int, source_id: str) -> None:
        group = groups.setdefault(label, {"label": label, "amount_cents": 0, "source_ids": set()})
        group["amount_cents"] += int(cents)
        group["source_ids"].add(source_id)

    for item in line["contributions"]:
        # Rows reach this line through their category's map row, so every contribution is a categorized ledger row.
        add(names[str(ledger_by_id[str(item["row_id"])]["category_id"])], item["deductible_cents"], str(item["row_id"]))
    for adjustment in line["adjustments"]:
        if not adjustment["included"]:
            continue
        source = ruling_sources.get(str(adjustment.get("ruling_id"))) if adjustment.get("kind") == "ruling" else None
        if source is not None:
            label = names.get(str(source["category_id"])) or str(source["label"] or adjustment["id"])
        else:
            label = str(adjustment.get("reason") or adjustment["id"])
        add(label, adjustment["cents"], str(adjustment["id"]))
    return [{**group, "source_ids": sorted(group["source_ids"])}
            for group in sorted(groups.values(), key=lambda group: (-group["amount_cents"], group["label"]))
            if group["amount_cents"]]


def build_filing_export(conn, year: int, rules_path: Path | None = None) -> dict[str, Any]:
    """Build the one canonical filing payload; never write facts or ledger rows."""
    from . import rulings, tax_adjustments
    from .commands.ledger_cmd import compute_ledger_health
    from .db import SCHEMA_VERSION
    from .tax_intake.questions import CLOSEOUT_ONLY_KEYS

    tables = load_year(year)
    # Prep-mode facts and closeout-only answers are not part of the return, so not part of what the snapshot hashes.
    facts = [fact for fact in tax_profile.list_facts(conn, year)
             if not fact["fact_key"].startswith("prep.") and fact["fact_key"] not in CLOSEOUT_ONLY_KEYS]
    config = tax_profile.get_tax_config(conn, year)
    snapshot = schedule_c_snapshot(
        conn, start=date(year, 1, 1), end=date(year, 12, 31), tax_year=year,
        config=config, rules_path=rules_path,
    )
    ledger_rows = _export_ledger_rows(conn, year)
    ledger_by_id = {row["id"]: row for row in ledger_rows}
    health = compute_ledger_health(conn, year, rules_path=rules_path)
    blockers = [{**item, "kind": item.get("kind", item["id"]), "code": item.get("code", item["id"]), "severity": "block",
                 "next_command": item.get("next_command", item.get("next"))}
                for item in health["blockers"]]
    warnings = [*_stable_export_value(health["warnings"]), *tax_adjustments.adjustment_warnings(conn, year),
                *snapshot["warnings"]]
    for item in snapshot["home_office"]["blockers"]:
        blockers.append(_export_blocker(item["code"], item["message"], item["next_command"]))
    lines = {}
    for item in snapshot["lines"]:
        number = item["line_number"]
        lines[number] = {
            "ledger_cents": item["deductible_cents"], "filing_cents": item["deductible_cents"],
            "ledger_actual_cents": item["actual_cents"], "row_ids": item["row_ids"],
            "contributions": item["contributions"], "rule": item["rule"], "adjustments": [],
            # mileage_log trip ids have no transactions row; only ledger rows carry an amount.
            "ledger_amount_cents": sum(ledger_by_id[row_id]["amount_cents"]
                                       for row_id in item["row_ids"] if row_id in ledger_by_id),
        }
    derived_numbers = {"3", "5", "7", "28", "29", "31"}
    adjustments = []
    for item in tax_adjustments.list_approved_adjustments(conn, year):
        adjustments.append({
            "id": item["id"], "kind": item["kind"], "form": item["form"], "line": item["line"],
            "cents": int(item["amount_cents"]), "reason": item["reason"],
            "fact_key": item["fact_key"], "evidence": item["evidence"], "included": True,
        })
    # Business rows already on Schedule C reach the return through the ledger;
    # a ruling must not re-add them, so the rulings owner drops them from allocation.
    on_schedule_c = {row_id for item in snapshot["lines"] for row_id in item["row_ids"] if row_id in ledger_by_id}
    ruling_sources: dict[str, dict[str, Any]] = {}
    for item in rulings.list_filing_adjustments(conn, year, exclude_txn_ids=on_schedule_c):
        ruling_sources[str(item["ruling_id"])] = {"category_id": item["category_id"], "label": item.get("label")}
        line = item["schedule_c_line"]
        if line and not re.fullmatch(r"(?:line_|L)?\d+[a-z]?", str(line), re.IGNORECASE):
            mapped = conn.execute(
                "SELECT line_number FROM schedule_c_map WHERE tax_year = ? AND category_id = ?",
                (year, item["category_id"]),
            ).fetchone()
            line = mapped["line_number"] if mapped else None
        if not line and item["category_id"]:
            mapped = conn.execute(
                "SELECT line_number FROM schedule_c_map WHERE tax_year = ? AND category_id = ?",
                (year, item["category_id"]),
            ).fetchone()
            line = mapped["line_number"] if mapped else None
        number = _canonical_line_number(line)
        allocated = int(item["allocated_business_cents"])
        adjustment_pct = None
        if number in {"1", "6"}:
            cents = allocated  # income lines keep the ledger sign
        else:
            adjustment_pct = _ruling_deduction_pct(conn, year, number, item["category_id"])
            cents = _round_cents(Decimal(-allocated) * adjustment_pct)
        home_family = (str(item.get("intake_fact_key") or "") in {
            "expense_policy.home_rent", "expense_policy.rent", "expense_policy.utilities",
            "expense_policy.home_utilities",
        } or number == "30" or (not item.get("intake_fact_key") and number in {"20b", "25"}))
        conflict = home_family and snapshot["home_office"]["method"] in {"actual", "simplified"}
        adjustment = {
            "id": item["id"], "ruling_id": item["ruling_id"], "kind": "ruling",
            "form": "Schedule C", "line": number, "cents": cents,
            "row_ids": item["matched_txn_ids"], "included": not conflict,
        }
        if adjustment_pct is not None:
            adjustment["deduction_pct"] = float(adjustment_pct)
        if item["excluded_txn_ids"]:
            adjustment["excluded_row_ids"] = item["excluded_txn_ids"]
            warnings.append({
                "kind": "filing_ruling_rows_already_on_schedule_c", "ruling_id": item["ruling_id"],
                "row_ids": item["excluded_txn_ids"],
                "detail": "Ruling matches rows already counted on Schedule C; they are not added again.",
                "next_command": f"finance_cli rulings show --id {item['ruling_id']}",
            })
        adjustments.append(adjustment)
        if conflict:
            blockers.append(_export_blocker(
                "home_office_double_count", {"ruling_id": item["ruling_id"], "line": number},
                f"finance_cli rulings retire --id {item['ruling_id']} --commit --reason '<reason>'",
                alternative_command=f"finance_cli tax profile set --year {year} --fact-key home_office.method "
                                    "--value '<method>' --commit --reason '<reason>'",
            ))
        if item["conflicts"]:
            adjustment["included"] = False
            blockers.append(_export_blocker(
                f"filing_ruling_conflict_{item['id']}", item["conflicts"],
                f"finance_cli rulings preview --year {year}",
            ))
    other_adjustments = []
    for adjustment in adjustments:
        number = _canonical_line_number(adjustment["line"])
        if str(adjustment["form"]).lower().replace(" ", "_") not in {"schedule_c", "schedulec", "sch_c"}:
            other_adjustments.append(adjustment)
            continue
        if not number:
            blockers.append(_export_blocker(
                f"adjustment_unmapped_{adjustment['id']}", adjustment,
                f"finance_cli rulings show --id {adjustment['id']}" if adjustment.get("kind") == "ruling"
                else f"finance_cli tax adjustments list --year {year}",
            ))
            continue
        if number not in lines:
            lines[number] = {"ledger_cents": 0, "filing_cents": 0, "ledger_actual_cents": 0,
                             "ledger_amount_cents": 0, "row_ids": [], "contributions": [],
                             "rule": {"kind": "filing_adjustment"}, "adjustments": []}
        lines[number]["adjustments"].append(adjustment)
        if adjustment["included"] and lines[number]["filing_cents"] is not None:
            lines[number]["filing_cents"] += adjustment["cents"]
    for number, line in lines.items():
        line["source_ids"] = sorted(set([
            *line["row_ids"], *(item["id"] for item in line["adjustments"] if item["included"]),
            *(f"fact:{key}" for key in line["rule"].get("fact_keys", [])),
        ]))
    expense_numbers = sorted(set(lines) - derived_numbers - {"1", "2", "4", "6", "30"}, key=_line_key)

    def derive(number: str, terms: list[tuple[str, int]]) -> None:
        amounts = [lines[key]["filing_cents"] for key, _ in terms]
        value = None if any(amount is None for amount in amounts) else sum(
            lines[key]["filing_cents"] * sign for key, sign in terms
        )
        own = sum(item["cents"] for item in lines[number]["adjustments"] if item["included"])
        lines[number]["filing_cents"] = None if value is None else value + own
        lines[number]["source_ids"] = sorted(set([
            *lines[number]["source_ids"],
            *(source for key, _ in terms for source in lines[key]["source_ids"]),
        ]))

    derive("3", [("1", 1), ("2", -1)])
    derive("5", [("3", 1), ("4", -1)])
    derive("7", [("5", 1), ("6", 1)])
    derive("28", [(number, 1) for number in expense_numbers])
    derive("29", [("7", 1), ("28", -1)])
    if lines["29"]["filing_cents"] != lines["29"]["ledger_cents"]:
        home = compute_home_office(config, lines["29"]["filing_cents"], rules_path=rules_path,
                                   tax_year=year, conn=conn)
        home_amount = home["deduction_cents"]
        lines["30"]["filing_cents"] = None if home_amount is None else home_amount + sum(
            item["cents"] for item in lines["30"]["adjustments"] if item["included"]
        )
    derive("31", [("29", 1), ("30", -1)])
    # row_partition is a partition of transactions; non-transaction provenance
    # ids (mileage_log trips on line 9) are reported beside it, never looked up.
    partition, seen = [], set()
    for number in sorted(set(lines) - derived_numbers, key=_line_key):
        line = lines[number]
        fresh_ids = [row_id for row_id in line["row_ids"] if row_id not in seen]
        seen.update(fresh_ids)
        row_ids = [row_id for row_id in fresh_ids if row_id in ledger_by_id]
        contributions = [item for item in line["contributions"] if item["row_id"] in fresh_ids]
        partition.append({
            "key": f"schedule_c.line_{number}", "row_ids": row_ids, "contributions": contributions,
            "non_ledger_row_ids": [row_id for row_id in fresh_ids if row_id not in ledger_by_id],
            "ledger_cents": sum(item["deductible_cents"] for item in contributions),
            "ledger_amount_cents": sum(ledger_by_id[row_id]["amount_cents"] for row_id in row_ids),
        })
    excluded_ids = sorted(set(ledger_by_id) - seen)
    partition.append({
        "key": "excluded", "row_ids": excluded_ids,
        "ledger_cents": sum(ledger_by_id[row_id]["amount_cents"] for row_id in excluded_ids),
        "ledger_amount_cents": sum(ledger_by_id[row_id]["amount_cents"] for row_id in excluded_ids),
        "contributions": [{"row_id": row_id, "deductible_cents": ledger_by_id[row_id]["amount_cents"]}
                          for row_id in excluded_ids],
    })
    entries = []
    other_expenses = tables.schedule_c_line_for("Other expenses")
    for number, line in sorted(lines.items(), key=lambda pair: _line_key(pair[0])):
        if line["filing_cents"] is None:
            continue
        provenance = line["source_ids"]
        part_v = _part_v_rows(conn, line, ledger_by_id, ruling_sources) if number == other_expenses else []
        entries.append(_export_entry(
            f"schedule_c.line_{number}", "amount", provenance=provenance,
            status="DERIVED" if number in derived_numbers or number == "30" else "CONFIRMED",
            amount_cents=line["filing_cents"], **({"statement_rows": part_v} if part_v else {}),
        ))
    other_forms, other_entries, other_blockers = _export_other_forms(conn, year, facts)
    other_forms["adjustments"] = other_adjustments
    for adjustment in other_adjustments:
        entries.append(_export_entry(
            f"adjustment.{_entry_token(adjustment['id'])}", "amount", provenance=[adjustment["id"]],
            section=str(adjustment["form"]), amount_cents=adjustment["cents"],
            label=tax_adjustments.adjustment_label(adjustment),
        ))
    entries.extend(other_entries)
    blockers.extend(other_blockers)
    for entry in entries:
        if entry["status"] not in {"CONFIRMED", "DERIVED"}:
            blockers.append(_export_blocker(
                f"entry_not_ready_{entry['entry_key']}", {"entry_key": entry["entry_key"], "status": entry["status"]},
                f"finance_cli tax readiness --year {year}",
            ))
    blockers = [{**item, "code": item.get("code", item["kind"])} for item in blockers]
    tables_used = []
    used_keys = []
    if snapshot["home_office"]["method"] == "simplified":
        used_keys.extend(key for key in tables.entries if key.startswith("home_office."))
    if snapshot["mileage_method"] == "standard":
        used_keys.append("mileage_rate_cents")
    for key in sorted(used_keys):
        tables_used.append({"key": key, **tables.entries[key]})
    paired_ids = [row["id"] for row in conn.execute(
        """SELECT t.id FROM transactions t WHERE t.date >= ? AND t.date <= ?
             AND (t.is_payment = 1 OR EXISTS (SELECT 1 FROM transfer_links tl
                  WHERE tl.status = 'matched' AND (tl.leg_a_txn_id = t.id OR tl.leg_b_txn_id = t.id)))
             ORDER BY t.id""", (f"{year}-01-01", f"{year}-12-31"),
    )]
    payload = {
        "meta": {"year": year, "engine": "filing-export/1", "schema_version": SCHEMA_VERSION,
                 "tables_used": tables_used, "ledger_fingerprint": _fingerprint(ledger_rows),
                 "profile_fingerprint": _fingerprint(_stable_export_value(facts))},
        "schedule_c": {
            "income": {"line_1": lines["1"], "line_2_returns": lines["2"],
                       "bridge_checks": [{"check": "payout_legs_excluded", "status": "pass",
                                          "excluded_row_ids": paired_ids}]},
            "expenses": {f"line_{number}": lines[number] for number in expense_numbers},
            "line_4": lines["4"], "line_6": lines["6"],
            "line_30_home_office": {**lines["30"], "method": snapshot["home_office"]["method"]},
            "line_31": lines["31"],
            "derived": {f"line_{number}": lines[number] for number in sorted(derived_numbers | {"4", "6"}, key=_line_key)},
            "excluded": {"row_ids": excluded_ids,
                         "unclassified_row_ids": [row["id"] for row in ledger_rows if row["is_active"] and row["use_type"] is None]},
        },
        "ledger_rows": ledger_rows, "row_partition": partition, "adjustments": adjustments,
        "other_forms": other_forms, "entry_payload": entries,
        "elections": [entry["entry_key"] for entry in entries if entry["kind"] == "election"],
        "do_not_enter": ["se_tax", "nol_as_deduction", *(entry["entry_key"] for entry in entries if entry["do_not_enter"])],
        "human_only": ["identity", "send"],
        "expected_totals": [{"entry_key": entry["entry_key"], "amount_cents": entry["amount_cents"],
                             "jurisdiction": entry["jurisdiction"], "precision": entry["precision"]}
                            for entry in entries if entry["kind"] == "amount" and entry["entry_ready"]],
        "blockers": _stable_export_value(blockers), "warnings": _stable_export_value(warnings),
        "summary": {"blockers": len(blockers), "warnings": len(warnings), "entry_items": len(entries),
                    "entry_ready": sum(entry["entry_ready"] for entry in entries)},
    }
    digest = _fingerprint(payload)
    payload["meta"].update(sha256=digest, snapshot_id=None)
    payload["snapshot"] = _preview_snapshot(conn, year, digest)
    return payload


def _preview_snapshot(conn, year: int, digest: str) -> dict[str, Any]:
    """The ``snapshot`` block of an export that is not frozen (``tax filing-export`` without ``--freeze``).

    It says it is a preview (``frozen: false``, no id), names the year's frozen snapshot with the same payload
    sha256 (``matches_frozen``) and the latest frozen one, and gives the command that prints a frozen payload:
    the matching snapshot's, else the latest's. Freezing replaces the block with the snapshot's own id and version.
    """
    frozen = [dict(row) for row in conn.execute(
        "SELECT id, version, sha256 FROM tax_filing_snapshots WHERE tax_year = ? AND frozen = 1 ORDER BY version DESC",
        (year,),
    )]
    match = next((row for row in frozen if row["sha256"] == digest), None)
    latest = frozen[0] if frozen else None
    shown = match or latest
    return {
        "id": None, "sha256": digest, "frozen": False,
        "matches_frozen": {"id": match["id"], "version": match["version"]} if match else None,
        "latest_frozen": {"id": latest["id"], "version": latest["version"], "sha256": latest["sha256"]} if latest else None,
        "frozen_payload_command": f"finance_cli tax filing-export --show {shown['id']}" if shown else None,
    }


def _entry_label(entry: dict[str, Any], line_labels: dict[str, str], issuers: dict[str, str]) -> str:
    """What a return entry is, in the words of the form it goes on; a form box names its payer.

    ``issuers`` maps a document's entry-key token to its issuer (``other_forms.documents`` of the same payload).
    """
    key, kind, section = entry["entry_key"], entry["kind"], entry["section"]
    if key.startswith("schedule_c.line_"):
        number = key[len("schedule_c.line_"):]
        return f"Schedule C line {number}: {line_labels[number]}" if number in line_labels else f"Schedule C line {number}"
    if kind == "payment":
        period = f" {entry['period_label']}" if entry.get("period_label") else ""
        return (f"{section}: {entry['jurisdiction']} {str(entry['payment_kind']).replace('_', ' ')} payment{period}, "
                f"paid {entry['paid_on']}")
    if kind == "carryforward":
        return f"{section}: {entry['jurisdiction']} {str(entry['item']).replace('_', ' ')} from TY{entry['from_tax_year']}"
    if kind == "election":
        return f"{section}: {key.split('.', 1)[1].replace('_', ' ')}"
    if key.startswith("doc."):
        parts = key.split(".")
        form = f"{section} from {issuers[parts[2]]}"
        if parts[-1].startswith("page_"):
            return f"{form} box {parts[-2]} (page {parts[-1][len('page_'):]})"
        return f"{form} {parts[-2].replace('_', ' ')} {parts[-1].removesuffix('_cents').replace('_', ' ')}"
    return str(entry["label"]) if key.startswith("adjustment.") else key


def filing_entry_rows(payload: dict[str, Any]) -> list[dict[str, str]]:
    """Each return entry of a filing export as the user reads it: entry key, form label, value in dollars, status.

    Schedule C Part V rows (statement rows under the other-expenses line) follow their line, indented.
    """
    line_labels = _line_labels(int(payload["meta"]["year"]))
    issuers = {_entry_token(doc["id"]): str(doc["issuer_name"] or doc["issuer_key"])
               for doc in payload["other_forms"]["documents"]}
    rows = []
    for entry in payload["entry_payload"]:
        if "amount_cents" in entry:
            value = fmt_dollars(cents_to_dollars(int(entry["amount_cents"])))
        elif "choice" in entry:
            choice = entry["choice"]
            value = ("Yes" if choice else "No") if isinstance(choice, bool) else str(choice)
        else:
            value = str(entry.get("text", ""))
        status = entry["status"].lower().replace("_", " ") + ("" if entry["entry_ready"] else "; do not enter")
        rows.append({"key": entry["entry_key"], "label": _entry_label(entry, line_labels, issuers), "value": value,
                     "status": status})
        if not entry["entry_key"].startswith("schedule_c."):
            continue
        for statement in entry.get("statement_rows") or ():
            rows.append({"key": "", "label": f"  Part V: {statement['label']}",
                         "value": fmt_dollars(cents_to_dollars(int(statement["amount_cents"]))), "status": ""})
    return rows


def _blocker_text(item: dict[str, Any], year: int) -> str:
    from .commands import ledger_cmd

    if item["kind"] in ledger_cmd.CHECK_WORDS:
        detail = ledger_cmd.blocker_text(item, year)
    else:
        detail = item["detail"] if isinstance(item["detail"], str) else _canonical_json(item["detail"])
    return f"{item['kind']}: {detail} Next: {item['next_command']}"


def render_filing_markdown(payload: dict[str, Any]) -> str:
    lines = [f"# Filing export — TY{payload['meta']['year']}", "", f"Payload {payload['meta']['sha256']}", "",
             "## Schedule C and other return entries", "",
             "| Entry | Amount / choice | Status |", "| --- | ---: | --- |"]
    for row in filing_entry_rows(payload):
        cells = (str(row[name]).replace("|", chr(92) + "|") for name in ("label", "value", "status"))
        lines.append("| " + " | ".join(cells) + " |")
    lines.extend(["", "## Blockers"])
    lines.extend(f"- {_blocker_text(item, payload['meta']['year'])}" for item in payload["blockers"])
    if not payload["blockers"]:
        lines.append("None.")
    return "\n".join(lines) + "\n"


def render_filing_text(payload: dict[str, Any]) -> list[str]:
    """The filing export's entries and blockers as terminal lines, from the same rows as the markdown.

    Each line leads with the entry key a readback names the entry by.
    """
    rows = filing_entry_rows(payload)
    widths = {name: max((len(row[name]) for row in rows), default=0) for name in ("key", "label", "value")}
    lines = [f"  {row['key']:<{widths['key']}}  {row['label']:<{widths['label']}}  "
             f"{row['value']:>{widths['value']}}  {row['status']}" for row in rows]
    lines.extend(f"[blocker] {_blocker_text(item, payload['meta']['year'])}" for item in payload["blockers"])
    return lines


def freeze_filing_export(conn, year: int, *, allow_blockers: bool = False, reason: str | None = None,
                         note: str | None = None, rules_path: Path | None = None,
                         before_commit: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    """Append a frozen payload in the same database transaction as its read.

    ``before_commit`` runs with the frozen payload after the insert and before the
    savepoint is released; if it raises, nothing is persisted.
    """
    from .exceptions import ValidationError

    conn.execute("SAVEPOINT filing_export_freeze")
    try:
        payload = build_filing_export(conn, year, rules_path=rules_path)
        override = str(reason or "").strip()
        if payload["blockers"] and (not allow_blockers or not override):
            raise ValidationError(
                "Filing export has blockers; freezing requires --allow-blockers --reason.",
                error_code="filing_export_blocked", context={"blockers": payload["blockers"]},
                next_steps=[f"finance_cli tax readiness --year {year}"],
            )
        previous = conn.execute(
            "SELECT id, version FROM tax_filing_snapshots WHERE tax_year = ? ORDER BY version DESC LIMIT 1", (year,),
        ).fetchone()
        version = int(previous["version"]) + 1 if previous else 1
        snapshot_id = f"tfs_{uuid4().hex}"
        payload["snapshot"] = {"id": snapshot_id, "sha256": payload["meta"]["sha256"], "version": version, "frozen": True}
        payload["meta"]["snapshot_id"] = snapshot_id
        conn.execute(
            """INSERT INTO tax_filing_snapshots
               (id,tax_year,version,sha256,payload_json,markdown,ledger_fingerprint,profile_fingerprint,
                tables_used_json,blockers_json,frozen,supersedes_id,created_by,note,blocker_override_reason)
               VALUES (?,?,?,?,?,?,?,?,?,?,1,?,'user',?,?)""",
            (snapshot_id, year, version, payload["meta"]["sha256"], _canonical_json(payload),
             render_filing_markdown(payload), payload["meta"]["ledger_fingerprint"],
             payload["meta"]["profile_fingerprint"], _canonical_json(payload["meta"]["tables_used"]),
             _canonical_json(payload["blockers"]), previous["id"] if previous else None,
             note, override if payload["blockers"] else None),
        )
        if before_commit is not None:
            before_commit(payload)
        conn.execute("RELEASE SAVEPOINT filing_export_freeze")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT filing_export_freeze")
        conn.execute("RELEASE SAVEPOINT filing_export_freeze")
        raise
    return payload


def _filing_snapshot_row(conn, snapshot_id: str):
    from .exceptions import ValidationError

    row = conn.execute("SELECT * FROM tax_filing_snapshots WHERE id = ?", (snapshot_id,)).fetchone()
    if row is None:
        raise ValidationError(f"Filing snapshot not found: {snapshot_id}", error_code="snapshot_not_found")
    return row


def compare_filing_snapshot(conn, snapshot_id: str, rules_path: Path | None = None) -> dict[str, Any]:
    """Every input of a frozen snapshot against a fresh filing export: what changed since it was frozen."""
    row = _filing_snapshot_row(conn, snapshot_id)
    frozen = json.loads(row["payload_json"])
    current = build_filing_export(conn, int(row["tax_year"]), rules_path=rules_path)
    before = {item["id"]: item for item in frozen["ledger_rows"]}
    after = {item["id"]: item for item in current["ledger_rows"]}
    changed = sorted(key for key in before.keys() | after.keys() if before.get(key) != after.get(key))
    filed_entries = {entry["entry_key"]: entry for entry in frozen.get("entry_payload") or []}
    now_entries = {entry["entry_key"]: entry for entry in current.get("entry_payload") or []}
    entry_changes = [
        {"entry_key": key, "filed": (filed_entries.get(key) or {}).get("amount_cents"), "now": (now_entries.get(key) or {}).get("amount_cents")}
        for key in sorted(filed_entries.keys() | now_entries.keys())
        if (filed_entries.get(key) or {}).get("amount_cents") != (now_entries.get(key) or {}).get("amount_cents")
        or (key in filed_entries) != (key in now_entries)
    ]
    ledger_changed = row["ledger_fingerprint"] != current["meta"]["ledger_fingerprint"]
    profile_changed = row["profile_fingerprint"] != current["meta"]["profile_fingerprint"]
    payload_changed = row["sha256"] != current["meta"]["sha256"]
    return {
        "id": snapshot_id, "snapshot_id": snapshot_id, "year": row["tax_year"], "sha256": row["sha256"],
        "current_sha256": current["meta"]["sha256"], "changed": ledger_changed or profile_changed or payload_changed,
        "changed_row_ids": changed, "entry_changes": entry_changes,
        "ledger_changed": ledger_changed, "profile_changed": profile_changed, "payload_changed": payload_changed,
        "blocker_override_reason": row["blocker_override_reason"], "frozen_at": row["created_at"],
    }


def verify_filing_snapshot(conn, snapshot_id: str, rules_path: Path | None = None) -> dict[str, Any]:
    """The single owner of "does this frozen snapshot still match the books": ``current``, ``stale`` or ``filed``.

    ``stale``: the books changed after the freeze, before any handoff of it (``changes`` says what, in the
    words of :func:`tax_review.snapshot_changes`); the gate treats it as an unmet condition. ``filed``:
    the snapshot whose return was handed off (``tax_review.last_handoff``) stays the filed return; what was
    recorded since is ``since_filing``, never staleness, and ``filed.superseded_by`` names a snapshot
    frozen since for a new filing.
    """
    from . import tax_review  # noqa: PLC0415 - tax_review reads this module's comparison back

    comparison = compare_filing_snapshot(conn, snapshot_id, rules_path=rules_path)
    year = int(comparison["year"])
    handoff = tax_review.last_handoff(conn, year)
    filed = handoff is not None and tax_review._sha_equal(handoff["snapshot_sha256"], comparison["sha256"])  # noqa: SLF001
    since = tax_review.changes_since_filing(conn, year, handoff=handoff, comparison=comparison) if filed else None
    stale = comparison["changed"] and not filed
    return {
        **{key: value for key, value in comparison.items() if key != "changed"},
        "stale": stale,
        "status": "filed" if filed else "stale" if stale else "current",
        "changes": tax_review.snapshot_changes(conn, year, comparison, filed=False) if stale else [],
        "filed": (
            {"handed_off_at": handoff["issued_at"], "handed_off_local": handoff["issued_local"], "superseded_by": handoff["superseded_by"]}
            if filed
            else None
        ),
        "since_filing": since,
    }


def snapshot_staleness(conn, year: int, rules_path: Path | None = None) -> dict[str, Any]:
    """Readiness freshness surface; missing snapshots are explicit, not stale."""
    row = conn.execute(
        "SELECT id FROM tax_filing_snapshots WHERE tax_year = ? AND frozen = 1 ORDER BY version DESC LIMIT 1",
        (year,),
    ).fetchone()
    if row is None:
        return {"id": None, "snapshot_id": None, "sha256": None, "status": "missing", "stale": False, "changes": [],
                "filed": None, "since_filing": None,
                "changed_row_ids": [], "ledger_changed": False, "profile_changed": False, "payload_changed": False}
    return verify_filing_snapshot(conn, row["id"], rules_path=rules_path)
