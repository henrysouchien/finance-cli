"""Home-office setup and method comparison backed by the shared tax bridge."""

from __future__ import annotations

import re
import sqlite3
from datetime import date
from pathlib import Path
from typing import Any

from finance_cli import tax_profile
from finance_cli.exceptions import ValidationError
from finance_cli.ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, resolve_backup
from finance_cli.models import cents_to_dollars
from finance_cli.tax_bridge import compute_home_office, schedule_c_snapshot

_YEAR_RE = re.compile(r"^\d{4}$")


def _validate_year(year: Any) -> int:
    value = str(year or "").strip()
    if not _YEAR_RE.match(value):
        raise ValidationError("year must be in YYYY format")
    tax_year = int(value)
    if tax_year < 2000 or tax_year > 2100:
        raise ValidationError("year must be between 2000 and 2100")
    return tax_year


def _validate_sqft(value: Any, *, field_name: str) -> int:
    try:
        sqft = int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field_name} must be an integer") from exc
    if sqft <= 0:
        raise ValidationError(f"{field_name} must be greater than 0")
    return sqft


def setup_home_office_tracking(
    conn: sqlite3.Connection,
    *,
    year: Any,
    sqft: Any,
    method: str = "simplified",
    total_sqft: Any = None,
    commit: bool = False,
    reason: str | None = None,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Preview home-office facts; write them only with commit and a reason."""
    tax_year = _validate_year(year)
    normalized_method = str(method or "simplified").strip().lower()
    if normalized_method not in {"simplified", "actual"}:
        raise ValidationError("method must be simplified or actual")
    office_sqft = _validate_sqft(sqft, field_name="sqft")
    normalized_total_sqft = None
    if total_sqft not in (None, ""):
        normalized_total_sqft = _validate_sqft(total_sqft, field_name="total_sqft")
        if office_sqft > normalized_total_sqft:
            raise ValidationError("sqft must be less than or equal to total_sqft")
    normalized_reason = str(reason or "").strip()
    if commit and not normalized_reason:
        raise ValidationError("--commit requires --reason")

    before_config = tax_profile.get_tax_config(conn, tax_year)
    updates = {"home_office_method": normalized_method, "home_office_sqft": str(office_sqft)}
    if normalized_total_sqft is not None:
        updates["home_total_sqft"] = str(normalized_total_sqft)
    changed_keys = sorted(key for key, value in updates.items() if before_config.get(key) != value)
    preview_config = {**before_config, **updates}
    try:
        computation = compute_home_office(
            preview_config, 0, rules_path=rules_path, tax_year=tax_year, conn=conn,
        )
    except ValueError as exc:
        raise ValidationError(str(exc)) from exc
    tentative = computation.get("tentative_deduction_cents")
    plan = LedgerPlan(
        op="setup.home_office_tracking",
        selector={"tax_year": tax_year},
        reason=normalized_reason or None,
        rows=[
            {"table": "tax_profile", "pk": f"{tax_year}:{tax_profile.legacy_key_to_fact_key(key)}",
             "old": {"value": before_config.get(key)}, "new": {"value": updates[key]}}
            for key in changed_keys
        ],
    )
    batch_id = backup_path = None
    if commit and changed_keys:
        backup_path = resolve_backup(conn)
        applied: list[dict[str, Any]] = []
        try:
            if not conn.in_transaction:
                conn.execute("BEGIN")
            for key in changed_keys:
                tax_profile.set_fact(
                    conn, tax_year, tax_profile.legacy_key_to_fact_key(key),
                    tax_profile.legacy_value_to_fact_value(key, updates[key]),
                    evidence={"reason": normalized_reason, "command": "setup.home_office_tracking"},
                    commit=False, applied_rows=applied,
                )
            batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    data = canonical_mutation_envelope(
        dry_run=not commit, would_change=len(changed_keys), plan_hash=plan.hash,
        batch_id=batch_id, backup_path=backup_path,
        next_command=None if commit else f"setup_home_office_tracking(year='{tax_year}', sqft={office_sqft}, method='{normalized_method}', total_sqft={normalized_total_sqft!r}, commit=True, reason='<reason>')",
        extra={
            "tax_year": tax_year, "method": normalized_method, "office_sqft": office_sqft,
            "eligible_sqft": computation.get("eligible_sqft"), "total_sqft": normalized_total_sqft,
            "tentative_deduction_cents": tentative,
            "tentative_deduction": cents_to_dollars(tentative) if tentative is not None else None,
            "updated_keys": changed_keys, "config": preview_config,
            "blockers": computation.get("blockers", []),
        },
    )
    summary = {
        "tax_year": tax_year, "updated_count": len(changed_keys) if commit else 0,
        "would_update_count": len(changed_keys), "tentative_deduction_cents": tentative,
        "dry_run": not commit,
    }
    action = "Configured" if commit else "Would configure"
    return {"data": data, "summary": summary,
            "cli_report": f"{action} {normalized_method} home-office tracking for {tax_year}: {office_sqft} sqft."}


def handle_setup(args, conn: sqlite3.Connection, *, rules_path: Path | None = None) -> dict[str, Any]:
    return setup_home_office_tracking(
        conn, year=getattr(args, "year", ""), sqft=getattr(args, "sqft", None),
        method=getattr(args, "method", "simplified"), total_sqft=getattr(args, "total_sqft", None),
        commit=bool(getattr(args, "commit", False)), reason=getattr(args, "reason", None),
        rules_path=rules_path,
    )


def compare_home_office(
    conn: sqlite3.Connection, *, year: Any, rules_path: Path | None = None,
) -> dict[str, Any]:
    """Compare both methods against the same pre-home-office Schedule C income."""
    tax_year = _validate_year(year)
    config = tax_profile.get_tax_config(conn, tax_year)
    snapshot = schedule_c_snapshot(
        conn, start=date(tax_year, 1, 1), end=date(tax_year, 12, 31), tax_year=tax_year,
        config={**config, "home_office_method": ""}, rules_path=rules_path,
    )
    income = int(snapshot["line_31_before_home_office_cents"])
    methods = {
        method: compute_home_office(
            {**config, "home_office_method": method}, income,
            rules_path=rules_path, tax_year=tax_year, conn=conn,
        )
        for method in ("simplified", "actual")
    }
    simplified, actual = methods["simplified"], methods["actual"]
    blockers = [blocker for result in methods.values() for blocker in result.get("blockers", [])]
    simple_amount, actual_amount = simplified["deduction_cents"], actual["deduction_cents"]
    impact = actual_amount - simple_amount if actual_amount is not None and simple_amount is not None else None
    preferred = None if impact in (None, 0) else ("actual" if impact > 0 else "simplified")
    statement = "A simplified year defers carryover; it does not destroy the prior Form 8829 carryover."
    lines = [f"HOME OFFICE COMPARISON - {tax_year}",
             f"Income limit before home office: ${cents_to_dollars(max(0, income)):,.2f}"]
    for method, result in methods.items():
        amount = result["deduction_cents"]
        if amount is None:
            lines.append(f"{method.title()}: blocked")
            lines.extend(f"  {blocker.get('message', str(blocker))}" for blocker in result.get("blockers", []))
        else:
            reduction = int(result.get("income_limit_reduction_cents", 0))
            lines.append(f"{method.title()}: ${cents_to_dollars(amount):,.2f}; income-limit reduction ${cents_to_dollars(reduction):,.2f}")
            casualty = result.get("casualty_loss_deduction_cents", 0)
            if casualty:
                lines.append(
                    f"  Casualty loss deduction (separate from Schedule C line 30): "
                    f"${cents_to_dollars(casualty):,.2f}"
                )
    if impact is not None:
        lines.append(f"Actual minus simplified deduction: ${cents_to_dollars(impact):,.2f}")
    lines.append(statement)
    data = {
        "tax_year": tax_year, "configured_method": config.get("home_office_method"),
        **methods, "income_limit_cents": max(0, income), "dollar_impact_cents": impact,
        "preferred_method": preferred, "carryover_statement": statement, "blockers": blockers,
    }
    return {"data": data, "summary": {"ok": not blockers, "blockers": len(blockers)},
            "cli_report": "\n".join(lines)}


def handle_compare(args, conn: sqlite3.Connection, *, rules_path: Path | None = None) -> dict[str, Any]:
    from finance_cli.advisory.tax_tables import default_prep_year

    year = getattr(args, "year", None)
    return compare_home_office(conn, year=default_prep_year() if year is None else year, rules_path=rules_path)
