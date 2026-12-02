"""Manual filing-only adjustments and their human-approval lifecycle.

``propose``, ``approve`` and ``reject`` preview by default; writes require
``--commit --reason`` and use ledger_guard's audited mutation envelope.
``propose --supersedes ID`` preserves the previous row, pointing it at the new
live proposal (the same convention as tax_payments). Approval changes status,
not the adjustment id. Only live approved rows are includable in a filing.
``approve --id ID`` selects one proposal; without ``--id``, approval applies
to all proposals for ``--year`` (also the existing approval-required MCP tool's
contract). Approval records the human ``user`` actor; agent/system actors
cannot approve. ``reject --id ID`` excludes a live adjustment without deletion.
Ruling-derived adjustments are listed directly from rulings, never persisted.
"""

from __future__ import annotations

import json
import shlex
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from . import rulings, tax_profile
from .commands.common import default_prep_year
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, preview_plan

VALID_KINDS = ("home_office", "reclass", "attested_item", "platform_tieout", "manual")

# The form line an answered intake fact belongs on, in the form's words (the export label and the readiness finding).
_FACT_LINES: dict[str, tuple[str, str, str]] = {
    tax_profile.PREMIUMS_FACT_KEY: ("Schedule 1", "17", "self-employed health insurance"),
}


def adjustment_label(row: Any) -> str:
    """An adjustment as the form names it: ``Schedule 1 line 17: self-employed health insurance``."""
    known = _FACT_LINES.get(str(row.get("fact_key") or ""))
    what = known[2] if known and (known[0], known[1]) == (str(row["form"]), str(row["line"])) else row.get("reason")
    return f"{row['form']} line {row['line']}" + (f": {what}" if what else "")


def _propose_command(year: int, fact_key: str, amount_cents: int) -> str:
    form, line, _ = _FACT_LINES[fact_key]
    return shlex.join([
        "finance_cli", "tax", "adjustments", "propose", "--year", str(year), "--form", form, "--line", line,
        "--amount-cents", str(amount_cents), "--kind", "attested_item", "--fact-key", fact_key,
    ])


def _unrecorded_fact_findings(conn, tax_year: int) -> list[dict[str, Any]]:
    """An answered fact whose amount belongs on a form line (health premiums on Schedule 1 line 17) with no live
    adjustment carrying it: the deduction would be left off the return. A rejected adjustment is the user's decision."""
    carried = {row["fact_key"] for row in conn.execute(
        "SELECT fact_key FROM tax_adjustments WHERE tax_year = ? AND supersedes_id IS NULL AND fact_key IS NOT NULL",
        (int(tax_year),),
    ).fetchall()}
    findings = []
    for fact_key, (form, line, what) in _FACT_LINES.items():
        fact = tax_profile.get_fact(conn, tax_year, fact_key)
        value = fact.get("value") if fact else None
        cents = value.get("annual_cents") if isinstance(value, dict) else None
        if fact_key in carried or not isinstance(cents, int) or isinstance(cents, bool) or cents <= 0:
            continue
        findings.append({
            "kind": "fact_without_adjustment", "fact_key": fact_key, "adjustment_id": None,
            "detail": (f"{fact_key} is answered (${cents / 100:,.2f}) but no {form} line {line} ({what}) adjustment "
                       "carries it, so the return would leave it out. Propose it from the answer, then the user "
                       "approves it."),
            "next_command": _propose_command(tax_year, fact_key, cents),
        })
    return findings


def compute_included_in_filing(row: Any) -> bool:
    return row["status"] == "approved" and row["supersedes_id"] is None


def serialize_adjustment(row: Any) -> dict[str, Any]:
    result = dict(row)
    result["evidence"] = json.loads(result.get("evidence_json") or "{}")
    result["included_in_filing"] = compute_included_in_filing(result)
    return result


def list_live_adjustments(conn, tax_year: int) -> list[dict[str, Any]]:
    return [serialize_adjustment(row) for row in conn.execute(
        "SELECT * FROM tax_adjustments WHERE tax_year = ? AND supersedes_id IS NULL ORDER BY id",
        (int(tax_year),),
    ).fetchall()]


def list_approved_adjustments(conn, tax_year: int) -> list[dict[str, Any]]:
    """The manual-adjustment read surface for filing-export (T11)."""
    return [row for row in list_live_adjustments(conn, tax_year) if row["included_in_filing"]]


def adjustment_warnings(conn, tax_year: int) -> list[dict[str, Any]]:
    """What keeps adjustments from the return: proposals not yet approved (never filing inputs) and answered facts
    no adjustment carries. Each ``next_command`` is a preview that runs as printed."""
    return [{
        "kind": "proposed_adjustment", "adjustment_id": row["id"],
        "detail": f"Proposed {adjustment_label(row)} (${int(row['amount_cents']) / 100:,.2f}) is excluded until the user approves it.",
        "next_command": f"finance_cli tax adjustments approve --year {tax_year} --id {row['id']}",
    } for row in list_live_adjustments(conn, tax_year) if row["status"] == "proposed"] + _unrecorded_fact_findings(conn, tax_year)


def _year(args) -> int:
    value = getattr(args, "year", None)
    return default_prep_year() if value is None else int(value)


def _actor(args, default: str) -> str:
    actor = str(getattr(args, "actor", None) or default).strip()
    if actor not in ("user", "agent", "system"):
        raise ValidationError("--actor must be user, agent, or system", error_code="invalid_actor")
    return actor


def _reason(args) -> str:
    reason = str(getattr(args, "reason", None) or "").strip()
    if getattr(args, "commit", False) and not reason:
        raise ValidationError("--reason is required with --commit", error_code="missing_reason")
    return reason


def _live_row(conn, adjustment_id: str, year: int | None = None) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM tax_adjustments WHERE id = ? AND supersedes_id IS NULL", (adjustment_id,),
    ).fetchone()
    if row is None:
        raise NotFoundError(f"No live tax adjustment {adjustment_id!r}", error_code="adjustment_not_found")
    if year is not None and int(row["tax_year"]) != int(year):
        raise ValidationError(
            f"Adjustment {adjustment_id} belongs to {row['tax_year']}, not {year}",
            error_code="adjustment_year_mismatch",
        )
    return dict(row)


def _next(leaf: str, args) -> str:
    fields = ("year", "form", "line", "amount_cents", "kind", "fact_key", "evidence_json", "supersedes", "actor") if leaf == "propose" else ("year", "adjustment_id", "actor")
    tokens = ["finance_cli", "tax", "adjustments", leaf]
    for field in fields:
        value = getattr(args, field, None)
        if (field == "kind" and value == "manual") or (field == "actor" and value == ("agent" if leaf == "propose" else "user")):
            continue
        if value is not None:
            flag = "id" if field == "adjustment_id" else field.replace("_", "-")
            tokens.extend([f"--{flag}", shlex.quote(str(value))])
    tokens.append("--commit")
    return " ".join(tokens)


def _finish(args, conn, leaf: str, plan: LedgerPlan, *, extra: dict[str, Any], actor: str) -> dict[str, Any]:
    commit = bool(getattr(args, "commit", False))
    if commit:
        data = commit_plan(
            conn, plan, actor=actor, surface=str(getattr(args, "surface", None) or "cli"),
            extra={"side_effects": ["tax_adjustments"] if plan.rows else [], **extra},
        )
    else:
        next_command = _next(leaf, args)
        reason_flag = shlex.quote(str(getattr(args, "reason", None))) if getattr(args, "reason", None) else "<reason>"
        data = preview_plan(plan, next_command=next_command, extra={
            "side_effects": [], "commit_command": f"{next_command} --reason {reason_flag}", **extra,
        })
    return {
        "data": data,
        "summary": {"dry_run": not commit, "would_change": data["would_change"]},
        "cli_report": (
            f"tax adjustments {leaf}: {'committed' if commit else 'preview; no changes written'}, "
            f"{data['would_change']} row change(s)"
            + "".join(f"; {adjustment_label(item)} ${int(item['amount_cents']) / 100:,.2f} ({item['id']})"
                      for item in extra.get("adjustments") or [])
            + ("." if commit else f". Next: {data['commit_command']}")
        ),
    }


def handle_adjustments_propose(args, conn) -> dict[str, Any]:
    year = _year(args)
    reason = _reason(args)
    actor = _actor(args, "agent")
    fields = ("form", "line", "amount_cents")
    if not getattr(args, "commit", False) and all(getattr(args, key, None) is None for key in fields):
        return _finish(args, conn, "propose", LedgerPlan(op="tax.adjustments.propose"), extra={"tax_year": year}, actor=actor)
    if any(getattr(args, key, None) is None or str(getattr(args, key)).strip() == "" for key in fields):
        raise ValidationError("--form, --line and --amount-cents are required", error_code="missing_adjustment_fields")
    amount = getattr(args, "amount_cents")
    if isinstance(amount, bool) or not isinstance(amount, int):
        raise ValidationError("--amount-cents must be signed integer cents", error_code="invalid_amount")
    kind = getattr(args, "kind", None) or "manual"
    if kind not in VALID_KINDS:
        raise ValidationError(f"--kind must be one of {', '.join(VALID_KINDS)}", error_code="invalid_kind")
    raw_evidence = getattr(args, "evidence_json", None) or "{}"
    try:
        evidence = json.loads(raw_evidence) if isinstance(raw_evidence, str) else raw_evidence
        if not isinstance(evidence, dict):
            raise ValueError("expected an object")
        evidence_json = json.dumps(evidence, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"--evidence-json must be a JSON object: {exc}", error_code="invalid_evidence") from exc
    prior_id = getattr(args, "supersedes", None)
    prior = _live_row(conn, str(prior_id), year) if prior_id else None
    adjustment_id = f"tadj_{uuid4().hex}"
    values = {
        "id": adjustment_id, "tax_year": year, "form": str(args.form).strip(), "line": str(args.line).strip(),
        "amount_cents": amount, "kind": kind, "reason": reason, "fact_key": getattr(args, "fact_key", None),
        "evidence_json": evidence_json, "status": "proposed", "proposed_by": actor,
        "approved_by": None, "approved_at": None, "supersedes_id": None,
    }
    rows = [LedgerRowChange(table_name="tax_adjustments", row_pk=adjustment_id, new=values)]
    if prior is not None:
        rows.append(LedgerRowChange(table_name="tax_adjustments", row_pk=prior["id"], old=prior, new={"supersedes_id": adjustment_id}))
    plan = LedgerPlan(op="tax.adjustments.propose", selector={"year": year, "supersedes": prior_id}, reason=reason, rows=rows)
    commit = bool(getattr(args, "commit", False))
    # The id is assigned when the proposal is saved; a preview names none, so nothing points at a row that never exists.
    shown = serialize_adjustment(values if commit else {**values, "id": None})
    result = _finish(args, conn, "propose", plan, actor=actor, extra={
        "tax_year": year, "adjustment": shown, "superseded_id": prior_id,
    })
    what = f"{adjustment_label(values)} ${amount / 100:,.2f} ({kind}{', from ' + values['fact_key'] if values['fact_key'] else ''})"
    if commit:
        approve = f"finance_cli tax adjustments approve --year {year} --id {adjustment_id}"
        result["data"]["next"] = approve
        result["cli_report"] = (f"tax adjustments propose TY{year}: proposed {adjustment_id}: {what}. It is left out of "
                                f"the return until the user approves it: {approve} (preview, then the commit it prints).")
    else:
        result["cli_report"] = (f"tax adjustments propose TY{year}: preview, would propose {what}; no changes written "
                                f"(the id is assigned when it is saved). Next: {result['data']['commit_command']}")
    return result


def _status_change(args, conn, status: str) -> dict[str, Any]:
    leaf = "approve" if status == "approved" else "reject"
    adjustment_id = getattr(args, "adjustment_id", None)
    year = _year(args)
    if adjustment_id:
        selected = [_live_row(conn, str(adjustment_id), getattr(args, "year", None))]
        year = int(selected[0]["tax_year"])
    elif leaf == "approve":
        # The existing approval-required MCP tool is year-scoped. Its human
        # approval applies to the proposed batch; CLI --id selects one row.
        selected = [dict(row) for row in conn.execute(
            "SELECT * FROM tax_adjustments WHERE tax_year = ? AND status = 'proposed' AND supersedes_id IS NULL ORDER BY id",
            (year,),
        ).fetchall()]
    else:
        selected = []
        if getattr(args, "commit", False):
            raise ValidationError("--id is required", error_code="missing_adjustment_id")
    if leaf == "approve":
        tax_profile.require_prep_mode(conn, year)
    reason = _reason(args)
    actor = _actor(args, "user")
    if leaf == "approve" and getattr(args, "commit", False) and actor != "user":
        raise ValidationError("Only a human user may approve filing adjustments", error_code="human_approval_required")
    changes = []
    adjustments = []
    for row in selected:
        if row["status"] == status:
            adjustments.append(serialize_adjustment(row))
            continue
        if leaf == "approve" and row["status"] != "proposed":
            raise ValidationError("Only proposed adjustments can be approved; propose a replacement", error_code="adjustment_not_proposed")
        update = {"status": status}
        if status == "approved":
            update.update(approved_by=actor, approved_at=datetime.now(timezone.utc).isoformat())
        changes.append(LedgerRowChange(table_name="tax_adjustments", row_pk=row["id"], old=row, new=update))
        adjustments.append(serialize_adjustment({**row, **update}))
    plan = LedgerPlan(op=f"tax.adjustments.{leaf}", selector={"year": year, "adjustment_id": adjustment_id}, reason=reason, rows=changes)
    extra = {"tax_year": year, "adjustments": adjustments}
    if len(adjustments) == 1:
        extra["adjustment"] = adjustments[0]
    return _finish(args, conn, leaf, plan, extra=extra, actor=actor)


def handle_adjustments_approve(args, conn) -> dict[str, Any]:
    return _status_change(args, conn, "approved")


# Gate on the selected row's actual year when --year is omitted, on both CLI
# and MCP, rather than allowing the wrapper to gate the default year instead.
handle_adjustments_approve._prep_gated = True  # type: ignore[attr-defined]


def handle_adjustments_reject(args, conn) -> dict[str, Any]:
    return _status_change(args, conn, "rejected")


def handle_adjustments_list(args, conn) -> dict[str, Any]:
    year = _year(args)
    adjustments = list_live_adjustments(conn, year)
    ruling_adjustments = rulings.list_filing_adjustments(conn, year)
    warnings = adjustment_warnings(conn, year)
    return {
        "data": {"tax_year": year, "adjustments": adjustments, "ruling_adjustments": ruling_adjustments, "warnings": warnings},
        "summary": {"count": len(adjustments), "rulings": len(ruling_adjustments), "warnings": len(warnings)},
        "cli_report": f"tax adjustments TY{year}: {len(adjustments)} manual row(s), {len(ruling_adjustments)} active filing-adjustment ruling(s).",
    }
