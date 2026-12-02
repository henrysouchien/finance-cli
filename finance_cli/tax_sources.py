"""Tax source inventory, coverage matrix, evidence state machine and CLI handlers.

Tables (migration 092): ``tax_sources``, ``tax_source_accounts``,
``tax_source_evidence`` (append-only, ``supersedes_id`` history) and
``tax_source_candidates``.

State model (single owner: this module):

* ``unknown`` is *derived, never stored*: an expected cell (a statement month or an
  expected form) with no live evidence row is ``unknown``.
* ``requested`` -> ``acquired`` -> ``reconciled`` (code-validated tie-out; the server
  recomputes the numbers and rejects a claimed ``reconciled`` that does not tie) or
  ``attested`` (requires a statement; only for ``zero_activity`` / ``no_form_issued``)
  or ``blocked`` (reason code).
* Source rollup: ``complete_verified`` (every expected cell ``reconciled``),
  ``complete_with_attestations`` (every cell ``reconciled`` or ``attested``, at least one
  ``attested``) and ``incomplete``. "Complete" is never emitted otherwise.

A live evidence row has ``supersedes_id IS NULL``; committing a new row for the same
cell points the previous live row at the new one.
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import sqlite3
from collections.abc import Callable, Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from .commands.common import default_prep_year
from .exceptions import ConflictError, NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, commit_plan
from .tax_constants import (
    ACCESS_MODE_SET,
    ATTESTATION_KINDS,
    BLOCKED_REASONS,
    DISCOVERED_VIA_VALUES,
    EVIDENCE_KINDS,
    EVIDENCE_STATES,
    RECONCILE_METHODS,
    SOURCE_KINDS,
    SOURCE_ROLES,
    SOURCE_STATUSES,
)
from .tax_intake.issuer_patterns import ISSUER_PATTERNS, validate_discovery_patterns
from .tax_profile import get_fact

# Kinds that expect monthly statements unless expected_json says ``"statements": "none"``.
STATEMENT_DEFAULT_KINDS: frozenset[str] = frozenset(
    {"bank", "card", "brokerage", "wallet", "payment_processor", "platform", "store_card"}
)
STATEMENT_MODES: tuple[str, ...] = ("monthly", "none")

_MONTH_EVIDENCE_KINDS = frozenset({"statement_month", "activity_export", "attestation"})
_FORM_EVIDENCE_KINDS = frozenset({"tax_form", "attestation"})
_MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")
_YEAR_RE = re.compile(r"^(\d{4})$")
_CREDIT_ACCOUNT_TYPES = frozenset({"credit", "credit_card", "card"})  # = statement_totals' card kinds
_CREDIT_SOURCE_KINDS = frozenset({"card", "store_card"})
_INT_TEXT_RE = re.compile(r"^[+-]?\d+$")

# Cell rank: higher is better evidence. Aggregation across accounts takes the minimum.
_CELL_RANK: dict[str, int] = {
    "unknown": 0,
    "blocked": 1,
    "requested": 2,
    "acquired": 3,
    "attested": 4,
    "reconciled": 5,
}
_COMPLETE_CELLS = frozenset({"reconciled", "attested"})

_CONNECTION_CONSENT_WINDOW_DAYS = 30
_CONNECTION_IDLE_DAYS = 90
_PAYMENT_RE = re.compile(r"\b(?:payment|pymt|pmt|autopay|bill\s*pay)\b", re.I)
_TRANSFER_RE = re.compile(r"\b(?:transfer|xfer|fund(?:ing)?|deposit|withdrawal|add\s+money|cashout|ach)\b", re.I)
_INTEREST_RE = re.compile(r"\binterest(?:\s+(?:paid|payment|credit|earned))?\b", re.I)
_LAST_FOUR_RE = re.compile(r"(?:ending\s+(?:in\s+)?|last\s*[- ]?(?:4|four)\s*[:#-]?\s*|[xX*]{2,}\s*)(\d{4})\b", re.I)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _get(row: Any, key: str, default: Any = None) -> Any:
    if row is None:
        return default
    if isinstance(row, Mapping):
        return row.get(key, default)
    try:
        return row[key]
    except (IndexError, KeyError):
        return default


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (name,),
        ).fetchone()
        is not None
    )


def _clean(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _resolve_year(raw: Any) -> int:
    if raw is None:
        return int(default_prep_year())
    try:
        return int(raw)
    except (TypeError, ValueError):
        raise ValidationError(f"--year must be an integer; got {raw!r}", error_code="invalid_year") from None


def _require_choice(value: Any, allowed: tuple[str, ...] | frozenset[str], field: str, error_code: str) -> str:
    text = str(value).strip() if value is not None else ""
    if text not in allowed:
        raise ValidationError(
            f"{field} must be one of {', '.join(sorted(allowed) if isinstance(allowed, frozenset) else allowed)}; "
            f"got {value!r}",
            error_code=error_code,
        )
    return text


def _valid_date(value: Any, field: str) -> str | None:
    text = _clean(value)
    if text is None:
        return None
    try:
        date.fromisoformat(text)
    except ValueError:
        raise ValidationError(f"{field} must be YYYY-MM-DD; got {value!r}", error_code="invalid_date") from None
    return text


def _load_json_object(raw: Any, field: str, error_code: str) -> dict[str, Any]:
    if raw is None or raw == "":
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    try:
        parsed = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} is not valid JSON: {exc}", error_code=error_code) from None
    if not isinstance(parsed, dict):
        raise ValidationError(f"{field} must be a JSON object", error_code=error_code)
    return parsed


def _render_command(parts: list[str], options: list[tuple[str, Any]]) -> str:
    tokens = ["finance_cli", *parts]
    for flag, value in options:
        if value is None or value == "" or value is False:
            continue
        if value is True:
            tokens.append(flag)
        else:
            tokens.extend([flag, shlex.quote(str(value))])
    return " ".join(tokens)


def _status_command(year: int | None) -> str:
    return f"finance_cli tax sources status --year {year}" if year is not None else "finance_cli tax sources status"


def add_source_command(year: int) -> str:
    """The step that records one institution in the year's inventory; angle-bracket values are the user's."""
    return (
        f"finance_cli tax sources add --year {year} --kind <{'|'.join(SOURCE_KINDS)}> "
        f"--institution '<institution name>' --role <{'|'.join(SOURCE_ROLES)}> --reason '<why>'"
    )


_DATE_PLACEHOLDER = "<YYYY-MM-DD>"


def update_source_command(
    year: int,
    source_id: str,
    *,
    opened_on: str | None = None,
    closed_on: str | None = None,
    reason: str | None = None,
) -> str:
    """The step that records a source's open/close dates; months outside them are not expected.

    Without dates it is the preview that lists the source's unknown cells and the dated command.
    """
    options: list[tuple[str, Any]] = [("--year", year), ("--source", source_id)]
    if opened_on is not None or closed_on is not None:
        options += [("--opened-on", opened_on), ("--closed-on", closed_on), ("--commit", True), ("--reason", reason or "<why>")]
    return _render_command(["tax", "sources", "update"], options)


def count_sources(conn: sqlite3.Connection, year: int) -> int:
    """How many institutions the year's inventory records (any status); none while the table is absent."""
    if not _table_exists(conn, "tax_sources"):
        return 0
    return int(conn.execute("SELECT COUNT(*) FROM tax_sources WHERE tax_year = ?", (year,)).fetchone()[0])


def _handler_result(data: dict[str, Any], report: str, summary: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "data": data,
        "summary": summary if summary is not None else {"dry_run": data.get("dry_run"), "would_change": data.get("would_change")},
        "cli_report": report,
    }


def _preview_envelope(
    op: str,
    *,
    next_command: str,
    rows: list[dict[str, Any]] | None = None,
    selector: dict[str, Any] | None = None,
    reason: str | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    plan = LedgerPlan(op=op, selector=selector or {}, reason=reason, rows=rows or [])
    return canonical_mutation_envelope(
        dry_run=True,
        would_change=len(plan.rows),
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=next_command,
        extra=extra,
    )


# ---------------------------------------------------------------------------
# Expected periods (coverage matrix inputs)
# ---------------------------------------------------------------------------


def parse_expect(text: str | None) -> dict[str, Any]:
    """Parse ``--expect`` shorthand (``statements=monthly,1099-INT``) or a JSON object.

    ``key=value`` items set ``statements`` (``monthly``/``none``) or ``forms`` (``;``-joined);
    bare items are expected form names.
    """
    raw = _clean(text)
    if raw is None:
        return {}
    if raw.startswith("{"):
        expected = _load_json_object(raw, "--expect", "invalid_expect")
    else:
        expected = {}
        forms: list[str] = []
        for token in raw.split(","):
            token = token.strip()
            if not token:
                continue
            if "=" in token:
                key, _, value = token.partition("=")
                key, value = key.strip(), value.strip()
                if key == "statements":
                    expected["statements"] = value
                elif key == "forms":
                    forms.extend(item.strip() for item in value.split(";") if item.strip())
                else:
                    raise ValidationError(
                        f"--expect key {key!r} is not supported (use statements=… or form names)",
                        error_code="invalid_expect",
                    )
            else:
                forms.append(token)
        if forms:
            expected["forms"] = forms
    statements = expected.get("statements")
    if statements is not None and statements not in STATEMENT_MODES:
        raise ValidationError(
            f"expected statements must be one of {', '.join(STATEMENT_MODES)}; got {statements!r}",
            error_code="invalid_expect",
        )
    forms_value = expected.get("forms")
    if forms_value is not None:
        if not isinstance(forms_value, list) or not all(isinstance(item, str) and item.strip() for item in forms_value):
            raise ValidationError("expected forms must be a list of form names", error_code="invalid_expect")
        expected["forms"] = list(dict.fromkeys(item.strip() for item in forms_value))
    return expected


def _expected_spec(source_row: Any) -> tuple[str, list[str]]:
    expected = _load_json_object(_get(source_row, "expected_json"), "expected_json", "invalid_expect")
    statements = expected.get("statements")
    if statements is None:
        statements = "monthly" if _get(source_row, "kind") in STATEMENT_DEFAULT_KINDS else "none"
    forms = expected.get("forms") or []
    if not isinstance(forms, list):
        raise ValidationError("expected_json.forms must be a list", error_code="invalid_expect")
    return str(statements), [str(item) for item in forms]


def expected_periods_for_source(source_row: Any, tax_year: int) -> tuple[list[str], list[str]]:
    """Return ``(expected_months, expected_forms)`` for a source in ``tax_year``.

    Months are bounded by ``opened_on`` / ``closed_on`` month; forms come from
    ``expected_json["forms"]``.
    """
    statements, forms = _expected_spec(source_row)
    months: list[str] = []
    if statements == "monthly":
        opened = _clean(_get(source_row, "opened_on"))
        closed = _clean(_get(source_row, "closed_on"))
        for month in range(1, 13):
            period = f"{int(tax_year)}-{month:02d}"
            if opened and period < opened[:7]:
                continue
            if closed and period > closed[:7]:
                continue
            months.append(period)
    return months, forms


# ---------------------------------------------------------------------------
# Matrix derivation + rollup
# ---------------------------------------------------------------------------


def _live_evidence(conn: sqlite3.Connection, source_id: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT *
          FROM tax_source_evidence
         WHERE source_id = ?
           AND supersedes_id IS NULL
         ORDER BY created_at, rowid
        """,
        (source_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _linked_account_ids(conn: sqlite3.Connection, source_id: str) -> list[str]:
    return [
        str(row[0])
        for row in conn.execute(
            "SELECT account_id FROM tax_source_accounts WHERE source_id = ? ORDER BY account_id",
            (source_id,),
        ).fetchall()
    ]


def account_roles(conn: sqlite3.Connection, year: int) -> dict[str, str]:
    """The role (business, personal, mixed) the user gave the year's source covering each account.

    A source covers the accounts linked to it; a source with no linked account covers the accounts at its
    institution (the institution key candidate discovery matches accounts to sources by). An account two
    sources cover with different roles, or only sources of role ``unknown``, has no role here.
    """
    sources = [
        dict(row) for row in conn.execute(
            "SELECT id, institution_name, role FROM tax_sources WHERE tax_year = ? AND status != 'not_applicable'",
            (int(year),),
        ).fetchall()
    ]
    if not sources:
        return {}
    patterns = _discovery_patterns(conn, int(year))
    roles: dict[str, set[str]] = {}
    unlinked_by_key: dict[str, list[dict[str, Any]]] = {}
    for source in sources:
        linked = _linked_account_ids(conn, source["id"])
        for account_id in linked:
            roles.setdefault(account_id, set()).add(source["role"])
        if not linked:
            key = _institution_key(_issuer_name(source["institution_name"], patterns))
            unlinked_by_key.setdefault(key, []).append(source)
    if unlinked_by_key:
        for account in conn.execute("SELECT id, institution_name FROM accounts").fetchall():
            if str(account["id"]) in roles:
                continue
            key = _institution_key(_issuer_name(str(account["institution_name"] or ""), patterns))
            for source in unlinked_by_key.get(key, ()):
                roles.setdefault(str(account["id"]), set()).add(source["role"])
    return {
        account_id: next(iter(found))
        for account_id, found in roles.items()
        if len(found) == 1 and next(iter(found)) != "unknown"
    }


def _row_form(row: Mapping[str, Any]) -> str | None:
    raw = row.get("detail_json")
    if not raw:
        return None
    try:
        detail = json.loads(raw)
    except ValueError:
        return None
    if isinstance(detail, dict):
        return _clean(detail.get("form"))
    return None


def _cell_label(row: Mapping[str, Any]) -> str:
    state = str(row["state"])
    if state == "blocked" and row.get("blocked_reason"):
        return f"blocked:{row['blocked_reason']}"
    return state


def cell_rank(cell: str) -> int:
    return _CELL_RANK[cell.split(":", 1)[0]]


def _best_cell(rows: list[Mapping[str, Any]]) -> str:
    if not rows:
        return "unknown"
    best = rows[0]
    for row in rows[1:]:
        # Rows arrive oldest-first; on a rank tie the newer row wins.
        if cell_rank(_cell_label(row)) >= cell_rank(_cell_label(best)):
            best = row
    return _cell_label(best)


def _aggregate_cell(
    rows: list[dict[str, Any]], accounts: list[str], derived: Mapping[str, str] | None = None
) -> str:
    """The cell's state: each linked account's best evidence (its own rows, the source-level rows, which speak for
    every account of the source, and ``derived``: the account's state its imported records give), and the weakest
    account decides."""
    if not accounts:
        return _best_cell([row for row in rows if row.get("account_id") is None])
    cells = []
    for account in accounts:
        cell = _best_cell([row for row in rows if row.get("account_id") in (None, account)])
        recorded = (derived or {}).get(account, "unknown")
        cells.append(recorded if cell_rank(recorded) > cell_rank(cell) else cell)
    return min(cells, key=cell_rank)


def source_matrix(
    conn: sqlite3.Connection,
    source_row: Any,
    tax_year: int,
    *,
    live_rows: list[dict[str, Any]] | None = None,
    linked_accounts: list[str] | None = None,
    form_states: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    statement_states: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Derive ``(month_cells, form_cells)`` for every expected month and form.

    A month cell, per linked account, is the stronger of its source evidence (the manifest's file, a mark) and the
    account's imported statement for that month (``statement_totals.statement_month_states``: reconciled when its
    rows tie to the statement's balances). A form cell is the stronger of its source evidence and the form's state
    in the tax documents (``tax_doc_reconcile.source_form_states``: imported, tied by ``tax doc reconcile``, or
    attested as never issued). Callers reading many sources pass both maps in."""
    source_id = str(_get(source_row, "id"))
    months, forms = expected_periods_for_source(source_row, tax_year)
    live = live_rows if live_rows is not None else _live_evidence(conn, source_id)
    linked = linked_accounts if linked_accounts is not None else _linked_account_ids(conn, source_id)
    accounts = sorted(set(linked) | {str(row["account_id"]) for row in live if row.get("account_id") is not None})

    if months and accounts and statement_states is None:
        from .statement_totals import statement_month_states

        statement_states = statement_month_states(conn, tax_year)
    month_cells: dict[str, str] = {}
    for period in months:
        rows = [
            row for row in live if row["period"] == period and row["evidence_kind"] in _MONTH_EVIDENCE_KINDS
        ]
        derived = {
            account: state["state"] for account in accounts
            if (state := (statement_states or {}).get((account, period))) is not None
        }
        month_cells[period] = _aggregate_cell(rows, accounts, derived)

    if forms and form_states is None:
        from .tax_doc_reconcile import source_form_states

        form_states = source_form_states(conn, tax_year)
    year_text = str(int(tax_year))
    form_cells: dict[str, str] = {}
    for form in forms:
        rows = [
            row
            for row in live
            if row["period"] == year_text
            and row["evidence_kind"] in _FORM_EVIDENCE_KINDS
            and (_row_form(row) == form or (_row_form(row) is None and len(forms) == 1))
        ]
        evidence = _aggregate_cell(rows, accounts)
        document = (form_states or {}).get((source_id, form), {}).get("state", "unknown")
        form_cells[form] = document if cell_rank(document) > cell_rank(evidence) else evidence
    return month_cells, form_cells


def compute_source_rollup(source_row: Any, month_cells: Mapping[str, str], form_cells: Mapping[str, str]) -> str:
    """Roll expected cells up; never ``complete_*`` unless every cell has evidence."""
    if _get(source_row, "status") == "not_applicable":
        return "not_applicable"
    cells = [*month_cells.values(), *form_cells.values()]
    if not cells or any(cell not in _COMPLETE_CELLS for cell in cells):
        return "incomplete"
    if all(cell == "reconciled" for cell in cells):
        return "complete_verified"
    return "complete_with_attestations"


_DATE_FIX_DETAIL = {
    ("opened_on",): "record the date it opened",
    ("closed_on",): "record the date it closed",
}


def unknown_cells(
    year: int,
    source_row: Any,
    month_cells: Mapping[str, str],
    form_cells: Mapping[str, str],
    ledger_rows: Mapping[str, int],
) -> list[dict[str, Any]]:
    """Every expected cell still ``unknown``, each with the step that clears it.

    A month clears by recording the source's open (close) date only when that date is needed and
    unknown: the date is not recorded yet, a later (earlier) month has evidence, and the books show
    no activity on the source's accounts that month (activity means the account was open). Every
    other unknown month, and an expected form, clears only by recording its evidence. A
    ``not_applicable`` source expects nothing.
    """
    if _get(source_row, "status") == "not_applicable":
        return []
    source_id = str(_get(source_row, "id"))
    covered = sorted(period for period, cell in month_cells.items() if cell != "unknown")
    acquire = _render_command(
        ["ingest", "manifest", "sync-evidence"], [("--dir", "<folder with the downloaded statements>"), ("--year", year)]
    )
    cells: list[dict[str, Any]] = []
    for period, cell in month_cells.items():
        if cell != "unknown":
            continue
        flags: tuple[str, ...] = ()
        if covered and not ledger_rows.get(period):
            if period < covered[0] and not _clean(_get(source_row, "opened_on")):
                flags = ("opened_on",)
            elif period > covered[-1] and not _clean(_get(source_row, "closed_on")):
                flags = ("closed_on",)
        if flags:
            detail = (f"no statement recorded and no activity in the books that month; if the account was not open "
                      f"then, {_DATE_FIX_DETAIL[flags]}")
            next_command = update_source_command(year, source_id, **{flag: _DATE_PLACEHOLDER for flag in flags})
        else:
            detail = "no statement recorded yet; acquire it and record it from the acquisition manifest"
            next_command = acquire
        cells.append(
            {"family": "month", "period": period, "state": "unknown", "dates": list(flags), "detail": detail, "next": next_command}
        )
    for form, cell in form_cells.items():
        if cell != "unknown":
            continue
        cells.append(
            {
                "family": "form",
                "period": form,
                "state": "unknown",
                "dates": [],
                "detail": "no form recorded; import it when it arrives, or record that none was issued",
                "next": _render_command(["tax", "doc", "expected"], [("--year", year)]),
            }
        )
    return cells


def artifact_path(rows: list[Mapping[str, Any]], placeholder: str) -> str:
    """The file a cell's evidence recorded (the manifest's folder and the file's name), else ``placeholder``."""
    for row in reversed(rows):
        relpath = _clean(row.get("artifact_relpath"))
        if relpath is None:
            continue
        manifest = json.loads(row.get("detail_json") or "{}").get("manifest_path")
        return str(Path(manifest).parent / relpath) if manifest else relpath
    return placeholder


def acquired_cells(
    year: int,
    source_row: Any,
    month_cells: Mapping[str, str],
    form_cells: Mapping[str, str],
    live: list[Mapping[str, Any]],
    form_states: Mapping[tuple[str, str], Mapping[str, Any]],
    accounts: list[str],
    statement_states: Mapping[tuple[str, str], Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Every expected cell ``acquired`` but not yet reconciled, each with the step that reconciles it.

    A month reconciles once its statement is imported and the imported rows tie to the statement's balances
    (``statement_totals.statement_month_states``); a month whose import does not tie names the tie-out that shows
    the difference. A form reconciles when its imported copy is verified and ``tax doc reconcile`` ties it
    (``tax_doc_reconcile.source_form_states``).
    """
    if _get(source_row, "status") == "not_applicable":
        return []
    source_id = str(_get(source_row, "id"))
    institution = str(_get(source_row, "institution_name"))
    cells: list[dict[str, Any]] = []
    for period, cell in month_cells.items():
        if cell != "acquired":
            continue
        untied = next((statement_states[(account, period)]["statement"] for account in accounts
                       if statement_states.get((account, period), {}).get("state") == "acquired"), None)
        if untied is not None:
            figures = ", ".join(
                f"{label} " + ("-" if (cents := untied[key]) is None
                               else f"{'-' if cents < 0 else ''}${abs(cents) / 100:,.2f}")
                for label, key in (("opening", "opening_cents"), ("rows", "net_cents"), ("closing", "closing_cents"))
            )
            detail = f"statement imported, but its rows do not tie to its balances ({untied['status']}: {figures})"
            next_command = _render_command(["ingest", "tieout"], [("--year", year), ("--account-id", untied["account_id"])])
        else:
            # The statement still to import: never the file of an account whose import already ties.
            rows = [row for row in live if row["period"] == period and row["evidence_kind"] in _MONTH_EVIDENCE_KINDS
                    and statement_states.get((str(row.get("account_id")), period), {}).get("state") != "reconciled"]
            detail = "statement on file, not imported yet; importing it ties the balance roll"
            next_command = _render_command(["ingest", "statement"], [
                ("--file", artifact_path(rows, "<the statement PDF>")), ("--institution", institution)])
        cells.append({"family": "month", "period": period, "state": "acquired", "detail": detail, "next": next_command})
    for form, cell in form_cells.items():
        if cell != "acquired":
            continue
        state = form_states.get((source_id, form), {})
        documents, unverified = state.get("document_ids") or [], state.get("unverified") or []
        if unverified:
            detail, next_command = ("imported, but its boxes are not verified yet",
                                    _render_command(["tax", "doc", "verify"], [("--id", unverified[0])]))
        elif documents:
            detail = "imported, not yet tied to the books; tie or explain each income box"
            next_command = _render_command(["tax", "doc", "reconcile"], [("--year", year), ("--doc", documents[0])])
        else:
            from .tax_doc_reconcile import import_command

            rows = [row for row in live if row["period"] == str(int(year)) and row["evidence_kind"] in _FORM_EVIDENCE_KINDS]
            detail = "form on file, not imported yet; import it with its extraction payload"
            next_command = import_command(year, {"issuer_key": state.get("issuer_key") or "<issuer-key>",
                                                 "doc_type": form, "on_file": artifact_path(rows, "<the form PDF>")})
        cells.append({"family": "form", "period": form, "state": "acquired", "detail": detail, "next": next_command})
    return cells


# ---------------------------------------------------------------------------
# Server-side validation
# ---------------------------------------------------------------------------


def _as_cents(value: Any, field: str, *, next_steps: list[str]) -> int:
    if not isinstance(value, bool):
        if isinstance(value, int):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, str) and _INT_TEXT_RE.fullmatch(value.strip()):
            return int(value.strip())
    raise ValidationError(
        f"Reconcile detail field {field} must be an integer number of cents; got {value!r}",
        error_code="reconcile_tieout_failed",
        next_steps=next_steps,
    )


def _first_present(detail: Mapping[str, Any], keys: tuple[str, ...]) -> tuple[str, Any] | None:
    for key in keys:
        if detail.get(key) is not None:
            return key, detail[key]
    return None


def parse_detail_json(raw: Any) -> dict[str, Any] | None:
    if raw is None or raw == "":
        return None
    return _load_json_object(raw, "--detail-json", "detail_json_invalid")


def validate_reconcile_detail(
    state: str,
    reconcile_method: str | None,
    detail: Mapping[str, Any] | None,
    *,
    tax_year: int | None = None,
    account_type: str | None = None,
    command_for: Callable[[dict[str, Any]], str] | None = None,
) -> dict[str, Any] | None:
    """Recompute the tie-out for a ``reconciled`` claim; reject if it does not tie.

    Returns the verdict (``{"method", "tied": True, "computed": {...}}``) for ``reconciled``,
    or ``None`` for any other state (nothing to validate). ``command_for`` renders the same
    claim with another detail object; a refusal uses it for its corrected command.

    ``balance_roll`` follows the statement tie-out convention (`statement_totals.tieout`): ``net``
    is the ledger change (money in positive, money out negative). A bank balance is what the
    account holds, so ``closing = opening + net``; a credit card balance is the amount owed
    (positive), so ``closing = opening - net``.
    """
    if state != "reconciled":
        return None
    next_steps = [_status_command(tax_year)]
    if reconcile_method not in RECONCILE_METHODS:
        raise ValidationError(
            f"--reconcile-method is required when marking reconciled; one of {', '.join(RECONCILE_METHODS)}",
            error_code="reconcile_method_required",
            next_steps=next_steps,
        )
    if not isinstance(detail, Mapping):
        raise ValidationError(
            "--detail-json (an object with the tie-out numbers) is required when marking reconciled",
            error_code="reconcile_detail_required",
            next_steps=next_steps,
        )

    if reconcile_method == "balance_roll":
        missing = [key for key in ("opening_cents", "closing_cents") if detail.get(key) is None]
        net_value = detail.get("net_cents")
        if net_value is None:
            if detail.get("credits_cents") is None or detail.get("debits_cents") is None:
                missing.append("net_cents (or credits_cents and debits_cents)")
        if missing:
            raise ValidationError(
                f"Reconcile detail does not tie: balance_roll is missing {', '.join(missing)}",
                error_code="reconcile_tieout_failed",
                next_steps=next_steps,
            )
        opening = _as_cents(detail["opening_cents"], "opening_cents", next_steps=next_steps)
        closing = _as_cents(detail["closing_cents"], "closing_cents", next_steps=next_steps)
        if net_value is not None:
            net = _as_cents(net_value, "net_cents", next_steps=next_steps)
        else:
            net = _as_cents(detail["credits_cents"], "credits_cents", next_steps=next_steps) - _as_cents(
                detail["debits_cents"], "debits_cents", next_steps=next_steps
            )
        credit = str(detail.get("account_type") or account_type or "") in _CREDIT_ACCOUNT_TYPES

        def rolled(opening_cents: int, net_cents: int) -> int:
            """The closing balance the convention expects."""
            return opening_cents - net_cents if credit else opening_cents + net_cents

        expected = rolled(opening, net)
        if closing != expected:
            if credit:
                convention = (
                    "credit card: opening_cents and closing_cents are the balance owed (positive), net_cents is the "
                    "ledger change (charges negative, payments and credits positive), so closing = opening - net"
                )
                computed = f"opening {opening} - net ({net}) = {expected}"
                if opening <= 0 and closing <= 0 and (opening or closing):
                    reading = ((-opening, net, -closing), "with the balances as positive amounts owed")
                else:
                    reading = ((opening, -net, closing), "with net_cents's sign flipped (charges negative)")
            else:
                convention = (
                    "bank: opening_cents and closing_cents are the account balance, net_cents is the ledger change "
                    "(deposits positive, withdrawals negative), so closing = opening + net"
                )
                computed = f"opening {opening} + net ({net}) = {expected}"
                reading = ((opening, -net, closing), "with net_cents's sign flipped (withdrawals negative)")
            fixed = reading[0]
            corrected = reading if rolled(fixed[0], fixed[1]) == fixed[2] else None
            base = {key: value for key, value in detail.items() if key not in ("credits_cents", "debits_cents")}
            message = (
                f"Reconcile detail does not tie (balance_roll, {convention}): {computed}, "
                f"but closing_cents is {closing} (off by {closing - expected})"
            )
            steps: list[str] = []
            if corrected is not None:
                (fixed_opening, fixed_net, fixed_closing), label = corrected
                message += f". Read {label}, the same numbers tie"
                if command_for is not None:
                    steps.append(
                        command_for(
                            {**base, "opening_cents": fixed_opening, "net_cents": fixed_net, "closing_cents": fixed_closing}
                        )
                    )
            elif command_for is not None:
                balance = "owed" if credit else "balance"
                steps.append(
                    command_for(
                        {
                            **base,
                            "opening_cents": f"<{balance} at statement start, cents>",
                            "net_cents": "<money in minus money out, cents>",
                            "closing_cents": f"<{balance} at statement end, cents>",
                        }
                    )
                )
            raise ValidationError(
                message,
                error_code="reconcile_tieout_failed",
                next_steps=[*steps, *next_steps],
                context={
                    "convention": "credit_card" if credit else "bank",
                    "opening_cents": opening,
                    "net_cents": net,
                    "closing_cents": closing,
                    "expected_closing_cents": expected,
                },
            )
        return {
            "method": reconcile_method,
            "tied": True,
            "computed": {"opening_cents": opening, "net_cents": net, "closing_cents": closing},
        }

    if reconcile_method in ("csv_total", "processor_tieout", "form_crossfoot"):
        expected_pair = _first_present(detail, ("expected_cents", "statement_total_cents", "form_total_cents"))
        actual_pair = _first_present(detail, ("ledger_cents", "actual_cents"))
        if expected_pair is None or actual_pair is None:
            raise ValidationError(
                f"Reconcile detail does not tie: {reconcile_method} needs expected_cents "
                "(or statement_total_cents / form_total_cents) and ledger_cents (or actual_cents)",
                error_code="reconcile_tieout_failed",
                next_steps=next_steps,
            )
        expected = _as_cents(expected_pair[1], expected_pair[0], next_steps=next_steps)
        actual = _as_cents(actual_pair[1], actual_pair[0], next_steps=next_steps)
        if expected != actual:
            raise ValidationError(
                f"Reconcile detail does not tie (expected {expected} != actual {actual})",
                error_code="reconcile_tieout_failed",
                next_steps=next_steps,
                context={"expected_cents": expected, "actual_cents": actual},
            )
        return {
            "method": reconcile_method,
            "tied": True,
            "computed": {"expected_cents": expected, "actual_cents": actual},
        }

    # zero_activity
    txn_count = _as_cents(detail.get("txn_count", 0), "txn_count", next_steps=next_steps)
    net = _as_cents(detail.get("net_cents", 0), "net_cents", next_steps=next_steps)
    if txn_count != 0 or net != 0:
        raise ValidationError(
            "Reconcile detail does not tie (zero_activity requires txn_count == 0 and net_cents == 0)",
            error_code="reconcile_tieout_failed",
            next_steps=next_steps,
            context={"txn_count": txn_count, "net_cents": net},
        )
    return {"method": reconcile_method, "tied": True, "computed": {"txn_count": 0, "net_cents": 0}}


def validate_attestation(
    state: str,
    evidence_kind: str,
    reconcile_method: str | None,
    detail: Mapping[str, Any] | None,
    statement: str | None,
    *,
    tax_year: int | None = None,
) -> str | None:
    """Validate an attestation; returns its kind (``zero_activity``/``no_form_issued``).

    Returns ``None`` when the row is not an attestation.
    """
    if state != "attested" and evidence_kind != "attestation":
        return None
    if _clean(statement) is None:
        raise ValidationError(
            "--statement is required when marking a source period as attested",
            error_code="attestation_statement_required",
            next_steps=["Pass --statement '<attestation text>'"],
        )
    kind = _clean(detail.get("attestation_kind")) if isinstance(detail, Mapping) else None
    if kind is None and reconcile_method in ATTESTATION_KINDS:
        kind = reconcile_method
    if kind is None:
        kind = "no_form_issued" if evidence_kind == "tax_form" else "zero_activity"
    if kind not in ATTESTATION_KINDS:
        raise ValidationError(
            f"Attestation kind must be one of {', '.join(ATTESTATION_KINDS)}; got {kind!r}",
            error_code="attestation_kind_invalid",
            next_steps=[_status_command(tax_year)],
        )
    return kind


def resolve_artifact_sha256(conn: sqlite3.Connection, artifact_sha256: str | None) -> list[str]:
    """Resolve a sha256 reference against ``agent_artifacts``; returns warning codes.

    Rejects an unresolved hash when ``agent_artifacts`` exists; returns
    ``["artifact_unresolved"]`` while the table has not landed yet.
    """
    sha = _clean(artifact_sha256)
    if sha is None:
        return []
    if not _table_exists(conn, "agent_artifacts"):
        return ["artifact_unresolved"]
    found = conn.execute("SELECT 1 FROM agent_artifacts WHERE sha256 = ? LIMIT 1", (sha,)).fetchone()
    if found is None:
        raise ValidationError(
            f"artifact sha256 {sha} is not registered in agent_artifacts",
            error_code="unresolved_artifact_sha256",
            next_steps=["Register the artifact first or pass a valid artifact sha256"],
            context={"artifact_sha256": sha},
        )
    return []


# ---------------------------------------------------------------------------
# Source lookups
# ---------------------------------------------------------------------------


def get_source(conn: sqlite3.Connection, source_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM tax_sources WHERE id = ?", (source_id,)).fetchone()
    if row is None:
        raise NotFoundError(
            f"tax source {source_id!r} not found",
            error_code="source_not_found",
            next_steps=["finance_cli tax sources list"],
            context={"source_id": source_id},
        )
    return row


def _get_account(conn: sqlite3.Connection, account_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT id, account_type FROM accounts WHERE id = ?", (account_id,)).fetchone()
    if row is None:
        raise NotFoundError(
            f"account {account_id!r} not found",
            error_code="account_not_found",
            next_steps=["finance_cli account list"],
            context={"account_id": account_id},
        )
    return row


def _source_summary(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "tax_year": row["tax_year"],
        "institution": row["institution_name"],
        "profile_label": row["profile_label"],
        "kind": row["kind"],
        "role": row["role"],
        "status": row["status"],
        "opened_on": row["opened_on"],
        "closed_on": row["closed_on"],
        "access_mode": row["access_mode"],
        "discovered_via": row["discovered_via"],
        "expected": json.loads(row["expected_json"] or "{}"),
        "accounts": _linked_account_ids(conn, row["id"]),
        "notes": row["notes"],
    }


# ---------------------------------------------------------------------------
# Evidence append (mark)
# ---------------------------------------------------------------------------


def _validate_period(evidence_kind: str, period: str | None, tax_year: int) -> str:
    text = _clean(period)
    if text is None:
        raise ValidationError(
            "--period is required (YYYY-MM for statement months, YYYY for forms)",
            error_code="period_required",
        )
    month = _MONTH_RE.match(text)
    year = _YEAR_RE.match(text)
    if month is None and year is None:
        raise ValidationError(f"--period must be YYYY-MM or YYYY; got {period!r}", error_code="invalid_period")
    if evidence_kind in ("statement_month", "activity_export") and month is None:
        raise ValidationError(f"{evidence_kind} requires --period YYYY-MM; got {period!r}", error_code="invalid_period")
    if evidence_kind == "tax_form" and year is None:
        raise ValidationError(f"tax_form requires --period YYYY; got {period!r}", error_code="invalid_period")
    if int(text[:4]) != int(tax_year):
        raise ValidationError(
            f"--period {text} is outside tax year {tax_year}",
            error_code="invalid_period",
            context={"tax_year": int(tax_year)},
        )
    return text


def mark_source_evidence(
    conn: sqlite3.Connection,
    *,
    source_id: str,
    period: str | None,
    state: str | None,
    evidence_kind: str = "statement_month",
    tax_year: int | None = None,
    account_id: str | None = None,
    artifact_sha256: str | None = None,
    artifact_relpath: str | None = None,
    reconcile_method: str | None = None,
    detail: Mapping[str, Any] | None = None,
    blocked_reason: str | None = None,
    statement: str | None = None,
    form: str | None = None,
    actor: str = "agent",
    reason: str | None = None,
    commit: bool = False,
) -> dict[str, Any]:
    """Validate and (with ``commit``) append one evidence row; returns the envelope.

    Validation (tie-out, attestation, artifact hash) runs identically in preview and commit.
    """
    source = get_source(conn, source_id)
    source_year = int(source["tax_year"])
    if tax_year is not None and int(tax_year) != source_year:
        raise ValidationError(
            f"source {source_id} belongs to tax year {source_year}, not {tax_year}",
            error_code="source_year_mismatch",
            next_steps=[f"finance_cli tax sources list --year {source_year}"],
        )
    evidence_kind = _require_choice(evidence_kind, EVIDENCE_KINDS, "--kind", "invalid_evidence_kind")
    if state is None:
        raise ValidationError(
            f"--state is required; one of {', '.join(EVIDENCE_STATES)}", error_code="state_required"
        )
    state = _require_choice(state, EVIDENCE_STATES, "--state", "invalid_evidence_state")
    period_text = _validate_period(evidence_kind, period, source_year)
    method = _clean(reconcile_method)
    if method is not None and method not in RECONCILE_METHODS and method not in ATTESTATION_KINDS:
        raise ValidationError(
            f"--reconcile-method must be one of {', '.join(RECONCILE_METHODS)}; got {method!r}",
            error_code="invalid_reconcile_method",
        )
    blocked = _clean(blocked_reason)
    if blocked is not None:
        if state != "blocked":
            raise ValidationError("--blocked-reason is only valid with --state blocked", error_code="invalid_blocked_reason")
        _require_choice(blocked, BLOCKED_REASONS, "--blocked-reason", "invalid_blocked_reason")

    account = _clean(account_id)
    # A balance roll reads the balances by account type: the account's own, else the source's kind (a card or store
    # card statement's balances are amounts owed).
    account_type: str | None = "credit_card" if source["kind"] in _CREDIT_SOURCE_KINDS else None
    if account is not None:
        account_type = str(_get_account(conn, account)["account_type"])

    detail_norm: dict[str, Any] = dict(detail) if detail else {}
    _, expected_forms = expected_periods_for_source(source, source_year)
    if evidence_kind == "tax_form" or (evidence_kind == "attestation" and _YEAR_RE.match(period_text)):
        resolved_form = _clean(form) or _clean(detail_norm.get("form"))
        if resolved_form is None and len(expected_forms) == 1:
            resolved_form = expected_forms[0]
        if resolved_form is None and len(expected_forms) > 1:
            raise ValidationError(
                f"--form is required: source expects {', '.join(expected_forms)}",
                error_code="form_required",
                next_steps=[f"finance_cli tax sources mark --source {source_id} --form <{'|'.join(expected_forms)}>"],
            )
        if resolved_form is not None:
            detail_norm["form"] = resolved_form
    elif _clean(form) is not None:
        raise ValidationError("--form applies only to tax_form or yearly attestation evidence", error_code="form_not_applicable")

    stored_method = method if method in RECONCILE_METHODS else None

    def mark_command(detail_json: str | None, statement_text: str | None) -> str:
        return _render_command(
            ["tax", "sources", "mark"],
            [
                ("--year", source_year),
                ("--source", source_id),
                ("--account", account),
                ("--kind", evidence_kind),
                ("--period", period_text),
                ("--state", state),
                ("--artifact-sha256", _clean(artifact_sha256)),
                ("--artifact-relpath", _clean(artifact_relpath)),
                ("--reconcile-method", stored_method),
                ("--detail-json", detail_json),
                ("--blocked-reason", blocked),
                ("--statement", statement_text),
                ("--form", _clean(detail_norm.get("form"))),
                ("--commit", True),
                ("--reason", _clean(reason) or "<reason>"),
            ],
        )

    verdict: dict[str, Any] = {}
    tieout = validate_reconcile_detail(
        state,
        method,
        detail_norm,
        tax_year=source_year,
        account_type=account_type,
        command_for=lambda fixed: mark_command(json.dumps(fixed, sort_keys=True, ensure_ascii=False), None),
    )
    if tieout is not None:
        verdict["tieout"] = tieout
    attestation_kind = validate_attestation(
        state, evidence_kind, method, detail_norm, statement, tax_year=source_year
    )
    if attestation_kind is not None:
        detail_norm["attestation_kind"] = attestation_kind
        verdict["attestation"] = {"kind": attestation_kind, "statement_recorded": True}
    warnings = resolve_artifact_sha256(conn, artifact_sha256)

    new_row: dict[str, Any] = {
        "source_id": source_id,
        "account_id": account,
        "evidence_kind": evidence_kind,
        "period": period_text,
        "state": state,
        "reconcile_method": stored_method,
        "detail_json": json.dumps(detail_norm, sort_keys=True, ensure_ascii=False) if detail_norm else None,
        "artifact_sha256": _clean(artifact_sha256),
        "artifact_relpath": _clean(artifact_relpath),
        "blocked_reason": blocked,
        "attestation_text": _clean(statement) if attestation_kind is not None else None,
        "actor": _clean(actor) or "agent",
        "reason": _clean(reason),
    }

    new_form = _clean(detail_norm.get("form"))
    prior = [
        row
        for row in conn.execute(
            """
            SELECT *
              FROM tax_source_evidence
             WHERE source_id = ?
               AND COALESCE(account_id, '') = ?
               AND evidence_kind = ?
               AND period = ?
               AND supersedes_id IS NULL
            """,
            (source_id, account or "", evidence_kind, period_text),
        ).fetchall()
        if _row_form(dict(row)) == new_form
    ]
    old_summary = (
        {"state": prior[-1]["state"], "blocked_reason": prior[-1]["blocked_reason"], "id": prior[-1]["id"]}
        if prior
        else None
    )
    cell_key = f"{source_id}:{account or ''}:{evidence_kind}:{period_text}:{new_form or ''}"
    plan = LedgerPlan(
        op="tax.sources.mark",
        selector={"source_id": source_id, "evidence_kind": evidence_kind, "period": period_text},
        reason=_clean(reason),
        rows=[
            {
                "table_name": "tax_source_evidence",
                "row_pk": cell_key,
                "old": {k: v for k, v in (old_summary or {}).items() if k != "id"} or None,
                "new": new_row,
            }
        ],
    )
    next_command = mark_command(new_row["detail_json"], new_row["attestation_text"])
    extra: dict[str, Any] = {
        "source_id": source_id,
        "evidence": {**new_row, "tax_year": source_year},
        "verdict": verdict,
        "warnings": warnings,
        "supersedes": [row["id"] for row in prior],
    }

    if not commit:
        return canonical_mutation_envelope(
            dry_run=True,
            would_change=1,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=next_command,
            extra=extra,
        )

    if _clean(reason) is None:
        raise ValidationError(
            "--reason is required with --commit",
            error_code="reason_required",
            next_steps=[next_command],
        )
    new_id = f"tev_{uuid4().hex}"
    columns = ["id", *new_row.keys()]
    conn.execute("SAVEPOINT tax_sources_mark")
    try:
        conn.execute(
            f"INSERT INTO tax_source_evidence ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
            (new_id, *new_row.values()),
        )
        for row in prior:
            cur = conn.execute(
                "UPDATE tax_source_evidence SET supersedes_id = ? WHERE id = ? AND supersedes_id IS NULL",
                (new_id, row["id"]),
            )
            if cur.rowcount != 1:
                raise ValidationError(
                    f"evidence {row['id']} was already superseded by another writer",
                    error_code="supersede_conflict",
                    next_steps=["finance_cli tax sources status"],
                    context={"evidence_id": row["id"]},
                )
        conn.execute("RELEASE SAVEPOINT tax_sources_mark")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT tax_sources_mark")
        conn.execute("RELEASE SAVEPOINT tax_sources_mark")
        raise
    conn.commit()
    extra["evidence_id"] = new_id
    return canonical_mutation_envelope(
        dry_run=False,
        would_change=1,
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=_status_command(source_year),
        extra=extra,
    )


# ---------------------------------------------------------------------------
# CLI handlers
# ---------------------------------------------------------------------------


def handle_sources_add(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """Add one source. Dual-path: commits unless ``--dry-run``."""
    dry_run = bool(getattr(args, "dry_run", False))
    institution = _clean(getattr(args, "institution", None))
    raw_year = getattr(args, "year", None)
    options = [
        ("--year", raw_year),
        ("--kind", getattr(args, "kind", None)),
        ("--institution", institution),
        ("--profile-label", _clean(getattr(args, "profile_label", None))),
        ("--role", getattr(args, "role", None)),
        ("--access-mode", getattr(args, "access_mode", None)),
        ("--expect", getattr(args, "expect", None)),
        ("--opened-on", getattr(args, "opened_on", None)),
        ("--closed-on", getattr(args, "closed_on", None)),
    ]
    next_command = _render_command(["tax", "sources", "add"], options)
    if institution is None:
        if not dry_run and getattr(args, "_dual_path_leaf", False):
            raise ValidationError(
                "tax.sources.add requires --kind and --institution",
                error_code="not_implemented",
                next_steps=["finance_cli tax sources add --help"],
                context={"command": "tax.sources.add"},
            )
        data = _preview_envelope(
            "tax.sources.add",
            next_command="finance_cli tax sources add",
            extra={"missing_arguments": ["institution"]},
        )
        return _handler_result(data, "tax sources add: --institution is required; nothing written")

    year = _resolve_year(raw_year)
    kind = _require_choice(getattr(args, "kind", None), SOURCE_KINDS, "--kind", "invalid_source_kind")
    status = _require_choice(
        getattr(args, "status", None) or "active", SOURCE_STATUSES, "--status", "invalid_source_status"
    )
    discovered_via = _require_choice(
        getattr(args, "discovered_via", None) or "user",
        DISCOVERED_VIA_VALUES,
        "--discovered-via",
        "invalid_discovered_via",
    )
    access_mode = _clean(getattr(args, "access_mode", None))
    if access_mode is not None:
        _require_choice(access_mode, ACCESS_MODE_SET, "--access-mode", "invalid_access_mode")
    opened_on = _valid_date(getattr(args, "opened_on", None), "--opened-on")
    closed_on = _valid_date(getattr(args, "closed_on", None), "--closed-on")
    if opened_on and closed_on and closed_on < opened_on:
        raise ValidationError("--closed-on is before --opened-on", error_code="invalid_date")
    expected = parse_expect(getattr(args, "expect", None))
    # Without --role, a source that sends a 1099-NEC is a client paying for the user's work: business.
    default_role = "business" if "1099-NEC" in (expected.get("forms") or []) else "unknown"
    role = _require_choice(getattr(args, "role", None) or default_role, SOURCE_ROLES, "--role", "invalid_source_role")
    profile_label = _clean(getattr(args, "profile_label", None)) or ""

    existing = conn.execute(
        "SELECT id FROM tax_sources WHERE tax_year = ? AND institution_name = ? AND profile_label = ?",
        (year, institution, profile_label),
    ).fetchone()
    if existing is not None:
        reason = _clean(getattr(args, "reason", None))
        update = update_source_command(year, existing["id"], opened_on=opened_on, closed_on=closed_on, reason=reason)
        label = "<label for this account, e.g. savings 1234>"
        add_another = _render_command(
            ["tax", "sources", "add"],
            [
                ("--year", year),
                *[(flag, label if flag == "--profile-label" else value) for flag, value in options[1:]],
                ("--reason", reason),
                ("--dry-run", dry_run),
            ],
        )
        raise ConflictError(
            f"tax source already exists for {institution!r} ({profile_label or 'no profile label'}) in {year} "
            f"as {existing['id']}. If this is another account at {institution}, add it under its own "
            f"--profile-label (first Next). If it is that same account, `tax sources update` changes its "
            "open/close dates (second Next).",
            error_code="source_exists",
            next_steps=[add_another, update, f"finance_cli tax sources list --year {year}"],
            context={"source_id": existing["id"]},
        )

    row = {
        "tax_year": year,
        "kind": kind,
        "institution_name": institution,
        "profile_label": profile_label,
        "role": role,
        "status": status,
        "opened_on": opened_on,
        "closed_on": closed_on,
        "expected_json": json.dumps(expected, sort_keys=True),
        "access_mode": access_mode,
        "discovered_via": discovered_via,
        "notes": _clean(getattr(args, "notes", None)),
    }
    if dry_run:
        data = _preview_envelope(
            "tax.sources.add",
            next_command=_render_command(["tax", "sources", "add"], [("--year", year), *options[1:]]),
            rows=[{"table_name": "tax_sources", "row_pk": f"{year}:{institution}:{profile_label}", "old": None, "new": row}],
            reason=_clean(getattr(args, "reason", None)),
            extra={"source": row},
        )
        return _handler_result(data, f"tax sources add: would add {institution} ({kind}) for {year}")

    source_id = f"tsrc_{uuid4().hex}"
    columns = ["id", *row.keys()]
    conn.execute(
        f"INSERT INTO tax_sources ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        (source_id, *row.values()),
    )
    conn.commit()
    plan = LedgerPlan(
        op="tax.sources.add",
        reason=_clean(getattr(args, "reason", None)),
        rows=[{"table_name": "tax_sources", "row_pk": source_id, "old": None, "new": row}],
    )
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=1,
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=_status_command(year),
        extra={"source_id": source_id, "source": row},
    )
    return _handler_result(data, f"tax sources add: added {institution} ({kind}) for {year} as {source_id}")


def handle_sources_list(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    raw_year = getattr(args, "year", None)
    if raw_year is None:
        rows = conn.execute("SELECT * FROM tax_sources ORDER BY tax_year, institution_name, profile_label").fetchall()
        year: int | None = None
    else:
        year = _resolve_year(raw_year)
        rows = conn.execute(
            "SELECT * FROM tax_sources WHERE tax_year = ? ORDER BY institution_name, profile_label", (year,)
        ).fetchall()
    sources = [_source_summary(conn, row) for row in rows]
    next_command = None if sources else add_source_command(year if year is not None else int(default_prep_year()))
    lines = [f"{len(sources)} tax source(s)" + (f" for {year}" if year is not None else "")]
    for source in sources:
        label = f" [{source['profile_label']}]" if source["profile_label"] else ""
        forms = source["expected"].get("forms") or []
        lines.append(
            f"- {source['tax_year']} {source['institution']}{label} ({source['kind']}, {source['role']}, {source['status']})"
            + (f"; expects {', '.join(forms)}" if forms else "")
            + f"; id {source['id']}"
        )
    if next_command:
        lines.append(f"Next: record each bank, card, wallet and other institution: {next_command}")
    return {
        "data": {"year": year, "sources": sources, "next": next_command},
        "summary": {"sources": len(sources)},
        "cli_report": "\n".join(lines),
    }


def handle_sources_link(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """Link an account to a source. Dual-path: commits unless ``--dry-run``."""
    dry_run = bool(getattr(args, "dry_run", False))
    source_id = _clean(getattr(args, "source", None))
    account_id = _clean(getattr(args, "account", None))
    next_command = _render_command(
        ["tax", "sources", "link"], [("--year", getattr(args, "year", None)), ("--source", source_id), ("--account", account_id)]
    )
    missing = [name for name, value in (("source", source_id), ("account", account_id)) if value is None]
    if missing:
        if not dry_run and getattr(args, "_dual_path_leaf", False):
            raise ValidationError(
                f"tax.sources.link requires {', '.join('--' + m for m in missing)}",
                error_code="not_implemented",
                next_steps=["finance_cli tax sources link --help"],
                context={"command": "tax.sources.link"},
            )
        data = _preview_envelope("tax.sources.link", next_command="finance_cli tax sources link", extra={"missing_arguments": missing})
        return _handler_result(data, f"tax sources link: missing {', '.join(missing)}; nothing written")

    source = get_source(conn, source_id)
    _get_account(conn, account_id)
    already = (
        conn.execute(
            "SELECT 1 FROM tax_source_accounts WHERE source_id = ? AND account_id = ?", (source_id, account_id)
        ).fetchone()
        is not None
    )
    link_id = f"tsa_{uuid4().hex}"
    rows = [] if already else [
        {
            "table_name": "tax_source_accounts",
            "row_pk": f"{source_id}:{account_id}",
            "old": None,
            "new": {"source_id": source_id, "account_id": account_id},
        }
    ]
    extra = {"source_id": source_id, "account_id": account_id, "already_linked": already}
    if dry_run:
        data = _preview_envelope("tax.sources.link", next_command=next_command, rows=rows, extra=extra)
        return _handler_result(data, f"tax sources link: would link {account_id} to {source['institution_name']}")
    if not already:
        conn.execute(
            "INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES (?, ?, ?)",
            (link_id, source_id, account_id),
        )
        conn.commit()
        extra["link_id"] = link_id
    plan = LedgerPlan(op="tax.sources.link", rows=rows)
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=len(rows),
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=_status_command(int(source["tax_year"])),
        extra=extra,
    )
    return _handler_result(data, f"tax sources link: {'already linked' if already else 'linked'} {account_id} to {source_id}")


def handle_sources_mark(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """Append one evidence row. Previews by default; ``--commit`` (+ ``--reason``) writes."""
    commit = bool(getattr(args, "commit", False))
    source_id = _clean(getattr(args, "source", None))
    if source_id is None:
        if commit:
            raise ValidationError("--source is required", error_code="source_required")
        data = _preview_envelope(
            "tax.sources.mark",
            next_command="finance_cli tax sources mark --commit",
            extra={"missing_arguments": ["source"]},
        )
        return _handler_result(data, "tax sources mark: --source is required; nothing written")

    raw_year = getattr(args, "year", None)
    result = mark_source_evidence(
        conn,
        source_id=source_id,
        tax_year=int(raw_year) if raw_year is not None else None,
        account_id=getattr(args, "account", None),
        evidence_kind=getattr(args, "kind", None) or "statement_month",
        period=getattr(args, "period", None),
        state=getattr(args, "state", None),
        artifact_sha256=getattr(args, "artifact_sha256", None),
        artifact_relpath=getattr(args, "artifact_relpath", None),
        reconcile_method=getattr(args, "reconcile_method", None),
        detail=parse_detail_json(getattr(args, "detail_json", None)),
        blocked_reason=getattr(args, "blocked_reason", None),
        statement=getattr(args, "statement", None),
        form=getattr(args, "form", None),
        actor=getattr(args, "actor", None) or "agent",
        reason=getattr(args, "reason", None),
        commit=commit,
    )
    evidence = result["evidence"]
    verb = "wrote" if commit else "would write"
    report = (
        f"tax sources mark: {verb} {evidence['evidence_kind']} {evidence['period']} "
        f"state={evidence['state']} for {source_id}"
    )
    return _handler_result(result, report)


def _cell_lines(cells: list[dict[str, Any]], indent: str) -> list[str]:
    """One line per run of consecutive cells cleared by the same step, then that step."""
    groups: list[tuple[list[str], dict[str, Any]]] = []
    for cell in cells:
        if groups and groups[-1][1]["next"] == cell["next"]:
            groups[-1][0].append(cell["period"])
        else:
            groups.append(([cell["period"]], cell))
    lines: list[str] = []
    for periods, cell in groups:
        lines.append(f"{indent}{', '.join(periods)}: {cell['state']} ({cell['detail']})")
        lines.append(f"{indent}  Next: {cell['next']}")
    return lines


def _source_label(row: Any) -> str:
    label = f" [{row['profile_label']}]" if row["profile_label"] else ""
    return f"{row['institution_name']}{label} ({row['id']})"


def _source_unknown_cells(conn: sqlite3.Connection, row: Any, year: int) -> list[dict[str, Any]]:
    month_cells, form_cells = source_matrix(conn, row, year)
    ledger_rows = _ledger_rows(conn, _linked_account_ids(conn, str(_get(row, "id"))), list(month_cells), year)
    return unknown_cells(year, row, month_cells, form_cells, ledger_rows)


def _evidence_outside_dates(conn: sqlite3.Connection, row: Any, year: int) -> list[dict[str, Any]]:
    """Live statement-month evidence for months the source's open/close dates exclude.

    Evidence is append-only, so the rows stay; the matrix just no longer expects (or counts) their months.
    """
    months_dated, _ = expected_periods_for_source(row, year)
    months_all, _ = expected_periods_for_source({**dict(row), "opened_on": None, "closed_on": None}, year)
    excluded = set(months_all) - set(months_dated)
    return [
        {
            "evidence_id": evidence["id"],
            "period": evidence["period"],
            "evidence_kind": evidence["evidence_kind"],
            "state": evidence["state"],
            "account_id": evidence["account_id"],
        }
        for evidence in _live_evidence(conn, str(_get(row, "id")))
        if evidence["evidence_kind"] in _MONTH_EVIDENCE_KINDS and evidence["period"] in excluded
    ]


def _outside_lines(outside: list[dict[str, Any]], *, would: bool) -> list[str]:
    if not outside:
        return []
    verb = "would no longer count" if would else "no longer counts"
    lines = [
        f"{len(outside)} evidence row(s) fall outside the source's dates: those months are not expected, so this "
        f"evidence {verb} toward the source. The rows are kept (nothing is deleted); widen the dates to count them again:"
    ]
    lines.extend(
        f"  {item['period']}: {item['evidence_kind']} {item['state']}"
        + (f" for account {item['account_id']}" if item["account_id"] else "")
        + f" ({item['evidence_id']})"
        for item in outside
    )
    return lines


def handle_sources_update(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """Record a source's open/close dates. Previews by default; ``--commit`` (+ ``--reason``) writes.

    Months outside the dates are not expected, so their ``unknown`` cells clear.
    """
    commit = bool(getattr(args, "commit", False))
    source_id = _clean(getattr(args, "source", None))
    if source_id is None:
        if commit:
            raise ValidationError(
                "--source is required", error_code="source_required", next_steps=["finance_cli tax sources list"]
            )
        data = _preview_envelope(
            "tax.sources.update",
            next_command="finance_cli tax sources update --commit",
            extra={"missing_arguments": ["source"]},
        )
        return _handler_result(data, "tax sources update: --source is required; nothing written")

    source = get_source(conn, source_id)
    year = int(source["tax_year"])
    raw_year = getattr(args, "year", None)
    if raw_year is not None and _resolve_year(raw_year) != year:
        raise ValidationError(
            f"source {source_id} belongs to tax year {year}, not {raw_year}",
            error_code="source_year_mismatch",
            next_steps=[f"finance_cli tax sources list --year {year}"],
        )
    opened_on = _valid_date(getattr(args, "opened_on", None), "--opened-on")
    closed_on = _valid_date(getattr(args, "closed_on", None), "--closed-on")
    reason = _clean(getattr(args, "reason", None))
    label = _source_label(source)
    before = _source_unknown_cells(conn, source, year)

    if opened_on is None and closed_on is None:
        flags = [flag for flag in ("opened_on", "closed_on") if any(flag in cell["dates"] for cell in before)]
        dated = update_source_command(
            year, source_id, **{flag: _DATE_PLACEHOLDER for flag in flags or ("opened_on", "closed_on")}
        )
        if commit:
            raise ValidationError(
                "pass --opened-on and/or --closed-on to change the source's dates",
                error_code="dates_required",
                next_steps=[dated],
            )
        data = _preview_envelope(
            "tax.sources.update",
            next_command=dated,
            selector={"source_id": source_id},
            extra={
                "source_id": source_id,
                "opened_on": source["opened_on"],
                "closed_on": source["closed_on"],
                "unknown_cells": before,
                "missing_arguments": ["opened_on", "closed_on"],
            },
        )
        lines = [
            f"tax sources update: {label} TY{year} opened on {source['opened_on'] or 'not recorded'}, "
            f"closed on {source['closed_on'] or 'not recorded'}; {len(before)} unknown cell(s). Nothing written.",
            *_cell_lines(before, "  "),
            f"Next: {dated}",
        ]
        return _handler_result(data, "\n".join(lines))

    new_opened = opened_on if opened_on is not None else source["opened_on"]
    new_closed = closed_on if closed_on is not None else source["closed_on"]
    if new_opened and new_closed and new_closed < new_opened:
        raise ValidationError(
            f"closed-on {new_closed} is before opened-on {new_opened}",
            error_code="invalid_date",
            context={"opened_on": new_opened, "closed_on": new_closed},
        )
    changes = {
        key: value
        for key, value in (("opened_on", opened_on), ("closed_on", closed_on))
        if value is not None and value != source[key]
    }
    updated = {**dict(source), "opened_on": new_opened, "closed_on": new_closed}
    after = _source_unknown_cells(conn, updated, year)
    outside = _evidence_outside_dates(conn, updated, year)
    rows = (
        [{"table_name": "tax_sources", "row_pk": source_id, "old": {key: source[key] for key in changes}, "new": changes}]
        if changes
        else []
    )
    plan = LedgerPlan(op="tax.sources.update", selector={"source_id": source_id}, reason=reason, rows=rows)
    commit_command = update_source_command(year, source_id, opened_on=opened_on, closed_on=closed_on, reason=reason)
    extra = {
        "source_id": source_id,
        "opened_on": new_opened,
        "closed_on": new_closed,
        "unknown_cells_before": len(before),
        "unknown_cells": after,
        "evidence_outside_dates": outside,
    }
    change_text = ", ".join(f"{key.replace('_', ' ')} {value}" for key, value in changes.items()) or "no date change"
    effect = f"unknown cells {len(before)} -> {len(after)}"
    status_command = _status_command(year)
    if not commit:
        next_command = commit_command if rows else status_command
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=len(rows),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=next_command,
            extra=extra,
        )
        lines = [
            f"tax sources update: would record {change_text} on {label}; {effect}. Nothing written.",
            *_outside_lines(outside, would=True),
            *_cell_lines(after, "  "),
            f"Next: {next_command}",
        ]
        return _handler_result(data, "\n".join(lines))

    if reason is None:
        raise ValidationError("--reason is required with --commit", error_code="reason_required", next_steps=[commit_command])
    if rows:
        conn.execute(
            "UPDATE tax_sources SET opened_on = ?, closed_on = ? WHERE id = ?", (new_opened, new_closed, source_id)
        )
        conn.commit()
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=len(rows),
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=status_command,
        extra=extra,
    )
    lines = [
        f"tax sources update: {'recorded ' + change_text if rows else 'no change'} on {label}; {effect}.",
        *_outside_lines(outside, would=False),
        *_cell_lines(after, "  "),
        f"Next: {status_command}",
    ]
    return _handler_result(data, "\n".join(lines))


def _context_header(conn: sqlite3.Connection, year: int) -> dict[str, Any]:
    db_path = None
    for row in conn.execute("PRAGMA database_list").fetchall():
        if str(row[1]) == "main":
            db_path = str(row[2]) or None
            break
    txn_rows = conn.execute(
        "SELECT COUNT(*) FROM transactions WHERE is_active = 1 AND date >= ? AND date < ?",
        (f"{year}-01-01", f"{year + 1}-01-01"),
    ).fetchone()[0]
    accounts = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
    return {"db_path": db_path, "txn_rows_in_year": int(txn_rows), "accounts": int(accounts)}


def _ledger_rows(
    conn: sqlite3.Connection, account_ids: list[str], months: list[str], year: int
) -> dict[str, int]:
    if not account_ids or not months:
        return {}
    marks = ", ".join("?" for _ in account_ids)
    counts = {
        str(row[0]): int(row[1])
        for row in conn.execute(
            f"""
            SELECT substr(date, 1, 7), COUNT(*)
              FROM transactions
             WHERE account_id IN ({marks})
               AND is_active = 1
               AND date >= ? AND date < ?
             GROUP BY substr(date, 1, 7)
            """,
            (*account_ids, f"{year}-01-01", f"{year + 1}-01-01"),
        ).fetchall()
    }
    return {month: counts.get(month, 0) for month in months}


def _parse_timestamp(raw: Any) -> datetime | None:
    text = _clean(raw)
    if text is None:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _discovery_patterns(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """Compile packaged defaults and the year's DB-resident user additions."""
    fact = get_fact(conn, year, "discovery.patterns")
    additions = fact["value"] if fact and fact["status"] not in {"unknown", "declined"} else []
    return validate_discovery_patterns(additions) + validate_discovery_patterns(list(ISSUER_PATTERNS))


def _institution_key(name: str) -> str:
    return "".join(char for char in name.casefold() if char.isalnum())


def _issuer_pattern(text: str, patterns: list[dict[str, Any]]) -> dict[str, Any] | None:
    return next((pattern for pattern in patterns if pattern["compiled"].search(text)), None)


def _issuer_name(name: str, patterns: list[dict[str, Any]]) -> str:
    pattern = _issuer_pattern(name, patterns)
    return pattern["canonical_name"] if pattern else name.strip()


def _account_kind(account: Mapping[str, Any]) -> str:
    if account["account_type"] in _CREDIT_ACCOUNT_TYPES:
        return "card"
    return "brokerage" if account["account_type"] == "investment" else "bank"


def discover_source_candidates(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """Derive the account universe and six deterministic ledger/return signals.

    Fingerprints deliberately exclude transaction IDs, counts and rule labels: new
    evidence enriches one institution rather than reviving dismissed candidates.
    """
    patterns = _discovery_patterns(conn, year)
    sources = conn.execute("SELECT * FROM tax_sources WHERE tax_year = ?", (year,)).fetchall()
    source_keys = {_institution_key(_issuer_name(row["institution_name"], patterns)) for row in sources}
    interest_keys = {
        _institution_key(_issuer_name(row["institution_name"], patterns))
        for row in sources if "1099-INT" in _expected_spec(row)[1]
    }
    accounts = {str(row["id"]): dict(row) for row in conn.execute("SELECT * FROM accounts").fetchall()}
    account_keys = {_institution_key(_issuer_name(row["institution_name"], patterns)) for row in accounts.values()}
    endings = {str(row["card_ending"]).strip() for row in accounts.values() if row["card_ending"]}
    transactions = conn.execute(
        "SELECT id, account_id, description, amount_cents, is_payment FROM transactions "
        "WHERE is_active = 1 AND date >= ? AND date < ? ORDER BY id",
        (f"{year}-01-01", f"{year + 1}-01-01"),
    ).fetchall()
    candidates: dict[str, dict[str, Any]] = {}

    def add(name, kind, rule, *, txn_id=None, account_id=None, expects=(), prior_return_id=None):
        name = _issuer_name(name, patterns)
        key = _institution_key(name)
        if key in source_keys and (rule != "interest_credit" or key in interest_keys):
            return
        fingerprint = hashlib.sha256(f"tax-source:{year}:{key}".encode()).hexdigest()
        candidate = candidates.setdefault(fingerprint, {
            "id": f"tscand_{fingerprint[:24]}", "tax_year": year, "fingerprint": fingerprint,
            "kind": kind, "institution_hint": name,
            "evidence": {"txn_ids": set(), "account_ids": set(), "rules": set(), "expects": set(), "prior_return_ids": set()},
        })
        evidence = candidate["evidence"]
        evidence["rules"].add(rule)
        evidence["expects"].update(expects)
        if txn_id is not None:
            evidence["txn_ids"].add(str(txn_id))
        if account_id is not None:
            evidence["account_ids"].add(str(account_id))
        if prior_return_id is not None:
            evidence["prior_return_ids"].add(str(prior_return_id))

    for txn in transactions:
        text = txn["description"]
        pattern = _issuer_pattern(text, patterns)
        amount = int(txn["amount_cents"])
        transfer = _TRANSFER_RE.search(text)
        if pattern:
            name, kind, expects = pattern["canonical_name"], pattern["kind"], pattern["expects"]
            key = _institution_key(name)
            if amount < 0 and (txn["is_payment"] or _PAYMENT_RE.search(text)) and key not in account_keys:
                add(name, kind, "card_payment", txn_id=txn["id"], expects=expects)
            if amount < 0 and transfer and kind in {"wallet", "payment_processor", "brokerage", "crypto"}:
                add(name, kind, "funding_leg", txn_id=txn["id"], expects=expects)
        if transfer:
            for ending in _LAST_FOUR_RE.findall(text):
                if ending not in endings:
                    add(pattern["canonical_name"] if pattern else f"Unknown account ending in {ending}",
                        pattern["kind"] if pattern else "bank", "unknown_last4", txn_id=txn["id"],
                        expects=pattern["expects"] if pattern else ())
        account = accounts.get(str(txn["account_id"]))
        if account:
            name = account["institution_name"]
            if amount > 0 and _INTEREST_RE.search(text):
                add(name, _account_kind(account), "interest_credit", txn_id=txn["id"],
                    account_id=account["id"], expects=("1099-INT",))
            add(name, _account_kind(account), "account_inventory" if account["is_active"] else "closed_account",
                txn_id=txn["id"], account_id=account["id"])
    # Account inventory is a signal even when its feed is already dead or empty.
    for account in accounts.values():
        if account["is_active"]:
            add(account["institution_name"], _account_kind(account), "account_inventory", account_id=account["id"])
    if _table_exists(conn, "plaid_items"):
        for item in conn.execute("SELECT institution_name FROM plaid_items ORDER BY institution_name").fetchall():
            add(item["institution_name"], "bank", "plaid_inventory")
    if _table_exists(conn, "tax_prior_returns"):
        for prior in conn.execute(
            "SELECT id, income_documents_json FROM tax_prior_returns WHERE tax_year = ? AND supersedes_id IS NULL",
            (year - 1,),
        ).fetchall():
            for document in json.loads(prior["income_documents_json"]):
                pattern = _issuer_pattern(document["issuer"], patterns)
                kind = document.get("kind") or (pattern["kind"] if pattern else "other")
                add(document["issuer"], kind, "prior_year_issuer",
                    expects=(document["doc_type"],), prior_return_id=prior["id"])
    result = []
    for candidate in candidates.values():
        candidate["evidence"] = {key: sorted(values) for key, values in candidate["evidence"].items()}
        candidate["evidence"]["count"] = len(candidate["evidence"]["txn_ids"])
        result.append(candidate)
    return sorted(result, key=lambda item: (item["institution_hint"], item["fingerprint"]))


def handle_sources_candidates(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """List stored candidates; --refresh previews and --commit implies a refresh.

    Committing requires an explicit nonblank reason for the mutation ledger.
    """
    raw_year = getattr(args, "year", None)
    year = _resolve_year(raw_year)
    refresh_requested = bool(getattr(args, "refresh", False))
    commit = bool(getattr(args, "commit", False))
    refresh = refresh_requested or commit
    reason = _clean(getattr(args, "reason", None))
    if commit and reason is None:
        raise ValidationError("--reason is required to refresh source candidates", error_code="reason_required")
    commit_command = _render_command(
        ["tax", "sources", "candidates"],
        [("--year", raw_year), ("--refresh", refresh_requested), ("--commit", True), ("--reason", reason)],
    )
    if not refresh:
        candidates = _forgotten_candidates(conn, year)
        data = _preview_envelope(
            "tax.sources.candidates", next_command=commit_command,
            extra={"year": year, "forgotten_candidates": candidates,
                   "commit_command": commit_command},
        )
        return _handler_result(data, f"TY{year} source candidates: {len(candidates)}")
    existing = {
        row["fingerprint"]: dict(row)
        for row in conn.execute("SELECT * FROM tax_source_candidates WHERE tax_year = ?", (year,)).fetchall()
    }
    rows = []
    proposed = []
    for candidate in discover_source_candidates(conn, year):
        old = existing.get(candidate["fingerprint"])
        if old is not None and old["status"] != "open":
            continue
        proposed.append(candidate)
        new_evidence = json.dumps(candidate["evidence"], sort_keys=True)
        if old is None:
            new = {key: value for key, value in candidate.items() if key != "evidence"}
            new.update(evidence_json=new_evidence, status="open", dismissed_reason=None)
            rows.append({"table_name": "tax_source_candidates", "row_pk": candidate["id"], "old": None, "new": new})
        elif old["evidence_json"] != new_evidence:
            rows.append({"table_name": "tax_source_candidates", "row_pk": old["id"],
                         "old": {"evidence_json": old["evidence_json"]}, "new": {"evidence_json": new_evidence}})
    plan = LedgerPlan(op="tax.sources.candidates", selector={"year": year}, reason=reason, rows=rows)
    if commit:
        data = commit_plan(conn, plan, next_command=_status_command(year))
        data.update(year=year, forgotten_candidates=_forgotten_candidates(conn, year))
    else:
        data = canonical_mutation_envelope(
            dry_run=True, would_change=len(rows), plan_hash=plan.hash, batch_id=None, backup_path=None,
            next_command=commit_command, extra={"year": year, "forgotten_candidates": proposed},
        )
    return _handler_result(data, f"TY{year} source candidates: {'refreshed' if commit else 'preview'}; {len(rows)} changes")


def _connection_health(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    if not _table_exists(conn, "plaid_items"):
        return []
    linked = {
        str(row[0])
        for row in conn.execute(
            """
            SELECT tsa.account_id
              FROM tax_source_accounts tsa
              JOIN tax_sources ts ON ts.id = tsa.source_id
             WHERE ts.tax_year = ?
            """,
            (year,),
        ).fetchall()
    }

    def _orphans(plaid_item_id: str) -> int:
        return sum(
            1
            for row in conn.execute(
                "SELECT id FROM accounts WHERE plaid_item_id = ? AND is_active = 1", (plaid_item_id,)
            ).fetchall()
            if str(row[0]) not in linked
        )

    now = datetime.now(timezone.utc)
    horizon = now + timedelta(days=_CONNECTION_CONSENT_WINDOW_DAYS)
    health: list[dict[str, Any]] = []
    items = {
        str(item["plaid_item_id"]): item
        for item in conn.execute("SELECT * FROM plaid_items ORDER BY institution_name, plaid_item_id").fetchall()
    }
    for item in items.values():
        consent = _parse_timestamp(_get(item, "consent_expiration_time"))
        reasons: list[str] = []
        if item["status"] != "active":
            reasons.append("status_not_active")
        if consent is not None and consent <= now:
            reasons.append("consent_expired")
        elif consent is not None and consent <= horizon:
            reasons.append("consent_expiring")
        if reasons:
            health.append(
                {
                    "plaid_item": item["plaid_item_id"],
                    "institution": item["institution_name"],
                    "status": item["status"],
                    "error_code": item["error_code"],
                    "consent_expires": _get(item, "consent_expiration_time"),
                    "orphan_accounts": _orphans(str(item["plaid_item_id"])),
                    "last_sync_at": _get(item, "last_sync_at"),
                    "reasons": reasons,
                }
            )
    for row in conn.execute(
        """
        SELECT a.plaid_item_id AS plaid_item_id, MIN(a.institution_name) AS institution_name
          FROM accounts a
         WHERE a.plaid_item_id IS NOT NULL
           AND a.plaid_item_id NOT IN (SELECT plaid_item_id FROM plaid_items)
         GROUP BY a.plaid_item_id
        """
    ).fetchall():
        health.append(
            {
                "plaid_item": row["plaid_item_id"],
                "institution": row["institution_name"],
                "status": "missing",
                "error_code": None,
                "consent_expires": None,
                "orphan_accounts": _orphans(str(row["plaid_item_id"])),
                "last_sync_at": None,
                "reasons": ["plaid_item_missing"],
            }
        )
    since = (now - timedelta(days=_CONNECTION_IDLE_DAYS)).date().isoformat()
    tomorrow = (now + timedelta(days=1)).date().isoformat()
    by_item = {entry["plaid_item"]: entry for entry in health}
    for account in conn.execute(
        """
        SELECT a.id, a.plaid_item_id, a.institution_name,
               (SELECT MAX(t.date) FROM transactions t WHERE t.account_id = a.id AND t.is_active = 1) AS last_txn_at
          FROM accounts a
         WHERE a.is_active = 1
           AND NOT EXISTS (
               SELECT 1 FROM transactions t
                WHERE t.account_id = a.id AND t.is_active = 1 AND t.date >= ? AND t.date < ?
           )
         ORDER BY a.institution_name, a.id
        """, (since, tomorrow),
    ).fetchall():
        item_id = account["plaid_item_id"]
        entry = by_item.get(item_id) if item_id else None
        if entry is None:
            item = items.get(str(item_id))
            entry = {
                "plaid_item": item_id, "institution": account["institution_name"],
                "status": item["status"] if item is not None else "stale",
                "error_code": _get(item, "error_code"),
                "consent_expires": _get(item, "consent_expiration_time"),
                "orphan_accounts": _orphans(str(item_id)) if item_id else int(str(account["id"]) not in linked),
                "last_sync_at": _get(item, "last_sync_at"), "reasons": [],
            }
            health.append(entry)
            if item_id:
                by_item[item_id] = entry
        if "no_recent_transactions" not in entry["reasons"]:
            entry["reasons"].append("no_recent_transactions")
        entry.setdefault("account_ids", []).append(account["id"])
        entry.setdefault("last_txn_at", {})[account["id"]] = account["last_txn_at"]
        entry["recent_days"] = _CONNECTION_IDLE_DAYS
        entry["window_start"] = since
    return health


def _forgotten_candidates(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    patterns = _discovery_patterns(conn, year)
    sources = conn.execute("SELECT * FROM tax_sources WHERE tax_year = ?", (year,)).fetchall()
    source_keys = {_institution_key(_issuer_name(source["institution_name"], patterns)) for source in sources}
    interest_keys = {
        _institution_key(_issuer_name(source["institution_name"], patterns))
        for source in sources if "1099-INT" in _expected_spec(source)[1]
    }
    for row in conn.execute(
        "SELECT * FROM tax_source_candidates WHERE tax_year = ? AND status = 'open' ORDER BY institution_hint, id",
        (year,),
    ).fetchall():
        evidence = json.loads(row["evidence_json"] or "{}")
        key = _institution_key(_issuer_name(row["institution_hint"], patterns))
        if key in source_keys and ("interest_credit" not in evidence.get("rules", []) or key in interest_keys):
            continue
        add_cmd = _render_command(
            ["tax", "sources", "add"],
            [("--year", year), ("--kind", row["kind"]), ("--institution", row["institution_hint"]),
             ("--expect", ",".join(evidence.get("expects", [])) or None)],
        )
        dismiss_cmd = f"finance_cli tax sources dismiss --candidate {row['id']} --reason <reason>"
        out.append(
            {
                "id": row["id"],
                "fingerprint": row["fingerprint"],
                "kind": row["kind"],
                "institution_hint": row["institution_hint"],
                "evidence": evidence,
                "next": f"{add_cmd} | {dismiss_cmd}",
            }
        )
    return out


def handle_sources_status(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """Coverage matrix + rollups for every source in a tax year (read-only)."""
    year = _resolve_year(getattr(args, "year", None))
    source_rows = conn.execute(
        "SELECT * FROM tax_sources WHERE tax_year = ? ORDER BY institution_name, profile_label", (year,)
    ).fetchall()

    sources: list[dict[str, Any]] = []
    unresolved: list[dict[str, Any]] = []
    counts = {"complete_verified": 0, "complete_with_attestations": 0, "incomplete": 0, "not_applicable": 0}
    blocked_sources = 0
    cells_unknown = 0
    artifacts_table = _table_exists(conn, "agent_artifacts")
    report_lines: list[str] = []
    from .statement_totals import statement_month_states
    from .tax_doc_reconcile import source_form_states

    form_states = source_form_states(conn, year) if source_rows else {}
    statement_states = statement_month_states(conn, year) if source_rows else {}
    for row in source_rows:
        live = _live_evidence(conn, row["id"])
        linked = _linked_account_ids(conn, row["id"])
        month_cells, form_cells = source_matrix(
            conn, row, year, live_rows=live, linked_accounts=linked, form_states=form_states,
            statement_states=statement_states,
        )
        rollup = compute_source_rollup(row, month_cells, form_cells)
        counts[rollup] += 1
        ledger_rows = _ledger_rows(conn, linked, list(month_cells), year)
        unknown = unknown_cells(year, row, month_cells, form_cells, ledger_rows)
        accounts = sorted(set(linked) | {str(item["account_id"]) for item in live if item.get("account_id") is not None})
        acquired = acquired_cells(year, row, month_cells, form_cells, live, form_states, accounts, statement_states)
        cells_unknown += len(unknown)
        all_cells = [*month_cells.values(), *form_cells.values()]
        if rollup != "not_applicable" and any(cell.startswith("blocked") for cell in all_cells):
            blocked_sources += 1
        report_lines.append(
            f"- {_source_label(row)}: {row['kind']}, {row['role']}, {rollup}"
            + (f"; {len(unknown)} unknown cell(s)" if unknown else "")
            + (f"; {len(acquired)} acquired cell(s) not yet reconciled" if acquired else "")
        )
        report_lines.extend(_cell_lines(unknown, "    "))
        report_lines.extend(_cell_lines(acquired, "    "))
        for evidence in live:
            sha = _clean(evidence.get("artifact_sha256"))
            if sha is None:
                continue
            if not artifacts_table or (
                conn.execute("SELECT 1 FROM agent_artifacts WHERE sha256 = ? LIMIT 1", (sha,)).fetchone() is None
            ):
                unresolved.append(
                    {"source_id": row["id"], "period": evidence["period"], "artifact_sha256": sha}
                )
        sources.append(
            {
                "id": row["id"],
                "institution": row["institution_name"],
                "profile_label": row["profile_label"],
                "kind": row["kind"],
                "role": row["role"],
                "status": row["status"],
                "access_mode": row["access_mode"],
                "rollup": rollup,
                "matrix": month_cells,
                "ledger_rows": ledger_rows,
                "expected_forms": form_cells,
                "unknown_cells": unknown,
                "acquired_cells": acquired,
            }
        )

    candidates = _forgotten_candidates(conn, year)
    warnings = ["artifact_unresolved"] if unresolved else []
    summary = {
        "sources": len(sources),
        "complete_verified": counts["complete_verified"],
        "complete_with_attestations": counts["complete_with_attestations"],
        "incomplete": counts["incomplete"],
        "not_applicable": counts["not_applicable"],
        "blocked": blocked_sources,
        "open_candidates": len(candidates),
        "cells_unknown": cells_unknown,
    }
    data = {
        "year": year,
        "context": _context_header(conn, year),
        "sources": sources,
        "connection_health": _connection_health(conn, year),
        "forgotten_candidates": candidates,
        "warnings": warnings,
        "unresolved_artifacts": unresolved,
        "summary": summary,
    }
    report = "\n".join(
        [
            f"TY{year} sources: {summary['sources']} "
            f"(verified {summary['complete_verified']}, attested {summary['complete_with_attestations']}, "
            f"incomplete {summary['incomplete']}); unknown cells {cells_unknown}; open candidates {len(candidates)}",
            *report_lines,
        ]
    )
    return {"data": data, "summary": summary, "cli_report": report}


def handle_sources_dismiss(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """Dismiss a source candidate. Dual-path: commits unless ``--dry-run``."""
    dry_run = bool(getattr(args, "dry_run", False))
    candidate_ref = _clean(getattr(args, "candidate", None))
    reason = _clean(getattr(args, "reason", None))
    next_command = _render_command(
        ["tax", "sources", "dismiss"], [("--candidate", candidate_ref), ("--reason", reason)]
    )
    if candidate_ref is None:
        if not dry_run and getattr(args, "_dual_path_leaf", False):
            raise ValidationError(
                "tax.sources.dismiss requires --candidate and --reason",
                error_code="not_implemented",
                next_steps=["finance_cli tax sources dismiss --help"],
                context={"command": "tax.sources.dismiss"},
            )
        data = _preview_envelope(
            "tax.sources.dismiss", next_command="finance_cli tax sources dismiss", extra={"missing_arguments": ["candidate"]}
        )
        return _handler_result(data, "tax sources dismiss: --candidate is required; nothing written")

    row = conn.execute(
        "SELECT * FROM tax_source_candidates WHERE id = ? OR fingerprint = ?", (candidate_ref, candidate_ref)
    ).fetchone()
    if row is None:
        raise NotFoundError(
            f"source candidate {candidate_ref!r} not found",
            error_code="candidate_not_found",
            next_steps=["finance_cli tax sources status"],
            context={"candidate": candidate_ref},
        )
    if reason is None:
        raise ValidationError(
            "--reason is required to dismiss a source candidate",
            error_code="reason_required",
            next_steps=[f"finance_cli tax sources dismiss --candidate {row['id']} --reason <reason>"],
        )
    if row["status"] == "added":
        raise ConflictError(
            f"candidate {row['id']} was already added as a source",
            error_code="candidate_already_added",
            next_steps=[f"finance_cli tax sources list --year {row['tax_year']}"],
        )
    already = row["status"] == "dismissed"
    new = {"status": "dismissed", "dismissed_reason": reason}
    rows = [] if already else [
        {
            "table_name": "tax_source_candidates",
            "row_pk": row["id"],
            "old": {"status": row["status"], "dismissed_reason": row["dismissed_reason"]},
            "new": new,
        }
    ]
    extra = {"candidate_id": row["id"], "already_dismissed": already}
    if dry_run:
        data = _preview_envelope(
            "tax.sources.dismiss", next_command=next_command, rows=rows, reason=reason, extra=extra
        )
        return _handler_result(data, f"tax sources dismiss: would dismiss {row['id']}")
    if not already:
        conn.execute(
            "UPDATE tax_source_candidates SET status = 'dismissed', dismissed_reason = ? WHERE id = ?",
            (reason, row["id"]),
        )
        conn.commit()
    plan = LedgerPlan(op="tax.sources.dismiss", reason=reason, rows=rows)
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=len(rows),
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=_status_command(int(row["tax_year"])),
        extra=extra,
    )
    return _handler_result(data, f"tax sources dismiss: {'already dismissed' if already else 'dismissed'} {row['id']}")
