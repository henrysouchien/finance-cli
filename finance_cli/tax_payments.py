"""Tax payments: single owner of payment facts, verification, and inclusion rules.

Rows live in ``tax_payments`` (migration 095). One row per payment is *live*
(``supersedes_id IS NULL``); a superseded row is history and carries the id of the
row that replaced it in ``supersedes_id``. Rows are never deleted.

Default-exclude rule: a payment reaches the filing only when
``compute_included_in_filing`` says so (verified and designated to the tax year).
``origin='software_prefill'`` rows are never included until an agency record
verifies them and raise a readiness blocker until verified or excluded.
"""

from __future__ import annotations

import re
import shlex
import sqlite3
from datetime import date
from typing import Any
from uuid import uuid4

from . import tax_profile
from .advisory.tax_tables import UnsupportedTaxYear, load_year
from .commands.common import default_prep_year
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, reject_placeholder, require_reason

VALID_KINDS: tuple[str, ...] = ("extension", "estimated", "balance_due", "notice", "other")
VALID_VERIFICATIONS: tuple[str, ...] = ("none", "ledger_txn", "agency_record", "user_attested")
VALID_VERIFY_TARGETS: tuple[str, ...] = ("agency_record", "ledger_txn", "user_attested")
VALID_ORIGINS: tuple[str, ...] = ("user", "agent", "software_prefill", "ledger_suggestion")

# A bank row (``ledger_txn``) proves money left the account, not which tax year the agency applied it to: only an
# agency record or the user's confirmed attestation of the year includes a payment (03 D6 / T12).
_INCLUDING_VERIFICATIONS = frozenset({"agency_record", "user_attested"})
_EXTENSION_RE = re.compile(r"EXTENSION|4868|IT-?370")

_PAYMENT_COLUMNS: tuple[str, ...] = (
    "id",
    "tax_year",
    "jurisdiction",
    "kind",
    "period_label",
    "amount_cents",
    "paid_on",
    "designated_year",
    "method",
    "txn_id",
    "verification",
    "designation_verified",
    "evidence_relpath",
    "evidence_sha256",
    "origin",
    "excluded",
    "notes",
    "supersedes_id",
    "created_at",
    "updated_at",
)
_PAYMENT_SELECT = ", ".join(_PAYMENT_COLUMNS)


# ---------------------------------------------------------------------------
# Inclusion rules and serialization
# ---------------------------------------------------------------------------

def _row_value(row: Any, key: str) -> Any:
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return None


def verification_broken(row: Any) -> bool:
    """Whether ``ledger_txn`` verification is broken because its transaction is gone.

    ``txn_id`` is ``ON DELETE SET NULL``, so deleting the linked transaction
    leaves a row that looks verified but has nothing backing it.
    """
    return _row_value(row, "verification") == "ledger_txn" and not _row_value(row, "txn_id")


def evidence_registered(conn: sqlite3.Connection, evidence_sha256: Any) -> bool:
    """Whether a payment's ``evidence_sha256`` resolves to a registered artifact (`agent artifact put`), the store
    `tax sources mark` names its documents in too. Callers record the answer on the row as ``evidence_registered``."""
    from .tax_sources import resolve_artifact_sha256

    if not str(evidence_sha256 or "").strip():
        return False
    try:
        return resolve_artifact_sha256(conn, evidence_sha256) == []
    except ValidationError:
        return False


def agency_record_unbacked(row: Any) -> bool:
    """Whether an ``agency_record`` verification has no registered document behind it.

    An agency record is a document (IRS/FTB account transcript or payment confirmation) registered with
    ``agent artifact put`` and named on the payment by its sha256 (``--evidence-sha256``); the row carries
    ``evidence_registered`` from :func:`evidence_registered`."""
    return _row_value(row, "verification") == "agency_record" and not _row_value(row, "evidence_registered")


def agency_record_problem(row: Any) -> str | None:
    """What is wrong with an unbacked agency record, in the words every report uses (None when it is backed)."""
    if not agency_record_unbacked(row):
        return None
    sha = str(_row_value(row, "evidence_sha256") or "").strip()
    return f"the attached record {sha[:12]} is not a registered artifact" if sha else "no agency record attached"


_ATTACH_STEP = (
    "Register the IRS/state account transcript or payment confirmation with `finance_cli agent artifact put --file "
    "<TRANSCRIPT_OR_CONFIRMATION> --producer user` (preview, then --commit --reason \"<why>\"); it prints the sha256"
)


def bank_row_problem(row: Any) -> str | None:
    """How a payment differs from the bank row it is linked to (``bank_row`` as read by :func:`read_payment_facts`):
    the amount must be exact; the row may post up to ``bank_row["window_days"]`` days either side of the date the
    agency credited the payment."""
    bank = _row_value(row, "bank_row")
    if not bank:
        return None
    problems = []
    if int(row["amount_cents"]) != int(bank["amount_cents"]):
        problems.append(f"amount differs from the matched bank row {row['txn_id']}: "
                        f"${int(row['amount_cents']) / 100:,.2f} recorded, ${int(bank['amount_cents']) / 100:,.2f} on the row")
    days_apart = abs((date.fromisoformat(str(bank["date"])) - date.fromisoformat(str(row["paid_on"]))).days)
    if days_apart > int(bank["window_days"]):
        problems.append(f"date differs from the matched bank row {row['txn_id']} by {days_apart} days: "
                        f"{row['paid_on']} recorded, {bank['date']} on the row (a bank row may post up to "
                        f"{int(bank['window_days'])} days from the agency's date)")
    return "; ".join(problems) or None


def read_payment_facts(conn: sqlite3.Connection, payment: dict[str, Any]) -> dict[str, Any]:
    """The facts inclusion reads from outside the payment row: whether its agency record is a registered artifact,
    and the bank row it is linked to (amount as a positive outflow, date, and the pairing window: the lag the product
    allows between the two sides of one money movement, `transfer_pairs.load_transfer_config` ``lag_days``)."""
    from .transfer_pairs import load_transfer_config

    payment["evidence_registered"] = evidence_registered(conn, payment.get("evidence_sha256"))
    bank = None
    if payment.get("txn_id"):
        txn = conn.execute("SELECT date, amount_cents FROM transactions WHERE id = ?", (payment["txn_id"],)).fetchone()
        if txn is not None:
            bank = {"date": str(txn["date"]), "amount_cents": abs(int(txn["amount_cents"])),
                    "window_days": int(load_transfer_config(conn)["lag_days"])}
    payment["bank_row"] = bank
    return payment


def compute_included_in_filing(row: Any) -> bool:
    """Whether a payment row may reach the filing (the gate 04 reads)."""
    if verification_broken(row) or agency_record_unbacked(row) or bank_row_problem(row):
        return False
    if int(row["excluded"] or 0) == 1:
        return False
    designation_verified = int(row["designation_verified"] or 0) == 1
    if row["origin"] == "software_prefill" and not (
        row["verification"] == "agency_record" and designation_verified
    ):
        return False
    designated_year = row["designated_year"]
    if designated_year is not None and int(designated_year) != int(row["tax_year"]):
        return False
    return bool(designation_verified and row["verification"] in _INCLUDING_VERIFICATIONS)


def inclusion_status(payment: Any) -> dict[str, Any]:
    """Why a payment does or does not reach the filing, and the one command that would include it.

    Mirrors :func:`compute_included_in_filing`: a payment counts once it is designated to its tax year and verified
    by an agency record or the user's confirmed attestation of the year (``--confirm``); a matched bank row shows the
    payment was made, not which year it was for. For a payment not saved yet (an add preview, ``id`` None) the step is
    the same command with the flags named."""
    pid, year = payment["id"], int(payment["tax_year"])
    designated = payment["designated_year"]
    verification = payment["verification"]

    def step(flags: str) -> str:
        # The preview form: it runs as printed and prints the commit command for the user's reason.
        return f"finance_cli tax payments verify --id {pid} {flags}" if pid else f"this command with {flags}"

    def verify(target: str, designated_year: Any = year) -> str:
        confirm = " --confirm" if target == "user_attested" else ""
        return step(f"--verification {target} --designated-year {designated_year}{confirm}")

    exclude = f"finance_cli tax payments exclude --id {pid}" if pid else "tax payments exclude once it is recorded"
    attest = verify("user_attested")
    attach = (
        f"{agency_record_problem(payment) or 'no agency record attached'}. {_ATTACH_STEP}; then name it on this "
        f"payment: `{verify('agency_record')} --evidence-sha256 <ARTIFACT_SHA256>` (preview, then the commit it prints)"
    )
    if compute_included_in_filing(payment):
        how = {"agency_record": f"the agency record {payment['evidence_sha256']}",
               "user_attested": "the user's confirmed attestation of the year"}[verification]
        paid = f", paid from bank row {payment['txn_id']}" if payment.get("txn_id") else ""
        return {"included": True, "why": f"included: designated to TY{year} and verified by {how}{paid}", "next": None}
    if int(payment["excluded"] or 0) == 1:
        return {"included": False, "why": "excluded by the user; it does not count on any return", "next": None}
    if designated is not None and int(designated) != year:
        return {"included": False, "next": None,
                "why": f"designated to TY{int(designated)}, so it counts on that return, not TY{year}"}
    if payment["origin"] == "software_prefill":
        if agency_record_unbacked(payment) or verification != "agency_record":
            return {"included": False, "next": None,
                    "why": ("filing-software prefill: it counts only once an agency record shows it; " + attach
                            + f"; if the agency shows no such payment, exclude it: {exclude}")}
        return {"included": False, "next": verify("agency_record"), "why": f"agency record attached but not designated to TY{year}"}
    problem = bank_row_problem(payment)
    if problem:
        return {"included": False, "next": None,
                "why": (f"{problem}; correct the payment (tax payments add with the bank row's amount and date, then "
                        f"{exclude}) or link the right bank row")}
    if verification_broken(payment):
        return {"included": False, "next": attest,
                "why": "its linked ledger transaction was deleted; attest it (or record the agency record) instead"}
    if verification == "ledger_txn":
        recorded = int(designated) if designated is not None else None
        confirm = verify("user_attested", recorded) if recorded is not None else None
        return {"included": False, "next": confirm,
                "why": (f"matched to bank row {payment['txn_id']}; which tax year the payment was applied to is not "
                        "confirmed. The user confirms the year (--confirm is their statement"
                        + (f" that it was for TY{recorded})" if recorded is not None else
                           f"; {verify('user_attested', '<TAX_YEAR>')})")
                        + ", or an agency record is attached")}
    if verification == "user_attested":
        return {"included": False, "next": attest,
                "why": (f"attested but not designated to TY{year}" if designated is None
                        else "attested without --confirm") + "; the user confirms it, designated to this year, to count"}
    if agency_record_unbacked(payment):
        return {"included": False, "next": None, "why": attach}
    if verification == "agency_record":
        return {"included": False, "next": verify("agency_record"), "why": f"agency record attached but not designated to TY{year}"}
    return {"included": False, "next": attest,
            "why": ("not verified: the user confirms it (attestation), or it is matched to its ledger transaction "
                    "(tax payments add --txn-id <id> --verification ledger_txn), or an agency record is attached "
                    "(--verification agency_record --evidence-sha256 <ARTIFACT_SHA256>)")}


def _confirmed_verification(verification: str, confirm: bool) -> str:
    """``--confirm`` on a bank-matched payment is the user's statement of the year: it is recorded as their
    attestation (the bank row stays linked as proof the payment was made)."""
    return "user_attested" if verification == "ledger_txn" and confirm else verification


def _designation_verified(
    verification: str, designated_year: int | None, tax_year: int, *, confirm: bool
) -> int:
    if designated_year is None or int(designated_year) != int(tax_year):
        return 0
    if verification == "agency_record":
        return 1
    if verification == "user_attested" and confirm:
        return 1
    return 0


def serialize_payment(conn: sqlite3.Connection, row: Any) -> dict[str, Any]:
    """Payment dict with the computed ``evidence_registered`` / ``included`` / ``included_in_filing`` fields."""
    payment = {column: row[column] for column in _PAYMENT_COLUMNS}
    payment["designation_verified"] = int(row["designation_verified"] or 0)
    read_payment_facts(conn, payment)
    broken = verification_broken(row)
    payment["verification_broken"] = broken
    payment["verification_broken_reason"] = (
        "verification is ledger_txn but txn_id is missing (linked transaction was deleted)" if broken else None
    )
    included = compute_included_in_filing(payment)
    payment["included"] = included
    payment["included_in_filing"] = included
    return payment


def list_live_payments(conn: sqlite3.Connection, tax_year: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        f"""
        SELECT {_PAYMENT_SELECT}
          FROM tax_payments
         WHERE tax_year = ?
           AND supersedes_id IS NULL
         ORDER BY paid_on ASC, jurisdiction ASC, id ASC
        """,
        (int(tax_year),),
    ).fetchall()
    return [serialize_payment(conn, row) for row in rows]


def payment_readiness_blockers(conn: sqlite3.Connection, tax_year: int) -> list[dict[str, Any]]:
    """The one owner of payment blockers (readiness, `tax payments list`, the filing export): every live payment the
    user has not excluded that does not reach the filing. ``next_command`` runs as printed: the payment's own preview
    when one exists, else `tax payments list`, whose line for the payment states the steps."""
    blockers: list[dict[str, Any]] = []
    for payment in list_live_payments(conn, tax_year):
        if payment["excluded"] or payment["included_in_filing"]:
            continue
        status = inclusion_status(payment)
        prefill = payment["origin"] == "software_prefill"
        blockers.append(
            {
                "id": f"payment:{payment['id']}",
                "kind": "unverified_software_prefill_payment" if prefill else "unverified_payment",
                "payment_id": payment["id"],
                "txn_id": payment["txn_id"],
                "severity": "block",
                "owner": "user",
                "detail": (
                    f"{'Filing software prefill' if prefill else payment['jurisdiction']} {payment['kind']} payment "
                    f"{payment['id']} ({int(payment['amount_cents']) / 100:,.2f} on {payment['paid_on']}) is not "
                    f"included in filing: {status['why']}."
                ),
                "next_command": status["next"] or f"finance_cli tax payments list --year {int(tax_year)}",
            }
        )
    return blockers


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _resolve_year(args) -> int:
    year = getattr(args, "year", None)
    return int(year) if year is not None else default_prep_year()


def _is_commit(args) -> bool:
    return bool(getattr(args, "commit", False))


def _require_reason(args, command: str) -> str:
    return require_reason(
        getattr(args, "reason", None),
        error_code="missing_reason",
        next_steps=[f"finance_cli tax payments {command} --commit --reason <reason>"],
        context={"command": f"tax.payments.{command}"},
    )


def _next_command(leaf: str, flags: list[tuple[str, Any]]) -> str:
    """The commit form of this call: every flag the payment was previewed with, so it records what was shown."""
    parts = ["finance_cli", "tax", "payments", leaf]
    for flag, value in flags:
        if value is None or value is False:
            continue
        parts.append(flag)
        if value is not True:
            parts.append(shlex.quote(str(value)))
    parts.append("--commit")
    return " ".join(parts)


def _commit_command(next_command: str) -> str:
    return f"{next_command} --reason <reason>"


def _new_id() -> str:
    return f"tpay_{uuid4().hex}"


def _live_payment(conn: sqlite3.Connection, payment_id: str, *, year: int | None) -> sqlite3.Row:
    row = conn.execute(
        f"SELECT {_PAYMENT_SELECT} FROM tax_payments WHERE id = ? AND supersedes_id IS NULL",
        (payment_id,),
    ).fetchone()
    if row is None:
        raise NotFoundError(
            f"No live tax payment with id {payment_id!r}",
            error_code="payment_not_found",
            next_steps=["finance_cli tax payments list"],
            context={"payment_id": payment_id},
        )
    if year is not None and int(row["tax_year"]) != int(year):
        raise ValidationError(
            f"Payment {payment_id} belongs to tax year {row['tax_year']}, not {year}",
            error_code="payment_year_mismatch",
            next_steps=[f"finance_cli tax payments list --year {row['tax_year']}"],
            context={"payment_id": payment_id, "tax_year": int(row["tax_year"]), "year": int(year)},
        )
    return row


def _check_choice(value: Any, choices: tuple[str, ...], *, flag: str) -> str:
    text = str(value)
    if text not in choices:
        raise ValidationError(
            f"{flag} must be one of {', '.join(choices)}; got {text!r}",
            error_code="invalid_choice",
            context={"flag": flag, "value": text},
        )
    return text


def _not_counted_note(payment: dict[str, Any]) -> str:
    """A preview's note when the payment would be recorded but not counted: :func:`inclusion_status`'s reason and
    step, the same words `tax payments list` and readiness give."""
    status = inclusion_status(payment)
    if status["included"]:
        return ""
    return (f" Not included: {status['why']}; it is recorded but does not count."
            + (f" To include it: {status['next']}." if status["next"] else ""))


def _check_txn_exists(conn: sqlite3.Connection, txn_id: str) -> None:
    if conn.execute("SELECT 1 FROM transactions WHERE id = ?", (txn_id,)).fetchone() is None:
        raise NotFoundError(
            f"No transaction with id {txn_id!r}",
            error_code="transaction_not_found",
            context={"txn_id": txn_id},
        )


def _require_ledger_txn(verification: str, txn_id: str | None) -> None:
    if verification == "ledger_txn" and not txn_id:
        raise ValidationError(
            "verification ledger_txn requires a linked ledger transaction (--txn-id)",
            error_code="missing_txn_id",
            context={"verification": verification},
        )


def _insert_payment(conn: sqlite3.Connection, values: dict[str, Any]) -> str:
    payment_id = _new_id()
    columns = ["id", *values]
    marks = ", ".join("?" for _ in columns)
    conn.execute(
        f"INSERT INTO tax_payments ({', '.join(columns)}) VALUES ({marks})",
        (payment_id, *values.values()),
    )
    return payment_id


def _supersede_payment(conn: sqlite3.Connection, old_id: str, values: dict[str, Any]) -> str:
    new_id = _insert_payment(conn, values)
    cur = conn.execute(
        "UPDATE tax_payments SET supersedes_id = ? WHERE id = ? AND supersedes_id IS NULL",
        (new_id, old_id),
    )
    if cur.rowcount != 1:
        raise ValidationError(
            f"payment {old_id} was already superseded by another writer",
            error_code="supersede_conflict",
            next_steps=["finance_cli tax payments list"],
            context={"payment_id": old_id},
        )
    return new_id


def _write_in_savepoint(conn: sqlite3.Connection, name: str, write) -> Any:
    conn.execute(f"SAVEPOINT {name}")
    try:
        result = write()
        conn.execute(f"RELEASE SAVEPOINT {name}")
    except Exception:
        conn.execute(f"ROLLBACK TO SAVEPOINT {name}")
        conn.execute(f"RELEASE SAVEPOINT {name}")
        raise
    conn.commit()
    return result


def _fetch_serialized(conn: sqlite3.Connection, payment_id: str) -> dict[str, Any]:
    row = conn.execute(
        f"SELECT {_PAYMENT_SELECT} FROM tax_payments WHERE id = ?", (payment_id,)
    ).fetchone()
    return serialize_payment(conn, row)


def _preview_result(
    *,
    plan: LedgerPlan,
    would_change: int,
    next_command: str,
    extra: dict[str, Any],
    report: str,
) -> dict[str, Any]:
    data = canonical_mutation_envelope(
        dry_run=True,
        would_change=would_change,
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=next_command,
        extra={
            "side_effects": [],
            "commit_command": _commit_command(next_command),
            **extra,
        },
    )
    return {
        "data": data,
        "summary": {"dry_run": True, "would_change": would_change},
        "cli_report": f"{report} Next: {_commit_command(next_command)}",
    }


def _commit_result(
    *,
    command: str,
    plan: LedgerPlan,
    would_change: int,
    extra: dict[str, Any],
    report: str,
) -> dict[str, Any]:
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=would_change,
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=None,
        extra={"side_effects": ["tax_payments"] if would_change else [], **extra},
    )
    return {
        "data": data,
        "summary": {"dry_run": False, "changed": would_change},
        "cli_report": report or f"tax payments {command}: {would_change} row(s) written.",
    }


def _plan_rows(items: list[tuple[str, dict[str, Any] | None, dict[str, Any]]]) -> list[dict[str, Any]]:
    return [{"table": "tax_payments", "pk": pk, "old": old, "new": new} for pk, old, new in items]


def _plan_view(payment: dict[str, Any]) -> dict[str, Any]:
    """Stable, id-free view of a payment for the plan hash."""
    return {
        key: payment[key]
        for key in (
            "tax_year",
            "jurisdiction",
            "kind",
            "amount_cents",
            "paid_on",
            "designated_year",
            "txn_id",
            "verification",
            "designation_verified",
            "origin",
            "excluded",
        )
    }


# ---------------------------------------------------------------------------
# suggest
# ---------------------------------------------------------------------------

def _hint_patterns(hints: dict[str, list[str]]) -> list[tuple[str, re.Pattern[str]]]:
    patterns: list[tuple[str, re.Pattern[str]]] = []
    for jurisdiction, tokens in hints.items():
        for token in tokens:
            text = str(token).strip().upper()
            if text:
                patterns.append((jurisdiction, re.compile(rf"(?<![A-Z0-9]){re.escape(text)}(?![A-Z0-9])")))
    return patterns


def suggest_payments(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """Ledger outflows matching payee hints that are not yet linked to a live payment row."""
    try:
        hints = load_year(year).payment_payee_hints
    except UnsupportedTaxYear as exc:
        raise ValidationError(
            str(exc),
            error_code="unsupported_tax_year",
            next_steps=[f"finance_cli tax tables verify --year {year}"],
            context={"year": int(year)},
        ) from exc
    patterns = _hint_patterns(hints)
    rows = conn.execute(
        """
        SELECT t.id, t.date, t.description, t.amount_cents,
               trim(coalesce(a.institution_name, '') || ' ' || coalesce(a.account_name, '')) AS account
          FROM transactions t
          LEFT JOIN accounts a ON a.id = t.account_id
         WHERE t.is_active = 1
           AND t.amount_cents < 0
           AND t.date >= ?
           AND t.date <= ?
           AND t.id NOT IN (
               SELECT txn_id
                 FROM tax_payments
                WHERE tax_year = ?
                  AND supersedes_id IS NULL
                  AND txn_id IS NOT NULL
           )
         ORDER BY t.date ASC, t.id ASC
        """,
        (f"{year}-01-01", f"{year + 1}-04-30", int(year)),
    ).fetchall()
    suggestions: list[dict[str, Any]] = []
    for row in rows:
        description = str(row["description"] or "").upper()
        jurisdiction = next((jur for jur, pattern in patterns if pattern.search(description)), None)
        if jurisdiction is None:
            continue
        paid_on = str(row["date"])
        is_extension = paid_on[5:7] == "04" and _EXTENSION_RE.search(description) is not None
        suggestions.append(
            {
                "id": None,
                "tax_year": int(year),
                "jurisdiction": jurisdiction,
                "kind": "extension" if is_extension else "estimated",
                "period_label": None,
                "amount_cents": abs(int(row["amount_cents"])),
                "paid_on": paid_on,
                "designated_year": None,
                "method": None,
                "txn_id": str(row["id"]),
                "verification": "ledger_txn",
                "designation_verified": 0,
                "evidence_relpath": None,
                "evidence_sha256": None,
                "origin": "ledger_suggestion",
                "excluded": 0,
                "notes": None,
                "included": False,
                "included_in_filing": False,
                "description": row["description"],
                "account": row["account"] or None,
            }
        )
    return suggestions


def _suggest_kind_explicit(item: dict[str, Any]) -> bool:
    """Whether the bank text itself names the payment kind (an extension form); otherwise the kind is a guess."""
    return _EXTENSION_RE.search(str(item.get("description") or "").upper()) is not None


def _suggest_add_command(item: dict[str, Any]) -> str:
    """The `tax payments add` that records one candidate linked to its bank row (runs as a preview once the user's
    values are filled in). The tax year, installment and (unless the bank text names it) kind are the user's."""
    kind = item["kind"] if _suggest_kind_explicit(item) else "<KIND>"
    return (
        "finance_cli tax payments add --year <TAX_YEAR> "
        + shlex.join(["--jurisdiction", item["jurisdiction"]])
        + f" --kind {kind} --period-label <PERIOD> "
        + shlex.join(["--amount-cents", str(item["amount_cents"]), "--paid-on", item["paid_on"]])
        + " --designated-year <TAX_YEAR> "
        + shlex.join(["--txn-id", item["txn_id"], "--verification", "user_attested", "--confirm"])
    )


def _suggest_hint(item: dict[str, Any]) -> str:
    """Which year and installment a candidate might be, in words only: the bank row does not say."""
    paid_year, month = int(item["paid_on"][:4]), int(item["paid_on"][5:7])
    prior = paid_year - 1
    if month == 1:
        timing = (f"Paid in January: this may be the {prior} Q4 estimate (due mid-January), the {prior} balance due, "
                  f"or a {paid_year} payment.")
    elif month <= 3:
        timing = f"Paid in {date(paid_year, month, 1):%B}: this may be the {prior} balance due paid early, or a {paid_year} payment."
    elif month == 4:
        timing = (f"Paid in April: this may be the {prior} balance due or extension payment, or the {paid_year} Q1 "
                  "estimate.")
    else:
        timing = (f"Paid in {date(paid_year, month, 1):%B}: likely a {paid_year} estimate (installments are due in "
                  "April, June, September and the next January), but only the user knows.")
    kind = ("The bank text names an extension payment." if _suggest_kind_explicit(item)
            else "<KIND> is estimated, balance_due or extension; the bank text does not say which.")
    return f"Ask the user which tax year and which installment this was for. {timing} {kind}"


def _suggest_lines(suggestions: list[dict[str, Any]]) -> list[str]:
    lines: list[str] = []
    for item in suggestions:
        lines.append(
            f"  {item['paid_on']}  {item.get('description') or ''}  ${int(item['amount_cents']) / 100:,.2f}  "
            f"{item.get('account') or 'unknown account'}  txn {item['txn_id']}  ({item['jurisdiction']})"
        )
        lines.append(f"    {_suggest_hint(item)}")
        lines.append(f"    Record it: {_suggest_add_command(item)}")
    if suggestions:
        lines.append(
            "  <TAX_YEAR> is the tax year the agency applied the payment to and <PERIOD> the installment (Q1-Q4, or a "
            "label such as 'extension'), both from the user. --paid-on is the bank row's date: use the date on the "
            "agency's confirmation if it differs. --confirm is the user's statement of that year: without "
            "it the payment is recorded and linked to its bank row but does not count, because a bank row shows the "
            "payment was made, not which year it was for."
        )
    return lines


_INSERT_FIELDS: tuple[str, ...] = (
    "tax_year",
    "jurisdiction",
    "kind",
    "period_label",
    "amount_cents",
    "paid_on",
    "designated_year",
    "method",
    "txn_id",
    "verification",
    "designation_verified",
    "evidence_relpath",
    "evidence_sha256",
    "origin",
    "excluded",
    "notes",
)


def handle_payments_suggest(args, conn) -> dict[str, Any]:
    year = _resolve_year(args)
    suggestions = suggest_payments(conn, year)
    next_command = _next_command("suggest", [("--year", getattr(args, "year", None))])
    plan = LedgerPlan(
        op="tax.payments.suggest",
        selector={"year": year},
        rows=_plan_rows(
            [(f"txn:{item['txn_id']}", None, _plan_view(item)) for item in suggestions],
        ),
    )

    if not _is_commit(args):
        return _preview_result(
            plan=plan,
            would_change=len(suggestions),
            next_command=next_command,
            extra={
                "tax_year": year,
                "suggestions": suggestions,
                "blockers": payment_readiness_blockers(conn, year),
            },
            report="\n".join([
                f"tax payments suggest (bank rows {year}-01-01 to {year + 1}-04-30): preview, {len(suggestions)} "
                "bank row(s) that look like tax payments; which tax year each was for is the user's answer; no "
                "changes written.",
                *_suggest_lines(suggestions),
                "Recording them all at once (suggest --commit) saves them as unconfirmed suggestions that do not count "
                "until the user confirms each one's year.",
            ]),
        )

    reason = _require_reason(args, "suggest")

    def _write() -> list[str]:
        return [
            _insert_payment(conn, {field: item[field] for field in _INSERT_FIELDS}) for item in suggestions
        ]

    created_ids = _write_in_savepoint(conn, "tax_payments_suggest", _write)
    created = [_fetch_serialized(conn, payment_id) for payment_id in created_ids]
    return _commit_result(
        command="suggest",
        plan=plan,
        would_change=len(created),
        extra={
            "tax_year": year,
            "suggestions": created,
            "blockers": payment_readiness_blockers(conn, year),
            "reason": reason,
        },
        report=f"tax payments suggest TY{year}: recorded {len(created)} ledger suggestion(s).",
    )


# ---------------------------------------------------------------------------
# add
# ---------------------------------------------------------------------------

def _add_flags(args) -> list[tuple[str, Any]]:
    return [
        ("--year", getattr(args, "year", None)),
        ("--jurisdiction", getattr(args, "jurisdiction", None)),
        ("--kind", getattr(args, "kind", None)),
        ("--period-label", getattr(args, "period_label", None)),
        ("--amount-cents", getattr(args, "amount_cents", None)),
        ("--paid-on", getattr(args, "paid_on", None)),
        ("--designated-year", getattr(args, "designated_year", None)),
        ("--method", getattr(args, "method", None)),
        ("--txn-id", getattr(args, "txn_id", None)),
        ("--verification", getattr(args, "verification", None)),
        ("--origin", getattr(args, "origin", None)),
        ("--evidence-sha256", getattr(args, "evidence_sha256", None)),
        ("--evidence-relpath", getattr(args, "evidence_relpath", None)),
        ("--notes", getattr(args, "notes", None)),
        ("--confirm", bool(getattr(args, "confirm", False))),
    ]


def _empty_preview(command: str, flags: list[tuple[str, Any]], *, extra: dict[str, Any] | None = None):
    return _preview_result(
        plan=LedgerPlan(op=f"tax.payments.{command}"),
        would_change=0,
        next_command=_next_command(command, flags),
        extra=extra or {},
        report=f"tax payments {command}: preview only; no payment specified, no changes written.",
    )


def _validated_add_values(args, conn: sqlite3.Connection, year: int) -> dict[str, Any]:
    amount_cents = getattr(args, "amount_cents", None)
    paid_on = getattr(args, "paid_on", None)
    if amount_cents is None or paid_on is None:
        raise ValidationError(
            "--amount-cents and --paid-on are required",
            error_code="missing_payment_fields",
            next_steps=["finance_cli tax payments add --amount-cents <cents> --paid-on <YYYY-MM-DD>"],
        )
    if isinstance(amount_cents, bool) or int(amount_cents) <= 0:
        raise ValidationError(
            f"--amount-cents must be a positive integer, got {amount_cents!r}",
            error_code="invalid_amount",
        )
    try:
        paid_on_text = date.fromisoformat(str(paid_on)).isoformat()
    except ValueError as exc:
        raise ValidationError(
            f"--paid-on must be YYYY-MM-DD, got {paid_on!r}", error_code="invalid_date"
        ) from exc
    jurisdiction = str(getattr(args, "jurisdiction", None) or "US-FED").strip().upper()
    kind = _check_choice(getattr(args, "kind", None) or "estimated", VALID_KINDS, flag="--kind")
    verification = _check_choice(
        getattr(args, "verification", None) or "none", VALID_VERIFICATIONS, flag="--verification"
    )
    origin = _check_choice(getattr(args, "origin", None) or "user", VALID_ORIGINS, flag="--origin")
    txn_id = getattr(args, "txn_id", None) or None
    if txn_id is not None:
        _check_txn_exists(conn, str(txn_id))
    reject_placeholder(getattr(args, "period_label", None), flag="--period-label")
    _require_ledger_txn(verification, txn_id)
    verification = _confirmed_verification(verification, bool(getattr(args, "confirm", False)))
    designated_year = getattr(args, "designated_year", None)
    return {
        "tax_year": year,
        "jurisdiction": jurisdiction,
        "kind": kind,
        "period_label": getattr(args, "period_label", None),
        "amount_cents": int(amount_cents),
        "paid_on": paid_on_text,
        "designated_year": int(designated_year) if designated_year is not None else None,
        "method": getattr(args, "method", None),
        "txn_id": str(txn_id) if txn_id is not None else None,
        "verification": verification,
        "designation_verified": _designation_verified(
            verification,
            int(designated_year) if designated_year is not None else None,
            year,
            confirm=bool(getattr(args, "confirm", False)),
        ),
        "evidence_relpath": getattr(args, "evidence_relpath", None),
        "evidence_sha256": getattr(args, "evidence_sha256", None),
        "origin": origin,
        "excluded": 0,
        "notes": getattr(args, "notes", None),
    }


def handle_payments_add(args, conn) -> dict[str, Any]:
    year = _resolve_year(args)
    commit = _is_commit(args)
    flags = _add_flags(args)
    nothing_specified = all(
        getattr(args, name, None) is None for name in ("amount_cents", "paid_on", "txn_id")
    )
    if nothing_specified and not commit:
        return _empty_preview("add", flags)

    values = _validated_add_values(args, conn, year)
    payment = read_payment_facts(conn, {"id": None, **values})
    included = compute_included_in_filing(payment)
    payment["verification_broken"] = verification_broken(payment)
    payment["verification_broken_reason"] = (
        "verification is ledger_txn but txn_id is missing (linked transaction was deleted)"
        if payment["verification_broken"]
        else None
    )
    payment["included"] = included
    payment["included_in_filing"] = included
    plan = LedgerPlan(
        op="tax.payments.add",
        selector={"year": year},
        rows=_plan_rows([("new", None, _plan_view(values))]),
    )

    if not commit:
        return _preview_result(
            plan=plan,
            would_change=1,
            next_command=_next_command("add", flags),
            extra={"tax_year": year, "payment": payment},
            report=(
                f"tax payments add TY{year}: preview, {values['jurisdiction']} {values['kind']} "
                f"{values['amount_cents']} cents on {values['paid_on']} (included_in_filing={included}); "
                "no changes written."
                + _not_counted_note(payment)
            ),
        )

    reason = _require_reason(args, "add")
    payment_id = _write_in_savepoint(conn, "tax_payments_add", lambda: _insert_payment(conn, values))
    created = _fetch_serialized(conn, payment_id)
    status = inclusion_status(created)
    return _commit_result(
        command="add",
        plan=plan,
        would_change=1,
        extra={"tax_year": year, "payment": created, "reason": reason, "inclusion": status},
        report=(
            f"tax payments add TY{year}: recorded {payment_id} "
            f"(included_in_filing={created['included_in_filing']}): {status['why']}."
            + (f"\nTo include it (preview, then commit as it prints): {status['next']}" if status["next"] else "")
        ),
    )


# ---------------------------------------------------------------------------
# verify / exclude (supersede flows)
# ---------------------------------------------------------------------------

def _carry_values(row: sqlite3.Row, **overrides: Any) -> dict[str, Any]:
    values = {field: row[field] for field in _INSERT_FIELDS}
    values.update(overrides)
    return values


def _require_not_excluded(row: sqlite3.Row, command: str) -> None:
    if int(row["excluded"] or 0) == 1:
        raise ValidationError(
            f"Payment {row['id']} is excluded; cannot {command} an excluded payment",
            error_code="payment_excluded",
            next_steps=[f"finance_cli tax payments list --year {row['tax_year']}"],
            context={"payment_id": row["id"]},
        )


def handle_payments_verify(args, conn) -> dict[str, Any]:
    commit = _is_commit(args)
    payment_id = getattr(args, "payment_id", None)
    flags = [
        ("--year", getattr(args, "year", None)),
        ("--id", payment_id),
        ("--verification", getattr(args, "verification", None)),
        ("--designated-year", getattr(args, "designated_year", None)),
        ("--evidence-sha256", getattr(args, "evidence_sha256", None)),
        ("--evidence-relpath", getattr(args, "evidence_relpath", None)),
        ("--confirm", bool(getattr(args, "confirm", False))),
    ]
    if payment_id is None:
        # No payment row to gate on: fall back to the requested/default year
        # (this handler is the single prep gate for this leaf; see _prep_gated).
        tax_profile.require_prep_mode(conn, _resolve_year(args))
        if not commit:
            return _empty_preview("verify", flags)
        raise ValidationError(
            "--id is required",
            error_code="missing_payment_id",
            next_steps=["finance_cli tax payments list"],
        )

    row = _live_payment(conn, str(payment_id), year=getattr(args, "year", None))
    _require_not_excluded(row, "verify")
    tax_year = int(row["tax_year"])
    designated_year = getattr(args, "designated_year", None)
    designated_year = int(designated_year) if designated_year is not None else row["designated_year"]
    designated_year = int(designated_year) if designated_year is not None else None
    # Gate on the payment's tax year (and designated year if different), not the
    # CLI default year, so a 2025 payment cannot be verified when only 2026 prep mode is on.
    tax_profile.require_prep_mode(conn, tax_year)
    if designated_year is not None and designated_year != tax_year:
        tax_profile.require_prep_mode(conn, designated_year)
    verification = _check_choice(
        getattr(args, "verification", None) or "agency_record",
        VALID_VERIFY_TARGETS,
        flag="--verification",
    )
    confirm = bool(getattr(args, "confirm", False))
    if verification == "user_attested" and not confirm:
        raise ValidationError(
            "--confirm is required to attest a payment (verification user_attested)",
            error_code="confirmation_required",
            next_steps=[
                f"finance_cli tax payments verify --id {row['id']} --verification user_attested "
                "--designated-year <year> --confirm --commit --reason <reason>"
            ],
            context={"payment_id": row["id"]},
        )
    _require_ledger_txn(verification, row["txn_id"])
    verification = _confirmed_verification(verification, confirm)
    arg_designated = getattr(args, "designated_year", None)
    designated_year = int(arg_designated) if arg_designated is not None else row["designated_year"]
    designated_year = int(designated_year) if designated_year is not None else None
    values = _carry_values(
        row,
        verification=verification,
        designated_year=designated_year,
        designation_verified=_designation_verified(
            verification, designated_year, int(row["tax_year"]), confirm=confirm
        ),
        evidence_relpath=getattr(args, "evidence_relpath", None) or row["evidence_relpath"],
        evidence_sha256=getattr(args, "evidence_sha256", None) or row["evidence_sha256"],
    )
    before = serialize_payment(conn, row)
    after = read_payment_facts(conn, {"id": None, **values})
    included = compute_included_in_filing(after)
    after["verification_broken"] = verification_broken(after)
    after["verification_broken_reason"] = (
        "verification is ledger_txn but txn_id is missing (linked transaction was deleted)"
        if after["verification_broken"]
        else None
    )
    after["included"] = included
    after["included_in_filing"] = included
    plan = LedgerPlan(
        op="tax.payments.verify",
        selector={"payment_id": row["id"]},
        rows=_plan_rows([(str(row["id"]), _plan_view(before), _plan_view(values))]),
    )

    if not commit:
        return _preview_result(
            plan=plan,
            would_change=1,
            next_command=_next_command("verify", flags),
            extra={"tax_year": int(row["tax_year"]), "payment": after, "previous": before},
            report=(
                f"tax payments verify {row['id']}: preview, verification={verification} "
                f"designation_verified={values['designation_verified']} included_in_filing={included}; "
                "no changes written."
                + _not_counted_note({**after, "id": row["id"]})
            ),
        )

    reason = _require_reason(args, "verify")
    new_id = _write_in_savepoint(
        conn, "tax_payments_verify", lambda: _supersede_payment(conn, str(row["id"]), values)
    )
    created = _fetch_serialized(conn, new_id)
    return _commit_result(
        command="verify",
        plan=plan,
        would_change=1,
        extra={
            "tax_year": int(row["tax_year"]),
            "payment": created,
            "superseded_id": str(row["id"]),
            "reason": reason,
        },
        report=(
            f"tax payments verify: {row['id']} superseded by {new_id} "
            f"(included_in_filing={created['included_in_filing']})."
        ),
    )

# This handler gates itself on the payment row's tax/designated years (not the
# CLI --year/default), so prep_gated wrappers (CLI _apply_prep_gate, MCP) must
# not pre-gate it on the wrong year.
handle_payments_verify._prep_gated = True  # type: ignore[attr-defined]


def handle_payments_exclude(args, conn) -> dict[str, Any]:
    commit = _is_commit(args)
    payment_id = getattr(args, "payment_id", None)
    flags = [("--year", getattr(args, "year", None)), ("--id", payment_id)]
    if payment_id is None:
        if not commit:
            return _empty_preview("exclude", flags)
        raise ValidationError(
            "--id is required",
            error_code="missing_payment_id",
            next_steps=["finance_cli tax payments list"],
        )

    row = _live_payment(conn, str(payment_id), year=getattr(args, "year", None))
    _require_not_excluded(row, "exclude")
    values = _carry_values(row, excluded=1)
    before = serialize_payment(conn, row)
    after = {"id": None, **values, "included": False, "included_in_filing": False}
    plan = LedgerPlan(
        op="tax.payments.exclude",
        selector={"payment_id": row["id"]},
        rows=_plan_rows([(str(row["id"]), _plan_view(before), _plan_view(values))]),
    )

    if not commit:
        return _preview_result(
            plan=plan,
            would_change=1,
            next_command=_next_command("exclude", flags),
            extra={"tax_year": int(row["tax_year"]), "payment": after, "previous": before},
            report=f"tax payments exclude {row['id']}: preview; no changes written.",
        )

    reason = _require_reason(args, "exclude")
    new_id = _write_in_savepoint(
        conn, "tax_payments_exclude", lambda: _supersede_payment(conn, str(row["id"]), values)
    )
    created = _fetch_serialized(conn, new_id)
    return _commit_result(
        command="exclude",
        plan=plan,
        would_change=1,
        extra={
            "tax_year": int(row["tax_year"]),
            "payment": created,
            "superseded_id": str(row["id"]),
            "reason": reason,
        },
        report=f"tax payments exclude: {row['id']} superseded by excluded row {new_id}.",
    )


# ---------------------------------------------------------------------------
# list
# ---------------------------------------------------------------------------

def handle_payments_list(args, conn) -> dict[str, Any]:
    year = _resolve_year(args)
    payments = [{**payment, "inclusion": inclusion_status(payment)} for payment in list_live_payments(conn, year)]
    blockers = payment_readiness_blockers(conn, year)
    included_total_cents = sum(int(p["amount_cents"]) for p in payments if p["included_in_filing"])
    included_count = sum(1 for p in payments if p["included_in_filing"])
    return {
        "data": {
            "tax_year": year,
            "payments": payments,
            "count": len(payments),
            "included_count": included_count,
            "included_total_cents": included_total_cents,
            "blockers": blockers,
        },
        "summary": {"count": len(payments), "included": included_count, "blockers": len(blockers)},
        "cli_report": "\n".join([
            f"tax payments TY{year}: {len(payments)} live payment(s), {included_count} included in filing "
            f"({included_total_cents} cents), {len(blockers)} blocker(s).",
            *(line for payment in payments for line in _list_lines(payment)),
        ]),
    }


def _list_lines(payment: dict[str, Any]) -> list[str]:
    status = payment["inclusion"]
    lines = [
        f"  {payment['id']}  {payment['jurisdiction']} {payment['kind']} {payment.get('period_label') or ''}".rstrip()
        + f"  ${int(payment['amount_cents']) / 100:,.2f} paid {payment['paid_on']}  [{payment['verification']}]: "
        + status["why"]
    ]
    if status["next"]:
        lines.append(f"    To include it (preview, then commit as it prints): {status['next']}")
    return lines
