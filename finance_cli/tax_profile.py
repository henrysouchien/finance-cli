"""Tax profile fact store: single owner of per-year tax facts with supersede history.

Rows live in ``tax_profile`` (migration 090). One row per ``(tax_year, fact_key)`` is
*live* (``supersedes_id IS NULL``); every superseded row is history and carries the id of
the row that replaced it in ``supersedes_id``.

``get_tax_config`` and ``set_legacy_tax_config_key`` adapt legacy key names to facts;
``tax_profile`` is their only configuration store.
"""

from __future__ import annotations

import json
import re
import sqlite3
from typing import Any
from uuid import uuid4

from .exceptions import ValidationError

VALID_STATUSES: tuple[str, ...] = (
    "asserted",
    "attested",
    "derived",
    "unknown",
    "declined",
    "needs_reconfirm",
)
VALID_SOURCES: tuple[str, ...] = (
    "user",
    "agent",
    "prior_year",
    "ledger",
    "legacy_config",
    "default",
)

# Statuses that carry no usable value.
_VALUELESS_STATUSES = frozenset({"unknown", "declined"})

PREMIUMS_FACT_KEY = "health.premiums_paid"
PREP_MODE_FACT_KEY = "prep.mode"
PREP_ACK_FACT_KEY = "prep.ack"
PREP_MODE_SELF_PREP = "self_prep"
ACK_VERSION_V1 = "v1"

# Legacy tax_config key -> canonical tax_profile fact_key. Migration 091 mirrors this
# mapping in SQL (guarded by test_migration_091_tax_config_to_profile.py).
LEGACY_KEY_MAP: dict[str, str] = {
    "home_office_method": "home_office.method",
    "home_office_sqft": "home_office.office_sqft",
    "home_total_sqft": "home_office.total_sqft",
    "filing_status": "identity.filing_status",
    "state": "identity.state",
    "health_insurance_monthly_cents": "health.insurance_monthly_cents",
    "w2_wages_cents": "income.w2_wages_cents",
    "mileage_method": "business.mileage_method",
    "analysis_salary_override_cents": "business.analysis_salary_override_cents",
}
FACT_KEY_TO_LEGACY_KEY: dict[str, str] = {fact: legacy for legacy, fact in LEGACY_KEY_MAP.items()}

# Any legacy key outside LEGACY_KEY_MAP is kept reversibly under this prefix.
LEGACY_FACT_PREFIX = "legacy."

_INT_LEGACY_KEYS = frozenset(
    {
        "home_office_sqft",
        "home_total_sqft",
        "health_insurance_monthly_cents",
        "w2_wages_cents",
        "analysis_salary_override_cents",
    }
)
_INT_TEXT_RE = re.compile(r"^[0-9]{1,15}$")
_FACT_KEY_RE = re.compile(r"^\S+$")
_MONTHLY_PREMIUM_LEGACY_KEY = "health_insurance_monthly_cents"


# ---------------------------------------------------------------------------
# Key / value mapping
# ---------------------------------------------------------------------------


def legacy_key_to_fact_key(legacy_key: str) -> str:
    key = str(legacy_key)
    mapped = LEGACY_KEY_MAP.get(key)
    if mapped is not None:
        return mapped
    return f"{LEGACY_FACT_PREFIX}{key}"


def fact_key_to_legacy_key(fact_key: str) -> str | None:
    """Return the legacy tax_config key for a fact, or None when it has no legacy name."""
    key = str(fact_key)
    mapped = FACT_KEY_TO_LEGACY_KEY.get(key)
    if mapped is not None:
        return mapped
    if key.startswith(LEGACY_FACT_PREFIX) and len(key) > len(LEGACY_FACT_PREFIX):
        return key[len(LEGACY_FACT_PREFIX):]
    return None


def legacy_value_to_fact_value(legacy_key: str, raw_value: Any) -> Any:
    """Decode a legacy text value: plain non-negative ints for numeric keys, else the string."""
    text = str(raw_value)
    if legacy_key in _INT_LEGACY_KEYS:
        stripped = text.strip()
        if _INT_TEXT_RE.fullmatch(stripped):
            return int(stripped)
    return text


def fact_value_to_legacy_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


# ---------------------------------------------------------------------------
# Row helpers
# ---------------------------------------------------------------------------


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table_name,),
    ).fetchone()
    return row is not None


def _fact_from_row(row: Any) -> dict[str, Any]:
    data = {key: row[key] for key in row.keys()}
    value_json = data["value_json"]
    evidence_json = data.get("evidence_json")
    data["value"] = json.loads(value_json)
    data["evidence"] = json.loads(evidence_json) if evidence_json is not None else None
    return data


def _dumps(value: Any, *, field: str) -> str:
    try:
        return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field} must be JSON-serializable: {exc}") from exc


def _validate_tax_year(tax_year: Any) -> int:
    if isinstance(tax_year, bool) or not isinstance(tax_year, int) or not 2000 <= tax_year <= 2100:
        raise ValidationError("tax_year must be an integer between 2000 and 2100")
    return tax_year


def _validate_fact_key(fact_key: Any) -> str:
    if not isinstance(fact_key, str) or not _FACT_KEY_RE.fullmatch(fact_key):
        raise ValidationError("fact_key must be a non-empty string without whitespace")
    return fact_key


# ---------------------------------------------------------------------------
# Read API
# ---------------------------------------------------------------------------


def get_fact(conn: sqlite3.Connection, tax_year: int, fact_key: str) -> dict[str, Any] | None:
    """Return the live fact for ``(tax_year, fact_key)`` or None."""
    row = conn.execute(
        """
        SELECT *
          FROM tax_profile
         WHERE tax_year = ?
           AND fact_key = ?
           AND supersedes_id IS NULL
        """,
        (tax_year, fact_key),
    ).fetchone()
    return _fact_from_row(row) if row is not None else None


def list_facts(
    conn: sqlite3.Connection,
    tax_year: int,
    prefix: str | None = None,
    *,
    include_history: bool = False,
) -> list[dict[str, Any]]:
    """List live facts for a year (plus superseded rows when ``include_history``)."""
    clauses = ["tax_year = ?"]
    params: list[Any] = [tax_year]
    if not include_history:
        clauses.append("supersedes_id IS NULL")
    if prefix:
        clauses.append("substr(fact_key, 1, length(?)) = ?")
        params.extend([prefix, prefix])
    rows = conn.execute(
        f"""
        SELECT *
          FROM tax_profile
         WHERE {' AND '.join(clauses)}
         ORDER BY fact_key ASC, created_at ASC, rowid ASC
        """,
        tuple(params),
    ).fetchall()
    return [_fact_from_row(row) for row in rows]


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


# The ``health.premiums_paid`` value, shown in its intake question and in every refusal of a malformed one.
PREMIUM_VALUE_SHAPE = (
    '{"annual_cents": <PREMIUMS_PAID_CENTS>, "tie": {"txn_ids": ["<PREMIUM_TXN_ID>", ...]}} -- the premium payments '
    'in the ledger; with none there, {"annual_cents": <PREMIUMS_PAID_CENTS>, "tie": {"attested": true}} is the '
    "user's statement"
)


def _premium_intake_command(tax_year: int) -> str:
    return (
        f"finance_cli tax intake answer --year {tax_year} "
        "--facts '[{\"fact_key\":\"health.premiums_paid\","
        "\"value\":{\"annual_cents\":<PREMIUMS_PAID_CENTS>,\"tie\":{\"txn_ids\":[\"<PREMIUM_TXN_ID>\"]}}}]'"
    )


def _premium_error(tax_year: int, message: str, error_code: str) -> ValidationError:
    command = _premium_intake_command(tax_year)
    exc = ValidationError(f"{message}. The value is {PREMIUM_VALUE_SHAPE}.", error_code=error_code, next_steps=[command])
    exc.next_command = command  # type: ignore[attr-defined]
    return exc


def _tie_sources(value: Any, evidence: Any) -> list[dict[str, Any]]:
    sources: list[dict[str, Any]] = []
    if isinstance(value, dict) and isinstance(value.get("tie"), dict):
        sources.append(value["tie"])
    if isinstance(evidence, dict):
        if isinstance(evidence.get("tie"), dict):
            sources.append(evidence["tie"])
        sources.append(evidence)
    return sources


def premium_tie_problem(
    conn: sqlite3.Connection, value: Any, evidence: Any = None
) -> tuple[str, str] | None:
    """Return ``(error_code, message)`` when a ``health.premiums_paid`` value is unverified.

    None means the value is shaped correctly and tied to ledger rows or attested.
    """
    if not isinstance(value, dict):
        return "invalid_health_premium", "health.premiums_paid value must be an object {annual_cents, tie}"
    annual_cents = value.get("annual_cents")
    if isinstance(annual_cents, bool) or not isinstance(annual_cents, int) or annual_cents < 0:
        return "invalid_health_premium", "health.premiums_paid annual_cents must be an integer >= 0"
    sources = _tie_sources(value, evidence)
    if any(source.get("attested") is True for source in sources):
        return None
    txn_ids: list[Any] = []
    for source in sources:
        candidate = source.get("txn_ids")
        if isinstance(candidate, list) and candidate:
            txn_ids = candidate
            break
    if not txn_ids:
        return (
            "unverified_health_premium",
            "health.premiums_paid requires a ledger tie (tie.txn_ids) or attestation (tie.attested=true)",
        )
    if not all(isinstance(txn_id, str) and txn_id.strip() for txn_id in txn_ids):
        return "invalid_health_premium", "health.premiums_paid tie.txn_ids must be non-empty transaction id strings"
    if _table_exists(conn, "transactions"):
        marks = ", ".join("?" for _ in txn_ids)
        found = {
            str(row[0])
            for row in conn.execute(
                f"SELECT id FROM transactions WHERE id IN ({marks})",
                tuple(txn_ids),
            ).fetchall()
        }
        missing = sorted(set(txn_ids) - found)
        if missing:
            return (
                "invalid_health_premium",
                f"health.premiums_paid tie.txn_ids reference unknown transactions: {', '.join(missing)}",
            )
    return None


HOME_OFFICE_EXPENSES_KEY = "home_office.expenses"
# Form 8829 tier of each standard expense; this mapping is the shape of `home_office.expenses`.
HOME_OFFICE_EXPENSE_TIERS: dict[str, str] = {
    "mortgage_interest": "otherwise_deductible", "property_taxes": "otherwise_deductible",
    "casualty_losses": "otherwise_deductible", "depreciation": "depreciation",
    "rent": "operating", "utilities": "operating", "insurance": "operating",
    "repairs": "operating", "other": "operating",
}
HOME_OFFICE_EXPENSES_SHAPE = (
    'an object {"<expense>": {"direct_cents": <integer cents>, "indirect_cents": <integer cents>}, ...} '
    f"whose expense names are {', '.join(HOME_OFFICE_EXPENSE_TIERS)}; direct_cents is spent on the office alone, "
    "indirect_cents on the whole home (the office share is taken by area); {} records that there are none"
)


def home_office_expense_problems(value: Any) -> list[str]:
    """Every way a ``home_office.expenses`` value departs from its shape; empty when it is well formed."""
    if not isinstance(value, dict):
        return [f"{HOME_OFFICE_EXPENSES_KEY} must map expense names to direct_cents and indirect_cents"]
    return [
        f"{HOME_OFFICE_EXPENSES_KEY}.{name} must be a standard expense with nonnegative integer "
        "direct_cents and indirect_cents"
        for name, amounts in value.items()
        if (name not in HOME_OFFICE_EXPENSE_TIERS or not isinstance(amounts, dict)
            or any(type(amounts.get(key)) is not int or amounts[key] < 0 for key in ("direct_cents", "indirect_cents")))
    ]


def home_office_expenses_command(tax_year: int) -> str:
    return (f"finance_cli tax intake answer --year {tax_year} "
            f"--facts '[{{\"fact_key\":\"{HOME_OFFICE_EXPENSES_KEY}\",\"value\":<EXPENSES_JSON>}}]' "
            "--commit --reason <reason>")


def validate_fact_value(
    conn: sqlite3.Connection,
    tax_year: int,
    fact_key: str,
    value: Any,
    *,
    status: str = "asserted",
    evidence: Any = None,
) -> None:
    """Raise ValidationError when a fact would not be a valid, supportable write."""
    _validate_tax_year(tax_year)
    _validate_fact_key(fact_key)
    if status not in VALID_STATUSES:
        raise ValidationError(f"status must be one of {', '.join(VALID_STATUSES)}; got {status!r}")
    if fact_key == "discovery.patterns" and status not in _VALUELESS_STATUSES:
        from .tax_intake.issuer_patterns import validate_discovery_patterns

        validate_discovery_patterns(value)
    _dumps(value, field="value")
    if evidence is not None:
        _dumps(evidence, field="evidence")
    if value is None and status not in _VALUELESS_STATUSES:
        raise ValidationError(f"{fact_key} requires a value unless status is unknown or declined")
    if fact_key == PREMIUMS_FACT_KEY and status not in _VALUELESS_STATUSES:
        problem = premium_tie_problem(conn, value, evidence)
        if problem is not None:
            raise _premium_error(tax_year, problem[1], problem[0])
    if fact_key == HOME_OFFICE_EXPENSES_KEY and status not in _VALUELESS_STATUSES:
        if problems := home_office_expense_problems(value):
            command = home_office_expenses_command(tax_year)
            exc = ValidationError(f"{'; '.join(problems)}. The value is {HOME_OFFICE_EXPENSES_SHAPE}.",
                                  error_code="invalid_home_office_expenses", next_steps=[command])
            exc.next_command = command  # type: ignore[attr-defined]
            raise exc


# ---------------------------------------------------------------------------
# Write API
# ---------------------------------------------------------------------------


def _stored_row_dict(conn: sqlite3.Connection, row_id: str) -> dict[str, Any]:
    cur = conn.execute("SELECT * FROM tax_profile WHERE id = ?", (row_id,))
    row = cur.fetchone()
    if row is None:
        return {}
    try:
        return dict(row)
    except Exception:
        cols = [d[0] for d in cur.description or []]
        return dict(zip(cols, row))


def set_fact(
    conn: sqlite3.Connection,
    tax_year: int,
    fact_key: str,
    value: Any,
    *,
    status: str = "asserted",
    source: str = "user",
    evidence: Any = None,
    asked_at: str | None = None,
    answered_at: str | None = None,
    commit: bool = True,
    applied_rows: list[dict] | None = None,
) -> dict[str, Any]:
    """Write a fact, superseding any live row and keeping it as history.

    Supersede sequence (FK-safe and partial-unique-safe): mark the old live row
    non-live (``supersedes_id = id``), insert the new live row, then point the old
    row at its replacement.

    When ``applied_rows`` is a list, the recorded rows are appended in an
    order whose seq-DESC reversal is valid under deferred FKs: the old row's
    final ``supersedes_id`` change first, then the new row's INSERT. The
    self-mark intermediate step is not recorded.
    """
    validate_fact_value(conn, tax_year, fact_key, value, status=status, evidence=evidence)
    if source not in VALID_SOURCES:
        raise ValidationError(f"source must be one of {', '.join(VALID_SOURCES)}; got {source!r}")
    value_json = _dumps(value, field="value")
    evidence_json = _dumps(evidence, field="evidence") if evidence is not None else None
    new_id = f"tp_{uuid4().hex}"

    if not commit and not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT tax_profile_set_fact")
    try:
        old = conn.execute(
            """
            SELECT id
              FROM tax_profile
             WHERE tax_year = ?
               AND fact_key = ?
               AND supersedes_id IS NULL
            """,
            (tax_year, fact_key),
        ).fetchone()
        old_id = str(old["id"]) if old is not None else None
        if old_id is not None:
            conn.execute("UPDATE tax_profile SET supersedes_id = id WHERE id = ?", (old_id,))
        conn.execute(
            """
            INSERT INTO tax_profile (
                id, tax_year, fact_key, value_json, status, source,
                evidence_json, supersedes_id, asked_at, answered_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
            """,
            (new_id, tax_year, fact_key, value_json, status, source, evidence_json, asked_at, answered_at),
        )
        stored_new = _stored_row_dict(conn, new_id) if applied_rows is not None else None
        if old_id is not None:
            conn.execute("UPDATE tax_profile SET supersedes_id = ? WHERE id = ?", (new_id, old_id))
        if applied_rows is not None:
            if old_id is not None:
                applied_rows.append({"table": "tax_profile", "pk": old_id, "old": {"supersedes_id": None}, "new": {"supersedes_id": new_id}})
            applied_rows.append({"table": "tax_profile", "pk": new_id, "old": None, "new": stored_new})
        conn.execute("RELEASE SAVEPOINT tax_profile_set_fact")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT tax_profile_set_fact")
        conn.execute("RELEASE SAVEPOINT tax_profile_set_fact")
        raise
    if commit:
        conn.commit()
    fact = get_fact(conn, tax_year, fact_key)
    assert fact is not None
    return fact


# ---------------------------------------------------------------------------
# Legacy-key configuration adapters
# ---------------------------------------------------------------------------


def _usable(fact: dict[str, Any]) -> bool:
    return fact["status"] not in _VALUELESS_STATUSES


def reconcile_legacy_tax_config_facts(conn: sqlite3.Connection) -> None:
    """Reconcile live legacy facts before migration 098 retires ``tax_config``.

    Call after the migration 091 importer, which handles keys without live facts.
    Only legacy-sourced facts are superseded; changed values keep the importer's
    conversion semantics, and deleted keys become valueless ``unknown`` facts.
    History is retained and the caller owns the migration transaction.
    """
    if not _table_exists(conn, "tax_config"):
        return
    legacy_values = {
        (row["tax_year"], row["config_key"]): row["config_value"]
        for row in conn.execute(
            "SELECT tax_year, config_key, config_value FROM tax_config ORDER BY tax_year, config_key"
        ).fetchall()
    }
    rows = conn.execute(
        """
        SELECT *
          FROM tax_profile
         WHERE source = 'legacy_config'
           AND supersedes_id IS NULL
         ORDER BY tax_year, fact_key
        """
    ).fetchall()
    for row in rows:
        fact = _fact_from_row(row)
        legacy_key = fact_key_to_legacy_key(fact["fact_key"])
        if legacy_key is None:
            continue
        key = (fact["tax_year"], legacy_key)
        if key in legacy_values:
            value = legacy_value_to_fact_value(legacy_key, legacy_values[key])
            status = "needs_reconfirm"
            if _usable(fact) and fact["value"] == value:
                continue
        else:
            value = None
            status = "unknown"
            if fact["status"] == status and fact["value"] is None:
                continue
        set_fact(
            conn,
            fact["tax_year"],
            fact["fact_key"],
            value,
            status=status,
            source="legacy_config",
            evidence={"legacy_config_key": legacy_key},
            commit=False,
        )


def _derived_monthly_premium_cents(conn: sqlite3.Connection, fact: dict[str, Any] | None) -> str | None:
    if fact is None or not _usable(fact):
        return None
    if premium_tie_problem(conn, fact["value"], fact["evidence"]) is not None:
        return None
    annual_cents = int(fact["value"]["annual_cents"])
    return str((annual_cents + 6) // 12)


def get_tax_config(conn: sqlite3.Connection, tax_year: int) -> dict[str, str]:
    """Return a legacy-keyed configuration dict from live ``tax_profile`` facts only."""
    config: dict[str, str] = {}
    if not _table_exists(conn, "tax_profile"):
        return config
    premiums: dict[str, Any] | None = None
    for fact in list_facts(conn, tax_year):
        if fact["fact_key"] == PREMIUMS_FACT_KEY:
            premiums = fact
        legacy_key = fact_key_to_legacy_key(fact["fact_key"])
        if legacy_key is None:
            continue
        if _usable(fact):
            config[legacy_key] = fact_value_to_legacy_value(fact["value"])
        else:
            config.pop(legacy_key, None)
    if _MONTHLY_PREMIUM_LEGACY_KEY not in config:
        derived = _derived_monthly_premium_cents(conn, premiums)
        if derived is not None:
            config[_MONTHLY_PREMIUM_LEGACY_KEY] = derived
    return config


def set_legacy_tax_config_key(
    conn: sqlite3.Connection,
    tax_year: int,
    legacy_key: str,
    raw_value: str,
    *,
    source: str = "user",
    status: str = "asserted",
    evidence: Any = None,
    commit: bool = False,
) -> dict[str, Any]:
    """Write a legacy-keyed value to ``tax_profile`` only."""
    return set_fact(
        conn,
        tax_year,
        legacy_key_to_fact_key(legacy_key),
        legacy_value_to_fact_value(legacy_key, raw_value),
        status=status,
        source=source,
        evidence=evidence,
        commit=commit,
    )


# ---------------------------------------------------------------------------
# Self-prep gate
# ---------------------------------------------------------------------------

_PREP_ACK_TEXT_V1 = (
    "I acknowledge that I am preparing and filing my own tax return using CashNerd's worksheets and tools. "
    "CashNerd is not a tax preparer, does not provide tax advice, and does not sign or submit my return. "
    "I understand that every output is an informational estimate or worksheet, not a filed return or legal "
    "document, and that I am responsible for the accuracy and filing of my return."
)


def prep_ack_text() -> str:
    """Exact acknowledgement text the ``tax prep enable`` preview prints and the commit hashes."""
    return _PREP_ACK_TEXT_V1


def prep_enable_command(tax_year: int) -> str:
    """The enable step, runnable as printed once the user has read and accepted ``prep_ack_text``."""
    return (
        f"finance_cli tax prep enable --year {tax_year} --ack-version {ACK_VERSION_V1} --commit "
        "--reason 'user read and accepts the self-prep acknowledgement'"
    )


def prep_mode_enabled(conn: sqlite3.Connection, tax_year: int) -> bool:
    fact = get_fact(conn, tax_year, PREP_MODE_FACT_KEY)
    if fact is None or not _usable(fact) or fact["value"] != PREP_MODE_SELF_PREP:
        return False
    ack_fact = get_fact(conn, tax_year, PREP_ACK_FACT_KEY)
    if ack_fact is None or not _usable(ack_fact):
        return False
    ack = ack_fact["value"]
    if not isinstance(ack, dict):
        return False
    return bool(
        ack.get("version") == ACK_VERSION_V1
        and ack.get("acknowledged_at")
        and ack.get("statement_sha256")
    )


def require_prep_mode(conn: sqlite3.Connection, tax_year: int) -> None:
    """Raise ``prep_mode_required`` unless self-prep mode is enabled for ``tax_year``."""
    if prep_mode_enabled(conn, tax_year):
        return
    enable = prep_enable_command(tax_year)
    exc = ValidationError(
        f"tax prep mode is not enabled for {tax_year}; acknowledge self-prep before using prep tools",
        error_code="prep_mode_required",
        next_steps=[enable, f"finance_cli tax prep status --year {tax_year}"],
        context={"tax_year": tax_year},
    )
    exc.next_command = enable  # type: ignore[attr-defined]
    raise exc


# ---------------------------------------------------------------------------
# Estimate readiness
# ---------------------------------------------------------------------------


def _blocker(code: str, fact_key: str, message: str, next_command: str) -> dict[str, Any]:
    return {"code": code, "fact_key": fact_key, "message": message, "next_command": next_command}


def validate_for_estimate(conn: sqlite3.Connection, tax_year: int) -> list[dict[str, Any]]:
    """Return blockers that make a tax estimate from this year's profile unsupportable."""
    blockers: list[dict[str, Any]] = []

    premiums = get_fact(conn, tax_year, PREMIUMS_FACT_KEY)
    if premiums is not None and _usable(premiums):
        problem = premium_tie_problem(conn, premiums["value"], premiums["evidence"])
        if problem is not None:
            blockers.append(
                _blocker(
                    problem[0],
                    PREMIUMS_FACT_KEY,
                    problem[1],
                    _premium_intake_command(tax_year),
                )
            )
    return blockers
