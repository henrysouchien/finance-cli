"""Rulings store engine: deterministic matching, precedence, and ledger apply.

Rulings are replicated DB rows (migration 081). Percentages are integer basis
points (0..10000). Ledger-treatment rulings materialize through
``ledger_guard`` so every write is previewable, hash-guarded, and undoable;
``filing_adjustment`` rulings never touch ledger rows and are read through
:func:`list_filing_adjustments`.
"""

from __future__ import annotations

import difflib
import hashlib
import json
import re
import shlex
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from .exceptions import NotFoundError, ValidationError
from .ledger_guard import (
    STALE_PLAN,
    LedgerPlan,
    LedgerRowChange,
    apply_rows,
    canonical_mutation_envelope,
    commit_plan,
    count_key,
    preview_plan,
    reject_placeholder,
    write_counts,
)

__all__ = [
    "ValidationError",
    "split_cents",
    "compute_vendors_ack_hash",
    "validate_ruling",
    "create_ruling",
    "confirm_ruling",
    "confirm_all_proposed_rulings",
    "retire_ruling",
    "get_ruling",
    "list_rulings",
    "match_rulings_for_year",
    "preview_rulings",
    "apply_rulings",
    "RulesOnImport",
    "merge_rule_effects",
    "rule_effects_in_words",
    "list_filing_adjustments",
    "propose_rulings_from_intake",
    "propose_rulings_from_uncategorized",
    "export_rulings",
    "import_rulings",
    "explain_ruling_for_txn",
]

_MATCH_SCOPES = ("vendor", "account", "category", "txn_ids")
_SCOPE_RANK = {"txn_ids": 0, "vendor": 1, "account": 2, "category": 3}
_STATUSES = ("proposed", "active", "retired")
_TREATMENTS = ("ledger", "filing_adjustment")
_SOURCES = ("user", "agent", "migrated_yaml")
_USE_TYPES = ("Business", "Personal")


# ---------------------------------------------------------------------------
# Integer allocation
# ---------------------------------------------------------------------------

def split_cents(amount_cents: int, business_pct_bp: int) -> tuple[int, int]:
    """Split ``amount_cents`` by basis points, half away from zero.

    The business share is rounded on the absolute value and re-signed; the
    personal share is the remainder, so the two always sum to the parent.
    """
    amount = int(amount_cents)
    bp = int(business_pct_bp)
    if isinstance(business_pct_bp, bool) or bp < 0 or bp > 10000:
        raise ValidationError(f"business_pct_bp must be between 0 and 10000; got {business_pct_bp!r}")
    business_abs = (abs(amount) * bp + 5000) // 10000
    business = business_abs if amount >= 0 else -business_abs
    return business, amount - business


def ruling_shares(ruling: Mapping[str, Any], amount_cents: int) -> tuple[int, int]:
    """The business and personal shares a split ruling gives one payment, signed like the payment: the exact business
    amount when the ruling carries one (``business_cents``), else its percentage (:func:`split_cents`)."""
    amount = int(amount_cents)
    cents = ruling.get("business_cents")
    if cents is not None:
        business = abs(int(cents)) if amount >= 0 else -abs(int(cents))
        return business, amount - business
    return split_cents(amount, int(ruling["business_pct_bp"]))


def _share_bp(ruling: Mapping[str, Any], amount_cents: int) -> int:
    """The business share as basis points (the split halves' ``split_pct``): the ruling's percentage, or the exact
    amount's share of this payment."""
    if ruling.get("business_cents") is not None:
        amount = abs(int(amount_cents))
        return (abs(int(ruling["business_cents"])) * 10000 + amount // 2) // amount if amount else 0
    return int(ruling["business_pct_bp"])


def compute_vendors_ack_hash(vendors: Iterable[str]) -> str:
    """Hash the distinct vendor (description) list for ``--ack-vendors``."""
    distinct = sorted({str(v).strip() for v in vendors if str(v or "").strip()})
    return "sha256:" + hashlib.sha256("\n".join(distinct).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Row helpers
# ---------------------------------------------------------------------------

def _fetchall(conn: Any, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    cur = conn.execute(sql, params)
    cols = [d[0] for d in (cur.description or [])]
    out: list[dict[str, Any]] = []
    for row in cur.fetchall():
        if isinstance(row, Mapping):
            out.append(dict(row))
        else:
            out.append(dict(zip(cols, row)))
    return out


def _fetchone(conn: Any, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    rows = _fetchall(conn, sql, params)
    return rows[0] if rows else None


def _table_exists(conn: Any, table: str) -> bool:
    try:
        return _fetchone(conn, "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)) is not None
    except Exception:
        return False


def _parse_json(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return default
        try:
            return json.loads(text)
        except Exception:
            return default
    return default


def _dump_json(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True)


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _det_id(*parts: Any) -> str:
    return hashlib.sha256(":".join(str(p) for p in parts).encode("utf-8")).hexdigest()[:32]


# ---------------------------------------------------------------------------
# Ruling normalisation / validation
# ---------------------------------------------------------------------------

_RULING_FIELDS = (
    "id", "label", "status", "match_scope", "match_spec", "category_id",
    "personal_category_id", "use_type", "business_pct_bp", "business_cents", "treatment",
    "schedule_c_line", "effective_from", "effective_to", "source", "evidence",
    "intake_fact_key", "priority", "created_batch", "confirmed_at",
)


def _normalize_ruling(data: Mapping[str, Any]) -> dict[str, Any]:
    ruling: dict[str, Any] = {}
    for field in _RULING_FIELDS:
        if field in data:
            ruling[field] = data[field]
    # Aliases callers (CLI/L4) commonly use.
    if "ruling_id" in data and "id" not in ruling:
        ruling["id"] = data["ruling_id"]
    if ruling.get("match_spec") is None:
        ruling["match_spec"] = {}
    if isinstance(ruling.get("match_spec"), str):
        ruling["match_spec"] = _parse_json(ruling["match_spec"], {})
    if isinstance(ruling.get("evidence"), str):
        parsed = _parse_json(ruling["evidence"], None)
        ruling["evidence"] = parsed if parsed is not None else ruling["evidence"]
    if ruling.get("business_pct_bp") is not None:
        try:
            ruling["business_pct_bp"] = int(ruling["business_pct_bp"])
        except Exception:
            raise ValidationError(f"business_pct_bp must be an integer; got {ruling['business_pct_bp']!r}")
    if ruling.get("business_cents") is not None:
        try:
            ruling["business_cents"] = int(ruling["business_cents"])
        except Exception:
            raise ValidationError(f"business_cents must be an integer; got {ruling['business_cents']!r}")
    if ruling.get("priority") is None:
        ruling["priority"] = 0
    return ruling


def _validate_business_cents(conn: Any, r: Mapping[str, Any], spec: Mapping[str, Any]) -> None:
    """An exact business amount belongs to one payment: a ``txn_ids`` ruling naming exactly one transaction, a
    ledger split, never with a percentage, and strictly inside that payment's amount."""
    cents = r.get("business_cents")
    if cents is None:
        return
    ids = [str(x) for x in spec.get("txn_ids") or []] if isinstance(spec, Mapping) else []
    if r.get("business_pct_bp") is not None:
        raise ValidationError("a ruling has a business percentage or an exact business amount, not both",
                              error_code="business_share_conflict")
    if r.get("match_scope") != "txn_ids" or len(ids) != 1:
        raise ValidationError(
            "an exact business amount (--business-amount-cents) applies to one payment: scope the ruling to that "
            "transaction (--match-scope txn_ids --txn-ids <id>); for a share of many payments use --business-pct",
            error_code="business_amount_needs_one_transaction")
    if str(r.get("treatment") or "ledger") != "ledger":
        raise ValidationError("an exact business amount splits the transaction in the ledger (treatment ledger)",
                              error_code="business_amount_needs_ledger_treatment")
    if int(cents) <= 0:
        raise ValidationError("business_cents must be a positive number of cents", error_code="invalid_business_amount")
    if conn is not None and _table_exists(conn, "transactions"):
        txn = _fetchone(conn, "SELECT amount_cents FROM transactions WHERE id = ?", (ids[0],))
        if txn is None:
            raise NotFoundError(f"Transaction {ids[0]} not found")
        amount = abs(int(txn["amount_cents"] or 0))
        if not int(cents) < amount:
            raise ValidationError(
                f"the business amount ${int(cents) / 100:,.2f} must be less than the payment's ${amount / 100:,.2f} "
                "(the whole payment is --use-type Business)",
                error_code="business_amount_out_of_range")


def _category_name(conn: Any, category_id: Any) -> str | None:
    if conn is None or not category_id:
        return None
    row = _fetchone(conn, "SELECT name FROM categories WHERE id = ?", (str(category_id),))
    return str(row["name"]) if row and row.get("name") is not None else None


def _matched_vendors_for_ruling(conn: Any, ruling: Mapping[str, Any], year: int | None) -> list[str]:
    txns = _candidate_txns(conn, year)
    return sorted({str(t["description"]) for t in txns if _ruling_matches_txn(ruling, t, conn)})


def validate_ruling(
    conn: Any = None,
    ruling: Mapping[str, Any] | None = None,
    *,
    year: int | None = None,
    tax_year: int | None = None,
    ack_vendors: str | None = None,
    ack: str | None = None,
    vendors: Iterable[str] | None = None,
    **fields: Any,
) -> dict[str, Any]:
    """Validate a ruling dict; raises :class:`ValidationError` on problems.

    Accepts ``validate_ruling(conn, ruling_dict, ...)``,
    ``validate_ruling(ruling_dict, ...)`` or keyword fields.
    """
    # Positional ruling dict passed as first arg.
    if isinstance(conn, Mapping) and ruling is None:
        ruling = conn  # type: ignore[assignment]
        conn = None
    data: dict[str, Any] = dict(ruling or {})
    data.update(fields)
    if ack_vendors is None and ack is not None:
        ack_vendors = ack
    if "ack_vendors" in data and ack_vendors is None:
        ack_vendors = data.pop("ack_vendors")
    else:
        data.pop("ack_vendors", None)
    r = _normalize_ruling(data)

    label = str(r.get("label") or "").strip()
    if not label:
        raise ValidationError("label is required for a ruling")
    scope = r.get("match_scope")
    if scope not in _MATCH_SCOPES:
        raise ValidationError(f"match_scope must be one of {', '.join(_MATCH_SCOPES)}; got {scope!r}")
    source = r.get("source") or "agent"
    if source not in _SOURCES:
        raise ValidationError(f"source must be one of {', '.join(_SOURCES)}; got {source!r}")
    r["source"] = source
    status = r.get("status")
    if status is not None and status not in _STATUSES:
        raise ValidationError(f"status must be one of {', '.join(_STATUSES)}; got {status!r}")
    if source in ("agent", "migrated_yaml") and status == "active":
        raise ValidationError(
            "agent/migrated_yaml rulings cannot be created with status='active'; confirm via rulings confirm"
        )
    treatment = r.get("treatment") or "ledger"
    if treatment not in _TREATMENTS:
        raise ValidationError(f"treatment must be one of {', '.join(_TREATMENTS)}; got {treatment!r}")
    r["treatment"] = treatment
    if r.get("use_type") is not None and r["use_type"] not in _USE_TYPES:
        raise ValidationError(f"use_type must be Business or Personal; got {r['use_type']!r}")
    bp = r.get("business_pct_bp")
    if bp is not None and (bp < 0 or bp > 10000):
        raise ValidationError(f"business_pct_bp must be between 0 and 10000; got {bp!r}")
    spec = r.get("match_spec") or {}
    if not isinstance(spec, Mapping):
        raise ValidationError("match_spec must be a mapping / JSON object")
    _validate_business_cents(conn, r, spec)

    # A ruling's categories are categories the ledger has. A name that matches none would be planned as itself and the
    # write refused on the category reference only after the user approved the card.
    if conn is not None and _table_exists(conn, "categories"):
        for field_name in ("category_id", "personal_category_id"):
            value = r.get(field_name)
            if value is not None and _fetchone(conn, "SELECT 1 FROM categories WHERE id = ?", (str(value),)) is None:
                names = [str(row["name"]) for row in _fetchall(conn, "SELECT name FROM categories ORDER BY name")]
                close = difflib.get_close_matches(str(value), names, n=3, cutoff=0.3)
                raise NotFoundError(
                    f"Category {str(value)!r} not found; use an existing category"
                    + (f": pick one of {', '.join(repr(name) for name in close)}" if close else "")
                    + " or ask which categories exist",
                    next_steps=[
                        "List the categories with `finance_cli cat list` (MCP tools: cat_list), "
                        "then preview the rule again with one of them.",
                    ],
                )

    # Evidence: user-sourced rulings require a captured statement.
    if source == "user":
        evidence = r.get("evidence")
        parsed = _parse_json(evidence, None) if isinstance(evidence, str) else evidence
        if not isinstance(parsed, Mapping) or not parsed:
            raise ValidationError(
                "evidence is required for source='user' rulings: JSON with quote, origin, captured_at"
            )
        missing = [k for k in ("quote", "origin", "captured_at") if not str(parsed.get(k) or "").strip()]
        if missing:
            raise ValidationError(
                f"evidence for source='user' rulings is missing {', '.join(missing)}: "
                "JSON with quote, origin, captured_at is required"
            )
        reject_placeholder(parsed.get("quote"), flag="--evidence quote")

    # Category-scoped percent rulings need the vendor acknowledgement.
    if scope == "category" and bp is not None and 0 < int(bp) < 10000:
        expected: str | None = None
        if vendors is not None:
            expected = compute_vendors_ack_hash(vendors)
        elif conn is not None:
            resolved_year = tax_year or year
            matched = _matched_vendors_for_ruling(conn, r, int(resolved_year) if resolved_year else None)
            expected = compute_vendors_ack_hash(matched)
        if expected is None:
            raise ValidationError(
                "category-scoped percent ruling requires --ack-vendors <hash> "
                "of the preview's distinct-vendor list"
            )
        if not ack_vendors or str(ack_vendors) != expected:
            raise ValidationError(
                "category-scoped percent ruling requires --ack-vendors "
                f"{expected} (hash of the preview's distinct-vendor list); "
                f"got {ack_vendors!r}"
            )

    # Schedule C line is a declared expectation against schedule_c_map. A row's line is its category's map line, so
    # the categories checked are the ruling's own, or for a ledger ruling that keeps each row's category, the
    # categories of the rows it matches (a filing adjustment carries its own line).
    schedule_line = r.get("schedule_c_line")
    if schedule_line and conn is not None:
        resolved_year = tax_year or year
        if resolved_year is None and r.get("effective_from"):
            try:
                resolved_year = int(str(r["effective_from"])[:4])
            except Exception:
                resolved_year = None
        if r.get("category_id"):
            category_ids: set[str | None] = {str(r["category_id"])}
        elif str(r.get("treatment") or "ledger") == "ledger":
            category_ids = {
                str(t["category_id"]) if t.get("category_id") else None
                for t in _candidate_txns(conn, resolved_year) if _ruling_matches_txn(r, t, conn)
            }
        else:
            category_ids = set()
        for category_id in sorted(category_ids, key=lambda value: value or ""):
            _check_schedule_c_line(conn, str(schedule_line), category_id, resolved_year)
    return r


def _check_schedule_c_line(conn: Any, schedule_line: str, category_id: str | None, year: int | None) -> None:
    """Raise unless ``category_id``'s Schedule C map row (for ``year``) puts its rows on ``schedule_line``."""
    in_year = f" in tax year {year}" if year is not None else ""
    year_flag = f" --year {int(year)}" if year is not None else ""
    if category_id is None:
        raise ValidationError(
            f"schedule_c_line {schedule_line!r} cannot hold: rows this ruling matches have no category, and a row "
            "reaches a Schedule C line only through its category's map row; give the ruling --category",
            error_code="schedule_c_line_mismatch",
            next_steps=["finance_cli rulings add --help"],
        )
    name = _category_name(conn, category_id) or category_id
    rows: list[dict[str, Any]] = []
    if _table_exists(conn, "schedule_c_map"):
        sql = "SELECT schedule_c_line, line_number FROM schedule_c_map WHERE category_id=?"
        params: tuple[Any, ...] = (category_id,)
        if year is not None:
            sql += " AND tax_year=?"
            params += (int(year),)
        rows = _fetchall(conn, sql, params)
    line_arg = shlex.quote(schedule_line) if re.fullmatch(r"\d+[a-z]?", schedule_line) else "'<line>'"
    map_line = f"finance_cli tax map set-line{year_flag} --category {shlex.quote(name)} --line {line_arg}"
    if rows:
        allowed = {str(x["schedule_c_line"]) for x in rows} | {str(x["line_number"]) for x in rows}
        if schedule_line not in allowed:
            raise ValidationError(
                f"schedule_c_line {schedule_line!r} does not match schedule_c_map for category {name!r}{in_year}: "
                f"expected one of {sorted(allowed)}",
                error_code="schedule_c_line_mismatch",
                next_steps=[map_line],
            )
    elif year is not None:
        raise ValidationError(
            f"schedule_c_line {schedule_line!r} cannot hold: category {name!r} has no Schedule C map row{in_year}",
            error_code="schedule_c_line_mismatch",
            next_steps=[map_line],
        )


def _default_status(source: str, explicit: Any) -> str:
    if explicit:
        return str(explicit)
    return "active" if source == "user" else "proposed"


def _finish(
    conn: Any,
    plan: LedgerPlan,
    *,
    commit: bool,
    expect_plan: str | None,
    actor: str,
    surface: str,
    next_command: str | None,
    extra: dict[str, Any] | None,
) -> dict[str, Any]:
    if not commit:
        return preview_plan(plan, next_command=next_command, extra=extra)
    if not plan.rows:
        if expect_plan is not None and expect_plan != plan.hash:
            raise ValidationError(STALE_PLAN)
        return canonical_mutation_envelope(
            dry_run=False, would_change=0, plan_hash=plan.hash, batch_id=None,
            backup_path=None, next_command=None, extra=extra,
        )
    return commit_plan(conn, plan, expect_plan=expect_plan, actor=actor, surface=surface, extra=extra)


# ---------------------------------------------------------------------------
# Create / confirm / retire
# ---------------------------------------------------------------------------

def _ruling_id(ruling: Mapping[str, Any]) -> str:
    return str(ruling.get("id") or "") or _det_id(
        "ruling", ruling.get("label"), ruling.get("match_scope"),
        json.dumps(ruling.get("match_spec") or {}, sort_keys=True, default=str),
        ruling.get("category_id"), ruling.get("business_pct_bp"), ruling.get("source") or "agent",
        ruling.get("effective_from"),
        *((ruling["business_cents"],) if ruling.get("business_cents") is not None else ()),
    )


# What a ruling matches and what it does. Two rulings equal on these are the same rule, whatever their label, author
# or stored id: proposing a rule again (reworded, or once by the agent and once from the user's words) finds the one
# already stored.
_RULE_FIELDS = (
    "match_scope", "category_id", "personal_category_id", "business_pct_bp", "business_cents", "use_type", "treatment",
    "effective_from",
)


def _stored_equal_ruling(conn: Any, row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The live stored ruling that is the same rule as `row`."""
    if not _table_exists(conn, "rulings"):
        return None
    spec = _parse_json(row.get("match_spec"), {})
    candidates = _fetchall(
        conn,
        "SELECT * FROM rulings WHERE match_scope = ? AND status != 'retired' ORDER BY created_at, id",
        (row.get("match_scope"),),
    )
    for candidate in candidates:
        if all(candidate.get(k) == row.get(k) for k in _RULE_FIELDS) and _parse_json(
            candidate.get("match_spec"), {}
        ) == spec:
            return candidate
    return None


def create_ruling(
    conn: Any,
    ruling: Mapping[str, Any] | None = None,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    year: int | None = None,
    tax_year: int | None = None,
    ack_vendors: str | None = None,
    vendors: Iterable[str] | None = None,
    **fields: Any,
) -> dict[str, Any]:
    data: dict[str, Any] = dict(ruling or {})
    data.update(fields)
    if ack_vendors is None and data.get("ack_vendors") is not None:
        ack_vendors = data.get("ack_vendors")
    validated = validate_ruling(
        conn, data, year=year, tax_year=tax_year, ack_vendors=ack_vendors, vendors=vendors
    )
    source = str(validated.get("source") or "agent")
    status = _default_status(source, validated.get("status"))
    ruling_id = _ruling_id(validated)
    row: dict[str, Any] = {
        "id": ruling_id,
        "label": str(validated["label"]),
        "status": status,
        "match_scope": str(validated["match_scope"]),
        "match_spec": _dump_json(validated.get("match_spec") or {}),
        "category_id": validated.get("category_id"),
        "personal_category_id": validated.get("personal_category_id"),
        "use_type": validated.get("use_type"),
        "business_pct_bp": validated.get("business_pct_bp"),
        "business_cents": validated.get("business_cents"),
        "treatment": str(validated.get("treatment") or "ledger"),
        "schedule_c_line": validated.get("schedule_c_line"),
        "effective_from": validated.get("effective_from"),
        "effective_to": validated.get("effective_to"),
        "source": source,
        "evidence": _dump_json(validated.get("evidence")),
        "intake_fact_key": validated.get("intake_fact_key"),
        "priority": int(validated.get("priority") or 0),
        "created_batch": validated.get("created_batch"),
        # Never put volatile _now() in the plan row: plan_hash must survive
        # a preview -> commit round trip. confirmed_at is stamped post-commit.
        "confirmed_at": validated.get("confirmed_at"),
    }
    effective_reason = reason or f"create ruling {row['label']}"
    # Creating a rule that is already stored keeps the stored ruling, its id and its applications. Only a user's
    # statement over a proposal changes it: the statement confirms the proposal and becomes its author and evidence.
    # The confirmation stamp and creating batch stay the stored row's.
    existing = (
        _fetchone(conn, "SELECT * FROM rulings WHERE id = ?", (ruling_id,)) if _table_exists(conn, "rulings") else None
    ) or _stored_equal_ruling(conn, row)
    if existing is None:
        changes = [LedgerRowChange(table_name="rulings", row_pk=ruling_id, old=None, new=row)]
    else:
        ruling_id = str(existing["id"])
        confirms = status == "active" and existing.get("status") == "proposed"
        changed = ["status", "source", "evidence"] if confirms else []
        for k in row:
            if k not in changed:
                row[k] = existing.get(k)
        status = str(row["status"])
        changes = (
            [LedgerRowChange(table_name="rulings", row_pk=ruling_id,
                             old={k: existing.get(k) for k in changed}, new={k: row[k] for k in changed})]
            if changed else []
        )
    plan = LedgerPlan(
        op="rulings.create",
        selector={"ruling_id": ruling_id, "label": row["label"]},
        reason=effective_reason,
        rows=changes,
    )
    public = dict(row)
    public["match_spec"] = validated.get("match_spec") or {}
    public["evidence"] = _parse_json(row["evidence"], None)
    public["ruling_id"] = ruling_id
    # The step that actually comes next: a preview's is saving this same ruling; a saved proposal's is the user's
    # confirm; a saved active ruling's is previewing what applying it changes.
    if not commit and changes:
        next_command = _save_command(validated, row, year=year or tax_year, ack_vendors=ack_vendors, plan_hash=plan.hash)
    elif status == "proposed":
        next_command = f"finance_cli rulings confirm {ruling_id}"
    else:
        ruling_year = year or tax_year or (str(row["effective_from"])[:4] if row.get("effective_from") else "<year>")
        next_command = f"finance_cli rulings preview --year {ruling_year}"
    result = _finish(
        conn, plan, commit=commit, expect_plan=expect_plan, actor=actor, surface=surface,
        next_command=None, extra={"ruling": public, "ruling_id": ruling_id, "id": ruling_id, "status": status},
    )
    result["next"] = next_command
    if commit and status == "active":
        _stamp_confirmed_at(conn, [ruling_id])
        stamped = _fetchone(conn, "SELECT confirmed_at FROM rulings WHERE id=?", (ruling_id,))
        if stamped and isinstance(result.get("ruling"), dict):
            result["ruling"]["confirmed_at"] = stamped.get("confirmed_at")
    return result


def _save_command(validated: Mapping[str, Any], row: Mapping[str, Any], *, year: Any, ack_vendors: Any,
                  plan_hash: str) -> str:
    """`rulings add` that saves exactly the previewed ruling (same plan hash)."""
    tokens = ["finance_cli", "rulings", "add", "--label", str(row["label"]), "--match-scope", str(row["match_scope"]),
              "--match-spec", json.dumps(validated.get("match_spec") or {}, sort_keys=True)]
    for flag, key in (("--category-id", "category_id"), ("--personal-category-id", "personal_category_id"),
                      ("--use-type", "use_type"), ("--business-pct-bp", "business_pct_bp"),
                      ("--business-amount-cents", "business_cents"),
                      ("--treatment", "treatment"), ("--schedule-c-line", "schedule_c_line"),
                      ("--effective-from", "effective_from"), ("--effective-to", "effective_to"),
                      ("--source", "source"), ("--intake-fact-key", "intake_fact_key"), ("--status", "status")):
        if row.get(key) is not None:
            tokens.extend([flag, str(row[key])])
    if row.get("evidence") is not None:
        tokens.extend(["--evidence", str(row["evidence"])])
    if row.get("priority"):
        tokens.extend(["--priority", str(row["priority"])])
    if year is not None:
        tokens.extend(["--year", str(year)])
    if ack_vendors is not None:
        tokens.extend(["--ack-vendors", str(ack_vendors)])
    return shlex.join(tokens) + f' --commit --reason "<why>" --expect-plan {plan_hash}'


def _stamp_confirmed_at(conn: Any, ruling_ids: list[str]) -> None:
    """Stamp confirmation metadata without adding a volatile plan input."""
    for rid in ruling_ids:
        conn.execute(
            "UPDATE rulings SET confirmed_at = datetime('now') WHERE id = ? AND confirmed_at IS NULL",
            (str(rid),),
        )
    if ruling_ids:
        conn.commit()


def _matched_in_words(ruling: Mapping[str, Any], spec: Mapping[str, Any]) -> str:
    """What a ruling matches, from every field of its match spec (pattern, direction, accounts, ids, category)."""
    sign = str(spec.get("amount_sign") or "any").lower()
    noun = {"credit": "deposits", "debit": "payments out"}.get(sign, "payments")
    scope = ruling.get("match_scope")
    quoted = lambda value: f"\u201c{value}\u201d"  # noqa: E731
    if scope == "txn_ids":
        ids = [str(x) for x in spec.get("txn_ids") or []]
        return f"the {len(ids)} selected transaction{'s' if len(ids) != 1 else ''}"
    if scope == "account":
        accounts = [str(x) for x in spec.get("account_ids") or []]
        return f"{noun} in account{'s' if len(accounts) != 1 else ''} {', '.join(accounts)}"
    if scope == "category":
        return f"{noun} categorized {quoted(spec.get('category') or ruling.get('category_id'))}"
    contains = spec.get("description_contains") or []
    if isinstance(contains, str):
        contains = [contains]
    parts = []
    if contains:
        parts.append("containing " + " or ".join(quoted(c) for c in contains))
    if spec.get("description_regex"):
        parts.append(f"whose description matches the pattern {quoted(spec['description_regex'])}")
    if spec.get("account_ids"):
        parts.append("in account " + ", ".join(str(x) for x in spec["account_ids"]))
    if not parts:
        return f"{noun} matched by {quoted(ruling.get('label'))}"
    return f"{noun} " + " and ".join(parts)


def ruling_in_words(ruling: Mapping[str, Any]) -> str:
    """The rule as the user reads it on the card and in the result: what it matches and what it does."""
    spec = ruling.get("match_spec") or {}
    if isinstance(spec, str):
        spec = _parse_json(spec, {})
    matched = _matched_in_words(ruling, spec if isinstance(spec, Mapping) else {})
    bp = ruling.get("business_pct_bp")
    if ruling.get("business_cents") is not None:
        return f"Count ${int(ruling['business_cents']) / 100:,.2f} of {matched} as business, the rest personal"
    if bp is not None:
        return f"Count {matched} as {int(bp) / 100:g}% business"
    if ruling.get("use_type"):
        return f"Count {matched} as {str(ruling['use_type']).lower()}"
    return f"Categorize {matched} by the rule \u201c{ruling.get('label')}\u201d"


def ruling_for_taxes(conn: Any, ruling: Mapping[str, Any]) -> str | None:
    """What the rule means, as the card shows it and the result repeats: a rule sets only how much of a payment is a
    business expense for taxes (and its category). No part leaves spending: the Spending page counts every part of a
    split. None for a rule that sets only a category."""
    outcome = _effective_outcome(ruling)

    def _in(category_id: Any) -> str:
        name = _category_name(conn, category_id)
        return f" ({name})" if name else ""

    if outcome["kind"] == "split" and outcome.get("business_cents") is not None:
        return (
            f"For taxes, ${int(outcome['business_cents']) / 100:,.2f} of the payment is a business expense"
            f"{_in(outcome.get('category_id'))} and the rest is personal{_in(outcome.get('personal_category_id'))}. "
            "Both parts still count in spending."
        )
    if outcome["kind"] == "split":
        business = int(outcome["business_pct_bp"]) / 100
        return (
            f"For taxes, {business:g}% of each payment is a business expense{_in(outcome.get('category_id'))} and "
            f"{100 - business:g}% is personal{_in(outcome.get('personal_category_id'))}. Both parts still count in "
            "spending."
        )
    if outcome["use_type"] == "Business":
        return (
            f"For taxes, each payment is a business expense{_in(outcome.get('category_id'))}. It still counts in "
            "spending."
        )
    if outcome["use_type"] == "Personal":
        return "For taxes, each payment is personal, not a business expense."
    return None


# What an active ruling does to transactions that arrive later. Every insert path (a CSV or statement import, a bank
# or Stripe sync, a manual add) applies the active rules to the rows it adds (`RulesOnImport`), in the insert's own
# ledger batch, and its preview shows it. The words are the ones the model repeats to the user, so they name no tool
# or result field.
_LATER_ROWS = (
    "Once a rule is on, it is applied to matching transactions as they are imported, synced from a bank or added by "
    "hand: the import's preview shows what it will do, and undoing that import undoes it too. A transaction that two "
    "of the user's rules disagree on is saved unchanged, and the import says so. Say this in plain words, without "
    "tool or field names."
)


def adopt_ruling(
    conn: Any,
    ruling: Mapping[str, Any],
    *,
    approval: Mapping[str, Any] | None,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "mcp",
    year: int | None = None,
    ack_vendors: str | None = None,
) -> dict[str, Any]:
    """Add a ruling; when a person approved this call on an approval surface, confirm and apply it too.

    Only the user activates a ruling (TAXPREP-RULING-ACTIVATION, docs/reference/decisions-index.md), and "the human's
    vote is an ApprovalPark ask on the existing web /tool-approval or Telegram surface" (docs/planning/TAXPREP_E2E/
    01-ledger-classification.md, Safety). `approval` is that vote as the approval surface reported it
    (`approval_context.current_approval()`: surface, when, who); the tool never assumes it. With it, the committed
    call is the user's confirmation: the ruling becomes active with the approval as its evidence and is applied to
    every year with matching transactions. Without it (stdio or remote MCP, CLI, any in-process caller) the call adds
    the ruling as `create_ruling` always has (an agent proposal, or a user statement with its evidence) and changes
    no transaction. The result says exactly what took effect.
    """
    words = ruling_in_words(ruling)
    for_taxes = ruling_for_taxes(conn, ruling)
    if commit and expect_plan is not None:
        # The card the user approved is this call's preview: its plan covers the rule and the transactions it said
        # would change now. A ledger that changed while the card waited saves nothing.
        shown = adopt_ruling(
            conn, ruling, approval=approval, commit=False, reason=reason, actor=actor, surface=surface, year=year,
            ack_vendors=ack_vendors,
        )
        if shown["plan_hash"] != expect_plan:
            raise ValidationError(
                f"Not saved: the ledger changed while the approval card waited (the rule now matches "
                f"{shown['matching_transactions']} transaction(s)); nothing changed. Offer the card again so the "
                "user approves what it would do now."
            )
        expect_plan = shown["rule_plan_hash"]
    created = create_ruling(
        conn, ruling, commit=commit, reason=reason or words, expect_plan=expect_plan, actor=actor,
        surface=surface, year=year, ack_vendors=ack_vendors,
    )
    ruling_id = str(created["ruling_id"])
    matched = [txn for txn in _candidate_txns(conn, None) if _ruling_matches_txn(created["ruling"], txn, conn)]
    years = sorted({str(txn.get("date") or "")[:4] for txn in matched if txn.get("date")})
    result = {**created, "rule": words, "matching_transactions": len(matched), "years": years, "took_effect": False}
    if not commit:
        result["rule_plan_hash"] = created["plan_hash"]
        result["plan_hash"] = "sha256:" + hashlib.sha256(
            json.dumps([created["plan_hash"], sorted((str(t["id"]), int(t["amount_cents"])) for t in matched)])
            .encode("utf-8")
        ).hexdigest()
        # A preview names no ruling id: nothing is stored yet, and the next step is this same call committed (one card),
        # not a confirm by id.
        for key in ("ruling_id", "id"):
            result.pop(key, None)
        result["ruling"] = {k: v for k, v in result["ruling"].items() if k not in ("id", "ruling_id")}
        result["next"] = "rulings_add with the same arguments and commit=true; the user approves it on the card"
        result.update(write_counts(saved=False, transactions_changed=len(matched)))
        result["effect"] = (
            f"Nothing has changed yet. When the user approves this on the chat card, the rule turns on and applies "
            f"to the {len(matched)} matching transaction(s) already here; without that approval it changes no "
            f"transaction.{f' {for_taxes}' if for_taxes else ''} {_LATER_ROWS}"
        )
        # The chat shows this preview as the approval card (`approval_preview` on `rulings_add`): the card is offered
        # only for a rule this preview could plan, so an unknown category or a missing acknowledgement comes back to
        # the model as the preview's error before the user is asked.
        n = len(matched)
        result["approval_card"] = {
            "changes_now": (
                f"{n} transaction{'s' if n != 1 else ''} already in your ledger" if n
                else "No transaction in your ledger yet"
            ),
        }
        if for_taxes:
            result["approval_card"]["for_taxes"] = for_taxes
        return result
    if approval is None:
        result.update(write_counts(saved=True, transactions_changed=0))
        result["effect"] = (
            "Saved as a suggestion only; nothing has taken effect. It takes effect when the user approves it on an "
            "approval card (the web chat or Telegram) or confirms it in the command line."
            if created["status"] != "active"
            else "The rule is active: matching transactions imported from now on are changed as they are saved; the "
            "ones already here change only when your rules are applied for their year."
        )
        return result

    if created["status"] != "active":
        confirmed = _status_change(
            conn, ruling_id, "active", "rulings.confirm", commit=True, reason=reason or words, expect_plan=None,
            actor="user", surface=str(approval["surface"]),
            evidence={
                **(created["ruling"].get("evidence") or {}), **dict(approval),
                "origin": approval["surface"], "quote": words,
            },
        )
        result["ruling"], result["status"] = confirmed["ruling"], "active"
    applied: list[dict[str, Any]] = []
    blocked: list[dict[str, Any]] = []
    for y in years:
        try:
            # This approval is for this rule: rows waiting for the user's other rules are not part of what the card
            # showed, so they stay waiting (`not_applied`).
            outcome = apply_rulings(
                conn, int(y), commit=True, reason=reason or words, actor="user", surface=str(approval["surface"]),
                only_ruling_id=ruling_id,
            )
        except ValidationError as exc:
            blocked.append({"year": int(y), "reason": str(exc)})
            continue
        applied.extend(outcome.get("applied") or [])
    waiting = _not_applied(conn)
    result["applied"] = applied
    result["transactions_changed"] = len(applied)
    result["blocked"] = blocked
    result["not_applied"] = waiting
    result["took_effect"] = True
    result["next"] = None
    result["effect"] = (
        f"The rule is active. The user's approval just changed {len(applied)} of the transactions already here"
        + (f"; {len(blocked)} year(s) were not applied because of conflicting rules." if blocked else ".")
        + (
            f" {waiting['count']} other transaction(s) the user's rules match were not part of this approval and "
            "are still waiting: they change only when the rules are applied for their year."
            if waiting else ""
        )
        + (f" {for_taxes}" if for_taxes else "")
        + f" {_LATER_ROWS}"
    )
    return result


def _get_ruling(conn: Any, ruling_id: str) -> dict[str, Any]:
    row = _fetchone(conn, "SELECT * FROM rulings WHERE id = ?", (str(ruling_id),))
    if row is None:
        raise ValidationError(f"unknown ruling: {ruling_id!r}")
    return row


def _status_change(
    conn: Any,
    ruling_id: str,
    new_status: str,
    op: str,
    *,
    commit: bool,
    reason: str | None,
    expect_plan: str | None,
    actor: str,
    surface: str,
    evidence: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    current = _get_ruling(conn, ruling_id)
    # Capture NULL confirmation metadata as part of the reversible change,
    # without putting a new wall-clock timestamp in the plan.
    new: dict[str, Any] = {"status": new_status}
    if new_status == "active":
        new["confirmed_at"] = current.get("confirmed_at")
    if evidence is not None:
        new["evidence"] = _dump_json(dict(evidence))
    old = {k: current.get(k) for k in new}
    plan = LedgerPlan(
        op=op,
        selector={"ruling_id": str(ruling_id)},
        reason=reason or f"{op} {ruling_id}",
        rows=[LedgerRowChange(table_name="rulings", row_pk=str(ruling_id), old=old, new=new)] if old != new else [],
    )
    updated = dict(current)
    updated.update(new)
    updated["match_spec"] = _parse_json(updated.get("match_spec"), {})
    updated["evidence"] = _parse_json(updated.get("evidence"), None)
    result = _finish(
        conn, plan, commit=commit, expect_plan=expect_plan, actor=actor, surface=surface,
        next_command=None,
        extra={"ruling": updated, "ruling_id": str(ruling_id), "id": str(ruling_id), "status": new_status},
    )
    if commit and new_status == "active":
        _stamp_confirmed_at(conn, [str(ruling_id)])
        stamped = _fetchone(conn, "SELECT confirmed_at FROM rulings WHERE id=?", (str(ruling_id),))
        if stamped and isinstance(result.get("ruling"), dict):
            result["ruling"]["confirmed_at"] = stamped.get("confirmed_at")
    return result


def confirm_ruling(
    conn: Any,
    ruling_id: Any = None,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    **kw: Any,
) -> dict[str, Any]:
    rid = ruling_id or kw.get("ruling_id") or kw.get("id")
    if rid is None and isinstance(conn, Mapping):
        raise ValidationError("ruling_id is required")
    return _status_change(conn, str(rid), "active", "rulings.confirm", commit=commit,
                          reason=reason, expect_plan=expect_plan, actor=actor, surface=surface)


def retire_ruling(
    conn: Any,
    ruling_id: Any = None,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    **kw: Any,
) -> dict[str, Any]:
    rid = ruling_id or kw.get("ruling_id") or kw.get("id")
    return _status_change(conn, str(rid), "retired", "rulings.retire", commit=commit,
                          reason=reason, expect_plan=expect_plan, actor=actor, surface=surface)


# ---------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------

_ROWS_SHOWN = 10


def _not_applied(conn: Any, *, applying: Iterable[tuple[str, str]] = ()) -> dict[str, Any] | None:
    """The ledger's transactions an active ruling matches and has not changed: rows saved before the rule was on that
    no approval applied it to (a rule confirmed in the command line, or rows saved before imports applied the rules).
    `{count, years, by_year: {year: rows}, rules: [{rule, rows}], transactions: [{date, description, amount}]}` (the
    first ten rows, so a reader can tell these rows from ones the rules already changed); None when there are none.
    The matches are the ones `rulings apply` resolves (`_evaluate`: precedence, equal-precedence conflicts and
    reviewed rows left out) that have no `ruling_applications` row; `applying` names the (ruling_id, txn_id) pairs the
    calling apply changes, so the summary is the ledger after that call."""
    done = _already_applied(conn) | set(applying)
    rules: dict[str, int] = {}
    years: dict[str, int] = {}
    shown: list[dict[str, Any]] = []
    for match in _evaluate(conn, None)["matches"]:
        if (match["ruling_id"], match["txn_id"]) in done:
            continue
        words = ruling_in_words(match["ruling"])
        rules[words] = rules.get(words, 0) + 1
        txn = match["txn"]
        if txn.get("date"):
            year = str(txn["date"])[:4]
            years[year] = years.get(year, 0) + 1
        if len(shown) < _ROWS_SHOWN:
            shown.append({
                "date": txn.get("date"), "description": txn.get("description"),
                "amount": int(txn.get("amount_cents") or 0) / 100,
            })
    if not rules:
        return None
    return {
        "count": sum(rules.values()),
        "years": sorted(years),
        "by_year": dict(sorted(years.items())),
        "rules": [{"rule": words, "rows": n} for words, n in sorted(rules.items())],
        "transactions": shown,
    }


def _is_candidate(txn: Mapping[str, Any], linked: Iterable[str] = ()) -> bool:
    """A transaction the ledger rules may change: an active row that is not a split half, a payment or a matched
    transfer leg (``linked``)."""
    return (
        int(1 if txn.get("is_active") is None else txn["is_active"]) == 1
        and not txn.get("parent_transaction_id")
        and int(txn.get("is_payment") or 0) != 1
        and str(txn.get("id")) not in linked
    )


def _candidate_txns(conn: Any, year: int | None) -> list[dict[str, Any]]:
    if not _table_exists(conn, "transactions"):
        return []
    sql = "SELECT * FROM transactions WHERE COALESCE(is_active,1)=1 AND parent_transaction_id IS NULL"
    params: list[Any] = []
    if year is not None:
        sql += " AND date >= ? AND date <= ?"
        params += [f"{int(year):04d}-01-01", f"{int(year):04d}-12-31"]
    sql += " ORDER BY date, id"
    rows = _fetchall(conn, sql, tuple(params))
    linked: set[str] = set()
    if _table_exists(conn, "transfer_links"):
        for link in _fetchall(conn, "SELECT leg_a_txn_id, leg_b_txn_id FROM transfer_links WHERE status='matched'"):
            for key in ("leg_a_txn_id", "leg_b_txn_id"):
                if link.get(key):
                    linked.add(str(link[key]))
    return [txn for txn in rows if _is_candidate(txn, linked)]


def _desc_matches(spec: Mapping[str, Any], description: str) -> bool:
    contains = spec.get("description_contains") or []
    if isinstance(contains, str):
        contains = [contains]
    if contains:
        low = description.lower()
        if not any(str(c).lower() in low for c in contains if str(c)):
            return False
    regex = spec.get("description_regex")
    if regex:
        try:
            if not re.search(str(regex), description, re.IGNORECASE):
                return False
        except re.error as exc:
            raise ValidationError(f"invalid description_regex in match_spec: {exc}") from exc
    return True


def _ruling_matches_txn(ruling: Mapping[str, Any], txn: Mapping[str, Any], conn: Any = None) -> bool:
    # Effective window, per transaction date.
    date = str(txn.get("date") or "")
    if ruling.get("effective_from") and date and date < str(ruling["effective_from"]):
        return False
    if ruling.get("effective_to") and date and date > str(ruling["effective_to"]):
        return False
    spec = ruling.get("match_spec") or {}
    if isinstance(spec, str):
        spec = _parse_json(spec, {})
    if not isinstance(spec, Mapping):
        spec = {}
    scope = ruling.get("match_scope")
    description = str(txn.get("description") or "")

    if scope == "txn_ids":
        ids = spec.get("txn_ids") or []
        if str(txn.get("id")) not in {str(x) for x in ids}:
            return False
    elif scope == "account":
        accounts = spec.get("account_ids") or []
        if not accounts or str(txn.get("account_id")) not in {str(x) for x in accounts}:
            return False
    elif scope == "vendor":
        if not _desc_matches(spec, description):
            return False
        # A vendor ruling with no descriptor criterion matches nothing.
        if not (spec.get("description_contains") or spec.get("description_regex")):
            return False
    elif scope == "category":
        cat_spec = spec.get("category")
        txn_cat_id = txn.get("category_id")
        txn_cat_name = _category_name(conn, txn_cat_id) if conn is not None else None
        if cat_spec is not None:
            if str(cat_spec) not in {str(txn_cat_id or ""), str(txn_cat_name or "")}:
                return False
        elif ruling.get("category_id"):
            if str(txn_cat_id or "") != str(ruling["category_id"]):
                return False
        else:
            return False
    else:
        return False

    # Shared filters present in the spec apply to every scope.
    if scope != "vendor" and (spec.get("description_contains") or spec.get("description_regex")):
        if not _desc_matches(spec, description):
            return False
    if scope != "account" and spec.get("account_ids"):
        if str(txn.get("account_id")) not in {str(x) for x in spec["account_ids"]}:
            return False
    if scope != "txn_ids" and spec.get("txn_ids"):
        if str(txn.get("id")) not in {str(x) for x in spec["txn_ids"]}:
            return False
    if scope != "category" and spec.get("category") is not None:
        txn_cat_name = _category_name(conn, txn.get("category_id")) if conn is not None else None
        if str(spec["category"]) not in {str(txn.get("category_id") or ""), str(txn_cat_name or "")}:
            return False
    amount_sign = str(spec.get("amount_sign") or "any").lower()
    amount = int(txn.get("amount_cents") or 0)
    if amount_sign == "debit" and not amount < 0:
        return False
    if amount_sign == "credit" and not amount > 0:
        return False
    return True


def _effective_outcome(ruling: Mapping[str, Any]) -> dict[str, Any]:
    if ruling.get("business_cents") is not None:
        return {
            "kind": "split", "business_pct_bp": None, "business_cents": int(ruling["business_cents"]),
            "use_type": None, "category_id": ruling.get("category_id"),
            "personal_category_id": ruling.get("personal_category_id"),
        }
    bp = ruling.get("business_pct_bp")
    bp_int = int(bp) if bp is not None else None
    if bp_int is not None and 0 < bp_int < 10000:
        return {
            "kind": "split", "business_pct_bp": bp_int,
            "use_type": None, "category_id": ruling.get("category_id"),
            "personal_category_id": ruling.get("personal_category_id"),
        }
    if bp_int == 0:
        use_type, cat = "Personal", ruling.get("personal_category_id") or ruling.get("category_id")
    elif bp_int == 10000:
        use_type, cat = "Business", ruling.get("category_id")
    else:
        use_type = ruling.get("use_type")
        cat = ruling.get("personal_category_id") if (use_type == "Personal" and ruling.get("personal_category_id")) else ruling.get("category_id")
    return {
        "kind": "set", "business_pct_bp": bp_int, "use_type": use_type,
        "category_id": cat, "personal_category_id": ruling.get("personal_category_id"),
    }


def _outcome_signature(ruling: Mapping[str, Any]) -> tuple[Any, ...]:
    o = _effective_outcome(ruling)
    return (o["kind"], o.get("business_pct_bp"), o.get("business_cents"), o.get("use_type"), o.get("category_id"),
            o.get("personal_category_id"))


def _precedence_key(ruling: Mapping[str, Any]) -> tuple[Any, ...]:
    return (
        _SCOPE_RANK.get(str(ruling.get("match_scope")), 99),
        -int(ruling.get("priority") or 0),
        # Newest effective_from first: negated by reverse handling below.
        str(ruling.get("effective_from") or ""),
        str(ruling.get("id") or ""),
    )


def _active_rulings(conn: Any, treatment: str = "ledger") -> list[dict[str, Any]]:
    if not _table_exists(conn, "rulings"):
        return []
    rulings = _fetchall(
        conn,
        "SELECT * FROM rulings WHERE status='active' AND treatment=? ORDER BY id",
        (treatment,),
    )
    for r in rulings:
        r["match_spec"] = _parse_json(r.get("match_spec"), {})
        r["evidence"] = _parse_json(r.get("evidence"), None)
    return rulings


def _evaluate(conn: Any, year: int | None, treatment: str = "ledger") -> dict[str, Any]:
    return _evaluate_rows(conn, _active_rulings(conn, treatment), _candidate_txns(conn, year), year=year)


def _evaluate_rows(
    conn: Any, rulings: list[dict[str, Any]], txns: Iterable[Mapping[str, Any]], *, year: int | None,
) -> dict[str, Any]:
    """Resolve ``rulings`` over ``txns`` (each a candidate row): the winning ruling per row by precedence, rows whose
    equal-precedence rulings disagree (``conflicts``) and reviewed user edits (``protected``), which no ruling
    changes. `rulings apply` runs it over a year of the ledger, an insert over the rows it adds (`RulesOnImport`)."""
    matches: list[dict[str, Any]] = []
    conflicts: list[dict[str, Any]] = []
    protected: list[dict[str, Any]] = []
    per_ruling: dict[str, list[dict[str, Any]]] = {str(r["id"]): [] for r in rulings}

    for txn in txns:
        candidates = [r for r in rulings if _ruling_matches_txn(r, txn, conn)]
        if not candidates:
            continue
        if int(txn.get("is_reviewed") or 0) == 1 and str(txn.get("category_source") or "") == "user":
            protected.append({"txn_id": str(txn["id"]), "transaction_id": str(txn["id"]),
                              "reason": "reviewed_user_edit", "ruling_ids": [str(c["id"]) for c in candidates]})
            continue
        # Sort: scope rank asc, priority desc, effective_from desc, id asc.
        candidates.sort(key=lambda r: str(r.get("id") or ""))
        candidates.sort(key=lambda r: str(r.get("effective_from") or ""), reverse=True)
        candidates.sort(key=lambda r: -int(r.get("priority") or 0))
        candidates.sort(key=lambda r: _SCOPE_RANK.get(str(r.get("match_scope")), 99))
        top = candidates[0]
        top_key = (_SCOPE_RANK.get(str(top.get("match_scope")), 99), int(top.get("priority") or 0), str(top.get("effective_from") or ""))
        tied = [c for c in candidates
                if (_SCOPE_RANK.get(str(c.get("match_scope")), 99), int(c.get("priority") or 0), str(c.get("effective_from") or "")) == top_key]
        signatures = {_outcome_signature(c) for c in tied}
        if len(tied) > 1 and len(signatures) > 1:
            conflicts.append({
                "txn_id": str(txn["id"]), "transaction_id": str(txn["id"]),
                "ruling_ids": [str(c["id"]) for c in tied],
                "rulings": [str(c["id"]) for c in tied],
                "reason": "conflicting rulings at equal precedence disagree on outcome",
                "description": txn.get("description"), "amount_cents": txn.get("amount_cents"),
            })
            continue
        outcome = _effective_outcome(top)
        match = {
            "txn_id": str(txn["id"]), "transaction_id": str(txn["id"]),
            "ruling_id": str(top["id"]), "label": top.get("label"), "ruling_label": top.get("label"),
            "match_scope": top.get("match_scope"), "priority": int(top.get("priority") or 0),
            "effective_from": top.get("effective_from"),
            "date": txn.get("date"), "description": txn.get("description"),
            "account_id": txn.get("account_id"), "amount_cents": int(txn.get("amount_cents") or 0),
            "business_pct_bp": outcome.get("business_pct_bp"), "business_cents": outcome.get("business_cents"),
            "use_type": outcome.get("use_type"), "category_id": outcome.get("category_id"),
            "personal_category_id": outcome.get("personal_category_id"),
            "treatment": top.get("treatment"), "schedule_c_line": top.get("schedule_c_line"),
            "action": "split" if outcome["kind"] == "split" else ("set_category" if outcome.get("category_id") else "set_use_type"),
            "outcome": outcome,
            "txn": txn, "ruling": top,
        }
        matches.append(match)
        per_ruling[str(top["id"])].append(match)

    ruling_summaries: list[dict[str, Any]] = []
    for r in rulings:
        won = per_ruling.get(str(r["id"]), [])
        vendors = sorted({str(m["description"]) for m in won})
        business_delta = 0
        for m in won:
            bp = m.get("business_pct_bp")
            if m["outcome"]["kind"] == "split":
                business_delta += ruling_shares(m["ruling"], int(m["amount_cents"]))[0]
            elif bp is not None:
                business_delta += split_cents(int(m["amount_cents"]), int(bp))[0]
            elif m.get("use_type") == "Business":
                business_delta += int(m["amount_cents"])
        ruling_summaries.append({
            "ruling_id": str(r["id"]), "id": str(r["id"]), "label": r.get("label"),
            "match_scope": r.get("match_scope"), "status": r.get("status"),
            "treatment": r.get("treatment"), "business_pct_bp": r.get("business_pct_bp"),
            "business_cents": r.get("business_cents"),
            "category_id": r.get("category_id"), "personal_category_id": r.get("personal_category_id"),
            "schedule_c_line": r.get("schedule_c_line"),
            "matches": len(won), "matched_txn_ids": [m["txn_id"] for m in won],
            "distinct_vendors": vendors, "vendors": vendors,
            "vendors_ack_hash": compute_vendors_ack_hash(vendors),
            "ack_vendors": compute_vendors_ack_hash(vendors),
            "sum_cents": sum(int(m["amount_cents"]) for m in won),
            "business_delta_cents": business_delta,
            "conflicts": [c for c in conflicts if str(r["id"]) in c["ruling_ids"]],
            "sample": [{"txn_id": m["txn_id"], "date": m["date"], "description": m["description"],
                        "amount_cents": m["amount_cents"]} for m in won[:5]],
        })
    return {
        "year": year, "rulings": ruling_summaries, "matches": matches,
        "conflicts": conflicts, "protected": protected, "skipped": protected,
        "_ruling_rows": rulings,
    }


def _public_eval(evaluated: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in evaluated.items() if not k.startswith("_")}


def match_rulings_for_year(conn: Any, year: int, **kw: Any) -> dict[str, Any]:
    """Evaluate active ledger rulings against ``year`` transactions."""
    evaluated = _evaluate(conn, int(year), treatment="ledger")
    return _public_eval(evaluated)


# ---------------------------------------------------------------------------
# Apply / preview
# ---------------------------------------------------------------------------

def _already_applied(conn: Any) -> set[tuple[str, str]]:
    if not _table_exists(conn, "ruling_applications"):
        return set()
    return {(str(r["ruling_id"]), str(r["txn_id"])) for r in _fetchall(conn, "SELECT ruling_id, txn_id FROM ruling_applications")}


def _build_apply_plan(conn: Any, evaluated: dict[str, Any], reason: str | None, year: int) -> tuple[LedgerPlan, list[dict[str, Any]], list[dict[str, Any]]]:
    rows, applied, already = _apply_changes(conn, evaluated["matches"])
    plan = LedgerPlan(
        op="rulings.apply",
        selector={"year": int(year)},
        reason=reason or f"apply rulings for {int(year)}",
        rows=rows,
    )
    return plan, applied, already


def _apply_changes(
    conn: Any, matches: Iterable[Mapping[str, Any]],
) -> tuple[list[LedgerRowChange], list[dict[str, Any]], list[dict[str, Any]]]:
    """The ledger rows that apply each match (an `_evaluate_rows` match) not applied yet: a split writes the two
    halves, deactivates the row it splits and records the application; a use type or category is set in place. Returns
    (rows, applied, already applied)."""
    applied: list[dict[str, Any]] = []
    already: list[dict[str, Any]] = []
    existing = _already_applied(conn)
    rows: list[LedgerRowChange] = []
    for match in sorted(matches, key=lambda m: (m["txn_id"], m["ruling_id"])):
        ruling = match["ruling"]
        txn = match["txn"]
        txn_id, ruling_id = str(txn["id"]), str(ruling["id"])
        if (ruling_id, txn_id) in existing:
            already.append({"txn_id": txn_id, "ruling_id": ruling_id, "reason": "already_applied"})
            continue
        bp = match.get("business_pct_bp")
        app_id = _det_id("ruling-application", ruling_id, txn_id)
        if match["outcome"]["kind"] == "split" and str(ruling.get("treatment") or "ledger") == "ledger":
            gid = _det_id("ruling-split", ruling_id, txn_id)
            business_cents, personal_cents = ruling_shares(ruling, int(txn.get("amount_cents") or 0))
            bp = _share_bp(ruling, int(txn.get("amount_cents") or 0))
            # Children first, then parent deactivation, then the application. Each half is a categorised row
            # ("Children carry `use_type`, categories and `split_pct`", 01-ledger-classification.md): the ruling's
            # category for that side, else the parent's.
            parent_category = txn.get("category_id")
            for side, amount, cat_id, use_type, pct_bp in (
                ("business", business_cents, ruling.get("category_id") or parent_category, "Business", int(bp)),
                ("personal", personal_cents, ruling.get("personal_category_id") or parent_category, "Personal",
                 10000 - int(bp)),
            ):
                child_id = _det_id("ruling-split-child", ruling_id, txn_id, side)
                child = {
                    "id": child_id,
                    "account_id": txn.get("account_id"),
                    "dedupe_key": f"split:{txn_id}:{gid}:{side}",
                    "date": txn.get("date"),
                    "description": txn.get("description"),
                    "amount_cents": int(amount),
                    "category_id": cat_id,
                    "category_source": "ruling",
                    "category_confidence": txn.get("category_confidence"),
                    "use_type": use_type,
                    "is_payment": int(txn.get("is_payment") or 0),
                    "is_recurring": int(txn.get("is_recurring") or 0),
                    "is_reviewed": int(txn.get("is_reviewed") or 0),
                    "is_active": 1,
                    "project_id": txn.get("project_id"),
                    "notes": txn.get("notes"),
                    "source": txn.get("source") or "manual",
                    "raw_plaid_json": txn.get("raw_plaid_json"),
                    "split_group_id": gid,
                    "parent_transaction_id": txn_id,
                    "split_pct": pct_bp / 10000.0,
                    "split_note": ruling.get("label"),
                }
                rows.append(LedgerRowChange(table_name="transactions", row_pk=child_id, old=None, new=child))
            parent_old = {
                "is_active": int(txn.get("is_active") or 0),
                "inactive_reason": txn.get("inactive_reason"),
                "split_group_id": txn.get("split_group_id"),
            }
            parent_new = {"is_active": 0, "inactive_reason": "split_parent", "split_group_id": gid}
            rows.append(LedgerRowChange(table_name="transactions", row_pk=txn_id, old=parent_old, new=parent_new))
            rows.append(LedgerRowChange(table_name="ruling_applications", row_pk=app_id, old=None, new={
                "id": app_id, "ruling_id": ruling_id, "txn_id": txn_id, "batch_id": None,
                "action": "split", "split_group_id": gid,
            }))
            applied.append({**{k: match[k] for k in ("txn_id", "ruling_id", "label", "business_pct_bp")},
                            "action": "split", "split_group_id": gid,
                            "business_cents": business_cents, "personal_cents": personal_cents,
                            **_applied_row(txn), "from": {"category_id": txn.get("category_id"),
                                                           "use_type": txn.get("use_type")},
                            # What each half becomes: its use and category (the ruling's for that side, else the row's).
                            "to": {"business": {"use_type": "Business",
                                                "category_id": ruling.get("category_id") or parent_category},
                                   "personal": {"use_type": "Personal",
                                                "category_id": ruling.get("personal_category_id") or parent_category}}})
        else:
            effective_cat = match.get("category_id")
            effective_use = match.get("use_type")
            old: dict[str, Any] = {}
            new: dict[str, Any] = {}
            if effective_use is not None and effective_use != txn.get("use_type"):
                old["use_type"] = txn.get("use_type"); new["use_type"] = effective_use
            if effective_cat is not None and str(effective_cat) != str(txn.get("category_id") or ""):
                old["category_id"] = txn.get("category_id"); new["category_id"] = effective_cat
            if new and str(txn.get("category_source") or "") != "ruling":
                old["category_source"] = txn.get("category_source"); new["category_source"] = "ruling"
            action = "set_category" if "category_id" in new else "set_use_type"
            if new:
                rows.append(LedgerRowChange(table_name="transactions", row_pk=txn_id, old=old, new=new))
            rows.append(LedgerRowChange(table_name="ruling_applications", row_pk=app_id, old=None, new={
                "id": app_id, "ruling_id": ruling_id, "txn_id": txn_id, "batch_id": None,
                "action": action, "split_group_id": None,
            }))
            applied.append({**{k: match[k] for k in ("txn_id", "ruling_id", "label", "business_pct_bp")},
                            "action": action, **_applied_row(txn),
                            "from": {k: old[k] for k in ("category_id", "use_type") if k in old},
                            "to": {k: new[k] for k in ("category_id", "use_type") if k in new}})
    return rows, applied, already


def _applied_row(txn: Mapping[str, Any]) -> dict[str, Any]:
    """The transaction a ruling changes, as a reader identifies it."""
    return {"date": txn.get("date"), "description": txn.get("description"), "amount_cents": txn.get("amount_cents")}


# ---------------------------------------------------------------------------
# Rules at import
# ---------------------------------------------------------------------------

class RulesOnImport:
    """The user's active ledger rules applied to the rows one insert adds: a CSV or statement import, a bank or Stripe
    sync, a manual add (RULES-APPLY-AT-IMPORT, docs/reference/decisions-index.md). The engine is `rulings apply`'s
    (`_evaluate_rows`: precedence, conflicts, reviewed rows; `_apply_changes`: the halves, the re-classification, the
    application row), run over these rows only, so rows already waiting in the ledger are not swept in.

    A preview `add`s each row a commit would save and reports `result()`; a commit `add`s each row it saved, then
    `apply()` writes what the rules do inside the insert's own transaction and returns the changes for the insert's
    ledger batch (`ledger_guard.record_inserts`), so undoing that batch removes the rows, their split halves and their
    rule applications together. A row two rules disagree on is saved unchanged and reported (``conflicts``)."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self._rulings = _active_rulings(conn)
        self._rows: list[dict[str, Any]] = []
        self._evaluated: dict[str, Any] | None = None
        self._planned: tuple[list[LedgerRowChange], list[dict[str, Any]]] | None = None

    @property
    def active(self) -> bool:
        """Whether any rule is on: without one, an insert has nothing to apply."""
        return bool(self._rulings)

    def add(self, txn: Mapping[str, Any]) -> None:
        """A row this insert saved (a commit: ``id`` names the saved row) or would save (a preview), with the columns
        it is saved with."""
        if self._rulings and _is_candidate(txn):
            self._rows.append(dict(txn))
            self._evaluated = self._planned = None

    def _evaluation(self) -> dict[str, Any]:
        if self._evaluated is None:
            self._evaluated = _evaluate_rows(self._conn, self._rulings, self._rows, year=None)
        return self._evaluated

    def _plan(self) -> tuple[list[LedgerRowChange], list[dict[str, Any]]]:
        if self._planned is None:
            rows, applied, _already = _apply_changes(self._conn, self._evaluation()["matches"])
            self._planned = (rows, applied)
        return self._planned

    def apply(self) -> list[LedgerRowChange]:
        """Write what the rules do to the added rows inside the caller's open transaction (a commit only) and return
        those changes for the insert's ledger batch. The rows are read back as saved, so a split half copies every
        column the insert set."""
        if not self._rows:
            return []
        ids = [str(row["id"]) for row in self._rows]
        saved: dict[str, dict[str, Any]] = {}
        for start in range(0, len(ids), 500):
            chunk = ids[start:start + 500]
            for row in _fetchall(
                self._conn, f"SELECT * FROM transactions WHERE id IN ({','.join('?' * len(chunk))})", tuple(chunk),
            ):
                saved[str(row["id"])] = row
        self._rows = [saved[txn_id] for txn_id in ids if txn_id in saved and _is_candidate(saved[txn_id])]
        self._evaluated = self._planned = None
        changes = self._plan()[0]
        apply_rows(self._conn, LedgerPlan(op="rulings.import", rows=changes))
        return changes

    def effects(self) -> dict[str, Any] | None:
        """What the rules do to these rows, a preview's and a commit's alike: `{count, rules: [{rule, effect, rows}],
        transactions: [{date, description, amount, rule, effect}] (the first ten), conflicts: [{date, description,
        amount, rules}]}`; None when no rule matches a row."""
        evaluated = self._evaluation()
        applied = self._plan()[1]
        if not applied and not evaluated["conflicts"]:
            return None
        matches = {m["txn_id"]: m for m in evaluated["matches"]}
        by_rule: dict[tuple[str, str], int] = {}
        shown: list[dict[str, Any]] = []
        for entry in sorted(applied, key=lambda a: (str(matches[a["txn_id"]]["date"]), str(a["txn_id"]))):
            match = matches[entry["txn_id"]]
            rule, effect = ruling_in_words(match["ruling"]), _effect_in_words(self._conn, match)
            by_rule[(rule, effect)] = by_rule.get((rule, effect), 0) + 1
            if len(shown) < _ROWS_SHOWN:
                shown.append({**_row_fields(match["txn"]), "rule": rule, "effect": effect})
        rows = {str(row["id"]): row for row in self._rows}
        names = {str(ruling["id"]): ruling_in_words(ruling) for ruling in self._rulings}
        return {
            "count": len(applied),
            "rules": [{"rule": rule, "effect": effect, "rows": n} for (rule, effect), n in sorted(by_rule.items())],
            "transactions": shown,
            "conflicts": [
                {**_row_fields(rows[c["txn_id"]]), "rules": [names[ruling_id] for ruling_id in c["ruling_ids"]]}
                for c in evaluated["conflicts"]
            ],
        }

    def result(self, *, saved: bool) -> dict[str, Any]:
        """The insert result's part: how many rows the rules changed (``rules_applied``; ``would_apply_rules`` in a
        preview, `ledger_guard.count_key`) and what they did (``rule_effects``, None when no rule matched)."""
        effects = self.effects()
        return {count_key("rules_applied", saved=saved): effects["count"] if effects else 0, "rule_effects": effects}

    def mark(self, preview_rows: list[dict[str, Any]]) -> None:
        """Say on each listed row what the rules do to it (``rule_effect``), by the id the row carries (``_txn_id``,
        dropped here): a preview's rows the would-be id, a commit's the saved one."""
        evaluated = self._evaluation()
        matches = {m["txn_id"]: m for m in evaluated["matches"]}
        effects = {
            entry["txn_id"]: _effect_in_words(self._conn, matches[entry["txn_id"]]) for entry in self._plan()[1]
        }
        effects.update({c["txn_id"]: "not changed: your rules disagree" for c in evaluated["conflicts"]})
        for row in preview_rows:
            effect = effects.get(row.pop("_txn_id", None))
            if effect:
                row["rule_effect"] = effect

    def signature(self) -> str:
        """What the rules do to these rows as one hash, the same for a preview and the commit that saves the same rows
        under the same rules: a statement commit saves only the effect its approved preview showed."""
        evaluated = self._evaluation()
        rows = {str(row["id"]): row for row in self._rows}
        effect = sorted(
            json.dumps([m["date"], m["description"], m["amount_cents"], m["ruling_id"], m["action"],
                        m["business_pct_bp"], m["business_cents"], m["use_type"], m["category_id"],
                        m["personal_category_id"]], default=str)
            for m in evaluated["matches"]
        )
        conflicts = sorted(
            json.dumps([rows[c["txn_id"]].get("date"), rows[c["txn_id"]].get("description"),
                        int(rows[c["txn_id"]].get("amount_cents") or 0), sorted(c["ruling_ids"])], default=str)
            for c in evaluated["conflicts"]
        )
        return "sha256:" + hashlib.sha256(json.dumps([effect, conflicts]).encode("utf-8")).hexdigest()


def _row_fields(txn: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "date": txn.get("date"), "description": txn.get("description"),
        "amount": int(txn.get("amount_cents") or 0) / 100,
    }


def _effect_in_words(conn: Any, match: Mapping[str, Any]) -> str:
    """What a match does to its row, as the user reads it: "split 50% business / 50% personal", "counted as business
    and put in Software"."""
    outcome = match["outcome"]
    business_category = _category_name(conn, outcome.get("category_id"))
    if outcome["kind"] == "split" and outcome.get("business_cents") is not None:
        personal_category = _category_name(conn, outcome.get("personal_category_id"))
        return (
            f"split ${int(outcome['business_cents']) / 100:,.2f} business"
            f"{f' ({business_category})' if business_category else ''} / the rest personal"
            f"{f' ({personal_category})' if personal_category else ''}"
        )
    if outcome["kind"] == "split":
        business = int(outcome["business_pct_bp"]) / 100
        personal_category = _category_name(conn, outcome.get("personal_category_id"))
        return (
            f"split {business:g}% business{f' ({business_category})' if business_category else ''} / "
            f"{100 - business:g}% personal{f' ({personal_category})' if personal_category else ''}"
        )
    parts = []
    if outcome.get("use_type"):
        parts.append(f"counted as {str(outcome['use_type']).lower()}")
    if business_category:
        parts.append(f"put in {business_category}")
    return " and ".join(parts)


def merge_rule_effects(*blocks: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """One insert's `RulesOnImport.effects` from its parts (a statement's sections, a sync's banks)."""
    present = [block for block in blocks if block]
    if not present:
        return None
    rules: dict[tuple[str, str], int] = {}
    for block in present:
        for item in block["rules"]:
            rules[(item["rule"], item["effect"])] = rules.get((item["rule"], item["effect"]), 0) + int(item["rows"])
    return {
        "count": sum(int(block["count"]) for block in present),
        "rules": [{"rule": rule, "effect": effect, "rows": n} for (rule, effect), n in sorted(rules.items())],
        "transactions": [row for block in present for row in block["transactions"]][:_ROWS_SHOWN],
        "conflicts": [conflict for block in present for conflict in block["conflicts"]],
    }


def rule_effects_in_words(
    effects: Mapping[str, Any] | None, *, saved: bool, arrived: str = "imported",
) -> str | None:
    """A `RulesOnImport.effects` block as the sentences the user reads (a CLI report, an approval card, a tool
    result): what the rules they approved did to the transactions this insert saved (``saved``), or will do to them
    when the preview is saved. ``arrived`` says how the rows came in ("imported", "synced", "added"). None when no
    rule matched a row."""
    if not effects:
        return None
    sentences = []
    for item in effects["rules"]:
        n = int(item["rows"])
        noun = f"transaction{'s' if n != 1 else ''}"
        rows = f"{n} {arrived} {noun}" if saved else f"{n} of these transactions"
        verb = ("was" if n == 1 else "were") if saved else "will be"
        sentences.append(f"{rows} {verb} {item['effect']} by your rule \u201c{item['rule']}\u201d.")
    for conflict in effects["conflicts"]:
        amount = float(conflict["amount"])
        row = (
            f"{conflict['description']} on {conflict['date']} "
            f"({'-' if amount < 0 else ''}${abs(amount):,.2f})"
        )
        rules = "; ".join(f"\u201c{rule}\u201d" for rule in conflict["rules"])
        sentences.append(
            f"{row} matches rules of yours that disagree ({rules}), so it "
            f"{'was saved as is' if saved else 'will be saved as is'}."
        )
    return " ".join(sentences)


def _rule_split_of(conn: Any, txn_id: str) -> dict[str, Any] | None:
    """The rule application that split ``txn_id``, with the ruling's percentage; None for a row no rule split (a
    split the user made by hand has no application)."""
    if not _table_exists(conn, "ruling_applications"):
        return None
    return _fetchone(
        conn,
        """SELECT ra.ruling_id, r.business_pct_bp, r.business_cents FROM ruling_applications ra
                  JOIN rulings r ON r.id = ra.ruling_id
            WHERE ra.txn_id = ? AND ra.action = 'split'""",
        (str(txn_id),),
    )


def rule_split_follows_bank(conn: Any, txn_id: str) -> None:
    """Keep a rule's split halves in step when the bank changes the row they split (a pending charge posting under
    its final id and amount, a corrected date or description, a row the bank removed and sent again): each half takes
    the row's date and description and its share of the amount, and counts again if the bank's removal had dropped
    it. The split itself stands; halves the user deactivated stay so, and a split made by hand is not touched."""
    split = _rule_split_of(conn, txn_id)
    if split is None:
        return
    parent = _fetchone(conn, "SELECT date, description, amount_cents FROM transactions WHERE id = ?", (str(txn_id),))
    if parent is None:
        return
    shares = ruling_shares(split, int(parent["amount_cents"] or 0))
    for side, amount in zip(("business", "personal"), shares):
        conn.execute(
            """UPDATE transactions
                  SET date = ?, description = ?, amount_cents = ?, is_active = 1, inactive_reason = NULL,
                      removed_at = NULL, updated_at = datetime('now')
                WHERE id = ? AND parent_transaction_id = ?
                  AND (is_active = 1 OR inactive_reason = 'plaid_removed')
                  AND (date IS NOT ? OR description IS NOT ? OR amount_cents IS NOT ? OR is_active = 0)""",
            (
                parent["date"], parent["description"], amount,
                _det_id("ruling-split-child", split["ruling_id"], txn_id, side), str(txn_id),
                parent["date"], parent["description"], amount,
            ),
        )


def rule_split_removed_by_bank(conn: Any, txn_id: str) -> None:
    """The bank removed the row a rule split (a pending charge that never posted, or one that posted under a new id
    the bank did not link back): its halves stop counting with it, so a posted row the rules split again is not
    counted twice. A split made by hand is not touched."""
    if _rule_split_of(conn, txn_id) is None:
        return
    conn.execute(
        """UPDATE transactions
              SET is_active = 0, inactive_reason = 'plaid_removed', removed_at = datetime('now'),
                  updated_at = datetime('now')
            WHERE parent_transaction_id = ? AND is_active = 1""",
        (str(txn_id),),
    )


def preview_rulings(conn: Any, year: int, **kw: Any) -> dict[str, Any]:
    """Preview active ledger rulings for ``year`` (writes nothing): the uncommitted `apply_rulings`."""
    return apply_rulings(conn, year, commit=False, reason=kw.get("reason"))


def _apply_effect(year: int, *, saved: bool, changed: int, conflicts: int, pending: Mapping[str, Any] | None) -> str:
    """What an apply for ``year`` did (``saved``) or would do, then what the ledger still waits for after it, in the
    plain words the model repeats: a call that changes nothing must not read as "the rules are already applied" while
    rows elsewhere are not."""
    verb = "Changed" if saved else "Nothing has changed yet. Applying would change"
    if changed:
        head = f"{verb} {changed} {year} transaction(s) already in the ledger."
    else:
        head = f"{verb} no {year} transaction: none dated {year} is waiting for the active rules."
    if conflicts:
        head += f" {conflicts} {year} transaction(s) match rules that disagree and are not changed."
    if pending:
        where = ", ".join(f"{n} in {y}" for y, n in pending["by_year"].items())
        years = " and ".join(pending["by_year"])
        tail = (
            f" Still not split or re-classified after this: {pending['count']} transaction(s) the active rules match "
            f"({where}; each is listed in this result). They change only when the rules are applied for {years}: offer that "
            "on an approval card, and do not say the rules are already applied."
        )
    else:
        tail = " No other transaction in the ledger is waiting for the active rules."
    return f"{head}{tail} {_LATER_ROWS}"


def apply_rulings(
    conn: Any,
    year: int,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    only_ruling_id: str | None = None,
    **kw: Any,
) -> dict[str, Any]:
    """Apply active ledger rulings for ``year``; preview by default. ``not_applied`` (`_not_applied`, None when
    empty) is what the active rulings still match unapplied in the ledger after this call, in any year.

    ``only_ruling_id`` limits what is planned and written to the transactions that one ruling wins (precedence and
    conflicts are still decided among all active rulings): an approval of one rule changes that rule's rows only, and
    rows waiting for other rules stay waiting and are reported in ``not_applied``.
    """
    if "expect_hash" in kw and expect_plan is None:
        expect_plan = kw["expect_hash"]
    evaluated = _evaluate(conn, int(year), treatment="ledger")
    if only_ruling_id is not None:
        evaluated = {
            **evaluated,
            "matches": [m for m in evaluated["matches"] if str(m["ruling_id"]) == str(only_ruling_id)],
            "conflicts": [c for c in evaluated["conflicts"] if str(only_ruling_id) in c["ruling_ids"]],
        }
    plan, applied, already = _build_apply_plan(conn, evaluated, reason, int(year))
    pending = _not_applied(conn, applying=((a["ruling_id"], a["txn_id"]) for a in applied))
    extra = {
        "year": int(year), "rulings": evaluated["rulings"], "matches": [
            {k: v for k, v in m.items() if k not in ("txn", "ruling", "outcome")} for m in evaluated["matches"]
        ],
        "conflicts": evaluated["conflicts"], "protected": evaluated["protected"],
        "skipped": evaluated["protected"], count_key("applied", saved=commit): applied, "already_applied": already,
        "not_applied": pending,
        "effect": _apply_effect(
            int(year), saved=commit, changed=len(applied), conflicts=len(evaluated["conflicts"]), pending=pending,
        ),
    }
    if not commit:
        return preview_plan(
            plan,
            next_command=(
                f"finance_cli rulings apply --year {int(year)} --commit "
                f"--reason 'apply confirmed rulings for {int(year)}' --expect-plan {plan.hash}"
            ),
            extra=extra,
        )
    if evaluated["conflicts"]:
        ids = ", ".join(sorted({c["txn_id"] for c in evaluated["conflicts"]}))
        raise ValidationError(
            f"rules that disagree block applying your rules for {int(year)} on transactions: {ids}; "
            f"conflicts={evaluated['conflicts']!r}"
        )
    return _finish(conn, plan, commit=True, expect_plan=expect_plan, actor=actor, surface=surface,
                   next_command=None, extra=extra)


# ---------------------------------------------------------------------------
# Filing adjustments
# ---------------------------------------------------------------------------

def list_filing_adjustments(
    conn: Any, year: int, *, exclude_txn_ids: Iterable[str] | None = None,
) -> list[dict[str, Any]]:
    """Active ``filing_adjustment`` rulings effective in ``year``.

    Strictly year-filtered and allocated through the same precedence /
    conflict evaluation as ledger apply: each transaction is won by at
    most one ruling, and equal-precedence conflicts allocate nothing.

    ``exclude_txn_ids`` names transactions whose amounts already reach the
    return through the ledger (for example Business rows on Schedule C). They
    are dropped from the allocation (and from conflicts) after precedence is
    decided and reported in ``excluded_txn_ids``, so a ruling never re-adds them.
    """
    excluded = {str(item) for item in (exclude_txn_ids or ())}
    y = int(year)
    if not _table_exists(conn, "rulings"):
        return []
    evaluated = _evaluate(conn, y, treatment="filing_adjustment")
    rows_by_id = {str(r["id"]): r for r in evaluated.get("_ruling_rows", [])}
    conflicts = evaluated.get("conflicts", [])
    out: list[dict[str, Any]] = []
    for summary in evaluated.get("rulings", []):
        ruling = rows_by_id.get(str(summary["ruling_id"]), {})
        if ruling.get("effective_from") and str(ruling["effective_from"]) > f"{y:04d}-12-31":
            continue
        if ruling.get("effective_to") and str(ruling["effective_to"]) < f"{y:04d}-01-01":
            continue
        all_won = [m for m in evaluated.get("matches", []) if str(m["ruling_id"]) == str(summary["ruling_id"])]
        won = [m for m in all_won if str(m["txn_id"]) not in excluded]
        gross = sum(int(m["amount_cents"]) for m in won)
        bp = ruling.get("business_pct_bp")
        if bp is not None or ruling.get("business_cents") is not None:
            allocated = sum(ruling_shares(ruling, int(m["amount_cents"]))[0] for m in won)
        elif ruling.get("use_type") == "Business":
            allocated = gross
        else:
            allocated = 0
        ruling_conflicts = [c for c in conflicts if str(summary["ruling_id"]) in c.get("ruling_ids", [])
                            and str(c.get("txn_id")) not in excluded]
        out.append({
            "ruling_id": str(summary["ruling_id"]), "id": str(summary["ruling_id"]),
            "label": ruling.get("label"),
            "business_pct_bp": int(bp) if bp is not None else None,
            "category_id": ruling.get("category_id"),
            "schedule_c_line": ruling.get("schedule_c_line"),
            "intake_fact_key": ruling.get("intake_fact_key"),
            "matched_txn_ids": [m["txn_id"] for m in won],
            "excluded_txn_ids": [m["txn_id"] for m in all_won if str(m["txn_id"]) in excluded],
            "gross_amount_cents": int(gross),
            "allocated_business_cents": int(allocated),
            "conflicts": ruling_conflicts,
            "conflict_txn_ids": sorted({c["txn_id"] for c in ruling_conflicts}),
        })
    return out


# ---------------------------------------------------------------------------
# Listing / show / stale-vs-intake
# ---------------------------------------------------------------------------

def _public_ruling(row: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(row)
    out["match_spec"] = _parse_json(out.get("match_spec"), {})
    out["evidence"] = _parse_json(out.get("evidence"), None)
    out["ruling_id"] = str(out.get("id"))
    return out


def get_ruling(conn: Any, ruling_id: Any) -> dict[str, Any]:
    """Return one ruling as a public dict."""
    return _public_ruling(_get_ruling(conn, str(ruling_id)))


def _fact_captured_at(fact: Mapping[str, Any] | None) -> Any:
    if not fact:
        return None
    return fact.get("captured_at") or fact.get("answered_at") or fact.get("created_at")


def _fact_hash(value: Any) -> str:
    return "sha256:" + hashlib.sha256(
        json.dumps(value, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()


def _fact_snapshot(fact: Mapping[str, Any]) -> dict[str, Any]:
    value = fact.get("value")
    return {
        "fact_key": fact.get("fact_key"),
        "value": value,
        "fact_value": value,
        "captured_at": _fact_captured_at(fact),
        "fact_captured_at": _fact_captured_at(fact),
        "source": fact.get("source"),
        "status": fact.get("status"),
        "hash": _fact_hash(value),
        "snapshot_hash": _fact_hash(value),
    }


def _recorded_snapshot(evidence: Any) -> dict[str, Any]:
    ev = _parse_json(evidence, None)
    if not isinstance(ev, Mapping):
        return {}
    for key in ("intake_fact", "fact_snapshot", "intake", "snapshot"):
        sub = ev.get(key)
        if isinstance(sub, Mapping):
            return dict(sub)
    # A statement's captured_at is not the intake fact's capture time.
    # Only explicitly fact-scoped fields are comparable at the top level.
    snapshot = {k: ev[k] for k in ("fact_value", "snapshot_hash", "fact_captured_at") if k in ev}
    if "fact_value" in ev and "captured_at" in ev:
        snapshot["captured_at"] = ev["captured_at"]
    return snapshot


def ruling_provenance(conn: Any, ruling: Mapping[str, Any]) -> str:
    """Who stands behind a ruling, as the user reads it: the user's own rule, or the agent's proposal and who confirmed
    it and when (the committed ``rulings.confirm`` batch that turned it on)."""
    source = str(ruling.get("source") or "agent")
    if source == "user":
        return "added by the user"
    proposed = "proposed by the agent" if source == "agent" else "migrated from the rules file"
    if ruling.get("status") == "proposed":
        return f"{proposed}, not confirmed"
    batch = None
    if _table_exists(conn, "ledger_batches") and _table_exists(conn, "ledger_batch_rows"):
        batch = _fetchone(
            conn,
            """SELECT b.actor, b.created_at FROM ledger_batches b JOIN ledger_batch_rows r ON r.batch_id = b.id
                WHERE r.table_name = 'rulings' AND r.row_pk = ? AND b.op IN ('rulings.confirm', 'rulings.confirm_all')
                  AND b.status = 'committed'
                ORDER BY b.created_at DESC LIMIT 1""",
            (str(ruling.get("id") or ruling.get("ruling_id")),),
        )
    if batch is not None:
        return f"{proposed}, confirmed by the {batch['actor']} {str(batch['created_at'])[:10]}"
    confirmed = str(ruling.get("confirmed_at") or "")[:10]
    return f"{proposed}, confirmed{' ' + confirmed if confirmed else ''}"


def user_overrides(conn: Any, ruling: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Rows this ruling categorized that the user recategorized since. The user's later choice owns the row's
    category (reviewed user edits win; the rules never re-apply over it), so the ruling's category no longer describes
    those rows: each is listed with both categories."""
    if not _table_exists(conn, "ruling_applications"):
        return []
    ruling_id = str(ruling.get("id") or ruling.get("ruling_id"))
    rows = []
    for app in _fetchall(conn, "SELECT txn_id, action FROM ruling_applications WHERE ruling_id = ? ORDER BY txn_id",
                         (ruling_id,)):
        if app["action"] == "split":
            sides = [(_det_id("ruling-split-child", ruling_id, app["txn_id"], side), field)
                     for side, field in (("business", "category_id"), ("personal", "personal_category_id"))]
        else:
            sides = [(str(app["txn_id"]), "category_id")]
        for row_id, field in sides:
            expected = ruling.get(field)
            row = _fetchone(conn, "SELECT id, category_id, category_source, is_active FROM transactions WHERE id = ?",
                            (row_id,))
            if (not expected or row is None or not row["is_active"] or row["category_source"] != "user"
                    or str(row["category_id"] or "") == str(expected)):
                continue
            rows.append({"txn_id": row_id, "rule_category": _category_name(conn, expected),
                         "row_category": _category_name(conn, row["category_id"])})
    return rows


def list_rulings(
    conn: Any,
    *,
    status: str | None = None,
    year: int | None = None,
    stale_vs_intake: bool = False,
) -> list[dict[str, Any]]:
    """List rulings; with ``stale_vs_intake`` return only drifted intake rulings."""
    if not _table_exists(conn, "rulings"):
        return []
    rows = _fetchall(conn, "SELECT * FROM rulings ORDER BY id")
    out: list[dict[str, Any]] = []
    for row in rows:
        if status is not None and str(row.get("status")) != str(status):
            continue
        if year is not None:
            y = int(year)
            if row.get("effective_from") and str(row["effective_from"]) > f"{y:04d}-12-31":
                continue
            if row.get("effective_to") and str(row["effective_to"]) < f"{y:04d}-01-01":
                continue
        out.append({**_public_ruling(row), "provenance": ruling_provenance(conn, row),
                    "user_overrides": user_overrides(conn, row)})
    if not stale_vs_intake:
        return out
    try:
        from . import tax_profile
    except Exception:
        return []
    stale: list[dict[str, Any]] = []
    for ruling in out:
        fact_key = ruling.get("intake_fact_key")
        if not fact_key:
            continue
        ruling_year = year
        if ruling_year is None and ruling.get("effective_from"):
            try:
                ruling_year = int(str(ruling["effective_from"])[:4])
            except Exception:
                ruling_year = None
        if ruling_year is None:
            continue
        if not _table_exists(conn, "tax_profile"):
            current = None
        else:
            current = tax_profile.get_fact(conn, int(ruling_year), str(fact_key))
        snap = _recorded_snapshot(ruling.get("evidence"))
        if current is None:
            stale.append({**ruling, "stale": True, "stale_reason": "fact_deleted",
                          "current_fact": None, "recorded_snapshot": snap})
            continue
        recorded_value = snap.get("fact_value", snap.get("value"))
        recorded_hash = snap.get("snapshot_hash") or snap.get("hash")
        recorded_at = snap.get("fact_captured_at", snap.get("captured_at"))
        drifted = False
        if recorded_hash:
            drifted = str(recorded_hash) != _fact_hash(current.get("value"))
        elif "fact_value" in snap or "value" in snap:
            drifted = recorded_value != current.get("value")
        if recorded_at is not None and _fact_captured_at(current) is not None:
            if str(recorded_at) != str(_fact_captured_at(current)):
                drifted = True
        if drifted:
            stale.append({**ruling, "stale": True, "stale_reason": "fact_changed",
                          "current_fact": {"value": current.get("value"),
                                           "captured_at": _fact_captured_at(current),
                                           "source": current.get("source"),
                                           "status": current.get("status")},
                          "recorded_snapshot": snap})
    return stale


def confirm_all_proposed_rulings(
    conn: Any,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "user",
    surface: str = "cli",
) -> dict[str, Any]:
    """Confirm every ``proposed`` ruling in one ledger-guarded plan."""
    rows_db = []
    if _table_exists(conn, "rulings"):
        rows_db = _fetchall(conn, "SELECT * FROM rulings WHERE status='proposed' ORDER BY id")
    plan_rows: list[LedgerRowChange] = []
    confirmed: list[dict[str, Any]] = []
    for row in rows_db:
        plan_rows.append(LedgerRowChange(
            table_name="rulings", row_pk=str(row["id"]),
            old={"status": row.get("status"), "confirmed_at": row.get("confirmed_at")},
            new={"status": "active", "confirmed_at": row.get("confirmed_at")},
        ))
        pub = _public_ruling(row)
        pub["status"] = "active"
        confirmed.append(pub)
    plan = LedgerPlan(
        op="rulings.confirm_all",
        selector={"status": "proposed"},
        reason=reason or "confirm all proposed rulings",
        rows=plan_rows,
    )
    result = _finish(
        conn, plan, commit=commit, expect_plan=expect_plan, actor=actor, surface=surface,
        next_command=None,
        extra={"rulings": confirmed, "confirmed_ids": [r["ruling_id"] for r in confirmed],
               "count": len(confirmed)},
    )
    if commit and confirmed:
        _stamp_confirmed_at(conn, [r["ruling_id"] for r in confirmed])
    return result


# ---------------------------------------------------------------------------
# Propose from intake / uncategorized
# ---------------------------------------------------------------------------

_HOME_FAMILIES = frozenset({
    "rent", "utilities", "home_rent", "home_utilities", "internet", "home_internet",
    "expense_policy.rent", "expense_policy.utilities",
})


def _resolve_category_id(conn: Any, value: Any) -> Any:
    if value is None or str(value).strip() == "":
        return None
    if conn is None or not _table_exists(conn, "categories"):
        return value
    row = _fetchone(conn, "SELECT id FROM categories WHERE id=? OR name=?", (str(value), str(value)))
    return str(row["id"]) if row else value


def _policy_match(policy: Mapping[str, Any], family: str) -> tuple[str, dict[str, Any]]:
    """Map an ExpensePolicyV1 / task-shaped policy to (scope, match_spec)."""
    kind = policy.get("match_kind")
    spec_raw = policy.get("match_spec")
    if kind or spec_raw is not None:
        if kind == "category":
            spec: dict[str, Any] = spec_raw if isinstance(spec_raw, Mapping) else {"category": spec_raw}
            return "category", dict(spec)
        if kind == "account":
            ids = spec_raw if isinstance(spec_raw, list) else [spec_raw]
            return "account", {"account_ids": [str(x) for x in ids if x is not None]}
        if kind == "description_regex":
            pattern = spec_raw if isinstance(spec_raw, str) else json.dumps(spec_raw)
            return "vendor", {"description_regex": pattern}
        # vendor / merchant / unspecified with a spec payload
        if isinstance(spec_raw, Mapping):
            return "vendor", dict(spec_raw)
        if isinstance(spec_raw, list):
            return "vendor", {"description_contains": [str(x) for x in spec_raw]}
        if isinstance(spec_raw, str) and spec_raw.strip():
            return "vendor", {"description_contains": [spec_raw]}
    contains = policy.get("description_contains")
    if contains:
        items = [contains] if isinstance(contains, str) else list(contains)
        return "vendor", {"description_contains": [str(x) for x in items]}
    if policy.get("description_regex"):
        return "vendor", {"description_regex": str(policy["description_regex"])}
    if policy.get("account_ids"):
        ids = policy["account_ids"] if isinstance(policy["account_ids"], list) else [policy["account_ids"]]
        return "account", {"account_ids": [str(x) for x in ids]}
    if policy.get("category"):
        return "category", {"category": str(policy["category"])}
    return "vendor", {"description_contains": [family]}


def _home_method_value(fact: Mapping[str, Any] | None) -> str | None:
    if not fact:
        return None
    value = fact.get("value")
    if isinstance(value, Mapping):
        method = value.get("method") or value.get("value")
    else:
        method = value
    method = str(method or "").strip().lower()
    return method if method in ("simplified", "actual") else None


def propose_rulings_from_intake(
    conn: Any,
    year: int,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    """Propose rulings from canonical 03 intake facts for ``year``."""
    from . import tax_profile

    y = int(year)
    home_method = None
    proposals: list[dict[str, Any]] = []
    if _table_exists(conn, "tax_profile"):
        home_method = _home_method_value(tax_profile.get_fact(conn, y, "home_office.method"))
        policies = tax_profile.list_facts(conn, y, "expense_policy.")
    else:
        policies = []
    existing_keys: set[tuple[str, str]] = set()
    retired_ids: set[str] = set()
    if _table_exists(conn, "rulings"):
        for r in _fetchall(conn, "SELECT id, intake_fact_key, label, status FROM rulings WHERE intake_fact_key IS NOT NULL AND effective_from=?",
                          (f"{y:04d}-01-01",)):
            if r["status"] in ("active", "proposed"):
                existing_keys.add((str(r.get("intake_fact_key")), str(r.get("label"))))
            elif r["status"] == "retired":
                retired_ids.add(str(r["id"]))

    def _add(ruling: dict[str, Any], fact: Mapping[str, Any]) -> None:
        key = (str(ruling.get("intake_fact_key")), str(ruling.get("label")))
        if key in existing_keys or _ruling_id(_normalize_ruling(ruling)) in retired_ids:
            return
        existing_keys.add(key)
        proposals.append(ruling)

    for fact in policies:
        fact_key = str(fact.get("fact_key") or "")
        family = fact_key[len("expense_policy."):] if fact_key.startswith("expense_policy.") else fact_key
        value = fact.get("value")
        if not isinstance(value, Mapping):
            continue
        policy = dict(value)
        bp_raw = policy.get("business_pct_bp")
        try:
            bp = int(bp_raw) if bp_raw is not None else None
        except Exception:
            continue
        is_home = family in _HOME_FAMILIES
        treatment = policy.get("treatment")
        if is_home and home_method:
            treatment = "filing_adjustment"
        elif not treatment:
            treatment = "ledger"
        scope, spec = _policy_match(policy, family)
        if policy.get("account_ids") and scope != "account":
            ids = policy["account_ids"] if isinstance(policy["account_ids"], list) else [policy["account_ids"]]
            spec = {**spec, "account_ids": [str(x) for x in ids]}
        category_raw = policy.get("category") or policy.get("category_id")
        personal_raw = policy.get("personal_category") or policy.get("personal_category_id")
        use_type = None
        if bp == 0:
            use_type = "Personal"
        elif bp == 10000:
            use_type = "Business"
        ruling = {
            "label": str(policy.get("label") or f"Intake: {family}"),
            "match_scope": scope,
            "match_spec": spec,
            "category_id": _resolve_category_id(conn, category_raw),
            "personal_category_id": _resolve_category_id(conn, personal_raw),
            "use_type": use_type,
            "business_pct_bp": bp,
            "treatment": str(treatment),
            "schedule_c_line": policy.get("schedule_c_line"),
            "effective_from": f"{y:04d}-01-01",
            "source": "agent",
            "status": "proposed",
            "intake_fact_key": fact_key,
            "evidence": {
                "origin": "tax_intake",
                "intake_fact_key": fact_key,
                "intake_fact": _fact_snapshot(fact),
                "fact_value": fact.get("value"),
                "fact_captured_at": _fact_captured_at(fact),
                "snapshot_hash": _fact_hash(fact.get("value")),
                "home_office_method": home_method,
            },
        }
        _add(ruling, fact)

    # business.income_matchers
    if _table_exists(conn, "tax_profile"):
        income_fact = tax_profile.get_fact(conn, y, "business.income_matchers")
    else:
        income_fact = None
    if income_fact and isinstance(income_fact.get("value"), list):
        income_cat = _resolve_category_id(conn, "Income: Business")
        if income_cat == "Income: Business" and not (
            _table_exists(conn, "categories")
            and _fetchone(conn, "SELECT id FROM categories WHERE id=? OR name=?", (income_cat, income_cat))
        ):
            income_cat = None
        for idx, entry in enumerate(income_fact["value"]):
            if not isinstance(entry, Mapping):
                continue
            contains = entry.get("description_contains")
            if not contains:
                kind = entry.get("match_kind")
                spec_raw = entry.get("match_spec")
                if isinstance(spec_raw, list):
                    contains = spec_raw
                elif isinstance(spec_raw, str):
                    contains = [spec_raw]
                elif isinstance(spec_raw, Mapping):
                    contains = spec_raw.get("description_contains") or []
                if kind == "description_regex" and isinstance(spec_raw, str):
                    spec = {"description_regex": spec_raw, "amount_sign": "credit"}
                    contains = None
                else:
                    spec = {"description_contains": [str(x) for x in (contains or [])], "amount_sign": "credit"}
            else:
                items = [contains] if isinstance(contains, str) else list(contains)
                spec = {"description_contains": [str(x) for x in items], "amount_sign": "credit"}
            label = str(entry.get("label") or f"Income matcher {idx + 1}")
            ruling = {
                "label": label,
                "match_scope": "vendor",
                "match_spec": spec,
                "category_id": income_cat,
                "use_type": "Business",
                "business_pct_bp": 10000,
                "treatment": "ledger",
                "effective_from": f"{y:04d}-01-01",
                "source": "agent",
                "status": "proposed",
                "intake_fact_key": "business.income_matchers",
                "evidence": {
                    "origin": "tax_intake",
                    "intake_fact_key": "business.income_matchers",
                    "intake_fact": _fact_snapshot(income_fact),
                    "fact_value": income_fact.get("value"),
                    "fact_captured_at": _fact_captured_at(income_fact),
                    "snapshot_hash": _fact_hash(income_fact.get("value")),
                },
            }
            _add(ruling, income_fact)

    result = _bulk_create_rulings(
        conn, proposals, op="rulings.propose", commit=commit, reason=reason,
        expect_plan=expect_plan, actor=actor, surface=surface, year=y,
    )
    result.update(year=y, home_office_method=home_method, proposed=result["rulings"])
    return result


def _vendor_family(description: Any) -> str:
    text = str(description or "").lower()
    text = re.sub(r"\d+", " ", text)
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return " ".join(text.split()) or str(description or "").strip().lower()


def propose_rulings_from_uncategorized(
    conn: Any,
    year: int | None = None,
    *,
    limit: int = 25,
) -> dict[str, Any]:
    """Cluster uncategorized / unclassified active transactions by vendor family (read-only)."""
    clusters_map: dict[str, dict[str, Any]] = {}
    if not _table_exists(conn, "transactions"):
        return {"clusters": [], "count": 0}
    sql = (
        "SELECT * FROM transactions WHERE COALESCE(is_active,1)=1 "
        "AND COALESCE(is_payment,0) != 1 "
        "AND (use_type IS NULL OR category_id IS NULL)"
    )
    params: list[Any] = []
    if year is not None:
        sql += " AND date >= ? AND date <= ?"
        params += [f"{int(year):04d}-01-01", f"{int(year):04d}-12-31"]
    sql += " ORDER BY date, id"
    rows = _fetchall(conn, sql, tuple(params))
    linked: set[str] = set()
    if _table_exists(conn, "transfer_links"):
        for link in _fetchall(conn, "SELECT leg_a_txn_id, leg_b_txn_id FROM transfer_links WHERE status='matched'"):
            for key in ("leg_a_txn_id", "leg_b_txn_id"):
                if link.get(key):
                    linked.add(str(link[key]))
    for txn in rows:
        if str(txn.get("id")) in linked:
            continue
        family = _vendor_family(txn.get("description"))
        cluster = clusters_map.setdefault(family, {
            "vendor_family": family, "count": 0, "sum_cents": 0,
            "sample_ids": [], "sample_descriptions": [], "account_ids": [],
        })
        cluster["count"] += 1
        cluster["sum_cents"] += int(txn.get("amount_cents") or 0)
        if len(cluster["sample_ids"]) < 5:
            cluster["sample_ids"].append(str(txn.get("id")))
        desc = str(txn.get("description") or "")
        if desc and desc not in cluster["sample_descriptions"] and len(cluster["sample_descriptions"]) < 5:
            cluster["sample_descriptions"].append(desc)
        acct = txn.get("account_id")
        if acct and str(acct) not in cluster["account_ids"]:
            cluster["account_ids"].append(str(acct))
    clusters = sorted(clusters_map.values(), key=lambda c: (-c["count"], -abs(c["sum_cents"]), c["vendor_family"]))
    clusters = clusters[: max(0, int(limit))]
    for c in clusters:
        c["account_ids"] = sorted(c["account_ids"])
    return {"clusters": clusters, "count": len(clusters), "year": year}


# ---------------------------------------------------------------------------
# Export / import / explain
# ---------------------------------------------------------------------------

def export_rulings(conn: Any, *, year: int | None = None) -> dict[str, Any]:
    """Export rulings as a portable payload."""
    rulings = list_rulings(conn, year=year)
    return {"format": "rulings_export_v1", "version": 1, "year": year,
            "rulings": rulings, "count": len(rulings)}


def _bulk_create_rulings(
    conn: Any, items: list[dict[str, Any]], *, op: str, commit: bool,
    reason: str | None, expect_plan: str | None, actor: str, surface: str,
    year: int | None = None,
) -> dict[str, Any]:
    """Validate the entire set before writing; one hash, backup and atomic batch."""
    if commit and not str(reason or "").strip():
        raise ValidationError("reason is required when commit=True")
    public: list[dict[str, Any]] = []
    changes: list[LedgerRowChange] = []
    seen: set[str] = set()
    for item in items:
        normalized = _normalize_ruling(item)
        ack_vendors = None
        bp = normalized.get("business_pct_bp")
        if normalized.get("match_scope") == "category" and bp is not None and 0 < bp < 10000:
            ack_vendors = compute_vendors_ack_hash(_matched_vendors_for_ruling(conn, normalized, year))
        preview = create_ruling(conn, normalized, year=year, ack_vendors=ack_vendors)
        ruling = preview["ruling"]
        rid = ruling["id"]
        if rid in seen:
            raise ValidationError(f"duplicate ruling id in payload: {rid}")
        seen.add(rid)
        row = {k: ruling[k] for k in _RULING_FIELDS if k in ruling}
        row["match_spec"] = _dump_json(row["match_spec"])
        row["evidence"] = _dump_json(row.get("evidence"))
        changes.append(LedgerRowChange(table_name="rulings", row_pk=rid, old=None, new=row))
        public.append(ruling)
    plan = LedgerPlan(op=op, reason=reason, rows=changes)
    result = _finish(conn, plan, commit=commit, expect_plan=expect_plan,
                     actor=actor, surface=surface, next_command=None,
                     extra={"rulings": public, "count": len(public)})
    if commit:
        _stamp_confirmed_at(conn, [r["id"] for r in public if r["status"] == "active"])
    return result


def import_rulings(
    conn: Any,
    payload: Any,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "user",
    surface: str = "cli",
) -> dict[str, Any]:
    """Import rulings exported by :func:`export_rulings`; preview by default."""
    if isinstance(payload, Mapping):
        items = payload.get("rulings") or []
    elif isinstance(payload, list):
        items = payload
    else:
        raise ValidationError("import payload must be a rulings export object or list")
    if not isinstance(items, list):
        raise ValidationError("rulings must be a list")
    candidates: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            raise ValidationError("each imported ruling must be an object")
        data = {k: item[k] for k in _RULING_FIELDS if k in item}
        rid = _ruling_id(_normalize_ruling(data))
        if rid and _fetchone(conn, "SELECT id FROM rulings WHERE id=?", (str(rid),)):
            skipped.append({"ruling_id": str(rid), "reason": "already_exists"})
            continue
        if data.get("source") in ("agent", "migrated_yaml") and data.get("status") == "active":
            data["status"] = "proposed"
            data["confirmed_at"] = None
        candidates.append(data)
    result = _bulk_create_rulings(
        conn, candidates, op="rulings.import", commit=commit, reason=reason,
        expect_plan=expect_plan, actor=actor, surface=surface,
    )
    result.update(imported=result["rulings"],
                  imported_ids=[r["id"] for r in result["rulings"]], skipped=skipped)
    return result


def explain_ruling_for_txn(conn: Any, txn_id: str) -> dict[str, Any]:
    """Explain ruling precedence for one transaction."""
    if not _table_exists(conn, "transactions"):
        raise ValidationError(f"unknown transaction: {txn_id!r}")
    txn = _fetchone(conn, "SELECT * FROM transactions WHERE id=?", (str(txn_id),))
    if txn is None:
        raise ValidationError(f"unknown transaction: {txn_id!r}")
    all_rulings: list[dict[str, Any]] = []
    if _table_exists(conn, "rulings"):
        all_rulings = _fetchall(conn, "SELECT * FROM rulings WHERE status IN ('active','proposed') ORDER BY id")
    parsed: list[dict[str, Any]] = []
    for r in all_rulings:
        r = dict(r)
        r["match_spec"] = _parse_json(r.get("match_spec"), {})
        r["evidence"] = _parse_json(r.get("evidence"), None)
        parsed.append(r)
    candidates = [r for r in parsed if _ruling_matches_txn(r, txn, conn)]

    def _sorted(rs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = sorted(rs, key=lambda r: str(r.get("id") or ""))
        out = sorted(out, key=lambda r: str(r.get("effective_from") or ""), reverse=True)
        out = sorted(out, key=lambda r: -int(r.get("priority") or 0))
        out = sorted(out, key=lambda r: _SCOPE_RANK.get(str(r.get("match_scope")), 99))
        return out

    year = int(str(txn["date"])[:4])
    eligible = any(str(t["id"]) == str(txn_id) for t in _candidate_txns(conn, year))
    reviewed_override = int(txn.get("is_reviewed") or 0) == 1 and str(txn.get("category_source") or "") == "user"
    treatments: dict[str, dict[str, Any]] = {}
    matches: list[dict[str, Any]] = []
    for treatment in ("ledger", "filing_adjustment"):
        ordered = _sorted([r for r in candidates if r.get("treatment") == treatment])
        # Use the apply evaluator so eligibility, protected edits, precedence
        # and conflicts cannot diverge between explain and either treatment.
        evaluated = _evaluate(conn, year, treatment) if eligible else {"matches": [], "conflicts": []}
        winning_match = next((m for m in evaluated["matches"] if m["txn_id"] == str(txn_id)), None)
        winning_id = winning_match["ruling_id"] if winning_match else None
        conflicts = [c for c in evaluated["conflicts"] if c["txn_id"] == str(txn_id)]
        treatment_matches: list[dict[str, Any]] = []
        for idx, r in enumerate(ordered):
            treatment_matches.append({
                "ruling_id": str(r["id"]), "id": str(r["id"]), "label": r.get("label"),
                "status": r.get("status"), "match_scope": r.get("match_scope"),
                "priority": int(r.get("priority") or 0), "effective_from": r.get("effective_from"),
                "precedence_rank": idx,
                "eligible": eligible and not reviewed_override and r.get("status") == "active",
                "is_winner": str(r["id"]) == winning_id,
                "outcome": _effective_outcome(r),
                "business_pct_bp": r.get("business_pct_bp"), "use_type": r.get("use_type"),
                "category_id": r.get("category_id"), "treatment": treatment,
            })
        winner_public = next((m for m in treatment_matches if m["is_winner"]), None)
        if not eligible:
            reason_text = "transaction is excluded from ruling application (payment, matched transfer, inactive row, or split child)"
        elif reviewed_override:
            reason_text = "reviewed user edit overrides all rulings for this transaction"
        elif conflicts:
            reason_text = "equal-precedence active rulings conflict; no ruling wins"
        elif winner_public is not None:
            active_count = sum(r.get("status") == "active" for r in ordered)
            reason_text = (
                f"ruling {winning_id} wins by precedence "
                f"(scope={winner_public.get('match_scope')}, priority={winner_public['priority']}, "
                f"effective_from={winner_public.get('effective_from')}) over {active_count - 1} other active match(es)"
            )
        elif ordered:
            reason_text = "only proposed rulings match; none wins until confirmed"
        else:
            reason_text = "no active or proposed ruling matches this transaction"
        treatments[treatment] = {
            "matches": treatment_matches,
            "precedence_order": [m["ruling_id"] for m in treatment_matches],
            "winner": winner_public, "winning_ruling_id": winning_id,
            "reason": reason_text, "conflicts": conflicts,
        }
        matches.extend(treatment_matches)
    ledger = treatments["ledger"]
    winner_treatment = ledger
    if (
        ledger["winner"] is None
        and not ledger["conflicts"]
        and treatments["filing_adjustment"]["winner"] is not None
    ):
        winner_treatment = treatments["filing_adjustment"]
    return {
        "txn_id": str(txn_id), "transaction_id": str(txn_id),
        "transaction": {"id": str(txn.get("id")), "date": txn.get("date"),
                        "description": txn.get("description"), "amount_cents": txn.get("amount_cents"),
                        "account_id": txn.get("account_id"), "category_id": txn.get("category_id"),
                        "use_type": txn.get("use_type"), "is_reviewed": txn.get("is_reviewed"),
                        "category_source": txn.get("category_source")},
        "matches": matches,
        "precedence_order": [m["ruling_id"] for m in matches],
        # Fall back to an independent filing winner only without a ledger conflict.
        "winner": winner_treatment["winner"],
        "winning_ruling_id": winner_treatment["winning_ruling_id"],
        "reason": winner_treatment["reason"],
        "reviewed_user_override": reviewed_override,
        "protected": reviewed_override,
        "eligible": eligible,
        "conflicts": ledger["conflicts"],
        "treatments": treatments,
    }
