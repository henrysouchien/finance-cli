"""Tax intake: question catalog evaluation, answer validation, rollover, profile handlers.

``tax_profile`` owns the fact store; this package owns what may be asked, what an answer
must look like (type, enum, ``evidence_required``, ExpensePolicyV1) and how facts roll
forward to the next year. Mutating operations preview by default and write only on
``commit=True``; the CLI handlers additionally require ``--reason`` with ``--commit``.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from .. import tax_profile
from ..advisory.tax_tables import default_prep_year
from ..exceptions import ValidationError
from ..ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, resolve_backup
from .questions import QUESTIONS, QUESTIONS_BY_KEY, SECTIONS

HOME_OFFICE_EXPENSE_FAMILIES = frozenset(
    {
        "home_rent",
        "home_utilities",
        "rent",
        "utilities",
        "home_internet",
        "mortgage_interest",
        "property_tax",
        "homeowners_insurance",
    }
)
# Subset of the home-office families that is double counted if booked as a ledger split
# while a home-office method is set (decision TAXPREP-HOME-RENT-UTILITIES).
_HOME_RENT_UTILITY_FAMILIES = frozenset({"home_rent", "home_utilities", "rent", "utilities"})
VALID_MATCH_KINDS = ("vendor", "category", "description_regex", "account", "merchant")
VALID_TREATMENTS = ("ledger", "filing_adjustment")
HOME_OFFICE_METHOD_KEY = "home_office.method"

MAX_QUESTIONS_PER_TURN = 8
EXPENSE_POLICY_PREFIX = "expense_policy."
INCOME_MATCHERS_KEY = "business.income_matchers"

# Money/financial facts that change every year and must never be reused unverified
# after rollover; they are asked as fresh deltas on the new year instead.
VOLATILE_MONEY_FACT_KEYS = frozenset(
    {
        "income.w2_wages_cents",
        "health.insurance_monthly_cents",
        "health.premiums_paid",
        "business.analysis_salary_override_cents",
        "identity.extension_filed",
        "institutions.inventory_confirmed",
        "assets.digital_assets",
        "business.other_income_types",
        "home_office.same_space_as_prior_year",
    }
)

_VALUELESS_STATUSES = frozenset({"unknown", "declined"})
_APPLIES_IF_STATUSES = frozenset({"asserted", "attested", "derived", "needs_reconfirm"})
_POLICY_KEYS = frozenset(
    {"match_kind", "match_spec", "business_pct_bp", "treatment", "category", "schedule_c_line", "rationale"}
)
_MATCHER_KEYS = frozenset({"match_kind", "match_spec", "rationale"})
_POLICY_NEXT_COMMAND = (
    "finance_cli tax profile set expense_policy.<family> "
    "'{\"match_kind\":\"vendor\",\"match_spec\":\"<VENDOR>\",\"business_pct_bp\":5000,"
    "\"rationale\":\"<why>\"}' --commit --reason <reason>"
)


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


def _intake_next_command(tax_year: int) -> str:
    return f"finance_cli tax intake next --year {tax_year}"


def _error(
    message: str,
    *,
    next_command: str,
    error_code: str = "invalid_fact",
    context: dict[str, Any] | None = None,
) -> ValidationError:
    exc = ValidationError(message, error_code=error_code, next_steps=[next_command], context=context)
    exc.next_command = next_command  # type: ignore[attr-defined]
    return exc


def _policy_error(message: str) -> ValidationError:
    return _error(message, next_command=_POLICY_NEXT_COMMAND, error_code="invalid_expense_policy")


def _require_reason(reason: str | None, *, next_command: str) -> str:
    text = str(reason or "").strip()
    if not text:
        raise _error("--reason is required with --commit", next_command=next_command, error_code="missing_reason")
    return text


def _validate_year(value: Any, *, flag: str = "--year") -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 2000 <= value <= 2100:
        raise _error(
            f"{flag} must be an integer between 2000 and 2100",
            next_command="finance_cli tax intake next --year 2025",
            error_code="invalid_year",
        )
    return value


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# ExpensePolicyV1 and income-matcher validation (contract C3)
# ---------------------------------------------------------------------------


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_match(entry: dict[str, Any], *, label: str, error=_policy_error) -> None:
    kind = entry.get("match_kind")
    if kind not in VALID_MATCH_KINDS:
        raise error(f"{label}.match_kind must be one of {', '.join(VALID_MATCH_KINDS)}; got {kind!r}")
    spec = entry.get("match_spec")
    if isinstance(spec, str):
        valid_spec = bool(spec.strip())
    elif isinstance(spec, (list, dict)):
        valid_spec = bool(spec)
    else:
        valid_spec = False
    if not valid_spec:
        raise error(f"{label}.match_spec must be a non-empty string, list or object")


def normalize_and_validate_expense_policy(
    fact_key: str,
    value: Any,
    *,
    home_office_method: str | None = None,
) -> dict[str, Any]:
    """Validate an ``expense_policy.<family>`` value and return its normalized ExpensePolicyV1.

    ``personal_only`` is ``business_pct_bp == 0``. ``treatment`` defaults from
    ``home_office_method``: a home-office-family policy becomes ``filing_adjustment`` when a
    method is set, otherwise ``ledger``.
    """
    if not isinstance(fact_key, str) or not fact_key.startswith(EXPENSE_POLICY_PREFIX):
        raise _policy_error(f"expense policy fact_key must start with {EXPENSE_POLICY_PREFIX!r}; got {fact_key!r}")
    family = fact_key[len(EXPENSE_POLICY_PREFIX) :]
    if not family.strip():
        raise _policy_error(f"{fact_key} needs a non-empty family slug after {EXPENSE_POLICY_PREFIX!r}")
    if not isinstance(value, dict):
        raise _policy_error(f"{fact_key} value must be an ExpensePolicyV1 object")
    unknown = sorted(set(value) - _POLICY_KEYS)
    if unknown:
        raise _policy_error(
            f"{fact_key} has unknown ExpensePolicyV1 field(s): {', '.join(unknown)}; "
            f"allowed: {', '.join(sorted(_POLICY_KEYS))}"
        )
    _validate_match(value, label=fact_key)

    bp = value.get("business_pct_bp")
    if not _is_int(bp) or not 0 <= bp <= 10000:
        raise _policy_error(f"{fact_key}.business_pct_bp must be an integer in 0..10000 (0 means personal only)")

    rationale = value.get("rationale")
    if not isinstance(rationale, str) or not rationale.strip():
        raise _policy_error(f"{fact_key}.rationale must be a non-empty string")

    explicit = value.get("treatment")
    if explicit is not None and explicit not in VALID_TREATMENTS:
        raise _policy_error(f"{fact_key}.treatment must be one of {', '.join(VALID_TREATMENTS)}; got {explicit!r}")

    method_is_set = home_office_method in ("simplified", "actual")
    if explicit is None:
        is_home_family = family in HOME_OFFICE_EXPENSE_FAMILIES or str(value.get("schedule_c_line")) == "30"
        treatment = "filing_adjustment" if is_home_family and method_is_set else "ledger"
    else:
        treatment = explicit
        if treatment == "ledger" and method_is_set and bp > 0 and family in _HOME_RENT_UTILITY_FAMILIES:
            raise _policy_error(
                f"{fact_key}: home rent/utilities must use treatment='filing_adjustment' when "
                f"home_office.method is set ({home_office_method}); a ledger split would double count "
                "the home-office deduction"
            )

    return {
        "match_kind": value["match_kind"],
        "match_spec": value["match_spec"],
        "business_pct_bp": int(bp),
        "treatment": treatment,
        "category": value.get("category"),
        "schedule_c_line": value.get("schedule_c_line"),
        "rationale": rationale,
    }


def validate_income_matchers(value: Any) -> list[dict[str, Any]]:
    """Validate ``business.income_matchers``: a list of ``{match_kind, match_spec, rationale}``."""

    def error(message: str) -> ValidationError:
        return _error(
            message,
            next_command=(
                "finance_cli tax intake answer --facts "
                "'[{\"fact_key\":\"business.income_matchers\",\"value\":[{\"match_kind\":\"description_regex\","
                "\"match_spec\":\"<PATTERN>\",\"rationale\":\"<why>\"}]}]' --commit --reason <reason>"
            ),
            error_code="invalid_income_matchers",
        )

    if not isinstance(value, list):
        raise error(f"{INCOME_MATCHERS_KEY} value must be a list of {{match_kind, match_spec, rationale}}")
    normalized: list[dict[str, Any]] = []
    for index, entry in enumerate(value):
        label = f"{INCOME_MATCHERS_KEY}[{index}]"
        if not isinstance(entry, dict):
            raise error(f"{label} must be an object")
        unknown = sorted(set(entry) - _MATCHER_KEYS)
        if unknown:
            raise error(f"{label} has unknown field(s): {', '.join(unknown)}")
        _validate_match(entry, label=label, error=error)
        rationale = entry.get("rationale")
        if not isinstance(rationale, str) or not rationale.strip():
            raise error(f"{label}.rationale must be a non-empty string")
        normalized.append(
            {"match_kind": entry["match_kind"], "match_spec": entry["match_spec"], "rationale": rationale}
        )
    return normalized


# ---------------------------------------------------------------------------
# Catalog evaluation
# ---------------------------------------------------------------------------


def _condition_holds(condition: dict[str, Any], values: dict[str, Any]) -> bool:
    key = condition["fact_key"]
    if key not in values:
        return False
    actual = values[key]
    op = condition["op"]
    expected = condition.get("value")
    if op == "==":
        return actual == expected
    if op == "!=":
        return actual != expected
    if op == "in":
        return actual in expected
    if op == "truthy":
        return bool(actual)
    raise ValueError(f"unknown applies_if op {op!r}")


def _applies(question: dict[str, Any], values: dict[str, Any]) -> bool:
    return all(_condition_holds(condition, values) for condition in question["applies_if"])


def _applies_if_values(facts: list[dict[str, Any]]) -> dict[str, Any]:
    return {fact["fact_key"]: fact["value"] for fact in facts if fact["status"] in _APPLIES_IF_STATUSES}


def _pending_item(question: dict[str, Any], live: dict[str, Any] | None) -> dict[str, Any]:
    item: dict[str, Any] = {
        "fact_key": question["fact_key"],
        "section": question["section"],
        "prompt": question["prompt_plain"],
        "why_it_matters": question["why_it_matters"],
        "answer_type": question["answer_type"],
        "options": question["options"],
        "reuse": question["reuse"],
        "evidence_required": question["evidence_required"],
    }
    if live is not None:
        item["status"] = "needs_reconfirm"
        item["prior_value"] = live["value"]
    return item


def next_questions(
    conn,
    tax_year: int,
    *,
    section: str | None = None,
    limit: int = MAX_QUESTIONS_PER_TURN,
) -> dict[str, Any]:
    """Return the next batch (at most ``limit`` <= 8) of unanswered applicable questions."""
    _validate_year(tax_year)
    if section is not None and section not in SECTIONS:
        raise _error(
            f"section must be one of {', '.join(SECTIONS)}; got {section!r}",
            next_command=_intake_next_command(tax_year),
            error_code="invalid_section",
        )
    if not _is_int(limit) or limit < 1:
        raise _error("limit must be a positive integer", next_command=_intake_next_command(tax_year), error_code="invalid_limit")
    limit = min(limit, MAX_QUESTIONS_PER_TURN)

    facts = tax_profile.list_facts(conn, tax_year)
    live = {fact["fact_key"]: fact for fact in facts}
    values = _applies_if_values(facts)

    section_rank = {name: index for index, name in enumerate(SECTIONS)}
    applicable = [
        question
        for question in QUESTIONS
        if (section is None or question["section"] == section) and _applies(question, values)
    ]
    applicable.sort(key=lambda question: section_rank[question["section"]])  # stable: keeps catalog order

    pending: list[dict[str, Any]] = []
    answered = 0
    for question in applicable:
        fact = live.get(question["fact_key"])
        if fact is None:
            pending.append(_pending_item(question, None))
        elif fact["status"] == "needs_reconfirm":
            pending.append(_pending_item(question, fact))
        else:
            answered += 1

    batch = pending[:limit]
    grouped: list[dict[str, Any]] = []
    for item in batch:
        if not grouped or grouped[-1]["section"] != item["section"]:
            grouped.append(
                {
                    "section": item["section"],
                    "fact_keys": [],
                    "remaining_in_section": sum(1 for other in pending if other["section"] == item["section"]),
                }
            )
        grouped[-1]["fact_keys"].append(item["fact_key"])

    return {
        "tax_year": tax_year,
        "pending": batch,
        "sections": grouped,
        "answered": answered,
        "remaining": len(pending),
        "done": not pending,
    }


# ---------------------------------------------------------------------------
# Answer validation
# ---------------------------------------------------------------------------


def _validate_answer_type(question: dict[str, Any], value: Any, *, tax_year: int) -> None:
    fact_key = question["fact_key"]
    answer_type = question["answer_type"]
    next_command = _intake_next_command(tax_year)

    def fail(expectation: str) -> ValidationError:
        return _error(f"{fact_key} expects {expectation}; got {value!r}", next_command=next_command, error_code="invalid_answer")

    if answer_type == "bool":
        ok = isinstance(value, bool)
    elif answer_type == "enum":
        allowed = [option["value"] for option in question["options"]]
        if value not in allowed or isinstance(value, bool):
            raise fail(f"one of {', '.join(map(str, allowed))}")
        return
    elif answer_type in ("int_cents", "int"):
        ok = _is_int(value) and value >= 0
    elif answer_type == "bp":
        ok = _is_int(value) and 0 <= value <= 10000
    elif answer_type == "text":
        ok = isinstance(value, str) and bool(value.strip())
    elif answer_type == "list":
        ok = isinstance(value, list)
    elif answer_type == "object":
        ok = isinstance(value, dict)
    else:  # pragma: no cover - catalog is static data
        raise ValueError(f"unknown answer_type {answer_type!r}")
    if not ok:
        raise fail(f"a {answer_type} value")


def _is_attested(value: Any, status: str, evidence: Any) -> bool:
    if status == "attested":
        return True
    if isinstance(evidence, dict) and evidence.get("attested") is True:
        return True
    return isinstance(value, dict) and value.get("attested") is True


def _home_office_method(conn, tax_year: int, batch: dict[str, dict[str, Any]]) -> str | None:
    item = batch.get(HOME_OFFICE_METHOD_KEY)
    if item is not None:
        status = item.get("status") or "asserted"
        value = item.get("value")
        if status not in _VALUELESS_STATUSES and isinstance(value, str):
            return value
        if status in _VALUELESS_STATUSES:
            return None
    fact = tax_profile.get_fact(conn, tax_year, HOME_OFFICE_METHOD_KEY)
    if fact is not None and fact["status"] not in _VALUELESS_STATUSES and isinstance(fact["value"], str):
        return fact["value"]
    return None


def _validate_item(
    conn,
    tax_year: int,
    item: dict[str, Any],
    *,
    home_office_method: str | None,
    strict_catalog: bool,
) -> dict[str, Any]:
    """Validate one ``{fact_key, value, status?, evidence?}``; return the normalized write.

    Raises ValidationError carrying ``next_command`` on any problem.
    """
    next_command = _intake_next_command(tax_year)
    fact_key = item.get("fact_key")
    if not isinstance(fact_key, str) or not fact_key.strip():
        raise _error("fact_key must be a non-empty string", next_command=next_command)
    status = item.get("status") or "asserted"
    value = item.get("value")
    evidence = item.get("evidence")
    valueless = status in _VALUELESS_STATUSES

    question = QUESTIONS_BY_KEY.get(fact_key)
    is_policy = fact_key.startswith(EXPENSE_POLICY_PREFIX)
    if strict_catalog and question is None and not is_policy:
        raise _error(
            f"{fact_key} is not an intake question; ask `tax intake next` for valid keys "
            "(or use `tax profile set` for non-intake facts)",
            next_command=next_command,
            error_code="unknown_fact_key",
        )

    normalized = value
    if not valueless:
        if is_policy:
            normalized = normalize_and_validate_expense_policy(fact_key, value, home_office_method=home_office_method)
        elif fact_key == INCOME_MATCHERS_KEY:
            normalized = validate_income_matchers(value)
        elif question is not None:
            _validate_answer_type(question, value, tax_year=tax_year)
        if question is not None and question["evidence_required"] == "attest" and not _is_attested(value, status, evidence):
            raise _error(
                f"{fact_key} requires attestation: answer with status 'attested' or evidence {{\"attested\": true}}",
                next_command=(
                    f"finance_cli tax intake answer --year {tax_year} "
                    f"--facts '[{{\"fact_key\":\"{fact_key}\",\"value\":true,\"status\":\"attested\"}}]' "
                    "--commit --reason <reason>"
                ),
                error_code="attestation_required",
            )
    tax_profile.validate_fact_value(conn, tax_year, fact_key, normalized, status=status, evidence=evidence)
    return {"fact_key": fact_key, "value": normalized, "status": status, "evidence": evidence}


def _rejection(exc: ValidationError, fact_key: Any, tax_year: int) -> dict[str, Any]:
    steps = getattr(exc, "next_steps", None)
    next_command = getattr(exc, "next_command", None) or (steps[0] if steps else _intake_next_command(tax_year))
    return {"fact_key": fact_key, "reason": str(exc), "next_command": next_command}


def _live_snapshot(conn, tax_year: int, fact_key: str) -> dict[str, Any] | None:
    fact = tax_profile.get_fact(conn, tax_year, fact_key)
    return None if fact is None else {"value": fact["value"], "status": fact["status"]}


def answer_questions(
    conn,
    tax_year: int,
    facts_input: list[dict[str, Any]],
    *,
    commit: bool = False,
    reason: str | None = None,
    source: str = "user",
) -> dict[str, Any]:
    """Validate answers; write them atomically only on ``commit`` and only when none is rejected."""
    _validate_year(tax_year)
    if not isinstance(facts_input, list):
        raise _error(
            "facts must be a JSON list of {fact_key, value, status?, evidence?}",
            next_command=_intake_next_command(tax_year),
            error_code="invalid_facts",
        )

    batch: dict[str, dict[str, Any]] = {
        item["fact_key"]: item for item in facts_input if isinstance(item, dict) and isinstance(item.get("fact_key"), str)
    }
    method = _home_office_method(conn, tax_year, batch)

    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in facts_input:
        fact_key = item.get("fact_key") if isinstance(item, dict) else None
        try:
            if not isinstance(item, dict):
                raise _error("each fact must be an object", next_command=_intake_next_command(tax_year))
            if fact_key in seen:
                raise _error(
                    f"{fact_key} appears more than once in this batch",
                    next_command=_intake_next_command(tax_year),
                    error_code="duplicate_fact_key",
                )
            valid.append(_validate_item(conn, tax_year, item, home_office_method=method, strict_catalog=True))
            seen.add(fact_key)
        except ValidationError as exc:
            rejected.append(_rejection(exc, fact_key, tax_year))

    plan = LedgerPlan(
        op="tax.intake.answer",
        selector={"tax_year": tax_year},
        reason=reason,
        rows=[
            {
                "table": "tax_profile",
                "pk": f"{tax_year}:{entry['fact_key']}",
                "old": _live_snapshot(conn, tax_year, entry["fact_key"]),
                "new": {"value": entry["value"], "status": entry["status"]},
            }
            for entry in valid
        ],
    )
    base_extra: dict[str, Any] = {"tax_year": tax_year, "rejected": rejected, "reason": reason}

    if not commit:
        commit_command = (
            f"finance_cli tax intake answer --year {tax_year} --facts '{json.dumps(facts_input, separators=(',', ':'))}' "
            "--commit --reason <reason>"
        )
        return canonical_mutation_envelope(
            dry_run=True,
            would_change=len(valid),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=_intake_next_command(tax_year) if rejected else commit_command,
            extra={**base_extra, "would_write": valid, "commit_blocked": bool(rejected), "side_effects": []},
        )

    if rejected:
        return canonical_mutation_envelope(
            dry_run=False,
            would_change=0,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=rejected[0]["next_command"],
            extra={**base_extra, "written": [], "side_effects": []},
        )

    answered_at = _now()
    written: list[dict[str, Any]] = []
    backup_path = resolve_backup(conn)
    applied: list[dict] = []
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        for entry in valid:
            fact = tax_profile.set_fact(
                conn,
                tax_year,
                entry["fact_key"],
                entry["value"],
                status=entry["status"],
                source=source,
                evidence=entry["evidence"],
                answered_at=answered_at,
                commit=False,
                applied_rows=applied,
            )
            written.append(
                {
                    "id": fact["id"],
                    "fact_key": fact["fact_key"],
                    "value": fact["value"],
                    "status": fact["status"],
                    "source": fact["source"],
                }
            )
        batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return canonical_mutation_envelope(
        dry_run=False,
        would_change=len(written),
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=backup_path,
        next_command=_intake_next_command(tax_year),
        extra={**base_extra, "written": written, "side_effects": ["tax_profile"] if written else []},
    )


# ---------------------------------------------------------------------------
# Rollover
# ---------------------------------------------------------------------------


def rollover_intake(
    conn,
    from_year: int,
    to_year: int,
    *,
    commit: bool = False,
    reason: str | None = None,
) -> dict[str, Any]:
    """Copy ``from_year`` facts into ``to_year`` so the next intake asks only deltas.

    ``sticky`` -> ``asserted``; ``reconfirm`` -> ``needs_reconfirm`` (both ``source='prior_year'``);
    ``volatile`` and valueless (unknown/declined) facts are left unanswered. A fact that was
    itself unconfirmed (``needs_reconfirm``) stays unconfirmed whatever its reuse mode.
    """
    _validate_year(from_year, flag="--from")
    _validate_year(to_year, flag="--to")
    if from_year == to_year:
        raise _error(
            "from and to years must differ",
            next_command=f"finance_cli tax intake rollover --from {to_year - 1} --to {to_year}",
            error_code="invalid_year_range",
        )

    existing = {fact["fact_key"]: fact for fact in tax_profile.list_facts(conn, to_year)}
    to_copy: list[dict[str, Any]] = []
    skipped_volatile: list[str] = []
    skipped_valueless: list[str] = []
    skipped_existing: list[str] = []
    unchanged: list[str] = []
    for fact in tax_profile.list_facts(conn, from_year):
        fact_key = fact["fact_key"]
        question = QUESTIONS_BY_KEY.get(fact_key)
        if question is not None:
            reuse = question["reuse"]
        elif fact_key in VOLATILE_MONEY_FACT_KEYS or fact_key.endswith("_cents"):
            reuse = "volatile"
        else:
            reuse = "reconfirm"
        if reuse == "volatile":
            skipped_volatile.append(fact_key)
            continue
        if fact["status"] in _VALUELESS_STATUSES:
            skipped_valueless.append(fact_key)
            continue
        status = "asserted" if reuse == "sticky" and fact["status"] != "needs_reconfirm" else "needs_reconfirm"
        current = existing.get(fact_key)
        if current is not None:
            if current["source"] != "prior_year":
                skipped_existing.append(fact_key)
                continue
            if current["value"] == fact["value"] and current["status"] == status:
                unchanged.append(fact_key)
                continue
        to_copy.append(
            {
                "fact_key": fact_key,
                "value": fact["value"],
                "status": status,
                "source": "prior_year",
                "reuse": reuse,
                "prior_status": fact["status"],
                "prior_fact_id": fact["id"],
            }
        )

    plan = LedgerPlan(
        op="tax.intake.rollover",
        selector={"from_year": from_year, "to_year": to_year},
        reason=reason,
        rows=[
            {
                "table": "tax_profile",
                "pk": f"{to_year}:{item['fact_key']}",
                "old": _live_snapshot(conn, to_year, item["fact_key"]),
                "new": {"value": item["value"], "status": item["status"]},
            }
            for item in to_copy
        ],
    )
    base_extra: dict[str, Any] = {
        "from_year": from_year,
        "to_year": to_year,
        "skipped_volatile": skipped_volatile,
        "skipped_valueless": skipped_valueless,
        "skipped_existing": skipped_existing,
        "unchanged": unchanged,
        "reason": reason,
    }

    if not commit:
        return canonical_mutation_envelope(
            dry_run=True,
            would_change=len(to_copy),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=(
                f"finance_cli tax intake rollover --from {from_year} --to {to_year} --commit --reason <reason>"
            ),
            extra={**base_extra, "would_copy": to_copy, "side_effects": []},
        )

    copied: list[dict[str, Any]] = []
    backup_path = resolve_backup(conn)
    applied: list[dict] = []
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        for item in to_copy:
            fact = tax_profile.set_fact(
                conn,
                to_year,
                item["fact_key"],
                item["value"],
                status=item["status"],
                source="prior_year",
                evidence={
                    "rolled_over_from": from_year,
                    "prior_fact_id": item["prior_fact_id"],
                    "prior_status": item["prior_status"],
                },
                commit=False,
                applied_rows=applied,
            )
            copied.append(
                {"id": fact["id"], "fact_key": fact["fact_key"], "status": fact["status"], "reuse": item["reuse"]}
            )
        batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return canonical_mutation_envelope(
        dry_run=False,
        would_change=len(copied),
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=backup_path,
        next_command=_intake_next_command(to_year),
        extra={**base_extra, "copied": copied, "side_effects": ["tax_profile"] if copied else []},
    )


# ---------------------------------------------------------------------------
# CLI / MCP handlers
# ---------------------------------------------------------------------------


def _year_arg(args) -> int:
    year = getattr(args, "year", None)
    return default_prep_year() if year is None else _validate_year(year)


def _parse_json_arg(raw: Any, *, flag: str, next_command: str) -> Any:
    if not isinstance(raw, str):
        return raw
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise _error(f"{flag} is not valid JSON: {exc}", next_command=next_command, error_code="invalid_json") from exc


def _mutation_result(data: dict[str, Any], *, label: str, summary: dict[str, Any], detail: str) -> dict[str, Any]:
    rejected = data.get("rejected") or []
    result: dict[str, Any] = {
        "data": data,
        "summary": {"dry_run": data["dry_run"], "would_change": data["would_change"], **summary},
        "cli_report": (
            f"{label}: {'preview' if data['dry_run'] else 'committed'}, {detail}"
            + ("; no changes written" if data["dry_run"] else "")
            + (f". Next: {data['next']}" if data.get("next") else "")
        ),
    }
    if rejected:
        result["status"] = "partial_error"
    return result


def _intake_next_report(year: int, data: dict[str, Any]) -> str:
    lines = [
        f"tax intake next TY{year}: {len(data['pending'])} question(s) this turn, "
        f"{data['remaining']} remaining, {data['answered']} answered"
        + (" (done)" if data["done"] else "")
    ]
    section = None
    for item in data["pending"]:
        if item["section"] != section:
            section = item["section"]
            lines.append(f"\n[{section}]")
        lines.append(f"- {item['fact_key']} ({item['answer_type']}): {item['prompt']}")
        if item.get("status") == "needs_reconfirm":
            lines.append(f"    reconfirm; current answer: {json.dumps(item.get('prior_value'))}")
        if item["options"]:
            lines.append("    options: " + ", ".join(f"{option['value']} ({option['label']})" for option in item["options"]))
    if data["pending"]:
        lines.append(
            f"\nAnswer: finance_cli tax intake answer --year {year} "
            "--facts '[{\"fact_key\": \"<key>\", \"value\": <value>}]'"
        )
    return "\n".join(lines)


def handle_intake_next(args, conn) -> dict[str, Any]:
    year = _year_arg(args)
    limit = getattr(args, "limit", None)
    data = next_questions(
        conn,
        year,
        section=getattr(args, "section", None),
        limit=MAX_QUESTIONS_PER_TURN if limit is None else limit,
    )
    return {
        "data": data,
        "summary": {
            "tax_year": year,
            "pending": len(data["pending"]),
            "remaining": data["remaining"],
            "answered": data["answered"],
            "done": data["done"],
        },
        "cli_report": _intake_next_report(year, data),
    }


def handle_intake_answer(args, conn) -> dict[str, Any]:
    year = _year_arg(args)
    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    raw = getattr(args, "facts", None)
    facts = [] if raw is None else _parse_json_arg(raw, flag="--facts", next_command=_intake_next_command(year))
    if commit:
        reason = _require_reason(
            reason,
            next_command=f"finance_cli tax intake answer --year {year} --facts <json> --commit --reason <reason>",
        )
    data = answer_questions(conn, year, facts, commit=commit, reason=reason, source=getattr(args, "source", None) or "user")
    if not commit and raw is None and getattr(args, "year", None) is None and not data["rejected"]:
        data["commit_command"] = data["next"]
        data["next"] = "finance_cli tax intake answer --commit"
    count = len(data["written"]) if commit else len(data["would_write"])
    return _mutation_result(
        data,
        label=f"tax intake answer TY{year}",
        summary={"written": len(data["written"]) if commit else 0, "rejected": len(data["rejected"])},
        detail=f"{count} fact(s) {'written' if commit else 'would be written'}, {len(data['rejected'])} rejected",
    )


def handle_intake_rollover(args, conn) -> dict[str, Any]:
    to_year = getattr(args, "to_year", None)
    to_year = default_prep_year() if to_year is None else to_year
    from_year = getattr(args, "from_year", None)
    from_year = to_year - 1 if from_year is None else from_year
    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    if commit:
        reason = _require_reason(
            reason,
            next_command=f"finance_cli tax intake rollover --from {from_year} --to {to_year} --commit --reason <reason>",
        )
    data = rollover_intake(conn, from_year, to_year, commit=commit, reason=reason)
    if not commit and getattr(args, "from_year", None) is None and getattr(args, "to_year", None) is None:
        data["commit_command"] = data["next"]
        data["next"] = "finance_cli tax intake rollover --commit"
    count = len(data["copied"]) if commit else len(data["would_copy"])
    return _mutation_result(
        data,
        label=f"tax intake rollover TY{from_year}->TY{to_year}",
        summary={"copied": len(data["copied"]) if commit else 0, "skipped_volatile": len(data["skipped_volatile"])},
        detail=f"{count} fact(s) {'copied' if commit else 'to copy'}, {len(data['skipped_volatile'])} volatile left unanswered",
    )


def _fact_key_arg(args) -> str | None:
    key = getattr(args, "fact_key", None)
    return key if key is not None else getattr(args, "key", None)


def _public_fact(fact: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": fact["id"],
        "tax_year": fact["tax_year"],
        "fact_key": fact["fact_key"],
        "value": fact["value"],
        "status": fact["status"],
        "source": fact["source"],
        "evidence": fact["evidence"],
        "asked_at": fact.get("asked_at"),
        "answered_at": fact.get("answered_at"),
    }


def handle_profile_get(args, conn) -> dict[str, Any]:
    year = _year_arg(args)
    key = _fact_key_arg(args)
    if key is None:
        raise _error(
            "a fact key is required (positional KEY or --fact-key)",
            next_command=f"finance_cli tax profile list --year {year}",
            error_code="missing_fact_key",
        )
    fact = tax_profile.get_fact(conn, year, key)
    return {
        "data": {"tax_year": year, "fact_key": key, "found": fact is not None, "fact": _public_fact(fact) if fact else None},
        "summary": {"tax_year": year, "found": fact is not None},
        "cli_report": (
            f"tax profile get TY{year} {key}: {fact['status']} {json.dumps(fact['value'], sort_keys=True)}"
            if fact
            else f"tax profile get TY{year} {key}: not set"
        ),
    }


def handle_profile_list(args, conn) -> dict[str, Any]:
    year = _year_arg(args)
    prefix = getattr(args, "prefix", None)
    facts = [_public_fact(fact) for fact in tax_profile.list_facts(conn, year, prefix)]
    return {
        "data": {"tax_year": year, "prefix": prefix, "count": len(facts), "facts": facts},
        "summary": {"tax_year": year, "count": len(facts)},
        "cli_report": f"tax profile list TY{year}: {len(facts)} fact(s)"
        + "".join(f"\n- {fact['fact_key']} [{fact['status']}]" for fact in facts),
    }


def _parse_profile_value(key: str, raw: Any) -> Any:
    """CLI values are JSON when they parse as JSON, otherwise the literal string."""
    if not isinstance(raw, str):
        return raw
    question = QUESTIONS_BY_KEY.get(key)
    if question is not None and question["answer_type"] == "text":
        return raw
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def handle_profile_set(args, conn) -> dict[str, Any]:
    year = _year_arg(args)
    key = _fact_key_arg(args)
    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    next_command = f"finance_cli tax profile set --year {year} <key> <value> --commit --reason <reason>"

    if key is None:
        if commit:
            raise _error(
                "a fact key is required (positional KEY or --fact-key)",
                next_command=next_command,
                error_code="missing_fact_key",
            )
        bare_next = "finance_cli tax profile set --commit" if getattr(args, "year", None) is None else next_command
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=0,
            plan_hash=LedgerPlan(op="tax.profile.set", selector={"tax_year": year}).hash,
            batch_id=None,
            backup_path=None,
            next_command=bare_next,
            extra={"tax_year": year, "would_write": [], "rejected": [], "commit_command": next_command, "side_effects": []},
        )
        return _mutation_result(data, label=f"tax profile set TY{year}", summary={}, detail="no fact key given")

    status = getattr(args, "status", None) or "asserted"
    if isinstance(key, str) and key.startswith("prep."):
        raise _error(
            f"{key} is managed by tax prep enable; set it via tax prep enable --year {year} --ack-version v1 --commit",
            next_command=tax_profile.prep_enable_command(year),
            error_code="prep_key_managed_by_prep_enable",
        )
    raw_value = getattr(args, "value_opt", None)
    if raw_value is None:
        raw_value = getattr(args, "value", None)
    if raw_value is None and status not in _VALUELESS_STATUSES:
        raise _error(
            f"{key} requires a value unless --status is unknown or declined",
            next_command=next_command,
            error_code="missing_value",
        )
    value = None if status in _VALUELESS_STATUSES and raw_value is None else _parse_profile_value(key, raw_value)
    evidence = _parse_json_arg(getattr(args, "evidence", None), flag="--evidence", next_command=next_command)

    if status not in _VALUELESS_STATUSES and isinstance(key, str) and key.endswith("_cents"):
        if not (isinstance(value, int) and not isinstance(value, bool) and value >= 0):
            raise _error(
                f"{key} must be an integer number of cents; got {value!r}",
                next_command=next_command,
                error_code="invalid_money_value",
            )

    method = _home_office_method(conn, year, {key: {"value": value, "status": status}})
    entry = _validate_item(
        conn,
        year,
        {"fact_key": key, "value": value, "status": status, "evidence": evidence},
        home_office_method=method,
        strict_catalog=False,
    )
    plan = LedgerPlan(
        op="tax.profile.set",
        selector={"tax_year": year},
        reason=reason,
        rows=[
            {
                "table": "tax_profile",
                "pk": f"{year}:{key}",
                "old": _live_snapshot(conn, year, key),
                "new": {"value": entry["value"], "status": entry["status"]},
            }
        ],
    )
    extra = {"tax_year": year, "rejected": [], "reason": reason}

    if not commit:
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=1,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=f"finance_cli tax profile set --year {year} {key} <value> --commit --reason <reason>",
            extra={**extra, "would_write": [entry], "side_effects": []},
        )
        return _mutation_result(data, label=f"tax profile set TY{year} {key}", summary={}, detail="1 fact would be written")

    _require_reason(reason, next_command=next_command)
    backup_path = resolve_backup(conn)
    applied: list[dict] = []
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        fact = tax_profile.set_fact(
            conn,
            year,
            key,
            entry["value"],
            status=entry["status"],
            source=getattr(args, "source", None) or "user",
            evidence=entry["evidence"],
            answered_at=_now(),
            commit=False,
            applied_rows=applied,
        )
        batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=1,
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=backup_path,
        next_command=None,
        extra={**extra, "written": [_public_fact(fact)], "side_effects": ["tax_profile"]},
    )
    return _mutation_result(data, label=f"tax profile set TY{year} {key}", summary={}, detail="1 fact written")
