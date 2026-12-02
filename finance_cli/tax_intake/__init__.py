"""Tax intake: question catalog evaluation, answer validation, rollover, profile handlers.

``tax_profile`` owns the fact store; this package owns what may be asked, what an answer
must look like (type, enum, ``evidence_required``, ExpensePolicyV1) and how facts roll
forward to the next year. Mutating operations preview by default and write only on
``commit=True``; the CLI handlers additionally require ``--reason`` with ``--commit``.
"""

from __future__ import annotations

import json
import re
import shlex
from datetime import date, datetime, timezone
from typing import Any

from .. import tax_profile, tax_sources
from ..commands.common import default_prep_year
from ..exceptions import ValidationError
from ..ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, reject_placeholder, resolve_backup
from .questions import CLOSEOUT_ONLY_KEYS, QUESTIONS, QUESTIONS_BY_KEY, SECTIONS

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
    reject_placeholder(text)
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


def _applies(question: dict[str, Any], values: dict[str, Any], signals: set[str]) -> bool:
    return all(_condition_holds(condition, values) for condition in question["applies_if"]) and all(
        name in signals for name in question.get("relevant_if", ())
    )


def _applies_if_values(facts: list[dict[str, Any]]) -> dict[str, Any]:
    return {fact["fact_key"]: fact["value"] for fact in facts if fact["status"] in _APPLIES_IF_STATUSES}


# The shipped tax tables carry no earned income credit limits, so this screen is a proxy that only
# decides whether the credit questions are asked; it never decides eligibility. The ceiling sits
# above every TY2025 limit with room for yearly inflation adjustments: the federal credit's highest
# AGI limit is $68,675 (married filing jointly, three or more children; IRS Pub. 596) and
# California's is $32,901 (FTB 3514 booklet).
EIC_SCREEN_AGI_CEILING_CENTS = 7_500_000
_EIC_KEY_RE = re.compile(r"(?:^|[._-])(?:eic|eitc|caleitc|earned_income_credit)(?:[._-]|$)")
_AGI_KEYS = ("agi", "form_1040.agi", "federal.agi")
_NET_PROFIT_KEY = "schedule_c.line_31"


def _usd(cents: int) -> str:
    return f"{'-' if cents < 0 else ''}${abs(cents) / 100:,.2f}"


EIC_SCREEN_REASONS = ("eic_entry_found", "profit_and_agi_under_ceiling", "neither")


def earned_income_credit_screen(conn, tax_year: int) -> dict[str, Any]:
    """Whether the earned income credit questions are asked, and why.

    ``asked`` holds when the frozen payload or the verified readback names an earned income
    credit entry (``reason`` ``eic_entry_found``), or when Schedule C line 31 is positive and AGI
    (read back from the software when present, else line 31 as its proxy) is under
    ``EIC_SCREEN_AGI_CEILING_CENTS`` (``profit_and_agi_under_ceiling``); otherwise ``neither``.
    The figures it used and a plain ``basis`` sentence come with it.
    """
    from .. import tax_review  # noqa: PLC0415 - heavy; only evaluated for the credit questions

    # A ledger without the optional snapshot table has frozen nothing (readiness treats it the same).
    frozen_table = tax_profile._table_exists(conn, "tax_filing_snapshots")  # noqa: SLF001
    snapshot = tax_review._snapshot(conn, tax_year) if frozen_table else None  # noqa: SLF001
    record = tax_review._latest_record(conn, tax_review.ENTRY_VERIFY_OP, tax_year) or {}  # noqa: SLF001
    keys: list[str] = []
    frozen: dict[str, int] = {}
    for entry in ((snapshot or {}).get("payload") or {}).get("entry_payload") or []:
        key = str(entry.get("entry_key", ""))
        keys.append(key)
        if entry.get("kind") == "amount" and _is_int(entry.get("amount_cents")):
            frozen[key] = entry["amount_cents"]
    verify = record.get("verify") or {}
    keys.extend(str(key) for key in verify.get("matched_keys") or [])
    for name in ("mismatched", "missing", "extra"):
        keys.extend(str(item.get("entry_key", "")) for item in verify.get(name) or [])
    software = {str(key): cents for key, cents in (record.get("software_values") or {}).items() if _is_int(cents)}

    credit_keys = sorted({key for key in keys if _EIC_KEY_RE.search(key.lower())})
    net = software.get(_NET_PROFIT_KEY, frozen.get(_NET_PROFIT_KEY))
    agi, agi_source = next(
        ((source[key], name) for name, source in (("readback", software), ("frozen", frozen)) for key in _AGI_KEYS if key in source),
        (None, None),
    )
    # Without an AGI figure, line 31 is the screening proxy for it; it is never reported as AGI.
    screened, screened_as = (agi, f"{agi_source}_agi") if agi is not None else (net, "line_31_proxy")
    profit_under = net is not None and net > 0 and screened is not None and screened < EIC_SCREEN_AGI_CEILING_CENTS
    reason = "eic_entry_found" if credit_keys else "profit_and_agi_under_ceiling" if profit_under else "neither"

    ceiling = _usd(EIC_SCREEN_AGI_CEILING_CENTS)
    if credit_keys:
        basis = f"the return names earned income credit entries ({', '.join(credit_keys)})"
    elif net is None:
        where = "no frozen snapshot yet" if snapshot is None else "none in the frozen figures or readback"
        basis = f"no earned income credit entry and no Schedule C line 31 ({where})"
    elif net <= 0:
        basis = f"no earned income credit entry, and Schedule C line 31 is {_usd(net)} (not above $0)"
    else:
        relation = "under" if profit_under else "at or above"
        compared = (
            f"AGI {'read back from the software' if agi_source == 'readback' else 'in the frozen figures'} is {_usd(agi)}"
            if agi is not None
            else f"no AGI is read back yet, and the screening proxy for AGI (line 31) is {_usd(net)}"
        )
        basis = f"Schedule C line 31 is {_usd(net)} (above $0); {compared}, {relation} the {ceiling} screening ceiling"
    return {
        "asked": reason != "neither",
        "reason": reason,
        "basis": basis,
        "credit_entry_keys": credit_keys,
        "frozen_snapshot_id": (snapshot or {}).get("id"),
        "readback_sha256": record.get("readback_sha256"),
        "line_31_cents": net,
        "agi_cents": agi,
        "agi_source": agi_source,
        "screened_cents": screened,
        "screened_as": screened_as if screened is not None else None,
        "ceiling_cents": EIC_SCREEN_AGI_CEILING_CENTS,
    }


def _ledger_signals(conn, tax_year: int, questions: list[dict[str, Any]]) -> set[str]:
    """Each ``relevant_if`` signal (``questions.LEDGER_SIGNALS``) the given questions name that holds now."""
    needed = {name for question in questions for name in question.get("relevant_if", ())}
    held: set[str] = set()
    if "earned_income_credit_possible" in needed and earned_income_credit_screen(conn, tax_year)["asked"]:
        held.add("earned_income_credit_possible")
    if "year_has_ledger_rows" in needed and conn.execute(
        "SELECT 1 FROM transactions WHERE is_active = 1 AND date >= ? AND date < ? LIMIT 1",
        (f"{tax_year}-01-01", f"{tax_year + 1}-01-01"),
    ).fetchone() is not None:
        held.add("year_has_ledger_rows")
    return held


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
    if question.get("value_shape"):
        item["value_shape"] = question["value_shape"]
    if live is not None:
        item["status"] = "needs_reconfirm"
        item["prior_value"] = live["value"]
    return item


def _unmet_prerequisites(conn, tax_year: int) -> dict[str, dict[str, str]]:
    """Each catalog prerequisite (``questions.PREREQUISITES``) that does not hold yet, with the step that meets it."""
    unmet: dict[str, dict[str, str]] = {}
    if tax_sources.count_sources(conn, tax_year) == 0:
        unmet["tax_sources"] = {
            "reason": f"no institution is recorded for {tax_year} yet",
            "unblock_command": tax_sources.add_source_command(tax_year),
        }
    return unmet


def _blocked_item(question: dict[str, Any], prerequisite: str, unmet: dict[str, str]) -> dict[str, Any]:
    return {
        "fact_key": question["fact_key"],
        "section": question["section"],
        "prompt": question["prompt_plain"],
        "waiting_on": prerequisite,
        "reason": unmet["reason"],
        "unblock_command": unmet["unblock_command"],
    }


def next_questions(
    conn,
    tax_year: int,
    *,
    section: str | None = None,
    limit: int = MAX_QUESTIONS_PER_TURN,
    return_only: bool = False,
) -> dict[str, Any]:
    """Return the next batch (at most ``limit`` <= 8) of unanswered applicable questions.

    A question whose ``requires`` prerequisite does not hold yet is not asked; it is listed under
    ``blocked`` with the command that unblocks it, and still counts toward ``remaining``. A question
    whose ``relevant_if`` ledger signal does not hold is neither asked nor counted. ``return_only``
    leaves out closeout-only questions (``affects_return: False``): readiness counts only what the
    return carries.
    """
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
    unmet = _unmet_prerequisites(conn, tax_year)

    section_rank = {name: index for index, name in enumerate(SECTIONS)}
    in_section = [
        question
        for question in QUESTIONS
        if (section is None or question["section"] == section)
        and not (return_only and question["fact_key"] in CLOSEOUT_ONLY_KEYS)
    ]
    signals = _ledger_signals(conn, tax_year, in_section)
    applicable = [question for question in in_section if _applies(question, values, signals)]
    applicable.sort(key=lambda question: section_rank[question["section"]])  # stable: keeps catalog order

    pending: list[dict[str, Any]] = []
    blocked: list[dict[str, Any]] = []
    answered = 0
    for question in applicable:
        fact = live.get(question["fact_key"])
        if fact is not None and fact["status"] != "needs_reconfirm":
            answered += 1
            continue
        waiting_on = next((name for name in question.get("requires", ()) if name in unmet), None)
        if waiting_on is not None:
            blocked.append(_blocked_item(question, waiting_on, unmet[waiting_on]))
        else:
            pending.append(_pending_item(question, fact))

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

    if batch:
        next_command = (
            f"finance_cli tax intake answer --year {tax_year} --facts '[{{\"fact_key\": \"<key>\", \"value\": <value>}}]'"
        )
    elif blocked:
        next_command = blocked[0]["unblock_command"]
    else:
        next_command = None
    return {
        "tax_year": tax_year,
        "pending": batch,
        "sections": grouped,
        "blocked": blocked,
        "answered": answered,
        "remaining": len(pending) + len(blocked),
        "done": not pending and not blocked,
        "next": next_command,
    }


# ---------------------------------------------------------------------------
# Answer validation
# ---------------------------------------------------------------------------


_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _validate_answer_type(question: dict[str, Any], value: Any, *, tax_year: int) -> Any:
    """Raise unless ``value`` fits the question's ``answer_type``; return the value to store."""
    fact_key = question["fact_key"]
    answer_type = question["answer_type"]
    options = [option["value"] for option in question["options"]]
    next_command = _intake_next_command(tax_year)

    def fail(expectation: str) -> ValidationError:
        return _error(f"{fact_key} expects {expectation}; got {value!r}", next_command=next_command, error_code="invalid_answer")

    if answer_type == "bool":
        ok = isinstance(value, bool)
    elif answer_type == "enum":
        if value not in options or isinstance(value, bool):
            raise fail(f"one of {', '.join(map(str, options))}")
        return value
    elif answer_type in ("int_cents", "int"):
        ceiling = question.get("max")
        if not _is_int(value) or value < 0 or (ceiling is not None and value > ceiling):
            raise fail(f"a whole number from 0 to {ceiling}" if ceiling is not None else f"a {answer_type} value")
        return value
    elif answer_type == "bp":
        ok = _is_int(value) and 0 <= value <= 10000
    elif answer_type == "text":
        if not isinstance(value, str) or not value.strip():
            raise fail("a text value")
        # A text answer matching a named option is that explicit answer, not free text.
        return next((option for option in options if value.strip().lower() == option), value)
    elif answer_type == "list":
        if not isinstance(value, list):
            raise fail("a list value")
        if options:
            exclusive = [option["value"] for option in question["options"] if option.get("exclusive")]
            if (
                not value
                or any(item not in options or isinstance(item, bool) for item in value)
                or len(set(value)) != len(value)
                or (len(value) > 1 and any(item in exclusive for item in value))
            ):
                rule = f"; {' or '.join(exclusive)} must be the only value" if exclusive else ""
                raise fail(f"a non-empty list of distinct values from {', '.join(options)}{rule}")
        return value
    elif answer_type == "object":
        ok = isinstance(value, dict)
    elif answer_type == "date":
        year_end = date(tax_year, 12, 31)
        try:
            parsed = date.fromisoformat(value) if isinstance(value, str) and _ISO_DATE_RE.fullmatch(value) else None
        except ValueError:
            parsed = None
        if parsed is None or parsed > year_end:
            raise fail(f"a date YYYY-MM-DD on or before {year_end.isoformat()}")
        return value
    elif answer_type == "year":
        if not _is_int(value) or not 1900 <= value <= tax_year:
            raise fail(f"a four-digit year from 1900 to {tax_year}")
        return value
    else:  # pragma: no cover - catalog is static data
        raise ValueError(f"unknown answer_type {answer_type!r}")
    if not ok:
        raise fail(f"a {answer_type} value")
    return value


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
    # The answer and its quote are the taxpayer's own words: a printed command's placeholder is neither.
    if isinstance(value, str):
        reject_placeholder(value, flag=f"{fact_key} value")
    if isinstance(evidence, dict):
        reject_placeholder(evidence.get("quote"), flag=f"{fact_key} evidence quote")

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
            normalized = _validate_answer_type(question, value, tax_year=tax_year)
        if question is not None and question["evidence_required"] == "attest" and not _is_attested(value, status, evidence):
            attested = json.dumps([{"fact_key": fact_key, "value": normalized, "status": "attested"}], separators=(",", ":"))
            raise _error(
                f"{fact_key} requires attestation: answer with status 'attested' or evidence {{\"attested\": true}}",
                next_command=(
                    f"finance_cli tax intake answer --year {tax_year} --facts {shlex.quote(attested)} "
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
    """Validate answers; write them atomically only on ``commit`` and only when none is rejected.

    The batch is all or nothing: when any fact is rejected nothing is written, and a commit returns
    the same preview payload (``dry_run``/``saved`` false, ``commit_blocked`` true) so the caller can
    report it as not saved.
    """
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

    if not commit or rejected:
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
            next_command=rejected[0]["next_command"] if rejected else commit_command,
            extra={**base_extra, "would_write": valid, "commit_blocked": bool(rejected), "side_effects": []},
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
# Reviewer view
# ---------------------------------------------------------------------------

ATTESTATION_STATEMENT = (
    "These are the taxpayer's own answers from intake. 'attested' means the taxpayer affirmed the answer; "
    "it is not verification. Check each against documents, or record it as unverified, before relying on it."
)


def _answer_note(question: dict[str, Any], value: Any, tax_year: int) -> str | None:
    if question["answer_type"] == "date" and isinstance(value, str) and _ISO_DATE_RE.fullmatch(value):
        born = date.fromisoformat(value)
        age = tax_year - born.year
        return f"age {age} on {tax_year}-12-31"
    if question["answer_type"] == "year" and _is_int(value):
        return f"line H {'checked' if value == tax_year else 'not checked'} for {tax_year}"
    return None


def review_facts(conn, tax_year: int) -> dict[str, Any]:
    """The taxpayer answers each reviewer check relies on, with who gave each and when.

    Lists every catalog question tagged with ``review_checks`` that applies now or was answered,
    so ``tax review plan`` shows the reviewer the answer, its status, its source and its time,
    or the command that asks it. None of it is verification.
    """
    facts = tax_profile.list_facts(conn, tax_year)
    live = {fact["fact_key"]: fact for fact in facts}
    values = _applies_if_values(facts)
    screen: dict[str, Any] = {
        **earned_income_credit_screen(conn, tax_year),
        "review_checks": sorted(
            {check for question in QUESTIONS if "earned_income_credit_possible" in question.get("relevant_if", ()) for check in question.get("review_checks", ())}
        ),
    }
    signals = {"earned_income_credit_possible"} if screen["asked"] else set()
    credit_facts = [
        live.get(question["fact_key"])
        for question in QUESTIONS
        if "earned_income_credit_possible" in question.get("relevant_if", ()) and _applies(question, values, signals)
    ]
    answered = [fact for fact in credit_facts if fact is not None and fact["status"] != "needs_reconfirm"]
    screen["questions_applicable"] = len(credit_facts)
    screen["questions_answered"] = len(answered)
    screen["questions_attested"] = sum(1 for fact in answered if fact["status"] == "attested")
    screen["section_command"] = (
        f"finance_cli tax intake next --year {tax_year} --section credits" if len(answered) < len(credit_facts) else None
    )
    rows: list[dict[str, Any]] = []
    for index, question in enumerate(QUESTIONS):
        checks = question.get("review_checks") or []
        fact = live.get(question["fact_key"])
        if not checks or (fact is None and not _applies(question, values, signals)):
            continue
        row: dict[str, Any] = {
            "fact_key": question["fact_key"],
            "review_checks": list(checks),
            "question": question["prompt_plain"],
            "form_line": question.get("form_line"),
            "status": fact["status"] if fact else "unanswered",
            "value": fact["value"] if fact else None,
            "given_by": fact["source"] if fact else None,
            "given_at": (fact.get("answered_at") or fact.get("created_at")) if fact else None,
            "verified": False,
            "note": _answer_note(question, fact["value"], tax_year) if fact else None,
            "ask_command": None,
            "_rank": (checks[0], index),
        }
        if fact is None or fact["status"] == "needs_reconfirm":
            row["ask_command"] = f"finance_cli tax intake next --year {tax_year} --section {question['section']}"
        rows.append(row)
    rows.sort(key=lambda row: row.pop("_rank"))
    return {"statement": ATTESTATION_STATEMENT, "earned_income_credit_screen": screen, "facts": rows}


_STATUS_WORDS = {
    "attested": "attested",
    "asserted": "answered (not attested)",
    "derived": "derived from other answers",
    "unknown": "answered 'unknown'",
    "declined": "declined to answer",
    "needs_reconfirm": "carried from last year, not yet reconfirmed",
}


def review_fact_lines(data: dict[str, Any]) -> list[str]:
    """Readable lines for :func:`review_facts` (the work order's taxpayer-answer section)."""
    screen = data["earned_income_credit_screen"]
    applicable, answered, attested = screen["questions_applicable"], screen["questions_answered"], screen["questions_attested"]
    if not screen["asked"]:
        progress = ""
    elif screen["section_command"]:
        progress = f" {answered} of {applicable} answered; ask: {screen['section_command']}"
    elif attested == applicable:
        progress = f" All {applicable} answered (attested)."
    else:
        progress = f" All {applicable} answered ({attested} attested)."
    lines = [
        f"Taxpayer answers (statements, not verification): {data['statement']}",
        f"  {'/'.join(screen['review_checks'])} earned income credit questions: {'asked' if screen['asked'] else 'not asked'} "
        f"(reason: {screen['reason']}): {screen['basis']}.{progress}",
    ]
    for row in data["facts"]:
        head = f"  {'/'.join(row['review_checks'])} {row['fact_key']}" + (f" [{row['form_line']}]" if row["form_line"] else "")
        if row["status"] == "unanswered":
            lines.append(f"{head}: not answered; ask: {row['ask_command']}")
            continue
        value = "" if row["value"] is None else " = " + json.dumps(row["value"], ensure_ascii=False)
        value += f" ({row['note']})" if row["note"] else ""
        line = f"{head}{value}; {_STATUS_WORDS.get(row['status'], row['status'])} by {row['given_by']} at {row['given_at']}"
        lines.append(line + (f"; reconfirm: {row['ask_command']}" if row["ask_command"] else ""))
    return lines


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


_UNFILLED_PLACEHOLDER_RE = re.compile(r"<[^<>\"]*>")


def _unfilled_placeholder(raw: str, *, flag: str, next_command: str) -> ValidationError | None:
    """A printed command's ``<…>`` left in place of a JSON value: name the field it sits in, not a JSON column."""
    match = _UNFILLED_PLACEHOLDER_RE.search(raw)
    if match is None:
        return None
    before = raw[: match.start()]
    keys = re.findall(r'"fact_key"\s*:\s*"([^"]+)"', before)
    field = re.findall(r'"([^"]+)"\s*:\s*$', before)
    where = " ".join(part for part in (keys[-1] if keys else None, field[-1] if field else None) if part)
    shown = f"{flag} {(where + ' ') if where else ''}{match.group(0)!r} is the placeholder from a printed command"
    choices = match.group(0)[1:-1].split("|")
    hint = f" ({' or '.join(choices)})" if len(choices) > 1 else ""
    exc = ValidationError(
        f"{shown}; replace it with the user's own answer{hint}.",
        error_code="placeholder_text",
        next_steps=[next_command],
        context={"flag": flag, "fact_key": keys[-1] if keys else None, "field": field[-1] if field else None},
    )
    exc.next_command = next_command  # type: ignore[attr-defined]
    return exc


def _parse_json_arg(raw: Any, *, flag: str, next_command: str) -> Any:
    if not isinstance(raw, str):
        return raw
    # An unfilled placeholder is reported as one before any JSON column error.
    placeholder = _unfilled_placeholder(raw, flag=flag, next_command=next_command)
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        if placeholder is not None:
            raise placeholder from exc
        raise _error(f"{flag} is not valid JSON: {exc}", next_command=next_command, error_code="invalid_json") from exc
    return parsed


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


def _intake_answer_report(year: int, data: dict[str, Any], *, commit: bool, submitted: int) -> str:
    label = f"tax intake answer TY{year}"
    rejected = data["rejected"]
    next_line = f"Next: {data['next']}" if data.get("next") else None
    if not rejected:
        if commit:
            head = f"{label}: committed, {len(data['written'])} fact(s) written."
        else:
            head = f"{label}: preview, {len(data['would_write'])} fact(s) would be written; no changes written."
        return "\n".join(line for line in (head, next_line) if line)
    valid = len(data["would_write"])
    if commit:
        head = (
            f"{label}: not saved. {len(rejected)} of {submitted} fact(s) rejected; the batch is written all or "
            f"nothing, so none of the {valid} valid fact(s) were written."
        )
    else:
        head = (
            f"{label}: preview, {len(rejected)} of {submitted} fact(s) rejected; a commit would write nothing "
            f"until every fact passes ({valid} valid). No changes written."
        )
    lines = [head, "Rejected:"]
    for entry in rejected:
        lines.append(f"- {entry['fact_key'] or '(fact without a fact_key)'}: {entry['reason']}")
        lines.append(f"    fix: {entry['next_command']}")
    lines.append("Correct or remove the rejected fact(s) in --facts, then run the command again.")
    if next_line:
        lines.append(next_line)
    return "\n".join(lines)


def _intake_next_report(year: int, data: dict[str, Any]) -> str:
    blocked = data["blocked"]
    lines = [
        f"tax intake next TY{year}: {len(data['pending'])} question(s) this turn, "
        f"{data['remaining']} remaining"
        + (f" ({len(blocked)} waiting on an earlier step)" if blocked else "")
        + f", {data['answered']} answered"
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
        if item.get("value_shape"):
            lines.append(f"    value: {item['value_shape']}")
        if item["options"]:
            label = {"text": "or answer", "list": "choose from"}.get(item["answer_type"], "options")
            lines.append(f"    {label}: " + ", ".join(f"{option['value']} ({option['label']})" for option in item["options"]))
        if item["evidence_required"] == "attest":
            lines.append('    your own statement: answer with "status": "attested"')
    if blocked:
        lines.append("\nAsked later, once the step that unblocks it is done:")
        for item in blocked:
            lines.append(f"- {item['fact_key']}: {item['prompt']}")
            lines.append(f"    waiting because {item['reason']}; unblock: {item['unblock_command']}")
    if data["pending"]:
        lines.append(f"\nAnswer: {data['next']}")
    elif data["next"]:
        lines.append(f"\nNext: {data['next']}")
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
    rejected = data["rejected"]
    written = 0 if data["dry_run"] else len(data["written"])
    result: dict[str, Any] = {
        "data": data,
        "summary": {
            "dry_run": data["dry_run"],
            "would_change": data["would_change"],
            "written": written,
            "rejected": len(rejected),
        },
        "cli_report": _intake_answer_report(year, data, commit=commit, submitted=len(facts)),
    }
    if rejected:
        # A rejected fact blocks the whole batch: a commit saved nothing; a preview carries the rejections.
        result["status"] = "not_saved" if commit else "partial_error"
    return result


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
            next_command=_profile_set_commit_command(args, year, key, raw_value, status),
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


def _profile_set_commit_command(args, year: int, key: str, raw_value: str | None, status: str) -> str:
    """The `tax profile set` the user ran, in their own syntax and with their own value, made a commit."""
    argv = ["finance_cli", "tax", "profile", "set", "--year", str(year)]
    argv += ["--fact-key", key] if getattr(args, "fact_key", None) is not None else [key]
    if raw_value is not None:
        argv += ["--value", raw_value] if getattr(args, "value_opt", None) is not None else [raw_value]
    if status != "asserted":
        argv += ["--status", status]
    if getattr(args, "evidence", None) is not None:
        argv += ["--evidence", args.evidence]
    return f"{shlex.join(argv)} --commit --reason <reason>"
