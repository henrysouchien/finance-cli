"""Tool classification for the finance gateway — shared by gateway and Telegram bot."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from functools import cache
import hashlib
import json
import math
import re
from typing import Any
from finance_cli import tool_registry
from finance_cli.skill_constants import NON_ACTIVATABLE_SKILLS, VALID_SKILLS as VALID_SKILLS

# Permanent surface-gate classification layered on top of registry metadata.
_WEB_EXCLUDES_STATIC: frozenset[str] = frozenset(
    {
        "setup_check",
        "setup_status",
        "db_backup",
        "db_export_preferences",
        "db_import_preferences",
        "db_backup_verify",
        "session_recap",
        "session_list",
    }
)

# Read-only library/MCP primitives that are still hidden from CashNerd-operated
# chat surfaces because they can directly cross regulated advice boundaries when
# used on a user's facts. Mutating regulated tools are classified through
# ``ToolMetadata.regulated_scope``; ``REGULATED_SCOPE_EXCLUDED_TOOLS`` (resolved
# lazily via ``__getattr__``) is the union of this seed and every flagged tool.
_REGULATED_SCOPE_EXCLUDED_STATIC: frozenset[str] = frozenset(
    {
        "advisory_target_allocation",
    }
)

WEB_IMPORT_TOOLS: frozenset[str] = frozenset(
    {
        "ingest_csv",
        "ingest_statement",
    }
)

_BRIDGE_EXCLUDES_STATIC: frozenset[str] = frozenset(
    {
        "get_workflow",
        "get_skill",
        "activate_skill",
        "read_mcp_cache",
        "onboarding_detect",
        "skill_recommendations",
        "coaching_progress",
        "strategy_preference_get",
        "setup_check",
        "setup_status",
        "agent_memory_read",
        "agent_session_search",
        "agent_session_read",
        "run_agent",
        "agent_job_show",
        "agent_job_resume",
        "agent_job_list",
        "agent_job_inbox",
        "skill_state_get",
        "skill_state_set",
        "skill_state_clear",
        "low_balance_alerts_list",
        "contractor_january_prep_flags_list",
        "spending_freeze_flags_list",
        "card_paydown_flags_list",
        "session_recap",
        "session_list",
        "notify_channel_list",
        "interventions_get",
        "statement_normalizer_stage",
        "statement_normalizer_activate",
        "normalizer_update",
        "normalizer_register_institution",
        "statement_normalizer_sample_csv",
        "normalizer_detect",
        "normalizer_validate",
        "statement_normalizer_test",
        "db_backup_verify",
    }
)

_NON_ACTIVATABLE_SKILLS = NON_ACTIVATABLE_SKILLS


@cache
def _all() -> tuple[tuple[str, tool_registry.ToolMetadata], ...]:
    import finance_cli.mcp_server  # noqa: F401

    return tuple(tool_registry.iter_registry())


def _from_registry(
    predicate: Callable[[str, tool_registry.ToolMetadata], bool],
) -> frozenset[str]:
    return frozenset(name for name, meta in _all() if predicate(name, meta))


def _normalizer_tools() -> frozenset[str]:
    return _from_registry(lambda _name, meta: meta.normalizer)


_DERIVATIONS: dict[str, Callable[[], frozenset[str]]] = {
    "REGULATED_SCOPE_EXCLUDED_TOOLS": lambda: _REGULATED_SCOPE_EXCLUDED_STATIC
    | _from_registry(lambda _name, meta: meta.regulated_scope),
    "READ_ONLY_TOOLS": lambda: _from_registry(lambda _name, meta: meta.read_only),
    "RULINGS_READ_ONLY_TOOLS": lambda: _from_registry(
        lambda name, meta: name.startswith("rulings_") and meta.read_only
    ),
    "RULINGS_WRITE_TOOLS": lambda: _from_registry(
        lambda name, meta: name.startswith("rulings_") and not meta.read_only
    ),
    "APPROVAL_REQUIRED_TOOLS": lambda: _from_registry(
        lambda _name, meta: meta.approval_required
    ),
    "EXCLUDED_TOOLS": lambda: _from_registry(lambda _name, meta: meta.excluded_from_agent),
    "ALL_NORMALIZER_TOOLS": _normalizer_tools,
    "NORMALIZER_WRITE_TOOLS": lambda: _from_registry(
        lambda _name, meta: meta.normalizer and meta.approval_required
    ),
    "BRIDGE_TOOLS": lambda: _from_registry(
        lambda name, meta: meta.read_only
        and name not in _BRIDGE_EXCLUDES_STATIC
        and name not in _derived("REGULATED_SCOPE_EXCLUDED_TOOLS")
    ),
    "WEB_EXCLUDED_TOOLS": lambda: _from_registry(
        lambda name, meta: meta.normalizer
        or name in _WEB_EXCLUDES_STATIC
        or name in _derived("REGULATED_SCOPE_EXCLUDED_TOOLS")
    ),
    "NORMALIZER_SKILL_TOOLS": _normalizer_tools,
    "ONBOARDING_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.onboarding_auto_approved
    ),
    "COACH_DEBT_PAYOFF_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_debt_payoff_auto_approved
    ),
    "COACH_EMERGENCY_FUND_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_emergency_fund_auto_approved
    ),
    "COACH_SAVINGS_GOAL_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_savings_goal_auto_approved
    ),
    "COACH_SPENDING_PLAN_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_spending_plan_auto_approved
    ),
    "COACH_TAX_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_tax_readiness_auto_approved
    ),
    "COACH_HOMEBUYING_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_homebuying_readiness_auto_approved
    ),
    "COACH_RETIREMENT_CONTRIBUTION_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_retirement_contribution_readiness_auto_approved
    ),
    "COACH_RETIREMENT_INCOME_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_retirement_income_readiness_auto_approved
    ),
    "COACH_INVESTMENT_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_investment_readiness_auto_approved
    ),
    "COACH_ESTATE_DOCUMENT_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_estate_document_readiness_auto_approved
    ),
    "COACH_FINANCIAL_PLAN_INTAKE_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_financial_plan_intake_auto_approved
    ),
    "COACH_RISK_INSURANCE_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_risk_insurance_readiness_auto_approved
    ),
    "COACH_ADVISOR_HANDOFF_READINESS_AUTO_APPROVED": lambda: _from_registry(
        lambda _name, meta: meta.coach_advisor_handoff_readiness_auto_approved
    ),
}


@cache
def _derived(name: str) -> frozenset[str]:
    try:
        return _DERIVATIONS[name]()
    except KeyError as exc:
        raise AttributeError(name) from exc


def __getattr__(name: str) -> frozenset[str]:
    return _derived(name)


# Tools unblocked from web chat only for the tax-prep orchestrator skills.
_TAX_PREP_WEB_UNBLOCKED_TOOLS: frozenset[str] = frozenset(
    {"db_backup", "db_backup_verify", "setup_check"}
)
_TAX_PREP_SKILLS: frozenset[str] = frozenset({"tax_prep", "tax_prep_assist"})


def web_excluded_tools(skill: str | None = None) -> frozenset[str]:
    """Return web-excluded tools, conditionally unblocking tools for skill."""
    if skill in _TAX_PREP_SKILLS:
        return _derived("WEB_EXCLUDED_TOOLS") - _TAX_PREP_WEB_UNBLOCKED_TOOLS
    if skill in ("normalizer_builder", "onboarding"):
        return _derived("WEB_EXCLUDED_TOOLS") - _derived("NORMALIZER_SKILL_TOOLS")
    return _derived("WEB_EXCLUDED_TOOLS")


# Web chat (full egress) advertises this anchor on request 1 instead of the whole
# catalog; every other admitted tool loads on demand through ``search_tools``.
# Membership rule: every tool the base web system prompt names, the everyday reads
# behind its intent map and the skill playbooks, and the everyday chat writes.
# Tools that a conditional prompt block tells the model to call join the request's
# core through ``web_request_core_tools``. Changing this set changes every new
# conversation's cached tool prefix.
WEB_CORE_TOOLS: frozenset[str] = frozenset(
    {
        # Named by the web system prompt.
        "get_workflow",
        "get_skill",
        "activate_skill",
        "agent_memory_read",
        "agent_memory_update",
        "agent_session_search",
        "agent_session_read",
        "agent_session_write",
        "dedup_same_source",
        "dedup_same_source_apply",
        "dedup_cross_format",
        "dedup_create_alias",
        "dedup_backfill_aliases",
        # Everyday reads.
        "financial_summary",
        "txn_list",
        "txn_search",
        "txn_show",
        "txn_explain",
        "account_list",
        "balance_show",
        "balance_net_worth",
        "liquidity",
        "spending_trends",
        "daily_summary",
        "weekly_summary",
        "budget_status",
        "budget_list",
        "goal_status",
        "goal_list",
        "subs_list",
        "debt_dashboard",
        "liability_obligations",
        "cat_list",
        "spending_essential_monthly",
        "plaid_status",
        "interventions_get",
        "skill_state_get",
        # Everyday writes (approval gating is unchanged by deferral).
        "txn_categorize",
        "txn_bulk_categorize",
        "cat_memory_add",
        "budget_set",
        "goal_set",
        "txn_edit",
        "plaid_sync",
    }
)

SEARCH_TOOLS_TOOL_NAME = "search_tools"
_SEARCH_DEFAULT_LIMIT = 8
_SEARCH_MAX_LIMIT = 20

SEARCH_TOOLS_TOOL_DEF: dict[str, Any] = {
    "name": SEARCH_TOOLS_TOOL_NAME,
    "description": (
        "Find and load more CashNerd tools. Your always-loaded tools cover summaries, "
        "transactions, accounts, balances, budgets, goals, subscriptions, debt, categories, "
        "deduplication, workflows, skills and memory. Many more exist for: categorization rules "
        "and vendor memory, imports (CSV/PDF statements), Plaid/Stripe/Schwab connections, loans "
        "and liabilities, business books (P&L, cash flow, mileage, contractors, 1099), taxes, "
        "retirement/investment/home calculators, coaching plans, notifications, exports and "
        "reports. Call this with a short description of what you need, or with exact tool names "
        "from a workflow step; the matching tools become callable on your next step."
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "description": "What you need, e.g. 'add a keyword rule' or 'business profit and loss'.",
            },
            "names": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Exact tool names to load, if known.",
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": _SEARCH_MAX_LIMIT,
                "description": f"Maximum tools to load (default {_SEARCH_DEFAULT_LIMIT}).",
            },
        },
    },
}

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_SEARCH_STOPWORDS = frozenset(
    {"a", "an", "and", "the", "to", "for", "of", "in", "on", "my", "me", "i", "is", "it", "with", "what", "how", "do"}
)
# Field weights: a query word in the tool name counts most, then argument names.
_NAME_WEIGHT = 3.0
_ARG_WEIGHT = 1.5
_DESCRIPTION_WEIGHT = 1.0


def _search_terms(text: str) -> list[str]:
    terms = []
    for raw in _TOKEN_RE.findall(text.lower()):
        if raw in _SEARCH_STOPWORDS:
            continue
        terms.append(raw[:-1] if len(raw) > 3 and raw.endswith("s") else raw)
    return terms


def _tool_fields(tool: Mapping[str, Any]) -> tuple[set[str], set[str], set[str]]:
    schema = tool.get("input_schema") or {}
    properties = schema.get("properties") if isinstance(schema, Mapping) else None
    arg_text = " ".join(str(key) for key in properties) if isinstance(properties, Mapping) else ""
    return (
        set(_search_terms(str(tool.get("name") or "").replace("_", " "))),
        set(_search_terms(arg_text.replace("_", " "))),
        set(_search_terms(str(tool.get("description") or ""))),
    )


def rank_deferred_tools(
    query: Any,
    names: Any,
    limit: Any,
    candidates: Sequence[Mapping[str, Any]],
) -> list[Mapping[str, Any]]:
    """Return up to ``limit`` candidate tool definitions matching exact ``names`` then ``query``.

    ``candidates`` is the caller's admitted, not-yet-loaded catalog; nothing outside it is
    returned. Exact names come first in request order; the remaining slots go to the
    query's best matches by IDF-weighted term overlap over name, argument names and
    description, ties broken by name.
    """
    try:
        cap = int(limit) if limit is not None else _SEARCH_DEFAULT_LIMIT
    except (TypeError, ValueError):
        cap = _SEARCH_DEFAULT_LIMIT
    cap = max(1, min(_SEARCH_MAX_LIMIT, cap))
    by_name = {str(tool.get("name") or ""): tool for tool in candidates if tool.get("name")}
    requested: Iterable[Any] = [names] if isinstance(names, str) else (names or [])
    chosen: list[Mapping[str, Any]] = []
    for raw in requested:
        name = str(raw or "").strip()
        if name in by_name and by_name[name] not in chosen:
            chosen.append(by_name[name])
    terms = set(_search_terms(query)) if isinstance(query, str) else set()
    if terms and len(chosen) < cap:
        fields = {name: _tool_fields(tool) for name, tool in by_name.items()}
        total = len(fields)
        idf = {
            term: math.log((total + 1) / (0.5 + sum(1 for f in fields.values() if any(term in part for part in f))))
            for term in terms
        }
        scored = []
        for name, (name_terms, arg_terms, desc_terms) in fields.items():
            score = sum(
                idf[term]
                * (
                    _NAME_WEIGHT * (term in name_terms)
                    + _ARG_WEIGHT * (term in arg_terms)
                    + _DESCRIPTION_WEIGHT * (term in desc_terms)
                )
                for term in terms
            )
            if score > 0:
                scored.append((-score, name))
        for _neg, name in sorted(scored):
            if len(chosen) >= cap:
                break
            if by_name[name] not in chosen:
                chosen.append(by_name[name])
    return chosen[:cap]


def web_request_core_tools(
    *,
    skill_playbook: str | None,
    upload: bool,
    catalog: Iterable[str],
) -> frozenset[str]:
    """Return the tools a web request advertises before any ``search_tools`` load.

    ``WEB_CORE_TOOLS`` plus every tool the request's conditional prompt blocks tell the
    model to call: the active skill playbook's tools (named as whole identifiers) and,
    when the user attached a file, the import tools the attachment block names.
    """
    core = set(WEB_CORE_TOOLS)
    if upload:
        core |= WEB_IMPORT_TOOLS
    if skill_playbook:
        mentioned = set(re.findall(r"[A-Za-z0-9_]+", skill_playbook))
        core |= {name for name in catalog if name in mentioned}
    return frozenset(core)


def compute_ids_hash(ids: Sequence[Any] | str | None) -> str:
    """Compute a canonical SHA-256 digest (`sha256:<hex>`) over a sorted set of target IDs."""
    if ids is None:
        normalized: list[str] = []
    elif isinstance(ids, str):
        normalized = sorted({part.strip() for part in ids.split(",") if part.strip()})
    else:
        normalized = sorted({str(item).strip() for item in ids if str(item).strip()})
    payload = json.dumps(normalized, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _extract_call_ids(tool_input: Mapping[str, Any]) -> list[str]:
    found: set[str] = set()
    for key in ("ids", "transaction_ids", "txn_ids", "pair_ids", "item_ids"):
        val = tool_input.get(key)
        if isinstance(val, str):
            found.update(p.strip() for p in val.split(",") if p.strip())
        elif isinstance(val, Sequence):
            found.update(str(x).strip() for x in val if str(x).strip())
    for single_key in ("id", "txn_id", "transaction_id", "item_id"):
        val = tool_input.get(single_key)
        if val is not None and str(val).strip():
            found.add(str(val).strip())
    return sorted(found)


def check_scoped_batch_approval(
    tool_name: str,
    tool_input: Mapping[str, Any] | None,
    approval_scope: Mapping[str, Any] | None,
    *,
    calls_used: int = 0,
) -> bool:
    """Return True iff `tool_input` is authorized by `approval_scope` (`ids_hash`/`plan_hash`/`max_calls`)."""
    if not isinstance(approval_scope, Mapping):
        return False
    scoped_tool = str(approval_scope.get("tool") or "").strip()
    if not scoped_tool or scoped_tool != tool_name:
        return False
    max_calls = int(approval_scope.get("max_calls", 1) or 1)
    if calls_used >= max_calls:
        return False
    inp = tool_input if isinstance(tool_input, Mapping) else {}
    expected_plan_hash = str(approval_scope.get("plan_hash") or "").strip()
    expected_ids_hash = str(approval_scope.get("ids_hash") or "").strip()
    if not expected_plan_hash and not expected_ids_hash:
        return False
    if expected_plan_hash:
        actual_plan_hash = str(
            inp.get("expect_plan") or inp.get("plan_hash") or ""
        ).strip()
        if actual_plan_hash != expected_plan_hash:
            return False
    expected_ids_hash = str(approval_scope.get("ids_hash") or "").strip()
    if expected_ids_hash:
        call_ids = _extract_call_ids(inp)
        if not call_ids:
            return False
        approved_ids = approval_scope.get("approved_ids")
        if isinstance(approved_ids, Sequence) and not isinstance(approved_ids, str):
            approved_set = {str(x).strip() for x in approved_ids if str(x).strip()}
            if compute_ids_hash(sorted(approved_set)) != expected_ids_hash:
                return False
            if not set(call_ids).issubset(approved_set):
                return False
        elif compute_ids_hash(call_ids) != expected_ids_hash:
            return False
    return True


def evaluate_session_scoped_approval(
    session: Any,
    tool_name: str,
    tool_input: Mapping[str, Any] | None = None,
    *,
    skill: str | None = None,
) -> bool:
    """Evaluate `needs_approval` honoring `session.approval_scope` with pair-deduplicated call counting.

    `agent_gateway` calls `_needs_approval` twice per tool execution (`requires_approval_prepared`
    then `dispatch_prepared`). Each pair of checks for the same `(tool_name, canonical_args)`
    counts as 1 execution against `max_calls`; a 3rd check (i.e. a 2nd execution with identical
    arguments) increments `calls_used` again and prompts when `max_calls=1`.
    """
    sess_scope = getattr(session, "approval_scope", None) if session is not None else None
    if not isinstance(sess_scope, Mapping):
        return needs_approval(tool_name, tool_input, skill=skill)
    if not needs_approval(tool_name, tool_input, skill=skill):
        return False
    used = int(getattr(session, "_approval_scope_calls_used", 0) or 0)
    seen_counts: dict[tuple[str, str], int] | None = getattr(
        session, "_approval_scope_seen_counts", None
    )
    if not isinstance(seen_counts, dict):
        seen_counts = {}
    call_sig = (
        tool_name,
        json.dumps(dict(tool_input or {}), sort_keys=True, default=str),
    )
    prior_checks = int(seen_counts.get(call_sig, 0) or 0)
    # Even check index (0, 2, 4...) = start of a new execution (`effective_used = used`).
    # Odd check index (1, 3, 5...) = second check (`dispatch_prepared`) of the in-flight execution (`effective_used = max(0, used - 1)`).
    is_second_check_of_pair = (prior_checks % 2) == 1
    effective_used = max(0, used - 1) if is_second_check_of_pair else used
    authorized = check_scoped_batch_approval(
        tool_name,
        tool_input,
        sess_scope,
        calls_used=effective_used,
    )
    if authorized:
        try:
            seen_counts[call_sig] = prior_checks + 1
            setattr(session, "_approval_scope_seen_counts", seen_counts)
            if not is_second_check_of_pair:
                setattr(session, "_approval_scope_calls_used", used + 1)
        except Exception:
            pass
        return False
    return True

def is_preview_call(tool_name: str, tool_input: Mapping[str, Any] | None) -> bool:
    """Whether this call of a tool with a ``preview_arg`` only previews (and so saves nothing)."""
    _all()
    meta = tool_registry.get(tool_name)
    if meta is None or meta.preview_arg is None or not isinstance(tool_input, Mapping):
        return False
    arg_name, preview_val = meta.preview_arg
    if arg_name in tool_input and tool_input[arg_name] is not None:
        raw = tool_input[arg_name]
        effective_val = raw.lower() in ("true", "1", "yes") if isinstance(raw, str) else bool(raw)
    else:
        effective_val = tool_registry.get_preview_arg_default(tool_name, arg_name)
    return effective_val is preview_val


def asks_for_input(tool_name: str, tool_input: Mapping[str, Any] | None) -> bool:
    """Whether this call asks whatever skill auto-approves the tool: it is not a preview and it sets an argument the
    tool's registry entry names in ``asks_when`` (``cat_auto_categorize(ai=True)`` sends transactions to the AI
    provider; its preview sends nothing)."""
    _all()
    meta = tool_registry.get(tool_name)
    if meta is None or not meta.asks_when or not isinstance(tool_input, Mapping):
        return False
    if is_preview_call(tool_name, tool_input):
        return False
    for arg_name in meta.asks_when:
        raw = tool_input.get(arg_name)
        if raw.strip().lower() in ("true", "1", "yes") if isinstance(raw, str) else bool(raw):
            return True
    return False


def needs_approval(
    tool_name: str,
    tool_input: Mapping[str, Any] | None = None,
    qualifier: str = "",
    *,
    skill: str | None = None,
    approval_scope: Mapping[str, Any] | None = None,
    calls_used: int = 0,
) -> bool:
    """Return whether a tool call should prompt for user approval (H12 input-aware).

    Every registry tool that can write asks, unless its registry entry declares ``no_approval_reason`` (it takes
    effect on nothing the user relies on until a later call that asks); a tool the registry does not know asks. A
    preview saves and sends nothing, so it never asks; a call setting an ``asks_when`` argument asks even under a
    skill's auto-approval.
    """
    del qualifier
    if tool_name in ("run_agent", SEARCH_TOOLS_TOOL_NAME) or tool_name in _derived("READ_ONLY_TOOLS"):
        return False
    _all()
    meta = tool_registry.get(tool_name)
    if meta is not None:
        if meta.read_only or meta.no_approval_reason:
            return False
        if is_preview_call(tool_name, tool_input):
            return False
        if asks_for_input(tool_name, tool_input):
            return True
        if skill and skill in meta.auto_approve_skills:
            return False
    if approval_scope is not None and check_scoped_batch_approval(
        tool_name,
        tool_input,
        approval_scope,
        calls_used=calls_used,
    ):
        return False
    return True
