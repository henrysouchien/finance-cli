"""Central tool metadata registry for MCP tool classification."""

from __future__ import annotations

import logging
import sys
import inspect
from dataclasses import dataclass, field
from typing import Iterable, Literal

logger = logging.getLogger(__name__)

SyncBehavior = Literal["db_write", "server_proxied", "no_sync"]

_SKILL_ATTR_TO_NAME: dict[str, str] = {
    "onboarding_auto_approved": "onboarding",
    "coach_debt_payoff_auto_approved": "coach_debt_payoff",
    "coach_emergency_fund_auto_approved": "coach_emergency_fund",
    "coach_savings_goal_auto_approved": "coach_savings_goal",
    "coach_spending_plan_auto_approved": "coach_spending_plan",
    "coach_tax_readiness_auto_approved": "coach_tax_readiness",
    "coach_homebuying_readiness_auto_approved": "coach_homebuying_readiness",
    "coach_retirement_contribution_readiness_auto_approved": "coach_retirement_contribution_readiness",
    "coach_retirement_income_readiness_auto_approved": "coach_retirement_income_readiness",
    "coach_investment_readiness_auto_approved": "coach_investment_readiness",
    "coach_estate_document_readiness_auto_approved": "coach_estate_document_readiness",
    "coach_financial_plan_intake_auto_approved": "coach_financial_plan_intake",
    "coach_risk_insurance_readiness_auto_approved": "coach_risk_insurance_readiness",
    "coach_advisor_handoff_readiness_auto_approved": "coach_advisor_handoff_readiness",
}
_SKILL_NAME_TO_ATTR: dict[str, str] = {v: k for k, v in _SKILL_ATTR_TO_NAME.items()}

@dataclass(frozen=True)
class ToolMetadata:
    sync_behavior: SyncBehavior
    read_only: bool = False
    approval_required: bool = False
    # A write tool asks the user before every call unless this says, in one line, why it needs no approval: it
    # takes effect on nothing the user relies on until a later call that asks (opening Plaid Link, staging a
    # candidate statement reader). Only a tool that is neither read-only nor ``approval_required`` may set it.
    no_approval_reason: str | None = None
    # Arguments that, when set, make every call of this tool that saves ask, whatever skill auto-approves it: they do
    # what no skill's auto-approval covers (``cat_auto_categorize``'s ``ai`` sends the transactions' descriptions and
    # amounts to the AI provider and spends). Its preview sends nothing and asks like any preview: never.
    asks_when: tuple[str, ...] = ()
    excluded_from_agent: bool = False
    regulated_scope: bool = False
    normalizer: bool = False
    onboarding_auto_approved: bool = False
    coach_debt_payoff_auto_approved: bool = False
    coach_emergency_fund_auto_approved: bool = False
    coach_savings_goal_auto_approved: bool = False
    coach_spending_plan_auto_approved: bool = False
    coach_tax_readiness_auto_approved: bool = False
    coach_homebuying_readiness_auto_approved: bool = False
    coach_retirement_contribution_readiness_auto_approved: bool = False
    coach_retirement_income_readiness_auto_approved: bool = False
    coach_investment_readiness_auto_approved: bool = False
    coach_estate_document_readiness_auto_approved: bool = False
    coach_financial_plan_intake_auto_approved: bool = False
    coach_risk_insurance_readiness_auto_approved: bool = False
    coach_advisor_handoff_readiness_auto_approved: bool = False
    preview_arg: tuple[str, bool] | None = None
    # The approval card is this call's own preview: before asking, the gateway runs the call in preview mode
    # (``preview_arg``), shows the preview's ``approval_card`` on the card and binds the approved call to it (its
    # ``plan_hash`` as ``expect_plan``). A preview with no ``approval_card`` (nothing to save, or an error) is the
    # call's result, and no card is shown.
    approval_preview: bool = False
    cli_command: str | None = None
    # The call replaces the whole ledger file (``db_restore``): it runs only in the stopped local program's place
    # (``durability.stand_in_for_stopped_program``), on every surface.
    replaces_ledger: bool = False
    auto_approve_skills: frozenset[str] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        if self.sync_behavior not in {"db_write", "server_proxied", "no_sync"}:
            raise ValueError(f"Invalid sync_behavior: {self.sync_behavior!r}")
        if self.preview_arg is not None:
            if (
                not isinstance(self.preview_arg, tuple)
                or len(self.preview_arg) != 2
                or not isinstance(self.preview_arg[0], str)
                or not isinstance(self.preview_arg[1], bool)
            ):
                raise ValueError("preview_arg must be a (param_name: str, preview_value: bool) tuple")
        skills = set(self.auto_approve_skills or ())
        for attr_name, skill_name in _SKILL_ATTR_TO_NAME.items():
            if getattr(self, attr_name, False):
                skills.add(skill_name)
        for skill_name in list(skills):
            attr_name = _SKILL_NAME_TO_ATTR.get(skill_name)
            if attr_name and not getattr(self, attr_name, False):
                object.__setattr__(self, attr_name, True)
        object.__setattr__(self, "auto_approve_skills", frozenset(skills))
        if skills and not self.approval_required:
            for attr_name, skill_name in _SKILL_ATTR_TO_NAME.items():
                if skill_name in skills:
                    raise ValueError(f"{attr_name} requires approval_required=True")
            raise ValueError("auto_approve_skills requires approval_required=True")
        if self.coach_debt_payoff_auto_approved and not self.approval_required:
            raise ValueError("coach_debt_payoff_auto_approved requires approval_required=True")
        if self.coach_emergency_fund_auto_approved and not self.approval_required:
            raise ValueError("coach_emergency_fund_auto_approved requires approval_required=True")
        if self.coach_savings_goal_auto_approved and not self.approval_required:
            raise ValueError("coach_savings_goal_auto_approved requires approval_required=True")
        if self.coach_spending_plan_auto_approved and not self.approval_required:
            raise ValueError("coach_spending_plan_auto_approved requires approval_required=True")
        if self.coach_tax_readiness_auto_approved and not self.approval_required:
            raise ValueError("coach_tax_readiness_auto_approved requires approval_required=True")
        if self.coach_homebuying_readiness_auto_approved and not self.approval_required:
            raise ValueError(
                "coach_homebuying_readiness_auto_approved requires approval_required=True"
            )
        if (
            self.coach_retirement_contribution_readiness_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_retirement_contribution_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            self.coach_retirement_income_readiness_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_retirement_income_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            self.coach_investment_readiness_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_investment_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            self.coach_estate_document_readiness_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_estate_document_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            self.coach_financial_plan_intake_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_financial_plan_intake_auto_approved "
                "requires approval_required=True"
            )
        if (
            self.coach_risk_insurance_readiness_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_risk_insurance_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            self.coach_advisor_handoff_readiness_auto_approved
            and not self.approval_required
        ):
            raise ValueError(
                "coach_advisor_handoff_readiness_auto_approved "
                "requires approval_required=True"
            )
        if self.sync_behavior == "db_write" and self.read_only:
            raise ValueError("db_write tools cannot be read_only")
        if self.no_approval_reason is not None:
            if not self.no_approval_reason.strip():
                raise ValueError("no_approval_reason must say why the tool needs no approval")
            if self.read_only or self.approval_required:
                raise ValueError("no_approval_reason is only for a write tool that does not require approval")
        if self.asks_when and not self.approval_required:
            raise ValueError("asks_when requires approval_required=True")
        if self.approval_preview and self.preview_arg is None:
            raise ValueError("approval_preview requires preview_arg")

    def mcp_annotations(self) -> dict[str, bool]:
        """MCP ``ToolAnnotations`` hints for this classification (snake_case field names).

        A local MCP client (Claude Code, omp) has no gateway approval card in front of it; it decides
        whether to ask the user before a call from these hints. A read tool carries only
        ``readOnlyHint`` (the destructive and idempotent hints mean nothing for a read, per the MCP
        spec). Every other tool is reported destructive and non-idempotent, the MCP defaults for a
        write, because the registry does not classify writes more finely.
        """
        if self.read_only:
            return {"read_only_hint": True}
        return {"read_only_hint": False, "destructive_hint": True, "idempotent_hint": False}


_REGISTERED_TOOL_NAMES: set[str] = set()
_TOOL_REGISTRY: dict[str, ToolMetadata] = {}


def _register_name(name: str) -> None:
    if name in _REGISTERED_TOOL_NAMES:
        raise RuntimeError(f"Tool {name!r} registered twice")
    _REGISTERED_TOOL_NAMES.add(name)


def get_preview_arg_default(name: str, arg_name: str) -> bool | None:
    """Default of ``arg_name`` in the tool's signature, the one owner of each tool's preview default."""
    mcp_mod = sys.modules.get("finance_cli.mcp_server")
    fn = getattr(mcp_mod, name, None) if mcp_mod is not None else None
    if callable(fn):
        try:
            sig = inspect.signature(fn)
            param = sig.parameters.get(arg_name)
            if param is not None and isinstance(param.default, bool):
                return param.default
        except Exception:
            pass
    if arg_name == "commit":
        return False
    return None


def register(name: str, meta: ToolMetadata) -> None:
    if name in _TOOL_REGISTRY:
        raise RuntimeError(f"Tool metadata for {name!r} registered twice")
    _TOOL_REGISTRY[name] = meta


def get(name: str) -> ToolMetadata | None:
    return _TOOL_REGISTRY.get(name)


def tool_for_cli_command(command_path: str) -> str | None:
    """Name of the tool declaring ``cli_command == command_path`` (dotted, underscores), else ``None``."""

    for name, meta in iter_registry():
        if meta.cli_command == command_path:
            return name
    return None


# CLI leaf commands that have no registry tool but never write: measured 2026-10-23 by handler reading (no
# INSERT/UPDATE/DELETE, no commit, no workspace file write, no external send); drift is caught by
# ``test_cli_read_only_commands_are_real_unmapped_leaves``. Dotted ``build_parser()`` leaf paths; a command
# with no registry tool and absent from this set stays mutating (``durability.command_is_mutating``).
# Deliberately excluded: ``interventions.list`` (``log_fires`` INSERTs ``intervention_log``),
# ``db.verify-backup`` (UPDATEs ``backup_log``), ``ingest.manifest.scan`` (writes ``manifest.json``).
CLI_READ_ONLY_COMMANDS: frozenset[str] = frozenset(
    {
        "agent.cost-report",
        "agent.cost.report",
        "agent.role.show",
        "db.seed.scan",
        "debt.portion.list",
        "dedup.review",
        "ingest.manifest.verify",
        "ingest.models.list",
        "ingest.models.show",
        "ingest.normalizer.sample",
        "ingest.normalizer.test",
        "projection",
        "reminders.list",
        "tax.adjustments.list",
        "tax.carryforwards.list",
        "tax.doc.expected",
        "tax.doc.list",
        "tax.doc.show",
        "tax.gate",
        "tax.home-office.compare",
        "tax.hostility.list",
        "tax.hostility.show",
        "tax.payments.list",
        "tax.prior-year.show",
        "tax.readiness",
        "tax.sources.list",
        "tax.sources.status",
        "tax.tables.diff",
        "tax.tables.verify",
        "txn.transfers.pattern.list",
        "weekly",
    }
)

_CLI_READ_ONLY_NORMALIZED: frozenset[str] = frozenset(path.replace("-", "_") for path in CLI_READ_ONLY_COMMANDS)


def cli_command_is_read_only(command_path: str) -> bool:
    """Whether dotted CLI leaf ``command_path`` is in :data:`CLI_READ_ONLY_COMMANDS` (hyphen/underscore-insensitive)."""

    return str(command_path or "").replace("-", "_") in _CLI_READ_ONLY_NORMALIZED


def iter_registry() -> Iterable[tuple[str, ToolMetadata]]:
    return iter(list(_TOOL_REGISTRY.items()))

def clear() -> None:
    """Reset the registry. Intended for mcp_server module re-execution (tests)."""
    _REGISTERED_TOOL_NAMES.clear()
    _TOOL_REGISTRY.clear()
    # Invalidate derived caches so the next access recomputes from the fresh registry.
    for module_name in (
        "finance_cli.gateway.tools",
        "finance_cli.sync.tool_classification",
    ):
        module = sys.modules.get(module_name)
        if module is None:
            continue
        module._all.cache_clear()
        module._derived.cache_clear()


def validate_registry(registered_names: Iterable[str] | None = None, *, strict: bool = False) -> None:
    registered = frozenset(_REGISTERED_TOOL_NAMES if registered_names is None else registered_names)
    classified = frozenset(_TOOL_REGISTRY)
    issues: list[str] = []

    unclassified = registered - classified
    if unclassified:
        issues.append(f"{len(unclassified)} unclassified tools")

    unknown = classified - registered
    if unknown:
        issues.append(f"{len(unknown)} classified tools not registered: {sorted(unknown)}")

    for name, meta in sorted(iter_registry()):
        if meta.onboarding_auto_approved and not meta.approval_required:
            issues.append(f"{name}: onboarding_auto_approved requires approval_required=True")
        if meta.coach_debt_payoff_auto_approved and not meta.approval_required:
            issues.append(
                f"{name}: coach_debt_payoff_auto_approved requires approval_required=True"
            )
        if meta.coach_emergency_fund_auto_approved and not meta.approval_required:
            issues.append(
                f"{name}: coach_emergency_fund_auto_approved requires approval_required=True"
            )
        if meta.coach_savings_goal_auto_approved and not meta.approval_required:
            issues.append(
                f"{name}: coach_savings_goal_auto_approved requires approval_required=True"
            )
        if meta.coach_spending_plan_auto_approved and not meta.approval_required:
            issues.append(
                f"{name}: coach_spending_plan_auto_approved requires approval_required=True"
            )
        if meta.coach_tax_readiness_auto_approved and not meta.approval_required:
            issues.append(
                f"{name}: coach_tax_readiness_auto_approved requires approval_required=True"
            )
        if meta.coach_homebuying_readiness_auto_approved and not meta.approval_required:
            issues.append(
                f"{name}: coach_homebuying_readiness_auto_approved requires approval_required=True"
            )
        if (
            meta.coach_retirement_contribution_readiness_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_retirement_contribution_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            meta.coach_retirement_income_readiness_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_retirement_income_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            meta.coach_investment_readiness_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_investment_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            meta.coach_estate_document_readiness_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_estate_document_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            meta.coach_financial_plan_intake_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_financial_plan_intake_auto_approved "
                "requires approval_required=True"
            )
        if (
            meta.coach_risk_insurance_readiness_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_risk_insurance_readiness_auto_approved "
                "requires approval_required=True"
            )
        if (
            meta.coach_advisor_handoff_readiness_auto_approved
            and not meta.approval_required
        ):
            issues.append(
                f"{name}: coach_advisor_handoff_readiness_auto_approved "
                "requires approval_required=True"
            )
        if meta.sync_behavior == "db_write" and meta.read_only:
            issues.append(f"{name}: db_write tools cannot be read_only")

    if not issues:
        return

    if strict:
        raise RuntimeError("; ".join(issues))

    for issue in issues:
        logger.warning("tool_registry warn: %s", issue)
