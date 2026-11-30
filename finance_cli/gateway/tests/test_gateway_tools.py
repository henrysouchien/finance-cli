from __future__ import annotations

import pytest

from finance_cli.gateway.tools import (
    ALL_NORMALIZER_TOOLS,
    BRIDGE_TOOLS,
    WEB_EXCLUDED_TOOLS,
    _BRIDGE_EXCLUDES_STATIC,
    _TAX_PREP_WEB_UNBLOCKED_TOOLS,
    needs_approval,
    web_excluded_tools,
)

_TAX_PREP_SKILLS = ("tax_prep", "tax_prep_assist")
_ALWAYS_WEB_EXCLUDED = (
    "db_export_preferences",
    "db_import_preferences",
    "session_recap",
    "session_list",
)


def test_web_excluded_tools_default_includes_all_normalizer_tools() -> None:
    assert ALL_NORMALIZER_TOOLS <= web_excluded_tools(None)


def test_web_excluded_tools_skill_unblocks_all_normalizer_tools() -> None:
    assert web_excluded_tools("normalizer_builder").isdisjoint(ALL_NORMALIZER_TOOLS)


def test_web_excluded_tools_onboarding_skill_unblocks_all_normalizer_tools() -> None:
    assert web_excluded_tools("onboarding").isdisjoint(ALL_NORMALIZER_TOOLS)


def test_web_excluded_tools_unknown_skill_unchanged() -> None:
    assert web_excluded_tools("some_other_skill") == web_excluded_tools(None)


def test_tax_prep_web_unblocked_tools_constant() -> None:
    assert _TAX_PREP_WEB_UNBLOCKED_TOOLS == frozenset(
        {"db_backup", "db_backup_verify", "setup_check"}
    )


@pytest.mark.parametrize("skill", _TAX_PREP_SKILLS)
def test_web_excluded_tools_tax_prep_unblocks_backup_and_setup_check(skill: str) -> None:
    excluded = web_excluded_tools(skill)
    assert "db_backup" not in excluded
    assert "db_backup_verify" not in excluded
    assert "setup_check" not in excluded
    assert excluded == WEB_EXCLUDED_TOOLS - _TAX_PREP_WEB_UNBLOCKED_TOOLS


@pytest.mark.parametrize("skill", [None, "coach_tax_readiness", "some_other_skill"])
def test_web_excluded_tools_default_and_other_skills_exclude_backup_and_setup_check(
    skill: str | None,
) -> None:
    excluded = web_excluded_tools(skill)
    assert _TAX_PREP_WEB_UNBLOCKED_TOOLS <= excluded
    assert excluded == WEB_EXCLUDED_TOOLS


@pytest.mark.parametrize("skill", ["normalizer_builder", "onboarding"])
def test_web_excluded_tools_normalizer_skills_do_not_unblock_tax_prep_tools(skill: str) -> None:
    excluded = web_excluded_tools(skill)
    assert _TAX_PREP_WEB_UNBLOCKED_TOOLS <= excluded
    assert excluded.isdisjoint(ALL_NORMALIZER_TOOLS)


@pytest.mark.parametrize("skill", _TAX_PREP_SKILLS)
def test_web_excluded_tools_tax_prep_keeps_other_exclusions(skill: str) -> None:
    excluded = web_excluded_tools(skill)
    for name in _ALWAYS_WEB_EXCLUDED:
        assert name in excluded
    assert ALL_NORMALIZER_TOOLS <= excluded


@pytest.mark.parametrize("skill", [None, *_TAX_PREP_SKILLS])
def test_bridge_tools_exclusions_unaffected_by_skill(skill: str | None) -> None:
    web_excluded_tools(skill)
    assert BRIDGE_TOOLS.isdisjoint(_BRIDGE_EXCLUDES_STATIC)
    assert BRIDGE_TOOLS.isdisjoint(_TAX_PREP_WEB_UNBLOCKED_TOOLS)
    assert BRIDGE_TOOLS.isdisjoint(_ALWAYS_WEB_EXCLUDED)


def test_normalizer_tools_that_take_effect_ask_and_staging_does_not() -> None:
    # Staging a candidate reader takes effect on nothing until an approved card activates it.
    assert needs_approval("statement_normalizer_stage") is False
    assert needs_approval("normalizer_update") is False
    # Activation and teach-and-import preview by default (the approval card's own preview); the committing call asks.
    assert needs_approval("statement_normalizer_activate", {"key": "kite_bank"}) is False
    assert needs_approval("statement_normalizer_activate", {"key": "kite_bank", "commit": True}) is True
    assert needs_approval("statement_normalizer_import", {"key": "kite_bank", "commit": True}) is True
    assert needs_approval("normalizer_register_institution") is True


def test_bank_account_tools_require_approval() -> None:
    assert needs_approval("bank_account_activate") is True
    assert needs_approval("bank_account_deactivate") is True


def test_regulated_read_only_tax_gate_status_is_hidden_but_read_only() -> None:
    from finance_cli.gateway.tools import READ_ONLY_TOOLS, REGULATED_SCOPE_EXCLUDED_TOOLS

    assert "tax_review_gate_status" in READ_ONLY_TOOLS
    assert "tax_review_gate_status" in REGULATED_SCOPE_EXCLUDED_TOOLS
    assert "tax_review_gate_status" in WEB_EXCLUDED_TOOLS
    assert "tax_review_gate_status" not in BRIDGE_TOOLS
    assert needs_approval("tax_review_gate_status") is False


def test_regulated_scope_derivation_has_no_pinned_tax_literal() -> None:
    from finance_cli import tool_registry
    from finance_cli.gateway.tools import REGULATED_SCOPE_EXCLUDED_TOOLS, _REGULATED_SCOPE_EXCLUDED_STATIC

    flagged = frozenset(name for name, meta in tool_registry.iter_registry() if meta.regulated_scope)
    assert flagged <= REGULATED_SCOPE_EXCLUDED_TOOLS
    assert REGULATED_SCOPE_EXCLUDED_TOOLS == _REGULATED_SCOPE_EXCLUDED_STATIC | flagged
    assert not {name for name in _REGULATED_SCOPE_EXCLUDED_STATIC if name.startswith("tax_")}
    assert {"tax_review_gate_status", "tax_handoff", "tax_closeout"} <= flagged
    assert "tax_deadline" not in flagged
    assert "tax_gates_show" not in flagged
    assert "tax_closeout_checklist" not in flagged
