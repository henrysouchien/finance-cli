from __future__ import annotations

import asyncio

import pytest

from finance_cli import tool_registry
from finance_cli.gateway.tools import (
    ALL_NORMALIZER_TOOLS,
    APPROVAL_REQUIRED_TOOLS,
    BRIDGE_TOOLS,
    EXCLUDED_TOOLS,
    NORMALIZER_WRITE_TOOLS,
    NORMALIZER_SKILL_TOOLS,
    ONBOARDING_AUTO_APPROVED,
    READ_ONLY_TOOLS,
    REGULATED_SCOPE_EXCLUDED_TOOLS,
    VALID_SKILLS,
    WEB_EXCLUDED_TOOLS,
    WEB_IMPORT_TOOLS,
    _NON_ACTIVATABLE_SKILLS,
    needs_approval,
    web_excluded_tools,
)
from finance_cli.skills import SKILL_FILES


def test_needs_approval_false_for_read_only_tools() -> None:
    assert all(needs_approval(tool_name) is False for tool_name in READ_ONLY_TOOLS)


def test_needs_approval_true_for_approval_required_tools() -> None:
    assert all(needs_approval(tool_name) is True for tool_name in APPROVAL_REQUIRED_TOOLS)


def test_needs_approval_true_for_unknown_tool() -> None:
    assert needs_approval("unknown_tool_name") is True


def test_get_skill_is_read_only() -> None:
    assert "get_skill" in READ_ONLY_TOOLS


def test_activate_skill_is_read_only() -> None:
    assert "activate_skill" in READ_ONLY_TOOLS


def test_get_skill_does_not_need_approval() -> None:
    assert needs_approval("get_skill") is False


def test_activate_skill_does_not_need_approval() -> None:
    assert needs_approval("activate_skill") is False


def test_activate_skill_is_not_a_bridge_tool() -> None:
    assert "activate_skill" not in BRIDGE_TOOLS


def test_onboarding_is_non_activatable() -> None:
    assert "onboarding" in _NON_ACTIVATABLE_SKILLS


def test_valid_skills_derived_from_registry() -> None:
    assert VALID_SKILLS == frozenset(SKILL_FILES.keys())


def test_session_tools_are_read_only() -> None:
    assert "session_recap" in READ_ONLY_TOOLS
    assert "session_list" in READ_ONLY_TOOLS
    assert needs_approval("session_recap") is False
    assert needs_approval("session_list") is False


def test_excluded_tools_match_expected_set() -> None:
    assert EXCLUDED_TOOLS == {
        "agent_artifact_put",
        "ingest_statement",
        "ingest_csv",
        "ingest_batch",
        "export_csv",
        "export_summary",
        "export_wave",
        "biz_tax_package",
        "db_restore",
        "tax_closeout",
    }

def test_no_overlap_between_read_only_and_approval_required_tools() -> None:
    assert READ_ONLY_TOOLS.isdisjoint(APPROVAL_REQUIRED_TOOLS)


def test_web_excluded_tools_match_expected_set() -> None:
    assert WEB_EXCLUDED_TOOLS == {
        "statement_normalizer_list",
        "statement_normalizer_status",
        "normalizer_detect",
        "normalizer_validate",
        "statement_normalizer_sample_csv",
        "statement_normalizer_test",
        "statement_normalizer_stage",
        "statement_normalizer_activate",
        "statement_normalizer_import",
        "normalizer_update",
        "normalizer_register_institution",
        "setup_check",
        "setup_status",
        "db_backup",
        "db_export_preferences",
        "db_import_preferences",
        "db_backup_verify",
        "session_recap",
        "session_list",
        "advisory_target_allocation",
    } | _regulated_scope_flagged_tools()


def _regulated_scope_flagged_tools() -> frozenset[str]:
    return frozenset(name for name, meta in tool_registry.iter_registry() if meta.regulated_scope)


def test_regulated_scope_tools_are_hidden_from_gateway_chat_surfaces() -> None:
    flagged = _regulated_scope_flagged_tools()
    assert flagged, "no tool is registered with regulated_scope=True"
    # Derived from ToolMetadata.regulated_scope plus the read-only static seed; never a pinned literal set.
    assert flagged <= REGULATED_SCOPE_EXCLUDED_TOOLS
    assert REGULATED_SCOPE_EXCLUDED_TOOLS - flagged == {"advisory_target_allocation"}
    assert REGULATED_SCOPE_EXCLUDED_TOOLS <= WEB_EXCLUDED_TOOLS
    assert REGULATED_SCOPE_EXCLUDED_TOOLS.isdisjoint(BRIDGE_TOOLS)
    assert flagged & READ_ONLY_TOOLS == {"tax_review_gate_status"}


def test_normalizer_tool_sets_stay_in_sync() -> None:
    assert ALL_NORMALIZER_TOOLS <= WEB_EXCLUDED_TOOLS
    assert NORMALIZER_SKILL_TOOLS == ALL_NORMALIZER_TOOLS


def test_web_excluded_tools_default_includes_all_normalizer_tools() -> None:
    excluded = web_excluded_tools(None)

    assert ALL_NORMALIZER_TOOLS <= excluded


def test_web_excluded_tools_skill_unblocks_all_normalizer_tools() -> None:
    excluded = web_excluded_tools("normalizer_builder")

    assert excluded.isdisjoint(ALL_NORMALIZER_TOOLS)


def test_web_excluded_tools_onboarding_skill_unblocks_all_normalizer_tools() -> None:
    excluded = web_excluded_tools("onboarding")

    assert excluded.isdisjoint(ALL_NORMALIZER_TOOLS)


def test_web_excluded_tools_unknown_skill_unchanged() -> None:
    assert web_excluded_tools("some_other_skill") == web_excluded_tools(None)


def test_web_import_tools_match_expected_set() -> None:
    assert WEB_IMPORT_TOOLS == {"ingest_csv", "ingest_statement"}


def test_web_statement_import_lets_the_chat_answer_the_account_type() -> None:
    # Of the web import tools only the statement import can ask: a CSV's normalizer must state every row's type.
    import finance_cli.mcp_server as mcp_server

    tools = {tool.name: tool for tool in asyncio.run(mcp_server.mcp.list_tools(run_middleware=False))}
    assert "ingest_statement" in WEB_IMPORT_TOOLS
    schema = tools["ingest_statement"].parameters["properties"]["account_type"]
    choices = next(option["enum"] for option in schema["anyOf"] if "enum" in option)
    assert choices == ["checking", "savings", "credit_card"]
    assert "Is this a checking, savings or credit card account?" in schema["description"]


def test_onboarding_auto_approved_tools_match_expected_set() -> None:
    assert ONBOARDING_AUTO_APPROVED == {
        "setup_init",
        "plaid_sync",
        "plaid_balance_refresh",
        "cat_auto_categorize",
        "cat_normalize",
        "dedup_backfill_aliases",
        "dedup_cross_format",
        "subs_detect",
        "agent_session_write",
        "skill_state_set",
        "skill_state_clear",
        "skip_onboarding",
    }


def test_normalizer_sample_and_test_are_read_only() -> None:
    assert "statement_normalizer_sample_csv" in READ_ONLY_TOOLS
    assert "statement_normalizer_test" in READ_ONLY_TOOLS
    assert "statement_normalizer_sample_csv" in WEB_EXCLUDED_TOOLS
    assert "statement_normalizer_test" in WEB_EXCLUDED_TOOLS
    assert needs_approval("statement_normalizer_sample_csv") is False
    assert needs_approval("statement_normalizer_test") is False


def test_renamed_account_tools_require_approval() -> None:
    assert "bank_account_activate" in APPROVAL_REQUIRED_TOOLS
    assert "bank_account_deactivate" in APPROVAL_REQUIRED_TOOLS
    assert needs_approval("bank_account_activate") is True
    assert needs_approval("bank_account_deactivate") is True


def test_balance_update_requires_approval() -> None:
    assert "balance_update" in APPROVAL_REQUIRED_TOOLS
    assert "balance_update" not in READ_ONLY_TOOLS
    assert needs_approval("balance_update") is True


def test_normalizer_write_tools_require_approval() -> None:
    assert NORMALIZER_WRITE_TOOLS <= APPROVAL_REQUIRED_TOOLS
    assert NORMALIZER_WRITE_TOOLS.isdisjoint(READ_ONLY_TOOLS)
    assert all(needs_approval(tool_name) is True for tool_name in NORMALIZER_WRITE_TOOLS)


def test_opening_plaid_link_and_staging_a_reader_ask_nothing_saving_asks() -> None:
    # Plaid Link is the user's own consent flow; a staged reader takes effect on nothing until approved.
    assert needs_approval("plaid_link", {"include_balance": True, "include_liabilities": True}) is False
    assert needs_approval("statement_normalizer_stage", {"key": "kite_bank"}) is False
    assert needs_approval("normalizer_update", {"key": "kite_bank"}) is False
    # What saves something the user relies on still asks: the one teach-and-import card and an import.
    assert needs_approval("statement_normalizer_import", {"key": "kite_bank", "commit": True}) is True
    assert needs_approval("statement_normalizer_import", {"key": "kite_bank", "commit": False}) is False
    assert needs_approval("ingest_csv", {"file": "a.csv", "institution": "auto", "commit": True}) is True
    assert needs_approval("plaid_exchange", {"link_token": "link-1"}) is True


def test_normalizer_write_tools_subset_of_all() -> None:
    assert NORMALIZER_WRITE_TOOLS <= ALL_NORMALIZER_TOOLS


def test_agent_memory_update_requires_approval() -> None:
    assert "agent_memory_update" in APPROVAL_REQUIRED_TOOLS
    assert "agent_memory_update" not in ONBOARDING_AUTO_APPROVED
    assert needs_approval("agent_memory_update") is True


def test_skill_state_tools_require_approval() -> None:
    assert "skill_state_set" in APPROVAL_REQUIRED_TOOLS
    assert "skill_state_clear" in APPROVAL_REQUIRED_TOOLS
    assert "skill_state_set" not in READ_ONLY_TOOLS
    assert "skill_state_clear" not in READ_ONLY_TOOLS
    assert needs_approval("skill_state_set") is True
    assert needs_approval("skill_state_clear") is True


def test_skill_state_tools_auto_approved_during_onboarding() -> None:
    assert "skill_state_set" in ONBOARDING_AUTO_APPROVED
    assert "skill_state_clear" in ONBOARDING_AUTO_APPROVED


def _live_mcp_tool_names() -> frozenset[str]:
    import finance_cli.mcp_server as mcp_server

    return frozenset(
        tool.name
        for tool in asyncio.run(mcp_server.mcp.list_tools(run_middleware=False))
    )


def _approval_classes(meta: tool_registry.ToolMetadata) -> list[str]:
    classes = []
    if meta.read_only:
        classes.append("read-only")
    if meta.approval_required:
        classes.append("asks")
    if meta.no_approval_reason:
        classes.append("declares why it needs no approval")
    if meta.excluded_from_agent and not meta.approval_required:
        classes.append("never offered to an agent")
    return classes


def test_every_live_mcp_tool_has_exactly_one_approval_class() -> None:
    # Every tool is read-only, asks, declares why it needs no approval, or is never offered to an agent. A write
    # tool registered with none of these fails here, before anyone can offer it. Unclassified tools also break
    # the system prompt counts, the bridge catalog and AI-excel-addin's test_policy_tool_name_snapshot.
    registry = dict(tool_registry.iter_registry())
    assert _live_mcp_tool_names() == set(registry)
    wrong = {name: _approval_classes(meta) for name, meta in registry.items() if len(_approval_classes(meta)) != 1}
    assert not wrong, f"tools without exactly one approval class: {wrong}"


def test_only_the_declared_tools_offer_a_write_without_a_card() -> None:
    no_card: dict[str, str | None] = {}
    for name, meta in tool_registry.iter_registry():
        if meta.read_only:
            continue
        committing = {meta.preview_arg[0]: not meta.preview_arg[1]} if meta.preview_arg else {}
        if needs_approval(name, committing) is False:
            no_card[name] = meta.no_approval_reason
    assert set(no_card) == {"plaid_link", "statement_normalizer_stage", "normalizer_update"}
    assert all(reason and reason.strip() for reason in no_card.values())
    # The import tools are excluded from agents but offered to a web turn with an attachment, so they ask.
    assert WEB_IMPORT_TOOLS <= APPROVAL_REQUIRED_TOOLS


@pytest.mark.parametrize("skill", [None, "onboarding", "coach_spending_plan"])
def test_categorising_with_ai_asks_in_every_skill_and_its_preview_never_asks(skill) -> None:
    # A commit sends the rows' descriptions and amounts to the AI provider; its preview lists them and sends nothing.
    assert needs_approval("cat_auto_categorize", {"dry_run": True, "ai": True}, skill=skill) is False
    assert needs_approval("cat_auto_categorize", {"dry_run": False, "ai": "true", "ids": ["t1"]}, skill=skill) is True
    assert needs_approval("cat_auto_categorize", {"dry_run": True}, skill=skill) is False
    assert needs_approval("cat_auto_categorize", {"dry_run": False}, skill=skill) is (skill != "onboarding")


def test_classification_sets_have_no_dead_entries() -> None:
    live = _live_mcp_tool_names()
    classified = READ_ONLY_TOOLS | APPROVAL_REQUIRED_TOOLS | EXCLUDED_TOOLS
    dead = classified - live
    assert not dead, (
        f"{len(dead)} classified tool(s) no longer registered via @mcp.tool: {sorted(dead)}"
    )


def test_a_tool_cannot_both_ask_and_declare_it_needs_no_approval() -> None:
    with pytest.raises(ValueError, match="no_approval_reason"):
        tool_registry.ToolMetadata(sync_behavior="db_write", approval_required=True, no_approval_reason="harmless")
    with pytest.raises(ValueError, match="no_approval_reason"):
        tool_registry.ToolMetadata(sync_behavior="no_sync", read_only=True, no_approval_reason="harmless")
    with pytest.raises(ValueError, match="no_approval_reason"):
        tool_registry.ToolMetadata(sync_behavior="no_sync", no_approval_reason="  ")


def test_web_core_tools_are_registered_and_admitted_on_no_skill_web() -> None:
    from finance_cli.gateway.tools import WEB_CORE_TOOLS

    registered = {name for name, _meta in tool_registry.iter_registry()}
    assert WEB_CORE_TOOLS <= registered
    admitted_excluded = (set(EXCLUDED_TOOLS) | set(REGULATED_SCOPE_EXCLUDED_TOOLS) | set(web_excluded_tools(None)))
    assert WEB_CORE_TOOLS.isdisjoint(admitted_excluded)
    # Request 1 carries the core MCP tools plus run_agent, search_tools and one deferred framing tool.
    assert len(WEB_CORE_TOOLS) + 3 <= 48


def _rank_catalog() -> list[dict[str, object]]:
    return [
        {"name": "rules_add_keyword", "description": "Add a keyword categorization rule.",
         "input_schema": {"type": "object", "properties": {"keyword": {}, "category": {}}}},
        {"name": "rules_list", "description": "List categorization rules.", "input_schema": {"type": "object", "properties": {}}},
        {"name": "biz_pl", "description": "Business income statement (P&L) for a period.",
         "input_schema": {"type": "object", "properties": {"year": {}}}},
        {"name": "loan_list", "description": "List manual loans.", "input_schema": {"type": "object", "properties": {}}},
    ]


def test_rank_deferred_tools_exact_names_first_then_query_matches() -> None:
    from finance_cli.gateway.tools import rank_deferred_tools

    ranked = rank_deferred_tools("keyword rules", ["loan_list", "not_a_tool"], 3, _rank_catalog())

    assert [tool["name"] for tool in ranked] == ["loan_list", "rules_add_keyword", "rules_list"]


def test_rank_deferred_tools_honours_limit_and_unmatched_query() -> None:
    from finance_cli.gateway.tools import rank_deferred_tools

    assert [tool["name"] for tool in rank_deferred_tools("business income", None, 1, _rank_catalog())] == ["biz_pl"]
    assert rank_deferred_tools("weather forecast", None, 5, _rank_catalog()) == []
    many = [{"name": f"report_{index}", "description": "report export"} for index in range(30)]
    assert len(rank_deferred_tools("report", None, 99, many)) == 20


def test_search_tools_needs_no_approval() -> None:
    assert needs_approval("search_tools") is False
