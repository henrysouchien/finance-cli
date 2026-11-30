"""Tests for H12+H20 `ToolMetadata.preview_arg`, `auto_approve_skills`, and scoped batch approvals."""

from __future__ import annotations

import asyncio
import inspect

from finance_cli import mcp_server, tool_registry
from finance_cli.gateway.tools import (
    check_scoped_batch_approval,
    compute_ids_hash,
    needs_approval,
)
from finance_cli.telegram_bot.approval import resolve_human_gate_definition
from finance_cli.tool_registry import ToolMetadata


def test_every_db_write_tool_with_commit_or_dry_run_declares_preview_arg() -> None:
    checked = 0
    for name, meta in sorted(tool_registry.iter_registry()):
        if meta.sync_behavior != "db_write":
            continue
        fn = getattr(mcp_server, name, None)
        if fn is None:
            continue
        sig = inspect.signature(fn)
        has_commit = "commit" in sig.parameters
        has_dry_run = "dry_run" in sig.parameters
        if not (has_commit or has_dry_run):
            continue
        checked += 1
        assert meta.preview_arg is not None, (
            f"db_write tool {name!r} has commit/dry_run parameter but no ToolMetadata.preview_arg"
        )
        arg_name, preview_val = meta.preview_arg
        if has_commit:
            assert (arg_name, preview_val) == ("commit", False), name
            assert sig.parameters["commit"].default is False, (
                f"{name!r} commit parameter must default to False (preview-by-default)"
            )
        else:
            assert (arg_name, preview_val) == ("dry_run", True), name
    assert checked >= 70


def test_filing_export_uses_freeze_for_preview_and_approval() -> None:
    signature = inspect.signature(mcp_server.tax_filing_export)
    assert "commit" not in signature.parameters
    assert signature.parameters["freeze"].default is False
    assert signature.parameters["output_format"].default == "json"
    assert tool_registry.get("tax_filing_export").preview_arg == ("freeze", False)
    assert tool_registry.get_preview_arg_default("tax_filing_export", "freeze") is False
    assert needs_approval("tax_filing_export", {}) is False
    assert needs_approval("tax_filing_export", {"freeze": False}) is False
    assert needs_approval("tax_filing_export", {"verify": "tfs_snapshot"}) is False
    assert needs_approval("tax_filing_export", {"freeze": True}) is True
    assert needs_approval("tax_filing_export", {"freeze": "true"}) is True


def test_preview_calls_need_no_approval_while_commit_calls_require_approval() -> None:
    # 1. `commit: bool = False` preview-by-default tools (`ingest_csv`, `agent_job_continue`):
    assert needs_approval("ingest_csv", {}) is False
    assert needs_approval("ingest_csv", {"commit": False}) is False
    assert needs_approval("ingest_csv", {"commit": "false"}) is False
    assert needs_approval("ingest_csv", {"commit": True}) is True
    assert needs_approval("ingest_csv", {"commit": "true"}) is True
    assert needs_approval("ingest_csv") is True

    assert needs_approval("agent_job_continue", {"job_id": "job-1"}) is False
    assert needs_approval("agent_job_continue", {"job_id": "job-1", "commit": False}) is False
    assert needs_approval("agent_job_continue", {"job_id": "job-1", "commit": True}) is True

    # 2. `dry_run: bool = True` preview-by-default tools (`cat_auto_categorize`, `dedup_cross_format`):
    assert needs_approval("cat_auto_categorize", {}) is False
    assert needs_approval("cat_auto_categorize", {"dry_run": True}) is False
    assert needs_approval("cat_auto_categorize", {"dry_run": False}) is True

    # 3. Single-id dual-path tools (`txn_add`, `txn_categorize`, `txn_deactivate`):
    #    Passing `dry_run=True` is a preview (no approval); omitting `dry_run` or `dry_run=False` commits (needs approval).
    assert needs_approval("txn_add", {"dry_run": True, "amount_cents": -1200}) is False
    assert needs_approval("txn_add", {"dry_run": False, "amount_cents": -1200}) is True
    assert needs_approval("txn_add", {"amount_cents": -1200}) is True
    assert needs_approval("txn_deactivate", {"id": "tx_1", "dry_run": True}) is False
    assert needs_approval("txn_deactivate", {"id": "tx_1", "dry_run": "true"}) is False
    assert needs_approval("txn_deactivate", {"id": "tx_1", "dry_run": " true"}) is True
    assert needs_approval("txn_deactivate", {"id": "tx_1", "dry_run": "true\n"}) is True
    assert needs_approval("txn_deactivate", {"id": "tx_1", "dry_run": False}) is True
    assert needs_approval("txn_deactivate", {"id": "tx_1"}) is True

    # 4. Multi-row `dry_run: bool = True` tools preview by default (R-M1): `subs_detect` writes only on dry_run=False.
    assert needs_approval("subs_detect", {}) is False
    assert needs_approval("subs_detect", {"dry_run": False}) is True


def test_every_listed_tool_carries_annotations_derived_from_the_registry() -> None:
    tools = asyncio.run(mcp_server.mcp.list_tools(run_middleware=False))
    assert len(tools) == len(list(tool_registry.iter_registry()))
    for tool in tools:
        meta = tool_registry.get(tool.name)
        assert meta is not None, tool.name
        hints = tool.annotations
        assert hints is not None, f"{tool.name} has no MCP annotations"
        assert hints.read_only_hint is meta.read_only, tool.name
        if meta.read_only:
            assert hints.destructive_hint is None and hints.idempotent_hint is None, tool.name
        else:
            assert (hints.destructive_hint, hints.idempotent_hint) == (True, False), tool.name


def test_no_approval_required_tool_is_read_only() -> None:
    offenders = sorted(
        name for name, meta in tool_registry.iter_registry() if meta.approval_required and meta.read_only
    )
    assert offenders == []


def test_auto_approve_skills_frozenset_and_scoped_batch_approval_ids_and_plan_hash() -> None:
    meta = ToolMetadata(
        sync_behavior="db_write",
        approval_required=True,
        auto_approve_skills=frozenset({"onboarding", "coach_tax_readiness"}),
    )
    assert meta.onboarding_auto_approved is True
    assert meta.coach_tax_readiness_auto_approved is True
    assert "onboarding" in meta.auto_approve_skills
    assert "coach_tax_readiness" in meta.auto_approve_skills

    # Scoped batch approval bound to 46 transaction IDs + plan_hash:
    approved_ids = [f"txn_{i:03d}" for i in range(1, 47)]
    ids_hash = compute_ids_hash(approved_ids)
    plan_hash = "sha256:" + "a" * 64
    scope = {
        "gate_id": "ledger_mutation_approval",
        "tool": "txn_categorize",
        "max_calls": 1,
        "ids_hash": ids_hash,
        "approved_ids": approved_ids,
        "plan_hash": plan_hash,
    }

    # Exact approved batch executes without re-prompting:
    commit_input = {
        "ids": ",".join(approved_ids),
        "category": "Software & Subscriptions",
        "dry_run": False,
        "expect_plan": plan_hash,
    }
    assert check_scoped_batch_approval("txn_categorize", commit_input, scope, calls_used=0) is True
    assert (
        needs_approval(
            "txn_categorize",
            commit_input,
            approval_scope=scope,
            calls_used=0,
        )
        is False
    )

    # Adding an unseen 47th ID (`txn_999`) outside `ids_hash` is rejected and re-prompts:
    unseen_id_input = {
        "ids": ",".join([*approved_ids, "txn_999"]),
        "category": "Software & Subscriptions",
        "dry_run": False,
        "expect_plan": plan_hash,
    }
    assert check_scoped_batch_approval("txn_categorize", unseen_id_input, scope, calls_used=0) is False
    assert (
        needs_approval(
            "txn_categorize",
            unseen_id_input,
            approval_scope=scope,
            calls_used=0,
        )
        is True
    )

    # Drifted `plan_hash` is rejected and re-prompts:
    drifted_plan_input = {
        **commit_input,
        "expect_plan": "sha256:" + "b" * 64,
    }
    assert (
        needs_approval(
            "txn_categorize",
            drifted_plan_input,
            approval_scope=scope,
            calls_used=0,
        )
        is True
    )

    # Exceeding `max_calls` re-prompts:
    assert (
        needs_approval(
            "txn_categorize",
            commit_input,
            approval_scope=scope,
            calls_used=1,
        )
        is True
    )

    # Missing `tool` or missing both `plan_hash` and `ids_hash` is rejected:
    assert check_scoped_batch_approval("txn_categorize", commit_input, {"max_calls": 1000}, calls_used=0) is False
    assert check_scoped_batch_approval("txn_categorize", commit_input, {"tool": "txn_categorize", "max_calls": 1000}, calls_used=0) is False
    assert check_scoped_batch_approval("txn_categorize", commit_input, {"plan_hash": plan_hash, "max_calls": 1}, calls_used=0) is False

    # `human_gates.yaml` gate IDs resolve cleanly:
    assert resolve_human_gate_definition("login:chase")["blocks"] == ["source_fetch"]
    assert resolve_human_gate_definition("send_click")["blocks"] == ["filing_submit"]
    assert resolve_human_gate_definition("ledger_mutation_approval")["evidence"] == "plan_hash"
    assert resolve_human_gate_definition("waiver:item-1099-int")["blocks"] == ["review_gate"]
