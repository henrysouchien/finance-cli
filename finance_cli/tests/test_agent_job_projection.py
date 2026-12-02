"""Tests for Phase 4 H19/U8 `agent job show|resume|list|inbox` read-only projections and `agent job continue`."""

from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

os.environ["FINANCE_CLI_DISABLE_DOTENV"] = "1"
os.environ["FINANCE_CLI_REQUIRE_DB_ENCRYPTION"] = "off"
os.environ.pop("DATABASE_URL", None)

from agent_gateway.runner_state import StreamTurnResult
from agent_gateway.task_registry import TaskRegistry, TaskState
from hank_model_transport.multi_user.billing import UsageEvent
from model_authority.bind import CapabilityBind

from finance_cli import mcp_server
from finance_cli.commands import agent_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.operator_seat import OperatorSeatRefused


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_agent_job_projections_are_read_only_surface_failed_spawns_and_continue_resumes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    # Do NOT insert a `tenant_marker` row before step 4: verifies that an unprovisioned
    # local CLI DB without a `tenant_marker` row succeeds on `agent_job_continue(commit=True)`
    # (`163f34ca` P1 repair).
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type, balance_current_cents, is_active)
            VALUES ('acct_resume_1', 'Resume Bank', 'Resume Checking', 'checking', 420000, 1)
            """
        )
        conn.commit()
    monkeypatch.setattr(mcp_server, "_get_data_dir", lambda: tmp_path)

    # Build a canonical parked AdmittedTask bound to claude-haiku-5-5 with a non-empty tool_grant (acct_list)
    # and frozen credential_ref="gen:job-tax-2025-001:3":
    frozen_bind = CapabilityBind(
        schema_version="1.0",
        capability_id="session.driver",
        model_key="anthropic.claude-haiku-5-5",
        provider="anthropic",
        upstream_model="claude-haiku-5-5",
        adapter="anthropic.messages",
        protocol_profile="messages.adaptive",
        route="anthropic.public",
        effort="none",
        credential_ref="gen:job-tax-2025-001:3",
        credential_principal="service",
        run_mode="interactive",
        selection_source="capability_default",
        registry_revision="2026-10-14.1",
        policy_revision="2026-10-14.1",
    )
    admitted_task = agent_cmd.build_admitted_task_for_job(
        "job-tax-2025-001",
        agent_name="tax_prep_orchestrator",
        objective="Complete 2025 Schedule C tie-out",
        model_bind=frozen_bind,
        tool_definitions=[
            {
                "name": "account_list",
                "description": "List accounts",
                "input_schema": {"type": "object", "properties": {}},
            }
        ],
    )

    registry = TaskRegistry()
    root_entry = registry.register(
        "workflow",
        agent_name="tax_prep_orchestrator",
        task_id="job-tax-2025-001",
        workflow="tax_prep",
        completed_stages=["profile_intake", "document_inventory"],
        current_stage="schedule_c_tieout",
        artifact_refs=["sha256:" + "a" * 64, "sha256:" + "b" * 64],
        cost_so_far_usd=0.42,
        frozen_generation_ref="gen:job-tax-2025-001:3",
        transcript_messages=[
            {"role": "user", "content": "Start 2025 Schedule C tie-out"},
            {"role": "assistant", "content": "Parked after step 1 due to usage limit."},
        ],
        children=[
            {
                "job_id": "sub1:job-tax-2025-001",
                "role": "driver",
                "state": "completed",
                "outcome_type": "succeeded",
                "worker_prose": "Imported 240 checking transactions.",
                "task_result": {"execution": {"status": "succeeded"}},
            },
            {
                "job_id": "sub2:job-tax-2025-001",
                "role": "driver",
                "state": "completed",
                # Worker prose claims "done", but runner settlement recorded tool failure:
                "worker_prose": "done — all 1099-NEC forms imported and verified.",
                "task_result": {
                    "execution": {
                        "status": "failed",
                        "terminal_reason": "tool_execution_failed: ingest_statement",
                    }
                },
            },
            {
                "job_id": "sub3:job-tax-2025-001",
                "role": "advisor",
                "state": "awaiting_approval",
                "gate_id": "gate:ruling-home-office",
                "tool": "rulings_apply",
                "plan_hash": "sha256:" + "c" * 64,
            },
        ],
    )
    root_entry.admitted_task = admitted_task
    registry.park(
        root_entry.task_id,
        result={
            "reason": "usage_limit",
            "resume_after": "2026-10-25T00:00:00+00:00",
            "job_id": root_entry.task_id,
        },
    )
    assert root_entry.state == TaskState.PARKED

    journal_path = agent_cmd.save_registry_journal(
        registry,
        data_dir=tmp_path,
    )
    initial_journal_sha256 = _sha256_file(journal_path)

    # 1. `agent job show` is read-only and projects completed stages, open human gates,
    #    children with transcript-derived outcome_type, and failed_spawns:
    show_res = mcp_server.agent_job_show(job_id="job-tax-2025-001")
    assert _sha256_file(journal_path) == initial_journal_sha256
    packet = show_res["data"]
    assert packet["job_id"] == "job-tax-2025-001"
    assert packet["state"] == "parked"
    assert packet["completed_stages"] == ["profile_intake", "document_inventory"]
    assert packet["current_stage"] == "schedule_c_tieout"
    assert len(packet["open_human_gates"]) == 1
    assert packet["open_human_gates"][0]["gate_id"] == "gate:ruling-home-office"
    assert packet["open_human_gates"][0]["tool"] == "rulings_apply"
    assert len(packet["children"]) == 3
    # Child 2 must settle failed from task_result.execution.status despite "done" worker_prose:
    child_by_id = {c["job_id"]: c for c in packet["children"]}
    assert child_by_id["sub1:job-tax-2025-001"]["outcome_type"] == "succeeded"
    assert child_by_id["sub2:job-tax-2025-001"]["state"] == "failed"
    assert child_by_id["sub2:job-tax-2025-001"]["outcome_type"] == "failed"
    assert len(packet["failed_spawns"]) == 1
    assert packet["failed_spawns"][0]["job_id"] == "sub2:job-tax-2025-001"
    assert packet["artifact_refs"] == ["sha256:" + "a" * 64, "sha256:" + "b" * 64]
    assert packet["cost_so_far_usd"] == 0.42

    # 2. `agent job resume` returns the resume packet with zero side effects:
    resume_res = mcp_server.agent_job_resume(job_id="job-tax-2025-001")
    assert _sha256_file(journal_path) == initial_journal_sha256
    assert resume_res["data"]["read_only_projection"] is True
    assert resume_res["data"]["state"] == "parked"

    # 3. `agent job list` and `agent job inbox` are read-only projections:
    list_res = mcp_server.agent_job_list(state="parked")
    inbox_res = mcp_server.agent_job_inbox()
    assert _sha256_file(journal_path) == initial_journal_sha256
    assert list_res["data"]["count"] == 1
    assert len(inbox_res["data"]["parked_jobs"]) == 1
    assert len(inbox_res["data"]["open_human_gates"]) == 1
    assert len(inbox_res["data"]["failed_spawns"]) == 1
    assert inbox_res["data"]["failed_spawns"][0]["job_id"] == "sub2:job-tax-2025-001"

    # 4. `agent job continue` via MCP entry point previews by default (no journal mutation)
    #    and `--commit` resumes the preserved AdmittedTask via TaskRegistry.continue_task
    #    and AgentRunner.resume_sub_agent without any injected continuation_runner:
    preview_cont = mcp_server.agent_job_continue(
        job_id="job-tax-2025-001",
        commit=False,
        reason="",
        message="Steer: skip duplicate 1099-NEC",
    )
    assert preview_cont["data"]["dry_run"] is True
    assert preview_cont["data"]["plan_hash"].startswith("sha256:")
    assert _sha256_file(journal_path) == initial_journal_sha256

    observed_resumed_turns: list[dict[str, Any]] = []

    async def _fake_stream_turn(
        self: gateway_server.AgentRunner,
        *,
        client: Any,
        config: dict[str, Any],
        current_messages: list[dict[str, Any]] | None = None,
        **_extra: Any,
    ) -> tuple[Any, StreamTurnResult]:
        msgs = list(current_messages or ())
        observed_resumed_turns.append(
            {
                "model": config.get("model"),
                "credential_ref": self.capability_execution.bind.credential_ref,
                "messages": msgs,
            }
        )
        await self._aggregator.record(
            UsageEvent(
                user_id=self._usage_user_id,
                session_id=self._full_session_id,
                request_id=self._request_id,
                parent_turn_id=self._parent_turn_id,
                timestamp=1.0,
                model=str(config.get("model") or "claude-haiku-5-5"),
                input_tokens=60,
                output_tokens=30,
                cache_read_tokens=0,
                cache_creation_tokens=0,
                cost_usd=0.001,
                rate_table_version=self._rate_table_version,
                billing_mode=self._billing_mode,
                channel=self._channel,
                provider="anthropic",
                capability_bind=self.capability_execution.bind.to_json(),
                provider_reported_model=str(config.get("model") or "claude-haiku-5-5"),
            )
        )
        if len(observed_resumed_turns) == 1:
            return client, StreamTurnResult(
                full_text="Listing accounts from real finance DB.",
                tool_uses=[("toolu_resume_1", "account_list", {})],
                stop_reason="tool_use",
                content_blocks=[
                    {"type": "text", "text": "Listing accounts from real finance DB."},
                    {"type": "tool_use", "id": "toolu_resume_1", "name": "account_list", "input": {}},
                ],
            )
        text = "Resumed on frozen generation and completed Schedule C tie-out."
        return client, StreamTurnResult(
            full_text=text,
            tool_uses=[],
            stop_reason="end_turn",
            content_blocks=[{"type": "text", "text": text}],
        )

    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", _fake_stream_turn)

    commit_cont = mcp_server.agent_job_continue(
        job_id="job-tax-2025-001",
        commit=True,
        reason="Quota reset; resume Schedule C tieout",
        message="Steer: skip duplicate 1099-NEC",
    )
    assert "data" in commit_cont, commit_cont
    assert commit_cont["data"]["dry_run"] is False
    assert commit_cont["data"]["frozen_generation_ref"] == "gen:job-tax-2025-001:3"
    assert commit_cont["data"]["admitted_capability_bind"]["credential_ref"] == "gen:job-tax-2025-001:3"
    assert commit_cont["data"]["admitted_capability_bind"]["upstream_model"] == "claude-haiku-5-5"
    assert commit_cont["data"]["granted_tools"] == ["account_list"]
    assert len(observed_resumed_turns) == 2
    assert observed_resumed_turns[0]["model"] == "claude-haiku-5-5"
    assert observed_resumed_turns[0]["credential_ref"] == "gen:job-tax-2025-001:3"
    # Pre-park history and steer message are both present in Turn 1:
    turn1_dump = str(observed_resumed_turns[0]["messages"])
    assert "Parked after step 1 due to usage limit." in turn1_dump
    assert "Steer: skip duplicate 1099-NEC" in turn1_dump
    # Real `account_list` tool result ("Resume Checking") is present in Turn 2:
    turn2_dump = str(observed_resumed_turns[1]["messages"])
    assert "Resume Checking" in turn2_dump
    assert commit_cont["data"]["state"] == "completed"
    assert _sha256_file(journal_path) != initial_journal_sha256

    show_after = mcp_server.agent_job_show(job_id="job-tax-2025-001")
    assert show_after["data"]["state"] == "completed"
    assert "schedule_c_tieout" in show_after["data"]["completed_stages"]
    assert show_after["data"]["state_history"] == ["parked", "running", "completed"]

    # 5. A resumed job that attempts an approval-required mutation (`agent_memory_update`)
    # parks in `awaiting_approval` via `needs_approval` + `ApprovalPark` BEFORE writing:
    admitted_mut_task = agent_cmd.build_admitted_task_for_job(
        "job-tax-2025-mut-002",
        agent_name="tax_prep_orchestrator",
        objective="Update agent memory with Schedule C notes",
        model_bind=frozen_bind,
        tool_definitions=[
            {
                "name": "agent_memory_update",
                "description": "Replace agent_memory.md",
                "input_schema": {
                    "type": "object",
                    "properties": {"content": {"type": "string"}},
                    "required": ["content"],
                },
            }
        ],
    )
    reg2 = TaskRegistry()
    mut_entry = reg2.register(
        "workflow",
        agent_name="tax_prep_orchestrator",
        task_id="job-tax-2025-mut-002",
        workflow="tax_prep",
        current_stage="memory_writeback",
        frozen_generation_ref="gen:job-tax-2025-001:3",
    )
    mut_entry.admitted_task = admitted_mut_task
    reg2.park(
        mut_entry.task_id,
        result={
            "reason": "usage_limit",
            "resume_after": "2026-10-25T00:00:00+00:00",
        },
    )
    agent_cmd.save_registry_journal(reg2, data_dir=tmp_path)

    async def _fake_stream_turn_mut(
        self: gateway_server.AgentRunner,
        *,
        client: Any,
        config: dict[str, Any],
        **_extra: Any,
    ) -> tuple[Any, StreamTurnResult]:
        await self._aggregator.record(
            UsageEvent(
                user_id=self._usage_user_id,
                session_id=self._full_session_id,
                request_id=self._request_id,
                parent_turn_id=self._parent_turn_id,
                timestamp=1.0,
                model=str(config.get("model") or "claude-haiku-5-5"),
                input_tokens=50,
                output_tokens=20,
                cache_read_tokens=0,
                cache_creation_tokens=0,
                cost_usd=0.0002,
                rate_table_version=self._rate_table_version,
                billing_mode=self._billing_mode,
                channel=self._channel,
                provider="anthropic",
                capability_bind=self.capability_execution.bind.to_json(),
                provider_reported_model=str(config.get("model") or "claude-haiku-5-5"),
            )
        )
        return client, StreamTurnResult(
            full_text="Attempting approval-required memory update.",
            tool_uses=[
                (
                    "toolu_mut_1",
                    "agent_memory_update",
                    {"content": "# Unapproved memory write"},
                )
            ],
            stop_reason="tool_use",
            content_blocks=[
                {"type": "text", "text": "Attempting approval-required memory update."},
                {
                    "type": "tool_use",
                    "id": "toolu_mut_1",
                    "name": "agent_memory_update",
                    "input": {"content": "# Unapproved memory write"},
                },
            ],
        )

    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", _fake_stream_turn_mut)
    mut_cont = mcp_server.agent_job_continue(
        job_id="job-tax-2025-mut-002",
        commit=True,
        reason="Resume and verify approval park",
    )
    assert mut_cont["data"]["state"] == "awaiting_approval"
    assert not (tmp_path / "agent_memory.md").exists()
    mut_show = mcp_server.agent_job_show(job_id="job-tax-2025-mut-002")
    assert mut_show["data"]["state"] == "awaiting_approval"
    assert len(mut_show["data"]["open_human_gates"]) >= 1

    # 6. Verify ungranted tools (`account_set_type` when only `account_list` is in `tool_grant`)
    # are refused with `tool_not_granted`, and that empty `transcript_messages` uses
    # `admitted_task.objective` (never unrelated `BotStore` chat rows):
    inproc = gateway_server._InProcessFinanceMcpClient(
        tmp_path,
        [{"name": "account_list", "description": "List accounts"}],
    )
    ungranted_res, ungranted_err = asyncio.run(
        inproc.call_tool("account_set_type", {"id": "acct_resume_1", "account_type": "savings"})
    )
    assert ungranted_res is None
    assert ungranted_err is not None
    assert ungranted_err["code"] == "tool_not_granted"
    with connect(db_path) as conn:
        row = conn.execute(
            "SELECT account_type FROM accounts WHERE id = 'acct_resume_1'"
        ).fetchone()
        assert row["account_type"] == "checking"

    # Verify tenant mismatch is rejected when `expected_user_id` is set (`"99"` vs marker `'42'`):
    with connect(db_path) as conn:
        conn.execute("INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, '42')")
        conn.commit()
    wrong_tenant_client = gateway_server._InProcessFinanceMcpClient(
        tmp_path,
        [{"name": "account_list", "description": "List accounts"}],
        expected_user_id="99",
    )
    wrong_res, wrong_err = asyncio.run(wrong_tenant_client.call_tool("account_list", {}))
    assert wrong_err is not None
    assert "tenant" in wrong_err["message"].lower() or "mismatch" in wrong_err["message"].lower()


def test_cli_handle_job_continue_uses_ensure_data_dir_records_cost_and_state_history(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    other_cwd = tmp_path / "other_cwd"
    other_cwd.mkdir()
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.delenv("ANTHROPIC_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.chdir(other_cwd)

    frozen_bind = CapabilityBind(
        schema_version="1.0",
        capability_id="session.driver",
        model_key="anthropic.claude-haiku-5-5",
        provider="anthropic",
        upstream_model="claude-haiku-5-5",
        adapter="anthropic.messages",
        protocol_profile="messages.adaptive",
        route="anthropic.public",
        effort="none",
        credential_ref="gen:job-cli-cont-1:1",
        credential_principal="service",
        run_mode="interactive",
        selection_source="capability_default",
        registry_revision="2026-10-14.1",
        policy_revision="2026-10-14.1",
    )
    registry = TaskRegistry()
    entry = registry.register(
        "workflow",
        agent_name="tax_prep_orchestrator",
        task_id="job-cli-cont-1",
        workflow="tax_prep",
        transcript_messages=[{"role": "user", "content": "Start CLI continuation"}],
    )
    entry.admitted_task = agent_cmd.build_admitted_task_for_job(
        "job-cli-cont-1",
        agent_name="tax_prep_orchestrator",
        objective="CLI continuation attribution",
        model_bind=frozen_bind,
        tool_definitions=[
            {
                "name": "account_list",
                "description": "List accounts",
                "input_schema": {"type": "object", "properties": {}},
            }
        ],
    )
    registry.transition("job-cli-cont-1", TaskState.RUNNING)
    entry.metadata["state_history"] = ["running"]
    registry.park(
        "job-cli-cont-1",
        result={
            "reason": "usage_limit",
            "resume_after": "2026-10-25T00:00:00+00:00",
            "job_id": "job-cli-cont-1",
        },
    )
    agent_cmd.save_registry_journal(registry, data_dir=tmp_path)

    async def _fake_stream_turn(
        self: gateway_server.AgentRunner,
        *,
        client: Any,
        config: dict[str, Any],
        **_extra: Any,
    ) -> tuple[Any, StreamTurnResult]:
        await self._aggregator.record(
            UsageEvent(
                user_id=self._usage_user_id,
                session_id=self._full_session_id,
                request_id=self._request_id,
                parent_turn_id=self._parent_turn_id,
                timestamp=1.0,
                model=str(config.get("model") or "claude-haiku-5-5"),
                input_tokens=60,
                output_tokens=30,
                cache_read_tokens=0,
                cache_creation_tokens=0,
                cost_usd=0.001,
                rate_table_version=self._rate_table_version,
                billing_mode=self._billing_mode,
                channel=self._channel,
                provider="anthropic",
                capability_bind=self.capability_execution.bind.to_json(),
                provider_reported_model=str(config.get("model") or "claude-haiku-5-5"),
            )
        )
        text = "Resumed from the CLI and completed."
        return client, StreamTurnResult(
            full_text=text,
            tool_uses=[],
            stop_reason="end_turn",
            content_blocks=[{"type": "text", "text": text}],
        )

    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", _fake_stream_turn)

    res = agent_cmd.handle_job_continue(
        SimpleNamespace(
            job_id="job-cli-cont-1",
            commit=True,
            reason="Resume after rotation",
            message="List accounts",
            user_id=None,
        ),
        data_dir=None,
    )
    assert res["data"]["state"] == "completed"
    assert res["data"]["state_history"] == ["running", "parked", "running", "completed"]
    assert res["data"]["cost_so_far_usd"] > 0

    report = agent_cmd.handle_cost_report(SimpleNamespace(by="role", job="job-cli-cont-1"))
    first_cost_usd6 = report["data"]["total_cost_usd6"]
    assert first_cost_usd6 > 0
    assert report["data"]["roles"]["author"]["rows"] == 1
    assert not (other_cwd / "finance.db").exists()

    shown = agent_cmd.handle_job_show(SimpleNamespace(job_id="job-cli-cont-1"))
    assert shown["data"]["state_history"] == ["running", "parked", "running", "completed"]

    # Second park + resume of the same job must record a second distinct cost_ledger row:
    reg_re = agent_cmd._hydrate_registry_from_journal()
    reg_re._tasks["job-cli-cont-1"].state = TaskState.PARKED
    agent_cmd.save_registry_journal(reg_re)
    res2 = agent_cmd.handle_job_continue(
        SimpleNamespace(
            job_id="job-cli-cont-1",
            commit=True,
            reason="Second resume after approval",
            message="Finalize summary",
            user_id=None,
        ),
        data_dir=None,
    )
    assert res2["data"]["state"] == "completed"
    report2 = agent_cmd.handle_cost_report(SimpleNamespace(by="role", job="job-cli-cont-1"))
    assert report2["data"]["roles"]["author"]["rows"] == 2
    assert report2["data"]["total_cost_usd6"] == first_cost_usd6 * 2


_OWNER_AND_GUEST_ROSTER = (
    '[{"key": "owner-key", "channel": "web", "user_id": 1, "role": "owner", "email": "o@example.test"},'
    ' {"key": "guest-key", "channel": "web", "user_id": 2, "role": "invite", "email": "g@example.test"}]'
)


def _park_cli_job(data_dir: Path, job_id: str) -> None:
    frozen_bind = CapabilityBind(
        schema_version="1.0",
        capability_id="session.driver",
        model_key="anthropic.claude-haiku-5-5",
        provider="anthropic",
        upstream_model="claude-haiku-5-5",
        adapter="anthropic.messages",
        protocol_profile="messages.adaptive",
        route="anthropic.public",
        effort="none",
        credential_ref=f"gen:{job_id}:1",
        credential_principal="service",
        run_mode="interactive",
        selection_source="capability_default",
        registry_revision="2026-10-14.1",
        policy_revision="2026-10-14.1",
    )
    registry = TaskRegistry()
    entry = registry.register(
        "workflow",
        agent_name="tax_prep_orchestrator",
        task_id=job_id,
        workflow="tax_prep",
        transcript_messages=[{"role": "user", "content": "Start"}],
    )
    entry.admitted_task = agent_cmd.build_admitted_task_for_job(
        job_id,
        agent_name="tax_prep_orchestrator",
        objective="Continuation credential gate",
        model_bind=frozen_bind,
        tool_definitions=[],
    )
    registry.transition(job_id, TaskState.RUNNING)
    registry.park(job_id, result={"reason": "usage_limit", "job_id": job_id})
    agent_cmd.save_registry_journal(registry, data_dir=data_dir)


def test_refused_continuation_leaves_the_job_parked_and_the_tenant_dir_clean(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from finance_cli.gateway.user_keys import load_gateway_user_key_set
    from finance_cli.user_context import UserContext, reset_user_context, set_user_context

    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "sk-ant-oat01-operator")
    monkeypatch.setattr(
        gateway_server, "_DEPLOYMENT_KEY_SET", load_gateway_user_key_set(_OWNER_AND_GUEST_ROSTER)
    )
    _park_cli_job(tmp_path, "job-refused-1")
    executed: list[str] = []

    async def fake_execute(job_id: str, _admitted: Any, **_kwargs: Any) -> tuple[Any, Any]:
        executed.append(job_id)
        return None, None

    monkeypatch.setattr(gateway_server, "execute_admitted_job_continuation", fake_execute)
    # `agent_job_continue` called from the guest's gateway session.
    token = set_user_context(
        UserContext.from_paths(tmp_path / "finance.db", expected_user_id="2", role="invite")
    )
    try:
        with pytest.raises(OperatorSeatRefused):
            agent_cmd.handle_job_continue(
                SimpleNamespace(job_id="job-refused-1", commit=True, reason="r", message=None, user_id=None),
                data_dir=tmp_path,
            )
    finally:
        reset_user_context(token)

    assert executed == []
    journal = agent_cmd._hydrate_registry_from_journal(data_dir=tmp_path)
    assert journal._tasks["job-refused-1"].state == TaskState.PARKED
    assert not (tmp_path / ".gateway_jobs" / "anthropic_oauth.json").exists()


def test_owner_shell_continues_on_the_operator_seat_with_the_roster_in_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The operator's own shell: the roster and an OAuth token in env, no user id.
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "sk-ant-oat01-operator")
    monkeypatch.setenv("GATEWAY_USER_KEYS", _OWNER_AND_GUEST_ROSTER)
    monkeypatch.setattr(gateway_server, "_DEPLOYMENT_KEY_SET", None)
    _park_cli_job(tmp_path, "job-owner-1")
    captured: dict[str, Any] = {}

    async def fake_execute(job_id: str, _admitted: Any, **kwargs: Any) -> tuple[Any, Any]:
        captured.update(kwargs)
        return None, None

    monkeypatch.setattr(gateway_server, "execute_admitted_job_continuation", fake_execute)

    agent_cmd.handle_job_continue(
        SimpleNamespace(job_id="job-owner-1", commit=True, reason="r", message=None, user_id=None),
        data_dir=tmp_path,
    )

    assert captured["auth_config"]["auth_token"] == "sk-ant-oat01-operator"
    assert captured["auth_config"]["operator_seats_admitted"] is True
