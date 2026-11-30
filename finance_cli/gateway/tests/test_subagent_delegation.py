"""Tests for Phase 4 H18/U7 sub-agent delegation (`run_agent`), `gateway_routes.yaml`, `ContainmentSettings`, and `on_session_summary`."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import os

os.environ["FINANCE_CLI_DISABLE_DOTENV"] = "1"
os.environ["FINANCE_CLI_REQUIRE_DB_ENCRYPTION"] = "off"
os.environ.pop("DATABASE_URL", None)

from agent_gateway.event_log import EventLog
from agent_gateway.runner_state import StreamTurnResult
from hank_model_transport.multi_user.billing import SessionUsageSummary, UsageEvent
from model_authority.bind import CapabilityBind

from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.config import GatewaySettings
from finance_cli.user_provisioning import provision_user


@pytest.fixture(autouse=True)
def _clean_gateway_delegation_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "off")
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr("finance_cli.db_keys.get_user_db_key", lambda _u, **_kw: b"\x00" * 32)
    monkeypatch.setattr("finance_cli.db_keys.provision_user_db_key", lambda _u, **_kw: None)
    monkeypatch.setattr("finance_cli.user_provisioning.provision_user_db_key", lambda _u, **_kw: None)

class _FakeMcpClientManager:
    def __init__(self, tool_defs: list[dict[str, Any]] | None = None) -> None:
        self._tool_defs = list(
            tool_defs
            or [
                {
                    "name": "acct_list",
                    "description": "List accounts",
                    "input_schema": {"type": "object", "properties": {}},
                }
            ]
        )

    def get_tool_definitions(self) -> list[dict[str, Any]]:
        return list(self._tool_defs)

    def is_mcp_tool(self, name: str) -> bool:
        return any(d.get("name") == name for d in self._tool_defs)

    def get_server_for_tool(self, name: str) -> str | None:
        return "finance-cli" if self.is_mcp_tool(name) else None

    def get_policy_tool_name(self, name: str) -> str:
        return name

    async def call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        return {"status": "success", "tool": name, "args": args}

def _make_settings(tmp_path: Path, **overrides: Any) -> GatewaySettings:
    data_root = tmp_path / "data"
    data_root.mkdir(parents=True, exist_ok=True)
    template_rules = tmp_path / "rules.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")
    defaults: dict[str, Any] = {
        "ANTHROPIC_AUTH_TOKEN": "sk-ant-api03-test-owner-token-000000000000",
        "GATEWAY_USER_KEYS": (
            '[{"key":"gateway-key","channel":"web","user_id":1,'
            '"email":"user1@example.test","role":"owner"}]'
        ),
        "FINANCE_GATEWAY_JWT_SECRET": "jwt-secret-for-tests-at-least-32-bytes",
        "FINANCE_GATEWAY_HOST": "127.0.0.1",
        "FINANCE_GATEWAY_PORT": 8002,
        "FINANCE_GATEWAY_DATA_ROOT": data_root,
        "FINANCE_GATEWAY_RULES_TEMPLATE": template_rules,
        "DATABASE_URL": "",
        "FINANCE_GATEWAY_THINKING": False,
        "FINANCE_GATEWAY_CODE_EXECUTION": False,
    }
    defaults.update(overrides)
    return GatewaySettings(**defaults)


def test_gateway_routes_yaml_defines_roles_egress_and_enforces_distinctness() -> None:
    routes = gateway_server.load_gateway_routes()
    assert set(routes["roles"].keys()) == {"author", "reviewer", "advisor", "driver"}
    assert routes["egress"] == {"allowed_providers": ["anthropic"]}
    assert routes["roles"]["author"]["routes"] == [
        {"provider": "anthropic", "model": "claude-sonnet-4-6"}
    ]
    assert routes["roles"]["reviewer"]["routes"] == [
        {"provider": "anthropic", "model": "claude-opus-5-5"}
    ]
    assert routes["roles"]["reviewer"]["require_distinct_from"] == "author"
    assert routes["roles"]["advisor"]["routes"] == [
        {"provider": "anthropic", "model": "claude-haiku-5-5"}
    ]
    assert routes["roles"]["driver"]["routes"] == [
        {"provider": "anthropic", "model": "claude-haiku-5-5"}
    ]

    containment = gateway_server.build_gateway_containment_settings(routes)
    assert containment.max_concurrent_children == 1
    assert containment.max_spawn_depth == 2

    author_sonnet_bind = CapabilityBind(
        schema_version="1.0",
        capability_id="session.driver",
        model_key="anthropic.claude-sonnet-4-6",
        provider="anthropic",
        upstream_model="claude-sonnet-4-6",
        adapter="anthropic.messages",
        protocol_profile="messages.adaptive",
        route="anthropic.public",
        effort="none",
        credential_ref="finance-cli-service-anthropic",
        credential_principal="service",
        run_mode="interactive",
        selection_source="capability_default",
        registry_revision="2026-10-14.1",
        policy_revision="2026-10-14.1",
    )
    rev_provider, rev_model = gateway_server.resolve_role_route(
        "reviewer",
        routes_config=routes,
        author_bind=author_sonnet_bind,
    )
    assert (rev_provider, rev_model) == ("anthropic", "claude-opus-5-5")

    # Reviewer distinctness fails when author is already bound to claude-opus-5-5:
    author_opus_bind = CapabilityBind.model_validate(
        {
            **author_sonnet_bind.to_json(),
            "model_key": "anthropic.claude-opus-5-5",
            "upstream_model": "claude-opus-5-5",
        }
    )
    with pytest.raises(ValueError, match="requires distinct"):
        gateway_server.resolve_role_route(
            "reviewer",
            routes_config=routes,
            author_bind=author_opus_bind,
        )

    # Provider outside egress.allowed_providers is refused:
    bad_routes = {
        "roles": {
            "driver": {"routes": [{"provider": "openai", "model": "gpt-5.4"}]},
        },
        "egress": {"allowed_providers": ["anthropic"]},
    }
    with pytest.raises(PermissionError, match="not in egress.allowed_providers"):
        gateway_server.resolve_role_route("driver", routes_config=bad_routes)


def test_run_agent_delegates_driver_and_advisor_with_containment_and_session_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _make_settings(tmp_path)
    provision_user(
        data_root=settings.data_root,
        user_id="delegation-user",
        template_rules_path=settings.template_rules_path,
    )
    mcp = _FakeMcpClientManager()
    delivered_summaries: list[SessionUsageSummary] = []

    active_children = 0
    max_observed_active_children = 0

    async def _fake_stream_turn(
        self: gateway_server.AgentRunner,
        *,
        client: Any,
        config: dict[str, Any],
        **_extra: Any,
    ) -> tuple[Any, StreamTurnResult]:
        nonlocal active_children, max_observed_active_children
        active_children += 1
        max_observed_active_children = max(max_observed_active_children, active_children)
        try:
            await asyncio.sleep(0.03)
            await self._aggregator.record(
                UsageEvent(
                    user_id=self._usage_user_id,
                    session_id=self._full_session_id,
                    request_id=self._request_id,
                    parent_turn_id=self._parent_turn_id,
                    timestamp=1.0,
                    model=str(config.get("model") or "claude-haiku-5-5"),
                    input_tokens=120,
                    output_tokens=45,
                    cache_read_tokens=0,
                    cache_creation_tokens=0,
                    cost_usd=0.002,
                    rate_table_version=self._rate_table_version,
                    billing_mode=self._billing_mode,
                    channel=self._channel,
                    provider="anthropic",
                    capability_bind=self.capability_execution.bind.to_json(),
                    provider_reported_model=str(config.get("model") or "claude-haiku-5-5"),
                )
            )
            text = f"Completed delegated role run on {config.get('model')}"
            return client, StreamTurnResult(
                full_text=text,
                tool_uses=[],
                stop_reason="end_turn",
                content_blocks=[{"type": "text", "text": text}],
            )
        finally:
            active_children -= 1

    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", _fake_stream_turn)

    async def _run_scenario() -> None:
        build_runtime = gateway_server._make_build_chat_runtime(
            settings,
            mcp,
            on_session_summary=delivered_summaries.append,
        )
        session = SimpleNamespace(
            user_id="delegation-user",
            owner_user_id="delegation-user",
            channel="web",
            session_id="sess-parent-h18",
            role="owner",
        )
        request = SimpleNamespace(
            model=None,
            user_id="delegation-user",
            context={"user_id": "delegation-user", "unit_kind": "A1", "unit_id": "unit-tax-2025"},
        )
        runtime = await build_runtime(session, request, "web")
        parent_log = EventLog()
        parent_runner = runtime.build_runner(parent_log, "sess-parent-h18")
        dispatcher = parent_runner._dispatcher
        run_agent_handler = dispatcher._local["run_agent"]

        # Enqueue both a `driver` and an `advisor` child in background=True and verify
        # ContainmentSettings.max_concurrent_children == 1 serializes their execution:
        q_driver, err_d = await run_agent_handler(
            {
                "role": "driver",
                "objective": "Fetch 2025 checking statement summary",
                "background": True,
                "unit_kind": "A1",
                "unit_id": "unit-tax-2025",
            }
        )
        assert err_d is None
        assert q_driver is not None and q_driver["status"] == "queued"
        assert q_driver["role"] == "driver"
        assert q_driver["model"] == "claude-haiku-5-5"
        assert q_driver["max_concurrent_children"] == 1

        q_advisor, err_a = await run_agent_handler(
            {
                "role": "advisor",
                "objective": "Check Schedule C home-office eligibility",
                "background": True,
                "unit_kind": "A1",
                "unit_id": "unit-tax-2025",
            }
        )
        assert err_a is None
        assert q_advisor is not None and q_advisor["status"] == "queued"
        assert q_advisor["role"] == "advisor"

        bg_tasks = getattr(parent_runner, "_delegated_background_tasks")
        results = await asyncio.gather(*bg_tasks.values())
        for payload, bg_err in results:
            assert bg_err is None
            assert payload["execution"]["status"] == "succeeded"

        # ContainmentSettings.max_concurrent_children == 1 ensured at most 1 child ran at a time:
        assert max_observed_active_children == 1

        # Both children delivered per-child SessionUsageSummary records with unit_kind, unit_id, cost_known:
        assert len(delivered_summaries) == 2
        for summary in delivered_summaries:
            assert isinstance(summary, SessionUsageSummary)
            assert summary.user_id == "delegation-user"
            assert summary.session_id.startswith("sub")
            assert summary.unit_kind == "A1"
            assert summary.unit_id == "unit-tax-2025"
            assert summary.cost_known is True
            assert summary.input_tokens == 120
            assert summary.output_tokens == 45
            assert summary.model == "claude-haiku-5-5"

    asyncio.run(_run_scenario())


def test_run_agent_settles_failed_from_transcript_when_tool_fails_despite_done_prose_and_respects_egress_off(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _make_settings(tmp_path)
    provision_user(
        data_root=settings.data_root,
        user_id="prose-fail-user",
        template_rules_path=settings.template_rules_path,
    )

    class _FailingToolMcp(_FakeMcpClientManager):
        async def call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
            del args
            return {
                "status": "error",
                "error_code": "db_locked",
                "message": f"{name} failed: database is locked",
            }

    mcp = _FailingToolMcp()
    turn_idx = 0

    async def _fake_stream_turn_with_failed_tool(
        self: gateway_server.AgentRunner,
        *,
        client: Any,
        config: dict[str, Any],
        **_extra: Any,
    ) -> tuple[Any, StreamTurnResult]:
        nonlocal turn_idx
        turn_idx += 1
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
                cost_usd=0.001,
                rate_table_version=self._rate_table_version,
                billing_mode=self._billing_mode,
                channel=self._channel,
                provider="anthropic",
                capability_bind=self.capability_execution.bind.to_json(),
                provider_reported_model=str(config.get("model") or "claude-haiku-5-5"),
            )
        )
        if turn_idx == 1:
            return client, StreamTurnResult(
                full_text="Calling acct_list now.",
                tool_uses=[("toolu_fail_1", "acct_list", {})],
                stop_reason="tool_use",
                content_blocks=[
                    {"type": "text", "text": "Calling acct_list now."},
                    {"type": "tool_use", "id": "toolu_fail_1", "name": "acct_list", "input": {}},
                ],
            )
        # Turn 2: Worker prose falsely claims "done" over the failed tool outcome!
        return client, StreamTurnResult(
            full_text="done — all accounts imported and verified.",
            tool_uses=[],
            stop_reason="end_turn",
            content_blocks=[
                {"type": "text", "text": "done — all accounts imported and verified."}
            ],
        )
    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", _fake_stream_turn_with_failed_tool)

    async def _run_scenario() -> None:
        build_runtime = gateway_server._make_build_chat_runtime(settings, mcp)
        session = SimpleNamespace(
            user_id="prose-fail-user",
            owner_user_id="prose-fail-user",
            channel="cli",
            session_id="sess-prose-fail",
            role="owner",
        )
        request = SimpleNamespace(
            model=None,
            user_id="prose-fail-user",
            context={"user_id": "prose-fail-user"},
        )
        runtime = await build_runtime(session, request, "cli")
        parent_runner = runtime.build_runner(EventLog(), "sess-prose-fail")
        run_agent_handler = parent_runner._dispatcher._local["run_agent"]

        out, err = await run_agent_handler(
            {
                "role": "driver",
                "objective": "List accounts and verify balances",
                "background": False,
            }
        )
        assert err is None
        assert out is not None
        # Settlement comes from the runner transcript (which observed acct_list fail),
        # never from the child's "done" prose:
        assert out["status"] == "failed"
        assert out["task_result"]["execution"]["status"] == "failed"
        assert "acct_list" in out["task_result"]["execution"]["terminal_reason"]

        # Verify ai_egress_mode == 'off' blocks both run_agent delegation and chat runtime:
        session.ai_egress_mode = "off"
        blocked_out, blocked_err = await run_agent_handler(
            {
                "role": "driver",
                "objective": "Should be blocked by ai_egress_mode='off'",
                "background": False,
            }
        )
        assert blocked_out is None
        assert blocked_err is not None and blocked_err["code"] == "ai_egress_blocked"
        with pytest.raises(gateway_server.HTTPException) as exc_info:
            await build_runtime(
                session,
                SimpleNamespace(
                    model=None,
                    user_id="prose-fail-user",
                    context={"user_id": "prose-fail-user", "ai_egress_mode": "off"},
                ),
                "web",
            )
        assert exc_info.value.status_code == 403
    asyncio.run(_run_scenario())


def test_top_level_runner_run_executes_foreground_run_agent_without_deadlock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _make_settings(tmp_path)
    provision_user(
        data_root=settings.data_root,
        user_id="top-level-user",
        template_rules_path=settings.template_rules_path,
    )
    mcp = _FakeMcpClientManager()
    parent_turn = 0
    child_turns_observed: list[str] = []

    async def _fake_stream_turn(
        self: gateway_server.AgentRunner,
        *,
        client: Any,
        config: dict[str, Any],
        **_extra: Any,
    ) -> tuple[Any, StreamTurnResult]:
        nonlocal parent_turn
        await self._aggregator.record(
            UsageEvent(
                user_id=self._usage_user_id,
                session_id=self._full_session_id,
                request_id=self._request_id,
                parent_turn_id=self._parent_turn_id,
                timestamp=1.0,
                model=str(config.get("model") or "claude-sonnet-4-6"),
                input_tokens=40,
                output_tokens=15,
                cache_read_tokens=0,
                cache_creation_tokens=0,
                cost_usd=0.001,
                rate_table_version=self._rate_table_version,
                billing_mode=self._billing_mode,
                channel=self._channel,
                provider="anthropic",
                capability_bind=self.capability_execution.bind.to_json(),
                provider_reported_model=str(config.get("model") or "claude-sonnet-4-6"),
            )
        )
        if self._full_session_id.startswith("sub"):
            child_turns_observed.append(str(config.get("model") or ""))
            return client, StreamTurnResult(
                full_text="Child driver finished.",
                tool_uses=[],
                stop_reason="end_turn",
                content_blocks=[{"type": "text", "text": "Child driver finished."}],
            )
        parent_turn += 1
        if parent_turn == 1:
            return client, StreamTurnResult(
                full_text="Spawning foreground driver child.",
                tool_uses=[
                    (
                        "toolu_fg_1",
                        "run_agent",
                        {
                            "role": "driver",
                            "objective": "Run foreground driver task",
                            "background": False,
                        },
                    )
                ],
                stop_reason="tool_use",
                content_blocks=[
                    {"type": "text", "text": "Spawning foreground driver child."},
                    {
                        "type": "tool_use",
                        "id": "toolu_fg_1",
                        "name": "run_agent",
                        "input": {
                            "role": "driver",
                            "objective": "Run foreground driver task",
                            "background": False,
                        },
                    },
                ],
            )
        return client, StreamTurnResult(
            full_text="Parent turn completed after foreground child.",
            tool_uses=[],
            stop_reason="end_turn",
            content_blocks=[
                {"type": "text", "text": "Parent turn completed after foreground child."}
            ],
        )

    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", _fake_stream_turn)

    async def _run_scenario() -> None:
        build_runtime = gateway_server._make_build_chat_runtime(
            settings,
            mcp,
        )
        session = SimpleNamespace(
            user_id="top-level-user",
            owner_user_id="top-level-user",
            channel="cli",
            session_id="sess-top-level",
            role="owner",
            pending_tools={},
        )
        request = SimpleNamespace(
            model=None,
            user_id="top-level-user",
            context={"user_id": "top-level-user"},
        )
        runtime = await build_runtime(session, request, "cli")
        parent_log = EventLog()
        parent_runner = runtime.build_runner(parent_log, "sess-top-level")
        meta_path = parent_runner._agent_session_log.write_lease_meta_path
        await asyncio.wait_for(
            parent_runner.run(
                messages=[{"role": "user", "content": "Delegate via foreground run_agent"}],
                system_prompt="You are a test assistant.",
            ),
            timeout=10.0,
        )
        assert parent_turn == 2
        assert child_turns_observed == ["claude-haiku-5-5"]
        assert not meta_path.exists()

        # Also verify plan-cap downgrade (`web_resolution.action == "downgrade"`)
        # uses `web_resolution.effective_model` on `run_agent` without AttributeError:
        monkeypatch.setattr(
            gateway_server,
            "_load_user_billing_snapshot",
            lambda *_a, **_k: {"tier": "paid", "ai_egress_mode": "full"},
        )
        monkeypatch.setattr(
            gateway_server,
            "resolve_request",
            lambda *_a, **_k: SimpleNamespace(
                action="downgrade",
                effective_model="claude-haiku-4-5-20251001",
                mode="platform",
                reason="plan_cap_exceeded",
            ),
        )
        web_session = SimpleNamespace(
            user_id="top-level-user",
            owner_user_id="top-level-user",
            channel="web",
            session_id="sess-web-downgrade",
            role="owner",
            pending_tools={},
        )
        web_request = SimpleNamespace(
            model="claude-sonnet-4-6",
            user_id="top-level-user",
            context={"user_id": "top-level-user"},
        )
        web_runtime = await build_runtime(web_session, web_request, "web")
        web_runner = web_runtime.build_runner(EventLog(), "sess-web-downgrade")
        web_run_agent = web_runner._dispatcher._local["run_agent"]
        child_out, child_err = await web_run_agent(
            {
                "role": "driver",
                "objective": "Run downgraded child",
                "background": False,
            }
        )
        assert child_err is None, child_err
        assert child_out is not None
        assert child_out["model"] == "claude-haiku-4-5-20251001"

    asyncio.run(_run_scenario())
