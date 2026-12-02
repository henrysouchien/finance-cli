from __future__ import annotations

import asyncio
import json
from importlib.metadata import version as distribution_version
import logging
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
from typing import Any

from agent_gateway.registry_scope import NoRegistryScope
from agent_gateway.tool_dispatcher import InterceptContext
from agent_gateway.tool_result_spill import SpillSink
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from hank_model_transport.multi_user.billing import UsageEvent
import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.gateway.config import GatewaySettings
from finance_cli.gateway import prompt as gateway_prompt
from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.operator_seat import OPERATOR_SEAT_REFUSED_MESSAGE, OperatorSeatRefused
from finance_cli.gateway.prompt import (
    _BASE_SYSTEM_PROMPT,
    _WEB_SYSTEM_PROMPT,
    WEB_TOOL_SEARCH_PROMPT,
    build_code_execution_prompt,
)
from finance_cli.gateway.socket_bridge import build_client_module_source, build_tool_catalog
from finance_cli.gateway.secure_code_execution import (
    SPILL_MAX_FILE_BYTES,
    SPILL_SESSION_BUDGET_BYTES,
)
from finance_cli.gateway.tools import (
    ALL_NORMALIZER_TOOLS,
    BRIDGE_TOOLS,
    EXCLUDED_TOOLS,
    ONBOARDING_AUTO_APPROVED,
    REGULATED_SCOPE_EXCLUDED_TOOLS,
    WEB_IMPORT_TOOLS,
    _NON_ACTIVATABLE_SKILLS,
    needs_approval,
    web_excluded_tools,
)
from finance_cli.perf import _conversation_id_var, _request_id_var, _session_id_var, set_conversation_id
from finance_cli.skills import SkillProfile
from finance_cli.user_rules import CANONICAL_CATEGORIES


class FakeMcpClientManager:
    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.started = False
        self.stopped = False

    async def startup(self) -> None:
        self.started = True

    async def shutdown(self) -> None:
        self.stopped = True

    def get_tool_definitions(self) -> list[dict[str, Any]]:
        return [{"name": "goal_list", "description": "List goals"}]


class FakeChatRuntime:
    def __init__(self, **kwargs) -> None:
        self.system_prompt = kwargs["system_prompt"]
        self.build_runner = kwargs.get("build_runner")
        self.capability_execution = kwargs.get("capability_execution")
        self.get_tool_definitions = kwargs["get_tool_definitions"]
        self.build_dispatcher = kwargs["build_dispatcher"]
        self.model_override = kwargs["model_override"]
        self.excluded_tools = kwargs["excluded_tools"]
        self.on_usage = kwargs.get("on_usage")
        self.post_runner_init = kwargs.get("post_runner_init")
        self.max_turns = kwargs["max_turns"]


@pytest.fixture(autouse=True)
def stub_system_prompt(monkeypatch) -> None:
    monkeypatch.setattr(
        gateway_server,
        "build_system_prompt",
        lambda channel=None, data_dir=None, skill=None, **kwargs: (
            _WEB_SYSTEM_PROMPT if channel == "web" else _BASE_SYSTEM_PROMPT
        ),
    )


@pytest.fixture(autouse=True)
def _isolate_gateway_state_env(monkeypatch: pytest.MonkeyPatch) -> None:
    # setenv-then-delenv so monkeypatch restores "absent" even when create_app mutates os.environ.
    for name in ("USER_DATA_DIR", "GATEWAY_APPROVAL_DB_PATH"):
        monkeypatch.setenv(name, "unset")
        monkeypatch.delenv(name)


def _make_settings(
    tmp_path: Path,
    auth_token: str = "sk-ant-oat-shared-token",
    *,
    code_execution_enabled: bool = False,
    **overrides: Any,
) -> GatewaySettings:
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")
    kwargs: dict[str, Any] = dict(
        ANTHROPIC_AUTH_TOKEN=auth_token,
        GATEWAY_USER_KEYS=json.dumps(
            [
                {
                    "key": "gateway-key",
                    "channel": "web",
                    "user_id": 1,
                    "email": "user1@example.test",
                    "role": "owner",
                }
            ]
        ),
        FINANCE_GATEWAY_JWT_SECRET="jwt-secret-for-tests-at-least-32-bytes",
        FINANCE_GATEWAY_HOST="127.0.0.1",
        FINANCE_GATEWAY_PORT=8002,
        FINANCE_GATEWAY_DATA_ROOT=tmp_path / "users",
        FINANCE_GATEWAY_RULES_TEMPLATE=template_rules,
        FINANCE_GATEWAY_CODE_EXECUTION=code_execution_enabled,
        DATABASE_URL="",
    )
    kwargs.update(overrides)
    return GatewaySettings(**kwargs)


def _make_session(**overrides: Any) -> SimpleNamespace:
    kwargs: dict[str, Any] = {
        # The deployment owner's session, as the gateway records it for the
        # roster's owner key (user 1).
        "owner_user_id": "1",
        "risk_user_id": 1,
        "role": "owner",
        "session_id": "sess-test",
        "result_queue": asyncio.Queue(),
        "auth_config": None,
    }
    kwargs.update(overrides)
    return SimpleNamespace(**kwargs)


def _seed_onboarding_complete_data(user_dir: Path) -> None:
    db_path = user_dir / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type, is_active)
            VALUES ('acct_1', 'Test Bank', 'Checking', 'checking', 1)
            """
        )
        conn.execute(
            """
            INSERT INTO transactions (id, account_id, date, description, amount_cents, source, is_active)
            VALUES ('txn_1', 'acct_1', '2026-04-01', 'Coffee', -500, 'manual', 1)
            """
        )
        conn.execute(
            """
            INSERT INTO transactions (id, account_id, date, description, amount_cents, source, is_active)
            VALUES ('txn_2', 'acct_1', '2026-05-01', 'Coffee', -600, 'manual', 1)
            """
        )


def test_create_app_returns_fastapi_app(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)

    app = gateway_server.create_app(_make_settings(tmp_path))

    assert isinstance(app, FastAPI)


def test_create_app_registers_code_execution_cleanup_hook(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)

    app = gateway_server.create_app(_make_settings(tmp_path, code_execution_enabled=True))

    assert app.state.auth.session_store._on_expiry is gateway_server.cleanup_code_execution


def test_build_chat_runtime_non_web_uses_base_prompt_and_default_exclusions(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", approved_tool_types={"txn"}),
            SimpleNamespace(model="claude-opus-4-6", context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert runtime.system_prompt == _BASE_SYSTEM_PROMPT
    assert runtime.model_override == "claude-opus-4-6"
    assert runtime.capability_execution.bind.upstream_model == "claude-opus-4-6"
    assert runtime.excluded_tools == (set(EXCLUDED_TOOLS) | set(REGULATED_SCOPE_EXCLUDED_TOOLS)) - set(
        WEB_IMPORT_TOOLS
    )


def test_build_chat_runtime_cli_seeds_canonical_categories(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    settings = _make_settings(tmp_path)
    build_runtime = gateway_server._make_build_chat_runtime(
        settings,
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "2"}),
            "cli",
            SimpleNamespace(),
        )
    )

    with connect(settings.data_root / "2" / "finance.db") as conn:
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM categories WHERE is_system = 1"
        ).fetchone()["n"]

    assert count == len(CANONICAL_CATEGORIES)


def test_build_chat_runtime_passes_storage_mode_context_to_dispatcher(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_dispatcher_init(self, **kwargs) -> None:
        captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server.UserScopedDispatcher, "__init__", fake_dispatcher_init)
    monkeypatch.setattr(
        gateway_server.storage_mode,
        "storage_mode_for_user",
        lambda *args, **kwargs: "local",
    )
    settings = _make_settings(tmp_path)
    build_runtime = gateway_server._make_build_chat_runtime(
        settings,
        FakeMcpClientManager(),
        session_manager=object(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    assert captured["user_paths"]["_user_id"] == "alice"
    assert captured["user_paths"]["_storage_mode"] == "local"


def test_renamed_tool_approval_classification() -> None:
    assert needs_approval("bank_account_activate") is True
    assert needs_approval("bank_account_deactivate") is True
    assert needs_approval("statement_normalizer_sample_csv") is False
    assert needs_approval("statement_normalizer_test") is False


def test_build_chat_runtime_wires_code_execution_bundle(
    tmp_path: Path,
    monkeypatch,
    request: pytest.FixtureRequest,
) -> None:
    captured: dict[str, Any] = {}
    handler_calls: list[dict[str, Any]] = []

    async def fake_code_execute_handler(tool_input: dict[str, Any], **kwargs):
        handler_calls.append({"tool_input": dict(tool_input), "kwargs": dict(kwargs)})
        return {"stdout": "ok"}, None

    # The bridge binds a unix socket in the work dir, so the fake must hand out
    # a real directory short enough for AF_UNIX (pytest tmp_path is too long).
    work_dir_singleton: dict[str, str] = {}

    def fake_ensure_work_dir() -> str:
        if "work_dir" not in work_dir_singleton:
            short_tmp_dir = "/tmp" if Path("/tmp").is_dir() else None
            work_dir = tempfile.mkdtemp(prefix="fcb_", dir=short_tmp_dir)
            request.addfinalizer(lambda: shutil.rmtree(work_dir, ignore_errors=True))
            work_dir_singleton["work_dir"] = work_dir
        return work_dir_singleton["work_dir"]

    bundle = SimpleNamespace(
        handlers={
            "code_execute": fake_code_execute_handler,
        },
        tool_definitions=[
            {
                "name": "code_execute",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "code": {"type": "string"},
                        "background": {"type": "boolean"},
                    },
                    "required": ["code"],
                },
            },
        ],
        approval_qualifier=lambda tool_name, tool_input: "docker",
        needs_approval=lambda tool_name, tool_input, qualifier: qualifier != "docker",
        ensure_work_dir=fake_ensure_work_dir,
    )

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)

    mcp = FakeMcpClientManager()
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=True),
        mcp,
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(code_execution_work_dir=None),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    tool_defs = runtime.get_tool_definitions()
    expected_prompt = _BASE_SYSTEM_PROMPT + build_code_execution_prompt(
        build_tool_catalog(mcp, BRIDGE_TOOLS)
    )

    assert runtime.system_prompt == expected_prompt
    assert [tool_def["name"] for tool_def in tool_defs] == ["goal_list", "code_execute", "run_agent"]
    assert "background" in tool_defs[1]["input_schema"]["properties"]
    assert "code_execute" in captured["local_tool_handlers"]
    assert captured["approval_key_qualifier"] is bundle.approval_qualifier
    assert captured["needs_approval"]("code_execute", {"code": "print(1)"}, "docker") is False
    assert captured["needs_approval"]("goal_list", {}, "") is needs_approval("goal_list")

    result, error = asyncio.run(captured["local_tool_handlers"]["code_execute"]({"code": "print(1)"}))
    assert error is None
    assert result == {"stdout": "ok"}
    assert handler_calls[-1]["tool_input"] == {"code": "print(1)"}

    result, error = asyncio.run(
        captured["local_tool_handlers"]["code_execute"]({"code": "print(1)", "background": True})
    )
    assert error is None
    assert result == {"stdout": "ok"}
    assert handler_calls[-1]["tool_input"] == {"code": "print(1)", "background": True}


def test_build_chat_runtime_appends_code_execution_prompt_for_cacheable_prompt_lists(
    tmp_path: Path,
    monkeypatch,
) -> None:
    bundle = SimpleNamespace(
        handlers={
            "code_execute": lambda *args, **kwargs: None,
            "code_execute_status": lambda *args, **kwargs: None,
        },
        tool_definitions=[
            {"name": "code_execute", "input_schema": {"type": "object", "properties": {}}},
            {"name": "code_execute_status", "input_schema": {"type": "object", "properties": {}}},
        ],
        approval_qualifier=lambda tool_name, tool_input: "docker",
        needs_approval=lambda tool_name, tool_input, qualifier: False,
        ensure_work_dir=lambda: str(tmp_path / "work"),
    )

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "build_system_prompt",
        lambda **kwargs: [(_BASE_SYSTEM_PROMPT, True)],
    )
    monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)
    mcp = FakeMcpClientManager()
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=True),
        mcp,
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(code_execution_work_dir=None),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert runtime.system_prompt == [
        (_BASE_SYSTEM_PROMPT, True),
        (build_code_execution_prompt(build_tool_catalog(mcp, BRIDGE_TOOLS)), False),
    ]


def test_guarded_code_execute_rewrites_finance_client_module_every_run(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    written_sources: list[str] = []
    short_tmp_dir = "/tmp" if Path("/tmp").is_dir() else None
    socket_live_during_run: list[bool] = []
    with tempfile.TemporaryDirectory(prefix="fcb_", dir=short_tmp_dir) as tmpdir:
        # The session records a decoy dir; only bundle.ensure_work_dir hands
        # out the real one. The guarded handler must route every path through
        # ensure_work_dir, so anything landing in the decoy is a regression to
        # direct session-path allocation.
        work_dir = Path(tmpdir) / "real"
        decoy_dir = Path(tmpdir) / "decoy"
        decoy_dir.mkdir(parents=True, exist_ok=True)

        def fake_ensure_work_dir() -> str:
            work_dir.mkdir(parents=True, exist_ok=True)
            return str(work_dir)

        async def fake_code_execute_handler(tool_input: dict[str, Any], **kwargs):
            del tool_input, kwargs
            client_module_path = work_dir / "finance_client.py"
            written_sources.append(client_module_path.read_text(encoding="utf-8"))
            socket_live_during_run.append((work_dir / "_finance.sock").exists())
            return {"stdout": "ok"}, None

        bundle = SimpleNamespace(
            handlers={
                "code_execute": fake_code_execute_handler,
                "code_execute_status": fake_code_execute_handler,
            },
            tool_definitions=[
                {"name": "code_execute", "input_schema": {"type": "object", "properties": {}}},
                {"name": "code_execute_status", "input_schema": {"type": "object", "properties": {}}},
            ],
            approval_qualifier=lambda tool_name, tool_input: "docker",
            needs_approval=lambda tool_name, tool_input, qualifier: False,
            ensure_work_dir=fake_ensure_work_dir,
        )

        class FakeDispatcher:
            def __init__(self, **kwargs) -> None:
                captured.update(kwargs)

        monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
        monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
        monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)

        runtime = asyncio.run(
            gateway_server._make_build_chat_runtime(
                _make_settings(tmp_path, code_execution_enabled=True),
                FakeMcpClientManager(),
            )(
                _make_session(code_execution_work_dir=str(decoy_dir)),
                SimpleNamespace(model=None, context={"user_id": "alice"}),
                "telegram",
                SimpleNamespace(),
            )
        )
        runtime.build_dispatcher(
            SimpleNamespace(
                mcp_client=None,
                request_approval="approval-callback",
                event_log=None,
            )
        )

        handler = captured["local_tool_handlers"]["code_execute"]
        expected_source = build_client_module_source()

        result, error = asyncio.run(handler({"code": "print(1)"}))
        assert error is None
        assert result == {"stdout": "ok"}
        assert written_sources == [expected_source]

        (work_dir / "finance_client.py").unlink()

        result, error = asyncio.run(handler({"code": "print(2)"}))
        assert error is None
        assert result == {"stdout": "ok"}
        assert written_sources == [expected_source, expected_source]
        assert socket_live_during_run == [True, True]
        assert list(decoy_dir.iterdir()) == []


def test_build_chat_runtime_passes_skill_to_prompt_builder(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        captured["channel"] = channel
        captured["data_dir"] = data_dir
        captured["skill"] = skill
        captured["skill_context"] = kwargs.get("skill_context")
        captured["upload_context"] = kwargs.get("upload_context")
        return _BASE_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(
                model=None,
                context={
                    "user_id": "alice",
                    "skill": "normalizer_builder",
                    "upload_path": "/uploads/abc.csv",
                    "sample_rows": ["Header1", "Row1"],
                },
            ),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert runtime.system_prompt == _BASE_SYSTEM_PROMPT
    assert captured == {
        "channel": "telegram",
        "data_dir": (tmp_path / "users" / "alice").resolve(),
        "skill": "normalizer_builder",
        "skill_context": {
            "upload_path": "abc.csv",
            "sample_rows": ["Header1", "Row1"],
        },
        "upload_context": {
            "upload_path": "abc.csv",
        },
    }


def test_build_chat_runtime_passes_none_skill_when_missing(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir
        captured["skill"] = skill
        captured["upload_context"] = kwargs.get("upload_context")
        return _BASE_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert captured["skill"] is None
    assert captured["upload_context"] is None


def test_web_channel_rejects_unknown_skill(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, kwargs
        captured["skill"] = skill
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice", "skill": "evil"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert captured["skill"] is None


def test_web_onboarding_stripped_when_complete(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(tmp_path)
    user_dir = settings.data_root / "alice"
    user_dir.mkdir(parents=True, exist_ok=True)
    _seed_onboarding_complete_data(user_dir)
    (user_dir / "skill_state.json").write_text(
        json.dumps({"onboarding": {"complete": True}}),
        encoding="utf-8",
    )

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, kwargs
        captured["skill"] = skill
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert captured["skill"] is None


def test_telegram_onboarding_stripped_when_complete(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(tmp_path)
    user_dir = settings.data_root / "alice"
    user_dir.mkdir(parents=True, exist_ok=True)
    _seed_onboarding_complete_data(user_dir)
    (user_dir / "skill_state.json").write_text(
        json.dumps({"onboarding": {"complete": True}}),
        encoding="utf-8",
    )

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, kwargs
        captured["skill"] = skill
        return _BASE_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice", "skill": "onboarding"}),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert captured["skill"] is None


def test_onboarding_allowed_when_eligible(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, kwargs
        captured["skill"] = skill
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert captured["skill"] == "onboarding"


def test_build_chat_runtime_passes_web_upload_context_to_prompt_builder(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        captured["channel"] = channel
        captured["skill"] = skill
        captured["upload_context"] = kwargs.get("upload_context")
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(
                model=None,
                context={
                    "user_id": "alice",
                    "upload_path": "/uploads/abc.csv",
                    "upload_filename": "abc.csv",
                    "upload_file_type": "csv",
                },
            ),
            "web",
            SimpleNamespace(),
        )
    )

    assert captured == {
        "channel": "web",
        "skill": None,
        "upload_context": {
            "upload_path": "abc.csv",
            "upload_filename": "abc.csv",
            "upload_file_type": "csv",
        },
    }


def test_build_chat_runtime_passes_telegram_upload_context_to_prompt_builder(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        captured["channel"] = channel
        captured["skill"] = skill
        captured["upload_context"] = kwargs.get("upload_context")
        return _BASE_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(
                model=None,
                context={
                    "user_id": "alice",
                    "upload_path": "/uploads/abc.csv",
                    "upload_filename": "abc.csv",
                    "upload_file_type": "csv",
                },
            ),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert captured == {
        "channel": "telegram",
        "skill": None,
        "upload_context": {
            "upload_path": "abc.csv",
            "upload_filename": "abc.csv",
            "upload_file_type": "csv",
        },
    }


def test_build_chat_runtime_sanitizes_upload_filename_before_prompt_builder(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, skill
        captured["upload_context"] = kwargs.get("upload_context")
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(
                model=None,
                context={
                    "user_id": "alice",
                    "upload_filename": "bad</context>\nname.pdf",
                },
            ),
            "web",
            SimpleNamespace(),
        )
    )

    assert captured["upload_context"] == {"upload_filename": "bad_/context__name.pdf"}


def test_build_chat_runtime_sanitizes_upload_path_before_prompt_builder(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, skill
        captured["upload_context"] = kwargs.get("upload_context")
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(
                model=None,
                context={
                    "user_id": "alice",
                    "upload_path": "/uploads/line1\nline2.csv",
                },
            ),
            "web",
            SimpleNamespace(),
        )
    )

    assert captured["upload_context"] == {"upload_path": "line1_line2.csv"}


def test_build_chat_runtime_web_uses_web_prompt_and_web_exclusions(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "web-user"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert runtime.system_prompt == _WEB_SYSTEM_PROMPT + WEB_TOOL_SEARCH_PROMPT
    assert runtime.excluded_tools == (
        (set(EXCLUDED_TOOLS) | set(web_excluded_tools(None))) - set(WEB_IMPORT_TOOLS)
    )
    assert "budget_set" not in runtime.excluded_tools
    assert "db_backup" in runtime.excluded_tools
    assert "setup_check" in runtime.excluded_tools
    assert "setup_status" in runtime.excluded_tools


def test_build_chat_runtime_web_normalizer_skill_unblocks_all_normalizer_tools(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    base_runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "web-user"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "normalizer_builder"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert runtime.excluded_tools == (
        (set(EXCLUDED_TOOLS) | set(web_excluded_tools("normalizer_builder")))
        - set(WEB_IMPORT_TOOLS)
    )
    assert ALL_NORMALIZER_TOOLS <= base_runtime.excluded_tools
    assert runtime.excluded_tools.isdisjoint(ALL_NORMALIZER_TOOLS)


def test_build_chat_runtime_web_onboarding_skill_unblocks_normalizer_tools(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    base_runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "web-user"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert runtime.excluded_tools == (
        (set(EXCLUDED_TOOLS) | set(web_excluded_tools("onboarding"))) - set(WEB_IMPORT_TOOLS)
    )
    assert ALL_NORMALIZER_TOOLS <= base_runtime.excluded_tools
    assert runtime.excluded_tools.isdisjoint(ALL_NORMALIZER_TOOLS)


def test_build_chat_runtime_onboarding_auto_approves_onboarding_tools(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="sess-onboarding"),
            SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )

    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    # Onboarding has the one step bound every path has (`GatewaySettings.max_turns`); no skill declares its own.
    assert runtime.max_turns == GatewaySettings.model_fields["max_turns"].default == 100
    for tool_name in ONBOARDING_AUTO_APPROVED:
        assert captured["needs_approval"](tool_name, {}, "") is False
    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": False, "include_key_only": True},
        "",
    ) is False
    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": "false", "include_key_only": "true"},
        "",
    ) is False
    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": " true ", "include_key_only": "true"},
        "",
    ) is False
    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": False, "include_key_only": False},
        "",
    ) is False
    assert captured["needs_approval"]("budget_set", {}, "") is True


@pytest.mark.parametrize("code_execution", [False, True])
def test_onboarding_auto_approves_categorising_with_rules_but_asks_before_ai(
    tmp_path: Path,
    monkeypatch,
    code_execution: bool,
) -> None:
    # Categorising with AI sends the rows' descriptions and amounts to the AI provider and spends: the card is the
    # gate, in onboarding too, even for a preview (which plans with the model).
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    if code_execution:
        async def fake_handler(tool_input: dict[str, Any], **kwargs):
            return {"stdout": "ok"}, None

        bundle = SimpleNamespace(
            handlers={"code_execute": fake_handler, "code_execute_status": fake_handler},
            tool_definitions=[],
            approval_qualifier=lambda tool_name, tool_input: "",
            needs_approval=lambda tool_name, tool_input, qualifier: False,
            ensure_work_dir=lambda: str(tmp_path / "work"),
        )
        monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=code_execution), FakeMcpClientManager()
    )
    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="sess-onboarding"),
            SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(SimpleNamespace(mcp_client=None, request_approval="approval-callback", event_log=None))
    gate = captured["needs_approval"]

    assert gate("cat_auto_categorize", {"dry_run": False}, "") is False
    assert gate("cat_auto_categorize", {"dry_run": True}, "") is False
    assert gate("cat_auto_categorize", {"dry_run": False, "ai": True, "ids": ["t1", "t2"]}, "") is True
    # Its preview lists the rows and sends nothing, so it never asks.
    assert gate("cat_auto_categorize", {"dry_run": True, "ai": "true"}, "") is False


def test_onboarding_dedup_has_no_special_approval_with_code_execution(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    async def fake_code_execute_handler(tool_input: dict[str, Any], **kwargs):
        return {"stdout": "ok"}, None

    bundle = SimpleNamespace(
        handlers={
            "code_execute": fake_code_execute_handler,
            "code_execute_status": fake_code_execute_handler,
        },
        tool_definitions=[],
        approval_qualifier=lambda tool_name, tool_input: "",
        needs_approval=lambda tool_name, tool_input, qualifier: False,
        ensure_work_dir=lambda: str(tmp_path / "work"),
    )

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=True),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="sess-onboarding"),
            SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )

    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": False, "include_key_only": True},
        "",
    ) is False
    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": " true ", "include_key_only": "true"},
        "",
    ) is False
    assert captured["needs_approval"](
        "dedup_cross_format",
        {"dry_run": False, "include_key_only": False},
        "",
    ) is False
    assert captured["needs_approval"]("budget_set", {}, "") is True


def test_onboarding_approval_gate_requires_approval_for_agent_memory_update(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="sess-onboarding"),
            SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )

    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    assert captured["needs_approval"]("agent_memory_update", {}, "") is True


def test_build_chat_runtime_compaction_ignores_skill(tmp_path: Path, monkeypatch) -> None:
    def fail_build_system_prompt(channel=None, data_dir=None, skill=None) -> str:
        del channel, data_dir, skill
        raise AssertionError("build_system_prompt should not be called for compaction")

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fail_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(
                model=None,
                context={"user_id": "alice", "compaction": True, "skill": "normalizer_builder"},
            ),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert runtime.system_prompt == gateway_server._COMPACTION_SYSTEM_PROMPT


@pytest.mark.parametrize("raw_skill", [123, ["array"]])
def test_build_chat_runtime_non_string_skill_normalizes_to_none(
    tmp_path: Path,
    monkeypatch,
    raw_skill: Any,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir
        captured["skill"] = skill
        return _BASE_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice", "skill": raw_skill}),
            "telegram",
            SimpleNamespace(),
        )
    )

    assert captured["skill"] is None


def test_build_chat_runtime_telegram_compaction_offers_no_tool_and_keeps_the_approval_rule(
    tmp_path: Path,
    monkeypatch,
) -> None:
    # Telegram compaction is summarisation only, as the web's (w-feb3e2): no session-note tool is offered and the
    # approval gate is the ordinary one, so nothing can be written without the user's approval.
    captured: dict[str, Any] = {}

    class RichFakeMcp(FakeMcpClientManager):
        def get_tool_definitions(self) -> list[dict[str, Any]]:
            return [
                {"name": "agent_session_write"},
                {"name": "agent_session_search"},
                {"name": "agent_session_read"},
                {"name": "agent_memory_read"},
                {"name": "budget_status"},
            ]

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    build_runtime = gateway_server._make_build_chat_runtime(_make_settings(tmp_path), RichFakeMcp())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="test-sess"),
            SimpleNamespace(model=None, context={"user_id": "alice", "compaction": True}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    assert runtime.system_prompt == gateway_server._COMPACTION_SYSTEM_PROMPT
    assert runtime.max_turns == 3
    assert runtime.get_tool_definitions() == []
    assert runtime.excluded_tools == {
        "agent_session_write",
        "agent_session_search",
        "agent_session_read",
        "agent_memory_read",
        "budget_status",
    }
    assert captured["needs_approval"] is gateway_server.needs_approval
    assert captured["request_approval"] == "approval-callback"


def test_build_chat_runtime_serves_web_compaction(tmp_path: Path, monkeypatch) -> None:
    # finance-web compacts a long conversation through the gateway; a refusal here made every
    # turn past the threshold fail twice and drop the gateway session.
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "resolve_request",
        lambda *args, **kwargs: SimpleNamespace(
            mode="subscription",
            action="allow",
            effective_model="claude-sonnet-4-6",
            warn_threshold_hit=False,
            credits_available=0,
        ),
    )

    class SessionToolsMcp(FakeMcpClientManager):
        def get_tool_definitions(self) -> list[dict[str, Any]]:
            return [{"name": name} for name in ("agent_session_write", "agent_session_read", "goal_list")]

    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        SessionToolsMcp(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(
                model=None,
                context={"user_id": "alice", "compaction": True, "ai_egress_mode": "full"},
            ),
            "web",
            SimpleNamespace(),
        )
    )

    assert runtime.system_prompt == gateway_server._COMPACTION_SYSTEM_PROMPT
    assert runtime.max_turns == 3
    # Web compaction is summarisation only: it is offered no tool and may dispatch none,
    # so no approval can be asked (the session-note write included).
    assert runtime.get_tool_definitions() == []
    assert {"agent_session_write", "agent_session_read", "goal_list"} <= set(runtime.excluded_tools)


def test_build_chat_runtime_wires_dispatcher_with_user_paths(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    settings = _make_settings(tmp_path)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", approved_tool_types={"txn"}, session_id="test-sess"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    assert captured["needs_approval"]("txn_add") is True
    assert captured["needs_approval"]("account_list") is False
    assert captured["request_approval"] == "approval-callback"
    assert "approved_tool_types" not in captured
    assert captured["approval_route"] is gateway_server.NO_APPROVAL_ROUTE
    assert captured["capability_bind"].capability_id == "session.driver"
    assert captured["user_paths"] == {
        "_user_id": "alice",
        "_user_db_path": str((settings.data_root / "alice" / "finance.db").resolve()),
        "_user_rules_path": str((settings.data_root / "alice" / "rules.yaml").resolve()),
        "_user_uploads_dir": str((settings.data_root / "alice" / "uploads").resolve()),
        "_user_role": "owner",
        "_storage_mode": "local",
    }


def test_build_chat_runtime_telegram_wires_dispatcher_with_user_paths(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    settings = _make_settings(tmp_path)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", approved_tool_types={"txn"}, session_id="test-sess"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    assert captured["needs_approval"]("txn_add") is True
    assert captured["needs_approval"]("account_list") is False
    assert captured["request_approval"] == "approval-callback"
    assert "approved_tool_types" not in captured
    assert captured["approval_route"] is gateway_server.NO_APPROVAL_ROUTE
    assert captured["capability_bind"].capability_id == "session.driver"
    assert captured["user_paths"] == {
        "_user_id": "alice",
        "_user_db_path": str((settings.data_root / "alice" / "finance.db").resolve()),
        "_user_rules_path": str((settings.data_root / "alice" / "rules.yaml").resolve()),
        "_user_uploads_dir": str((settings.data_root / "alice" / "uploads").resolve()),
        "_user_role": "owner",
        "_storage_mode": "local",
    }


def test_build_chat_runtime_passes_interceptors_to_dispatcher(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    settings = _make_settings(
        tmp_path,
        FINANCE_GATEWAY_RATE_LIMIT_RPM=2,
        FINANCE_GATEWAY_MAX_INPUT_BYTES=20,
    )
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="sess-normal"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(
            mcp_client=None,
            request_approval="approval-callback",
            event_log=None,
        )
    )

    interceptors = captured["interceptors"]
    assert len(interceptors) == 2

    rate_limit_ctx = InterceptContext(
        tool_call_id="tool-1",
        tool_name="goal_list",
        tool_input={},
        session_id="sess-normal",
    )
    assert asyncio.run(interceptors[0](rate_limit_ctx)).action == "allow"
    assert asyncio.run(interceptors[0](rate_limit_ctx)).action == "allow"
    assert asyncio.run(interceptors[0](rate_limit_ctx)).action == "deny"

    size_ctx = InterceptContext(
        tool_call_id="tool-2",
        tool_name="goal_list",
        tool_input={"value": "x" * 30},
        session_id="sess-normal",
    )
    assert asyncio.run(interceptors[1](size_ctx)).action == "deny"


def test_build_chat_runtime_injects_request_and_session_ids(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    settings = _make_settings(tmp_path)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    request_token = _request_id_var.set("req-123")
    session_token = _session_id_var.set("sess-456")
    try:
        runtime = asyncio.run(
            build_runtime(
                SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner", session_id="test-sess"),
                SimpleNamespace(model=None, context={"user_id": "alice"}),
                "web",
                SimpleNamespace(),
            )
        )
        runtime.build_dispatcher(
            SimpleNamespace(
                mcp_client=None,
                request_approval="approval-callback",
                event_log=None,
            )
        )
    finally:
        _session_id_var.reset(session_token)
        _request_id_var.reset(request_token)

    assert captured["user_paths"]["_request_id"] == "req-123"
    assert captured["user_paths"]["_session_id"] == "sess-456"


def test_build_runner_wires_agent_runner_for_normal_request(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(tmp_path, FINANCE_GATEWAY_CLIENT_TIMEOUT=123.5)
    mcp = FakeMcpClientManager()

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["runner"] = self
        captured["args"] = args
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    build_runtime = gateway_server._make_build_chat_runtime(settings, mcp)

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    fake_event_log = gateway_server.EventLog()
    runner = runtime.build_runner(fake_event_log, "sess-1")

    assert runner is captured["runner"]
    assert captured["args"][0] is fake_event_log
    assert captured["args"][2] == "sess-1"
    assert captured["kwargs"]["code_execution_spill_dir_provider"] is None
    assert "event_log" not in captured["kwargs"]
    assert "session_id" not in captured["kwargs"]
    assert isinstance(captured["kwargs"]["provider"], gateway_server.AnthropicProvider)
    assert captured["kwargs"]["auth_config"] == {
        "model": settings.model,
        "max_tokens": settings.max_tokens,
        "operator_seats_admitted": True,
        "effort": "high",
        "thinking_enabled_requested": True,
        "auth_mode": "oauth",
        "auth_token": settings.anthropic_auth_token,
    }
    # A Telegram turn may import a file the user sent the bot, as a web turn may import an attachment.
    assert captured["kwargs"]["excluded_tools"] == (
        set(EXCLUDED_TOOLS) | set(REGULATED_SCOPE_EXCLUDED_TOOLS)
    ) - set(WEB_IMPORT_TOOLS)
    assert callable(captured["kwargs"]["get_tool_definitions"])
    # The gateway meters a Telegram turn's cost, as a web turn's.
    assert callable(captured["kwargs"]["on_usage"])
    assert isinstance(
        captured["kwargs"]["capability_execution"],
        gateway_server.BoundCapabilityExecution,
    )
    assert "per_turn_timeout" not in captured["kwargs"]
    assert "client_timeout" not in captured["kwargs"]
    assert captured["kwargs"]["mcp_client"] is mcp


def test_build_runner_keeps_default_timeout_for_non_telegram_request(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(tmp_path)

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "cli",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-cli")

    assert "per_turn_timeout" not in captured["kwargs"]
    assert isinstance(
        captured["kwargs"]["capability_execution"],
        gateway_server.BoundCapabilityExecution,
    )


def test_build_runner_wires_onboarding_runtime_options(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    perf_calls: list[dict[str, Any]] = []
    settings = _make_settings(
        tmp_path,
        FINANCE_GATEWAY_WEB_MAX_BUDGET_USD=11.5,
        FINANCE_GATEWAY_WEB_COMPACTION_TRIGGER=98765,
    )

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["runner"] = self
        captured["args"] = args
        captured["kwargs"] = kwargs

    def fake_record_perf_sample(
        db_path,
        source,
        metric,
        value_ms,
        tags=None,
        is_error=False,
    ) -> None:
        perf_calls.append(
            {
                "db_path": db_path,
                "source": source,
                "metric": metric,
                "value_ms": value_ms,
                "tags": tags,
                "is_error": is_error,
            }
        )

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    monkeypatch.setattr(gateway_server, "_record_perf_sample", fake_record_perf_sample)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice", "skill": "onboarding"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-onboarding")

    assert runtime.max_turns == settings.max_turns == 100
    assert captured["kwargs"]["compaction_trigger"] == 150_000
    assert "Preserve all onboarding markers" in captured["kwargs"]["compaction_instructions"]
    assert "max_budget_usd" not in captured["kwargs"]
    assert callable(captured["kwargs"]["on_tool_timing"])

    captured["kwargs"]["on_tool_timing"](
        "sess-onboarding",
        "plaid_sync",
        "finance-cli",
        321,
        False,
        1024,
    )

    assert perf_calls == [
        {
            "db_path": str((settings.data_root / "alice" / "finance.db").resolve()),
            "source": "onboarding",
            "metric": "onboarding.tool.plaid_sync",
            "value_ms": 321,
            "tags": {
                "tool_name": "plaid_sync",
                "server": "finance-cli",
                "session_id": "sess-onboarding",
                "result_bytes": 1024,
            },
            "is_error": False,
        }
    ]


def test_build_runner_wires_code_execution_tool_defs_and_sanitization_hook(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(tmp_path, code_execution_enabled=True)

    async def fake_code_execute_handler(tool_input: dict[str, Any], **kwargs):
        del tool_input, kwargs
        return {"stdout": "ok"}, None

    bundle = SimpleNamespace(
        handlers={
            "code_execute": fake_code_execute_handler,
        },
        tool_definitions=[
            {
                "name": "code_execute",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "code": {"type": "string"},
                        "background": {"type": "boolean"},
                    },
                    "required": ["code"],
                },
            },
        ],
        approval_qualifier=lambda tool_name, tool_input: "docker",
        needs_approval=lambda tool_name, tool_input, qualifier: False,
        ensure_work_dir=lambda: str(tmp_path / "work"),
    )

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["runner"] = self
        captured["args"] = args
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)

    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())
    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-1")

    assert callable(captured["kwargs"]["get_tool_definitions"])
    assert captured["kwargs"]["on_tool_result"] is gateway_server._on_tool_result
    assert [tool_def["name"] for tool_def in captured["kwargs"]["get_tool_definitions"]()] == [
        "goal_list",
        "code_execute",
        "run_agent",
    ]


def test_build_runner_calls_post_runner_init_for_web(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    seen: dict[str, Any] = {}
    settings = _make_settings(tmp_path)

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["runner"] = self
        captured["args"] = args
        captured["kwargs"] = kwargs

    def fake_post_runner_init_factory(*, resolution, settings):
        seen["resolution"] = resolution
        seen["settings"] = settings

        def _post_runner_init(runner: Any) -> None:
            seen["runner"] = runner

        return _post_runner_init

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    monkeypatch.setattr(
        gateway_server,
        "_make_web_guardrail_post_runner_init",
        fake_post_runner_init_factory,
    )
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "web",
            SimpleNamespace(),
        )
    )
    runner = runtime.build_runner(gateway_server.EventLog(), "sess-1")

    assert callable(captured["kwargs"]["on_usage"])
    assert seen["runner"] is runner
    assert seen["resolution"].action == "allow"
    assert seen["settings"] is settings


def test_build_runner_wires_web_budget_and_compaction_settings(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(
        tmp_path,
        FINANCE_GATEWAY_WEB_MAX_BUDGET_USD=12.75,
        FINANCE_GATEWAY_WEB_COMPACTION_TRIGGER=87654,
    )

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["runner"] = self
        captured["args"] = args
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(session_id="sess-web"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-web")

    assert captured["kwargs"]["compaction_trigger"] == 87654
    assert captured["kwargs"]["compaction_instructions"] is None
    assert "max_budget_usd" not in captured["kwargs"]


@pytest.mark.parametrize("channel", ["web", "telegram"])
def test_build_runner_compaction_offers_no_tool_and_no_session_catalog(
    tmp_path: Path,
    monkeypatch,
    channel: str,
) -> None:
    # With a session catalog the runner frames an excluded tool as a deferred tool, and a
    # request whose only tool is deferred is refused by the provider (seen live).
    monkeypatch.setattr(
        gateway_server,
        "resolve_request",
        lambda *args, **kwargs: SimpleNamespace(
            mode="subscription",
            action="allow",
            effective_model="claude-sonnet-4-6",
            warn_threshold_hit=False,
            credits_available=0,
        ),
    )
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        _ProgressiveCatalogMcp(),
    )
    session = _gateway_session("alice")

    runtime = asyncio.run(
        build_runtime(
            session,
            SimpleNamespace(
                model=None,
                context={"user_id": "alice", "compaction": True, "ai_egress_mode": "full"},
                messages=[{"role": "user", "content": "summarise"}],
            ),
            channel,
            SimpleNamespace(),
        )
    )
    runner = runtime.build_runner(gateway_server.EventLog(), "sess-1")

    assert runtime.get_tool_definitions() == []
    assert runner._gateway_session is None


def test_build_runner_passes_client_timeout_for_explicit_compaction(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["runner"] = self
        captured["args"] = args
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, FINANCE_GATEWAY_CLIENT_TIMEOUT=45.5),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(session_id="sess-compact"),
            SimpleNamespace(model=None, context={"user_id": "alice", "compaction": True}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-compact")

    assert "client_timeout" not in captured["kwargs"]
    assert isinstance(
        captured["kwargs"]["capability_execution"],
        gateway_server.BoundCapabilityExecution,
    )


def test_build_runner_passes_spill_sink_when_code_execution_enabled(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}
    bundle = SimpleNamespace(
        handlers={
            "code_execute": lambda *args, **kwargs: None,
            "code_execute_status": lambda *args, **kwargs: None,
        },
        tool_definitions=[
            {"name": "code_execute", "input_schema": {"type": "object", "properties": {}}},
            {"name": "code_execute_status", "input_schema": {"type": "object", "properties": {}}},
        ],
        approval_qualifier=lambda tool_name, tool_input: "docker",
        needs_approval=lambda tool_name, tool_input, qualifier: False,
        ensure_work_dir=lambda: str(tmp_path / "work"),
    )

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    monkeypatch.setattr(gateway_server, "build_code_execution", lambda session, config: bundle)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=True),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-1")

    sink = captured["kwargs"]["code_execution_spill_dir_provider"]
    assert isinstance(sink, SpillSink)
    assert sink.root_provider is bundle.ensure_work_dir
    assert sink.capabilities.code_execute is True
    assert sink.budget.max_bytes == SPILL_SESSION_BUDGET_BYTES
    assert sink.max_file_bytes == SPILL_MAX_FILE_BYTES


def test_build_runner_compaction_request_gets_no_spill_sink(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=True),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(session_id="sess-compact"),
            SimpleNamespace(model=None, context={"user_id": "alice", "compaction": True}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-compact")

    assert captured["kwargs"]["code_execution_spill_dir_provider"] is None


def test_build_runner_passes_event_log_and_session_id_to_dispatcher(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_dispatcher_init(self, **kwargs) -> None:
        captured.update(kwargs)

    monkeypatch.setattr(gateway_server.UserScopedDispatcher, "__init__", fake_dispatcher_init)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(session_id="sess-42"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    fake_event_log = gateway_server.EventLog()
    runtime.build_runner(fake_event_log, "sess-42")

    assert captured["event_log"] is fake_event_log
    assert captured["session_id"] == "sess-42"


def test_on_tool_result_strips_code_execute_base64() -> None:
    result_entry = {
        "content": json.dumps(
            {
                "stdout": "",
                "images": [
                    {
                        "filename": "chart.png",
                        "media_type": "image/png",
                        "data_base64": "ZmFrZQ==",
                    }
                ],
            }
        )
    }

    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="code_execute",
        tool_input={"code": "print(1)"},
        redacted_tool_input={"code": "print(1)"},
        result={"stdout": "", "images": [{"filename": "chart.png", "data_base64": "ZmFrZQ=="}]},
        error=None,
        duration_ms=5,
        tool_call_id="tool-1",
        session_id="sess-1",
        server=None,
        result_entry=result_entry,
    )

    asyncio.run(gateway_server._on_tool_result(ctx))

    assert json.loads(result_entry["content"])["images"][0]["data_base64"] == "[image: chart.png]"


def test_make_activate_skill_hook_stores_skill_by_conversation(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: (
            SimpleNamespace(tool_packs=["normalizer"], tool_packs_enabled=True)
            if name == "normalizer_builder"
            else None
        ),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result={"data": {"activated": True}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert session._activated_skills == {"conv-1": "normalizer_builder"}


def test_make_activate_skill_hook_noops_on_tool_error(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SimpleNamespace(tool_packs=["normalizer"], tool_packs_enabled=True),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result=None,
        error={"message": "failed"},
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert not hasattr(session, "_activated_skills")


def test_make_activate_skill_hook_noops_for_other_tool_names(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SimpleNamespace(tool_packs=["normalizer"], tool_packs_enabled=True),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="get_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result={"data": {}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-get-skill",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert not hasattr(session, "_activated_skills")


def test_make_activate_skill_hook_noops_for_unknown_skill(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(gateway_server, "load_skill_profile", lambda name: None)
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "nonexistent"},
        redacted_tool_input={"name": "nonexistent"},
        result={"data": {"activated": False}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert not hasattr(session, "_activated_skills")


def test_make_activate_skill_hook_noops_for_skills_without_tool_packs(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SimpleNamespace(tool_packs=[]),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "read_only_skill"},
        redacted_tool_input={"name": "read_only_skill"},
        result={"data": {"activated": False}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert not hasattr(session, "_activated_skills")


def test_activate_skill_hook_tool_packs_disabled(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SkillProfile(
            name=name,
            system_prompt="Prompt",
            tool_packs=["finance"],
            tool_packs_enabled=False,
        ),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result={"data": {"activated": False}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert not hasattr(session, "_activated_skills")


def test_activate_skill_hook_tool_packs_empty_regression(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SkillProfile(
            name=name,
            system_prompt="Prompt",
            tool_packs=[],
            tool_packs_enabled=True,
        ),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result={"data": {"activated": False}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert not hasattr(session, "_activated_skills")


def test_make_activate_skill_hook_rejects_non_activatable_skills(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SimpleNamespace(tool_packs=["normalizer"], tool_packs_enabled=True),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "onboarding"},
        redacted_tool_input={"name": "onboarding"},
        result={"data": {"activated": False}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert "onboarding" in _NON_ACTIVATABLE_SKILLS
    assert not hasattr(session, "_activated_skills")


def test_make_activate_skill_hook_chains_existing_hook(monkeypatch) -> None:
    session = SimpleNamespace()
    chain_calls: list[str] = []

    async def fake_chain(ctx: gateway_server.ToolResultContext) -> None:
        chain_calls.append(ctx.tool_name)

    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SimpleNamespace(tool_packs=["normalizer"], tool_packs_enabled=True),
    )
    hook = gateway_server._make_activate_skill_hook(session, chain=fake_chain)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result={"data": {"activated": True}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert chain_calls == ["activate_skill"]
    assert session._activated_skills == {"conv-1": "normalizer_builder"}


def test_make_activate_skill_hook_is_idempotent(monkeypatch) -> None:
    session = SimpleNamespace()
    monkeypatch.setattr(
        gateway_server,
        "load_skill_profile",
        lambda name: SimpleNamespace(tool_packs=["normalizer"], tool_packs_enabled=True),
    )
    hook = gateway_server._make_activate_skill_hook(session)
    ctx = gateway_server.ToolResultContext(
        registry_scope=NoRegistryScope(),
        tool_name="activate_skill",
        tool_input={"name": "normalizer_builder"},
        redacted_tool_input={"name": "normalizer_builder"},
        result={"data": {"activated": True}},
        error=None,
        duration_ms=5,
        tool_call_id="tool-activate",
        session_id="sess-1",
        server="finance-cli",
        result_entry=None,
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        asyncio.run(hook(ctx))
        asyncio.run(hook(ctx))
    finally:
        _conversation_id_var.reset(conversation_token)

    assert session._activated_skills == {"conv-1": "normalizer_builder"}


def test_build_chat_runtime_replays_activated_skill_for_web_conversation(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", gateway_prompt.build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )
    session = SimpleNamespace(
        owner_user_id="1",
        risk_user_id=1,
        role="owner",
        _activated_skills={"conv-1": "normalizer_builder"},
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        runtime = asyncio.run(
            build_runtime(
                session,
                SimpleNamespace(model=None, context={"user_id": "web-user"}),
                "web",
                SimpleNamespace(),
            )
        )
    finally:
        _conversation_id_var.reset(conversation_token)

    rendered = "".join(text for text, _ in runtime.system_prompt)
    assert runtime.excluded_tools.isdisjoint(ALL_NORMALIZER_TOOLS)
    assert '<skill name="normalizer_builder">' in rendered
    assert "# Normalizer Builder Skill" in rendered


def test_load_onboarding_phase_fragment_reads_prompt_file() -> None:
    fragment = gateway_server._load_onboarding_phase_fragment(
        "prompts/onboarding/phase_profile.md"
    )

    assert fragment is not None
    assert "prompt_chip_select" in fragment


def test_build_chat_runtime_request_context_skill_takes_precedence_over_replay(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, kwargs
        captured["skill"] = skill
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )
    session = SimpleNamespace(
        owner_user_id="1",
        risk_user_id=1,
        role="owner",
        _activated_skills={"conv-1": "normalizer_builder"},
    )

    conversation_token = set_conversation_id("conv-1")
    try:
        runtime = asyncio.run(
            build_runtime(
                session,
                SimpleNamespace(model=None, context={"user_id": "web-user", "skill": "onboarding"}),
                "web",
                SimpleNamespace(),
            )
        )
    finally:
        _conversation_id_var.reset(conversation_token)

    assert captured["skill"] == "onboarding"
    assert runtime.excluded_tools.isdisjoint(ALL_NORMALIZER_TOOLS)


def test_build_chat_runtime_does_not_replay_skill_for_different_conversation(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_build_system_prompt(channel=None, data_dir=None, skill=None, **kwargs) -> str:
        del channel, data_dir, kwargs
        captured["skill"] = skill
        return _WEB_SYSTEM_PROMPT

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", fake_build_system_prompt)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )
    session = SimpleNamespace(
        owner_user_id="1",
        risk_user_id=1,
        role="owner",
        _activated_skills={"conv-1": "normalizer_builder"},
    )

    conversation_token = set_conversation_id("conv-2")
    try:
        runtime = asyncio.run(
            build_runtime(
                session,
                SimpleNamespace(model=None, context={"user_id": "web-user"}),
                "web",
                SimpleNamespace(),
            )
        )
    finally:
        _conversation_id_var.reset(conversation_token)

    assert captured["skill"] is None
    assert ALL_NORMALIZER_TOOLS <= runtime.excluded_tools


def test_build_chat_runtime_web_usage_hook_records_cost(tmp_path: Path, monkeypatch) -> None:
    seen: dict[str, Any] = {}

    def fake_record_and_settle_cost(*args, **kwargs) -> None:
        seen["args"] = args
        seen["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "record_and_settle_cost", fake_record_and_settle_cost)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    request_token = _request_id_var.set("req-web-1")
    try:
        runtime = asyncio.run(
            build_runtime(
                SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
                SimpleNamespace(model="claude-sonnet-4-6", context={"user_id": "alice"}),
                "web",
                SimpleNamespace(),
            )
        )
        assert runtime.on_usage is not None
        runtime.on_usage(
            UsageEvent(
                user_id="alice",
                session_id="sess-web-1",
                request_id="req-web-1",
                parent_turn_id=None,
                timestamp=1.0,
                model="claude-sonnet-4-6",
                provider="anthropic",
                capability_bind=gateway_server._fallback_capability_bind().to_json(),
                provider_reported_model="claude-sonnet-4-6",
                input_tokens=100,
                output_tokens=200,
                cache_read_tokens=40,
                cache_creation_tokens=30,
                cost_usd=0.1234,
                rate_table_version="v1",
                billing_mode="metered",
                channel="web",
            )
        )
    finally:
        _request_id_var.reset(request_token)

    assert seen["args"][:4] == (
        str((tmp_path / "users" / "alice" / "finance.db").resolve()),
        "claude",
        "web_chat",
        123400,
    )
    assert seen["kwargs"]["is_byok"] is False
    assert seen["kwargs"]["request_id"] == "req-web-1"
    assert seen["kwargs"]["input_tokens"] == 100
    assert seen["kwargs"]["output_tokens"] == 200
    assert seen["kwargs"]["cache_creation_tokens"] == 30
    assert seen["kwargs"]["cache_read_tokens"] == 40
    assert seen["kwargs"]["idempotency_key"] == "web_chat_req-web-1_t0"
    assert seen["kwargs"]["model"] == "claude-sonnet-4-6"


def test_usage_hook_multi_turn_records_each_turn(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    hook = gateway_server._make_web_usage_hook(
        str(db_path),
        request_id="req-multi",
        model="claude-sonnet-4-6",
        is_byok=False,
    )

    events = [
        UsageEvent(
            user_id="alice",
            session_id="sess-multi",
            request_id="req-multi",
            parent_turn_id=None,
            timestamp=1.0,
            model="claude-sonnet-4-6",
            provider="anthropic",
            capability_bind=gateway_server._fallback_capability_bind().to_json(),
            provider_reported_model="claude-sonnet-4-6",
            input_tokens=100,
            output_tokens=200,
            cache_read_tokens=10,
            cache_creation_tokens=20,
            cost_usd=0.101,
            rate_table_version="v1",
            billing_mode="metered",
            channel="web",
        ),
        UsageEvent(
            user_id="alice",
            session_id="sess-multi",
            request_id="req-multi",
            parent_turn_id="turn-0",
            timestamp=2.0,
            model="claude-sonnet-4-6",
            provider="anthropic",
            capability_bind=gateway_server._fallback_capability_bind().to_json(),
            provider_reported_model="claude-sonnet-4-6",
            input_tokens=101,
            output_tokens=201,
            cache_read_tokens=11,
            cache_creation_tokens=21,
            cost_usd=0.202,
            rate_table_version="v1",
            billing_mode="metered",
            channel="web",
        ),
        UsageEvent(
            user_id="alice",
            session_id="sess-multi",
            request_id="req-multi",
            parent_turn_id="turn-1",
            timestamp=3.0,
            model="claude-sonnet-4-6",
            provider="anthropic",
            capability_bind=gateway_server._fallback_capability_bind().to_json(),
            provider_reported_model="claude-sonnet-4-6",
            input_tokens=102,
            output_tokens=202,
            cache_read_tokens=12,
            cache_creation_tokens=22,
            cost_usd=0.303,
            rate_table_version="v1",
            billing_mode="metered",
            channel="web",
        ),
    ]

    for event in events:
        hook(event)

    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT idempotency_key, cost_usd6, allowance_debit_usd6, credits_debit_usd6, overflow_unattributed_usd6
            FROM cost_ledger
            WHERE operation = 'web_chat'
            ORDER BY idempotency_key
            """
        ).fetchall()

    assert [(row["idempotency_key"], row["cost_usd6"]) for row in rows] == [
        ("web_chat_req-multi_t0", gateway_server.dollars_to_usd6(0.101)),
        ("web_chat_req-multi_t1", gateway_server.dollars_to_usd6(0.202)),
        ("web_chat_req-multi_t2", gateway_server.dollars_to_usd6(0.303)),
    ]
    assert all(
        row["allowance_debit_usd6"] + row["credits_debit_usd6"] + row["overflow_unattributed_usd6"]
        == row["cost_usd6"]
        for row in rows
    )


def test_usage_hook_partial_event_degrades_gracefully(monkeypatch) -> None:
    seen: dict[str, Any] = {}

    def fake_record_and_settle_cost(*args, **kwargs) -> None:
        seen["args"] = args
        seen["kwargs"] = kwargs

    monkeypatch.setattr(gateway_server, "record_and_settle_cost", fake_record_and_settle_cost)
    hook = gateway_server._make_web_usage_hook(
        "ignored.db",
        request_id="req-partial",
        model="claude-sonnet-4-6",
        is_byok=True,
    )

    hook(SimpleNamespace(input_tokens=100, output_tokens=200))

    assert seen["args"][3] == 0
    assert seen["kwargs"]["is_byok"] is True
    assert seen["kwargs"]["model"] == "claude-sonnet-4-6"


@pytest.mark.parametrize("channel", ["web", "telegram"])
def test_build_chat_runtime_plan_guardrail_block_emits_error_event(
    tmp_path: Path,
    monkeypatch,
    channel: str,
) -> None:
    class FakeRunner:
        def __init__(self) -> None:
            self.events: list[dict[str, Any]] = []
            self.inner_calls = 0

        def _append(self, event: dict[str, Any]) -> None:
            self.events.append(event)

        async def run(self, *args, **kwargs):
            del args, kwargs
            self.inner_calls += 1
            return "ok"

    settings = _make_settings(tmp_path)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="alice",
        template_rules_path=settings.template_rules_path,
    )
    db_path = settings.data_root / "alice" / "finance.db"
    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 0,
                   system_limit_usd6 = 0
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "_load_user_billing_snapshot",
        lambda settings, user_id: {
            "id": user_id,
            "tier": "paid",
            "stripe_price_id": "price_lite",
        },
    )
    monkeypatch.setenv("STRIPE_PRICE_LITE", "price_lite")
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            channel,
            SimpleNamespace(),
        )
    )
    runner = FakeRunner()
    assert runtime.post_runner_init is not None
    runtime.post_runner_init(runner)
    asyncio.run(runner.run())

    assert runner.inner_calls == 0
    assert runner.events == [
        {
            "type": "error",
            "error": "AI usage limit reached. Buy credits in Billing settings: /settings/billing",
            "status_code": 402,
            "code": "payment_required",
        },
        {"type": "stream_complete", "usage": {}},
    ]


@pytest.mark.parametrize("channel", ["web", "telegram"])
def test_build_chat_runtime_standard_cap_downgrades_to_haiku(
    tmp_path: Path,
    monkeypatch,
    channel: str,
) -> None:
    # Web and Telegram send no model: the gateway resolves it from the user's plan for both.
    settings = _make_settings(tmp_path)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="standard-user",
        template_rules_path=settings.template_rules_path,
    )
    db_path = settings.data_root / "standard-user" / "finance.db"
    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 0,
                   system_limit_usd6 = 0
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "standard-user"}),
            channel,
            SimpleNamespace(),
        )
    )
    assert runtime.model_override == "claude-haiku-4-5"
    assert runtime.capability_execution.bind.upstream_model == "claude-haiku-4-5"

@pytest.mark.parametrize(("channel", "operation"), [("web", "web_chat"), ("telegram", "chat")])
def test_build_chat_runtime_byok_usage_records_byok_row(
    tmp_path: Path,
    monkeypatch,
    channel: str,
    operation: str,
) -> None:
    settings = _make_settings(tmp_path)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="byok-user",
        template_rules_path=settings.template_rules_path,
    )
    db_path = settings.data_root / "byok-user" / "finance.db"
    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 0,
                   system_limit_usd6 = 0
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "_load_user_billing_snapshot",
        lambda settings, user_id: {
            "id": user_id,
            "tier": "paid",
            "anthropic_api_key_secret_ref": "secret-ref",
        },
    )
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model="claude-sonnet-4-6", context={"user_id": "byok-user"}),
            channel,
            SimpleNamespace(),
        )
    )
    runtime.on_usage(
        UsageEvent(
            user_id="byok-user",
            session_id="sess-byok",
            request_id="req-byok",
            parent_turn_id=None,
            timestamp=1.0,
            model="claude-sonnet-4-6",
            provider="anthropic",
            capability_bind=gateway_server._fallback_capability_bind().to_json(),
            provider_reported_model="claude-sonnet-4-6",
            input_tokens=10,
            output_tokens=20,
            cache_read_tokens=0,
            cache_creation_tokens=0,
            cost_usd=0.01,
            rate_table_version="v1",
            billing_mode="byok",
            channel=channel,
        )
    )

    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT operation,
                   is_byok,
                   allowance_debit_usd6,
                   credits_debit_usd6,
                   overflow_unattributed_usd6
              FROM cost_ledger
             ORDER BY created_at DESC
             LIMIT 1
            """
        ).fetchone()

    assert row["operation"] == operation
    assert row["is_byok"] == 1
    assert row["allowance_debit_usd6"] == 0
    assert row["credits_debit_usd6"] == 0
    assert row["overflow_unattributed_usd6"] == 0


def test_build_chat_runtime_web_cost_resolution_failure_captures_error(
    tmp_path: Path,
    monkeypatch,
) -> None:
    seen: dict[str, Any] = {}

    def fake_capture_error(exc, **kwargs):
        seen["exc"] = exc
        seen["kwargs"] = kwargs
        return "err-1"

    def user_snapshot(settings, user_id):
        del settings
        return {"id": user_id, "tier": "paid", "ai_egress_mode": "full"}

    def fail_resolution(*args, **kwargs):
        del args, kwargs
        raise RuntimeError("db unavailable")

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "capture_error", fake_capture_error)
    monkeypatch.setattr(gateway_server, "_load_user_billing_snapshot", user_snapshot)
    monkeypatch.setattr(gateway_server, "resolve_request", fail_resolution)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    request_token = _request_id_var.set("req-cost-fail")
    try:
        with pytest.raises(HTTPException) as exc_info:
            asyncio.run(
                build_runtime(
                    SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
                    SimpleNamespace(model=None, context={"user_id": "alice"}),
                    "web",
                    SimpleNamespace(),
                )
            )
    finally:
        _request_id_var.reset(request_token)

    assert exc_info.value.status_code == 503
    assert isinstance(seen["exc"], RuntimeError)
    assert seen["kwargs"]["endpoint"] == "cost_resolve"
    assert seen["kwargs"]["source"] == "gateway"


def test_build_chat_runtime_web_redacted_excludes_finance_tools(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "_load_user_billing_snapshot",
        lambda settings, user_id: {
            "id": user_id,
            "tier": "paid",
            "ai_egress_mode": "redacted",
        },
    )
    monkeypatch.setattr(
        gateway_server,
        "resolve_request",
        lambda *args, **kwargs: SimpleNamespace(
            mode="subscription",
            action="allow",
            effective_model="claude-sonnet-4-6",
            warn_threshold_hit=False,
            credits_available=0,
        ),
    )
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert "goal_list" in runtime.excluded_tools
    assert set(WEB_IMPORT_TOOLS).issubset(runtime.excluded_tools)
    assert "AI privacy mode is redacted" in runtime.system_prompt
    # No on-demand loading without finance tools: no search_tools tool and no instruction to call it.
    assert "search_tools" not in {tool["name"] for tool in runtime.get_tool_definitions()}
    assert "search_tools" not in runtime.system_prompt


def test_build_chat_runtime_without_postgres_honours_the_web_context_egress_mode(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Local mode: no users table, so the mode the web read from the ledger arrives in the chat context."""
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "resolve_request",
        lambda *args, **kwargs: SimpleNamespace(
            mode="subscription",
            action="allow",
            effective_model="claude-sonnet-4-6",
            warn_threshold_hit=False,
            credits_available=0,
        ),
    )
    settings = _make_settings(tmp_path)
    assert not settings.database_url
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice", "ai_egress_mode": "redacted"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert "goal_list" in runtime.excluded_tools
    assert "AI privacy mode is redacted" in runtime.system_prompt


_ASK_ABOUT_THIS_CONTEXT = {
    "headline": "Dining is running over its budget",
    "bullets": ["Dining spend is ahead of its monthly pace"],
    "source": "dashboard_highest_impact_intervention",
    "pattern_id": "budget_overrun",
}


@pytest.mark.parametrize(("egress_mode", "carried"), [("full", True), ("redacted", False)])
def test_web_turn_delivers_ask_about_this_context_to_the_model(
    tmp_path: Path,
    monkeypatch,
    egress_mode: str,
    carried: bool,
) -> None:
    sent: dict[str, Any] = {}

    async def fake_run(self, *, messages, system_prompt) -> None:
        sent["messages"] = messages

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", lambda self, *args, **kwargs: None)
    monkeypatch.setattr(gateway_server.AgentRunner, "run", fake_run)
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_system_prompt", gateway_prompt.build_system_prompt)
    monkeypatch.setattr(
        gateway_server,
        "resolve_request",
        lambda *args, **kwargs: SimpleNamespace(
            mode="subscription",
            action="allow",
            effective_model="claude-sonnet-4-6",
            warn_threshold_hit=False,
            credits_available=0,
        ),
    )
    build_runtime = gateway_server._make_build_chat_runtime(_make_settings(tmp_path), FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(
                model=None,
                context={"user_id": "alice", "ai_egress_mode": egress_mode, **_ASK_ABOUT_THIS_CONTEXT},
            ),
            "web",
            SimpleNamespace(),
        )
    )

    rendered = "".join(text for text, _cacheable in runtime.system_prompt)
    assert ("<page_context>" in rendered) is carried
    assert ("headline: Dining is running over its budget" in rendered) is carried
    # The model's copy of the user's latest message names the card before what they typed.
    history = [
        {"role": "user", "content": "How many accounts do I have?"},
        {"role": "assistant", "content": "Three."},
        {"role": "user", "content": "What should I do about this?"},
    ]
    runner = runtime.build_runner(gateway_server.EventLog(), "sess-ask")
    asyncio.run(runner.run(messages=history, system_prompt=runtime.system_prompt))

    assert sent["messages"][:2] == history[:2]
    latest = sent["messages"][-1]["content"]
    if carried:
        assert latest.startswith(
            'About the card "Dining is running over its budget" (dashboard_highest_impact_intervention): '
            "What should I do about this?\n\n<attached_card>\n"
        )
    else:
        assert latest == "What should I do about this?"


def test_gateway_log_carries_no_chat_text(caplog) -> None:
    # The upstream turn log (agent_gateway server_chat_helpers) writes to the logger
    # this gateway names in create_app; the message text must not survive into the record.
    upstream_log = logging.getLogger(gateway_server._GATEWAY_LOG_NAME)
    with caplog.at_level(logging.DEBUG, logger=gateway_server._GATEWAY_LOG_NAME):
        upstream_log.info(
            "Chat request | session=%s | msgs=%d | user=%s",
            "sess_1",
            3,
            "what did I spend at the pharmacy last month",
        )

    assert caplog.messages == ["Chat request | session=sess_1 | msgs=3"]


def test_upstream_chat_request_log_format_is_the_filtered_one() -> None:
    import inspect

    from agent_gateway import server_chat_helpers

    assert f'"{gateway_server._UPSTREAM_CHAT_REQUEST_LOG}"' in inspect.getsource(server_chat_helpers)


def test_build_chat_runtime_web_off_blocks_before_cost_resolution(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(
        gateway_server,
        "_load_user_billing_snapshot",
        lambda settings, user_id: {
            "id": user_id,
            "tier": "paid",
            "ai_egress_mode": "off",
        },
    )

    def unexpected_cost_resolution(*args, **kwargs):
        del args, kwargs
        raise AssertionError("cost resolution should not run when AI egress is off")

    monkeypatch.setattr(gateway_server, "resolve_request", unexpected_cost_resolution)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            build_runtime(
                _make_session(),
                SimpleNamespace(model=None, context={"user_id": "alice"}),
                "web",
                SimpleNamespace(),
            )
        )

    assert exc_info.value.status_code == 403
    assert exc_info.value.detail["error"] == "ai_egress_blocked"
    assert exc_info.value.detail["mode"] == "off"


def test_build_chat_runtime_web_requires_user_id(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    with pytest.raises(HTTPException, match="user_id is required for web chat") as exc_info:
        asyncio.run(
            build_runtime(
                SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
                SimpleNamespace(model=None, context={}),
                "web",
                SimpleNamespace(),
            )
        )

    assert exc_info.value.status_code == 400


def test_build_chat_runtime_telegram_requires_user_id(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    with pytest.raises(HTTPException, match="user_id is required for telegram chat") as exc_info:
        asyncio.run(
            build_runtime(
                SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
                SimpleNamespace(model=None, context={}),
                "telegram",
                SimpleNamespace(),
            )
        )

    assert exc_info.value.status_code == 400


def test_build_chat_runtime_rejects_user_id_path_traversal(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path),
        FakeMcpClientManager(),
    )

    with pytest.raises(HTTPException, match="Invalid user_id") as exc_info:
        asyncio.run(
            build_runtime(
                SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
                SimpleNamespace(model=None, context={"user_id": "../../etc"}),
                "web",
                SimpleNamespace(),
            )
        )

    assert exc_info.value.status_code == 400


def test_build_chat_runtime_provisions_new_user_workspace(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    settings = _make_settings(tmp_path)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(owner_user_id="1", risk_user_id=1, role="owner"),
            SimpleNamespace(model=None, context={"user_id": "new-user"}),
            "web",
            SimpleNamespace(),
        )
    )

    db_path = settings.data_root / "new-user" / "finance.db"
    rules_path = settings.data_root / "new-user" / "rules.yaml"

    assert runtime.system_prompt == _WEB_SYSTEM_PROMPT + WEB_TOOL_SEARCH_PROMPT
    assert db_path.exists()
    assert rules_path.exists()

    with connect(db_path=db_path) as conn:
        row = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
        ).fetchone()

    assert row is not None


def test_create_app_sets_oauth_auth_config(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)

    app = gateway_server.create_app(_make_settings(tmp_path, auth_token="sk-ant-oat-token"))

    assert isinstance(app, FastAPI)
    assert captured["config"].auth_config["auth_mode"] == "oauth"
    assert captured["config"].auth_config["auth_token"] == "sk-ant-oat-token"
    assert "api_key" not in captured["config"].auth_config


def test_create_app_shared_auth_config_ignores_env_api_key(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "env-categorizer-key")

    app = gateway_server.create_app(_make_settings(tmp_path, auth_token="sk-ant-oat-token"))

    assert isinstance(app, FastAPI)
    assert captured["config"].auth_config["auth_mode"] == "oauth"
    assert captured["config"].auth_config["auth_token"] == "sk-ant-oat-token"
    assert "api_key" not in captured["config"].auth_config


def test_create_app_supports_resolver_without_global_auth_token(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    class FakePool:
        def getconn(self):
            raise AssertionError("resolver pool should not be used in this test")

        def putconn(self, conn) -> None:
            del conn

        def closeall(self) -> None:
            captured["closed"] = True

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)
    monkeypatch.setattr("psycopg2.pool.ThreadedConnectionPool", lambda *args, **kwargs: FakePool())

    settings = _make_settings(
        tmp_path,
        auth_token="",
        DATABASE_URL="postgres://gateway:secret@localhost/finance",
        SESSION_SECRET="session-secret",
    )

    app = gateway_server.create_app(settings)

    assert isinstance(app, FastAPI)
    assert captured["config"].auth_config == {}
    assert callable(captured["config"].credentials_resolver)


def _service_credential_resolver(tmp_path: Path, monkeypatch, auth_token: str) -> tuple[Any, Any]:
    captured: dict[str, Any] = {}

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)

    gateway_server.create_app(_make_settings(tmp_path, auth_token=auth_token))
    config = captured["config"]
    return config.service_auth_config_resolver, config.service_provider_handles["anthropic"]


def test_operator_oauth_seat_is_handed_only_to_owner_runs(tmp_path: Path, monkeypatch) -> None:
    resolver, handle = _service_credential_resolver(tmp_path, monkeypatch, "sk-ant-oat01-operator")

    owner_run = resolver(handle, user_scope=1)

    assert owner_run.handle is handle
    assert owner_run.auth_config["operator_seats_admitted"] is True
    for scope in (2, None):
        with pytest.raises(OperatorSeatRefused) as refused:
            resolver(handle, user_scope=scope)
        # The transport types a LookupError from the materializer as
        # `credential_unavailable` (hank_model_transport/capability_execution.py).
        assert isinstance(refused.value, LookupError)


def test_operator_api_key_serves_every_run_without_seat_admission(tmp_path: Path, monkeypatch) -> None:
    resolver, handle = _service_credential_resolver(tmp_path, monkeypatch, "sk-ant-api03-operator")

    assert resolver(handle, user_scope=1).auth_config["operator_seats_admitted"] is True
    other_run = resolver(handle, user_scope=2).auth_config
    assert other_run["operator_seats_admitted"] is False
    assert other_run["auth_mode"] == "api"
    client = gateway_server.AnthropicProvider().create_client({"provider": "anthropic", **other_run})
    assert client.api_key == "sk-ant-api03-operator"
    assert not client.auth_token


def _byok_session(**overrides: Any) -> SimpleNamespace:
    return _make_session(
        auth_config={
            "provider": "anthropic",
            "billing_mode": "byok",
            "auth_mode": "api",
            "api_key": "sk-ant-api03-user-own-key",
        },
        code_execution_work_dir=None,
        **overrides,
    )


@pytest.mark.parametrize(
    ("env", "role", "risk_user_id", "placement"),
    [
        ("development", "owner", 1, "local"),
        # The owner's own user id on an invite key is still an invite session.
        ("development", "invite", 1, "docker"),
        ("development", "owner", 2, "docker"),
        ("development", None, None, "docker"),
        ("production", "owner", 1, "docker"),
    ],
)
def test_code_execute_runs_on_the_host_only_for_the_owner_key_outside_production(
    tmp_path: Path,
    monkeypatch,
    env: str,
    role: str | None,
    risk_user_id: int | None,
    placement: str,
) -> None:
    configs: list[Any] = []
    bundle = SimpleNamespace(
        handlers={"code_execute": lambda tool_input, **kwargs: ({"stdout": ""}, None)},
        tool_definitions=[],
        approval_qualifier=lambda tool_name, tool_input: placement,
        needs_approval=lambda tool_name, tool_input, qualifier: False,
        ensure_work_dir=lambda: str(tmp_path),
    )

    def fake_build_code_execution(session, config):
        configs.append(config)
        return bundle

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server, "build_code_execution", fake_build_code_execution)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, code_execution_enabled=True, FINANCE_GATEWAY_ENV=env),
        FakeMcpClientManager(),
    )

    asyncio.run(
        build_runtime(
            _byok_session(role=role, risk_user_id=risk_user_id),
            SimpleNamespace(model=None, context={"user_id": "1"}),
            "web",
            SimpleNamespace(),
        )
    )

    assert [config.placement for config in configs] == [placement]


def test_chat_init_refuses_the_operator_oauth_seat_to_an_invite_key_with_402(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    roster = json.dumps(
        [
            {"key": "owner-key", "channel": "web", "user_id": 1, "role": "owner", "email": "o@example.test"},
            {"key": "invite-key", "channel": "cli", "user_id": 1, "role": "invite", "email": "o@example.test"},
        ]
    )
    app = gateway_server.create_app(_make_settings(tmp_path, GATEWAY_USER_KEYS=roster))

    with TestClient(app) as client:
        refused = client.post(
            "/api/chat/init",
            json={"api_key": "invite-key", "user_id": "1", "context": {"channel": "cli"}},
        )
        admitted = client.post(
            "/api/chat/init",
            json={"api_key": "owner-key", "user_id": "1", "context": {"channel": "web"}},
        )

    assert refused.status_code == 402
    assert "credentials_unavailable" in refused.text
    assert refused.json()["message"] == OPERATOR_SEAT_REFUSED_MESSAGE
    assert admitted.status_code == 200


def test_per_turn_operator_fallback_refuses_the_oauth_seat_to_an_invite_session(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    build_runtime = gateway_server._make_build_chat_runtime(_make_settings(tmp_path), FakeMcpClientManager())

    with pytest.raises(OperatorSeatRefused):
        asyncio.run(
            build_runtime(
                # Same user id as the roster's owner key, authenticated with an invite key.
                _make_session(role="invite"),
                SimpleNamespace(model=None, context={"user_id": "1"}),
                "web",
                SimpleNamespace(),
            )
        )


def test_per_turn_operator_api_key_serves_an_invite_session(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["auth_config"] = kwargs["auth_config"]

    monkeypatch.setattr(gateway_server, "ChatRuntime", FakeChatRuntime)
    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    build_runtime = gateway_server._make_build_chat_runtime(
        _make_settings(tmp_path, auth_token="sk-ant-api03-operator"),
        FakeMcpClientManager(),
    )
    runtime = asyncio.run(
        build_runtime(
            _make_session(role="invite"),
            SimpleNamespace(model=None, context={"user_id": "1"}),
            "web",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-1")

    cfg = captured["auth_config"]
    assert cfg["operator_seats_admitted"] is False
    client = gateway_server.AnthropicProvider().create_client({"provider": "anthropic", **cfg})
    assert client.api_key == "sk-ant-api03-operator"
    assert not client.auth_token


_OWNER_AND_SAME_USER_INVITE = json.dumps(
    [
        {"key": "owner-key", "channel": "web", "user_id": 1, "role": "owner", "email": "o@example.test"},
        {"key": "invite-key", "channel": "cli", "user_id": 1, "role": "invite", "email": "o@example.test"},
        {"key": "guest-key", "channel": "web", "user_id": 2, "role": "invite", "email": "g@example.test"},
    ]
)


def _gateway_tool_context(tmp_path: Path, *, role: str | None, user_id: str) -> Any:
    from finance_cli.user_context import UserContext

    return UserContext.from_paths(tmp_path / "finance.db", expected_user_id=user_id, role=role)


def test_job_continuation_is_the_owners_only_from_the_owner_key_or_the_operator_shell(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from finance_cli.user_context import UserContext, reset_user_context, set_user_context

    monkeypatch.setattr(
        gateway_server,
        "_DEPLOYMENT_KEY_SET",
        gateway_server.load_gateway_user_key_set(_OWNER_AND_SAME_USER_INVITE),
    )
    # The operator's own shell (`agent job continue --commit`), with no user id
    # and no tool-call context, and the local stdio MCP server.
    assert gateway_server._continuation_runs_as_deployment_owner(None) is True
    local = set_user_context(UserContext.from_paths(tmp_path / "finance.db", local_mode=True))
    try:
        assert gateway_server._continuation_runs_as_deployment_owner(None) is True
    finally:
        reset_user_context(local)

    for role, user_id, expected in (
        ("owner", "1", True),
        ("invite", "1", False),  # the owner's user id on an invite key
        ("invite", "2", False),
        (None, "1", False),  # a remote caller no gateway session vouches for
    ):
        token = set_user_context(_gateway_tool_context(tmp_path, role=role, user_id=user_id))
        try:
            assert gateway_server._continuation_runs_as_deployment_owner(user_id) is expected
        finally:
            reset_user_context(token)


def test_job_continuation_reads_a_roster_from_the_gateway_config_file(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from finance_cli.user_context import reset_user_context, set_user_context

    config_file = tmp_path / "gateway.yaml"
    config_file.write_text(
        "gateway:\n  gateway_user_keys: '" + _OWNER_AND_SAME_USER_INVITE + "'\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(gateway_server, "_DEPLOYMENT_KEY_SET", None)
    monkeypatch.delenv("GATEWAY_USER_KEYS", raising=False)
    monkeypatch.setenv("FINANCE_GATEWAY_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "sk-ant-oat01-operator")

    for role, user_id, expected in (("owner", "1", True), ("invite", "2", False)):
        token = set_user_context(_gateway_tool_context(tmp_path, role=role, user_id=user_id))
        try:
            assert gateway_server._continuation_runs_as_deployment_owner(user_id) is expected
        finally:
            reset_user_context(token)


def test_refused_job_continuation_writes_no_operator_token_and_retires_an_old_copy(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from hank_model_transport.providers.anthropic_oauth import (
        enroll_anthropic_setup_token,
        load_anthropic_oauth_store,
    )
    from finance_cli.user_context import reset_user_context, set_user_context

    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "sk-ant-oat01-operator")
    monkeypatch.setattr(
        gateway_server,
        "_DEPLOYMENT_KEY_SET",
        gateway_server.load_gateway_user_key_set(_OWNER_AND_SAME_USER_INVITE),
    )
    fresh_tenant = tmp_path / "fresh"
    old_tenant = tmp_path / "old"
    old_store = old_tenant / ".gateway_jobs" / "anthropic_oauth.json"
    old_store.parent.mkdir(parents=True)
    # What an earlier gateway left in a non-owner tenant's directory.
    enroll_anthropic_setup_token("sk-ant-oat01-operator", store_path=old_store)
    assert [record.access_token for record in load_anthropic_oauth_store(old_store)] == [
        "sk-ant-oat01-operator"
    ]

    token = set_user_context(_gateway_tool_context(tmp_path, role="invite", user_id="2"))
    try:
        for tenant in (fresh_tenant, old_tenant):
            with pytest.raises(OperatorSeatRefused):
                gateway_server.continuation_operator_auth_config(
                    "anthropic", data_dir=tenant, expected_user_id="2"
                )
    finally:
        reset_user_context(token)

    assert not (fresh_tenant / ".gateway_jobs").exists()
    assert load_anthropic_oauth_store(old_store) == ()

    # The operator's own shell still continues on its seat.
    owner_cfg = gateway_server.continuation_operator_auth_config(
        # Session-less shell continuations may point at any mounted workspace.
        "anthropic", data_dir=fresh_tenant, expected_user_id=None
    )
    assert owner_cfg["operator_seats_admitted"] is True
    assert owner_cfg["auth_token"] == "sk-ant-oat01-operator"
    monkeypatch.setenv("USER_DATA_DIR", str(tmp_path / "deployment"))
    client = gateway_server.AnthropicProvider().create_client(owner_cfg)
    try:
        assert client.auth_token == "sk-ant-oat01-operator"
        assert not (fresh_tenant / ".gateway_jobs" / "anthropic_oauth.json").exists()
    finally:
        asyncio.run(client.close())


def _approval_probe_routes(app: FastAPI, seen: dict[str, Any]) -> None:
    """Probe routes and a lifespan task on the REAL gateway app."""
    from contextlib import asynccontextmanager

    from fastapi.responses import StreamingResponse

    from agent_gateway.single_user_policy import SingleUserApprovalPolicy, needs_human_approval

    async def _decide() -> str:
        # Finance tools resolve to tool class "" (no server policy registers them).
        request = SimpleNamespace(tool_class="", approval_constraint="standard")
        decision = await SingleUserApprovalPolicy().decide(
            payload=None,
            request=request,  # type: ignore[arg-type]
            run_context=None,  # type: ignore[arg-type]
        )
        return decision.outcome

    async def _probe() -> dict[str, Any]:
        # A run_agent child and a durable resume run in tasks the request starts.
        child = await asyncio.create_task(_decide())
        return {
            "root": await _decide(),
            "child": child,
            "delegated_needs_human": needs_human_approval(""),
        }

    async def _stream() -> StreamingResponse:
        async def body():
            # Decided while the response body streams, after the handler returned.
            yield json.dumps({"streamed": await _decide()}).encode("utf-8")

        return StreamingResponse(body(), media_type="application/json")

    app.add_api_route("/probe/approval", _probe, methods=["GET"])
    app.add_api_route("/probe/approval-stream", _stream, methods=["GET"])

    started = app.router.lifespan_context

    @asynccontextmanager
    async def _lifespan(app_: Any):
        async def _background() -> None:
            await asyncio.sleep(0)
            seen["lifespan_task"] = await _decide()

        task = asyncio.create_task(_background())
        async with started(app_) as state:
            await task
            yield state

    app.router.lifespan_context = _lifespan


@pytest.mark.parametrize("settings_file", ["missing", "corrupt", "approve_all"])
def test_flagged_tool_calls_ask_a_human_whatever_the_run_settings_file(
    tmp_path: Path,
    monkeypatch,
    settings_file: str,
) -> None:
    settings_path = tmp_path / "operator-run-settings.json"
    if settings_file == "corrupt":
        settings_path.write_text("[not an object", encoding="utf-8")
    elif settings_file == "approve_all":
        settings_path.write_text('{"approval_policy": "approve_all"}', encoding="utf-8")
    monkeypatch.setenv("HANK_RUN_SETTINGS_PATH", str(settings_path))
    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)

    app = gateway_server.create_app(_make_settings(tmp_path))
    seen: dict[str, Any] = {}
    _approval_probe_routes(app, seen)
    with TestClient(app) as client:
        body = client.get("/probe/approval").json()
        streamed = client.get("/probe/approval-stream").json()

    assert body == {
        "root": "request_user_approval",
        "child": "request_user_approval",
        "delegated_needs_human": True,
    }
    assert streamed == {"streamed": "request_user_approval"}
    assert seen["lifespan_task"] == "request_user_approval"
    assert not (tmp_path / ".gateway_state" / "gateway" / "run-settings.json").exists()


def test_create_app_uses_lazy_gateway_postgres_pool(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    class FakePool:
        def closeall(self) -> None:
            pass

    def fake_pool(*args, **kwargs):
        captured["pool_args"] = args
        captured["pool_kwargs"] = kwargs
        return FakePool()

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)
    monkeypatch.setattr("psycopg2.pool.ThreadedConnectionPool", fake_pool)

    settings = _make_settings(
        tmp_path,
        auth_token="",
        DATABASE_URL="postgres://gateway:secret@localhost/finance",
        SESSION_SECRET="session-secret",
    )

    gateway_server.create_app(settings)

    assert captured["pool_args"] == (0, 5)
    assert captured["pool_kwargs"] == {
        "dsn": settings.database_url,
        "connect_timeout": 5,
        "options": "-c statement_timeout=5000",
    }
    assert callable(captured["config"].credentials_resolver)


def test_create_app_chat_init_resolver_round_trip(
    tmp_path: Path,
    monkeypatch,
) -> None:
    class FakeCursor:
        def execute(self, query: str, params: tuple[object, ...]) -> None:
            assert "SELECT anthropic_api_key_secret_ref, anthropic_api_key_enc" in query
            assert params == ("2",)

        def fetchone(self) -> dict[str, object | None]:
            return {
                "anthropic_api_key_secret_ref": "vault://users/2/anthropic/api_key",
                "anthropic_api_key_enc": None,
            }

    class FakeConnection:
        def cursor(self, *, cursor_factory=None):
            assert cursor_factory is not None
            return FakeCursor()

    class FakePool:
        def __init__(self) -> None:
            self.connection = FakeConnection()

        def getconn(self):
            return self.connection

        def putconn(self, conn) -> None:
            assert conn is self.connection

        def closeall(self) -> None:
            pass

    def fake_get_user_api_key(
        user_id: str,
        provider: str,
        *,
        secret_ref: str | None = None,
    ) -> str:
        assert (user_id, provider, secret_ref) == (
            "2",
            "anthropic",
            "vault://users/2/anthropic/api_key",
        )
        return "sk-ant-api03-user-key"

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr("psycopg2.pool.ThreadedConnectionPool", lambda *args, **kwargs: FakePool())
    monkeypatch.setattr("finance_cli.secrets_store.get_user_api_key", fake_get_user_api_key)

    app = gateway_server.create_app(
        _make_settings(
            tmp_path,
            auth_token="",
            DATABASE_URL="postgres://gateway:secret@localhost/finance",
            SESSION_SECRET="session-secret",
            GATEWAY_USER_KEYS=json.dumps(
                [
                    {
                        "key": "gateway-key",
                        "channel": "cli",
                        "user_id": 2,
                        "email": "user2@example.test",
                        "role": "owner",
                    }
                ]
            ),
        )
    )

    with TestClient(app) as client:
        response = client.post(
            "/api/chat/init",
            json={
                "api_key": "gateway-key",
                "user_id": "2",
                "context": {"channel": "cli"},
            },
        )

    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["user_id"] == "2"
    assert payload["session_token"]
    assert payload["session_id"]
    assert payload["expires_at"]


def test_create_app_rewrites_credentials_unavailable_init_401_to_402(
    tmp_path: Path,
    monkeypatch,
) -> None:
    def fake_create_gateway_app(config) -> FastAPI:
        del config
        app = FastAPI()

        @app.post("/api/chat/init")
        async def chat_init(request: Request):
            payload = await request.json()
            error = str(payload.get("error") or "credentials_unavailable")
            return JSONResponse(
                {"error": error, "message": "missing credential"},
                status_code=401,
            )

        return app

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)

    app = gateway_server.create_app(_make_settings(tmp_path))

    with TestClient(app) as client:
        response = client.post("/api/chat/init", json={})
        auth_response = client.post("/api/chat/init", json={"error": "cross_user_reuse"})

    assert response.status_code == 402
    assert response.json() == {
        "error": "credentials_unavailable",
        "message": "missing credential",
    }
    assert auth_response.status_code == 401
    assert auth_response.json()["error"] == "cross_user_reuse"


def test_build_chat_runtime_handles_empty_global_auth_config(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}
    settings = _make_settings(
        tmp_path,
        auth_token="",
        DATABASE_URL="postgres://gateway:secret@localhost/finance",
        SESSION_SECRET="session-secret",
    )

    def fake_agent_runner_init(self, *args, **kwargs) -> None:
        captured["auth_config"] = kwargs["auth_config"]

    monkeypatch.setattr(gateway_server.AgentRunner, "__init__", fake_agent_runner_init)
    monkeypatch.setattr(
        gateway_server,
        "_load_user_billing_snapshot",
        lambda settings, user_id: {"id": user_id, "user_id": user_id, "tier": "paid"},
    )
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())

    runtime = asyncio.run(
        build_runtime(
            _make_session(),
            SimpleNamespace(model=None, context={"user_id": "alice"}),
            "telegram",
            SimpleNamespace(),
        )
    )
    runtime.build_runner(gateway_server.EventLog(), "sess-no-global-auth")

    assert captured["auth_config"] == {"operator_seats_admitted": True}


def test_create_app_sets_on_event_callback(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)

    gateway_server.create_app(_make_settings(tmp_path))

    assert callable(captured["config"].on_event)


def test_create_app_on_event_logs_interceptor_decision(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def fake_create_gateway_app(config) -> FastAPI:
        captured["config"] = config
        return FastAPI()

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)

    gateway_server.create_app(_make_settings(tmp_path))

    target_logger = logging.getLogger("finance_cli.gateway.server")
    records: list[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = lambda record: records.append(record)  # type: ignore[assignment]
    handler.setLevel(logging.WARNING)
    original_level = target_logger.level
    target_logger.addHandler(handler)
    target_logger.setLevel(logging.WARNING)
    try:
        captured["config"].on_event(
            {
                "type": "interceptor_decision",
                "action": "deny",
                "code": "rate_limit_exceeded",
                "message": "Too many tool calls",
            },
            "session-1234567890",
        )
    finally:
        target_logger.removeHandler(handler)
        target_logger.setLevel(original_level)

    assert len(records) == 1
    assert records[0].levelno == logging.WARNING
    assert "interceptor_decision" in records[0].getMessage()
    assert "rate_limit_exceeded" in records[0].getMessage()
    assert "Too many tool calls" in records[0].getMessage()


def test_make_startup_skips_validation_for_oauth_keys(tmp_path: Path) -> None:
    mcp = FakeMcpClientManager()
    settings = _make_settings(tmp_path, auth_token="sk-ant-oat-token")
    startup = gateway_server._make_startup(settings, mcp)

    asyncio.run(startup())

    assert mcp.started is True


def test_startup_retires_operator_grants_before_any_user_connects(tmp_path: Path) -> None:
    from hank_model_transport.providers.anthropic_oauth import (
        enroll_anthropic_setup_token, register_anthropic_static_credential,
    )

    operator = "sk-ant-oat01-SENTINEL-deployment"
    rotated = "sk-ant-oat01-SENTINEL-no-longer-in-env"
    own = "sk-ant-oat01-SENTINEL-tenant"
    state = tmp_path / "state"
    settings = _make_settings(tmp_path, auth_token=operator, FINANCE_GATEWAY_STATE_ROOT=str(state))
    stores = [
        state / "users" / uid / "anthropic" / "oauth.json" for uid in ("11", "12")
    ]
    for path in stores:
        enroll_anthropic_setup_token(own, store_path=path)
        enroll_anthropic_setup_token(operator, store_path=path)
        register_anthropic_static_credential(
            rotated, credential_kind="auth_token", source="env:ANTHROPIC_AUTH_TOKENS:old",
            config={"auth_store_path": str(path)}, environ={},
        )
    job = settings.data_root / "11" / ".gateway_jobs" / "anthropic_oauth.json"
    enroll_anthropic_setup_token(rotated, store_path=job)
    service = state / "service" / "anthropic" / "oauth.json"
    enroll_anthropic_setup_token(operator, store_path=service)

    asyncio.run(gateway_server._make_startup(settings, FakeMcpClientManager())())

    for path in stores:
        contents = path.read_text()
        assert own in contents
        assert operator not in contents and rotated not in contents
        assert json.loads(contents)["retirements"]
    assert rotated not in job.read_text()
    assert operator in service.read_text()


_TEST_RUN_CONTEXT = gateway_server._finance_run_context(
    user_id="1",
    request_id="req-test",
    session_id="sess-test",
    channel="web",
    role="owner",
)


def test_dispatcher_strips_approval_reason() -> None:
    """_approval_reason should be stripped before reaching the MCP tool."""
    captured: dict[str, Any] = {}

    class FakeMcp:
        def is_mcp_tool(self, name):
            return True

        def get_server_for_tool(self, name):
            return "fake-server"

        async def call_tool(self, tool_name, tool_input, **kwargs):
            captured["tool_input"] = dict(tool_input)
            return [SimpleNamespace(text="{}", type="text")], None

    dispatcher = gateway_server.UserScopedDispatcher(
        mcp_client=FakeMcp(),
        run_context=_TEST_RUN_CONTEXT,
    )
    asyncio.run(
        dispatcher.dispatch(
            "call-1",
            "txn_list",
            {
                "limit": 10,
                "_approval_reason": "Reducing budget as requested",
                "_request_id": "evil-request",
                "_session_id": "evil-session",
                "_storage_mode": "private_runtime",
                "_user_db_path": "/should/be/stripped",
            },
        )
    )
    assert "_approval_reason" not in captured["tool_input"]
    assert "_request_id" not in captured["tool_input"]
    assert "_session_id" not in captured["tool_input"]
    assert "_storage_mode" not in captured["tool_input"]
    assert "_user_db_path" not in captured["tool_input"]
    assert captured["tool_input"]["limit"] == 10


def test_dispatcher_replaces_model_supplied_request_context() -> None:
    captured: dict[str, Any] = {}

    class FakeMcp:
        def is_mcp_tool(self, name):
            return True

        def get_server_for_tool(self, name):
            return "fake-server"

        async def call_tool(self, tool_name, tool_input, **kwargs):
            captured["tool_input"] = dict(getattr(tool_input, "prepared_input", tool_input))
            return [SimpleNamespace(text="{}", type="text")], None

    dispatcher = gateway_server.UserScopedDispatcher(
        mcp_client=FakeMcp(),
        run_context=_TEST_RUN_CONTEXT,
        user_paths={
            "_user_id": "safe-user-42",
            "_user_db_path": "/safe/db.sqlite3",
            "_user_role": "invite",
            "_request_id": "req-safe",
            "_session_id": "sess-safe",
            "_storage_mode": "local",
        },
    )

    async def as_the_runner_dispatches() -> None:
        args = {
            "_user_id": "evil-user-42",
            "_user_db_path": "/evil/db.sqlite3",
            "_request_id": "req-evil",
            # A model cannot claim the owner key's role for its session.
            "_user_role": "owner",
            "_session_id": "sess-evil",
            "_storage_mode": "private_runtime",
            "limit": 5,
        }
        prepared = await dispatcher.prepare_tool_call_async("goal_list", args)
        await dispatcher.dispatch_prepared("tool-1", "goal_list", prepared)

    asyncio.run(as_the_runner_dispatches())

    assert captured["tool_input"] == {
        "limit": 5,
        "_user_id": "safe-user-42",
        "_user_db_path": "/safe/db.sqlite3",
        "_request_id": "req-safe",
        "_user_role": "invite",
        "_session_id": "sess-safe",
        "_storage_mode": "local",
    }


def test_dispatcher_transport_failure_is_captured(monkeypatch) -> None:
    seen: dict[str, Any] = {}

    async def fake_prepared(self, tool_call_id, tool_name, prepared_call, **kwargs):
        del self, tool_call_id, tool_name, prepared_call, kwargs
        raise RuntimeError("transport down")

    def fake_capture_error(exc, **kwargs):
        seen["exc"] = exc
        seen["kwargs"] = kwargs
        return "err-1"

    monkeypatch.setattr(gateway_server.ToolDispatcher, "_dispatch_prepared_with_approval", fake_prepared)
    monkeypatch.setattr(gateway_server, "capture_error", fake_capture_error)

    dispatcher = gateway_server.UserScopedDispatcher(
        mcp_client=SimpleNamespace(is_mcp_tool=lambda _name: False),
        run_context=_TEST_RUN_CONTEXT,
        user_paths={"_user_db_path": "/safe/db.sqlite3"},
    )

    with pytest.raises(RuntimeError, match="transport down"):
        asyncio.run(dispatcher.dispatch("tool-1", "goal_list", {"limit": 5}))

    assert seen["kwargs"]["source"] == "gateway"
    assert seen["kwargs"]["endpoint"] == "goal_list"
    assert seen["kwargs"]["db_path"] == "/safe/db.sqlite3"


def test_create_app_sets_request_context_from_forwarded_headers(
    tmp_path: Path,
    monkeypatch,
) -> None:
    def fake_create_gateway_app(_config) -> FastAPI:
        app = FastAPI()

        @app.get("/probe")
        async def probe(request: Request) -> dict[str, str | None]:
            return {
                "request_id": gateway_server.get_request_id(),
                "session_id": gateway_server.get_session_id(),
                "conversation_id": gateway_server._conversation_id_var.get(None),
                "state_request_id": getattr(request.state, "request_id", None),
                "state_session_id": getattr(request.state, "session_id", None),
                "state_conversation_id": getattr(request.state, "conversation_id", None),
            }

        return app

    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    monkeypatch.setattr(gateway_server, "create_gateway_app", fake_create_gateway_app)

    app = gateway_server.create_app(_make_settings(tmp_path))
    with TestClient(app) as client:
        response = client.get(
            "/probe",
            headers={
                "X-Request-ID": "req-42",
                "X-Session-ID": "sess-42",
                "X-Conversation-ID": "conv-42",
            },
        )

    assert response.status_code == 200
    assert response.json() == {
        "request_id": "req-42",
        "session_id": "sess-42",
        "conversation_id": "conv-42",
        "state_request_id": "req-42",
        "state_session_id": "sess-42",
        "state_conversation_id": "conv-42",
    }

def test_create_app_ready_health_reports_model_authority_revision(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(gateway_server, "McpClientManager", FakeMcpClientManager)
    app = gateway_server.create_app(_make_settings(tmp_path))
    with TestClient(app) as client:
        response = client.get("/api/health/ready")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "ok"
    assert payload["package"]["name"] == "ai-agent-gateway"
    assert payload["package"]["version"] == distribution_version("ai-agent-gateway")
    assert payload["model_authority"]["revision"] == gateway_server.INITIAL_MODEL_REGISTRY.revision
    assert payload["model_authority"]["policy_revision"] == gateway_server.INITIAL_MODEL_SELECTION_POLICY.revision


def test_capped_user_downgrade_and_402_block_preserve_exact_session_driver_execution(
    tmp_path: Path,
    monkeypatch,
) -> None:
    settings = _make_settings(tmp_path)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="capped-user",
        template_rules_path=settings.template_rules_path,
    )
    mcp = FakeMcpClientManager()
    registry, selection_policy = gateway_server._build_gateway_model_authority(settings)
    provider = gateway_server.AnthropicProvider()
    build_runtime = gateway_server._make_build_chat_runtime(
        settings,
        mcp,
        model_registry=registry,
        model_selection_policy=selection_policy,
        provider=provider,
    )

    # Pre-bind session.driver to claude-sonnet-4-6 using a library-style credential handle
    # ("finance-cli-service-anthropic") as prepare_session_driver_turn does.
    lib_handle = gateway_server.CredentialHandle(
        handle_id="finance-cli-service-anthropic",
        provider="anthropic",
        principal="service",
        tenant_id=gateway_server._GATEWAY_TENANT_ID,
        actor_id=None,
    )
    lib_resolver = gateway_server.CapabilityExecutionResolver(
        registry=registry,
        selection_policy=selection_policy,
        auth_context=gateway_server.AuthContext(
            run_mode="interactive",
            actor_id="capped-user",
            tenant_id=gateway_server._GATEWAY_TENANT_ID,
            user_provider_handles={},
            service_provider_handles={"anthropic": lib_handle},
            entitled_capabilities=gateway_server.CAPABILITY_IDS,
            entitled_model_keys=frozenset(registry.models.keys()),
            allow_service_for_interactive=True,
        ),
        credential_materializer=lambda h: gateway_server.MaterializedCredential(
            handle=h,
            auth_config={"provider": "anthropic", "billing_mode": "metered", "auth_mode": "api", "api_key": "sk-ant-test"},
        ),
        adapter_resolver=lambda _a: provider,
        trusted_channel="web",
    )
    prebound_execution = lib_resolver.resolve(gateway_server.SESSION_DRIVER_CAPABILITY)
    assert prebound_execution.bind.upstream_model == "claude-sonnet-4-6"
    assert prebound_execution.bind.credential_ref == "finance-cli-service-anthropic"
    # 1. Downgrade to claude-haiku-4-5: must preserve exact prebound_execution object identity
    #    (as required by agent_gateway/server_chat_helpers.py:1638,1678) while updating bind.
    db_path = settings.data_root / "capped-user" / "finance.db"
    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 0,
                   system_limit_usd6 = 1000000
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()

    req_downgrade = SimpleNamespace(
        model=None,
        context={"user_id": "capped-user"},
        capability_execution=prebound_execution,
    )
    runtime_downgrade = asyncio.run(
        build_runtime(
            SimpleNamespace(user_id="capped-user", owner_user_id="capped-user", risk_user_id=1, role="owner", channel="web"),
            req_downgrade,
            "web",
            SimpleNamespace(),
        )
    )
    assert runtime_downgrade.capability_execution is prebound_execution
    assert runtime_downgrade.capability_execution.bind.upstream_model == "claude-haiku-4-5"
    assert runtime_downgrade.capability_execution.bind.credential_ref == "finance-cli-service-anthropic"
    runner_downgrade = runtime_downgrade.build_runner(gateway_server.EventLog(), "sess-downgrade")
    assert runner_downgrade.capability_execution is prebound_execution
    assert runner_downgrade.capability_execution.bind.upstream_model == "claude-haiku-4-5"
    assert runner_downgrade.capability_execution.bind.credential_ref == "finance-cli-service-anthropic"
    runner_downgrade.capability_execution.revalidate()
    # 2. Hard block (lite user out of credits -> 402 payment_required): preserves exact
    #    execution identity and emits 402 on run() without calling provider.
    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 0,
                   system_limit_usd6 = 0
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()
    monkeypatch.setattr(
        gateway_server,
        "_load_user_billing_snapshot",
        lambda _settings, user_id: {
            "id": user_id,
            "tier": "paid",
            "stripe_price_id": "price_lite",
        },
    )
    monkeypatch.setenv("STRIPE_PRICE_LITE", "price_lite")
    prebound_block = gateway_server._resolve_capability_execution_for_turn(
        registry=registry,
        selection_policy=selection_policy,
        provider=provider,
        model_id="claude-sonnet-4-6",
        default_model=settings.model,
        thinking=settings.thinking,
        session_auth={"provider": "anthropic", "billing_mode": "metered", "auth_mode": "api", "api_key": "sk-ant-test"},
        fallback_auth={},
        user_id="capped-user",
        channel="web",
    )
    req_block = SimpleNamespace(
        model=None,
        context={"user_id": "capped-user"},
        capability_execution=prebound_block,
    )
    runtime_block = asyncio.run(
        build_runtime(
            SimpleNamespace(user_id="capped-user", owner_user_id="capped-user", risk_user_id=1, role="owner", channel="web"),
            req_block,
            "web",
            SimpleNamespace(),
        )
    )
    assert runtime_block.capability_execution is prebound_block
    event_log = gateway_server.EventLog()
    runner_block = runtime_block.build_runner(event_log, "sess-block")
    assert runner_block.capability_execution is prebound_block
    appended_events: list[dict[str, Any]] = []
    orig_append = runner_block._append

    def _track_append(evt: dict[str, Any]) -> None:
        appended_events.append(dict(evt))
        orig_append(evt)

    runner_block._append = _track_append
    asyncio.run(runner_block.run([{"role": "user", "content": "hello"}]))
    assert any(
        e.get("type") == "error" and e.get("status_code") == 402 and e.get("code") == "payment_required"
        for e in appended_events
    )
    assert any(e.get("type") == "stream_complete" for e in appended_events)

    # 3. Hard block under FINANCE_GATEWAY_ALLOWED_MODELS="claude-sonnet-4-6":
    #    resolve_request(action="block", effective_model="claude-haiku-4-5") must still
    #    admit the block resolution and emit 402 payment_required instead of CapabilityResolutionError!
    restricted_settings = _make_settings(tmp_path, FINANCE_GATEWAY_ALLOWED_MODELS="claude-sonnet-4-6")
    reg_r, pol_r = gateway_server._build_gateway_model_authority(restricted_settings)
    build_rt_r = gateway_server._make_build_chat_runtime(
        restricted_settings,
        mcp,
        model_registry=reg_r,
        model_selection_policy=pol_r,
        provider=provider,
    )
    rt_block_r = asyncio.run(
        build_rt_r(
            SimpleNamespace(user_id="capped-user", owner_user_id="capped-user", risk_user_id=1, role="owner", channel="web"),
            SimpleNamespace(model=None, context={"user_id": "capped-user"}),
            "web",
            SimpleNamespace(),
        )
    )
    appended_r: list[dict[str, Any]] = []
    runner_block_r = rt_block_r.build_runner(gateway_server.EventLog(), "sess-block-restricted")
    orig_app_r = runner_block_r._append
    runner_block_r._append = lambda evt: (appended_r.append(dict(evt)), orig_app_r(evt))
    asyncio.run(runner_block_r.run([{"role": "user", "content": "hello"}]))
    assert any(
        e.get("type") == "error" and e.get("status_code") == 402 and e.get("code") == "payment_required"
        for e in appended_r
    )

def test_real_agent_runner_enforces_max_turns_max_budget_per_turn_timeout_and_client_timeout(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from agent_gateway.runner_soft_budget import SoftBudgetLadder

    settings = _make_settings(
        tmp_path,
        FINANCE_GATEWAY_MAX_TURNS=2,
        FINANCE_GATEWAY_PER_TURN_TIMEOUT=75,
        FINANCE_GATEWAY_CLIENT_TIMEOUT=17.5,
        FINANCE_GATEWAY_WEB_MAX_BUDGET_USD=0.05,
    )
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="cap-runner-user",
        template_rules_path=settings.template_rules_path,
    )
    mcp = FakeMcpClientManager()
    build_runtime = gateway_server._make_build_chat_runtime(settings, mcp)
    runtime = asyncio.run(
        build_runtime(
            # The operator's OAuth seat serves only the deployment owner (key user 1).
            SimpleNamespace(
                user_id="cap-runner-user", owner_user_id="1", risk_user_id=1, role="owner", channel="web"
            ),
            SimpleNamespace(model=None, context={"user_id": "cap-runner-user"}),
            "web",
            SimpleNamespace(),
        )
    )
    event_log = gateway_server.EventLog()
    runner = runtime.build_runner(event_log, "sess-real-runner")
    assert isinstance(runner, gateway_server.AgentRunner)
    assert not hasattr(runner, "_max_turns_limit")
    assert runner._containment.writer_soft_turn_budget == 2
    assert runner._containment.child_soft_turn_budget == 2
    assert runner._soft_budget_kind == "writer"
    assert runner._per_turn_timeout_limit == 75
    assert runner._max_budget_usd_limit == 0.05
    assert runner._client_timeout_limit == 17.5
    assert runner._auth_config.get("client_timeout") == 17.5
    created_client = runner._provider.create_client(runner._auth_config)
    assert created_client.timeout.read == 17.5
    assert created_client.timeout.connect == 5.0
    appended_events: list[dict[str, Any]] = []
    orig_append = runner._append

    def _track_append(evt: dict[str, Any]) -> None:
        appended_events.append(dict(evt))
        orig_append(evt)

    runner._append = _track_append

    # Verify turn containment delegates to AgentRunner's native SoftBudgetLadder
    # (steer at 2, forced final at 3, abort after grace_turns=2 at 5) instead of a monkey-patched turn-2 abort:
    ladder = SoftBudgetLadder(
        turn_threshold=runner._containment.soft_turn_threshold(runner._soft_budget_kind),
        final_factor=runner._containment.soft_budget_final_factor,
        grace_turns=runner._containment.soft_budget_grace_turns,
    )
    action_t1 = asyncio.run(
        runner._observe_provider_request_boundary(
            ladder,
            turn_count=1,
            continuing_segment=False,
            build_soft_budget_steer_event=lambda *_a: {"type": "soft_budget_steer"},
            build_soft_budget_final_event=lambda *_a: {"type": "soft_budget_final"},
            logger=gateway_server.log,
        )
    )
    assert action_t1 is None
    action_t2 = asyncio.run(
        runner._observe_provider_request_boundary(
            ladder,
            turn_count=2,
            continuing_segment=False,
            build_soft_budget_steer_event=lambda *_a: {"type": "soft_budget_steer"},
            build_soft_budget_final_event=lambda *_a: {"type": "soft_budget_final"},
            logger=gateway_server.log,
        )
    )
    assert action_t2 is not None
    assert action_t2.stage == "steer"
    action_t3 = asyncio.run(
        runner._observe_provider_request_boundary(
            ladder,
            turn_count=3,
            continuing_segment=False,
            build_soft_budget_steer_event=lambda *_a: {"type": "soft_budget_steer"},
            build_soft_budget_final_event=lambda *_a: {"type": "soft_budget_final"},
            logger=gateway_server.log,
        )
    )
    assert action_t3 is not None
    assert action_t3.stage == "final"
    action_t4 = asyncio.run(
        runner._observe_provider_request_boundary(
            ladder,
            turn_count=4,
            continuing_segment=False,
            build_soft_budget_steer_event=lambda *_a: {"type": "soft_budget_steer"},
            build_soft_budget_final_event=lambda *_a: {"type": "soft_budget_final"},
            logger=gateway_server.log,
        )
    )
    assert action_t4 is None
    action_t5 = asyncio.run(
        runner._observe_provider_request_boundary(
            ladder,
            turn_count=5,
            continuing_segment=False,
            build_soft_budget_steer_event=lambda *_a: {"type": "soft_budget_steer"},
            build_soft_budget_final_event=lambda *_a: {"type": "soft_budget_final"},
            logger=gateway_server.log,
        )
    )
    assert action_t5 is not None
    assert action_t5.stage == "abort"

    # Every path has a step ladder by default (`GatewaySettings.max_turns`, 100), onboarding included; no skill
    # declares its own.
    default_root = tmp_path / "default-bounded"
    default_root.mkdir()
    default_settings = _make_settings(default_root)
    gateway_server.provision_user(
        data_root=default_settings.data_root,
        user_id="default-runner-user",
        template_rules_path=default_settings.template_rules_path,
    )
    build_default_runtime = gateway_server._make_build_chat_runtime(default_settings, mcp)
    for context in ({"user_id": "default-runner-user"}, {"user_id": "default-runner-user", "skill": "onboarding"}):
        default_runtime = asyncio.run(
            build_default_runtime(
                SimpleNamespace(
                    user_id="default-runner-user", owner_user_id="1", risk_user_id=1, role="owner", channel="web"
                ),
                SimpleNamespace(model=None, context=context),
                "web",
                SimpleNamespace(),
            )
        )
        default_runner = default_runtime.build_runner(gateway_server.EventLog(), "sess-default-runner")
        assert default_runner._containment.writer_soft_turn_budget == 100
        assert default_runner._soft_budget_kind == "writer"

    # Spend over the ceiling, reported through the runner's own usage callback, stops it at its next safe boundary
    # (`AgentRunner.request_operator_pause`), whether or not the library has a ceiling hook of its own.
    asyncio.run(
        runner._call_on_usage(
            UsageEvent(
                user_id="cap-runner-user",
                session_id="sess-real-runner",
                request_id="req-cap-1",
                parent_turn_id=None,
                timestamp=1.0,
                model="claude-sonnet-4-6",
                provider="anthropic",
                capability_bind=runner.capability_execution.bind.to_json(),
                provider_reported_model="claude-sonnet-4-6",
                input_tokens=10,
                output_tokens=10,
                cache_read_tokens=0,
                cache_creation_tokens=0,
                cost_usd=0.06,
                rate_table_version="v1",
                billing_mode="metered",
                channel="web",
            ),
            usage_state="failed_billable",
        )
    )
    assert runner._operator_pause_requested()

    # Verify per_turn_timeout wrapper (_timed_run) aborts a slow turn with turn_timeout:
    slow_runner = SimpleNamespace(
        _append=lambda evt: appended_events.append(dict(evt)),
    )

    async def _slow_run(*_args, **_kwargs):
        await asyncio.sleep(5.0)
        return "unexpected"

    slow_runner.run = _slow_run
    gateway_server._install_runner_runtime_limits(
        slow_runner,
        per_turn_timeout=0.02,
        max_budget_usd=0.05,
        client_timeout=17.5,
        spend=gateway_server._TurnSpend(None),
    )
    appended_events.clear()
    timeout_res = asyncio.run(slow_runner.run([{"role": "user", "content": "slow"}]))
    assert timeout_res is None
    assert not any(e.get("type") == "error" for e in appended_events)
    assert any(
        e.get("type") == "stream_complete"
        and e.get("terminal_disposition") == "interrupted"
        and e.get("reason") == "step_time_limit"
        for e in appended_events
    )


def test_turn_time_limit_is_per_step_and_never_counts_the_users_card_reading() -> None:
    # bba3a8f4: every teach-a-format turn (register, stage, test, activate, each with a card) hit "Turn timed out
    # after 120s": 45-60 s of the user reading cards plus the steps' own time, cancelling the activation card.
    events: list[dict] = []
    runner = SimpleNamespace(_append=lambda event: events.append(dict(event)))
    event_log = SimpleNamespace(append=lambda event: None)
    activity = gateway_server._TurnActivity()
    activity.watch(event_log)

    async def turn(*_args, **_kwargs):
        for step in range(4):  # four steps of 0.06 s: 0.24 s of work against a 0.1 s limit
            await asyncio.sleep(0.06)
            event_log.append({"type": "tool_call_complete", "tool_call_id": f"step-{step}"})
        event_log.append({"type": "tool_approval_request", "tool_call_id": "card-1"})
        await asyncio.sleep(0.3)  # the user reads the card: three times the limit
        event_log.append({"type": "tool_approval_decided", "tool_call_id": "card-1", "outcome": "approved"})
        await asyncio.sleep(0.04)
        return "done"

    runner.run = turn
    gateway_server._install_runner_runtime_limits(
        runner,
        per_turn_timeout=0.1,
        max_budget_usd=None,
        client_timeout=None,
        spend=gateway_server._TurnSpend(None),
        activity=activity,
    )
    assert asyncio.run(runner.run()) == "done"
    assert events == []

    # One step that runs past the limit (a hung model call or tool) still ends the turn.
    async def hung_step(*_args, **_kwargs):
        await asyncio.sleep(0.3)
        return "late"

    runner.run = hung_step
    gateway_server._install_runner_runtime_limits(
        runner,
        per_turn_timeout=0.1,
        max_budget_usd=None,
        client_timeout=None,
        spend=gateway_server._TurnSpend(None),
        activity=activity,
    )
    assert asyncio.run(runner.run()) is None
    assert events[-1]["reason"] == "step_time_limit"

def test_background_code_execute_keeps_bridge_and_semaphore_until_job_settles(
    tmp_path: Path,
    monkeypatch,
) -> None:
    settings = _make_settings(tmp_path, code_execution_enabled=True)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="bg-exec-user",
        template_rules_path=settings.template_rules_path,
    )
    bridges_started: list[Any] = []

    class TrackingBridge:
        def __init__(self, **kwargs) -> None:
            self.kwargs = kwargs
            self._user_paths = dict(kwargs.get("user_paths") or {})
            self.started = False
            self.stopped = False
            bridges_started.append(self)

        async def start(self) -> None:
            self.started = True

        async def stop(self) -> None:
            self.stopped = True

    monkeypatch.setattr(gateway_server, "FinanceBridgeServer", TrackingBridge)

    async def _run_scenario() -> None:
        finish_bg = asyncio.Event()
        bg_task = asyncio.create_task(finish_bg.wait())

        def fake_build_code_exec(session, *, config=None, job_runner=None):
            work_dir = tmp_path / "bg-work"
            work_dir.mkdir(parents=True, exist_ok=True)

            async def _handler(tool_input, **_kw):
                if tool_input.get("background"):
                    runner_obj: Any = job_runner() if callable(job_runner) else None
                    assert runner_obj is not None
                    runner_obj._task_registry.entries["ce_bg_live"] = SimpleNamespace(
                        asyncio_task=bg_task,
                        state="running",
                    )
                    return {"status": "running", "task_id": "ce_bg_live"}, None
                return {"stdout": "ok"}, None

            return SimpleNamespace(
                handlers={"code_execute": _handler},
                tool_definitions=[{"name": "code_execute", "input_schema": {"type": "object", "properties": {"code": {"type": "string"}, "background": {"type": "boolean"}}}}],
                approval_qualifier=lambda *_a: "docker",
                needs_approval=lambda *_a, **_kw: False,
                ensure_work_dir=lambda: str(work_dir),
            )

        monkeypatch.setattr(gateway_server, "build_code_execution", fake_build_code_exec)
        monkeypatch.setattr(gateway_server, "_REAL_BUILD_CODE_EXECUTION", fake_build_code_exec)
        captured_handlers: dict[str, Any] = {}
        orig_dispatcher_cls = gateway_server.UserScopedDispatcher

        def _capturing_dispatcher(**kwargs):
            captured_handlers.update(kwargs.get("local_tool_handlers") or {})
            return orig_dispatcher_cls(**kwargs)

        monkeypatch.setattr(gateway_server, "UserScopedDispatcher", _capturing_dispatcher)
        build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())
        runtime_session = SimpleNamespace(user_id="bg-exec-user", owner_user_id="bg-exec-user", risk_user_id=1, role="owner", channel="cli")
        runtime = await build_runtime(
            runtime_session,
            SimpleNamespace(model=None, context={"user_id": "bg-exec-user"}),
            "cli",
            SimpleNamespace(),
        )
        runner = runtime.build_runner(gateway_server.EventLog(), "sess-bg-exec")
        runner._task_registry = SimpleNamespace(
            entries={},
            get=lambda tid: runner._task_registry.entries.get(tid),
        )
        runtime.build_dispatcher(
            SimpleNamespace(mcp_client=None, request_approval=None, event_log=gateway_server.EventLog())
        )
        code_exec_handler = captured_handlers["code_execute"]
        initial_sem = gateway_server._CODE_EXEC_SEMAPHORE._value

        res, err = await code_exec_handler({"code": "print(1)", "background": True})
        assert err is None
        assert res["status"] == "running"
        assert len(bridges_started) == 1
        # While background job is still running, bridge must NOT be stopped and semaphore permit stays held!
        assert bridges_started[0].started is True
        assert bridges_started[0].stopped is False
        assert gateway_server._CODE_EXEC_SEMAPHORE._value == initial_sem - 1

        # Concurrent foreground cell on a SECOND turn in the SAME session reuses the live
        # session bridge, updates bridge._user_paths["_request_id"] to Turn 2's request_id,
        # and its completion does NOT stop/unlink the background cell's bridge!
        shared_session = runtime_session
        token_t2 = gateway_server.set_request_id("req-turn-2")
        try:
            runtime_t2 = await build_runtime(
                shared_session,
                SimpleNamespace(model=None, context={"user_id": "bg-exec-user"}),
                "cli",
                SimpleNamespace(),
            )
            runtime_t2.build_dispatcher(
                SimpleNamespace(mcp_client=None, request_approval=None, event_log=gateway_server.EventLog())
            )
            code_exec_handler_t2 = captured_handlers["code_execute"]
            fg_res, fg_err = await code_exec_handler_t2({"code": "print(2)", "background": False})
        finally:
            gateway_server._request_id_var.reset(token_t2)
        assert fg_err is None
        assert fg_res == {"stdout": "ok"}
        assert len(bridges_started) == 1
        assert bridges_started[0]._user_paths.get("_request_id") == "req-turn-2"
        assert bridges_started[0].stopped is False
        assert gateway_server._CODE_EXEC_SEMAPHORE._value == initial_sem - 1
        # Complete the background job and allow the cleanup task to settle.
        finish_bg.set()
        await asyncio.sleep(0.05)
        assert bridges_started[0].stopped is True
        assert gateway_server._CODE_EXEC_SEMAPHORE._value == initial_sem

    asyncio.run(_run_scenario())


def test_code_execute_releases_semaphore_on_work_dir_or_bridge_start_failure(
    tmp_path: Path,
    monkeypatch,
) -> None:
    settings = _make_settings(tmp_path, code_execution_enabled=True)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id="err-exec-user",
        template_rules_path=settings.template_rules_path,
    )

    def fake_build_code_exec(session, *, config=None, job_runner=None):
        def _failing_work_dir() -> str:
            raise OSError("disk full")

        async def _handler(_tool_input, **_kw):
            return {"stdout": "ok"}, None

        return SimpleNamespace(
            handlers={"code_execute": _handler},
            tool_definitions=[{"name": "code_execute", "input_schema": {"type": "object", "properties": {"code": {"type": "string"}}}}],
            approval_qualifier=lambda *_a: "docker",
            needs_approval=lambda *_a, **_kw: False,
            ensure_work_dir=_failing_work_dir,
        )

    monkeypatch.setattr(gateway_server, "build_code_execution", fake_build_code_exec)
    monkeypatch.setattr(gateway_server, "_REAL_BUILD_CODE_EXECUTION", fake_build_code_exec)
    captured_handlers: dict[str, Any] = {}
    orig_dispatcher_cls = gateway_server.UserScopedDispatcher

    def _capturing_dispatcher(**kwargs):
        captured_handlers.update(kwargs.get("local_tool_handlers") or {})
        return orig_dispatcher_cls(**kwargs)

    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", _capturing_dispatcher)
    build_runtime = gateway_server._make_build_chat_runtime(settings, FakeMcpClientManager())
    runtime = asyncio.run(
        build_runtime(
            SimpleNamespace(user_id="err-exec-user", owner_user_id="err-exec-user", risk_user_id=1, role="owner", channel="cli"),
            SimpleNamespace(model=None, context={"user_id": "err-exec-user"}),
            "cli",
            SimpleNamespace(),
        )
    )
    runtime.build_dispatcher(
        SimpleNamespace(mcp_client=None, request_approval=None, event_log=gateway_server.EventLog())
    )
    code_exec_handler = captured_handlers["code_execute"]
    initial_sem = gateway_server._CODE_EXEC_SEMAPHORE._value
    with pytest.raises(OSError, match="disk full"):
        asyncio.run(code_exec_handler({"code": "print(1)"}))
    assert gateway_server._CODE_EXEC_SEMAPHORE._value == initial_sem

    # Also verify semaphore release when FinanceBridgeServer.start() raises OSError:
    work_dir_ok = tmp_path / "ok-work"
    work_dir_ok.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(
        gateway_server,
        "build_code_execution",
        lambda _s, **_kw: SimpleNamespace(
            handlers={"code_execute": lambda *_a, **_k: ({"stdout": "ok"}, None)},
            tool_definitions=[{"name": "code_execute", "input_schema": {"type": "object", "properties": {"code": {"type": "string"}}}}],
            approval_qualifier=lambda *_a: "docker",
            needs_approval=lambda *_a, **_k: False,
            ensure_work_dir=lambda: str(work_dir_ok),
        ),
    )

    class FailingStartBridge:
        def __init__(self, **_kwargs) -> None:
            pass

        async def start(self) -> None:
            raise OSError("bridge socket bind failed")

        async def stop(self) -> None:
            pass

    monkeypatch.setattr(gateway_server, "FinanceBridgeServer", FailingStartBridge)
    runtime_b = asyncio.run(
        build_runtime(
            SimpleNamespace(user_id="err-exec-user", owner_user_id="err-exec-user", risk_user_id=1, role="owner", channel="cli"),
            SimpleNamespace(model=None, context={"user_id": "err-exec-user"}),
            "cli",
            SimpleNamespace(),
        )
    )
    runtime_b.build_dispatcher(
        SimpleNamespace(mcp_client=None, request_approval=None, event_log=gateway_server.EventLog())
    )
    with pytest.raises(OSError, match="bridge socket bind failed"):
        asyncio.run(captured_handlers["code_execute"]({"code": "print(1)"}))
    assert gateway_server._CODE_EXEC_SEMAPHORE._value == initial_sem

def test_allowed_models_restricts_selection_policy_and_rejects_unlisted_models(
    tmp_path: Path,
) -> None:
    from model_authority.binding import CapabilityResolutionError

    settings = _make_settings(tmp_path, FINANCE_GATEWAY_ALLOWED_MODELS="claude-sonnet-4-6")
    registry, selection_policy = gateway_server._build_gateway_model_authority(settings)
    driver_policy = selection_policy.capabilities[gateway_server.SESSION_DRIVER_CAPABILITY]
    assert driver_policy.allowed_model_keys == frozenset({"anthropic.claude-sonnet-4-6"})

    build_runtime = gateway_server._make_build_chat_runtime(
        settings,
        FakeMcpClientManager(),
        model_registry=registry,
        model_selection_policy=selection_policy,
    )
    with pytest.raises(CapabilityResolutionError) as exc_info:
        asyncio.run(
            build_runtime(
                SimpleNamespace(user_id="cli-user", owner_user_id="cli-user", risk_user_id=1, role="owner", channel="cli"),
                SimpleNamespace(model="claude-opus-5-5", context={"user_id": "cli-user"}),
                "cli",
                SimpleNamespace(),
            )
        )
    assert exc_info.value.code == "capability_model_not_allowed"

    # Default web turn when FINANCE_GATEWAY_ALLOWED_MODELS="claude-haiku-4-5" and
    # settings.model="claude-sonnet-4-6" must resolve to claude-haiku-4-5 and NOT bypass the restriction:
    settings_haiku = _make_settings(tmp_path, FINANCE_GATEWAY_ALLOWED_MODELS="claude-haiku-4-5")
    gateway_server.provision_user(
        data_root=settings_haiku.data_root,
        user_id="web-allowed-user",
        template_rules_path=settings_haiku.template_rules_path,
    )
    reg_h, pol_h = gateway_server._build_gateway_model_authority(settings_haiku)
    build_rt_h = gateway_server._make_build_chat_runtime(
        settings_haiku,
        FakeMcpClientManager(),
        model_registry=reg_h,
        model_selection_policy=pol_h,
    )
    rt_web_h = asyncio.run(
        build_rt_h(
            SimpleNamespace(user_id="web-allowed-user", owner_user_id="web-allowed-user", risk_user_id=1, role="owner", channel="web"),
            SimpleNamespace(model=None, context={"user_id": "web-allowed-user"}),
            "web",
            SimpleNamespace(),
        )
    )
    assert rt_web_h.capability_execution.bind.upstream_model == "claude-haiku-4-5"



# --- progressive tool loading (web, full egress) -------------------------------------------

_PROGRESSIVE_SCHEMA = {"type": "object", "properties": {"query": {"type": "string"}}}


class _ProgressiveCatalogMcp(FakeMcpClientManager):
    """A catalog with core tools, deferrable tools, and policy-excluded tools."""

    names = (
        "goal_list",
        "txn_list",
        "budget_status",
        "biz_pl",
        "rules_add_keyword",
        "subs_detect",
        "advisory_target_allocation",
        "db_backup",
        "ingest_csv",
        "ingest_statement",
    )

    def get_tool_definitions(self) -> list[dict[str, Any]]:
        return [
            {"name": name, "description": f"{name.replace('_', ' ')} tool", "input_schema": dict(_PROGRESSIVE_SCHEMA)}
            for name in self.names
        ]

    def is_mcp_tool(self, name: str) -> bool:
        return name in self.names

    def get_server_for_tool(self, name: str) -> str | None:
        return "finance-cli" if name in self.names else None


def _progressive_runtime(
    tmp_path: Path,
    session: Any,
    *,
    channel: str = "web",
    user_id: str = "prog-user",
    messages: list[dict[str, Any]] | None = None,
    context: dict[str, Any] | None = None,
):
    tmp_path.mkdir(parents=True, exist_ok=True)
    settings = _make_settings(tmp_path)
    gateway_server.provision_user(
        data_root=settings.data_root,
        user_id=user_id,
        template_rules_path=settings.template_rules_path,
    )
    build_runtime = gateway_server._make_build_chat_runtime(settings, _ProgressiveCatalogMcp())
    return asyncio.run(
        build_runtime(
            session,
            SimpleNamespace(
                model=None,
                context={"user_id": user_id, **(context or {})},
                messages=messages or [{"role": "user", "content": "hello"}],
            ),
            channel,
            SimpleNamespace(),
        )
    )


def _gateway_session(user_id: str = "prog-user") -> Any:
    return gateway_server.GatewaySession(
        session_id="sess-progressive",
        api_key_hash="hash",
        created_at=0,
        expires_at=2**31,
        user_id=user_id,
        owner_user_id=user_id,
        risk_user_id=1,
        role="owner",
    )


def _scripted_stream(scripts: list[list[Any]], captured: list[dict[str, Any]]):
    from hank_model_transport.providers.base import StreamEvent

    async def _stream(_client: Any, params: dict[str, Any]):
        captured.append(json.loads(json.dumps(params, default=str)))
        for event in scripts.pop(0):
            yield event

    def tool_call(tool_id: str, name: str, tool_input: dict[str, Any]) -> list[Any]:
        block = {"type": "tool_use", "id": tool_id, "name": name, "input": tool_input}
        return [
            StreamEvent(type="message_start", input_tokens=10),
            StreamEvent(type="tool_use_start", tool_id=tool_id, tool_name=name, raw_block=dict(block)),
            StreamEvent(
                type="tool_use_end",
                tool_id=tool_id,
                tool_name=name,
                tool_input_json=json.dumps(tool_input),
                tool_input=tool_input,
                raw_block=block,
            ),
            StreamEvent(type="message_end", stop_reason="tool_use"),
        ]

    def text(reply: str) -> list[Any]:
        return [
            StreamEvent(type="message_start", input_tokens=10),
            StreamEvent(type="text_delta", text=reply),
            StreamEvent(type="text_end", text=reply, raw_block={"type": "text", "text": reply}),
            StreamEvent(type="message_end", stop_reason="end_turn"),
        ]

    return _stream, tool_call, text


def _run_scripted_turn(runtime: Any, monkeypatch, messages: list[dict[str, Any]], scripts, captured):
    event_log = gateway_server.EventLog()
    runner = runtime.build_runner(event_log, "sess-progressive")
    stream, _tool_call, _text = _scripted_stream(scripts, captured)
    monkeypatch.setattr(runner._provider, "stream", stream)
    monkeypatch.setattr(runner._provider, "create_client", lambda *_a, **_k: object())
    events: list[dict[str, Any]] = []
    original_append = runner._append
    runner._append = lambda evt: (events.append(dict(evt)), original_append(evt))
    asyncio.run(runner.run(messages))
    return events


def _tool_names(params: dict[str, Any]) -> list[str]:
    return [tool["name"] for tool in params["tools"]]


def _deferred(params: dict[str, Any]) -> set[str]:
    return {tool["name"] for tool in params["tools"] if tool.get("defer_loading")}


def _references(params: dict[str, Any]) -> list[str]:
    return [
        ref["tool_name"]
        for message in params["messages"]
        if message.get("role") == "user" and isinstance(message.get("content"), list)
        for block in message["content"]
        if isinstance(block, dict) and block.get("type") == "tool_result" and isinstance(block.get("content"), list)
        for ref in block["content"]
        if isinstance(ref, dict) and ref.get("type") == "tool_reference"
    ]


_CORE_FIXTURE_PLAIN = {"goal_list", "txn_list", "budget_status", "run_agent", "search_tools"}


def _plain(params: dict[str, Any]) -> list[dict[str, Any]]:
    return [tool for tool in params["tools"] if not tool.get("defer_loading")]


def _web_turn(tmp_path: Path, monkeypatch, session: Any, messages: list[dict[str, Any]], scripts):
    """One web turn as finance-web sends it: text-only history plus the new user message."""
    captured: list[dict[str, Any]] = []
    runtime = _progressive_runtime(tmp_path, session, messages=messages)
    events = _run_scripted_turn(runtime, monkeypatch, messages, scripts, captured)
    return captured, events


def _load_rules_tool_turn(tmp_path: Path, monkeypatch, session: Any, user_1: dict[str, Any]):
    _stream, tool_call, text = _scripted_stream([], [])
    scripts = [
        tool_call("toolu_search", "search_tools", {"names": ["rules_add_keyword", "advisory_target_allocation"]}),
        text("Loaded."),
    ]
    return _web_turn(tmp_path, monkeypatch, session, [user_1], scripts)


def test_web_progressive_tools_load_in_turn_and_stay_plain_after_anchor_on_text_history(
    tmp_path: Path,
    monkeypatch,
) -> None:
    session = _gateway_session()
    _stream, _tool_call, text = _scripted_stream([], [])
    token = set_conversation_id("conv-progressive")
    try:
        user_1 = {"role": "user", "content": "add a keyword rule"}
        (request_1, request_2), events = _load_rules_tool_turn(tmp_path, monkeypatch, session, user_1)

        # Request 1: core anchor + local tools plain, one deferred framing tool, nothing else.
        plain_1 = _plain(request_1)
        assert {tool["name"] for tool in plain_1} == _CORE_FIXTURE_PLAIN
        assert len(request_1["tools"]) <= 48
        assert len(_deferred(request_1)) == 1
        assert _deferred(request_1) <= {"biz_pl", "rules_add_keyword", "subs_detect"}

        # Same turn, after search_tools: the anchor is byte-identical, the loaded tool is deferred
        # and referenced, and the policy-excluded name was neither loaded nor sent.
        assert request_2["tools"][: len(plain_1)] == plain_1
        assert "rules_add_keyword" in _deferred(request_2)
        assert _references(request_2) == ["rules_add_keyword"]
        assert "advisory_target_allocation" not in _tool_names(request_2)
        search_complete = next(
            evt for evt in events
            if evt.get("type") == "tool_call_complete" and evt.get("tool_name") == "search_tools"
        )
        assert json.loads(search_complete["final_tool_result_blocks"][0]["content"])["loaded"] == [
            "rules_add_keyword"
        ]

        # Later turns carry text-only history (finance-web chat_router): the loaded tool stays
        # advertised plain right after the byte-identical anchor, and the tool block is then stable.
        history_2 = [user_1, {"role": "assistant", "content": "Loaded."}, {"role": "user", "content": "now add it"}]
        (request_3,), _ = _web_turn(tmp_path, monkeypatch, session, history_2, [text("Done.")])
        assert request_3["tools"][: len(plain_1)] == plain_1
        assert "rules_add_keyword" in {tool["name"] for tool in _plain(request_3)} - _CORE_FIXTURE_PLAIN
        assert _references(request_3) == []
        assert "advisory_target_allocation" not in _tool_names(request_3)

        history_3 = [*history_2, {"role": "assistant", "content": "Done."}, {"role": "user", "content": "thanks"}]
        (request_4,), _ = _web_turn(tmp_path, monkeypatch, session, history_3, [text("Sure.")])
        assert request_4["tools"] == request_3["tools"]
    finally:
        _conversation_id_var.reset(token)


def test_web_progressive_history_without_assistant_turn_reanchors_core_only(
    tmp_path: Path,
    monkeypatch,
) -> None:
    session = _gateway_session()
    _stream, _tool_call, text = _scripted_stream([], [])
    token = set_conversation_id("conv-restart")
    try:
        (request_1, _request_2), _ = _load_rules_tool_turn(
            tmp_path, monkeypatch, session, {"role": "user", "content": "add a keyword rule"}
        )
        # The same conversation restarts from a history with no assistant turn (reset/new thread):
        # the runner re-anchors, and the new anchor is the core set, not core plus earlier loads.
        (restart_1,), _ = _web_turn(
            tmp_path, monkeypatch, session, [{"role": "user", "content": "start over"}], [text("Hi.")]
        )
    finally:
        _conversation_id_var.reset(token)

    assert {tool["name"] for tool in _plain(restart_1)} == _CORE_FIXTURE_PLAIN
    assert _plain(restart_1) == _plain(request_1)
    assert "rules_add_keyword" not in _tool_names(restart_1)


def test_web_progressive_loaded_tools_are_isolated_per_conversation_and_session(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    continuing = [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "hello"},
        {"role": "user", "content": "more"},
    ]

    def advertised(session: Any, conv: str, messages: list[dict[str, Any]]) -> tuple[set[str], Any]:
        token = set_conversation_id(conv)
        try:
            runtime = _progressive_runtime(tmp_path, session, messages=messages)
            runtime.build_dispatcher(SimpleNamespace(mcp_client=None, request_approval=None, event_log=None))
            return {tool["name"] for tool in runtime.get_tool_definitions()}, captured["local_tool_handlers"]
        finally:
            _conversation_id_var.reset(token)

    session_1 = _make_session(user_id="prog-user", channel="web")
    session_2 = _make_session(user_id="prog-user", channel="web", session_id="sess-other")

    names, handlers = advertised(session_1, "conv-a", [{"role": "user", "content": "add a rule"}])
    assert "rules_add_keyword" not in names
    result, error = asyncio.run(handlers["search_tools"]({"names": ["rules_add_keyword"]}))
    assert error is None and result["loaded"] == ["rules_add_keyword"]

    assert "rules_add_keyword" in advertised(session_1, "conv-a", continuing)[0]
    assert "rules_add_keyword" not in advertised(session_1, "conv-b", continuing)[0]
    assert "rules_add_keyword" not in advertised(session_2, "conv-a", continuing)[0]
    # Another conversation starting over clears only its own loaded set.
    advertised(session_1, "conv-b", [{"role": "user", "content": "new thread"}])
    assert "rules_add_keyword" in advertised(session_1, "conv-a", continuing)[0]


def test_web_progressive_request_core_covers_tools_named_by_the_attachment_prompt(
    tmp_path: Path,
) -> None:
    session = _make_session(user_id="prog-user", channel="web")
    token = set_conversation_id("conv-upload")
    try:
        plain = _progressive_runtime(tmp_path / "plain", session)
        upload = _progressive_runtime(
            tmp_path / "upload",
            session,
            context={"upload_path": "/uploads/statement.csv", "upload_file_type": "csv"},
        )
    finally:
        _conversation_id_var.reset(token)

    plain_names = {tool["name"] for tool in plain.get_tool_definitions()}
    upload_names = {tool["name"] for tool in upload.get_tool_definitions()}
    assert plain_names.isdisjoint({"ingest_csv", "ingest_statement"})
    assert upload_names == plain_names | {"ingest_csv", "ingest_statement"}
    assert "search_tools" in str(plain.system_prompt)


def test_search_tools_never_loads_policy_excluded_tools(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    session = _make_session(user_id="prog-user", channel="web")
    token = set_conversation_id("conv-excluded")
    try:
        runtime = _progressive_runtime(tmp_path, session)
        runtime.build_dispatcher(SimpleNamespace(mcp_client=None, request_approval=None, event_log=None))
        search = captured["local_tool_handlers"]["search_tools"]
        result, error = asyncio.run(search({"names": ["advisory_target_allocation", "db_backup"], "query": "backup allocation"}))
    finally:
        _conversation_id_var.reset(token)

    assert error is None
    assert result["loaded"] == [] and result["_load_local_tools"] == []
    advertised = {tool["name"] for tool in runtime.get_tool_definitions()}
    assert advertised.isdisjoint({"advisory_target_allocation", "db_backup"})
    assert {"advisory_target_allocation", "db_backup"} <= runtime.excluded_tools


def test_progressive_tools_apply_only_to_web(tmp_path: Path, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    class FakeDispatcher:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gateway_server, "UserScopedDispatcher", FakeDispatcher)
    full_catalog = {tool["name"] for tool in _ProgressiveCatalogMcp().get_tool_definitions()}

    telegram = _progressive_runtime(tmp_path / "tg", _make_session(user_id="prog-user"), channel="telegram")
    telegram_names = {tool["name"] for tool in telegram.get_tool_definitions()}
    assert full_catalog <= telegram_names
    assert "search_tools" not in telegram_names

    web = _progressive_runtime(tmp_path / "web", _make_session(user_id="prog-user", channel="web"))
    web.build_dispatcher(SimpleNamespace(mcp_client=None, request_approval=None, event_log=None))
    assert "search_tools" in captured["local_tool_handlers"]
    assert {tool["name"] for tool in web.get_tool_definitions()} == {
        "goal_list", "txn_list", "budget_status", "run_agent", "search_tools",
    }
