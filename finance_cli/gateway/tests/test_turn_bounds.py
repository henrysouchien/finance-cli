"""Every chat path's turn stops at its bound: the spend ceiling (web chat, onboarding, the tax-prep skill) and the step
bound (all four, Telegram included), with what it did kept and the reply saying why it stopped.

The model is scripted (`AgentRunner._stream_turn`): it asks for one finance tool on every call, so only a bound ends
the turn. The ceiling is enforced whether or not the installed ai-agent-gateway has a hook of its own: the test
removes any `set_spend_ceiling_usd` first."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

os.environ["FINANCE_CLI_DISABLE_DOTENV"] = "1"
os.environ["FINANCE_CLI_REQUIRE_DB_ENCRYPTION"] = "off"
os.environ.pop("DATABASE_URL", None)

from agent_gateway.event_log import EventLog
from agent_gateway.runner_state import StreamTurnResult

from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.config import GatewaySettings
from finance_cli.user_provisioning import provision_user

_PATHS = {
    "web": ("web", None),
    "onboarding": ("web", "onboarding"),
    "tax_prep_assist": ("web", "tax_prep_assist"),
    "telegram": ("telegram", None),
}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "off")
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr("finance_cli.db_keys.get_user_db_key", lambda _u, **_kw: b"\x00" * 32)
    monkeypatch.setattr("finance_cli.db_keys.provision_user_db_key", lambda _u, **_kw: None)
    monkeypatch.setattr("finance_cli.user_provisioning.provision_user_db_key", lambda _u, **_kw: None)
    monkeypatch.delattr(gateway_server.AgentRunner, "set_spend_ceiling_usd", raising=False)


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
        "FINANCE_GATEWAY_DATA_ROOT": data_root,
        "FINANCE_GATEWAY_RULES_TEMPLATE": template_rules,
        "DATABASE_URL": "",
        "FINANCE_GATEWAY_THINKING": False,
        "FINANCE_GATEWAY_CODE_EXECUTION": False,
    }
    defaults.update(overrides)
    return GatewaySettings(**defaults)


def _script_model(monkeypatch: pytest.MonkeyPatch, *, priced_from: int, tool_calls: int = 10**6) -> list[int]:
    """Each model call writes `step N.`; the first `tool_calls` calls ask for `goal_list`, later ones end the reply;
    calls from `priced_from` on report tokens."""
    calls: list[int] = []

    async def stream_turn(self: Any, *, client: Any, usage_totals: dict[str, Any], **_kw: Any):
        calls.append(len(calls) + 1)
        n = len(calls)
        if n >= priced_from:
            usage_totals["input_tokens"] = int(usage_totals.get("input_tokens", 0) or 0) + 1000
            usage_totals["output_tokens"] = int(usage_totals.get("output_tokens", 0) or 0) + 100
            usage_totals["capability_bind"] = self.capability_execution.bind.to_json()
            usage_totals["provider_reported_model"] = self.capability_execution.bind.upstream_model
        text = f"step {n}. "
        self._append({"type": "text_delta", "text": text})
        if n > tool_calls:
            return client, StreamTurnResult(
                full_text=text, stop_reason="end_turn", content_blocks=[{"type": "text", "text": text}]
            )
        tool_id = f"toolu_{n}"
        return client, StreamTurnResult(
            full_text=text,
            tool_uses=[(tool_id, "goal_list", {})],
            stop_reason="tool_use",
            content_blocks=[
                {"type": "text", "text": text},
                {"type": "tool_use", "id": tool_id, "name": "goal_list", "input": {}},
            ],
        )

    monkeypatch.setattr(gateway_server.AgentRunner, "_stream_turn", stream_turn)
    return calls


def _run_turn(settings: GatewaySettings, path: str) -> list[dict[str, Any]]:
    channel, skill = _PATHS[path]
    provision_user(data_root=settings.data_root, user_id="bounds-user", template_rules_path=settings.template_rules_path)
    build = gateway_server._make_build_chat_runtime(settings, gateway_server._LazyInProcessMcpManager(settings))
    context = {"user_id": "bounds-user", **({"skill": skill} if skill else {})}
    session = SimpleNamespace(
        user_id="bounds-user",
        owner_user_id="1",
        risk_user_id=1,
        role="owner",
        channel=channel,
        session_id="sess-bounds",
        result_queue=asyncio.Queue(),
        auth_config=None,
    )

    async def turn() -> EventLog:
        runtime = await build(session, SimpleNamespace(model=None, context=context), channel, SimpleNamespace())
        log = EventLog()
        runner = runtime.build_runner(log, "sess-bounds")
        await asyncio.wait_for(runner.run([{"role": "user", "content": "check my goals"}]), 60)
        return log

    return [getattr(entry, "event", entry) for entry in asyncio.run(turn()).entries]


def _reply(events: list[dict[str, Any]]) -> str:
    return "".join(str(e.get("text") or "") for e in events if e.get("type") == "text_delta")


def _terminal(events: list[dict[str, Any]]) -> dict[str, Any]:
    return [e for e in events if e.get("type") == "stream_complete"][-1]


@pytest.mark.parametrize("path", ["web", "onboarding", "tax_prep_assist"])
def test_spend_ceiling_stops_the_turn_and_keeps_what_it_did(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    # The first model call costs nothing and its tool runs; the second crosses the ceiling, and its tools never run.
    calls = _script_model(monkeypatch, priced_from=2)
    settings = _make_settings(
        tmp_path,
        FINANCE_GATEWAY_WEB_MAX_BUDGET_USD=1e-6,
        FINANCE_GATEWAY_ONBOARDING_MAX_BUDGET_USD=1e-6,
    )

    events = _run_turn(settings, path)

    assert len(calls) == 2
    assert [e.get("tool_call_id") for e in events if e.get("type") == "tool_call_complete"] == ["toolu_1"]
    assert {k: _terminal(events).get(k) for k in ("terminal_disposition", "reason")} == {
        "terminal_disposition": "interrupted",
        "reason": "operator_pause",
    }
    assert _reply(events) == (
        "step 1. step 2. \n\nI stopped here because this message reached its spending limit (under $0.01). "
        "What I did so far is kept; send another message to continue."
    )


@pytest.mark.parametrize("path", sorted(_PATHS))
def test_step_bound_stops_the_turn_on_every_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    # A ladder of 2: steer at request 2, the forced final at 3, the end two requests later.
    calls = _script_model(monkeypatch, priced_from=10**6)
    settings = _make_settings(tmp_path, FINANCE_GATEWAY_MAX_TURNS=2)

    events = _run_turn(settings, path)

    assert len(calls) == 5
    assert sum(e.get("type") == "tool_call_complete" for e in events) == 5
    assert _terminal(events).get("reason") == "soft_budget_abort"
    assert _reply(events).endswith(
        "\n\nI stopped here because this message reached its step limit. "
        "What I did so far is kept; send another message to continue."
    )


def test_a_turn_told_to_wrap_up_says_it_reached_its_step_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The steer before request 2 (a ladder of 1) makes the model finish its reply instead of asking for more.
    calls = _script_model(monkeypatch, priced_from=10**6, tool_calls=1)

    events = _run_turn(_make_settings(tmp_path, FINANCE_GATEWAY_MAX_TURNS=1), "web")

    assert len(calls) == 2
    assert _terminal(events).get("terminal_disposition") == "completed"
    assert _reply(events) == (
        "step 1. step 2. \n\nI stopped here because this message reached its step limit. "
        "What I did so far is kept; send another message to continue."
    )


def test_an_ordinary_turn_under_the_default_bounds_is_not_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _script_model(monkeypatch, priced_from=1, tool_calls=0)

    events = _run_turn(_make_settings(tmp_path), "web")

    assert len(calls) == 1
    assert _terminal(events).get("terminal_disposition") == "completed"
    assert _reply(events) == "step 1. "
