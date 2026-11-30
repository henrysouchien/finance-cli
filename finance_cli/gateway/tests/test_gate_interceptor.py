"""H6: fail-closed ``send_handoff`` / ``mark_ready`` / ``tax_handoff`` gate interceptor (fixture only)."""

from __future__ import annotations

import asyncio
import sys
from typing import Any

import pytest
from agent_gateway.tool_dispatcher import InterceptContext

from finance_cli.gateway.interceptors import make_tax_review_gate_interceptor

GO = {
    "status": "go",
    "can_hand_off": True,
    "reviewed_snapshot_matches": True,
    "open_items": [],
    "blockers": [],
}


def _ctx(tool_name: str, tool_input: Any = None) -> InterceptContext:
    return InterceptContext(
        tool_call_id="call-1",
        tool_name=tool_name,
        tool_input={} if tool_input is None else tool_input,
        session_id="sess-1",
    )


def _run(interceptor: Any, ctx: InterceptContext):
    return asyncio.run(interceptor(ctx))


def _status_fn(status: Any, seen: list[int] | None = None):
    def _fn(year: int) -> Any:
        if seen is not None:
            seen.append(year)
        if isinstance(status, Exception):
            raise status
        return status

    return _fn


@pytest.mark.parametrize("tool", ["tax_handoff", "send_handoff", "mark_ready"])
def test_allows_when_gate_passed_and_snapshot_matches(tool: str) -> None:
    seen: list[int] = []
    decision = _run(make_tax_review_gate_interceptor(_status_fn(GO, seen)), _ctx(tool, {"year": 2024}))
    assert decision.action == "allow"
    assert seen == [2024]


def test_default_year_used_when_input_has_none() -> None:
    seen: list[int] = []
    interceptor = make_tax_review_gate_interceptor(_status_fn(GO, seen), default_year=2031)
    assert _run(interceptor, _ctx("send_handoff")).action == "allow"
    assert seen == [2031]


@pytest.mark.parametrize("tool", ["tax_handoff", "send_handoff", "mark_ready"])
def test_denies_with_open_blocker_item_ids_and_next_command(tool: str) -> None:
    status = {
        "status": "open",
        "can_hand_off": False,
        "reviewed_snapshot_matches": True,
        "open_items": [{"id": "item-adv-1", "source": "advisor"}, "item-q-2"],
        "blockers": [{"id": "item-adv-1"}, {"item_id": "item-user-3"}],
    }
    decision = _run(make_tax_review_gate_interceptor(_status_fn(status), default_year=2025), _ctx(tool))
    assert decision.action == "deny"
    assert decision.code == "gate_blocked"
    for item_id in ("item-adv-1", "item-q-2", "item-user-3"):
        assert item_id in decision.message
    assert decision.message.count("item-adv-1") == 1
    assert "finance_cli tax gate --year 2025" in decision.message


def test_denies_when_snapshot_not_matching_even_if_can_hand_off() -> None:
    status = {**GO, "reviewed_snapshot_matches": False}
    decision = _run(make_tax_review_gate_interceptor(_status_fn(status)), _ctx("tax_handoff", {"year": 2025}))
    assert decision.action == "deny" and decision.code == "gate_blocked"
    assert "snapshot" in decision.message


@pytest.mark.parametrize(
    "status",
    [
        {},
        {"can_hand_off": True},
        {"reviewed_snapshot_matches": True},
        {"can_hand_off": "true", "reviewed_snapshot_matches": True},
        {"can_hand_off": 1, "reviewed_snapshot_matches": 1},
        {"can_hand_off": None, "reviewed_snapshot_matches": True},
        {"status": "unknown"},
        None,
        "go",
        [],
    ],
)
def test_unknown_or_partial_gate_state_fails_closed(status: Any) -> None:
    decision = _run(make_tax_review_gate_interceptor(_status_fn(status)), _ctx("mark_ready"))
    assert decision.action == "deny" and decision.code == "gate_blocked"


def test_lookup_exception_fails_closed() -> None:
    decision = _run(
        make_tax_review_gate_interceptor(_status_fn(RuntimeError("db down")), default_year=2025),
        _ctx("send_handoff"),
    )
    assert decision.action == "deny" and decision.code == "gate_blocked"
    assert "lookup failed" in decision.message
    assert "finance_cli tax gate --year 2025" in decision.message


def test_preview_calls_with_commit_false_or_dry_run_pass_without_blocking() -> None:
    status = {"can_hand_off": False, "reviewed_snapshot_matches": False}
    interceptor = make_tax_review_gate_interceptor(_status_fn(status))
    assert _run(interceptor, _ctx("tax_handoff", {"year": 2025, "commit": False})).action == "allow"
    assert _run(interceptor, _ctx("tax_handoff", {"year": 2025, "dry_run": True})).action == "allow"
    assert _run(interceptor, _ctx("tax_handoff", {"year": 2025, "commit": True})).action == "deny"

def test_async_lookup_supported_and_async_error_fails_closed() -> None:
    async def ok(_year: int) -> dict[str, Any]:
        return GO

    async def boom(_year: int) -> dict[str, Any]:
        raise RuntimeError("boom")

    assert _run(make_tax_review_gate_interceptor(ok), _ctx("tax_handoff")).action == "allow"
    assert _run(make_tax_review_gate_interceptor(boom), _ctx("tax_handoff")).action == "deny"


@pytest.mark.parametrize("action", ["send_handoff", "mark_ready"])
def test_intercepts_any_tool_carrying_gated_action(action: str) -> None:
    status = {"can_hand_off": False, "reviewed_snapshot_matches": True}
    interceptor = make_tax_review_gate_interceptor(_status_fn(status))
    assert _run(interceptor, _ctx("tax_workflow", {"action": action, "year": 2025})).action == "deny"
    assert _run(interceptor, _ctx("tax_workflow", {"action": action.upper()})).action == "deny"


def test_unrelated_tools_pass_without_gate_lookup() -> None:
    seen: list[int] = []
    interceptor = make_tax_review_gate_interceptor(_status_fn(RuntimeError("never"), seen))
    for ctx in (
        _ctx("txn_list"),
        _ctx("tax_review_gate_status", {"year": 2025}),
        _ctx("tax_workflow", {"action": "review"}),
        _ctx("txn_list", None),
    ):
        assert _run(interceptor, ctx).action == "allow"
    assert seen == []


@pytest.mark.parametrize("bad_year", ["abc", True, 2025.5 * 1j])
def test_invalid_year_fails_closed_without_lookup(bad_year: Any) -> None:
    seen: list[int] = []
    interceptor = make_tax_review_gate_interceptor(_status_fn(GO, seen))
    decision = _run(interceptor, _ctx("send_handoff", {"year": bad_year}))
    assert decision.action == "deny" and decision.code == "gate_blocked"
    assert seen == []


def test_string_year_is_coerced() -> None:
    seen: list[int] = []
    assert _run(make_tax_review_gate_interceptor(_status_fn(GO, seen)), _ctx("send_handoff", {"year": "2024"})).action == "allow"
    assert seen == [2024]


def test_default_lookup_without_tax_review_module_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "finance_cli.tax_review", None)  # forces ImportError
    decision = _run(make_tax_review_gate_interceptor(), _ctx("send_handoff"))
    assert decision.action == "deny" and decision.code == "gate_blocked"


def test_interceptor_is_marked_critical() -> None:
    assert make_tax_review_gate_interceptor(_status_fn(GO)).__intercept_critical__ is True
