"""An import's approval card is its own preview, and approving it commits exactly that preview."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

from finance_cli.gateway.server import UserScopedDispatcher, _DISPATCHING_CALL, _dispatching_card

_CARD = {"saves_to": "Northwind Bank 4401 (checking), a new account", "new_transactions": 3, "rows_to_save": ["Jan 5, 2025 · A · +$1.00"]}


class _StubMcp:
    def __init__(self, data: dict[str, Any]) -> None:
        self.data = data
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def call_tool(self, name: str, tool_input: dict[str, Any]) -> tuple[Any, Any]:
        self.calls.append((name, dict(tool_input)))
        return {"data": self.data, "summary": {}}, None


def _bind(data: dict[str, Any], tool_input: dict[str, Any]) -> tuple[Any, _StubMcp, dict[str, Any]]:
    stub = _StubMcp(data)
    dispatcher = SimpleNamespace(_mcp=stub)
    token = _DISPATCHING_CALL.set({"tool_call_id": "c1", "approval": None})
    try:
        outcome = asyncio.run(UserScopedDispatcher._bind_to_preview(dispatcher, "ingest_statement", tool_input))
        card = _dispatching_card()
    finally:
        _DISPATCHING_CALL.reset(token)
    return outcome, stub, card


def test_a_commit_previews_first_and_binds_the_card_to_the_preview_plan() -> None:
    tool_input = {"file": "/u/a.pdf", "commit": True}
    outcome, stub, card = _bind({"saved": False, "plan_hash": "sha256:abc", "approval_card": _CARD}, tool_input)

    assert outcome is None
    assert stub.calls == [("ingest_statement", {"file": "/u/a.pdf", "commit": False})]
    assert tool_input["expect_plan"] == "sha256:abc"
    assert card == _CARD


def test_a_preview_with_nothing_to_approve_is_the_result_and_shows_no_card() -> None:
    preview = {"saved": False, "would_insert": 0, "already_imported": True}
    tool_input = {"file": "/u/a.pdf", "commit": True}
    outcome, _stub, card = _bind(preview, tool_input)

    assert outcome == ({"data": preview, "summary": {}}, None)
    assert "expect_plan" not in tool_input
    assert card == {}


def test_a_preview_call_is_not_previewed_twice() -> None:
    outcome, stub, _card = _bind({"approval_card": _CARD}, {"file": "/u/a.pdf", "commit": False})

    assert outcome is None
    assert stub.calls == []

