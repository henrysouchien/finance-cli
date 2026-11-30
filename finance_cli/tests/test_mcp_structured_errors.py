from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from fastmcp import Client

from finance_cli.db import initialize_database
from finance_cli.user_context import UserContext, reset_user_context, set_user_context


@pytest.fixture()
def mcp_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)

    import finance_cli.mcp_server as mcp_server

    token = set_user_context(UserContext.from_paths(db_path=db_path))
    try:
        yield mcp_server
    finally:
        reset_user_context(token)


def test_mcp_tool_exception_returns_structured_envelope(mcp_module) -> None:
    response = mcp_module.interventions_get(surface="invalid")

    assert response["status"] == "error"
    assert response["error_class"] == "ValueError"
    assert "Unknown surface" in response["message"]
    assert response["error"] == response["message"]
    assert response["names_correction"]["tool"] == "interventions_get"
    assert {"name": "interventions_get", "args": {"surface": "agent_prompt"}} in response[
        "suggested_tool_calls"
    ]


def test_mcp_returned_error_dict_is_normalized(mcp_module, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mcp_module, "_call", lambda *args, **kwargs: {"status": "error", "error": "bad account"})

    response = mcp_module.account_list()

    assert response["status"] == "error"
    assert response["error_class"] == "ToolReturnedError"
    assert response["message"] == "bad account"
    assert response["names_correction"]["tool"] == "account_list"
    assert {"name": "account_list", "args": {"include_inactive": True}} in response[
        "suggested_tool_calls"
    ]


def _call_over_mcp(mcp_module, name: str, arguments: dict):
    async def run():
        async with Client(mcp_module.mcp) as client:
            return await client.call_tool_mcp(name, arguments)

    return asyncio.run(run())


def test_mcp_error_envelope_is_an_mcp_error_result_with_the_plain_message(mcp_module) -> None:
    result = _call_over_mcp(mcp_module, "budget_set", {"category": "No Such Category", "amount": 10, "dry_run": True})

    assert result.is_error is True
    assert [block.text for block in result.content] == ["[not_found] Category 'No Such Category' not found"]
    assert result.structured_content["status"] == "error"
    assert result.structured_content["error_class"] == "NotFoundError"


def test_mcp_invalid_argument_names_the_argument_and_what_it_expects(mcp_module) -> None:
    result = _call_over_mcp(mcp_module, "budget_set", {"category": "Dining", "amount": "lots"})

    assert result.is_error is True
    text = result.content[0].text
    assert text.startswith("Invalid argument amount: Input should be a valid number")
    assert "'lots'" in text
    assert "pydantic" not in text


def test_mcp_success_is_not_an_error_result(mcp_module) -> None:
    result = _call_over_mcp(mcp_module, "budget_list", {})

    assert result.is_error is False
    assert result.structured_content["data"] is not None


def test_finance_error_next_steps_and_context_reach_the_envelope_and_mcp_text(
    mcp_module, monkeypatch: pytest.MonkeyPatch
) -> None:
    from finance_cli.exceptions import ValidationError

    def refuse(*_args, **_kwargs):
        raise ValidationError(
            "Statement does not say whether it is a bank account or a card",
            error_code="account_type_unknown",
            next_steps=["Ask whether it is checking, savings or a credit card, then re-run with account_type"],
            context={"file": "statement.pdf"},
        )

    monkeypatch.setattr(mcp_module, "_call", refuse)

    response = mcp_module.account_list()
    assert response["status"] == "error"
    assert response["error_code"] == "account_type_unknown"
    assert response["next_steps"] == [
        "Ask whether it is checking, savings or a credit card, then re-run with account_type"
    ]
    assert response["context"] == {"file": "statement.pdf"}

    result = _call_over_mcp(mcp_module, "account_list", {})
    assert result.is_error is True
    assert result.content[0].text == (
        "[account_type_unknown] Statement does not say whether it is a bank account or a card\n"
        "Next steps:\n- Ask whether it is checking, savings or a credit card, then re-run with account_type"
    )
