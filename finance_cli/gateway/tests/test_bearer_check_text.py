"""Ordinary chat text must not trip the gateway library's bearer-token check."""
from __future__ import annotations

import base64
import json

import pytest
from agent_gateway import server_models
from agent_gateway.server_models import ChatRequest
from pydantic import ValidationError

from finance_cli.gateway import server as finance_gateway

# Exactly two periods with a non-ASCII character in the middle part: the shape that failed live
# on a model reply ("...meaningful. Set it to 3–6 months of real expenses instead. Want me...").
_TEXT = "That target is not meaningful. Set it to 3–6 months of real expenses instead. Want me to?"


def _chat_request(history_text: str) -> ChatRequest:
    return ChatRequest.model_validate(
        {
            "messages": [
                {"role": "user", "content": "How big should my emergency fund be?"},
                {"role": "assistant", "content": history_text},
                {"role": "user", "content": "Yes please"},
            ]
        }
    )


def test_a_reply_with_two_periods_and_a_dash_does_not_fail_later_turns() -> None:
    assert _chat_request(_TEXT).messages[1].content == _TEXT


def test_a_commercial_token_in_the_body_is_still_refused() -> None:
    issuer = next(iter(server_models._COMMERCIAL_TOKEN_ISSUERS))
    payload = base64.urlsafe_b64encode(json.dumps({"iss": issuer}).encode()).decode().rstrip("=")
    with pytest.raises(ValidationError, match="commercial bearer material"):
        _chat_request(f"header.{payload}.signature")


def test_upstream_bearer_check_still_raises_on_non_ascii_text() -> None:
    # The reason finance wraps the check. When this stops raising, upstream handles such text:
    # delete the wrapper in finance_cli/gateway/server.py and this test.
    with pytest.raises(ValueError, match="ASCII"):
        finance_gateway._UPSTREAM_LOOKS_LIKE_COMMERCIAL_JWT(_TEXT)


def _commercial_token() -> str:
    issuer = next(iter(server_models._COMMERCIAL_TOKEN_ISSUERS))
    payload = base64.urlsafe_b64encode(json.dumps({"iss": issuer}).encode()).decode().rstrip("=")
    return f"eyJhbGciOiJIUzI1NiJ9.{payload}.c2lnbmF0dXJl"


@pytest.mark.parametrize(
    "text",
    [
        "{token} and here is what I want to know. Can you help? Thanks.",
        "My key is {token}. What next?",
        "Earlier text.\n{token}\nMore text. Even more.",
    ],
)
def test_a_token_that_runs_on_into_sentences_is_refused(text: str) -> None:
    # 629b5f39: the upstream check reads only a whole string of exactly three dot-separated parts.
    with pytest.raises(ValidationError, match="commercial bearer material"):
        _chat_request(text.format(token=_commercial_token()))


def test_prose_with_dotted_words_is_not_a_token() -> None:
    text = "See e.g. the 3.5.1 release notes at docs.example.com/a.b.c. Also i.e. v1.2.3, then www.x.y.z."
    assert _chat_request(text).messages[1].content == text
