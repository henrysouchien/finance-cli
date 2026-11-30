"""An unanswered web approval card is reported as expired, not as the user's denial."""
from __future__ import annotations

from types import SimpleNamespace

from agent_gateway.event_log import EventLog

from finance_cli.gateway.server import APPROVAL_EXPIRED_REASON, UserScopedDispatcher


def _dispatcher_with_log() -> tuple[UserScopedDispatcher, EventLog]:
    # Only the decided-event emission is exercised; it reads the boundary event log alone.
    dispatcher = object.__new__(UserScopedDispatcher)
    event_log = EventLog()
    dispatcher._boundary_event_log = event_log
    return dispatcher, event_log


def _decided(event_log: EventLog) -> dict:
    return next(e.event for e in event_log.entries if e.event.get("type") == "tool_approval_decided")


def test_expired_card_vote_is_reported_as_timeout() -> None:
    dispatcher, event_log = _dispatcher_with_log()

    dispatcher._emit_approval_decided(
        "call-1",
        "goal_set",
        outcome="denied",
        decision_source="user_denied",
        allow_tool_type_applied=False,
        request=SimpleNamespace(approval_id="a-1", decision_reason=APPROVAL_EXPIRED_REASON),
    )

    decided = _decided(event_log)
    assert decided["outcome"] == "timeout"
    assert decided["decision_source"] == "approval_timeout"
    message = UserScopedDispatcher._approval_denial_message(APPROVAL_EXPIRED_REASON)
    assert "expired without an answer" in message
    assert "Do not say the user denied it" in message


def test_users_own_denial_stays_a_denial() -> None:
    dispatcher, event_log = _dispatcher_with_log()

    dispatcher._emit_approval_decided(
        "call-2",
        "goal_set",
        outcome="denied",
        decision_source="user_denied",
        allow_tool_type_applied=False,
        request=SimpleNamespace(approval_id="a-2", decision_reason=None),
    )

    assert _decided(event_log)["outcome"] == "denied"
    assert UserScopedDispatcher._approval_denial_message(None) == "User denied execution"
