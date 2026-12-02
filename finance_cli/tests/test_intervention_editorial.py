from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.intervention_editorial import (
    attach_cached_editorials,
    build_financial_profile,
    clear_editorial_cache,
    warm_editorial_cache,
)


NOW = datetime(2026, 5, 26, 12, 0, tzinfo=timezone.utc)


def _intervention(**overrides: Any) -> dict[str, Any]:
    item = {
        "action": {"build_stub": False, "label": "Run the move", "params": {}, "tool": "test_tool"},
        "detail_bullets": ["The deterministic detail stays available."],
        "dollar_impact": 250,
        "dollar_impact_cents": 25_000,
        "fired_at": "2026-05-26T12:00:00",
        "goal_link": None,
        "headline": "Move $250 to the highest-impact account.",
        "last_fired_at": None,
        "log_id": None,
        "move": "prescribe",
        "pattern_id": "D-1",
        "priority_rank": 0,
        "tier4_is_fallback": False,
        "tier4_ladder": "That's about 2 weeks faster to Emergency fund.",
        "tiers": [1, 4],
    }
    item.update(overrides)
    return item


def test_editorial_cache_warms_and_attaches(monkeypatch) -> None:
    clear_editorial_cache()
    monkeypatch.setenv("CASHNERD_EDITORIAL_API_KEY", "test-key")
    profile = {"months_of_history": 8, "budget_alert_count": 1}
    surfaces = {"dashboard": [_intervention()]}

    enriched, misses = attach_cached_editorials(
        surfaces,
        user_id="user-1",
        profile=profile,
        now=NOW,
    )

    assert enriched["dashboard"][0]["editorial"] is None
    assert len(misses) == 1

    def fake_send(provider: str, **kwargs):
        assert provider == "claude"
        assert kwargs["api_key"] == "test-key"
        prompt = kwargs["user_prompt"]
        assert "Move $250" in prompt
        return (
            '{"items":[{"key":"%s","headline":"Move $250 before Friday.","detail_bullets":["It keeps the payoff plan ahead."]}]}'
            % misses[0].key,
            {"input_tokens": 100, "output_tokens": 30},
        )

    result = warm_editorial_cache(
        misses,
        provider="claude",
        model="claude-test",
        send_fn=fake_send,
        now=NOW,
    )

    assert result == {"warmed": 1, "skipped": None}

    enriched_again, second_misses = attach_cached_editorials(
        surfaces,
        user_id="user-1",
        profile=profile,
        now=NOW,
    )

    assert second_misses == []
    assert enriched_again["dashboard"][0]["editorial"]["headline"] == "Move $250 before Friday."
    assert enriched_again["dashboard"][0]["editorial"]["detail_bullets"] == ["It keeps the payoff plan ahead."]
    assert enriched_again["dashboard"][0]["editorial"]["provider"] == "claude"
    assert enriched_again["dashboard"][0]["editorial"]["model"] == "claude-test"


def test_editorial_cache_key_changes_when_profile_changes(monkeypatch) -> None:
    clear_editorial_cache()
    monkeypatch.setenv("CASHNERD_EDITORIAL_API_KEY", "test-key")
    surfaces = {"dashboard": [_intervention()]}
    first_profile = {"months_of_history": 8}
    second_profile = {"months_of_history": 9}
    _, misses = attach_cached_editorials(surfaces, user_id="user-1", profile=first_profile, now=NOW)

    def fake_send(provider: str, **kwargs):
        return (
            '{"items":[{"key":"%s","headline":"Cached first profile.","detail_bullets":[]}]}'
            % misses[0].key,
            {"input_tokens": 1, "output_tokens": 1},
        )

    warm_editorial_cache(misses, provider="claude", model="claude-test", send_fn=fake_send, now=NOW)

    enriched, second_misses = attach_cached_editorials(
        surfaces,
        user_id="user-1",
        profile=second_profile,
        now=NOW,
    )

    assert enriched["dashboard"][0]["editorial"] is None
    assert len(second_misses) == 1
    assert second_misses[0].key != misses[0].key


def test_build_financial_profile_uses_summary_shape() -> None:
    profile = build_financial_profile(
        {
            "budget_alerts": [{"category_name": "Dining"}],
            "goals": [{"name": "Emergency fund"}],
            "onboarding_state": {
                "auto_categorization": {
                    "months": [{"month": "2026-11", "transaction_count": 97, "auto_count": 91, "rate": 0.9381}],
                    "handled_count": 91,
                },
                "months_of_history": 8,
                "transaction_count": 42,
                "vendor_memory_count": 12,
            },
            "stat_annotations": {
                "handled_automatically": {"text": "done"},
                "spend_to_steer": None,
            },
        }
    )

    assert profile == {
        "active_goal_count": 1,
        "budget_alert_count": 1,
        "auto_categorization_rate": 0.938,
        "months_of_history": 8,
        "stat_annotation_slots": ["handled_automatically"],
        "transaction_count": 42,
        "vendor_memory_count": 12,
    }


# The deployment's key roster: user 1 holds the owner key, user 2 an invite key.
_ROSTER = json.dumps(
    [
        {"key": "gw-owner-1", "channel": "web", "user_id": "1", "email": "owner@example.com", "role": "owner"},
        {"key": "gw-invite-2", "channel": "web", "user_id": "2", "email": "tenant@example.com", "role": "invite"},
    ]
)
_OPERATOR_OAUTH_SEAT = "sk-ant-oat01-DEPLOYMENT-SEAT"
_OPERATOR_API_KEY = "sk-ant-api03-DEPLOYMENT-KEY"


def _warm_for_billed_tenant(tmp_path: Path, monkeypatch, *, credential: str, user_id: str) -> tuple[dict, list[str]]:
    """Warm one dashboard miss for a billing-admitted tenant on the deployment credential; returns the result and
    the credentials the provider was called with."""
    clear_editorial_cache()
    monkeypatch.setenv("CASHNERD_EDITORIAL_API_KEY", credential)
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    _, misses = attach_cached_editorials(
        {"dashboard": [_intervention()]}, user_id=user_id, profile={"months_of_history": 8}, now=NOW
    )
    sent: list[str] = []

    def fake_send(provider: str, **kwargs):
        sent.append(kwargs["api_key"])
        return (
            '{"items":[{"key":"%s","headline":"Move $250 before Friday.","detail_bullets":[]}]}' % misses[0].key,
            {"input_tokens": 10, "output_tokens": 5},
        )

    result = warm_editorial_cache(
        misses,
        user={"user_id": user_id, "tier": "pro", "has_active_engagement": True, "ai_egress_mode": "full"},
        db_path=db_path,
        settings=SimpleNamespace(gateway_user_keys=_ROSTER, stripe_price_lite=""),
        provider="claude",
        model="claude-test",
        send_fn=fake_send,
        now=NOW,
    )
    return result, sent


def _settled_rows(tmp_path: Path) -> int:
    with connect(tmp_path / "finance.db") as conn:
        return int(conn.execute("SELECT count(*) FROM cost_ledger").fetchone()[0])


def test_operator_oauth_seat_is_refused_to_a_non_owner_billed_tenant(tmp_path: Path, monkeypatch) -> None:
    result, sent = _warm_for_billed_tenant(tmp_path, monkeypatch, credential=_OPERATOR_OAUTH_SEAT, user_id="2")

    assert result == {"warmed": 0, "skipped": "operator_seat_owner_only"}
    assert sent == []
    assert _settled_rows(tmp_path) == 0


@pytest.mark.parametrize(
    ("credential", "user_id"),
    [(_OPERATOR_OAUTH_SEAT, "1"), (_OPERATOR_API_KEY, "1"), (_OPERATOR_API_KEY, "2")],
    ids=["oauth-seat-owner", "api-key-owner", "api-key-billed-tenant"],
)
def test_deployment_credential_serves_the_tenants_it_may(tmp_path: Path, monkeypatch, credential, user_id) -> None:
    result, sent = _warm_for_billed_tenant(tmp_path, monkeypatch, credential=credential, user_id=user_id)

    assert result == {"warmed": 1, "skipped": None}
    assert sent == [credential]
    assert _settled_rows(tmp_path) == 1
