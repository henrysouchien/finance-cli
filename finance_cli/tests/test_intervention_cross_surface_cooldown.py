from __future__ import annotations

from argparse import Namespace
from datetime import timedelta
from pathlib import Path

import pytest

import finance_cli.intervention_engine as intervention_engine
from finance_cli.commands import intervention_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.intervention_engine import evaluate_for_surface, log_fires, record_action, run_engine, serialize
from finance_cli.tests.test_intervention_engine import (
    NOW,
    _seed_account,
    _seed_credit_liability,
    _seed_transaction,
)


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        checking_id = _seed_account(conn, account_type="checking", balance_cents=50_000)
        for month in ("2026-01-15", "2026-02-15", "2026-03-15"):
            _seed_transaction(conn, account_id=checking_id, category_name="Income: Salary", amount_cents=200_000, txn_date=month)
            _seed_transaction(conn, account_id=checking_id, category_name="Rent", amount_cents=-100_000, txn_date=month)
        high = _seed_account(conn, account_type="credit_card", balance_cents=-90_000, institution_name="High")
        mid = _seed_account(conn, account_type="credit_card", balance_cents=-30_000, institution_name="Mid")
        low = _seed_account(conn, account_type="credit_card", balance_cents=-5_000, institution_name="Low")
        _seed_credit_liability(conn, account_id=high, apr_purchase=29.99, minimum_payment_cents=3_000)
        _seed_credit_liability(conn, account_id=mid, apr_purchase=19.99, minimum_payment_cents=500)
        _seed_credit_liability(conn, account_id=low, apr_purchase=9.99, minimum_payment_cents=200)
    return path


def _dashboard_payload(conn) -> list[dict]:
    # Every candidate the summary router's engine run ranks (it slices this for the hero and the queue).
    result = run_engine(conn, now=NOW)
    return [serialize(item) for item in result.interventions]


def _dashboard_shown(conn) -> set[str]:
    # What the Dashboard shows: the summary router's hero and action-queue slices of one engine run.
    result = run_engine(conn, now=NOW)
    return {item.pattern_id for surface in ("dashboard", "action_queue") for item in result.get_for_surface(surface)}


def _ids(items) -> list[str]:
    return [item.pattern_id for item in items]


def _chat_turn(conn, now):
    # The gateway's per-turn prompt block (`gateway.server`): delivered on agent_prompt and logged.
    _, injected = evaluate_for_surface(conn, "agent_prompt", log_to_surface="agent_prompt", now=now)
    return injected


def test_chat_and_push_fires_leave_the_dashboard_identical(db_path: Path) -> None:
    with connect(db_path) as conn:
        before = _dashboard_payload(conn)
        injected = _chat_turn(conn, NOW)
        log_fires(conn, injected, surface="telegram", now=NOW)
        after = _dashboard_payload(conn)
        _, hero = evaluate_for_surface(conn, "dashboard", now=NOW)

    assert [item["pattern_id"] for item in before] == ["D-1", "I-2", "C-5"]
    assert after == before
    assert _ids(hero) == ["D-1"]


def test_chat_turns_and_a_new_conversation_get_the_dashboard_set(db_path: Path, monkeypatch) -> None:
    original = intervention_engine.evaluate_for_surface
    monkeypatch.setattr(
        intervention_engine,
        "evaluate_for_surface",
        lambda conn, surface, **kwargs: original(conn, surface, **{**kwargs, "now": NOW + timedelta(hours=3)}),
    )
    with connect(db_path) as conn:
        shown = _dashboard_shown(conn)
        first_turn = _chat_turn(conn, NOW)
        # Past the one-hour log dedup, so the second turn's fires are new rows.
        second_turn = _chat_turn(conn, NOW + timedelta(hours=2))
        shown_after = _dashboard_shown(conn)
    with connect(db_path) as conn:
        # A new conversation asking with the chat's `interventions_get` tool.
        tool = intervention_cmd.handle_get(Namespace(surface="agent_prompt"), conn)
    tool_ids = [item["pattern_id"] for item in tool["data"]["interventions"]]

    assert shown == {"D-1", "I-2", "C-5"}
    assert _ids(first_turn) == ["D-1", "I-2", "C-5"]
    assert _ids(second_turn) == _ids(first_turn)
    assert tool_ids == _ids(first_turn)
    assert shown_after == shown


def test_a_dismissed_item_leaves_chat_and_the_dashboard(db_path: Path) -> None:
    with connect(db_path) as conn:
        [named, *_] = _chat_turn(conn, NOW)
        record_action(conn, int(named.log_id), "dismissed", now=NOW)
        next_turn = _chat_turn(conn, NOW + timedelta(hours=2))
        shown = _dashboard_shown(conn)

    assert named.pattern_id == "D-1"
    assert _ids(next_turn) == ["I-2", "C-5"]
    assert shown == set(_ids(next_turn))


def test_dismissal_and_mute_change_the_dashboard(db_path: Path) -> None:
    with connect(db_path) as conn:
        _, [shown] = evaluate_for_surface(conn, "dashboard", log_to_surface="dashboard", now=NOW)
        record_action(conn, int(shown.log_id), "dismissed", now=NOW)
        after_dismiss = [item["pattern_id"] for item in _dashboard_payload(conn)]
        intervention_cmd.handle_mute(Namespace(pattern_id="I-2", reason=""), conn)
        after_mute = [item["pattern_id"] for item in _dashboard_payload(conn)]

    assert shown.pattern_id == "D-1"
    assert after_dismiss == ["I-2", "C-5"]
    assert after_mute == ["C-5"]


def test_push_surface_honours_its_cooldown(db_path: Path) -> None:
    with connect(db_path) as conn:
        _, [pushed] = evaluate_for_surface(conn, "dashboard", log_to_surface="telegram", now=NOW - timedelta(days=1))
        _, push_again = evaluate_for_surface(conn, "dashboard", log_to_surface="email", now=NOW)
        chat = _chat_turn(conn, NOW)
        _, push_after_chat = evaluate_for_surface(conn, "dashboard", log_to_surface="telegram", now=NOW + timedelta(hours=2))

    assert pushed.pattern_id == "D-1"
    assert _ids(push_again) == ["I-2"]
    # A push cools down only later pushes: chat still names the pushed item, and a chat turn cools no push.
    assert _ids(chat) == ["D-1", "I-2", "C-5"]
    assert _ids(push_after_chat) == ["C-5"]
