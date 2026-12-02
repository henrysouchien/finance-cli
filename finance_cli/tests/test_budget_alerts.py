from __future__ import annotations

import uuid
from datetime import date
from pathlib import Path

import pytest
import finance_cli.budget_engine as budget_engine
from finance_cli.budget_engine import set_budget
from finance_cli.db import connect, initialize_database


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _seed_category(conn, name: str) -> str:
    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)",
        (category_id, name),
    )
    conn.commit()
    return category_id


def _seed_txn(conn, *, category_id: str, txn_date: str, amount_cents: int, use_type: str | None = "Personal") -> None:
    conn.execute(
        """
        INSERT INTO transactions (
            id, date, description, amount_cents, category_id, source, use_type, is_payment, is_active
        ) VALUES (?, ?, 'seed', ?, ?, 'manual', ?, 0, 1)
        """,
        (uuid.uuid4().hex, txn_date, amount_cents, category_id, use_type),
    )
    conn.commit()


def _freeze_today(monkeypatch, year: int, month: int, day: int) -> None:
    class _FrozenDate(date):
        @classmethod
        def today(cls):
            return cls(year, month, day)

    monkeypatch.setattr(budget_engine, "date", _FrozenDate)


def test_budget_alerts_all_ok(db_path: Path, monkeypatch) -> None:
    _freeze_today(monkeypatch, 2026, 3, 15)
    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="100",
            period="monthly",
            effective_from="2026-03-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-03-14", amount_cents=-1_000)

        result = budget_engine.budget_alerts(conn, month="2026-03")

    assert result["alerts"] == []
    assert result["ok_count"] == 1
    assert result["over_count"] == 0
    assert result["alert_count"] == 0
    assert result["warn_count"] == 0


def test_budget_alerts_over_budget(db_path: Path, monkeypatch) -> None:
    _freeze_today(monkeypatch, 2026, 3, 15)
    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Shopping")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="100",
            period="monthly",
            effective_from="2026-03-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-03-14", amount_cents=-12_000)

        result = budget_engine.budget_alerts(conn, month="2026-03")

    assert result["over_count"] == 1
    assert result["alert_count"] == 0
    assert result["warn_count"] == 0
    assert result["ok_count"] == 0
    assert len(result["alerts"]) == 1
    assert result["alerts"][0]["severity"] == "over"


def test_the_first_days_of_a_month_are_too_few_to_project(db_path: Path, monkeypatch) -> None:
    """Two $10 coffees on Mar 1-2 are not a month: no forecast, pace or at-risk call until 4 days have data."""
    from finance_cli.commands import budget as budget_cmd

    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Coffee")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="100",
            period="monthly",
            effective_from="2026-03-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-03-01", amount_cents=-1_000)
        _seed_txn(conn, category_id=category_id, txn_date="2026-03-02", amount_cents=-1_000)

        _freeze_today(monkeypatch, 2026, 3, 2)
        monkeypatch.setattr(budget_cmd, "local_today", lambda: date(2026, 3, 2))
        forecast = budget_cmd.handle_forecast(_budget_args("2026-03"), conn)
        alerts = budget_cmd.handle_alerts(_budget_args("2026-03"), conn)

        _seed_txn(conn, category_id=category_id, txn_date="2026-03-04", amount_cents=-1_000)
        _freeze_today(monkeypatch, 2026, 3, 4)
        monkeypatch.setattr(budget_cmd, "local_today", lambda: date(2026, 3, 4))
        day_four = budget_cmd.handle_forecast(_budget_args("2026-03"), conn)

    # Day 2: spent so far and the budget, the days of data, and no projected figure.
    assert forecast["data"]["pace_ready"] is False
    assert [row["forecast"] for row in forecast["data"]["forecast"]] == [None]
    assert forecast["cli_report"].splitlines() == [
        "March 2026 has 2 days of data (Mar 1-2), too few to project the month: its figure covers those days only - "
        "no projection, pace, risk of going over or on-track call until 4 days have data, and it is not comparable "
        "with another month and is not averaged.",
        "Coffee: spent=20.00 budget=100.00",
    ]
    on_track = forecast["data"]["on_track"]
    assert on_track["answerable"] is False
    assert "only 2 days of March 2026 (Mar 1-2) have data, too few to project the month" in on_track["answer"]
    assert "Coffee $20.00 spent of $100.00, $80.00 left" in on_track["answer"]
    assert (alerts["data"]["alerts"], alerts["data"]["alert_count"], alerts["data"]["ok_count"]) == ([], None, None)
    assert "on pace" not in alerts["cli_report"]
    assert alerts["cli_report"].splitlines()[0] == "Budget Alerts - March 2026 (through Mar 2)"
    # Day 4 with data through Mar 4: the month is projected.
    assert day_four["data"]["pace_ready"] is True
    assert day_four["cli_report"].splitlines()[-1] == "Coffee: forecast=232.50 budget=100.00"


def test_budget_alerts_past_month_uses_full_month_elapsed(db_path: Path, monkeypatch) -> None:
    _freeze_today(monkeypatch, 2026, 3, 15)
    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Groceries")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="100",
            period="monthly",
            effective_from="2026-02-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-02-26", amount_cents=-9_000)

        result = budget_engine.budget_alerts(conn, month="2026-02")

    assert result["days_elapsed"] == 28
    assert result["days_remaining"] == 0
    assert result["warn_count"] == 1
    assert result["alerts"][0]["severity"] == "warn"


def test_budget_alerts_skips_zero_budget_rows(db_path: Path, monkeypatch) -> None:
    _freeze_today(monkeypatch, 2026, 3, 15)
    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Travel")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="0",
            period="monthly",
            effective_from="2026-03-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-03-14", amount_cents=-5_000)

        result = budget_engine.budget_alerts(conn, month="2026-03")

    assert result["alerts"] == []
    assert result["ok_count"] == 0
    assert result["over_count"] == 0
    assert result["alert_count"] == 0
    assert result["warn_count"] == 0


def test_budget_alerts_make_no_pace_call_when_the_data_stops_before_today(db_path: Path, monkeypatch) -> None:
    from finance_cli.commands import budget as budget_cmd

    _freeze_today(monkeypatch, 2026, 3, 30)
    monkeypatch.setattr(budget_cmd, "local_today", lambda: date(2026, 3, 30))
    with connect(db_path) as conn:
        over_id = _seed_category(conn, "Shopping")
        under_id = _seed_category(conn, "Dining")
        for category_id in (over_id, under_id):
            set_budget(
                conn,
                category_id=category_id,
                amount_dollars="100",
                period="monthly",
                effective_from="2026-03-01",
                use_type="Personal",
            )
        _seed_txn(conn, category_id=over_id, txn_date="2026-03-05", amount_cents=-12_000)
        _seed_txn(conn, category_id=under_id, txn_date="2026-03-14", amount_cents=-6_000)

        result = budget_cmd.handle_alerts(_budget_args(), conn)
        forecast = budget_cmd.handle_forecast(_budget_args(), conn)["data"]
        chat_status = budget_cmd.handle_status(_budget_args(surface="mcp"), conn)["data"]
        chat_alerts = budget_cmd.handle_alerts(_budget_args(surface="mcp"), conn)["data"]

    data = result["data"]
    # Data through Mar 14 on Mar 30: spending already over a budget is a fact; a pace is not.
    assert data["pace_ready"] is False
    assert [row["severity"] for row in data["alerts"]] == ["over"]
    assert (data["ok_count"], data["alert_count"], data["warn_count"]) == (None, None, None)
    assert "on track" not in result["cli_report"]
    assert "through Mar 14" in result["cli_report"]
    # The heading does not count down days the data does not reach.
    assert "remaining" not in result["cli_report"].splitlines()[0]
    assert {row["forecast"] for row in forecast["forecast"]} == {None}
    for answer in (data["on_track"], forecast["on_track"]):
        assert answer["answerable"] is False
        assert (answer["data_through"], answer["days_without_data"]) == ("2026-03-14", 16)
        # The answer is the reply: each budget's spent to the date the data reaches.
        assert "$120.00" in answer["answer"] and "$60.00" in answer["answer"]
    # The chat model gets spent and left, not a percent of budget or a day count it reads as a pace.
    assert sorted((row["actual"], row["remaining"]) for row in chat_status["status"]) == [(-120.0, -20.0), (-60.0, 40.0)]
    assert not any("utilization" in row for row in chat_status["status"])
    assert not {"days_elapsed", "days_remaining", "days_in_month", "low_confidence"} & set(chat_alerts)


def test_budget_alerts_validates_threshold_order(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="0 < warn_pct < alert_pct"):
            budget_engine.budget_alerts(conn, warn_pct=1.0, alert_pct=1.0)


def _budget_args(month: str | None = None, surface: str = "cli"):
    from argparse import Namespace

    return Namespace(month=month, view="all", format="json", surface=surface)


def test_budget_status_and_alerts_report_resolved_month_and_coverage(db_path: Path, monkeypatch) -> None:
    from finance_cli.commands import budget as budget_cmd

    _freeze_today(monkeypatch, 2026, 3, 15)
    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="100",
            period="monthly",
            effective_from="2026-02-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-02-20", amount_cents=-1_000)

        status = budget_cmd.handle_status(_budget_args(), conn)["data"]
        alerts = budget_cmd.handle_alerts(_budget_args(), conn)["data"]
        past_status = budget_cmd.handle_status(_budget_args("2026-02"), conn)["data"]
        before_ledger_status = budget_cmd.handle_status(_budget_args("2026-01"), conn)["data"]
        no_data_report = budget_cmd.handle_status(_budget_args(), conn)["cli_report"]

        _seed_txn(conn, category_id=category_id, txn_date="2026-03-05", amount_cents=-1_000)
        covered_alerts = budget_cmd.handle_alerts(_budget_args(), conn)["data"]

    assert status["month"] == "2026-03"
    assert status["latest_transaction_date"] == "2026-02-20"
    assert status["current_period_covered"] is False
    assert alerts["month"] == "2026-03"
    assert alerts["latest_transaction_date"] == "2026-02-20"
    assert alerts["current_period_covered"] is False
    assert past_status["month"] == "2026-02"
    assert past_status["current_period_covered"] is True
    assert before_ledger_status["current_period_covered"] is False
    assert covered_alerts["latest_transaction_date"] == "2026-03-05"
    assert covered_alerts["current_period_covered"] is True
    # Spending in a month the data stops partway through is labelled with how far it goes.
    assert status["partial_month_label"] is None
    # A month the ledger has no data for has no spending figure: unknown, not $0.
    assert [row["actual"] for row in status["status"]] == [None]
    assert "spent=0.00" not in no_data_report
    assert "Feb 20, 2026" in no_data_report
    assert past_status["partial_month_label"] == "through Feb 20"
    assert covered_alerts["partial_month_label"] == "through Mar 5"


def test_budget_alerts_report_warns_without_a_zero_overage_and_counts_days(db_path: Path, monkeypatch) -> None:
    from finance_cli.commands import budget as budget_cmd

    _freeze_today(monkeypatch, 2026, 3, 30)
    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        set_budget(
            conn,
            category_id=category_id,
            amount_dollars="100",
            period="monthly",
            effective_from="2026-03-01",
            use_type="Personal",
        )
        _seed_txn(conn, category_id=category_id, txn_date="2026-03-28", amount_cents=-8_500)
        result = budget_cmd.handle_alerts(_budget_args(), conn)

    report = result["cli_report"]
    assert result["data"]["alerts"][0]["severity"] == "warn"
    assert "(day 30 of 31, 1 day remaining)" in report
    assert "$0.00 over" not in report
    assert "on pace for $87.83 (88% of budget)" in report
