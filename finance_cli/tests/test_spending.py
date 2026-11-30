"""Tests for the spending trends command."""

from __future__ import annotations

import uuid
from argparse import Namespace
from datetime import date
from pathlib import Path

import pytest

from finance_cli.commands import spending_cmd
from finance_cli.db import connect, initialize_database


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _ns(**kwargs) -> Namespace:
    defaults = {"format": "json", "view": "all", "months": 6}
    defaults.update(kwargs)
    return Namespace(**defaults)


def _seed_account(conn) -> str:
    aid = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, is_active) "
        "VALUES (?, 'Test', 'Checking', 'checking', 1)",
        (aid,),
    )
    conn.commit()
    return aid


def _seed_category(conn, name="Dining") -> str:
    cid = uuid.uuid4().hex
    conn.execute("INSERT INTO categories (id, name, level) VALUES (?, ?, 1)", (cid, name))
    conn.commit()
    return cid


def _seed_expense(conn, *, account_id, category_id, amount_cents, date) -> str:
    tid = uuid.uuid4().hex
    conn.execute(
        """INSERT INTO transactions (id, account_id, amount_cents, date, description,
           category_id, is_payment, is_active, is_reviewed, source)
           VALUES (?, ?, ?, ?, 'test expense', ?, 0, 1, 1, 'manual')""",
        (tid, account_id, amount_cents, date, category_id),
    )
    conn.commit()
    return tid


# The trends window ends with the calendar month in progress; pin "today" so its completeness is fixed.
TODAY = date(2026, 11, 18)


class _PinnedDate(date):
    pinned = TODAY

    @classmethod
    def today(cls):
        return cls.pinned


@pytest.fixture(autouse=True)
def _pin_today(monkeypatch):
    _PinnedDate.pinned = TODAY
    monkeypatch.setattr(spending_cmd, "date", _PinnedDate)


def _month_date(offset_from_current: int, day: int = 15) -> str:
    today = _PinnedDate.pinned
    month_index = (today.year * 12) + (today.month - 1) + int(offset_from_current)
    year, month_zero = divmod(month_index, 12)
    safe_day = max(1, min(day, 28))
    return date(year, month_zero + 1, safe_day).isoformat()


def _month_key(offset_from_current: int) -> str:
    return _month_date(offset_from_current).rsplit("-", 1)[0]


def test_trends_no_data(db_path: Path) -> None:
    """Trends with no transactions should return empty categories."""
    with connect(db_path) as conn:
        result = spending_cmd.handle_trends(_ns(), conn)
    assert result["data"]["categories"] == []
    assert result["summary"]["total_categories"] == 0
    assert "No spending data" in result["cli_report"]


def test_trends_with_data(db_path: Path) -> None:
    """Trends should produce per-category monthly breakdown."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-50000, date=_month_date(-1))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-70000, date=_month_date(0, day=1))
        result = spending_cmd.handle_trends(_ns(months=3), conn)
    cats = result["data"]["categories"]
    assert len(cats) == 1
    assert cats[0]["category"] == "Dining"
    # Should have month entries
    previous_month = _month_key(-1)
    assert previous_month in cats[0]["months"]
    assert cats[0]["months"][previous_month] == 500.0


def test_trends_can_filter_to_preloaded_categories(db_path: Path) -> None:
    """Category filters support intervention preloads without changing default trends."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        dining = _seed_category(conn, "Dining")
        travel = _seed_category(conn, "Travel")
        rent = _seed_category(conn, "Rent")
        _seed_expense(conn, account_id=aid, category_id=dining, amount_cents=-50000, date=_month_date(-1))
        _seed_expense(conn, account_id=aid, category_id=travel, amount_cents=-70000, date=_month_date(-1))
        _seed_expense(conn, account_id=aid, category_id=rent, amount_cents=-100000, date=_month_date(-1))

        result = spending_cmd.handle_trends(
            _ns(months=3, view="personal", categories=["Dining", "Travel"]),
            conn,
        )

    assert [row["category"] for row in result["data"]["categories"]] == ["Travel", "Dining"]
    assert result["data"]["category_filter"] == ["Dining", "Travel"]
    assert result["data"]["totals_cents"][_month_key(-1)] == 120000


def test_trends_cli_report_separates_large_dollar_columns(db_path: Path) -> None:
    """Large formatted dollar values should not run into the next column."""
    _PinnedDate.pinned = date(2026, 11, 29)
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        dining = _seed_category(conn, "Dining")
        _seed_expense(
            conn,
            account_id=aid,
            category_id=dining,
            amount_cents=-173426,
            date=_month_date(0, day=28),
        )

        result = spending_cmd.handle_trends(_ns(months=1, format="cli"), conn)

    dining_line = next(
        line for line in result["cli_report"].splitlines() if line.startswith("Dining")
    )
    total_line = next(
        line for line in result["cli_report"].splitlines() if line.startswith("TOTAL")
    )

    assert "$1,734.26$1,734.26" not in result["cli_report"]
    assert dining_line.split()[1:3] == ["$1,734.26", "$1,734.26"]
    assert total_line.split()[1:3] == ["$1,734.26", "$1,734.26"]


def test_trends_can_filter_to_uncategorized_preload(db_path: Path) -> None:
    """B-2 can preload Uncategorized when null-category spend is a driver."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        dining = _seed_category(conn, "Dining")
        _seed_expense(conn, account_id=aid, category_id=dining, amount_cents=-50000, date=_month_date(-1))
        conn.execute(
            """INSERT INTO transactions (id, account_id, amount_cents, date, description,
               category_id, use_type, is_payment, is_active, is_reviewed, source)
               VALUES (?, ?, -70000, ?, 'uncategorized expense', NULL, 'Personal', 0, 1, 0, 'manual')""",
            (uuid.uuid4().hex, aid, _month_date(-1)),
        )
        conn.commit()

        result = spending_cmd.handle_trends(
            _ns(months=3, view="personal", categories=["Uncategorized"]),
            conn,
        )

    assert [row["category"] for row in result["data"]["categories"]] == ["Uncategorized"]
    assert result["data"]["totals_cents"][_month_key(-1)] == 70000


def test_trends_trend_indicators(db_path: Path) -> None:
    """Trend indicator should flag increases and decreases."""
    _PinnedDate.pinned = date(2026, 11, 29)
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        # Prior months: $100 each
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(-2))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(-1))
        # This month, its data reaching the 28th of 30: $200 (200% of avg = up)
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-20000, date=_month_date(0, day=28))
        result = spending_cmd.handle_trends(_ns(months=3), conn)
    cats = result["data"]["categories"]
    assert cats[0]["trend"] == "\u2191"  # up arrow


def test_trends_months_param(db_path: Path) -> None:
    """The --months parameter should control how many months appear."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(0, day=1))
        result = spending_cmd.handle_trends(_ns(months=2), conn)
    assert result["summary"]["months"] == 2
    assert len(result["data"]["months"]) == 2


def test_trends_parser_registration() -> None:
    """The register function should add a 'spending' parser with 'trends' subcommand."""
    import argparse
    parser = argparse.ArgumentParser()
    format_parent = argparse.ArgumentParser(add_help=False)
    format_parent.add_argument("--format", default="json")
    subs = parser.add_subparsers(dest="command")
    spending_cmd.register(subs, format_parent)
    args = parser.parse_args(["spending", "trends", "--months", "3", "--category", "Dining"])
    assert args.command == "spending"
    assert args.spending_command == "trends"
    assert args.months == 3
    assert args.categories == ["Dining"]


def test_trends_excludes_payments(db_path: Path) -> None:
    """Payment transactions should not appear in spending trends."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Payments & Transfers")
        tid = uuid.uuid4().hex
        conn.execute(
            """INSERT INTO transactions (id, account_id, amount_cents, date, description,
               category_id, is_payment, is_active, is_reviewed, source)
               VALUES (?, ?, -50000, ?, 'payment', ?, 1, 1, 1, 'manual')""",
            (tid, aid, _month_date(0, day=1), cid),
        )
        conn.commit()
        result = spending_cmd.handle_trends(_ns(months=2), conn)
    assert result["data"]["categories"] == []


def test_trends_uncovered_newest_month_has_no_trend_and_skips_average(db_path: Path) -> None:
    """A newest month the ledger does not reach yields no trend; the month the data stops in is partial."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        for offset in (-3, -2, -1):
            _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(offset))
        result = spending_cmd.handle_trends(_ns(months=4), conn)
    data = result["data"]
    assert data["latest_transaction_date"] == _month_date(-1)
    assert data["current_period_covered"] is False
    # The data stops on Oct 15: October is shown as is, labelled, and left out of the average.
    assert data["complete_months"] == [_month_key(-3), _month_key(-2)]
    assert data["partial_month_labels"] == {_month_key(-1): "through Oct 15"}
    assert [row["trend"] for row in data["categories"]] == [None]
    assert data["grand_trend"] is None
    assert data["categories"][0]["months_cents"][_month_key(-1)] == 10000
    # The newest month has no data: null, not $0, in the figures and in the report.
    assert data["categories"][0]["months_cents"][_month_key(0)] is None
    assert data["totals_cents"][_month_key(0)] is None
    assert data["categories"][0]["average_cents"] == 10000
    assert data["grand_average"] == 100.0
    assert set(data["month_notes"]) == {_month_key(-1), _month_key(0)}
    report = result["cli_report"]
    assert any(line.startswith("* ") and "Oct 15" in line for line in report.splitlines())
    assert "the newest transaction is on Oct 15, 2026" in report
    total_line = next(line for line in report.splitlines() if line.startswith("TOTAL"))
    assert "$0.00" not in total_line


def test_trends_complete_newest_month_keeps_trend_and_full_average(db_path: Path) -> None:
    _PinnedDate.pinned = date(2026, 11, 29)
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(-1))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-20000, date=_month_date(0, day=27))
        result = spending_cmd.handle_trends(_ns(months=2), conn)
    data = result["data"]
    # Nov 27 is exactly three days short of Nov 30: November is complete.
    assert data["latest_transaction_date"] == _month_date(0, day=27)
    assert data["current_period_complete"] is True
    assert data["current_period_pace_ready"] is True
    # Both whole months: the comparison is made, with the real change.
    comparison = data["this_month_vs_last"]
    assert comparison["comparable"] is True
    assert comparison["change"] == 100.0
    assert [row["change"] for row in comparison["by_category"]] == [100.0]
    assert data["prior_period_complete"] is True
    assert data["complete_months"] == [_month_key(-1), _month_key(0)]
    assert data["partial_month_labels"] == {}
    assert data["categories"][0]["trend"] == "\u2191"
    assert data["grand_trend"] == "\u2191"
    assert data["categories"][0]["average_cents"] == 15000


def test_trends_month_in_progress_is_partial_not_compared(db_path: Path) -> None:
    """Mid-month the current month keeps its figure, labelled, with no trend and no month-over-month."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-40000, date=_month_date(-1, day=28))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-5000, date=_month_date(0, day=17))
        result = spending_cmd.handle_trends(_ns(months=2), conn)
    data = result["data"]
    assert data["current_period_covered"] is True
    assert data["current_period_complete"] is False
    assert data["prior_period_complete"] is True
    assert data["partial_month_labels"] == {_month_key(0): "through Nov 17"}
    assert data["totals_cents"][_month_key(0)] == 5000
    # The data reaches today (Nov 17 of Nov 18): a pace may be shown, but no month-over-month change.
    assert data["current_period_pace_ready"] is True
    assert data["this_month_vs_last"]["comparable"] is False
    assert data["this_month_vs_last"]["change"] is None
    assert data["categories"][0]["trend"] is None
    assert data["grand_trend"] is None
    # The typical month is October alone, not ($400 + $50) / 2.
    assert data["grand_average"] == 400.0


def test_trends_month_whose_data_stops_before_today_is_never_compared(db_path: Path) -> None:
    """Today Nov 30, data through Nov 14: November is not compared with October, nor paced."""
    _PinnedDate.pinned = date(2026, 11, 30)
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Groceries")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-53000, date=_month_date(-1, day=20))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-35000, date=_month_date(0, day=14))
        result = spending_cmd.handle_trends(_ns(months=2), conn)
    data = result["data"]
    assert data["current_period_pace_ready"] is False
    comparison = data["this_month_vs_last"]
    assert comparison["comparable"] is False
    assert comparison["change"] is None
    assert [row["change"] for row in comparison["by_category"]] == [None]
    assert comparison["today"] == "2026-11-30"
    assert comparison["data_through"] == "2026-11-14"
    assert comparison["days_without_data"] == 16
    assert "$350.00" in comparison["this_month"] and "$530.00" in comparison["last_month"]


def test_trends_months_with_no_data_between_imports_are_not_averaged(db_path: Path) -> None:
    """Statements for a year-old month and for Oct-Nov only: the months between have no data, not $0.

    A month holding only income is data: its spending is a real $0 and it is averaged.
    """
    _PinnedDate.pinned = date(2026, 11, 30)
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Shopping")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-80000, date="2025-01-15")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=250000, date=_month_date(-2))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-120000, date=_month_date(-1))
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-5000, date=_month_date(0, day=28))
        result = spending_cmd.handle_trends(_ns(months=6), conn)
    data = result["data"]
    assert data["totals_cents"][_month_key(-3)] is None
    assert data["totals_cents"][_month_key(-2)] == 0
    assert data["complete_months"] == [_month_key(-2), _month_key(-1), _month_key(0)]
    assert data["grand_average"] == round((0 + 1200 + 50) / 3, 2)
    assert data["months_of_history"] == 4


def test_trends_months_before_the_first_transaction_are_not_covered(db_path: Path) -> None:
    """A ledger whose only transactions are this month (mid-month) covers one partial month."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-60000, date=_month_date(0, day=1))
        result = spending_cmd.handle_trends(_ns(months=6), conn)
    data = result["data"]
    assert data["current_period_covered"] is True
    assert data["prior_period_complete"] is False
    assert data["complete_months"] == []
    assert data["partial_month_labels"] == {_month_key(0): "through Nov 1"}
    assert data["categories"][0]["months_cents"][_month_key(0)] == 60000
    # Months before the first transaction have no data, and with no complete month there is no average.
    assert data["categories"][0]["months_cents"][_month_key(-1)] is None
    assert data["categories"][0]["average_cents"] is None
    assert data["grand_average"] is None
    assert data["categories"][0]["trend"] is None
    assert data["grand_trend"] is None


def test_trends_ledger_starting_three_months_ago_covers_four_months(db_path: Path) -> None:
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        for offset in (-3, -2, -1, 0):
            _seed_expense(
                conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(offset, day=1)
            )
        result = spending_cmd.handle_trends(_ns(months=6), conn)
    data = result["data"]
    assert data["complete_months"] == [_month_key(-3), _month_key(-2), _month_key(-1)]
    assert data["categories"][0]["average_cents"] == 10000
    # November is in progress (data through Nov 1): no trend until it is complete.
    assert data["categories"][0]["trend"] is None


def test_trends_months_of_history_counts_the_whole_ledger_not_the_window(db_path: Path) -> None:
    """The history figure matches the sidebar's: every month the ledger spans, beyond the chart window."""
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        cid = _seed_category(conn, "Dining")
        for offset in (-6, -5, -4, -3, -2, -1, 0):
            _seed_expense(conn, account_id=aid, category_id=cid, amount_cents=-10000, date=_month_date(offset, day=1))
        data = spending_cmd.handle_trends(_ns(months=6), conn)["data"]
    assert len(data["complete_months"]) == 5
    assert data["months_of_history"] == 7
