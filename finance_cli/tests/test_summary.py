"""Tests for the financial health summary command."""

from __future__ import annotations

import json
import uuid
from argparse import Namespace
from datetime import date as dt_date, timedelta
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.commands import summary_cmd
from finance_cli.commands.common import local_today
from finance_cli.db import connect, initialize_database


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _ns(**kwargs) -> Namespace:
    defaults = {"format": "json", "view": "all"}
    defaults.update(kwargs)
    return Namespace(**defaults)


def _seed_account(conn, *, account_type="checking", balance_cents=0, institution="Test Bank") -> str:
    aid = uuid.uuid4().hex
    conn.execute(
        """INSERT INTO accounts (id, institution_name, account_name, account_type,
           balance_current_cents, is_active) VALUES (?, ?, ?, ?, ?, 1)""",
        (aid, institution, f"{account_type} account", account_type, balance_cents),
    )
    conn.commit()
    return aid


def _seed_category(conn, name="Dining") -> str:
    cid = uuid.uuid4().hex
    conn.execute("INSERT INTO categories (id, name, level) VALUES (?, ?, 1)", (cid, name))
    conn.commit()
    return cid


def _seed_transaction(conn, *, account_id, amount_cents, category_id=None, date=None,
                      is_payment=0, is_reviewed=1, is_active=1, use_type=None) -> str:
    tid = uuid.uuid4().hex
    conn.execute(
        """INSERT INTO transactions (id, account_id, amount_cents, date, description,
           category_id, is_payment, is_active, is_reviewed, use_type, source)
           VALUES (?, ?, ?, ?, 'test', ?, ?, ?, ?, ?, 'manual')""",
        (
            tid,
            account_id,
            amount_cents,
            date or (dt_date.today() - timedelta(days=7)).isoformat(),
            category_id,
            is_payment,
            is_active,
            is_reviewed,
            use_type,
        ),
    )
    conn.commit()
    return tid


def test_summary_empty_db(db_path: Path) -> None:
    """Summary on empty DB should return zeros and no errors."""
    with connect(db_path) as conn:
        result = summary_cmd.handle_summary(_ns(), conn)
    assert "data" in result
    assert "summary" in result
    assert "cli_report" in result
    data = result["data"]
    assert data["net_worth"] == 0
    assert data["liquid_cash"] == 0
    assert data["income_30d"] == 0
    assert data["expense_30d"] == 0
    assert data["unreviewed"] == 0
    assert data["uncategorized"] == 0


def test_summary_with_balances(db_path: Path) -> None:
    """Summary should reflect account balances."""
    with connect(db_path) as conn:
        _seed_account(conn, account_type="checking", balance_cents=1000000)
        _seed_account(conn, account_type="credit_card", balance_cents=-500000)
        result = summary_cmd.handle_summary(_ns(), conn)
    data = result["data"]
    assert data["liquid_cash"] == 10000.0
    assert data["total_debt"] == 5000.0
    assert data["net_worth"] == 5000.0


def test_summary_excludes_aliases(db_path: Path) -> None:
    """Aliased accounts should not be double-counted in balances."""
    with connect(db_path) as conn:
        plaid_id = _seed_account(conn, account_type="checking", balance_cents=1000000)
        hash_id = _seed_account(conn, account_type="checking", balance_cents=1000000, institution="Hash")
        conn.execute(
            "INSERT INTO account_aliases (hash_account_id, canonical_id) VALUES (?, ?)",
            (hash_id, plaid_id),
        )
        conn.commit()
        result = summary_cmd.handle_summary(_ns(), conn)
    # Only the non-aliased account should count
    assert result["data"]["liquid_cash"] == 10000.0


def test_summary_cash_flow(db_path: Path) -> None:
    """Income and expense should be computed correctly."""
    with connect(db_path) as conn:
        aid = _seed_account(conn, account_type="checking", balance_cents=0)
        cid = _seed_category(conn, "Dining")
        _seed_transaction(conn, account_id=aid, amount_cents=300000, category_id=cid)  # income
        _seed_transaction(conn, account_id=aid, amount_cents=-150000, category_id=cid)  # expense
        result = summary_cmd.handle_summary(_ns(), conn)
    data = result["data"]
    assert data["income_30d"] == 3000.0
    assert data["expense_30d"] == 1500.0
    assert data["savings_rate"] == pytest.approx(0.5)
    assert "line_items" not in data
    assert "row_ids" not in data
    assert "contributions" not in data


def test_summary_zero_income_guards(db_path: Path) -> None:
    """When income is 0, savings_rate and debt_to_income should be None."""
    with connect(db_path) as conn:
        aid = _seed_account(conn, account_type="checking", balance_cents=0)
        cid = _seed_category(conn, "Dining")
        _seed_transaction(conn, account_id=aid, amount_cents=-50000, category_id=cid)
        result = summary_cmd.handle_summary(_ns(), conn)
    data = result["data"]
    assert data["savings_rate"] is None
    assert data["debt_to_income"] is None


def test_summary_zero_expense_guard(db_path: Path) -> None:
    """When expense is 0, emergency_fund_months should be None."""
    with connect(db_path) as conn:
        _seed_account(conn, account_type="checking", balance_cents=1000000)
        result = summary_cmd.handle_summary(_ns(), conn)
    assert result["data"]["emergency_fund_months"] is None


def test_summary_view_filter(db_path: Path) -> None:
    """The --view flag should filter transactions by use_type."""
    with connect(db_path) as conn:
        aid = _seed_account(conn, account_type="checking", balance_cents=0)
        cid = _seed_category(conn, "Dining")
        tid = _seed_transaction(conn, account_id=aid, amount_cents=-100000, category_id=cid)
        conn.execute("UPDATE transactions SET use_type = 'Business' WHERE id = ?", (tid,))
        conn.commit()
        result_personal = summary_cmd.handle_summary(_ns(view="personal"), conn)
        result_business = summary_cmd.handle_summary(_ns(view="business"), conn)
    # Business txn should not appear in personal view
    assert result_personal["data"]["expense_30d"] == 0
    assert result_business["data"]["expense_30d"] == 1000.0


def test_summary_parser_registration() -> None:
    """The register function should add a 'summary' subparser."""
    import argparse
    parser = argparse.ArgumentParser()
    format_parent = argparse.ArgumentParser(add_help=False)
    format_parent.add_argument("--format", default="json")
    subs = parser.add_subparsers(dest="command")
    summary_cmd.register(subs, format_parent)
    args = parser.parse_args(["summary"])
    assert args.command == "summary"
    assert hasattr(args, "func")
    assert args.explain is False
    assert parser.parse_args(["summary", "--explain"]).explain is True


def test_summary_data_health_counts(db_path: Path) -> None:
    """Unreviewed and uncategorized counts should be accurate."""
    with connect(db_path) as conn:
        aid = _seed_account(conn, account_type="checking", balance_cents=0)
        cid = _seed_category(conn, "Dining")
        # Unreviewed + categorized
        _seed_transaction(conn, account_id=aid, amount_cents=-5000, category_id=cid, is_reviewed=0)
        # Reviewed + uncategorized
        _seed_transaction(conn, account_id=aid, amount_cents=-3000, category_id=None, is_reviewed=1)
        result = summary_cmd.handle_summary(_ns(), conn)
    assert result["data"]["unreviewed"] == 1
    assert result["data"]["uncategorized"] == 1


@pytest.mark.parametrize("as_dict", [False, True], ids=["namespace", "dict"])
@pytest.mark.parametrize("zero_transaction", [False, True], ids=["empty", "zero-only"])
def test_summary_explain_no_contributors(db_path: Path, as_dict: bool, zero_transaction: bool) -> None:
    args = {"view": "all", "explain": True} if as_dict else _ns(explain=True)
    with connect(db_path) as conn:
        if zero_transaction:
            aid = _seed_account(conn, balance_cents=12345)
            _seed_transaction(conn, account_id=aid, amount_cents=0)
        result = summary_cmd.handle_summary(args, conn)
    lines = result["data"]["line_items"]
    assert [line["line_number"] for line in lines] == ["income_30d", "expense_30d"]
    for line in lines:
        assert line["actual_cents"] == line["deductible_cents"] == 0
        assert line["row_ids"] == []
        assert line["contributions"] == []
        assert line["rule"]["source_table"] == "transactions"


@pytest.mark.parametrize("as_dict", [False, True], ids=["namespace", "dict"])
@pytest.mark.parametrize("view", ["all", "personal", "business"])
def test_summary_explain_cash_flow_predicates(db_path: Path, view: str, as_dict: bool) -> None:
    args = {"view": view, "explain": True} if as_dict else _ns(view=view, explain=True)
    with connect(db_path) as conn:
        aid = _seed_account(conn, balance_cents=999999)
        today = local_today()
        expected = {"income_30d": {}, "expense_30d": {}}
        for use_type, income, expense in (
            ("Personal", 12001, -3002),
            (None, 7003, -2004),
            ("Business", 23005, -8006),
        ):
            for amount, days in ((income, 30), (expense, 0)):
                row_id = _seed_transaction(
                    conn, account_id=aid, amount_cents=amount, use_type=use_type,
                    date=(today - timedelta(days=days)).isoformat(),
                )
                if view == "all" or (view == "personal" and use_type != "Business") or (
                    view == "business" and use_type == "Business"
                ):
                    metric = "income_30d" if amount > 0 else "expense_30d"
                    expected[metric][row_id] = abs(amount)
        for amount in (100, -100):
            for options in (
                {"date": (today - timedelta(days=31)).isoformat()},
                {"date": (today + timedelta(days=1)).isoformat()},
                {"is_active": 0},
                {"is_payment": 1},
            ):
                _seed_transaction(
                    conn, account_id=aid, amount_cents=amount,
                    use_type="Business" if view == "business" else "Personal", **options,
                )
        _seed_transaction(conn, account_id=aid, amount_cents=0)
        default = summary_cmd.handle_summary({"view": view}, conn)
        result = summary_cmd.handle_summary(args, conn)
        repeated = summary_cmd.handle_summary(args, conn)

    data = result["data"]
    assert {key: value for key, value in data.items() if key != "line_items"} == default["data"]
    assert result["summary"] == default["summary"]
    assert result["cli_report"] == default["cli_report"]
    assert data["line_items"] == repeated["data"]["line_items"]
    assert {line["line_number"] for line in data["line_items"]} == set(expected)
    for line in data["line_items"]:
        metric = line["line_number"]
        assert set(line) == {
            "line_number", "actual_cents", "deductible_cents", "row_ids", "rule", "contributions",
        }
        assert line["row_ids"] == sorted(expected[metric])
        assert line["actual_cents"] == line["deductible_cents"] == data[f"{metric}_cents"]
        assert line["actual_cents"] == sum(expected[metric].values())
        assert line["actual_cents"] == sum(item["actual_cents"] for item in line["contributions"])
        assert line["deductible_cents"] == sum(item["deductible_cents"] for item in line["contributions"])
        assert line["rule"]["source_table"] == "transactions"
        assert line["rule"]["view"] == view
        assert line["contributions"] == [
            {"row_id": row_id, "actual_cents": expected[metric][row_id],
             "deductible_cents": expected[metric][row_id]}
            for row_id in sorted(expected[metric])
        ]


def test_summary_explain_main_and_transaction_ids(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        aid = _seed_account(conn)
        income_id = _seed_transaction(conn, account_id=aid, amount_cents=25001)
        expense_id = _seed_transaction(conn, account_id=aid, amount_cents=-12002)
    assert main(["summary"]) == 0
    default = json.loads(capsys.readouterr().out)
    assert "line_items" not in default["data"]
    assert main(["summary", "--explain"]) == 0
    explained = json.loads(capsys.readouterr().out)
    assert explained["status"] == "success"
    assert explained["command"] == "summary"
    row_ids = [
        row_id for line in explained["data"]["line_items"] for row_id in line["row_ids"]
    ]
    assert set(row_ids) == {income_id, expense_id}
    assert main(["txn", "list", "--ids", ",".join(row_ids), "--fields", "id,amount_cents"]) == 0
    transactions = json.loads(capsys.readouterr().out)["data"]["transactions"]
    amounts = {row["id"]: row["amount_cents"] for row in transactions}
    assert amounts == {income_id: 25001, expense_id: -12002}
    for line in explained["data"]["line_items"]:
        assert line["actual_cents"] == sum(abs(amounts[row_id]) for row_id in line["row_ids"])


def test_transaction_date_span_empty_ledger_and_inactive_rows(db_path: Path) -> None:
    from finance_cli.commands.common import latest_transaction_date, transaction_date_span

    with connect(db_path) as conn:
        assert tuple(transaction_date_span(conn)) == (None, None, frozenset())
        assert latest_transaction_date(conn) is None
        aid = _seed_account(conn)
        _seed_transaction(conn, account_id=aid, amount_cents=-100, date="2026-01-10")
        _seed_transaction(conn, account_id=aid, amount_cents=-100, date="2026-03-05")
        _seed_transaction(conn, account_id=aid, amount_cents=-100, date="2025-12-01", is_active=0)
        _seed_transaction(conn, account_id=aid, amount_cents=-100, date="2026-04-01", is_active=0)
        # February has no active row: it is not a month with data.
        assert tuple(transaction_date_span(conn)) == ("2026-01-10", "2026-03-05", frozenset({"2026-01", "2026-03"}))
        assert latest_transaction_date(conn) == "2026-03-05"


def test_coverage_rule_month_and_trailing_window(db_path: Path) -> None:
    from finance_cli.commands.common import last_30d_covered, month_covered, transaction_date_span

    with connect(db_path) as conn:
        assert month_covered(transaction_date_span(conn), "2026-05") is False
        aid = _seed_account(conn)
        _seed_transaction(conn, account_id=aid, amount_cents=-100, date="2026-01-10")
        # A month holding only income is covered: its spending is a real $0.
        _seed_transaction(conn, account_id=aid, amount_cents=250000, date="2026-03-02")
        _seed_transaction(conn, account_id=aid, amount_cents=-100, date="2026-05-01")
        span = transaction_date_span(conn)
    assert month_covered(span, "2026-01") is True
    assert month_covered(span, "2026-03") is True
    assert month_covered(span, "2026-05") is True
    # Before the first transaction, after the last one, and a month between with no row at all.
    assert month_covered(span, "2025-12") is False
    assert month_covered(span, "2026-06") is False
    assert month_covered(span, "2026-02") is False
    today = dt_date(2026, 11, 27)
    assert last_30d_covered(None, today) is False
    assert last_30d_covered("2026-10-28", today) is True
    assert last_30d_covered("2026-10-27", today) is False


@pytest.mark.parametrize(
    ("days_ago", "covered"),
    [(None, False), (7, True), (45, False)],
    ids=["empty", "fresh", "stale"],
)
def test_summary_reports_freshness_and_30d_coverage(db_path: Path, days_ago: int | None, covered: bool) -> None:
    with connect(db_path) as conn:
        latest = None
        if days_ago is not None:
            latest = (local_today() - timedelta(days=days_ago)).isoformat()
            _seed_transaction(conn, account_id=_seed_account(conn), amount_cents=-100, date=latest)
        data = summary_cmd.handle_summary(_ns(), conn)["data"]
    assert data["latest_transaction_date"] == latest
    assert data["last_30d_covered"] is covered
