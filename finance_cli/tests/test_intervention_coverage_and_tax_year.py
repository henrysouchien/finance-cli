"""Insights on new, stale and multi-year ledgers (w-81c693, w-927b2e).

Each test builds a small synthetic ledger and asserts what the user would read:
a tax figure equal to the ledger, no finding computed from a month the ledger
has no data for, and no comparison that needs a second debt.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from pathlib import Path

import pytest

from finance_cli.category_seed import seed_canonical_categories
from finance_cli.commands.common import get_category_id_by_name
from finance_cli.db import connect, initialize_database, seed_schedule_c_map_for_year
from finance_cli.interventions.cash_flow import evaluate_c1_forward_burn
from finance_cli.interventions.context import build_context
from finance_cli.interventions.income import evaluate_i1_income_slowdown
from finance_cli.interventions.tax import evaluate_t2_untagged_business_deductions
from finance_cli.recommendation_surfaces import enrich_debt_dashboard_surface

NOW = datetime(2026, 11, 28, 12, 0, 0)


@pytest.fixture()
def conn(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as connection:
        seed_canonical_categories(connection, dry_run=False)
        connection.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, balance_current_cents, is_active)"
            " VALUES ('chk', 'Synthetic Bank', 'Checking', 'checking', NULL, 1)"
        )
        connection.commit()
        yield connection


def _txn(conn, day: str, category: str, amount_cents: int, description: str = "SYNTHETIC MERCHANT") -> None:
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, date, description, amount_cents, category_id,
                                  is_active, is_payment, use_type, source)
        VALUES (?, 'chk', ?, ?, ?, ?, 1, 0, 'Personal', 'manual')
        """,
        (uuid.uuid4().hex, day, description, amount_cents, get_category_id_by_name(conn, category)),
    )
    conn.commit()


def test_tax_deduction_insight_counts_each_transaction_once_with_two_map_years(conn) -> None:
    for year in (2025, 2026):
        seed_schedule_c_map_for_year(conn, tax_year=year)
    for month in ("03", "04", "05"):
        _txn(conn, f"2026-{month}-02", "Rent", -180_000)

    intervention = evaluate_t2_untagged_business_deductions(conn, build_context(conn, now=NOW))

    ledger = conn.execute(
        """
        SELECT COUNT(*), -SUM(t.amount_cents) FROM transactions t
          JOIN categories c ON c.id = t.category_id
         WHERE c.name = 'Rent' AND substr(t.date, 1, 4) = '2026'
        """
    ).fetchone()
    assert (ledger[0], ledger[1]) == (3, 540_000)
    assert intervention is not None
    assert intervention.headline.startswith("$5,400.00 in Rent this year")
    assert intervention.detail_bullets[0].startswith("3 transactions matched")
    assert intervention.dollar_impact_cents == 540_000


def test_new_ledger_has_no_burn_date_without_history_or_a_known_balance(conn) -> None:
    # Only current-month activity and a checking balance nobody has recorded.
    _txn(conn, "2026-11-01", "Income: Salary", 420_000)
    for day in ("03", "06", "10", "15"):
        _txn(conn, f"2026-11-{day}", "Groceries", -6_000)

    ctx = build_context(conn, now=NOW)

    assert ctx.trailing_3mo_avg_expense_cents is None
    assert ctx.fallback_goal.target_cents is None
    assert evaluate_c1_forward_burn(conn, ctx) is None


def test_stale_ledger_buffer_averages_only_months_with_data(conn) -> None:
    # Data April through September; today is late November.
    for month in ("04", "05", "06", "07", "08", "09"):
        _txn(conn, f"2026-{month}-05", "Groceries", -100_000)

    ctx = build_context(conn, now=NOW)

    # The 3-month window is Aug-Oct; October has no data, so the average is Aug-Sep, not (Aug+Sep)/3.
    assert ctx.trailing_3mo_avg_expense_cents == 100_000


def test_stale_ledger_reports_no_income_drop(conn) -> None:
    for month in ("04", "05", "06", "07", "08", "09"):
        _txn(conn, f"2026-{month}-01", "Income: Salary", 420_000)
        _txn(conn, f"2026-{month}-05", "Groceries", -10_000)

    assert evaluate_i1_income_slowdown(conn, build_context(conn, now=NOW)) is None


def test_income_drop_still_reported_when_the_month_has_data(conn) -> None:
    for month in ("05", "06", "07", "08", "09", "10", "11"):
        _txn(conn, f"2026-{month}-05", "Groceries", -10_000)
        if month != "10":
            _txn(conn, f"2026-{month}-01", "Income: Salary", 420_000)

    intervention = evaluate_i1_income_slowdown(conn, build_context(conn, now=NOW))

    assert intervention is not None
    assert "$0.00 in 2026-10, vs $4,200.00/mo over the prior three months. 100% drop." in intervention.headline


def test_single_debt_insight_makes_no_apr_spread_claim() -> None:
    enriched = enrich_debt_dashboard_surface(
        {
            "cards": [{"apr": 24.99, "card_id": "card-1", "label": "Synthetic Card 8821", "monthly_interest_cents": 3_000}],
            "total_balance_cents": 145_000,
            "total_monthly_interest_cents": 3_000,
            "weighted_avg_apr": 24.99,
        }
    )

    insight = enriched["debt_insight"]
    text = " ".join([insight["text"], *insight["bullets"]])
    assert "spread" not in text
    assert "avalanche" not in text
    assert "Synthetic Card 8821 at 24.99% APR" in insight["text"]
