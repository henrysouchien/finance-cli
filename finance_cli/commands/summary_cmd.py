"""Financial health summary command."""

from __future__ import annotations

import sqlite3
from datetime import date
from typing import Any

from ..debt_calculator import compute_dashboard, load_debt_cards
from ..models import cents_to_dollars
from ..spending_analysis import essential_monthly_cents
from ..subscriptions import subscription_burn
from .common import (
    attach_explain,
    fmt_dollars,
    last_30d_covered,
    last_30d_start,
    latest_transaction_date,
    local_time_of_utc_stamp,
    local_today,
    use_type_filter,
)


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("summary", parents=[format_parent], help="Financial health dashboard")
    parser.add_argument("--view", choices=["personal", "business", "all"], default="all")
    parser.add_argument("--explain", action="store_true", help="Include contributing transaction rows for cash flow")
    parser.set_defaults(func=handle_summary, command_name="summary")


def _manual_loan_view_clause(view: str) -> str:
    if view == "personal":
        return "AND use_type = 'Personal'"
    if view == "business":
        return "AND use_type = 'Business'"
    return ""


def _query_balances(conn: sqlite3.Connection, view: str) -> dict[str, int]:
    """Query account balances by type, excluding aliases."""
    rows = conn.execute(
        """
        SELECT account_type,
               COALESCE(SUM(balance_current_cents), 0) AS total_cents
          FROM accounts a
         WHERE a.is_active = 1
           AND a.id NOT IN (SELECT hash_account_id FROM account_aliases)
         GROUP BY account_type
        """
    ).fetchall()

    liquid_cents = 0
    investment_cents = 0
    asset_cents = 0
    liability_cents = 0

    for row in rows:
        acct_type = str(row["account_type"] or "")
        total = int(row["total_cents"] or 0)
        if acct_type in {"checking", "savings"}:
            liquid_cents += total
            asset_cents += total
        elif acct_type == "investment":
            investment_cents += total
            asset_cents += total
        elif acct_type in {"credit_card", "loan"}:
            liability_cents += abs(total)
        else:
            # Unknown types counted as assets if positive
            if total > 0:
                asset_cents += total

    manual_loan_row = conn.execute(
        f"""
        SELECT COALESCE(SUM(current_balance_cents), 0) AS total_cents
          FROM manual_loans
         WHERE is_active = 1
           {_manual_loan_view_clause(view)}
        """
    ).fetchone()
    manual_loans_cents = int(manual_loan_row["total_cents"])
    liability_cents += manual_loans_cents

    return {
        "liquid_cash_cents": liquid_cents,
        "investment_cents": investment_cents,
        "asset_cents": asset_cents,
        "liability_cents": liability_cents,
        "manual_loans_cents": manual_loans_cents,
        "net_worth_cents": asset_cents - liability_cents,
    }


def _query_cash_flow(
    conn: sqlite3.Connection, view: str, today: date, *, explain: bool = False
) -> dict[str, Any]:
    """Calculate totals and optional provenance from the same 30-day cash-flow rows."""
    ut_filter = use_type_filter(view)
    columns = "t.id, t.amount_cents" if explain else "t.amount_cents"
    ordering = "ORDER BY t.id" if explain else ""
    date_from = last_30d_start(today)
    date_to = today.isoformat()
    rows = conn.execute(
        f"""
        SELECT {columns}
          FROM transactions t
         WHERE t.is_active = 1
           AND t.is_payment = 0
           AND t.date >= ?
           AND t.date <= ?
           {ut_filter}
           {ordering}
        """,
        (date_from, date_to),
    )
    totals = {"income_30d_cents": 0, "expense_30d_cents": 0}
    line_items = {}
    if explain:
        for metric, sign in (("income_30d", "> 0"), ("expense_30d", "< 0")):
            line_items[metric] = {
                "line_number": metric,
                "actual_cents": 0,
                "deductible_cents": 0,
                "row_ids": [],
                "rule": {
                    "kind": "cash_flow",
                    "source_table": "transactions",
                    "view": view,
                    "is_active": 1,
                    "is_payment": 0,
                    "date_from": date_from,
                    "date_to": date_to,
                    "amount_predicate": f"amount_cents {sign}",
                    "calculation": "sum(abs(amount_cents))",
                },
                "contributions": [],
            }
    for row in rows:
        amount = int(row["amount_cents"] or 0)
        if amount == 0:
            continue
        metric = "income_30d" if amount > 0 else "expense_30d"
        actual = abs(amount)
        totals[f"{metric}_cents"] += actual
        if explain:
            line_items[metric]["row_ids"].append(row["id"])
            line_items[metric]["contributions"].append({
                "row_id": row["id"],
                "actual_cents": actual,
                "deductible_cents": actual,
            })
    if explain:
        for metric, line in line_items.items():
            line["actual_cents"] = totals[f"{metric}_cents"]
            line["deductible_cents"] = line["actual_cents"]
        attach_explain(totals, list(line_items.values()), "line_items")
    return totals


def _query_recurring_obligations(conn: sqlite3.Connection) -> int:
    """Sum active recurring expense flows normalized to monthly."""
    rows = conn.execute(
        """
        SELECT amount_cents, frequency
          FROM recurring_flows
         WHERE is_active = 1
           AND flow_type = 'expense'
        """
    ).fetchall()
    total = 0
    for row in rows:
        total += _month_equivalent(int(row["amount_cents"]), row["frequency"])
    return total


def _month_equivalent(amount_cents: int, frequency: str) -> int:
    if frequency == "weekly":
        return int(round(amount_cents * 52 / 12))
    if frequency == "biweekly":
        return int(round(amount_cents * 26 / 12))
    if frequency == "monthly":
        return amount_cents
    if frequency == "quarterly":
        return int(round(amount_cents / 3))
    if frequency == "yearly":
        return int(round(amount_cents / 12))
    return amount_cents


def _query_debt_minimums(conn: sqlite3.Connection, view: str) -> tuple[int, bool]:
    """Monthly debt minimums and whether any is estimated.

    Cards and manual loans carry the debt calculator's per-account minimum (the statement
    minimum, or its estimate when the statement has none), the figure `debt dashboard` shows.
    Plaid student and mortgage liabilities, which the calculator does not load, add their
    stated minimums.
    """
    out_of_view_loans = {
        str(row["id"])
        for row in conn.execute("SELECT id FROM manual_loans WHERE is_active = 1").fetchall()
    } - {
        str(row["id"])
        for row in conn.execute(
            f"SELECT id FROM manual_loans WHERE is_active = 1 {_manual_loan_view_clause(view)}"
        ).fetchall()
    }
    dashboard = compute_dashboard(
        [card for card in load_debt_cards(conn) if card.card_id not in out_of_view_loans]
    )
    row = conn.execute(
        """
        SELECT COALESCE(SUM(COALESCE(minimum_payment_cents, next_monthly_payment_cents, 0)), 0) AS total_cents
          FROM liabilities
         WHERE is_active = 1
           AND liability_type != 'credit'
        """
    ).fetchone()
    estimated = any(card["min_payment_estimated"] for card in dashboard["cards"])
    return int(dashboard["total_min_payment_cents"]) + int(row["total_cents"]), estimated


def _query_data_health(conn: sqlite3.Connection) -> dict[str, Any]:
    """Count unreviewed and uncategorized transactions, plus freshness."""
    row = conn.execute(
        """
        SELECT COALESCE(SUM(CASE WHEN is_reviewed = 0 THEN 1 ELSE 0 END), 0) AS unreviewed,
               COALESCE(SUM(CASE WHEN category_id IS NULL THEN 1 ELSE 0 END), 0) AS uncategorized
          FROM transactions
         WHERE is_active = 1
        """
    ).fetchone()

    balance_row = conn.execute(
        """
        SELECT MAX(balance_updated_at) AS latest_balance_refresh
          FROM accounts
         WHERE is_active = 1
           AND id NOT IN (SELECT hash_account_id FROM account_aliases)
        """
    ).fetchone()

    return {
        "unreviewed": int(row["unreviewed"]),
        "uncategorized": int(row["uncategorized"]),
        "latest_transaction_date": latest_transaction_date(conn),
        "latest_balance_refresh": local_time_of_utc_stamp(balance_row["latest_balance_refresh"]) if balance_row else None,
    }


def _build_cli_report(data: dict[str, Any]) -> str:
    W = 26
    lines = ["Financial Health Summary", "=" * 40, ""]

    lines.append(f"  {'Net Worth:':<{W}s} {fmt_dollars(data['net_worth']):>12s}")
    lines.append(f"  {'Assets:':<{W}s} {fmt_dollars(data['assets']):>12s}")
    lines.append(f"  {'Liabilities:':<{W}s} {fmt_dollars(data['total_debt']):>12s}")
    lines.append("")

    lines.append("Cash & Investments:")
    lines.append(f"  {'Liquid Cash:':<{W}s} {fmt_dollars(data['liquid_cash']):>12s}")
    lines.append(f"  {'Investments:':<{W}s} {fmt_dollars(data['investments']):>12s}")
    lines.append(f"  {'Total Debt:':<{W}s} {fmt_dollars(data['total_debt']):>12s}")
    lines.append("")

    lines.append("Monthly Cash Flow (30d):")
    lines.append(f"  {'Income:':<{W}s} {fmt_dollars(data['income_30d']):>12s}")
    lines.append(f"  {'Expenses:':<{W}s} {fmt_dollars(data['expense_30d']):>12s}")
    sr = data.get("savings_rate")
    sr_str = f"{sr * 100:.0f}%" if sr is not None else "N/A"
    lines.append(f"  {'Savings Rate:':<{W}s} {sr_str:>12s}")
    lines.append("")

    lines.append("Risk Metrics:")
    dti = data.get("debt_to_income")
    dti_str = f"{dti:.2f}x" if dti is not None else "N/A"
    lines.append(f"  {'Debt-to-Income:':<{W}s} {dti_str:>12s}")
    em = data.get("emergency_fund_months")
    em_str = f"{em:.1f} months" if em is not None else "N/A"
    lines.append(f"  {'Emergency Fund:':<{W}s} {em_str:>12s}")
    lines.append("")

    lines.append(f"Fixed Monthly Obligations: {fmt_dollars(data['fixed_obligations'])}")
    lines.append(f"  {'Recurring Flows:':<{W}s} {fmt_dollars(data['recurring_flows']):>12s}")
    debt_min_label = "Debt Minimums (est.):" if data["debt_minimums_estimated"] else "Debt Minimums:"
    lines.append(f"  {debt_min_label:<{W}s} {fmt_dollars(data['debt_minimums']):>12s}")
    lines.append(f"  {'Subscriptions:':<{W}s} {fmt_dollars(data['subscriptions']):>12s}")
    lines.append("")

    lines.append("Data Health:")
    lines.append(f"  {'Unreviewed:':<{W}s} {data['unreviewed']:>12d}")
    lines.append(f"  {'Uncategorized:':<{W}s} {data['uncategorized']:>12d}")

    ltd = data.get("latest_transaction_date")
    if ltd:
        lines.append(f"  {'Latest Transaction:':<{W}s} {ltd:>12s}")
    lbr = data.get("latest_balance_refresh")
    if lbr:
        lines.append(f"  {'Last Balance Refresh:':<{W}s} {lbr[:10]:>12s}")

    return "\n".join(lines)


def handle_summary(args, conn: sqlite3.Connection) -> dict[str, Any]:
    """Financial health dashboard."""
    view = args.get("view", "all") if isinstance(args, dict) else getattr(args, "view", "all")
    explain = args.get("explain", False) if isinstance(args, dict) else getattr(args, "explain", False)

    today = local_today()
    balances = _query_balances(conn, view)
    cash_flow = _query_cash_flow(conn, view, today, explain=explain)
    recurring_cents = _query_recurring_obligations(conn)
    subs_cents = subscription_burn(conn, view=view)["monthly_burn_cents"]
    debt_min_cents, debt_min_estimated = _query_debt_minimums(conn, view)
    health = _query_data_health(conn)

    income_30d = cash_flow["income_30d_cents"]
    expense_30d = cash_flow["expense_30d_cents"]

    # Computed metrics with zero-denominator guards
    savings_rate = None
    if income_30d > 0:
        savings_rate = (income_30d - expense_30d) / income_30d

    debt_to_income = None
    if income_30d > 0:
        annual_income = income_30d * 12
        debt_to_income = balances["liability_cents"] / annual_income

    # Months of essentials (`spending_analysis.essential_monthly_cents`), the one emergency-fund definition.
    essential_monthly = essential_monthly_cents(
        conn,
        as_of=today,
        use_type={"personal": "Personal", "business": "Business"}.get(view),
    )
    emergency_fund_months = None
    if essential_monthly > 0:
        emergency_fund_months = balances["liquid_cash_cents"] / essential_monthly

    fixed_obligations_cents = recurring_cents + debt_min_cents + subs_cents

    data = {
        "net_worth": cents_to_dollars(balances["net_worth_cents"]),
        "net_worth_cents": balances["net_worth_cents"],
        "assets": cents_to_dollars(balances["asset_cents"]),
        "assets_cents": balances["asset_cents"],
        "total_debt": cents_to_dollars(balances["liability_cents"]),
        "total_debt_cents": balances["liability_cents"],
        "manual_loans": cents_to_dollars(balances["manual_loans_cents"]),
        "manual_loans_cents": balances["manual_loans_cents"],
        "liquid_cash": cents_to_dollars(balances["liquid_cash_cents"]),
        "liquid_cash_cents": balances["liquid_cash_cents"],
        "investments": cents_to_dollars(balances["investment_cents"]),
        "investments_cents": balances["investment_cents"],
        "income_30d": cents_to_dollars(income_30d),
        "income_30d_cents": income_30d,
        "expense_30d": cents_to_dollars(expense_30d),
        "expense_30d_cents": expense_30d,
        "savings_rate": savings_rate,
        "debt_to_income": debt_to_income,
        "emergency_fund_months": emergency_fund_months,
        "recurring_flows": cents_to_dollars(recurring_cents),
        "recurring_flows_cents": recurring_cents,
        "debt_minimums": cents_to_dollars(debt_min_cents),
        "debt_minimums_cents": debt_min_cents,
        "debt_minimums_estimated": debt_min_estimated,
        "subscriptions": cents_to_dollars(subs_cents),
        "subscriptions_cents": subs_cents,
        "fixed_obligations": cents_to_dollars(fixed_obligations_cents),
        "fixed_obligations_cents": fixed_obligations_cents,
        "unreviewed": health["unreviewed"],
        "uncategorized": health["uncategorized"],
        "latest_transaction_date": health["latest_transaction_date"],
        "last_30d_covered": last_30d_covered(health["latest_transaction_date"], today),
        "latest_balance_refresh": health["latest_balance_refresh"],
    }
    if explain:
        data["line_items"] = cash_flow["line_items"]

    return {
        "data": data,
        "summary": {
            "net_worth": data["net_worth"],
            "savings_rate": savings_rate,
            "fixed_obligations": data["fixed_obligations"],
        },
        "cli_report": _build_cli_report(data),
    }
