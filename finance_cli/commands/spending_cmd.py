"""Spending trends command."""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from datetime import date, timedelta
from typing import Any

from ..analytics import log_event
from ..db import _connected_main_db_path
from ..models import cents_to_dollars
from .common import (
    fmt_dollars,
    month_comparison,
    month_completeness,
    month_covered,
    month_pace_ready,
    months_of_history,
    transaction_date_span,
    use_type_filter,
)


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("spending", parents=[format_parent], help="Spending analysis")
    spending_sub = parser.add_subparsers(dest="spending_command", required=True)

    p_trends = spending_sub.add_parser("trends", parents=[format_parent], help="Monthly spending trends")
    p_trends.add_argument("--months", type=int, default=6)
    p_trends.add_argument("--view", choices=["personal", "business", "all"], default="all")
    p_trends.add_argument(
        "--category",
        dest="categories",
        action="append",
        help="Restrict trends to a category name; repeat for multiple categories",
    )
    p_trends.set_defaults(func=handle_trends, command_name="spending.trends")


def _trend_indicator(last_month_cents: int, prior_avg_cents: float) -> str:
    """Compare last month to average of prior months.

    Returns up-arrow if >110%, down-arrow if <90%, right-arrow otherwise.
    """
    if prior_avg_cents == 0:
        return "\u2192"  # no prior data
    ratio = last_month_cents / prior_avg_cents
    if ratio > 1.10:
        return "\u2191"
    if ratio < 0.90:
        return "\u2193"
    return "\u2192"


def _build_month_keys(months: int, today: date) -> list[str]:
    """Return list of YYYY-MM keys for the last N months (inclusive of current)."""
    keys: list[str] = []
    for i in range(months - 1, -1, -1):
        # Walk backwards i months from today
        d = today.replace(day=1)
        for _ in range(i):
            d = (d - timedelta(days=1)).replace(day=1)
        key = d.strftime("%Y-%m")
        if key not in keys:
            keys.append(key)
    return keys


def _month_label(ym: str) -> str:
    """Convert YYYY-MM to short month name (e.g. 'Jan')."""
    try:
        parts = ym.split("-")
        month_num = int(parts[1])
        names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                 "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        return names[month_num - 1]
    except (IndexError, ValueError):
        return ym


def _normalize_category_filter(raw: Any) -> list[str]:
    if raw is None:
        return []
    values = raw if isinstance(raw, (list, tuple, set)) else [raw]
    categories: list[str] = []
    for value in values:
        if value is None:
            continue
        for part in str(value).split(","):
            category = part.strip()
            if category:
                categories.append(category)
    return categories


def handle_trends(args, conn: sqlite3.Connection) -> dict[str, Any]:
    """Monthly spending trends by category."""
    months = max(1, getattr(args, "months", 6))
    view = getattr(args, "view", "all")
    ut_filter = use_type_filter(view)
    category_filter = _normalize_category_filter(getattr(args, "categories", None))
    category_filter_set = {category.casefold() for category in category_filter}

    today = date.today()
    month_keys = _build_month_keys(months, today)
    start_date = month_keys[0] + "-01"
    # A month outside the ledger's span (before its first or after its last
    # transaction) has no data, not zero spend: its figure is null. A month the
    # data stops partway through keeps its own figure, labelled "through <date>".
    # Neither is compared, trended or averaged: those use complete months only
    # (``common.month_complete``); ``month_notes`` says so for each such month.
    # A trend compares the newest month with earlier complete months, so it
    # needs the newest month complete.
    span = transaction_date_span(conn)
    latest_date = span[1]
    completeness = month_completeness(span, month_keys, today)
    complete_months = completeness["complete_months"]
    covered_months = {month for month in month_keys if month_covered(span, month)}
    current_period_covered = month_keys[-1] in covered_months
    current_period_complete = month_keys[-1] in complete_months
    prior_complete_months = [m for m in complete_months if m != month_keys[-1]]
    has_trend = current_period_complete and bool(prior_complete_months)
    # A month-over-month figure needs the month before the newest one complete too.
    prior_period_complete = len(month_keys) >= 2 and month_keys[-2] in complete_months

    rows = conn.execute(
        f"""
        SELECT COALESCE(c.name, 'Uncategorized') AS category,
               strftime('%Y-%m', t.date) AS month,
               COALESCE(SUM(ABS(t.amount_cents)), 0) AS total_cents
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.is_active = 1
           AND t.is_payment = 0
           AND t.amount_cents < 0
           AND t.date >= ?
           {ut_filter}
         GROUP BY COALESCE(c.name, 'Uncategorized'), strftime('%Y-%m', t.date)
         ORDER BY COALESCE(c.name, 'Uncategorized'), month
        """,
        (start_date,),
    ).fetchall()

    # Build pivot: category -> {month -> cents}
    pivot: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in rows:
        cat = row["category"]
        if category_filter_set and str(cat).casefold() not in category_filter_set:
            continue
        m = row["month"]
        if m in month_keys:
            pivot[cat][m] = int(row["total_cents"])

    # Sort categories by total spend descending
    cat_totals = {cat: sum(months_data.values()) for cat, months_data in pivot.items()}
    sorted_cats = sorted(cat_totals, key=lambda c: cat_totals[c], reverse=True)

    # Build output rows
    categories_out: list[dict[str, Any]] = []
    grand_totals: dict[str, int] = defaultdict(int)

    for cat in sorted_cats:
        month_values = {m: pivot[cat].get(m, 0) if m in covered_months else None for m in month_keys}
        for m, v in month_values.items():
            if v is not None:
                grand_totals[m] += v

        # Compute trend
        trend = None
        if has_trend:
            last_val = month_values.get(month_keys[-1], 0)
            prior_months = [month_values[m] for m in prior_complete_months if month_values[m] > 0]
            prior_avg = sum(prior_months) / len(prior_months) if prior_months else 0
            trend = _trend_indicator(last_val, prior_avg)

        # With no complete month there is no average: null, never $0.
        avg_cents = (
            int(round(sum(month_values[m] for m in complete_months) / len(complete_months)))
            if complete_months
            else None
        )

        cat_row = {
            "category": cat,
            "months": {m: None if v is None else cents_to_dollars(v) for m, v in month_values.items()},
            "months_cents": month_values,
            "average": None if avg_cents is None else cents_to_dollars(avg_cents),
            "average_cents": avg_cents,
            "trend": trend,
        }
        categories_out.append(cat_row)

    # Grand total row
    grand_trend = None
    if has_trend:
        grand_last = grand_totals.get(month_keys[-1], 0)
        grand_prior = [grand_totals.get(m, 0) for m in prior_complete_months if grand_totals.get(m, 0) > 0]
        grand_prior_avg = sum(grand_prior) / len(grand_prior) if grand_prior else 0
        grand_trend = _trend_indicator(grand_last, grand_prior_avg)
    grand_avg = (
        int(round(sum(grand_totals.get(m, 0) for m in complete_months) / len(complete_months)))
        if complete_months
        else None
    )

    data = {
        # The answer to "this month vs last month", read before any series (``common.month_comparison``).
        "this_month_vs_last": (
            month_comparison(
                span,
                month_keys[-1],
                month_keys[-2],
                {m: grand_totals[m] if m in covered_months else None for m in month_keys},
                today,
                {row["category"]: row["months_cents"] for row in categories_out},
            )
            if len(month_keys) >= 2
            else None
        ),
        "months": month_keys,
        "categories": categories_out,
        "totals": {m: cents_to_dollars(grand_totals[m]) if m in covered_months else None for m in month_keys},
        "totals_cents": {m: grand_totals[m] if m in covered_months else None for m in month_keys},
        "grand_average": None if grand_avg is None else cents_to_dollars(grand_avg),
        "grand_trend": grand_trend,
        "category_filter": category_filter,
        "latest_transaction_date": latest_date,
        "current_period_covered": current_period_covered,
        "current_period_complete": current_period_complete,
        "current_period_pace_ready": month_pace_ready(span, month_keys[-1], today),
        "prior_period_complete": prior_period_complete,
        **completeness,
        "months_of_history": months_of_history(span),
    }
    log_event(_connected_main_db_path(conn), "feature.spending_trends_viewed")

    return {
        "data": data,
        "summary": {"total_categories": len(categories_out), "months": len(month_keys)},
        "cli_report": _build_cli_report(data, month_keys, categories_out, grand_avg, grand_trend),
    }


def _fmt_month_cents(cents: int | None) -> str:
    """A month's figure; a month with no data reads as a dash, never $0.00."""
    return "—" if cents is None else fmt_dollars(cents_to_dollars(cents))


def _build_cli_report(
    data: dict,
    month_keys: list[str],
    categories: list[dict],
    grand_avg: int | None,
    grand_trend: str | None,
) -> str:
    if not categories:
        return "No spending data for the requested period."

    cat_w = 28
    partial_labels = data["partial_month_labels"]
    totals_cents = data["totals_cents"]
    labels = [_month_label(m) + ("*" if m in partial_labels else "") for m in month_keys]
    value_widths: list[int] = [len(label) for label in labels]
    value_widths.append(len("Avg"))
    for cat_row in categories:
        value_widths.extend(len(_fmt_month_cents(cat_row["months_cents"][m])) for m in month_keys)
        value_widths.append(len(_fmt_month_cents(cat_row["average_cents"])))
    value_widths.extend(len(_fmt_month_cents(totals_cents[m])) for m in month_keys)
    value_widths.append(len(_fmt_month_cents(grand_avg)))
    col_w = max(9, max(value_widths, default=0) + 1)

    header = f"{'':>{cat_w}s}"
    for lbl in labels:
        header += f"{lbl:>{col_w}s}"
    header += f"{'Avg':>{col_w}s}  Trend"

    lines = [f"Spending Trends (last {len(month_keys)} months)", header]

    for cat_row in categories:
        line = f"{cat_row['category'][:cat_w]:<{cat_w}s}"
        for m in month_keys:
            line += f"{_fmt_month_cents(cat_row['months_cents'][m]):>{col_w}s}"
        line += f"{_fmt_month_cents(cat_row['average_cents']):>{col_w}s}  {cat_row['trend'] or '—'}"
        lines.append(line)

    # Total row
    sep = "-" * len(lines[1])
    lines.append(sep)
    total_line = f"{'TOTAL':<{cat_w}s}"
    for m in month_keys:
        total_line += f"{_fmt_month_cents(totals_cents[m]):>{col_w}s}"
    total_line += f"{_fmt_month_cents(grand_avg):>{col_w}s}  {grand_trend or '—'}"
    lines.append(total_line)
    if data["month_notes"]:
        lines.append("Avg and Trend use complete months only; — is a month with no data.")
    for month, note in data["month_notes"].items():
        lines.append(f"{'* ' if month in partial_labels else ''}{note}")

    return "\n".join(lines)
