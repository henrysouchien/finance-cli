from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
import sqlite3
import statistics
from typing import Optional

from ..commands.common import month_complete, transaction_date_span


_VALID_VIEWS = frozenset({"personal", "business", "all"})

# How long a dismissed recommendation stays away (the Dashboard's "Dismiss ... for 30 days").
DISMISSAL_WINDOW = timedelta(days=30)


def _parse_iso_date(value: Optional[str]) -> Optional[date]:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw[:10])
    except ValueError:
        return None


def _view_use_type_clause(view: str) -> str:
    """SQL WHERE-clause fragment that matches CLI view semantics.

    ``personal`` -> ``use_type = 'Personal' OR use_type IS NULL`` (NULL is
    treated as personal in CLI view defaults). ``business`` -> only Business
    rows. ``all`` -> no use_type filter.
    """
    if view == "personal":
        return "AND (use_type = 'Personal' OR use_type IS NULL)"
    if view == "business":
        return "AND use_type = 'Business'"
    return ""


def data_quality_gap_ratio(
    conn: sqlite3.Connection,
    *,
    view: str = "personal",
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
) -> dict:
    """Categorization-gap ratio for a window + view.

    Counting semantics: union. A transaction is counted in the numerator if
    EITHER ``category_id IS NULL`` OR ``is_reviewed = 0``; adding the two
    counts separately would double-count rows that are both. Denominator is
    total active transactions in the window scoped to ``view``.

    Args:
        conn: SQLite connection.
        view: ``"personal"`` (default), ``"business"``, or ``"all"``.
        date_from: ISO date inclusive lower bound. Default = today - 90d.
        date_to: ISO date inclusive upper bound. Default = today.

    Returns:
        ``{gap_ratio: float, uncat_or_unreviewed_count: int, total_count:
        int, window_days: int, date_from, date_to, view}``. ``gap_ratio`` is
        0.0 when no transactions are in the window.

    Raises:
        ValueError if ``view`` is not in the allowed set or if
        ``date_from > date_to``.
    """
    if view not in _VALID_VIEWS:
        raise ValueError(f"view must be one of {sorted(_VALID_VIEWS)}; got {view!r}")

    end_date = _parse_iso_date(date_to) or date.today()
    start_date = _parse_iso_date(date_from) or (end_date - timedelta(days=90))
    if start_date > end_date:
        raise ValueError("date_from must be <= date_to")

    clause = _view_use_type_clause(view)
    total_row = conn.execute(
        f"""
        SELECT COUNT(*) AS total_count
          FROM transactions
         WHERE is_active = 1
           AND date >= ?
           AND date <= ?
           {clause}
        """,
        (start_date.isoformat(), end_date.isoformat()),
    ).fetchone()
    total_count = int(total_row["total_count"] or 0) if total_row is not None else 0

    gap_row = conn.execute(
        f"""
        SELECT COUNT(*) AS gap_count
          FROM transactions
         WHERE is_active = 1
           AND date >= ?
           AND date <= ?
           AND (category_id IS NULL OR is_reviewed = 0)
           {clause}
        """,
        (start_date.isoformat(), end_date.isoformat()),
    ).fetchone()
    gap_count = int(gap_row["gap_count"] or 0) if gap_row is not None else 0

    gap_ratio = 0.0
    if total_count > 0:
        gap_ratio = float(gap_count) / float(total_count)

    return {
        "gap_ratio": gap_ratio,
        "uncat_or_unreviewed_count": gap_count,
        "total_count": total_count,
        "window_days": (end_date - start_date).days,
        "date_from": start_date.isoformat(),
        "date_to": end_date.isoformat(),
        "view": view,
    }


def expense_filter_clause(
    *,
    txn_alias: str = "t",
    category_alias: str = "c",
    use_type: str | None = None,
) -> str:
    """WHERE clause for spending rows; the category join may be a LEFT JOIN.

    An uncategorized outflow (no category row) is spending like any other, as it is in the
    month's spending total; a sum of spending LEFT JOINs categories so it counts.
    """
    clauses = [
        f"{txn_alias}.amount_cents < 0",
        f"{txn_alias}.is_payment = 0",
        f"{txn_alias}.is_active = 1",
        f"COALESCE({category_alias}.is_income, 0) = 0",
    ]
    if use_type == "Business":
        clauses.append(f"{txn_alias}.use_type = 'Business'")
    elif use_type == "Personal":
        clauses.append(f"({txn_alias}.use_type = 'Personal' OR {txn_alias}.use_type IS NULL)")
    return " AND ".join(clauses)


def bounded_whole_percent(numerator: int, denominator: int) -> int:
    """Return a display percent without exact all/none claims for partial shares."""
    try:
        num = int(numerator)
        den = int(denominator)
    except (TypeError, ValueError):
        return 0
    if den <= 0 or num <= 0:
        return 0
    if num >= den:
        return 100
    pct = int(
        (Decimal(num) * Decimal(100) / Decimal(den)).quantize(
            Decimal("1"), rounding=ROUND_HALF_UP
        )
    )
    return min(99, max(1, pct))


def _first_day_n_months_back(end_of_last_complete_month: date, months: int) -> date:
    start = end_of_last_complete_month.replace(day=1)
    for _ in range(int(months) - 1):
        start = (start - timedelta(days=1)).replace(day=1)
    return start


def trailing_month_keys(as_of: date, months: int) -> list[str]:
    """``YYYY-MM`` keys of the ``months`` complete calendar months before ``as_of``, oldest first."""
    end_of_last_complete_month = as_of.replace(day=1) - timedelta(days=1)
    cursor = _first_day_n_months_back(end_of_last_complete_month, months)
    keys: list[str] = []
    while cursor <= end_of_last_complete_month:
        keys.append(cursor.strftime("%Y-%m"))
        cursor = (cursor.replace(day=28) + timedelta(days=4)).replace(day=1)
    return keys


def complete_month_keys(conn: sqlite3.Connection, months: Sequence[str], *, as_of: date) -> list[str]:
    """The subset of ``months`` the ledger's data completes as of ``as_of`` (``commands.common.month_complete``).

    A month outside the ledger's span is missing data, not a zero month, and a
    month the data stops partway through is not a whole month: period averages,
    comparisons and streaks count only complete months.
    """
    span = transaction_date_span(conn)
    return [month for month in months if month_complete(span, month, as_of)]


def trailing_avg_expenses_cents(
    conn: sqlite3.Connection,
    months: int,
    *,
    as_of: date | None = None,
    use_type: str | None = None,
) -> int | None:
    """Average monthly expenses over the complete months of the ``months`` calendar months before ``as_of``.

    None when no month of the window is complete: the average is unknown, not zero.
    """
    months = int(months)
    if months < 1:
        raise ValueError("months must be >= 1")
    as_of = as_of or date.today()
    complete_months = complete_month_keys(conn, trailing_month_keys(as_of, months), as_of=as_of)
    if not complete_months:
        return None
    placeholders = ",".join("?" for _ in complete_months)
    row = conn.execute(
        f"""
        SELECT COALESCE(SUM(ABS(t.amount_cents)), 0) AS total_cents
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE {expense_filter_clause(use_type=use_type)}
           AND substr(t.date, 1, 7) IN ({placeholders})
        """,
        tuple(complete_months),
    ).fetchone()
    total_cents = int(row["total_cents"] or 0)
    return int((Decimal(total_cents) / Decimal(len(complete_months))).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def income_by_stream(
    conn: sqlite3.Connection,
    months: int,
    *,
    as_of: date | None = None,
) -> list[dict[str, int | str]]:
    months = int(months)
    if months < 1:
        raise ValueError("months must be >= 1")
    as_of = as_of or date.today()
    end_of_last_complete_month = as_of.replace(day=1) - timedelta(days=1)
    start_of_window = _first_day_n_months_back(end_of_last_complete_month, months)
    rows = conn.execute(
        """
        SELECT substr(t.date, 1, 7) AS month,
               c.name AS stream,
               COALESCE(SUM(t.amount_cents), 0) AS total_cents
          FROM transactions t
          JOIN categories c ON c.id = t.category_id
         WHERE c.is_income = 1
           AND t.is_active = 1
           AND t.is_payment = 0
           AND t.amount_cents > 0
           AND t.date >= ?
           AND t.date <= ?
         GROUP BY substr(t.date, 1, 7), c.name
         ORDER BY month, stream
        """,
        (start_of_window.isoformat(), end_of_last_complete_month.isoformat()),
    ).fetchall()
    return [
        {
            "month": str(row["month"]),
            "stream": str(row["stream"]),
            "total_cents": int(row["total_cents"] or 0),
        }
        for row in rows
    ]


def trailing_monthly_saving_cents(conn: sqlite3.Connection, months: int, *, as_of: date) -> int | None:
    """Average monthly income minus average monthly spending over the complete months of the window.

    The pace money builds at: what a goal grows by per month. None when no month of the window is
    complete (both averages are unknown, not zero).
    """
    expense_cents = trailing_avg_expenses_cents(conn, months, as_of=as_of)
    if expense_cents is None:
        return None
    complete_months = complete_month_keys(conn, trailing_month_keys(as_of, months), as_of=as_of)
    income_cents = sum(
        int(row["total_cents"])
        for row in income_by_stream(conn, months=months, as_of=as_of)
        if row["month"] in complete_months
    )
    return int(
        (Decimal(income_cents) / Decimal(len(complete_months)) - Decimal(expense_cents)).quantize(
            Decimal("1"),
            rounding=ROUND_HALF_UP,
        )
    )


# Income-history sufficiency, shared by the income-shock and DTI patterns: a
# baseline of monthly income needs income in at least this many of its months,
# and a month is complete enough to judge only when its income-transaction count
# reaches this fraction of the baseline's median monthly count.
INCOME_BASELINE_MIN_MONTHS = 6
INCOME_TX_COMPLETENESS_FRACTION = Decimal("0.50")


def monthly_income(conn: sqlite3.Connection, months: Sequence[str]) -> list[tuple[int, int]]:
    """Return ``(income_cents, income_tx_count)`` for each ``YYYY-MM`` key, in order.

    Income is positive, non-payment, active transactions in income categories.
    """
    if not months:
        return []
    placeholders = ",".join("?" for _ in months)
    rows = conn.execute(
        f"""
        SELECT substr(t.date, 1, 7) AS month,
               COALESCE(SUM(t.amount_cents), 0) AS income_cents,
               COUNT(*) AS tx_count
          FROM transactions t
          JOIN categories c ON c.id = t.category_id
         WHERE c.is_income = 1
           AND t.is_active = 1
           AND t.is_payment = 0
           AND t.amount_cents > 0
           AND substr(t.date, 1, 7) IN ({placeholders})
         GROUP BY substr(t.date, 1, 7)
        """,
        tuple(months),
    ).fetchall()
    by_month = {str(row["month"]): (int(row["income_cents"] or 0), int(row["tx_count"] or 0)) for row in rows}
    return [by_month.get(month, (0, 0)) for month in months]


@dataclass(frozen=True)
class IncomeBaseline:
    income_cents: tuple[int, ...]
    tx_counts: tuple[int, ...]
    median_income_cents: int
    median_tx_count: float

    def tx_count_complete(self, tx_count: int) -> bool:
        """True when a month with ``tx_count`` income transactions is complete enough to judge."""
        if self.median_tx_count <= 0:
            return True
        return Decimal(tx_count) >= Decimal(self.median_tx_count) * INCOME_TX_COMPLETENESS_FRACTION


def income_baseline(conn: sqlite3.Connection, months: Sequence[str]) -> IncomeBaseline | None:
    """Monthly income over ``months``, or None when too few of them carry income.

    ``median_income_cents`` is the median over months with income;
    ``median_tx_count`` is the median monthly income-transaction count over all
    of ``months``.
    """
    totals = monthly_income(conn, months)
    income_cents = tuple(cents for cents, _ in totals)
    nonzero = [cents for cents in income_cents if cents > 0]
    if len(nonzero) < INCOME_BASELINE_MIN_MONTHS:
        return None
    tx_counts = tuple(count for _, count in totals)
    return IncomeBaseline(
        income_cents=income_cents,
        tx_counts=tx_counts,
        median_income_cents=int(statistics.median(nonzero)),
        median_tx_count=float(statistics.median(tx_counts)),
    )


def card_paydown_advice_open(conn: sqlite3.Connection, *, account_id: str, now: datetime) -> bool:
    """Whether "pay down this card" may be offered for ``account_id``.

    Closed while the card carries an active paydown flag, and for ``DISMISSAL_WINDOW`` after the
    user dismisses that advice. More than one pattern gives it (D-5, W-3's debt option), each as a
    ``flag_card_for_paydown`` action on the card; a dismissal of any of them answers all of them.
    """
    flagged = conn.execute(
        """
        SELECT 1
          FROM card_paydown_flags
         WHERE account_id = ?
           AND status = 'active'
         LIMIT 1
        """,
        (account_id,),
    ).fetchone()
    if flagged is not None:
        return False
    dismissed = conn.execute(
        """
        SELECT 1
          FROM intervention_log
         WHERE user_action = 'dismissed'
           AND acted_at > ?
           AND surface <> 'cli'
           AND json_extract(payload, '$.action.tool') = 'flag_card_for_paydown'
           AND json_extract(payload, '$.action.params.account_id') = ?
         LIMIT 1
        """,
        ((now - DISMISSAL_WINDOW).strftime("%Y-%m-%d %H:%M:%S"), account_id),
    ).fetchone()
    return dismissed is None
