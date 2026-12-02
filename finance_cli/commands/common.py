"""Shared CLI helpers and JSON envelope utilities."""

from __future__ import annotations

import calendar
import json
import sqlite3
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any, NamedTuple

from .. import __version__
from ..advisory.tax_tables import default_year
from ..exceptions import ValidationError
from ..models import cents_to_dollars


# Statuses a handler may return without raising. "partial_error" keeps the
# full data payload in the envelope but exits nonzero. "not_saved" is a commit
# that could not save (its approved preview is gone): the data is a fresh
# preview carrying the next step, and the command exits nonzero. "not_ready" is a
# check that found a FAIL: the full report stays in the envelope and the command exits nonzero.
HANDLER_STATUSES = {"success", "partial_error", "not_saved", "not_ready"}


def success_envelope(
    command: str,
    data: dict,
    summary: dict | None = None,
    cli_report: str | None = None,
    status: str = "success",
) -> dict:
    if status not in HANDLER_STATUSES:
        raise ValueError(f"Invalid handler status {status!r}; allowed: {sorted(HANDLER_STATUSES)}")
    payload = {
        "status": status,
        "command": command,
        "version": __version__,
        "data": data,
        "summary": summary or {},
    }
    if cli_report:
        payload["cli_report"] = cli_report
    return payload


def attach_explain(result: dict, rows: Sequence[Mapping[str, Any]], key: str) -> dict:
    """Attach existing rollup rows with deterministic, unique contributing IDs.

    ``key`` names the output collection (for example, ``line_items``). The
    rollup owner supplies amounts, rules and contributions; this helper never
    recalculates them or changes their sign or rounding.
    """
    result[key] = [
        {**row, "row_ids": sorted(set(row.get("row_ids", ())))}
        for row in rows
    ]
    return result


def error_envelope(
    command: str,
    message: str,
    cli_report: str | None = None,
    *,
    error_code: str | None = None,
    next_steps: Sequence[str] = (),
    context: Mapping[str, Any] | None = None,
) -> dict:
    if isinstance(next_steps, str):
        steps_iter = [next_steps]
    else:
        steps_iter = list(next_steps or ())
    steps = [str(step) for step in steps_iter if str(step).strip()]
    if not steps:
        if command and command != "unknown":
            steps = [f"finance_cli {command.replace('.', ' ')} --help"]
        else:
            steps = ["finance_cli --help"]
    error_context = dict(context) if isinstance(context, Mapping) else {}
    error_context["command"] = command
    payload = {
        "status": "error",
        "command": command,
        "version": __version__,
        "error": message,
        "error_code": str(error_code or "cli_error"),
        "next_steps": steps,
        "context": error_context,
    }
    # The CLI form of a refusal carries the same way forward as its JSON form: every next step the message lacks.
    payload["cli_report"] = cli_report or "\n".join(
        [f"Error: {message}", *(f"Next: {step}" for step in steps if step not in message)]
    )
    return payload


def print_envelope(envelope: dict, output_format: str) -> None:
    if output_format == "cli":
        cli_report = envelope.get("cli_report")
        if cli_report:
            print(cli_report)
            return
    print(json.dumps(envelope, indent=2, sort_keys=False, default=str))


def bool_flag(value: int | bool | None) -> bool:
    return bool(int(value or 0))


# The one clock for every report: the user's local calendar date. SQLite's date('now') and
# datetime('now') are UTC, a day ahead every evening west of Greenwich, so no report window
# or displayed date reads them.
def local_today() -> date:
    return date.today()


def today_iso() -> str:
    return local_today().isoformat()


def last_completed_year() -> int:
    """The year a return is prepared for: the calendar year before ``local_today`` (no tables required)."""
    return local_today().year - 1


def default_prep_year() -> int:
    """The tax year a prep command works on without ``--year``: ``last_completed_year``, with shipped tables
    (``UnsupportedTaxYear`` otherwise). Planning commands (``biz tax``, ``tax tables``) use the tables' own
    ``default_year`` instead: a return is prepared for a year that has ended.
    """
    return default_year(last_completed_year())


_REPORT_DATE_WORDS = {"today": 0, "yesterday": 1}


def parse_report_date(value: str | None) -> date:
    """A report's ``--date``: ``YYYY-MM-DD``, ``today`` or ``yesterday``; omitted means today."""
    text = str(value or "today").strip().lower()
    if text in _REPORT_DATE_WORDS:
        return local_today() - timedelta(days=_REPORT_DATE_WORDS[text])
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise ValidationError(f"date must be YYYY-MM-DD, 'today' or 'yesterday', not '{value}'") from None


def local_time_of_utc_stamp(stamp: str | None) -> str | None:
    """Local ``YYYY-MM-DD HH:MM:SS`` of a SQLite UTC timestamp such as ``datetime('now')`` stores."""
    if not stamp:
        return None
    parsed = datetime.fromisoformat(str(stamp))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone().strftime("%Y-%m-%d %H:%M:%S")


def complete_months_window(months: int, today: date | None = None) -> tuple[str, str]:
    """ISO ``[start, end)`` of the ``months`` complete calendar months before today's month."""
    end = (today or local_today()).replace(day=1)
    index = end.year * 12 + end.month - 1 - int(months)
    return date(index // 12, index % 12 + 1, 1).isoformat(), end.isoformat()


class LedgerSpan(NamedTuple):
    """The ledger's data: its first and newest active transaction dates (ISO) and the months
    (``YYYY-MM``) holding any active transaction. Every coverage and completeness rule reads it."""

    earliest: str | None
    latest: str | None
    months: frozenset[str]


def transaction_date_span(conn: sqlite3.Connection) -> LedgerSpan:
    """The ledger's ``LedgerSpan``; ``(None, None, frozenset())`` when it is empty.

    Ignores the personal/business view: the span is a property of the ledger.
    """
    months = frozenset(
        str(row[0])
        for row in conn.execute(
            "SELECT DISTINCT substr(date, 1, 7) FROM transactions WHERE is_active = 1 AND date IS NOT NULL"
        ).fetchall()
    )
    row = conn.execute(
        """
        SELECT MIN(date) AS earliest_transaction_date,
               MAX(date) AS latest_transaction_date
          FROM transactions
         WHERE is_active = 1
        """
    ).fetchone()
    return LedgerSpan(row[0], row[1], months) if row else LedgerSpan(None, None, frozenset())


def latest_transaction_date(conn: sqlite3.Connection) -> str | None:
    """Return the newest active transaction date (ISO), or None for an empty ledger."""
    return transaction_date_span(conn).latest


# Coverage rule: views must not present a period the ledger has no data for as
# real zeros. A month is covered when the ledger holds an active transaction in
# it: before the first transaction, after the last one, or in a gap between
# imports there is no data, not zero spending.
def month_covered(span: LedgerSpan, month: str) -> bool:
    """True when the ledger holds an active transaction in ``month`` (YYYY-MM)."""
    return month in span.months


def months_of_history(span: LedgerSpan) -> int:
    """Calendar months holding ledger data; 0 for an empty ledger.

    The one count every surface quotes as "months of history" (sidebar, dashboard, spending).
    """
    return len(span.months)


# Completeness rule: a covered month stands in for a whole month - in a
# comparison, a streak or an average - only when the ledger's data reaches its
# last day or within MONTH_END_ALLOWANCE_DAYS of it. Judged on the ledger as a
# whole (its newest active transaction), not per account. A covered month that
# is not complete keeps its own figure, labelled with ``month_through_label``;
# it is never prorated and never compared with a whole month.
MONTH_END_ALLOWANCE_DAYS = 3


def data_through(span: LedgerSpan, today: date) -> str | None:
    """How far the ledger's data reaches (ISO): its newest transaction, capped at ``today``.

    A future-dated row (a scheduled payment) is not data for the days before it,
    so it never completes the month in progress. None for an empty ledger.
    """
    latest = span.latest
    if latest is None:
        return None
    return min(str(latest)[:10], today.isoformat())


def month_complete(span: LedgerSpan, month: str, today: date) -> bool:
    """True when the ledger covers ``month`` (YYYY-MM) and its data reaches near the month's end."""
    through = data_through(span, today)
    if through is None or not month_covered(span, month):
        return False
    year, month_number = (int(part) for part in month.split("-", 1))
    last_day = date(year, month_number, calendar.monthrange(year, month_number)[1])
    return through >= (last_day - timedelta(days=MONTH_END_ALLOWANCE_DAYS)).isoformat()


def month_through_label(span: LedgerSpan, month: str, today: date) -> str | None:
    """``"through Oct 15"`` for a month the ledger has data in but does not complete; else None."""
    through = data_through(span, today)
    if through is None or through < f"{month}-01" or month_complete(span, month, today):
        return None
    if not month_covered(span, month):
        return None
    reach = date.fromisoformat(through)
    return f"through {reach:%b} {reach.day}"


def _month_in_progress_data_days(span: LedgerSpan, month: str, today: date) -> int | None:
    """Days of ``month`` the data covers when ``month`` contains ``today`` and the data reaches within
    MONTH_END_ALLOWANCE_DAYS of today (its first day to the newest transaction); None otherwise."""
    through = data_through(span, today)
    if (
        through is None
        or month != f"{today:%Y-%m}"
        or through < f"{month}-01"
        or through < (today - timedelta(days=MONTH_END_ALLOWANCE_DAYS)).isoformat()
    ):
        return None
    return date.fromisoformat(through).day


def month_pace_ready(span: LedgerSpan, month: str, today: date) -> bool:
    """True when a pace, a month-end projection or an on-track call may be made for ``month``.

    A complete month qualifies, and so does the month containing ``today`` while the data reaches
    within MONTH_END_ALLOWANCE_DAYS of today and covers more than MONTH_END_ALLOWANCE_DAYS of its days:
    the first days of a month are too few to project from, as its last days are too few to leave out.
    Any other month's figure is only what its data shows.
    """
    if month_complete(span, month, today):
        return True
    days = _month_in_progress_data_days(span, month, today)
    return days is not None and days > MONTH_END_ALLOWANCE_DAYS


def _long_day(iso: str) -> str:
    day = date.fromisoformat(str(iso)[:10])
    return f"{day:%b} {day.day}, {day.year}"


def month_note(span: LedgerSpan, month: str, today: date) -> str | None:
    """The sentence a result carries for a month that is not complete; None for a complete month.

    It tells the reader - a person or the chat model - why the month's figure stands alone: the
    month has no data (unknown, not $0), or its data stops partway through it.
    """
    if month_complete(span, month, today):
        return None
    year, month_number = (int(part) for part in month.split("-", 1))
    name = f"{date(year, month_number, 1):%B %Y}"
    earliest, latest = span.earliest, span.latest
    if earliest is None or latest is None:
        return f"{name} has no data: the ledger has no transactions yet."
    if not month_covered(span, month):
        if str(latest) < f"{month}-01":
            edge = f" (the newest transaction is on {_long_day(latest)})"
        elif str(earliest) > f"{month}-31":
            edge = f" (the first transaction is on {_long_day(earliest)})"
        else:
            edge = " (the ledger holds no transaction in it)"
        return f"{name} has no data{edge}: its spending is unknown, not $0."
    label = month_through_label(span, month, today)
    if label is None:
        return f"{name} has no data yet."
    if month_pace_ready(span, month, today):
        return (
            f"{name} runs {label}, the month in progress: its figure is not comparable with "
            "another month and is not averaged."
        )
    reach = date.fromisoformat(data_through(span, today))
    days = _month_in_progress_data_days(span, month, today)
    if days is not None:
        return (
            f"{name} has {days} day{'' if days == 1 else 's'} of data ({_day_range(date(year, month_number, 1), reach)}), "
            f"too few to project the month: its figure covers those days only - no projection, pace, risk of going "
            f"over or on-track call until {MONTH_END_ALLOWANCE_DAYS + 1} days have data, and it is not comparable "
            "with another month and is not averaged."
        )
    gap = _missing_days(reach, month, today)
    gap_text = (
        f"; today is {today:%b} {today.day}, so {gap[0]} ({gap[1]} day{'' if gap[1] == 1 else 's'}) "
        "have no data yet - unknown, not $0, and not predictable"
        if gap
        else ""
    )
    return (
        f"{name} has data only {label}{gap_text}. Its figure covers {_day_range(date(year, month_number, 1), reach)} "
        "only and says nothing about the days after it: no change against another month (total or any "
        "category), no average, no proration, projection, pace, risk of going over or on-track call."
    )


def _missing_days(reach: date, month: str, today: date) -> tuple[str, int] | None:
    """The days of ``month`` up to today after the data stops on ``reach``: ("Nov 15-30", 16), or None."""
    year, month_number = (int(part) for part in month.split("-", 1))
    end = min(today, date(year, month_number, calendar.monthrange(year, month_number)[1]))
    start = reach + timedelta(days=1)
    if start > end:
        return None
    return _day_range(start, end), (end - start).days + 1


def _day_range(start: date, end: date) -> str:
    """``Nov 15-30``, ``Nov 30``, or ``Oct 15 - Nov 30``."""
    if start == end:
        return f"{start:%b} {start.day}"
    if (start.year, start.month) == (end.year, end.month):
        return f"{start:%b} {start.day}-{end.day}"
    return f"{start:%b} {start.day} - {end:%b} {end.day}"


def month_span_label(span: LedgerSpan, month: str, today: date) -> str:
    """The span a month's figure covers: ``October 2026, whole month``, ``November 2026, Nov 1-14 only``
    or ``November 2026, no data``."""
    year, month_number = (int(part) for part in month.split("-", 1))
    name = f"{date(year, month_number, 1):%B %Y}"
    if month_complete(span, month, today):
        return f"{name}, whole month"
    through = data_through(span, today)
    if through is None or not month_covered(span, month) or through < f"{month}-01":
        return f"{name}, no data"
    return f"{name}, {_day_range(date(year, month_number, 1), date.fromisoformat(through))} only"


def month_comparison(
    span: LedgerSpan,
    month: str,
    prior: str,
    totals_cents: Mapping[str, int | None],
    today: date,
    categories: Mapping[str, Mapping[str, int | None]] | None = None,
) -> dict[str, Any]:
    """The answer to "how does ``month`` compare with ``prior``?", for a reader that skims numbers.

    ``comparable`` is true only when both months are complete (``month_complete``); then
    ``change`` is the real difference, for the total and each category. Otherwise every
    ``change`` is null, each month's figure carries its own span ("November 2026, Nov 1-14
    only: $350.00"), and ``answer`` says why the two do not compare and what would make them
    comparable. ``today``, ``data_through`` and ``days_without_data`` are the facts the answer
    rests on.
    """
    comparable = month_complete(span, month, today) and month_complete(span, prior, today)
    through = data_through(span, today)

    def figure(key: str) -> str:
        cents, label = totals_cents.get(key), month_span_label(span, key, today)
        # A month with no data has no figure: its label ("November 2026, no data") is the whole statement.
        return label if cents is None else f"{label}: {fmt_dollars(cents_to_dollars(int(cents)))}"

    def change(values: Mapping[str, int | None]) -> int | None:
        now, before = values.get(month), values.get(prior)
        return int(now) - int(before) if comparable and now is not None and before is not None else None

    name = f"{date(*(int(part) for part in month.split('-', 1)), 1):%B %Y}"
    prior_name = f"{date(*(int(part) for part in prior.split('-', 1)), 1):%B %Y}"
    gap = None if through is None else _missing_days(date.fromisoformat(through), month, today)
    total_change = change(totals_cents)
    if comparable:
        before = totals_cents.get(prior)
        pct = f" ({total_change / int(before):+.0%})" if before and total_change is not None else ""
        answer = (
            f"Both are whole months, so they compare: {figure(month)}; {figure(prior)}; change "
            f"{'+' if (total_change or 0) >= 0 else '-'}{fmt_dollars(cents_to_dollars(abs(total_change or 0)))}{pct}."
        )
    else:
        if through is None:
            why, fix = "the ledger has no transactions yet", "Importing transactions makes a comparison possible."
        elif not month_covered(span, prior):
            why = month_note(span, prior, today).rstrip(".")
            fix = f"Importing {prior_name}'s transactions makes the comparison possible."
        elif gap and not month_pace_ready(span, month, today):
            why = (
                f"today is {_long_day(today.isoformat())} and the data stops on {_long_day(through)}, so "
                f"{gap[0]} ({gap[1]} day{'' if gap[1] == 1 else 's'}) have no data - unknown, not $0, and not predictable"
            )
            fix = f"Importing or syncing the transactions for {gap[0]} makes the comparison possible."
        else:
            why = f"{name} is still in progress (today is {_long_day(today.isoformat())})"
            fix = f"Once {name} ends and its last days are imported, the two whole months compare."
        answer = (
            f"Not comparable: {why}. State each figure with its own span - {figure(month)}; "
            f"{figure(prior)} - and say nothing that sets them side by side, for the total or any "
            "category (not even one whose partial figure already passes last month's): no change, "
            "not 'same as', 'lower so far', 'running higher' or 'on pace with' the other month, no "
            f"proration, projection, pace or risk. {fix}"
        )
    return {
        "comparable": comparable,
        "answer": answer,
        "today": today.isoformat(),
        "data_through": through,
        "days_without_data": gap[1] if gap and not comparable else 0,
        "this_month": figure(month),
        "last_month": figure(prior),
        "change": None if total_change is None else cents_to_dollars(total_change),
        "by_category": [
            {
                "category": category,
                "this_month": None if values.get(month) is None else cents_to_dollars(int(values[month])),
                "last_month": None if values.get(prior) is None else cents_to_dollars(int(values[prior])),
                "change": None if (delta := change(values)) is None else cents_to_dollars(delta),
            }
            for category, values in (categories or {}).items()
        ],
    }


def month_on_track(
    span: LedgerSpan,
    month: str,
    today: date,
    budgets: Sequence[tuple[str, int, int]] = (),
) -> dict[str, Any]:
    """The answer to "am I on track / where will I end up this month?" for a month's budgets.

    ``answerable`` is ``month_pace_ready``: a pace, forecast or on-track call stands only on data
    that reaches today or the month's end. Otherwise ``answer`` is the reply: why none is made,
    each budget's spent and left to the date the data reaches (``budgets``: name, spent cents,
    budget cents) as facts, not a direction, and what import would answer the question.
    """
    through = data_through(span, today)
    if month_pace_ready(span, month, today):
        answer = (
            "The data reaches today or the month's end: each budget's pace, forecast and on-track "
            "call stand as the budget results give them."
        )
        return {"answerable": True, "answer": answer, "today": today.isoformat(), "data_through": through,
                "days_without_data": 0}
    year, month_number = (int(part) for part in month.split("-", 1))
    name = f"{date(year, month_number, 1):%B %Y}"
    gap = None if through is None else _missing_days(date.fromisoformat(through), month, today)
    early_days = _month_in_progress_data_days(span, month, today)
    if through is None or not month_covered(span, month):
        why, known, fix = (
            f"{name} has no data", "there is no spending figure for it", f"Importing {name}'s transactions answers it."
        )
    else:
        reach = date.fromisoformat(through)
        if early_days is not None:
            why = (
                f"only {early_days} day{'' if early_days == 1 else 's'} of {name} "
                f"({_day_range(date(year, month_number, 1), reach)}) {'has' if early_days == 1 else 'have'} data, "
                "too few to project the month"
            )
            fix = f"A forecast is made once {MONTH_END_ALLOWANCE_DAYS + 1} days of {name} have data."
        else:
            days = gap[0] if gap else "the rest of the month"
            missing = f"{days} ({gap[1]} day{'' if gap[1] == 1 else 's'})" if gap else days
            why = (
                f"today is {_long_day(today.isoformat())} and the data stops on {_long_day(through)}, so "
                f"{missing} {'is' if gap and gap[1] == 1 else 'are'} unknown - not $0 and not predictable"
            )
            fix = f"Importing or syncing the transactions for {days} answers it."
        figures = "; ".join(
            f"{budget_name} {fmt_dollars(cents_to_dollars(spent))} spent of {fmt_dollars(cents_to_dollars(budget))}, "
            + (
                f"{fmt_dollars(cents_to_dollars(budget - spent))} left"
                if spent <= budget
                else f"{fmt_dollars(cents_to_dollars(spent - budget))} over"
            )
            for budget_name, spent, budget in budgets
        )
        known = f"through {reach:%b} {reach.day}: {figures or 'each budget spent and left'} - facts, not a direction"
    answer = (
        f"No on-track call and no month-end figure: {why}. The reply is this and nothing more about any "
        f"budget: {known}. Each budget gets its figures and no remark of its own (no 'in particular', 'only "
        "$X left', 'one to watch', 'most risk'), and nothing is said about where any is heading - no pace, "
        f"'halfway', chance or risk of going over, 'room left for the rest of the month'. {fix}"
    )
    return {"answerable": False, "answer": answer, "today": today.isoformat(), "data_through": through,
            "days_without_data": gap[1] if gap else 0}


def month_completeness(span: LedgerSpan, months: Sequence[str], today: date) -> dict[str, Any]:
    """The completeness fields a month series carries for its readers.

    ``complete_months``: the months of ``months`` fit for a comparison, a streak
    or an average. ``partial_month_labels``: ``{month: "through Oct 15"}`` for a
    month shown with its own figure only. ``month_notes``: ``{month: sentence}``
    (``month_note``) for every month that is not complete.
    """
    labels = {month: label for month in months if (label := month_through_label(span, month, today))}
    return {
        "complete_months": [month for month in months if month_complete(span, month, today)],
        "partial_month_labels": labels,
        "month_notes": {month: note for month in months if (note := month_note(span, month, today))},
    }


def last_30d_start(today: date) -> str:
    """First ISO date of the trailing 30-day window ending ``today``."""
    return (today - timedelta(days=30)).isoformat()


def last_30d_covered(latest_date: str | None, today: date) -> bool:
    """True when ``latest_date`` is on or after the start of the 30-day window ending ``today``."""
    return latest_date is not None and latest_date >= last_30d_start(today)


def txn_row_to_dict(row: dict) -> dict:
    amount_cents = int(row["amount_cents"])
    out = dict(row)
    out["amount"] = cents_to_dollars(amount_cents)
    return out


def fmt_dollars(val: float) -> str:
    """Format dollar amount: $1,234.56 or -$1,234.56"""
    if val < 0:
        return f"-${abs(val):,.2f}"
    return f"${val:,.2f}"


def use_type_filter(view: str) -> str:
    """Return SQL WHERE clause fragment for use_type filtering."""
    if view == "business":
        return "AND t.use_type = 'Business'"
    if view == "personal":
        return "AND (t.use_type = 'Personal' OR t.use_type IS NULL)"
    return ""


def get_category_id_by_name(
    conn: sqlite3.Connection,
    category_name: str | None,
    *,
    required: bool = False,
) -> str | None:
    if not category_name:
        return None
    row = conn.execute("SELECT id FROM categories WHERE name = ?", (category_name,)).fetchone()
    if row:
        return row["id"]
    if required:
        raise ValueError(f"Category '{category_name}' not found")
    return None
