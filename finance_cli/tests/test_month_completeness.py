"""The one owner of "how far does the data reach" and "is month M complete" (``commands.common``)."""

from __future__ import annotations

from datetime import date

import pytest

from finance_cli.commands.common import (
    MONTH_END_ALLOWANCE_DAYS,
    LedgerSpan,
    data_through,
    month_complete,
    month_completeness,
    month_covered,
    month_note,
    month_pace_ready,
    month_through_label,
)

TODAY = date(2026, 11, 30)
EMPTY = LedgerSpan(None, None, frozenset())


def _span(latest: str, earliest: str = "2025-01-05", *, gaps: tuple[str, ...] = ()) -> LedgerSpan:
    """A ledger with data in every month from ``earliest`` to ``latest`` except ``gaps``."""
    first, last = date.fromisoformat(earliest), date.fromisoformat(latest)
    months = {
        f"{index // 12}-{index % 12 + 1:02d}"
        for index in range(first.year * 12 + first.month - 1, last.year * 12 + last.month)
    }
    return LedgerSpan(earliest, latest, frozenset(months - set(gaps)))


def test_allowance_is_three_days() -> None:
    assert MONTH_END_ALLOWANCE_DAYS == 3


@pytest.mark.parametrize(
    ("month", "three_short", "four_short"),
    [
        ("2026-02", "2026-02-25", "2026-02-24"),  # 28 days
        ("2024-02", "2024-02-26", "2024-02-25"),  # 29 days (leap year)
        ("2026-09", "2026-09-27", "2026-09-26"),  # 30 days
        ("2026-10", "2026-10-28", "2026-10-27"),  # 31 days
    ],
)
def test_month_is_complete_up_to_three_days_short_of_its_end(month: str, three_short: str, four_short: str) -> None:
    span_start = "2024-01-01"
    assert month_complete(_span(three_short, span_start), month, TODAY) is True
    assert month_through_label(_span(three_short, span_start), month, TODAY) is None
    assert month_complete(_span(four_short, span_start), month, TODAY) is False
    reach = date.fromisoformat(four_short)
    assert month_through_label(_span(four_short, span_start), month, TODAY) == f"through {reach:%b} {reach.day}"


def test_month_boundaries() -> None:
    # Data reaching the month's last day or into the next month completes it.
    assert month_complete(_span("2026-10-31"), "2026-10", TODAY) is True
    assert month_complete(_span("2026-11-01"), "2026-10", TODAY) is True
    # Data stopping on the 15th leaves the month partial; the month after it has no data at all.
    assert month_complete(_span("2026-10-15"), "2026-10", TODAY) is False
    assert month_through_label(_span("2026-10-15"), "2026-10", TODAY) == "through Oct 15"
    assert month_complete(_span("2026-10-15"), "2026-11", TODAY) is False
    assert month_through_label(_span("2026-10-15"), "2026-11", TODAY) is None


def test_month_before_the_ledger_or_an_empty_ledger_is_never_complete() -> None:
    assert month_complete(_span("2026-10-31", "2026-06-02"), "2026-05", TODAY) is False
    assert month_through_label(_span("2026-10-31", "2026-06-02"), "2026-05", TODAY) is None
    # The month the ledger starts in is judged by its end only.
    assert month_complete(_span("2026-10-31", "2026-06-20"), "2026-06", TODAY) is True
    assert data_through(EMPTY, TODAY) is None
    assert month_complete(EMPTY, "2026-10", TODAY) is False
    assert month_through_label(EMPTY, "2026-10", TODAY) is None


def test_a_month_with_no_data_inside_the_ledger_is_not_complete() -> None:
    """Data in January and October-November only: June-September have no data, not $0 months."""
    span = _span("2026-11-29", "2026-01-10", gaps=("2026-06", "2026-07", "2026-08", "2026-09"))
    assert month_covered(span, "2026-09") is False
    assert month_complete(span, "2026-09", TODAY) is False
    assert month_complete(span, "2026-10", TODAY) is True
    assert "not $0" in month_note(span, "2026-09", TODAY)


def test_future_dated_rows_do_not_complete_the_month_in_progress() -> None:
    mid_month = date(2026, 11, 18)
    span = _span("2026-12-05", "2026-01-02")  # a scheduled payment dated next month
    assert data_through(span, mid_month) == "2026-11-18"
    assert month_complete(span, "2026-11", mid_month) is False
    assert month_through_label(span, "2026-11", mid_month) == "through Nov 18"
    assert month_complete(span, "2026-10", mid_month) is True
    # On the 28th of a 30-day month the month in progress is within the allowance.
    assert month_complete(span, "2026-11", date(2026, 11, 28)) is True


def test_month_completeness_fields_for_a_series() -> None:
    span = _span("2026-10-15", "2026-08-10")
    fields = month_completeness(span, ["2026-07", "2026-08", "2026-09", "2026-10", "2026-11"], TODAY)
    assert fields["complete_months"] == ["2026-08", "2026-09"]
    assert fields["partial_month_labels"] == {"2026-10": "through Oct 15"}
    # Every month that is not complete carries a note: before the data, partial, after the data.
    assert set(fields["month_notes"]) == {"2026-07", "2026-10", "2026-11"}
    assert "not $0" in fields["month_notes"]["2026-11"]
    assert "through Oct 15" in fields["month_notes"]["2026-10"]


def test_a_pace_needs_data_that_reaches_today_or_the_months_end() -> None:
    # The month in progress: a pace while the data is within the allowance of today, none after.
    assert month_pace_ready(_span("2026-11-12"), "2026-11", date(2026, 11, 15)) is True
    assert month_pace_ready(_span("2026-11-11"), "2026-11", date(2026, 11, 15)) is False
    # Case A of the 2026-11-30 run: data through Nov 14 on Nov 30.
    assert month_pace_ready(_span("2026-11-14"), "2026-11", TODAY) is False
    # A complete month keeps its (final) figures; a month with no data has no pace.
    assert month_pace_ready(_span("2026-10-29"), "2026-10", TODAY) is True
    assert month_pace_ready(_span("2026-10-14"), "2026-11", TODAY) is False


def test_the_first_three_days_of_a_month_are_too_few_to_project() -> None:
    # Data through today, but only 1-3 days of the month: no pace, and the note says how many days there are.
    for day in (1, 2, 3):
        today = date(2026, 12, day)
        span = _span(today.isoformat())
        assert month_pace_ready(span, "2026-12", today) is False
        note = month_note(span, "2026-12", today)
        assert note.startswith(f"December 2026 has {day} day{'' if day == 1 else 's'} of data (Dec 1")
        assert "too few to project the month" in note
    # The fourth day of data makes a pace; data stopping on day 3 while today is day 5 is too few still.
    assert month_pace_ready(_span("2026-12-04"), "2026-12", date(2026, 12, 4)) is True
    assert month_pace_ready(_span("2026-12-03"), "2026-12", date(2026, 12, 5)) is False
