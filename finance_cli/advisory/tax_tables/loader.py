"""Year-keyed loader for statutory tax tables.

There is no silent year fallback: a year without shipped tables raises
``UnsupportedTaxYear``.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any

from . import ty2025, ty2026
from .schema import (
    DEFAULT_TAX_YEAR,
    SUPPORTED_TAX_YEARS,
    SourcedItem,
    UnsupportedTaxYear,
    YearTaxTables,
    build_year_tables,
)


_RAW_ENTRIES_BY_YEAR: dict[int, dict[str, dict[str, Any]]] = {
    2025: ty2025.RAW_ENTRIES,
    2026: ty2026.RAW_ENTRIES,
}


@lru_cache(maxsize=None)
def _build_supported_year(year: int) -> YearTaxTables:
    return build_year_tables(year, _RAW_ENTRIES_BY_YEAR[year])


def load_year(year: int) -> YearTaxTables:
    """Return the statutory tables for ``year`` or raise ``UnsupportedTaxYear``."""
    try:
        normalized = int(year)
    except (TypeError, ValueError):
        raise UnsupportedTaxYear(year) from None
    if normalized not in SUPPORTED_TAX_YEARS:
        raise UnsupportedTaxYear(normalized, SUPPORTED_TAX_YEARS)
    return _build_supported_year(normalized)


def default_year(today: Any = None) -> int:
    """Resolve the working tax year (``today`` may be an int, date-like, or ISO string)."""
    if today is None:
        year = DEFAULT_TAX_YEAR
    elif isinstance(today, int):
        year = today
    elif hasattr(today, "year"):
        year = int(today.year)
    else:
        year = int(str(today)[:4])
    load_year(year)
    return int(year)


__all__ = [
    "DEFAULT_TAX_YEAR",
    "SUPPORTED_TAX_YEARS",
    "SourcedItem",
    "UnsupportedTaxYear",
    "YearTaxTables",
    "default_year",
]
