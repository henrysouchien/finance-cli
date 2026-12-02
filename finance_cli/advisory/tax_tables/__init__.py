"""Year-keyed statutory tax tables (federal, FICA/SE, QBI, NY/NYC, 1099, deadlines)."""

from __future__ import annotations

from .loader import (
    DEFAULT_TAX_YEAR,
    SUPPORTED_TAX_YEARS,
    SourcedItem,
    UnsupportedTaxYear,
    YearTaxTables,
    default_year,
    load_year,
)

__all__ = [
    "DEFAULT_TAX_YEAR",
    "SUPPORTED_TAX_YEARS",
    "SourcedItem",
    "UnsupportedTaxYear",
    "YearTaxTables",
    "default_year",
    "load_year",
]
