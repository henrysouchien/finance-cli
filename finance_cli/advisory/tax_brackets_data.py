"""Federal tax bracket and FICA constants for supported tax years.

Thin view over ``finance_cli.advisory.tax_tables``; the year-keyed tables are the
single owner of every statutory literal.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from .tax_tables import SUPPORTED_TAX_YEARS as _SUPPORTED_TAX_YEARS
from .tax_tables import load_year


SUPPORTED_TAX_YEARS: frozenset[int] = frozenset(_SUPPORTED_TAX_YEARS)

_FILING_STATUSES = (
    "single",
    "married_filing_jointly",
    "married_filing_separately",
    "head_of_household",
)

_TABLES_2025 = load_year(2025)
_TABLES_2026 = load_year(2026)


FEDERAL_BRACKETS_2025: dict[str, list[tuple[int, Decimal]]] = {
    status: list(_TABLES_2025.federal_brackets[status]) for status in _FILING_STATUSES
}

STANDARD_DEDUCTION_2025: dict[str, int] = {
    status: int(_TABLES_2025.standard_deduction[status]) for status in _FILING_STATUSES
}

FEDERAL_BRACKETS_2026: dict[str, list[tuple[int, Decimal]]] = {
    status: list(_TABLES_2026.federal_brackets[status]) for status in _FILING_STATUSES
}

STANDARD_DEDUCTION_2026: dict[str, int] = {
    status: int(_TABLES_2026.standard_deduction[status]) for status in _FILING_STATUSES
}

FICA_CONSTANTS_2025: dict[str, Any] = dict(_TABLES_2025.fica)

FICA_CONSTANTS_2026: dict[str, Any] = dict(_TABLES_2026.fica)


FEDERAL_BRACKETS: dict[int, dict[str, list[tuple[int, Decimal]]]] = {
    2025: FEDERAL_BRACKETS_2025,
    2026: FEDERAL_BRACKETS_2026,
}

STANDARD_DEDUCTION: dict[int, dict[str, int]] = {
    2025: STANDARD_DEDUCTION_2025,
    2026: STANDARD_DEDUCTION_2026,
}

FICA_CONSTANTS: dict[int, dict[str, Any]] = {
    2025: FICA_CONSTANTS_2025,
    2026: FICA_CONSTANTS_2026,
}
