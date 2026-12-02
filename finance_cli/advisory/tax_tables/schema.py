"""Schema and builder for year-keyed statutory tax tables.

Each shipped tax year provides ``RAW_ENTRIES``: a flat mapping of dotted keys
(``"standard_deduction.single"``, ``"mileage_rate_cents"``) to sourced items
``{"value", "source", "url", "as_of", "status"}``. ``build_year_tables`` validates
the raw entries and exposes both the unwrapped values (for product callers) and
the sourced ``entries`` (for ``tax tables verify`` / ``tax tables diff``).

This module is part of the advisory sandbox: stdlib allowlist imports only.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any


SUPPORTED_TAX_YEARS: frozenset[int] = frozenset({2025, 2026})
DEFAULT_TAX_YEAR: int = 2026

AS_OF_DEFAULT = "2026-10-01"
VALID_STATUSES: frozenset[str] = frozenset({"verified", "provisional", "unverified"})

FILING_STATUSES: tuple[str, ...] = (
    "single",
    "married_filing_jointly",
    "married_filing_separately",
    "head_of_household",
)
FILING_STATUS_ALIASES: dict[str, str] = {
    "mfj": "married_filing_jointly",
    "mfs": "married_filing_separately",
    "hoh": "head_of_household",
}
DEADLINE_ALIASES: dict[str, str] = {
    "federal": "US-FED",
    "NY": "US-NY",
}


class UnsupportedTaxYear(ValueError):
    """Raised when no statutory tables are shipped for the requested tax year."""

    def __init__(self, year: int, supported: Any = SUPPORTED_TAX_YEARS) -> None:
        self.year = int(year)
        sup = sorted(int(y) for y in supported)
        super().__init__(
            f"TY{year} tables not shipped; run `tax tables verify --year {year}`. "
            f"Tax year {year} not yet supported. Supported: {sup}."
        )


@dataclass(frozen=True)
class SourcedItem:
    """One statutory constant with its provenance."""

    value: Any
    source: str
    url: str
    as_of: str
    status: str

    def __post_init__(self) -> None:
        if self.value is None:
            raise ValueError("sourced item requires a value")
        for field_name in ("source", "url", "as_of"):
            raw = getattr(self, field_name)
            if not isinstance(raw, str) or not raw.strip():
                raise ValueError(f"sourced item requires non-empty {field_name}")
        if self.status not in VALID_STATUSES:
            raise ValueError(
                f"sourced item status {self.status!r} not in {sorted(VALID_STATUSES)}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "value": self.value,
            "source": self.source,
            "url": self.url,
            "as_of": self.as_of,
            "status": self.status,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SourcedItem":
        return cls(
            value=raw.get("value"),
            source=raw.get("source", ""),
            url=raw.get("url", ""),
            as_of=raw.get("as_of", ""),
            status=raw.get("status", ""),
        )


def sourced(
    value: Any,
    source: str,
    url: str,
    as_of: str = AS_OF_DEFAULT,
    status: str = "verified",
) -> dict[str, Any]:
    """Wrap a statutory value with provenance (validated at import time)."""
    return SourcedItem(value=value, source=source, url=url, as_of=as_of, status=status).to_dict()


@dataclass(frozen=True)
class YearTaxTables:
    """All statutory tables for one tax year (unwrapped values + sourced entries)."""

    year: int
    standard_deduction: dict[str, int]
    federal_brackets: dict[str, list[tuple[int, Decimal]]]
    federal_brackets_bounds: dict[str, list[tuple[int, int | None, float]]]
    fica: dict[str, Any]
    se_tax: dict[str, Any]
    qbi_thresholds: dict[str, int]
    home_office: dict[str, int]
    mileage_rate_cents: int
    ny_standard_deduction: dict[str, int]
    ny_brackets: dict[str, list[tuple[int, int | None, float]]]
    nyc_brackets: dict[str, list[tuple[int, int | None, float]]]
    nyc_ubt: dict[str, Any]
    form_1099_thresholds: dict[str, int]
    schedule_c_lines: dict[str, str]
    deadlines: dict[str, dict[str, Any]]
    payment_payee_hints: dict[str, list[str]]
    side_filings: list[dict[str, Any]]
    verify_live: list[dict[str, Any]]
    entries: dict[str, dict[str, Any]]

    def federal_bracket_tuples(self, filing_status: str) -> list[tuple[int, int | None, float]]:
        """Federal brackets as ``(lower_cents, upper_cents_or_None, rate_float)``."""
        try:
            return self.federal_brackets_bounds[filing_status]
        except KeyError:
            raise ValueError(f"Unknown filing status: {filing_status!r}") from None

    def schedule_c_line_for(self, label: str) -> str | None:
        """The line number this year's Schedule C gives ``label``, or None when no line carries it.

        A category's Schedule C line is identified by its label because the IRS renumbers lines between form
        revisions (other expenses: 27a through TY2024, 27b from TY2025) while the label stays.
        """
        wanted = str(label or "").strip()
        return next((number for number, name in self.schedule_c_lines.items() if name == wanted), None)

    def schedule_c_row_disagreement(self, label: str, line_number: str) -> dict[str, str | None] | None:
        """How a Schedule C map row's ``label`` and ``line_number`` disagree with this year's form, or None.

        A row agrees when this year's table gives ``label`` the line ``line_number``. Otherwise the result holds
        ``line_label`` (what the table calls ``line_number``; None when the year has no such line) and
        ``label_line`` (the line the table gives ``label``; None when no line carries it). Every report labels a
        line from the table, so a row that disagrees files its amounts under a line the user did not name.
        """
        line = str(line_number or "").strip()
        label_line = self.schedule_c_line_for(label)
        if label_line is not None and label_line == line:
            return None
        return {"line_label": self.schedule_c_lines.get(line), "label_line": label_line}


def _clone(value: Any) -> Any:
    return list(value) if isinstance(value, list) else value


def _with_aliases(canonical: dict[str, Any]) -> dict[str, Any]:
    out = {status: _clone(canonical[status]) for status in FILING_STATUSES}
    for short, long_name in FILING_STATUS_ALIASES.items():
        out[short] = _clone(canonical[long_name])
    return out


def _bounds(brackets: list[tuple[int, Decimal]]) -> list[tuple[int, int | None, float]]:
    out: list[tuple[int, int | None, float]] = []
    for index, (lower, rate_pct) in enumerate(brackets):
        upper = brackets[index + 1][0] if index + 1 < len(brackets) else None
        out.append((int(lower), upper, float(Decimal(rate_pct) / 100)))
    return out


def _schedule_c_lines(lines: dict[str, str]) -> dict[str, str]:
    labels = list(lines.values())
    duplicates = sorted({label for label in labels if labels.count(label) > 1})
    if duplicates:
        raise ValueError(f"schedule_c_lines labels must be unique per year (a label names one line): {duplicates}")
    return dict(lines)


def build_year_tables(year: int, raw: dict[str, dict[str, Any]]) -> YearTaxTables:
    """Validate raw sourced entries and expose them as ``YearTaxTables``."""
    entries = {key: SourcedItem.from_dict(item).to_dict() for key, item in raw.items()}

    def val(key: str) -> Any:
        return entries[key]["value"]

    def section(name: str) -> dict[str, Any]:
        prefix = name + "."
        return {key[len(prefix):]: item["value"] for key, item in entries.items() if key.startswith(prefix)}

    def canonical(name: str) -> dict[str, Any]:
        return {status: val(f"{name}.{status}") for status in FILING_STATUSES}

    federal_brackets = _with_aliases(canonical("federal_brackets"))
    federal_brackets_bounds = {name: _bounds(rows) for name, rows in federal_brackets.items()}

    deadlines: dict[str, dict[str, Any]] = {}
    prefix = "deadlines."
    for key, item in entries.items():
        if not key.startswith(prefix):
            continue
        deadline = {
            **item["value"],
            "source": item["source"],
            "url": item["url"],
            "as_of": item["as_of"],
            "status": item["status"],
        }
        name = key[len(prefix):]
        deadlines[name] = deadline
        alias = DEADLINE_ALIASES.get(name)
        if alias is not None:
            deadlines[alias] = deadline

    return YearTaxTables(
        year=int(year),
        standard_deduction=_with_aliases(canonical("standard_deduction")),
        federal_brackets=federal_brackets,
        federal_brackets_bounds=federal_brackets_bounds,
        fica=section("fica"),
        se_tax=section("se_tax"),
        qbi_thresholds=_with_aliases(canonical("qbi_thresholds")),
        home_office=section("home_office"),
        mileage_rate_cents=int(val("mileage_rate_cents")),
        ny_standard_deduction=_with_aliases(canonical("ny_standard_deduction")),
        ny_brackets=_with_aliases(canonical("ny_brackets")),
        nyc_brackets=_with_aliases(canonical("nyc_brackets")),
        nyc_ubt=section("nyc_ubt"),
        form_1099_thresholds=section("form_1099_thresholds"),
        schedule_c_lines=_schedule_c_lines(val("schedule_c_lines")),
        deadlines=deadlines,
        payment_payee_hints={name: list(hints) for name, hints in section("payment_payee_hints").items()},
        side_filings=list(val("side_filings")),
        verify_live=list(val("verify_live")),
        entries=entries,
    )
