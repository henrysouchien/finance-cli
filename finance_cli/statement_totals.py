"""Deterministic statement summary location, model-figure verification, and balance-roll tie-out.

Printed summary figures (opening, closing, credits, debits) are located in the PDF
text layer through a data-driven label pack (``data/statement_summary_labels.yaml``
plus the DB-resident ``settings`` key ``statement_summary_labels``). Figures
transcribed by a model are accepted only when their digit string occurs verbatim in
the statement text. ``tieout()`` then checks the cents-exact balance roll; printed
credits/debits totals are diagnostics only and never gate the status.

``compute_statement_tieout()`` is the read-only post-commit counterpart: it rolls
the original PDF transaction namespaces (including inactive rows), then checks
account statement continuity. Evidence recording belongs to the ingest command.
"""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from .models import dollars_to_cents

SETTINGS_KEY_SUMMARY_LABELS = "statement_summary_labels"
SETTINGS_KEY_TIEOUT_TOLERANCE = "ai_parser.tieout_tolerance_cents"

_LABELS_PATH = Path(__file__).resolve().parent / "data" / "statement_summary_labels.yaml"
_FIGURES = ("opening", "closing", "credits", "debits")
_BALANCE_FIGURES = frozenset({"opening", "closing"})

_DEPOSITORY_KINDS = frozenset({"checking", "savings", "depository"})
_CARD_KINDS = frozenset({"credit_card", "credit", "card"})

# Model summary keys per figure, in priority order. The first non-null key is the model figure.
_MODEL_KEYS: dict[str, tuple[str, ...]] = {
    "opening": ("opening_cents", "opening_balance"),
    "closing": ("closing_cents", "closing_balance", "new_balance"),
    "credits": ("credits_cents", "total_credits"),
    "debits": ("debits_cents", "total_debits"),
}

_AMOUNT_RE = re.compile(
    # `(?!\s)`: a match never starts on a blank. Otherwise every position of a blank stretch starts its own
    # scan of the rest of the stretch (quadratic: 0.85 s on 48,000 spaces). A match that used to start on a
    # blank is now the same match starting at the first non-blank, so the named groups are unchanged.
    r"(?<![\w.,])(?!\s)"
    # Possessive `\s*+`: nothing after each run can start with whitespace, so giving whitespace back never helps;
    # with plain `\s*` the three adjacent runs split a long blank stretch every way (over 3 s on 12,000 spaces).
    r"(?P<open>\()?\s*+(?P<lead>-)?\s*+\$?\s*+(?P<lead2>-)?"
    r"(?P<num>(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2})(?!\d)"
    r"\s*(?P<close>\))?"
    r"(?:(?P<trail>-(?!\d))|\s*(?P<code>CR|DR)\b)?",
    re.IGNORECASE,
)

_PACKAGED_LABELS_CACHE: dict[str, list[str]] | None = None


def _normalize_label(label: Any) -> str:
    return " ".join(str(label).lower().split())


def _normalize_kind(kind: str | None) -> str | None:
    if kind is None:
        return None
    probe = str(kind).strip().lower()
    if not probe:
        return None
    if probe in _DEPOSITORY_KINDS or probe in _CARD_KINDS:
        return probe
    raise ValueError(f"unsupported statement kind: {kind!r}")


_CARD_SPECIFIC_LABELS = ("payments and credits", "purchases", "new charges")
_DEPOSITORY_LABELS = ("beginning balance", "ending balance", "deposits", "withdrawals", "checks")
_CARD_TEXT_MARKERS = (
    "minimum payment",
    "payment due",
    "credit limit",
    "available credit",
    "cash advance",
)
_DEPOSITORY_TEXT_MARKERS = (
    "checking account summary",
    "savings account summary",
    "checking summary",
    "savings summary",
    "deposits and additions",
    "electronic withdrawals",
    "checks paid",
    "atm & debit card withdrawals",
)
_TRANSACTION_LINE_RE = re.compile(
    r"^\s*(?:"
    r"\d{4}[-/]\d{1,2}[-/]\d{1,2}\b|"
    r"\d{1,2}[-/]\d{1,2}(?:[-/]\d{2,4})?\b|"
    r"(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s+\d{1,2}\b|"
    r"\d{1,2}\s+(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\b"
    r")",
    re.IGNORECASE,
)


def _evidence_label_text(figures: SummaryFigures, figure: str) -> str:
    item = figures.evidence.get(figure) or {}
    text = _normalize_label(item.get("text") or "") if isinstance(item, dict) else ""
    return "" if _TRANSACTION_LINE_RE.match(text) else text


_BANK_ACCOUNT_WORD_RE = re.compile(r"\b(savings|checking)\b")


def _summary_lines(pages_text: Sequence[str] | str) -> list[str]:
    """The statement's lines other than its transaction lines, normalized."""
    return [
        _normalize_label(line)
        for page in _split_pages(pages_text)
        for line in page.splitlines()
        if not _TRANSACTION_LINE_RE.match(line)
    ]


def _names_another_account(line: str) -> bool:
    """Payment and transfer lines name the account money moves to or from, not the statement's own."""
    return any(marker in line for marker in ("pay", "autopay", "payment", "transfer"))


def _bank_account_named(pages_text: Sequence[str] | str) -> str | None:
    """``savings`` or ``checking`` when a bank statement's own text names exactly one of them, else None.

    Read sentence by sentence: "Tax set-aside savings. This account does not pay interest." names a savings
    account; a sentence about a payment or transfer names the other account.
    """
    named = {
        match.group(1)
        for line in _summary_lines(pages_text)
        for sentence in line.split(". ")
        if not _names_another_account(sentence)
        for match in _BANK_ACCOUNT_WORD_RE.finditer(sentence)
    }
    return next(iter(named)) if len(named) == 1 else None


def _infer_kind_from_summary(located: SummaryFigures, pages_text: Sequence[str] | str | None = None) -> str | None:
    """Infer the statement kind from located summary evidence when kind is unknown.

    Depository summary labels and explicit account headers take precedence and
    name a bank account (``savings``/``checking`` when the header says which).
    Payment instructions, rewards prose, dates (including Apr), and transaction
    descriptions are not depository account-type evidence. ``None`` means the
    text says neither; ``tieout`` then reads the balance roll.
    """
    all_texts = " ".join(_evidence_label_text(located, figure) for figure in _FIGURES)
    if any(label in all_texts for label in _DEPOSITORY_LABELS):
        return "depository"
    summary_lines = _summary_lines(pages_text) if pages_text is not None else []
    for line in summary_lines:
        # Payment and transfer instructions can name the funding bank account.
        if _names_another_account(line):
            continue
        for marker in _DEPOSITORY_TEXT_MARKERS:
            if marker in line:
                return "savings" if "savings" in marker else "checking" if "checking" in marker else "depository"
    credits_text = _evidence_label_text(located, "credits")
    debits_text = _evidence_label_text(located, "debits")
    if any(label in credits_text or label in debits_text for label in _CARD_SPECIFIC_LABELS):
        return "credit_card"
    if any(marker in line for line in summary_lines for marker in _CARD_TEXT_MARKERS):
        return "credit_card"
    return None


def account_type_for_kind(kind: str | None) -> str | None:
    """The account type a statement of ``kind`` describes: the one mapping from tie-out kind to account type.

    A bank statement whose text names neither checking nor savings is a checking account.
    """
    normalized = _normalize_kind(kind)
    if normalized is None:
        return None
    if normalized in _CARD_KINDS:
        return "credit_card"
    return "savings" if normalized == "savings" else "checking"


def _is_card(kind: str | None) -> bool:
    return kind in _CARD_KINDS


def _packaged_labels() -> dict[str, list[str]]:
    global _PACKAGED_LABELS_CACHE
    if _PACKAGED_LABELS_CACHE is None:
        parsed = yaml.safe_load(_LABELS_PATH.read_text(encoding="utf-8")) or {}
        if not isinstance(parsed, dict):
            raise ValueError("statement_summary_labels.yaml root must be a mapping")
        pack: dict[str, list[str]] = {}
        for figure in _FIGURES:
            raw = parsed.get(figure) or []
            if not isinstance(raw, list):
                raise ValueError(f"statement_summary_labels.yaml {figure!r} must be a list")
            pack[figure] = [_normalize_label(item) for item in raw if str(item).strip()]
        _PACKAGED_LABELS_CACHE = pack
    return {figure: list(values) for figure, values in _PACKAGED_LABELS_CACHE.items()}


def _as_label_list(value: Any) -> list[str]:
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple)):
        return []
    return [_normalize_label(item) for item in value if isinstance(item, str) and item.strip()]


def _parse_overlay_value(value: Any) -> dict[str, list[str]]:
    if value is None:
        return {}
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="ignore")
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return {}
        try:
            value = json.loads(text)
        except (TypeError, ValueError):
            return {}
    overlay: dict[str, list[str]] = {}
    if isinstance(value, Mapping):
        for figure in _FIGURES:
            labels = _as_label_list(value.get(figure))
            if labels:
                overlay[figure] = labels
    elif isinstance(value, (list, tuple)):
        for item in value:
            if not isinstance(item, Mapping):
                continue
            figure = str(item.get("figure") or "").strip().lower()
            if figure not in _FIGURES:
                continue
            labels = _as_label_list(item.get("labels", item.get("label")))
            if labels:
                overlay.setdefault(figure, []).extend(labels)
    return overlay


def _read_setting(conn: sqlite3.Connection, key: str) -> Any:
    try:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    except sqlite3.Error:
        return None
    if row is None:
        return None
    try:
        return row["value"]
    except (IndexError, KeyError, TypeError):
        return row[0]


def load_summary_labels(conn: sqlite3.Connection | None = None) -> dict[str, list[str]]:
    """Return the label pack: per-user ``settings`` additions first, then packaged defaults."""
    pack = _packaged_labels()
    if conn is None:
        return pack
    overlay = _parse_overlay_value(_read_setting(conn, SETTINGS_KEY_SUMMARY_LABELS))
    merged: dict[str, list[str]] = {}
    for figure in _FIGURES:
        seen: set[str] = set()
        ordered: list[str] = []
        for label in overlay.get(figure, []) + pack[figure]:
            if label not in seen:
                seen.add(label)
                ordered.append(label)
        merged[figure] = ordered
    return merged


def load_tieout_tolerance(conn: sqlite3.Connection | None = None) -> int:
    """Return ``ai_parser.tieout_tolerance_cents`` from ``settings`` (default 0)."""
    if conn is None:
        return 0
    raw = _read_setting(conn, SETTINGS_KEY_TIEOUT_TOLERANCE)
    if raw is None:
        return 0
    try:
        value = int(str(raw).strip())
    except ValueError:
        return 0
    return max(value, 0)


@dataclass
class SummaryFigures:
    opening_cents: int | None = None
    closing_cents: int | None = None
    credits_cents: int | None = None
    debits_cents: int | None = None
    evidence: dict[str, dict[str, Any]] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "opening_cents": self.opening_cents,
            "closing_cents": self.closing_cents,
            "credits_cents": self.credits_cents,
            "debits_cents": self.debits_cents,
            "evidence": {key: dict(value) for key, value in self.evidence.items()},
        }

    def __getitem__(self, key: str) -> Any:
        return self.as_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.as_dict().get(key, default)


def _split_pages(pages_text: Sequence[str] | str) -> list[str]:
    if isinstance(pages_text, str):
        return pages_text.split("\f") if "\f" in pages_text else [pages_text]
    return [str(page) for page in pages_text]


def _label_regex(label: str) -> re.Pattern[str]:
    body = r"\s+".join(re.escape(part) for part in label.split())
    return re.compile(rf"(?<!\w){body}(?!\w)", re.IGNORECASE)


def _amount_cents(match: re.Match[str], *, figure: str, kind: str | None) -> int:
    cents = dollars_to_cents(Decimal(match.group("num").replace(",", "")))
    if figure not in _BALANCE_FIGURES:
        return abs(cents)
    negative = bool(match.group("open") or match.group("lead") or match.group("lead2") or match.group("trail"))
    code = (match.group("code") or "").upper()
    if code == ("CR" if _is_card(kind) else "DR"):
        negative = True
    return -abs(cents) if negative else abs(cents)


def locate_summary(
    pages_text: Sequence[str] | str,
    kind: str | None = None,
    *,
    conn: sqlite3.Connection | None = None,
    labels: Mapping[str, Sequence[str]] | None = None,
) -> SummaryFigures:
    """Locate printed opening/closing/credits/debits figures via the label pack.

    ``labels`` replaces the label pack entirely when given (figures absent from it are not
    located). Earlier labels win; within a label the first matching line in document order wins.
    Only an amount on the same line, after the label, counts.
    """
    normalized_kind = _normalize_kind(kind)
    pages = _split_pages(pages_text)
    if labels is None:
        pack = load_summary_labels(conn)
    else:
        pack = {figure: _as_label_list(list(labels.get(figure) or [])) for figure in _FIGURES}

    lines_by_page = [[line.strip() for line in page.splitlines()] for page in pages]
    figures = SummaryFigures()
    for figure in _FIGURES:
        found = False
        for label in pack.get(figure, []):
            pattern = _label_regex(label)
            for page_idx, lines in enumerate(lines_by_page):
                for line_idx, line in enumerate(lines):
                    label_match = pattern.search(line)
                    if label_match is None:
                        continue
                    amount_match = _AMOUNT_RE.search(line, label_match.end())
                    if amount_match is None:
                        continue
                    setattr(
                        figures,
                        f"{figure}_cents",
                        _amount_cents(amount_match, figure=figure, kind=normalized_kind),
                    )
                    figures.evidence[figure] = {"page": page_idx + 1, "line": line_idx + 1, "text": line}
                    found = True
                    break
                if found:
                    break
            if found:
                break
    return figures


def _digit_strings(value_cents: int) -> list[str]:
    magnitude = abs(int(value_cents))
    dollars, cents = divmod(magnitude, 100)
    return [f"{dollars:,}.{cents:02d}", f"{dollars}.{cents:02d}"]


def _digit_pattern(value_cents: int) -> re.Pattern[str]:
    alternatives = "|".join(re.escape(text) for text in dict.fromkeys(_digit_strings(value_cents)))
    return re.compile(rf"(?<![\d,])(?:{alternatives})(?!\d)")


def verify_model_figure(
    value_cents: int | None,
    pages_text: Sequence[str] | str,
    *,
    evidence_text: str | None = None,
    page: int | None = None,
) -> tuple[bool, dict[str, Any] | None]:
    """Accept a model-transcribed figure only if its digit string occurs verbatim in the page text.

    When ``page`` (1-based) is given only that page is searched. When ``evidence_text`` is
    supplied, it must match at least one line of the searched pages and the digit string must
    occur on one of those matching lines.
    Returns ``(True, {"page", "line", "text"})`` or ``(False, None)``.
    """
    if value_cents is None or isinstance(value_cents, bool):
        return False, None
    pages = _split_pages(pages_text)
    if page is not None:
        if not 1 <= page <= len(pages):
            return False, None
        candidates = [(page, pages[page - 1])]
    else:
        candidates = list(enumerate(pages, start=1))

    pattern = _digit_pattern(int(value_cents))
    hits: list[tuple[int, int, str]] = []
    for page_no, text in candidates:
        for line_no, raw_line in enumerate(text.splitlines(), start=1):
            line = raw_line.strip()
            if pattern.search(line):
                hits.append((page_no, line_no, line))
    if not hits:
        return False, None

    probe = _normalize_label(evidence_text) if evidence_text and evidence_text.strip() else None
    if probe is not None:
        cited = [
            (page_no, line_no, line)
            for page_no, text in candidates
            for line_no, raw_line in enumerate(text.splitlines(), start=1)
            for line in [raw_line.strip()]
            if probe in _normalize_label(line)
        ]
        if not cited:
            return False, None
        cited_hits = [hit for hit in hits if hit in cited]
        if not cited_hits:
            return False, None
        hits = cited_hits

    page_no, line_no, line = hits[0]
    return True, {"page": page_no, "line": line_no, "text": line}


def _signed_model_cents_from_line(
    value_cents: int,
    line: str,
    *,
    figure: str,
    kind: str | None,
) -> int:
    if figure not in _BALANCE_FIGURES:
        return abs(value_cents)
    if value_cents < 0:
        return value_cents
    target_abs = abs(int(value_cents))
    for match in _AMOUNT_RE.finditer(line):
        try:
            matched_abs = abs(dollars_to_cents(Decimal(match.group("num").replace(",", ""))))
        except (InvalidOperation, ValueError):
            continue
        if matched_abs == target_abs:
            return _amount_cents(match, figure=figure, kind=kind)
    return value_cents


_MONTHS = {name: number for number, names in enumerate(
    (("jan", "january"), ("feb", "february"), ("mar", "march"), ("apr", "april"), ("may",), ("jun", "june"),
     ("jul", "july"), ("aug", "august"), ("sep", "sept", "september"), ("oct", "october"), ("nov", "november"),
     ("dec", "december")), start=1) for name in names}
_ISO_DATE_RE = re.compile(r"(?<!\d)\d{4}-(\d{1,2})-(\d{1,2})(?!\d)")
_NUMERIC_DATE_RE = re.compile(r"(?<![\d/-])(\d{1,2})[/-](\d{1,2})(?:[/-]\d{2,4})?(?![\d/])")
_NAMED_DATE_RE = re.compile(r"\b([a-z]{3,9})\.?\s+(\d{1,2})(?!\d)|(?<!\d)(\d{1,2})\s+([a-z]{3,9})\b", re.IGNORECASE)
_WORD_RE = re.compile(r"[a-z0-9]+")


def _month_day(value: Any) -> tuple[int, int] | None:
    try:
        parsed = date.fromisoformat(str(value or "").strip()[:10])
    except ValueError:
        return None
    return parsed.month, parsed.day


def _line_dates(line: str) -> list[tuple[tuple[int, int], int, int]]:
    """Each date printed on ``line`` as (month, day) with its span; the year is not compared (statements omit it)."""
    found = [((int(m.group(1)), int(m.group(2))), m.start(), m.end()) for m in _ISO_DATE_RE.finditer(line)]
    blanked = _ISO_DATE_RE.sub(lambda m: " " * len(m.group(0)), line)
    found += [((int(m.group(1)), int(m.group(2))), m.start(), m.end()) for m in _NUMERIC_DATE_RE.finditer(blanked)]
    for m in _NAMED_DATE_RE.finditer(line):
        month = _MONTHS.get((m.group(1) or m.group(4)).lower())
        if month is not None:
            found.append(((month, int(m.group(2) or m.group(3))), m.start(), m.end()))
    return found


def _edges(line: str, start: int, end: int) -> str:
    """What a printed field sits between: the characters either side of it (blank, line edge, or a separator)."""
    before = line[start - 1] if start > 0 else "^"
    after = line[end] if end < len(line) else "$"
    return ("_" if before.isspace() else before) + ("_" if after.isspace() else after)


def _description_words(description: Any) -> set[str]:
    return {word for word in _WORD_RE.findall(str(description or "").lower()) if len(word) >= 3 and not word.isdigit()}


def rows_not_in_statement(
    pages_text: Sequence[str] | str,
    transactions: Sequence[Mapping[str, Any] | int],
) -> list[int]:
    """Indexes of extracted rows the statement text does not print (as many times as they are claimed).

    A row is printed on a line that carries its amount and either its date or most of its description's
    words. A row claimed n times needs n such lines in one layout (how the line's date and amount sit:
    the separators around them and their order). A statement that prints each row twice in two layouts
    (a machine line and a human line) prints it once; two identical purchases on one day are two lines of
    the same layout. Rows past the printed count are the extra claims, in extraction order. Bare amounts
    (no date or description) and an empty text cannot be checked and are not listed.

    A text that keeps its columns apart (no extracted row's amount shares a line with its date or
    description, as some PDFs lay tables out) has no row lines to count: there a row is printed as many
    times as its amount appears.
    """
    lines = [line.strip() for page in _split_pages(pages_text) for line in page.splitlines() if line.strip()]
    if not lines:
        return []
    amounts_by_cents: dict[int, list[tuple[int, int, int]]] = {}
    for line_idx, line in enumerate(lines):
        for match in _AMOUNT_RE.finditer(line):
            try:
                cents = abs(dollars_to_cents(Decimal(match.group("num").replace(",", ""))))
            except (InvalidOperation, ValueError):
                continue
            bucket = amounts_by_cents.setdefault(cents, [])
            if not bucket or bucket[-1][0] != line_idx:
                bucket.append((line_idx, match.start("num"), match.end("num")))

    claims: dict[tuple[int, tuple[int, int] | None], list[int]] = {}
    for idx, row in enumerate(transactions):
        if not isinstance(row, Mapping) or (row.get("date") is None and row.get("description") is None):
            continue
        claims.setdefault((abs(_transaction_cents(row)), _month_day(row.get("date"))), []).append(idx)

    printed_by_claim: dict[tuple[int, tuple[int, int] | None], int] = {}
    for (cents, month_day), indexes in claims.items():
        descriptions = [words for words in (_description_words(transactions[i].get("description")) for i in indexes) if words]
        layouts: dict[str, int] = {}
        for line_idx, amount_start, amount_end in amounts_by_cents.get(cents, ()):
            line = lines[line_idx]
            date_span = next(((s, e) for md, s, e in _line_dates(line) if md == month_day), None)
            line_words = set(_WORD_RE.findall(line.lower()))
            if date_span is None and not any(2 * len(words & line_words) >= len(words) for words in descriptions):
                continue
            layout = _edges(line, amount_start, amount_end)
            if date_span is not None:
                order = "<" if date_span[0] < amount_start else ">"
                layout = _edges(line, *date_span) + order + layout
            layouts[layout] = layouts.get(layout, 0) + 1
        printed_by_claim[(cents, month_day)] = max(layouts.values(), default=0)
    if not any(printed_by_claim.values()):
        printed_by_claim = {claim: len(amounts_by_cents.get(claim[0], ())) for claim in claims}

    unprinted: list[int] = []
    for claim, indexes in claims.items():
        unprinted.extend(indexes[printed_by_claim[claim]:])
    return sorted(unprinted)


@dataclass
class TieoutResult:
    status: str
    method: str
    kind: str | None
    opening_cents: int | None
    closing_cents: int | None
    net_cents: int
    expected_closing_cents: int | None
    delta_cents: int | None
    credits_cents: int | None
    debits_cents: int | None
    credits_delta_cents: int | None
    debits_delta_cents: int | None
    tolerance_cents: int
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    rejected_model_figures: list[dict[str, Any]] = field(default_factory=list)
    evidence: dict[str, dict[str, Any]] = field(default_factory=dict)
    # Extracted rows the statement text does not print (``rows_not_in_statement``), and whether the roll
    # counted them (the user kept them) or left them out.
    not_in_statement: list[dict[str, Any]] = field(default_factory=list)
    not_in_statement_kept: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "method": self.method,
            "kind": self.kind,
            "opening_cents": self.opening_cents,
            "closing_cents": self.closing_cents,
            "net_cents": self.net_cents,
            "expected_closing_cents": self.expected_closing_cents,
            "delta_cents": self.delta_cents,
            "credits_cents": self.credits_cents,
            "debits_cents": self.debits_cents,
            "credits_delta_cents": self.credits_delta_cents,
            "debits_delta_cents": self.debits_delta_cents,
            "tolerance_cents": self.tolerance_cents,
            "conflicts": [dict(item) for item in self.conflicts],
            "rejected_model_figures": [dict(item) for item in self.rejected_model_figures],
            "evidence": {key: dict(value) for key, value in self.evidence.items()},
            "not_in_statement": [dict(item) for item in self.not_in_statement],
            "not_in_statement_kept": self.not_in_statement_kept,
        }

    def __getitem__(self, key: str) -> Any:
        return self.as_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.as_dict().get(key, default)


def _transaction_cents(item: Mapping[str, Any] | int) -> int:
    if isinstance(item, bool):
        raise ValueError("transaction amount must be numeric, not boolean")
    if isinstance(item, int):
        return item
    if not isinstance(item, Mapping):
        raise ValueError(f"unsupported transaction entry: {item!r}")
    if item.get("amount_cents") is not None:
        value = item["amount_cents"]
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("amount_cents must be an integer")
        return value
    amount = item.get("amount")
    if amount is None or isinstance(amount, bool):
        raise ValueError("transaction requires amount_cents or amount")
    try:
        return dollars_to_cents(Decimal(str(amount)))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"invalid transaction amount: {amount!r}") from exc


def _model_value_cents(key: str, value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        if key.endswith("_cents"):
            if isinstance(value, int):
                return value
            return int(Decimal(str(value)))
        return dollars_to_cents(Decimal(str(value)))
    except (InvalidOperation, ValueError):
        return None


def _balance_roll(
    opening: int, closing: int, net_cents: int, kind: str | None, tolerance_cents: int
) -> tuple[int, int, str]:
    """The expected closing balance, how far the printed one is from it, and whether that is within tolerance."""
    expected = opening - net_cents if _is_card(kind) else opening + net_cents
    delta = closing - expected
    return expected, delta, "matched" if abs(delta) <= tolerance_cents else "mismatch"


def tieout(
    pages_text: Sequence[str] | str,
    transactions: Sequence[Mapping[str, Any] | int],
    *,
    kind: str | None = None,
    model_summary: Mapping[str, Any] | None = None,
    tolerance_cents: int = 0,
    conn: sqlite3.Connection | None = None,
    labels: Mapping[str, Sequence[str]] | None = None,
) -> TieoutResult:
    """Check the cents-exact balance roll of a statement against its extracted transactions.

    Checking/savings: ``opening + Σamount == closing``.
    Credit card (balances are amounts owed): ``closing - opening == -Σamount``.
    Printed credits/debits totals only feed the diagnostic ``*_delta_cents`` fields.

    Only rows the statement prints are its rows (``rows_not_in_statement``): the roll leaves the others
    out and lists them, so a row the extraction made up never makes the totals add up. A user who keeps
    them gets ``keep_not_in_statement`` of this result.
    """
    normalized_kind = _normalize_kind(kind)
    pages = _split_pages(pages_text)
    unprinted = set(rows_not_in_statement(pages, transactions))
    not_in_statement = [
        {
            "index": idx,
            "date": transactions[idx].get("date"),
            "description": transactions[idx].get("description"),
            "amount_cents": _transaction_cents(transactions[idx]),
        }
        for idx in sorted(unprinted)
    ]
    amounts = [_transaction_cents(item) for idx, item in enumerate(transactions) if idx not in unprinted]
    net_cents = sum(amounts)

    located = locate_summary(pages, normalized_kind, conn=conn, labels=labels)
    if normalized_kind is None:
        inferred_kind = _infer_kind_from_summary(located, pages)
        if inferred_kind is not None:
            normalized_kind = inferred_kind
            if _is_card(normalized_kind):
                # Re-locate with the inferred kind so CR/DR balance signs are
                # interpreted for a card (e.g. a ``CR`` closing balance).
                located = locate_summary(pages, normalized_kind, conn=conn, labels=labels)
    summary = model_summary or {}
    evidence_map = summary.get("summary_evidence")
    if not isinstance(evidence_map, Mapping):
        evidence_map = {}

    resolved: dict[str, int | None] = {}
    from_regex: dict[str, bool] = {}
    evidence: dict[str, dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for figure in _FIGURES:
        regex_cents = getattr(located, f"{figure}_cents")
        model_cents: int | None = None
        model_evidence: dict[str, Any] | None = None

        for key in _MODEL_KEYS[figure]:
            raw = summary.get(key)
            if raw is None:
                continue
            value = _model_value_cents(key, raw)
            cited = evidence_map.get(key)
            if cited is None:
                cited = evidence_map.get(figure)
            if cited is None and figure == "closing":
                cited = evidence_map.get("closing_balance") or evidence_map.get("new_balance")
            cited_text = cited if isinstance(cited, str) else None
            from_balance_line = False
            if cited_text is None and figure in located.evidence:
                # When model gave no summary_evidence for this figure, prefer checking the
                # regex-located line first if the digits appear there so sign/CR markers align.
                loc_line = str(located.evidence[figure].get("text") or "")
                if value is not None and loc_line and _digit_pattern(int(value)).search(loc_line):
                    ok, found_evidence = True, dict(located.evidence[figure])
                    from_balance_line = True
                else:
                    ok, found_evidence = verify_model_figure(value, pages, evidence_text=None)
            else:
                ok, found_evidence = verify_model_figure(value, pages, evidence_text=cited_text)
                from_balance_line = cited_text is not None
            if ok and value is not None and found_evidence is not None:
                model_cents = (
                    _signed_model_cents_from_line(
                        value,
                        str(found_evidence.get("text") or ""),
                        figure=figure,
                        kind=normalized_kind,
                    )
                    if from_balance_line
                    else (abs(value) if figure not in _BALANCE_FIGURES else value)
                )
                model_evidence = found_evidence
            else:
                rejected.append(
                    {
                        "figure": figure,
                        "key": key,
                        "value": raw,
                        "value_cents": value,
                        "reason": (
                            "cited evidence line not found in statement text"
                            if cited_text is not None
                            else "digit string not found in statement text"
                        ),
                    }
                )
            break
        if regex_cents is not None and model_cents is not None and regex_cents != model_cents:
            conflicts.append({"figure": figure, "regex_cents": regex_cents, "model_cents": model_cents})
            resolved[figure] = None
            from_regex[figure] = False
            evidence[figure] = dict(located.evidence[figure])
        elif regex_cents is not None:
            resolved[figure] = regex_cents
            from_regex[figure] = True
            evidence[figure] = dict(located.evidence[figure])
        elif model_cents is not None:
            resolved[figure] = model_cents
            from_regex[figure] = False
            if model_evidence is not None:
                evidence[figure] = dict(model_evidence)
        else:
            resolved[figure] = None
            from_regex[figure] = False

    opening = resolved["opening"]
    closing = resolved["closing"]
    credits = resolved["credits"]
    debits = resolved["debits"]

    balance_conflicts = [c for c in conflicts if c.get("figure") in _BALANCE_FIGURES]
    expected: int | None = None
    delta: int | None = None
    if balance_conflicts:
        status, method = "mismatch", "conflict"
    elif opening is None or closing is None:
        status, method = "no_totals", "none"
    else:
        if normalized_kind is None:
            # Neither the caller nor the text says what the account is: the balance
            # roll does when exactly one direction ties out (a bank balance grows with
            # deposits; a card balance, an amount owed, shrinks with payments).
            bank_ok = abs(closing - (opening + net_cents)) <= tolerance_cents
            card_ok = abs(closing - (opening - net_cents)) <= tolerance_cents
            if bank_ok != card_ok:
                normalized_kind = "credit_card" if card_ok else "depository"
        expected, delta, status = _balance_roll(opening, closing, net_cents, normalized_kind, tolerance_cents)
        method = "printed_summary" if from_regex["opening"] and from_regex["closing"] else "model_verified"
    if normalized_kind == "depository":
        # A bank statement is the savings or checking account its own text names.
        normalized_kind = _bank_account_named(pages) or normalized_kind
    computed_credits = sum(amount for amount in amounts if amount > 0)
    computed_debits = -sum(amount for amount in amounts if amount < 0)
    return TieoutResult(
        status=status,
        method=method,
        kind=normalized_kind,
        opening_cents=opening,
        closing_cents=closing,
        net_cents=net_cents,
        expected_closing_cents=expected,
        delta_cents=delta,
        credits_cents=credits,
        debits_cents=debits,
        credits_delta_cents=None if credits is None else credits - computed_credits,
        debits_delta_cents=None if debits is None else debits - computed_debits,
        tolerance_cents=tolerance_cents,
        conflicts=conflicts,
        rejected_model_figures=rejected,
        evidence=evidence,
        not_in_statement=not_in_statement,
    )


def keep_not_in_statement(result: Mapping[str, Any]) -> dict[str, Any]:
    """``result`` (``TieoutResult.as_dict()``) with the rows the statement does not print counted: the user kept them.

    The roll adds them to the rows' net, and the totals are never verified: a kept row that makes the arithmetic
    work is still a row the statement does not print.
    """
    kept = dict(result)
    unprinted = [int(item["amount_cents"]) for item in result.get("not_in_statement") or []]
    if not unprinted:
        return kept
    kept["not_in_statement_kept"] = True
    kept["net_cents"] = int(result["net_cents"]) + sum(unprinted)
    if result.get("credits_delta_cents") is not None:
        kept["credits_delta_cents"] = int(result["credits_delta_cents"]) - sum(a for a in unprinted if a > 0)
    if result.get("debits_delta_cents") is not None:
        kept["debits_delta_cents"] = int(result["debits_delta_cents"]) + sum(a for a in unprinted if a < 0)
    if result.get("expected_closing_cents") is not None:
        expected, delta, status = _balance_roll(
            int(result["opening_cents"]),
            int(result["closing_cents"]),
            kept["net_cents"],
            result.get("kind"),
            int(result.get("tolerance_cents") or 0),
        )
        kept.update(expected_closing_cents=expected, delta_cents=delta, status="mismatch")
        if status == "matched":
            kept["method"] = "not_in_statement"
    return kept


def _statement_period_dates(period: str | None) -> tuple[date | None, date | None]:
    if not period:
        return None, None
    parts = str(period).split("..")
    if len(parts) != 2:
        return None, None
    try:
        return date.fromisoformat(parts[0]), date.fromisoformat(parts[1])
    except ValueError:
        return None, None


def compute_statement_tieout(
    conn: sqlite3.Connection,
    *,
    year: int,
    account_id: str | None = None,
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Recompute committed PDF rolls without changing the database.

    A statement belongs to the year of its period end, including cycles starting
    in the preceding year. Legacy batches without a period use the latest printed
    transaction date for year selection, and infer an account only when their
    namespace contains exactly one account. Missing months are gaps *between*
    observed statement-end months, computed independently for each account.
    Imports sharing a period end are alternatives, not consecutive cycles; every
    distinct boundary balance is checked against the next observed endpoint.
    Each statement exposes its effective ``kind`` for evidence validation:
    saved kinds take precedence, card aliases normalize to ``credit_card``, and
    unsupported account kinds use ``depository`` arithmetic.

    Rows are the batch's ``dedupe_key`` namespace (``importers.pdf.batch_namespace_where``): whole-file,
    ordinal-section (``sN``), and page-section (``p3-4``) namespaces stay separate. Activity and transaction
    dates never filter a statement's printed rows.
    """
    from .importers.pdf import batch_key_prefix, batch_namespace_where

    tolerance = load_tieout_tolerance(conn)
    batches = conn.execute(
        """
        SELECT b.*, a.account_type AS linked_account_type
          FROM import_batches b
          LEFT JOIN accounts a ON a.id = b.account_id
         WHERE b.source_type = 'pdf' AND (? IS NULL OR b.id = ?)
         ORDER BY b.statement_period, b.id
        """,
        (batch_id, batch_id),
    ).fetchall()
    statements: list[dict[str, Any]] = []
    chains: dict[str, list[tuple[date, dict[str, Any]]]] = {}
    counts = {"matched": 0, "mismatch": 0, "no_totals": 0}
    for raw_batch in batches:
        batch = dict(raw_batch)
        section = str(batch["section_key"] or "").strip() or None
        where, params = batch_namespace_where(batch_key_prefix(batch["bank_parser"], batch["file_hash_sha256"], section))
        rows = conn.execute(
            f"""
            SELECT account_id, SUM(amount_cents) AS net_cents,
                   SUM(CASE WHEN amount_cents > 0 THEN amount_cents ELSE 0 END) AS credits_cents,
                   SUM(CASE WHEN amount_cents < 0 THEN -amount_cents ELSE 0 END) AS debits_cents,
                   MAX(date) AS latest_date
              FROM transactions
             WHERE {where}
             GROUP BY account_id
            """,
            params,
        ).fetchall()
        resolved_account = batch["account_id"]
        if resolved_account is None and len(rows) == 1:
            resolved_account = rows[0]["account_id"]
        if account_id is not None and resolved_account != account_id:
            continue
        _, period_end = _statement_period_dates(batch["statement_period"])
        latest_date = max((str(row["latest_date"]) for row in rows if row["latest_date"]), default="")
        statement_year = period_end.year if period_end else (int(latest_date[:4]) if latest_date else None)
        if statement_year != int(year):
            continue
        try:
            saved = json.loads(batch["tieout_json"] or "{}")
        except (TypeError, ValueError):
            saved = {}
        if not isinstance(saved, dict):
            saved = {}
        raw_kind = saved.get("kind") or batch["linked_account_type"]
        if not raw_kind and resolved_account is not None:
            account = conn.execute("SELECT account_type FROM accounts WHERE id = ?", (resolved_account,)).fetchone()
            if account is not None:
                raw_kind = account["account_type"]
        # Non-statement account kinds (loan, investment, etc.) use the bank roll.
        # Preserve saved card kinds even when the linked account has another type.
        kind = str(raw_kind or "").strip().lower()
        if kind in _CARD_KINDS:
            kind = "credit_card"
        elif kind not in _DEPOSITORY_KINDS:
            kind = "depository"
        opening = batch["opening_balance_cents"]
        closing = batch["new_balance_cents"]
        credits = batch["total_payments_cents"]
        debits = batch["total_charges_cents"]
        net = sum(row["net_cents"] for row in rows)
        method = batch["tieout_method"] or saved.get("method")
        if method == "conflict":
            status = "mismatch"
        elif opening is None or closing is None:
            status, method = "no_totals", "none"
        else:
            expected = opening - net if _is_card(kind) else opening + net
            status = "matched" if abs(closing - expected) <= tolerance else "mismatch"
            method = method if method and method != "none" else "printed_summary"
        statement = {
            "batch_id": batch["id"],
            "file": batch["file_path"],
            "section": section,
            "account_id": resolved_account,
            "period": batch["statement_period"],
            # The statement's month: its period end, else (no printed period) its latest printed transaction, the
            # same date that selects its year above.
            "month": f"{period_end:%Y-%m}" if period_end else (latest_date[:7] or None),
            "kind": kind,
            "opening_cents": opening,
            "net_cents": net,
            "closing_cents": closing,
            "status": status,
            "method": method,
            "credits_delta_cents": None if credits is None else credits - sum(row["credits_cents"] for row in rows),
            "debits_delta_cents": None if debits is None else debits - sum(row["debits_cents"] for row in rows),
        }
        statements.append(statement)
        counts[status] += 1
        if resolved_account is not None and period_end is not None:
            chains.setdefault(resolved_account, []).append((period_end, statement))

    breaks: list[dict[str, Any]] = []
    missing: set[str] = set()
    for chain_account, chain in sorted(chains.items()):
        by_endpoint: dict[date, list[dict[str, Any]]] = {}
        for endpoint, statement in chain:
            by_endpoint.setdefault(endpoint, []).append(statement)
        endpoints = sorted(by_endpoint.items())
        for (previous_end, previous), (next_end, following) in zip(endpoints, endpoints[1:]):
            # Alternate imports of the same endpoint are not consecutive cycles.
            # Check every distinct boundary balance so disagreeing alternatives
            # cannot hide a real break by sorting last.
            closings = {row["closing_cents"] for row in previous} - {None}
            openings = {row["opening_cents"] for row in following} - {None}
            for closing in sorted(closings):
                for opening in sorted(openings):
                    if closing != opening:
                        breaks.append({
                            "account_id": chain_account,
                            "after": previous_end.isoformat(),
                            "closing_cents": closing,
                            "next_opening_cents": opening,
                            "delta_cents": opening - closing,
                        })
            # Month arithmetic avoids assuming calendar-month statement cycles.
            month = previous_end.year * 12 + previous_end.month
            next_month = next_end.year * 12 + next_end.month
            for ordinal in range(month + 1, next_month):
                month_year, month_index = divmod(ordinal - 1, 12)
                missing.add(f"{month_year:04d}-{month_index + 1:02d}")
    summary = {
        **counts,
        "ok": counts["mismatch"] == 0 and not breaks,
    }
    return {
        "data": {
            "statements": statements,
            "chain": {"breaks": breaks, "missing_periods": sorted(missing)},
            "summary": dict(summary),
        },
        "summary": summary,
    }


def statement_month_states(conn: sqlite3.Connection, year: int) -> dict[tuple[str, str], dict[str, Any]]:
    """Each imported statement month as its tie-out records it: ``{(account_id, "YYYY-MM"): {...}}``.

    The month is the statement's ``month`` (its period end, else its latest printed transaction). ``state`` is
    ``reconciled`` when its committed rows roll the
    statement's opening balance to its closing balance (``compute_statement_tieout`` ``matched``, the same check
    ``tax sources mark --reconcile-method balance_roll`` validates), else ``acquired`` (imported, not tied);
    ``statement`` is that tie-out row. Alternate imports of one month count as the best of them.
    """
    states: dict[tuple[str, str], dict[str, Any]] = {}
    for statement in compute_statement_tieout(conn, year=year)["data"]["statements"]:
        if statement["account_id"] is None or statement["month"] is None:
            continue
        key = (str(statement["account_id"]), statement["month"])
        state = "reconciled" if statement["status"] == "matched" else "acquired"
        if key not in states or (state == "reconciled" and states[key]["state"] != "reconciled"):
            states[key] = {"state": state, "statement": statement}
    return states


__all__ = [
    "SETTINGS_KEY_SUMMARY_LABELS",
    "SETTINGS_KEY_TIEOUT_TOLERANCE",
    "SummaryFigures",
    "TieoutResult",
    "keep_not_in_statement",
    "load_summary_labels",
    "compute_statement_tieout",
    "statement_month_states",
    "load_tieout_tolerance",
    "locate_summary",
    "rows_not_in_statement",
    "tieout",
    "verify_model_figure",
]
