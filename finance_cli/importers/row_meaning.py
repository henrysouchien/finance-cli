"""What a statement reader's rows mean, in plain words, and whether the file itself agrees with that meaning.

The import convention (``importers._parse_amount_to_cents``): a negative ``Amount`` is money out of the account
(spending, a withdrawal, a card charge) and a positive ``Amount`` is money in (pay, a deposit, a refund, a payment
onto a card). ``Is Payment`` marks money moving between the user's own accounts or paying off a card or loan; a
flagged row counts as a transfer, never as income or spending. A reader that gets either wrong still parses, so a
reader test states each row's meaning (``reads_as``) and checks it against what the raw file says on its own
(``meaning_check``): the direction against a debit/credit or type column, separate money-out and money-in columns,
a running balance whose steps give each row's direction, and pay or refund words on a row the reader records as
money out; the payment flag against income words, a flag that covers a whole direction (the sign deciding, not the
row), and the file's type or category column.
"""

from __future__ import annotations

import csv
import re
import unicodedata
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping

from ..models import normalize_date

_LINES_PER_DIRECTION = 3

# Raw-file column headers (accent-folded, lower case) and the direction their values give.
_TYPE_HEADERS = frozenset(
    {
        "type",
        "transaction type",
        "txn type",
        "details",
        "debit/credit",
        "credit/debit",
        "debit or credit",
        "credit or debit",
        "dr/cr",
        "cr/dr",
        "tipo",
    }
)
_OUT_TYPES = frozenset({"debit", "dr", "withdrawal", "sale", "purchase", "charge", "cargo", "debito", "retiro"})
_IN_TYPES = frozenset({"credit", "cr", "deposit", "refund", "return", "abono", "credito", "ingreso"})
_OUT_HEADERS = frozenset(
    {
        "debit",
        "debits",
        "debit amount",
        "withdrawal",
        "withdrawals",
        "withdrawal amount",
        "money out",
        "paid out",
        "cargo",
        "cargos",
        "retiro",
        "retiros",
        "debe",
    }
)
_IN_HEADERS = frozenset(
    {
        "credit",
        "credits",
        "credit amount",
        "deposit",
        "deposits",
        "deposit amount",
        "money in",
        "paid in",
        "abono",
        "abonos",
        "haber",
    }
)
_BALANCE_WORDS = ("balance", "saldo", "solde")
# Words that name money coming in; on a row the reader records as money out they contradict it.
_INFLOW_WORDS = re.compile(r"\b(payroll|paycheck|salary|nomina|refund|direct dep\w*)\b")
# Accounts whose running balance is what the user owes: a charge raises it.
_OWED_ACCOUNT_TYPES = frozenset({"credit_card", "loan"})
# Words that name income; on money in that the reader flags as a payment or transfer they contradict the flag.
_INCOME_WORDS = re.compile(
    r"\b(payroll|paycheck|salary|salaries|wages?|nomina|refund\w*|interest|dividends?|direct dep\w*|cash ?back|rebate)\b"
)
# Words that name money moving between the user's own accounts or paying a card or loan: a flag's counterpart.
_TRANSFER_WORDS = re.compile(
    r"\b(transfers?|xfers?|xfr|trf|tfr|payments?|pymts?|pmts?|autopay|epay\w*|thank you|traspasos?|"
    r"transferencias?|pagos?|virement)\b"
)
# Raw-file columns that name a row's kind: a type column (a free-text "Details" column excepted) or a category.
_KIND_HEADERS = (_TYPE_HEADERS - {"details"}) | {
    "category",
    "categories",
    "transaction category",
    "categoria",
    "categorie",
    "kategorie",
}
# Kind values that only give a direction, which says nothing about whether a row is a transfer.
_DIRECTION_ONLY_KINDS = frozenset({"debit", "credit", "dr", "cr", "debito", "credito"})
# More rows than this before a flag covering a whole direction reads as the sign deciding.
_COUPLE = 2


def _fold(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", str(text))
    plain = "".join(char for char in decomposed if not unicodedata.combining(char))
    return " ".join(plain.lower().split())


def _row_cents(row: Mapping[str, Any]) -> int | None:
    cleaned = str(row.get("Amount") or "").strip().replace("$", "").replace(",", "")
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = f"-{cleaned[1:-1]}"
    try:
        return int((Decimal(cleaned) * 100).to_integral_value())
    except InvalidOperation:
        return None


def _is_payment(row: Mapping[str, Any]) -> bool:
    return str(row.get("Is Payment") or "").strip().lower() in {"1", "true", "yes", "y"}


def _money(cents: int) -> str:
    return f"${abs(cents) / 100:,.2f}"


def _plain_amount(cents: int) -> str:
    return f"{abs(cents) / 100:.2f}"


def _name(description: str) -> str:
    text = " ".join(str(description or "").split()) or "an unnamed payee"
    return text.title() if text.isupper() else text


def _when(raw_date: str) -> str:
    try:
        day = date.fromisoformat(normalize_date(str(raw_date).strip()))
    except Exception:
        return str(raw_date).strip()
    return f"{day.strftime('%b')} {day.day}, {day.year}"


def _phrase(row: Mapping[str, Any], cents: int) -> str:
    amount = _money(cents)
    name = _name(str(row.get("Description") or ""))
    when = _when(str(row.get("Date") or ""))
    if _is_payment(row):
        way = "out" if cents < 0 else "in"
        return f"you moved {amount} {way} as a payment or transfer ({name}) on {when}"
    if cents < 0:
        return f"you spent {amount} at {name} on {when}"
    return f"you received {amount} from {name} on {when}"


def reads_as(rows: Iterable[Mapping[str, Any]], *, unverified: str | None = None) -> dict[str, Any]:
    """The rows' meaning: a few rows each way as phrases, and the money in and out across all rows.

    ``lines`` hold up to three money-out and three money-in rows in file order, e.g. "you spent $8.40 at Panaderia
    Sol on Oct 6, 2026" and "you received $1,500.00 from Nomina Kestrel on Oct 25, 2026", each direction's other rows
    counted ("and 4 more rows of money out"), then ``unverified`` (``meaning_check``) when the file could not confirm
    which way some of the money moved, so the person confirming the lines reads that the signs are the reader's alone.
    """
    outs: list[str] = []
    ins: list[str] = []
    money_in = money_out = rows_in = rows_out = 0
    for row in rows:
        cents = _row_cents(row)
        if not cents:
            continue
        if cents < 0:
            rows_out += 1
            money_out -= cents
            if len(outs) < _LINES_PER_DIRECTION:
                outs.append(_phrase(row, cents))
        else:
            rows_in += 1
            money_in += cents
            if len(ins) < _LINES_PER_DIRECTION:
                ins.append(_phrase(row, cents))
    for shown, count, way in ((outs, rows_out, "out"), (ins, rows_in, "in")):
        if count > len(shown):
            more = count - len(shown)
            shown.append(f"and {more} more row{'s' if more != 1 else ''} of money {way}")
    return {
        "lines": [*outs, *ins, *([unverified] if unverified else [])],
        "money_in": _plain_amount(money_in),
        "money_out": _plain_amount(money_out),
        "rows_in": rows_in,
        "rows_out": rows_out,
    }


def _raw_number(cell: str) -> Decimal | None:
    """A number as a bank file writes it: "-8,40", "1.234,56", "1,234.56", "(12.00)", "$5", "12.00-"."""
    text = str(cell or "").strip().replace("\u00a0", "").replace(" ", "")
    for symbol in ("$", "€", "£"):
        text = text.replace(symbol, "")
    negative = (text.startswith("(") and text.endswith(")")) or text.startswith("-") or text.endswith("-")
    text = text.strip("()+-")
    if not re.fullmatch(r"\d[\d.,']*", text):
        return None
    text = text.replace("'", "")
    if "," in text and "." in text:
        decimal_mark = "," if text.rfind(",") > text.rfind(".") else "."
    elif "," in text:
        decimal_mark = "," if text.count(",") == 1 and re.search(r",\d{1,2}$", text) else ""
    elif "." in text:
        decimal_mark = "." if text.count(".") == 1 else ""
    else:
        decimal_mark = ""
    thousands = {",", "."} - {decimal_mark}
    for mark in thousands:
        text = text.replace(mark, "")
    if decimal_mark:
        text = text.replace(decimal_mark, ".")
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None
    return -value if negative else value


def _cents_of(value: Decimal) -> int:
    return int((value * 100).to_integral_value())


def _raw_table(lines: list[str]) -> tuple[list[str], list[list[str]]] | None:
    """The file's header and its data rows, under the delimiter that gives the most rows of one width."""
    text_lines = [line.rstrip("\r\n") for line in lines if line.strip()]
    best: tuple[int, int, list[list[str]]] | None = None
    for delimiter in (",", ";", "\t", "|"):
        parsed = list(csv.reader(text_lines, delimiter=delimiter))
        widths = Counter(len(row) for row in parsed if len(row) > 1)
        if not widths:
            continue
        width, count = widths.most_common(1)[0]
        if best is None or (count, width) > (best[0], best[1]):
            best = (count, width, parsed)
    if best is None:
        return None
    _count, width, parsed = best
    for index, row in enumerate(parsed):
        if len(row) == width and all(_raw_number(cell) is None for cell in row) and any(
            re.search(r"[^\W\d_]", cell) for cell in row
        ):
            data = [cells for cells in parsed[index + 1 :] if len(cells) == width]
            return [cell.strip() for cell in row], data
    return None


def _balance_steps(
    balances: list[int | None], magnitudes: list[set[int]]
) -> tuple[list[int | None], bool]:
    """Each raw row's balance step, in the file's order (oldest or newest first, whichever the amounts confirm)."""
    rising: list[int | None] = [None] * len(balances)
    falling: list[int | None] = [None] * len(balances)
    for index, balance in enumerate(balances):
        if balance is None:
            continue
        if index > 0 and balances[index - 1] is not None:
            rising[index] = balance - balances[index - 1]
        if index + 1 < len(balances) and balances[index + 1] is not None:
            falling[index] = balance - balances[index + 1]

    def confirmed(steps: list[int | None]) -> tuple[int, int]:
        known = [(step, mags) for step, mags in zip(steps, magnitudes) if step]
        return sum(1 for step, mags in known if abs(step) in mags), len(known)

    rising_hits, rising_known = confirmed(rising)
    falling_hits, falling_known = confirmed(falling)
    if rising_hits >= falling_hits:
        hits, known, steps = rising_hits, rising_known, rising
    else:
        hits, known, steps = falling_hits, falling_known, falling
    return steps, hits > 0 and hits * 2 >= known


def _align(raw_magnitudes: list[set[int]], row_cents: list[int | None]) -> dict[int, int]:
    """Pair reader rows with raw rows in order, by amount; a raw row the reader skipped pairs with nothing."""

    def walk(order: list[int]) -> dict[int, int]:
        pairs: dict[int, int] = {}
        start = 0
        for row_index in order:
            cents = row_cents[row_index]
            if not cents:
                continue
            for raw_index in range(start, len(raw_magnitudes)):
                if abs(cents) in raw_magnitudes[raw_index]:
                    pairs[row_index] = raw_index
                    start = raw_index + 1
                    break
        return pairs

    forward = walk(list(range(len(row_cents))))
    backward = walk(list(reversed(range(len(row_cents)))))
    return forward if len(forward) >= len(backward) else backward


@dataclass
class _RawFile:
    """The raw file's table and which raw row each reader row came from (paired by amount, in order)."""

    header: list[str]
    keys: list[str]
    data: list[list[str]]
    numbers: list[list[Decimal | None]]
    magnitudes: list[set[int]]
    balance_col: int | None
    pairs: dict[int, int]

    def column(self, names: frozenset[str]) -> int | None:
        return next((index for index, key in enumerate(self.keys) if key in names), None)

    def cell(self, row_index: int, col: int | None) -> str:
        raw_index = self.pairs.get(row_index)
        return "" if col is None or raw_index is None else self.data[raw_index][col].strip()


def _raw_file(lines: list[str], row_cents: list[int | None]) -> _RawFile | None:
    table = _raw_table(lines)
    if table is None:
        return None
    header, data = table
    keys = [_fold(cell) for cell in header]
    balance_col = next((i for i, key in enumerate(keys) if any(word in key for word in _BALANCE_WORDS)), None)
    numbers = [[_raw_number(cell) for cell in cells] for cells in data]
    magnitudes = [
        {abs(_cents_of(value)) for col, value in enumerate(values) if value is not None and col != balance_col}
        for values in numbers
    ]
    return _RawFile(header, keys, data, numbers, magnitudes, balance_col, _align(magnitudes, row_cents))


def _direction_evidence(
    raw: _RawFile | None, rows: list[Mapping[str, Any]], row_cents: list[int | None]
) -> list[list[tuple[int, str]]]:
    """Each reader row's evidence of its direction: (+1 money in or -1 money out, the evidence in plain words)."""
    evidence: list[list[tuple[int, str]]] = [[] for _ in rows]
    for index, row in enumerate(rows):
        cents = row_cents[index]
        if cents and cents < 0:
            words = _INFLOW_WORDS.search(_fold(f"{row.get('Description') or ''} {row.get('Category') or ''}"))
            if words:
                evidence[index].append((1, f'it is labelled "{words.group(1)}"'))
    if raw is None:
        return evidence

    header, data, numbers, magnitudes = raw.header, raw.data, raw.numbers, raw.magnitudes
    type_col = raw.column(_TYPE_HEADERS)
    out_col = raw.column(_OUT_HEADERS)
    in_col = raw.column(_IN_HEADERS)
    raw_evidence: list[list[tuple[int, str]]] = [[] for _ in data]
    for raw_index, cells in enumerate(data):
        if type_col is not None:
            value = _fold(cells[type_col])
            if value in _OUT_TYPES or value in _IN_TYPES:
                direction = -1 if value in _OUT_TYPES else 1
                raw_evidence[raw_index].append(
                    (direction, f'the file\'s "{header[type_col]}" column says "{cells[type_col].strip()}"')
                )
        for col, direction in ((out_col, -1), (in_col, 1)):
            if col is None:
                continue
            value = numbers[raw_index][col]
            if value:
                raw_evidence[raw_index].append((direction, f'the file puts its amount in the "{header[col]}" column'))
    balance_col = raw.balance_col
    if balance_col is not None:
        balances = [_cents_of(values[balance_col]) if values[balance_col] is not None else None for values in numbers]
        steps, trusted = _balance_steps(balances, magnitudes)
        if trusted:
            account_types = Counter(str(row.get("Account Type") or "").strip() for row in rows)
            owed = bool(account_types) and account_types.most_common(1)[0][0] in _OWED_ACCOUNT_TYPES
            known = [balance for balance in balances if balance is not None]
            flips = owed and sum(1 for balance in known if balance >= 0) * 2 > len(known)
            for raw_index, step in enumerate(steps):
                if not step or abs(step) not in magnitudes[raw_index]:
                    continue
                moved = "rises" if step > 0 else "falls"
                raw_evidence[raw_index].append(
                    (
                        (-1 if flips else 1) * (1 if step > 0 else -1),
                        f'the file\'s "{header[balance_col]}" {moved} by {_plain_amount(step)} on that row',
                    )
                )
    for row_index, raw_index in raw.pairs.items():
        evidence[row_index].extend(raw_evidence[raw_index])
    return evidence


def _row_label(index: int, row: Mapping[str, Any]) -> str:
    return f"row {index + 1} ({str(row.get('Date') or '').strip()} {str(row.get('Description') or '').strip()})"


def _direction_contradictions(
    rows: list[Mapping[str, Any]], row_cents: list[int | None], evidence: list[list[tuple[int, str]]]
) -> list[str]:
    contradictions: list[str] = []
    for index, row in enumerate(rows):
        cents = row_cents[index]
        if not cents:
            continue
        recorded = 1 if cents > 0 else -1
        reasons = [reason for direction, reason in evidence[index] if direction != recorded]
        if reasons:
            recorded_words = "money in" if recorded > 0 else "money out"
            file_words = "money out" if recorded > 0 else "money in"
            contradictions.append(
                f"{_row_label(index, row)}: the reader records {recorded_words} of {_plain_amount(cents)}, but "
                f"{'; '.join(reasons)}, which means {file_words}"
            )
    return contradictions


def _words(text: str) -> str:
    return _fold(text).replace("_", " ")


def _payment_contradictions(
    raw: _RawFile | None, rows: list[Mapping[str, Any]], row_cents: list[int | None]
) -> list[str]:
    """Each row the reader flags as a payment or transfer that the row or the file says is not one."""
    flagged = {index for index, row in enumerate(rows) if row_cents[index] and _is_payment(row)}
    if not flagged:
        return []
    kind_col = raw.column(_KIND_HEADERS) if raw is not None else None
    kind_name = raw.header[kind_col] if raw is not None and kind_col is not None else ""

    def kind(index: int) -> str:
        return raw.cell(index, kind_col) if raw is not None else ""

    def own_words(index: int) -> str:
        return _words(f"{rows[index].get('Description') or ''} {rows[index].get('Category') or ''}")

    def counterpart(index: int) -> bool:
        return bool(_TRANSFER_WORDS.search(f"{own_words(index)} {_words(kind(index))}"))

    reasons: dict[int, list[str]] = {index: [] for index in flagged}
    for index in sorted(flagged):
        income = _INCOME_WORDS.search(own_words(index)) if row_cents[index] > 0 else None
        if income:
            reasons[index].append(f'it is labelled "{income.group(1)}", which is income')
        cell = kind(index)
        if cell and _fold(cell) not in _DIRECTION_ONLY_KINDS and not counterpart(index):
            reasons[index].append(f'the file\'s "{kind_name}" column says "{cell}"')

    moved = [index for index, cents in enumerate(row_cents) if cents]
    if len(moved) > _COUPLE:
        for sign, words in ((1, "money-in"), (-1, "money-out")):
            group = [index for index in moved if (row_cents[index] > 0) == (sign > 0)]
            if group and all(index in flagged for index in group):
                for index in group:
                    if not counterpart(index):
                        reasons[index].append(
                            f"the reader flags every {words} row ({len(group)} of {len(group)}) and nothing on "
                            "this row names a transfer or payment, so the sign decided, not the row"
                        )

    contradictions: list[str] = []
    for index in sorted(flagged):
        if reasons[index]:
            cents = row_cents[index]
            contradictions.append(
                f"{_row_label(index, rows[index])}: the reader flags {'money in' if cents > 0 else 'money out'} of "
                f"{_plain_amount(cents)} as a payment or transfer, but {'; '.join(reasons[index])}; leave Is "
                "Payment unset unless the row moves money between the user's own accounts or pays off a card or loan"
            )
    return contradictions


def meaning_check(lines: list[str], rows: list[Mapping[str, Any]]) -> dict[str, Any]:
    """Whether the raw file agrees with what the reader's rows mean, and what that check covered.

    ``direction_contradictions``: rows whose money in or out the file contradicts. ``payment_contradictions``: rows
    flagged as a payment or transfer that carry income words, whose flag covers a whole direction with nothing on the
    row naming a transfer or payment (the sign decided), or whose type or category column in the file names
    something else. ``verified`` says in plain words what was checked, and how far; ``user_confirms`` what the check
    cannot settle, which the user confirms from the meaning lines on the approval card. ``unverified``: when the
    file says nothing about which way any row moved, the sentence the person confirming reads (``reads_as``) - that
    the file could not confirm the signs, and what a backwards sign does, on the largest row - else None.
    """
    row_cents = [_row_cents(row) for row in rows]
    raw = _raw_file(lines, row_cents)
    evidence = _direction_evidence(raw, rows, row_cents)
    direction = _direction_contradictions(rows, row_cents, evidence)
    payment = _payment_contradictions(raw, rows, row_cents)

    moved = [index for index, cents in enumerate(row_cents) if cents]
    with_evidence = sum(1 for index in moved if evidence[index])
    if direction:
        direction_line = f"direction: the file contradicts {len(direction)} of {len(moved)} rows"
    elif moved and with_evidence == len(moved):
        direction_line = f"direction: all {len(moved)} rows agree with the file's own evidence of money in or out"
    elif with_evidence:
        direction_line = (
            f"direction: {with_evidence} of {len(moved)} rows agree with the file's own evidence; the file says "
            f"nothing about the other {len(moved) - with_evidence}, so their direction is not checked"
        )
    else:
        direction_line = "direction: not checked; the file gives no evidence of money in or out beyond the amounts"

    flagged = sum(1 for index in moved if _is_payment(rows[index]))
    if payment:
        payment_line = f"payment flags: {len(payment)} of {flagged} flagged rows contradicted"
    elif flagged:
        payment_line = (
            f"payment flags: {flagged} rows flagged as a payment or transfer; none is labelled as income, none "
            "contradicts the file's type or category column, and no flag covers a whole direction without a "
            "transfer or payment word on the row"
        )
    else:
        payment_line = "payment flags: none set; the categoriser decides which rows are transfers"
    return {
        "direction_contradictions": direction,
        "payment_contradictions": payment,
        "verified": [direction_line, payment_line],
        "user_confirms": (
            "what each row is (spending, income, or a payment or transfer between the user's own accounts) and its "
            "amount and date, from reads_as.lines, which the approval card shows: the test only parses amounts "
            "and dates, and cannot tell income from a transfer when the file does not say"
        ),
        "unverified": None if direction else _unverified_direction(rows, row_cents, evidence),
    }


def _unverified_direction(
    rows: list[Mapping[str, Any]], row_cents: list[int | None], evidence: list[list[tuple[int, str]]]
) -> str | None:
    """The sentence for a file with no evidence of direction on any row. Rows the file does show agreeing settle the
    format's sign (a backwards reader is contradicted on them), as does a pay or refund word on a row recorded as money
    in (backwards, the same row would be contradicted), so such a file needs none."""

    def settled(index: int) -> bool:
        row = rows[index]
        words = _INFLOW_WORDS.search(_fold(f"{row.get('Description') or ''} {row.get('Category') or ''}"))
        return bool(evidence[index]) or ((row_cents[index] or 0) > 0 and words is not None)

    moved = [index for index, cents in enumerate(row_cents) if cents]
    if not moved or any(settled(index) for index in moved):
        return None
    example = max(moved, key=lambda index: abs(row_cents[index] or 0))
    cents = row_cents[example] or 0
    # No quotation marks: the model passes these lines back verbatim, and it retypes quotes.
    return (
        "CashNerd could not verify from the file which way any of its money moved: besides the amounts, the file "
        "says nothing about money in or out, so the signs are this format's reading alone. If the "
        f"{_money(cents)} for {_name(str(rows[example].get('Description') or ''))} on "
        f"{_when(str(rows[example].get('Date') or ''))} was really money {'in' if cents < 0 else 'out'}, this format "
        "reads the signs backwards and would record money you received as money you spent, and the reverse"
    )
