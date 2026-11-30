from __future__ import annotations

import csv
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from ...models import normalize_date
from ..csv_normalizers import NormalizeResult, _format_amount, _parse_amount, _row_value, skipped_row_warning

PRIMARY_KEY = "paypal_activity"
ALIASES = ["paypal"]
SOURCE_NAME = "PayPal"

_COMPLETED = {"completed", "cleared", "processed"}
_PAYMENT_TYPES = {
    "general withdrawal",
    "user initiated withdrawal",
    "bank deposit to pp account",
    "bank deposit to paypal account",
    "auto-sweep",
    "auto sweep",
    "transfer",
    "general deposit",
    "general card deposit",
    "withdrawal",
}


def detect(lines: list[str]) -> bool:
    return any(
        "Transaction ID" in line and "Gross" in line and "TimeZone" in line
        for line in lines
        if line.strip()
    )


def _iso_date(raw: str) -> str:
    value = normalize_date(raw.strip())
    datetime.strptime(value, "%Y-%m-%d")
    return value


def _is_payment(txn_type: str) -> bool:
    lowered = txn_type.strip().lower()
    if lowered in _PAYMENT_TYPES:
        return True
    return "withdrawal" in lowered or "bank deposit" in lowered or "auto-sweep" in lowered or "auto sweep" in lowered


def normalize(file_path: Path) -> NormalizeResult:
    rows: list[dict[str, str]] = []
    transaction_rows: list[list[dict[str, str]]] = []
    warnings: list[str] = []
    raw_row_count = 0
    skipped_row_count = 0

    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        for row_num, raw_row in enumerate(reader, start=2):
            if raw_row is None or all(v is None or str(v).strip() == "" for v in raw_row.values()):
                continue
            raw_row_count += 1
            row = {str(k).strip().lstrip("\ufeff"): ("" if v is None else str(v).strip()) for k, v in raw_row.items() if k is not None}

            status = _row_value(row, "Status")
            if status and status.lower() not in _COMPLETED:
                skipped_row_count += 1
                warnings.append(f"row {row_num}: skipped non-completed status '{status}'")
                continue

            date_raw = _row_value(row, "Date")
            name = _row_value(row, "Name")
            txn_type = _row_value(row, "Type")
            gross_raw = _row_value(row, "Gross")
            fee_raw = _row_value(row, "Fee")
            net_raw = _row_value(row, "Net")
            balance_raw = _row_value(row, "Balance")
            txn_id = _row_value(row, "Transaction ID")
            ref_id = _row_value(row, "Reference Txn ID", "Reference ID")

            description = name or txn_type
            amount_raw = gross_raw or net_raw
            if not date_raw or not description or not amount_raw:
                skipped_row_count += 1
                warnings.append(skipped_row_warning(row_num, date=date_raw, description=description, amount=amount_raw))
                continue
            try:
                date_value = _iso_date(date_raw)
                gross_amount = _parse_amount(amount_raw)
                fee_amount = _parse_amount(fee_raw) if fee_raw else Decimal("0")
            except ValueError:
                skipped_row_count += 1
                warnings.append(f"row {row_num}: invalid date or amount")
                continue

            is_payment = _is_payment(txn_type)
            main_row: dict[str, str] = {
                "Date": date_value,
                "Description": description,
                "Amount": _format_amount(gross_amount),
                "Card Ending": "",
                "Account Type": "checking",
                "Source": SOURCE_NAME,
                "Is Payment": "1" if is_payment else "0",
            }
            if txn_id:
                main_row["Transaction ID"] = txn_id
            if ref_id:
                main_row["Reference ID"] = ref_id
            balance_amount = None
            if balance_raw:
                try:
                    balance_amount = _parse_amount(balance_raw)
                    # PayPal reports the balance after both the gross amount and fee.
                    main_row["Running Balance"] = _format_amount(balance_amount - fee_amount)
                except ValueError:
                    warnings.append(f"row {row_num}: invalid balance '{balance_raw}'")
            transaction = [main_row]

            if fee_amount != Decimal("0"):
                fee_row: dict[str, str] = {
                    "Date": date_value,
                    "Description": f"PayPal Fee - {name or txn_id or txn_type}",
                    "Amount": _format_amount(fee_amount),
                    "Card Ending": "",
                    "Account Type": "checking",
                    "Source": SOURCE_NAME,
                    "Is Payment": "0",
                }
                if txn_id:
                    fee_row["Transaction ID"] = f"{txn_id}:fee"
                if ref_id:
                    fee_row["Reference ID"] = ref_id
                if balance_amount is not None:
                    fee_row["Running Balance"] = _format_amount(balance_amount)
                transaction.append(fee_row)
            transaction_rows.append(transaction)

    balance_transactions = [
        transaction
        for transaction in transaction_rows
        if "Running Balance" in transaction[0]
    ]
    descending = next(
        (
            previous[0]["Date"] > current[0]["Date"]
            for previous, current in zip(balance_transactions, balance_transactions[1:])
            if previous[0]["Date"] != current[0]["Date"]
        ),
        None,
    )
    if descending is None:
        # With only one date, compare whole-transaction balance transitions,
        # before splitting their gross/fee pairs into forward or reverse order.
        balances = [
            (
                _parse_amount(transaction[0]["Running Balance"])
                - _parse_amount(transaction[0]["Amount"]),
                _parse_amount(transaction[-1]["Running Balance"]),
            )
            for transaction in balance_transactions
        ]
        ascending_breaks = sum(
            previous[1] != current[0]
            for previous, current in zip(balances, balances[1:])
        )
        descending_breaks = sum(
            previous[0] != current[1]
            for previous, current in zip(balances, balances[1:])
        )
        descending = descending_breaks < ascending_breaks
    # The importer reverses newest-first entries, including each gross/fee pair.
    # Emit those pairs fee-first so their chronological order stays gross, fee.
    for transaction in transaction_rows:
        rows.extend(reversed(transaction) if descending else transaction)

    return NormalizeResult(
        rows=rows,
        source_name=SOURCE_NAME,
        warnings=warnings,
        raw_row_count=raw_row_count,
        skipped_row_count=skipped_row_count,
    )
