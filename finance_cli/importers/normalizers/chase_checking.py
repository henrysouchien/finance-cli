from __future__ import annotations

import csv
from datetime import datetime
from pathlib import Path

from ...models import normalize_date
from ..csv_normalizers import (
    NormalizeResult,
    _format_amount,
    _parse_amount,
    _row_value,
    card_ending_from_filename,
    skipped_row_warning,
)

PRIMARY_KEY = "chase_checking"
ALIASES = ["chase_bank", "chase_chk"]
SOURCE_NAME = "Chase"


def detect(lines: list[str]) -> bool:
    return any(
        "Details" in line
        and "Posting Date" in line
        and "Description" in line
        and "Amount" in line
        and "Balance" in line
        and "Check or Slip" in line
        for line in lines
        if line.strip()
    )


def _iso_date(raw: str) -> str:
    value = normalize_date(raw.strip())
    # Validate ISO result; raises ValueError for malformed dates.
    datetime.strptime(value, "%Y-%m-%d")
    return value


def _is_payment(description: str, txn_type: str) -> bool:
    """Recognize card payments and internal transfers, not incoming CREDIT deposits."""
    if txn_type.strip().lower() in {"transfer", "internal_transfer", "internal transfer", "acct_xfer"}:
        return True
    text = f"{description} {txn_type}".lower()
    return any(
        phrase in text
        for phrase in (
            "credit card payment",
            "payment to chase card",
            "chase credit crd autopay",
            "online transfer",
            "internal transfer",
            "transfer to chase",
        )
    )


def normalize(file_path: Path) -> NormalizeResult:
    rows: list[dict[str, str]] = []
    warnings: list[str] = []
    raw_row_count = 0
    skipped_row_count = 0

    card_ending = card_ending_from_filename(file_path)

    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        for row_num, raw_row in enumerate(reader, start=2):
            raw_row_count += 1
            row = {str(k).strip(): str(v).strip() for k, v in raw_row.items() if k is not None and v is not None}

            date_raw = _row_value(row, "Posting Date", "Date")
            description = _row_value(row, "Description")
            amount_raw = _row_value(row, "Amount")
            balance_raw = _row_value(row, "Balance")
            check_no = _row_value(row, "Check or Slip #", "Check or Slip")
            txn_type = _row_value(row, "Type")

            if not date_raw or not description or not amount_raw:
                skipped_row_count += 1
                warnings.append(skipped_row_warning(row_num, date=date_raw, description=description, amount=amount_raw))
                continue
            try:
                date_value = _iso_date(date_raw)
                normalized_amount = _format_amount(_parse_amount(amount_raw))
            except ValueError:
                skipped_row_count += 1
                warnings.append(f"row {row_num}: invalid date or amount")
                continue

            if check_no:
                description = f"{description} (Check #{check_no})"

            normalized_row: dict[str, str] = {
                "Date": date_value,
                "Description": description,
                "Amount": normalized_amount,
                "Card Ending": card_ending,
                "Account Type": "checking",
                "Source": SOURCE_NAME,
                "Is Payment": "1" if _is_payment(description, txn_type) else "0",
            }
            if balance_raw:
                try:
                    normalized_row["Running Balance"] = _format_amount(_parse_amount(balance_raw))
                except ValueError:
                    warnings.append(f"row {row_num}: invalid balance '{balance_raw}'")
            rows.append(normalized_row)

    return NormalizeResult(
        rows=rows,
        source_name=SOURCE_NAME,
        warnings=warnings,
        raw_row_count=raw_row_count,
        skipped_row_count=skipped_row_count,
    )
