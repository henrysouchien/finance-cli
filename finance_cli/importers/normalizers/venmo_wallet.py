from __future__ import annotations

import csv
import io
import re
from datetime import datetime
from pathlib import Path

from ...models import normalize_date
from ..csv_normalizers import NormalizeResult, _format_amount, _parse_amount, _row_value, skipped_row_warning

PRIMARY_KEY = "venmo_wallet"
ALIASES = ["venmo"]
SOURCE_NAME = "Venmo"

_PAYMENT_TYPES = {"standard transfer", "instant transfer", "add funds"}
_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4})")


def detect(lines: list[str]) -> bool:
    return any(
        "Datetime" in line and "Amount (total)" in line and "Funding Source" in line
        for line in lines
        if line.strip()
    )


def _iso_date(raw: str) -> str:
    match = _DATE_RE.search(raw.strip())
    if not match:
        raise ValueError(f"invalid datetime '{raw}'")
    value = normalize_date(match.group(1))
    datetime.strptime(value, "%Y-%m-%d")
    return value


def _clean_amount(raw: str) -> str:
    return raw.strip().replace(" ", "")


def _is_payment(txn_type: str, funding_source: str) -> bool:
    lowered = txn_type.strip().lower()
    if lowered in _PAYMENT_TYPES:
        return True
    if "transfer" in lowered and ("bank" in lowered or "instant" in lowered or "standard" in lowered):
        return True
    if lowered in {"payment", "charge"} and funding_source:
        fs = funding_source.strip().lower()
        if "venmo" not in fs and fs not in {"balance", "venmo balance"}:
            return True
    return False


def normalize(file_path: Path) -> NormalizeResult:
    rows: list[dict[str, str]] = []
    warnings: list[str] = []
    raw_row_count = 0
    skipped_row_count = 0

    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        lines = fh.readlines()

    header_idx = -1
    for idx, line in enumerate(lines):
        if "Datetime" in line and "Amount (total)" in line:
            header_idx = idx
            break
    if header_idx < 0:
        raise ValueError("could not find Venmo transaction header row")

    payload = io.StringIO("".join(lines[header_idx:]))
    reader = csv.DictReader(payload)
    seen_ids: dict[str, int] = {}
    for row_num, raw_row in enumerate(reader, start=header_idx + 2):
        if raw_row is None or all(v is None or str(v).strip() == "" for v in raw_row.values()):
            continue
        row = {str(k).strip(): ("" if v is None else str(v).strip()) for k, v in raw_row.items() if k is not None}
        datetime_raw = _row_value(row, "Datetime")
        txn_id_raw = _row_value(row, "ID")
        amount_raw = _row_value(row, "Amount (total)")
        # Footer/summary and blank rows have no datetime/id/amount: skip cleanly.
        if not datetime_raw and not txn_id_raw and not amount_raw:
            continue
        # Footer lines may appear as a single labelled cell in first column.
        first_values = [v for v in row.values() if v]
        if not datetime_raw and first_values and any(
            first_values[0].lower().startswith(prefix)
            for prefix in ("total", "disclaimer", "beginning balance", "ending balance")
        ):
            continue

        raw_row_count += 1
        txn_type = _row_value(row, "Type")
        note = _row_value(row, "Note")
        from_value = _row_value(row, "From")
        to_value = _row_value(row, "To")
        funding_source = _row_value(row, "Funding Source")
        ending_balance_raw = _row_value(row, "Ending Balance")

        if not datetime_raw or not amount_raw:
            skipped_row_count += 1
            warnings.append(skipped_row_warning(row_num, date=datetime_raw, amount=amount_raw))
            continue
        try:
            date_value = _iso_date(datetime_raw)
            amount = _format_amount(_parse_amount(_clean_amount(amount_raw)))
        except ValueError:
            skipped_row_count += 1
            warnings.append(f"row {row_num}: invalid datetime or amount")
            continue

        if note:
            description = note
        elif from_value or to_value:
            description = f"{txn_type}: {from_value} to {to_value}".strip()
        else:
            description = txn_type or "Venmo transaction"

        if txn_id_raw:
            base_id = txn_id_raw
        else:
            base_id = f"venmo-{date_value}-{row_num}"
        seen_ids[base_id] = seen_ids.get(base_id, 0) + 1
        txn_id = base_id if seen_ids[base_id] == 1 else f"{base_id}:{seen_ids[base_id]}"

        normalized_row: dict[str, str] = {
            "Date": date_value,
            "Description": description,
            "Amount": amount,
            "Card Ending": "",
            "Account Type": "checking",
            "Source": SOURCE_NAME,
            "Is Payment": "1" if _is_payment(txn_type, funding_source) else "0",
            "Transaction ID": txn_id,
        }
        # Externally funded payments do not move the Venmo wallet balance.
        # Keep the ledger/payment leg, but exclude it from the wallet chain.
        externally_funded = txn_type.strip().lower() in {"payment", "charge"} and _is_payment(
            txn_type, funding_source,
        )
        if ending_balance_raw and not externally_funded:
            try:
                normalized_row["Running Balance"] = _format_amount(
                    _parse_amount(_clean_amount(ending_balance_raw))
                )
            except ValueError:
                warnings.append(f"row {row_num}: invalid ending balance '{ending_balance_raw}'")
        rows.append(normalized_row)

    return NormalizeResult(
        rows=rows,
        source_name=SOURCE_NAME,
        warnings=warnings,
        raw_row_count=raw_row_count,
        skipped_row_count=skipped_row_count,
    )
