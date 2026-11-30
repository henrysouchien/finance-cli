"""Normalize Stripe balance CSVs with id/type/source/amount/fee/net/currency/created headers."""

from __future__ import annotations

import csv
from datetime import datetime
from pathlib import Path

from ..csv_normalizers import NormalizeResult, _format_amount, _parse_amount

PRIMARY_KEY = "stripe_balance"
ALIASES = ("stripe_csv", "stripe_activity")
SOURCE_NAME = "Stripe"
_REQUIRED_HEADERS = {"id", "type", "source", "amount", "fee", "net", "currency", "created"}
_PAYMENT_TYPES = {
    "payout", "payout_reversal", "payout_failure", "payout_cancel",
    "transfer", "transfer_reversal", "transfer_cancel", "transfer_failure", "transfer_refund",
    "topup", "topup_reversal", "advance", "advance_funding",
    "issuing_authorization_hold", "issuing_authorization_release", "issuing_transaction",
}
_INCOME_TYPES = {
    "charge", "payment", "payment_refund", "refund", "application_fee", "application_fee_refund",
    "adjustment", "other_adjustment", "contribution", "climate_order_purchase", "reserved_funds",
}


def _classify_transaction_type(txn_type: str) -> tuple[str, str | None]:
    """Return the ledger source category and supported Stripe account category.

    Only explicit provider fee types are COGS; application fees are platform
    income, and their refunds follow the existing refund/income category contract.
    Reversals of payment movements remain payments. Unknown types retain their
    identity but are not presumed to be income or fees.
    """
    txn_type = txn_type.strip().lower()
    if txn_type in {"stripe_fee", "stripe_fx_fee", "tax_fee", "fee", "network_cost"}:
        return "fee", "cogs"
    if txn_type in _PAYMENT_TYPES:
        return txn_type, "payments_transfers"
    source_category = {
        "payment": "charge", "payment_refund": "refund", "adjustment": "other_adjustment",
        "application_fee_refund": "refund",
    }.get(txn_type, txn_type)
    return source_category, "income_business" if txn_type in _INCOME_TYPES else None


def _header_key(value: str) -> str:
    return value.strip().lstrip("\ufeff").lower().replace(" (utc)", "").replace(" ", "_")


def detect(lines: list[str]) -> bool:
    if not lines:
        return False
    header = next(csv.reader(lines), [])
    return _REQUIRED_HEADERS <= {_header_key(value) for value in header}


def normalize(file_path: Path) -> NormalizeResult:
    rows: list[dict[str, str]] = []
    warnings: list[str] = []
    raw_row_count = 0
    skipped_row_count = 0
    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        headers = {_header_key(value) for value in (reader.fieldnames or [])}
        if not _REQUIRED_HEADERS <= headers:
            raise ValueError("Stripe balance CSV is missing required columns")
        for row_index, raw in enumerate(reader, start=2):
            raw_row_count += 1
            row = {_header_key(key): str(value or "").strip() for key, value in raw.items() if key is not None}
            try:
                txn_id = row.get("id", "")
                if not txn_id.startswith("txn_") or len(txn_id) == 4:
                    raise ValueError("missing or invalid Stripe balance transaction id")
                txn_type = row.get("type", "").lower()
                if not txn_type:
                    raise ValueError("missing transaction type")
                currency = row.get("currency", "").lower()
                if currency and currency != "usd":
                    raise ValueError(f"non-USD currency {currency!r} is not supported")
                date = datetime.fromisoformat(row.get("created", "")).date().isoformat()
                amount = _parse_amount(row.get("amount", ""))
                fee = _parse_amount(row.get("fee", ""))
                net = _parse_amount(row.get("net", ""))
                if not all(value.is_finite() for value in (amount, fee, net)):
                    raise ValueError("non-finite amount, fee, or net")
                description = row.get("description") or row.get("source") or txn_id
                source_category, category_key = _classify_transaction_type(txn_type)
                is_payment = category_key == "payments_transfers"
                normalized = {
                    "Date": date,
                    "Description": description,
                    "Amount": _format_amount(amount),
                    "Account Type": "checking",
                    "Source": SOURCE_NAME,
                    "Category": source_category,
                    "Use Type": "Business" if category_key in {"income_business", "cogs"} else "",
                    "Stripe Txn ID": txn_id,
                    "Transaction ID": txn_id,
                    "Is Payment": "1" if is_payment else "0",
                }
                fee_row = None
                if fee != 0:
                    fee_row = {
                        **normalized,
                        "Description": f"Stripe Fee - {description}",
                        "Amount": _format_amount(-fee),
                        "Stripe Txn ID": f"{txn_id}:fee",
                        "Transaction ID": f"{txn_id}:fee",
                        "Is Payment": "0",
                        "Category": "fee",
                        "Use Type": "Business",
                    }
                rows.append(normalized)
                if fee_row is not None:
                    rows.append(fee_row)
            except (ValueError, ArithmeticError) as exc:
                skipped_row_count += 1
                warnings.append(f"Row {row_index}: {exc}")

    return NormalizeResult(
        rows=rows,
        source_name=SOURCE_NAME,
        warnings=warnings,
        raw_row_count=raw_row_count,
        skipped_row_count=skipped_row_count,
    )
