"""AI-driven PDF statement parsing with validation and conversion helpers."""

from __future__ import annotations

import decimal
import hashlib
import json
import logging
import math
import re
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

from .ai_egress import assert_raw_financial_ai_allowed
from .ai_client import default_model as _default_model
from .ai_client import send_request as _send_ai_request
from .cost_tracking import estimate_ai_cost_usd6, record_cost
from .importers.pdf import ExtractResult, extract_pdf_text
from .institution_names import canonicalize as canonicalize_institution_name
from .ingest_validation import ValidationReport, reconcile_failure_message, statement_kind, validate_ai_parse
from .models import dollars_to_cents, normalize_date
from .statement_totals import account_type_for_kind, tieout

logger = logging.getLogger(__name__)

PROMPT_VERSION = "v10"
DEFAULT_MAX_TEXT_CHARS = 100_000
DEFAULT_MAX_TOKENS = 16384
DEFAULT_TIMEOUT = 120

_CARD_ENDING_OVERRIDES: dict[str, str] = {}
# Four digits with no digit after them on the same line. The possessive non-digit scan stops at the next digit,
# so a long digit run stays linear (`(?!.*\d)` rescanned the rest of the line from every digit).
_LAST4_RE = re.compile(r"(\d{4})(?=[^\d\n]*+(?:\n|\Z))")


@dataclass(frozen=True)
class AIParseResult:
    raw_json: str
    parsed: dict[str, Any]
    validation: ValidationReport
    provider: str
    model: str
    prompt_version: str
    prompt_hash: str
    input_tokens: int = 0
    output_tokens: int = 0
    elapsed_ms: int = 0
    extracted_text: str = ""


def _canonicalize_institution(raw_institution: str) -> tuple[str, str | None]:
    stripped = str(raw_institution or "").strip()
    if not stripped:
        return "", None

    canonical_name = canonicalize_institution_name(stripped)
    card_ending = _CARD_ENDING_OVERRIDES.get(canonical_name)
    return canonical_name, card_ending


def _build_parse_prompt(pdf_text: str) -> tuple[str, str, str]:
    schema = {
        "statement": {
            "institution": "string|null",
            "account_label": "string|null",
            "card_ending": "string|null",
            "account_type": "credit_card|checking|savings|null",
            "statement_period_start": "YYYY-MM-DD|null",
            "statement_period_end": "YYYY-MM-DD|null",
            "new_balance": "number|null",
            "opening_balance": "number|null",
            "closing_balance": "number|null",
            "total_credits": "number|null",
            "total_debits": "number|null",
            "summary_evidence": {
                "opening_balance": "string|null",
                "closing_balance": "string|null",
                "total_credits": "string|null",
                "total_debits": "string|null",
            },
            "apr_purchase": "number|null",
            "apr_balance_transfer": "number|null",
            "apr_cash_advance": "number|null",
            "currency": "USD|null",
        },
        "transactions": [
            {
                "date": "YYYY-MM-DD",
                "description": "string",
                "amount": -12.34,
                "card_ending": "string|null",
                "transaction_id": "string|null",
                "confidence": 0.85,
                "evidence": "string|null",
            }
        ],
        "extraction_meta": {
            "model": "string|null",
            "prompt_version": "string|null",
            "notes": "string|null",
            "expected_transaction_count": "number|null",
        },
    }
    system_prompt = (
        "You are a financial statement extractor.\n"
        "Return strict JSON only. No markdown, no code fences, no commentary.\n"
        "Extract only values present in the statement text. Use null when uncertain.\n"
        "Use this schema exactly (do not add keys):\n"
        f"{json.dumps(schema, ensure_ascii=True)}\n"
        "Amount sign convention: negative=expense/outflow, positive=payment/refund/inflow.\n"
        "new_balance: the ending balance or 'New Balance' shown on the statement. "
        "For credit cards this is the amount owed. For checking/savings this is the ending account balance. "
        "Extract the number exactly as shown, always positive, and do not apply sign convention.\n"
        "If new_balance is not explicitly shown on the statement, set to null.\n"
        "closing_balance: same figure as new_balance (the printed ending/new balance); set both or neither.\n"
        "opening_balance: the printed beginning/previous/opening balance for the statement period. "
        "Extract the number as shown (for credit cards this is the amount owed; copy the verbatim line in summary_evidence), null if not printed.\n"
        "total_credits and total_debits: the printed summary totals of credits/deposits/payments and "
        "debits/withdrawals/purchases for the period, always positive, null if not printed. "
        "Never compute these; transcribe printed figures only.\n"
        "summary_evidence: for each of opening_balance, closing_balance, total_credits, total_debits, "
        "copy the single statement text line verbatim that shows the figure; null when the figure is null.\n"
        "APR fields are credit-card only: apr_purchase, apr_balance_transfer, apr_cash_advance.\n"
        "Extract APR percentages from account summary, interest charge, or rate sections when present.\n"
        "Use decimal numbers without a percent sign (example: 24.99), and set APR fields to null for checking/savings.\n"
        "If debit/credit columns exist, combine into one signed amount.\n"
        "Include ALL line items from EVERY section of the statement — purchases, payments, "
        "refunds, interest charges, fees, cash advances, balance transfers, and adjustments.\n"
        "Credit card statements typically have separate sections for each category. "
        "Extract from ALL of them, not just the first section you encounter.\n"
        "Checking/savings statements may list deposits and withdrawals in separate columns or sections — "
        "extract both.\n"
        "Do NOT stop after the first page of transactions — continue through the entire document.\n"
        "Exclude non-transaction rows: subtotals, running balances, previous balance, "
        "new balance, minimum payment due, credit limit, payment coupon lines, and summary totals. "
        "Only extract posted transaction line items.\n"
        "In extraction_meta.expected_transaction_count, report the total number of transaction "
        "line items you can identify in the statement text, even if you cannot extract all of them. "
        "This helps detect incomplete extraction.\n"
        "All numeric fields must be JSON numbers, never strings.\n"
        "For each transaction row, confidence must be a numeric score in [0.0, 1.0] that reflects extraction certainty.\n"
        "Calibrate confidence by evidence strength:\n"
        "- 0.90-1.00: date, description, and amount are explicit and unambiguous\n"
        "- 0.70-0.89: minor ambiguity but likely correct\n"
        "- 0.40-0.69: notable ambiguity (layout noise, uncertain token mapping)\n"
        "- 0.00-0.39: weak evidence; include only if the row is still extractable\n"
        "Do not assign 0.0 to all rows by default."
    )
    user_prompt = "Extract all transactions from this statement:\n\n" + pdf_text
    prompt_hash = hashlib.sha256(f"{system_prompt}\n{user_prompt}".encode("utf-8")).hexdigest()
    return system_prompt, user_prompt, prompt_hash


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    payload = raw_text.strip()
    if not payload:
        raise ValueError("empty LLM response")

    def _coerce(decoded: Any) -> dict[str, Any]:
        if isinstance(decoded, dict):
            return decoded
        raise ValueError("response is not a JSON object")

    try:
        return _coerce(json.loads(payload))
    except (ValueError, json.JSONDecodeError):
        pass

    if payload.startswith("```"):
        lines = payload.splitlines()
        if lines and lines[0].strip().startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        fenced = "\n".join(lines).strip()
        if fenced:
            try:
                return _coerce(json.loads(fenced))
            except (ValueError, json.JSONDecodeError):
                pass

    start = payload.find("{")
    end = payload.rfind("}")
    if start == -1 or end == -1 or end <= start:
        raise ValueError("could not locate JSON object in response")

    try:
        return _coerce(json.loads(payload[start : end + 1]))
    except json.JSONDecodeError as exc:
        raise ValueError("malformed JSON response") from exc


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _normalize_ai_payload_dates(parsed: dict[str, Any]) -> int:
    """Normalize non-ISO dates in-place. Returns count of dates converted."""
    converted = 0
    statement = parsed.get("statement")
    if isinstance(statement, dict):
        for key in ("statement_period_start", "statement_period_end"):
            raw_value = statement.get(key)
            if isinstance(raw_value, str):
                normed = normalize_date(raw_value)
                if normed != raw_value.strip():
                    converted += 1
                statement[key] = normed

    transactions = parsed.get("transactions")
    if not isinstance(transactions, list):
        return converted

    for row in transactions:
        if not isinstance(row, dict):
            continue
        raw_date = row.get("date")
        if isinstance(raw_date, str):
            normed = normalize_date(raw_date)
            if normed != raw_date.strip():
                converted += 1
            row["date"] = normed

    return converted


def ai_parse_statement(
    pdf_path: Path,
    *,
    provider: str | None = None,
    model: str | None = None,
    max_text_chars: int = DEFAULT_MAX_TEXT_CHARS,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    api_key: str | None = None,
    ai_egress_mode: str | None = None,
    db_path: str | Path | None = None,
    import_batch_id: str | None = None,
    file_hash: str | None = None,
    account_type_hint: str | None = None,
    tieout_tolerance_cents: int | None = None,
    summary_labels: dict[str, Any] | None = None,
    operation: str = "parse_statement",
    **validation_kwargs: Any,
) -> AIParseResult:
    if max_text_chars <= 0:
        raise ValueError("max_text_chars must be > 0")
    if max_tokens <= 0:
        raise ValueError("max_tokens must be > 0")

    provider_name = str(provider or "").strip().lower()
    if not provider_name:
        raise ValueError("AI provider is required; set --provider or ai_parser.provider in rules.yaml")

    model_name = model or _default_model(provider_name)
    text = extract_pdf_text(Path(pdf_path))
    if len(text) > max_text_chars:
        logger.warning(
            "Extracted text exceeds limit file=%s text_len=%s max_text_chars=%s",
            pdf_path,
            len(text),
            max_text_chars,
        )
        raise ValueError(
            f"extracted PDF text length {len(text)} exceeds max_text_chars={max_text_chars}; increase limit or split statement"
        )
    assert_raw_financial_ai_allowed(ai_egress_mode, surface="PDF statement parsing")
    logger.info(
        "Sending AI parse request file=%s provider=%s model=%s text_len=%s max_tokens=%s",
        pdf_path,
        provider_name,
        model_name,
        len(text),
        max_tokens,
    )

    started_at = time.perf_counter()
    system_prompt, user_prompt, prompt_hash = _build_parse_prompt(text)

    parsed: dict[str, Any] | None = None
    parse_error: str | None = None
    raw_response: str = ""
    total_input_tokens = 0
    total_output_tokens = 0
    for attempt in range(2):
        response = _send_ai_request(
            provider_name,
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            model=model_name,
            max_tokens=max_tokens,
            timeout=DEFAULT_TIMEOUT,
            api_key=api_key,
        )
        if isinstance(response, tuple) and len(response) == 2:
            raw_response, usage = response
            total_input_tokens += int(usage.get("input_tokens") or 0)
            total_output_tokens += int(usage.get("output_tokens") or 0)
        else:
            raw_response = str(response)
        try:
            parsed = _extract_json_object(raw_response)
            parse_error = None
            break
        except ValueError as exc:
            parse_error = str(exc)
            if attempt == 0:
                logger.warning(
                    "AI parse response JSON decode failed; retrying file=%s provider=%s model=%s error=%s",
                    pdf_path,
                    provider_name,
                    model_name,
                    parse_error,
                )

    resolved_file_hash = file_hash or _sha256_file(Path(pdf_path))
    parse_cost_usd6 = estimate_ai_cost_usd6(
        provider_name,
        model=model_name,
        input_tokens=total_input_tokens,
        output_tokens=total_output_tokens,
    )
    if db_path is not None and (
        total_input_tokens > 0 or total_output_tokens > 0 or parse_cost_usd6 > 0
    ):
        record_cost(
            db_path,
            provider_name,
            operation or "parse_statement",
            parse_cost_usd6,
            input_tokens=total_input_tokens,
            output_tokens=total_output_tokens,
            model=model_name,
            is_estimated=True,
            idempotency_key=f"aiparse_{resolved_file_hash}_{prompt_hash[:12]}_{uuid.uuid4().hex[:8]}",
        )

    if parsed is None:
        # Detect likely output truncation — response ends mid-JSON
        hint = ""
        stripped = raw_response.rstrip()
        if stripped and not stripped.endswith("}"):
            hint = (
                f" (response appears truncated at {len(stripped)} chars — "
                f"try increasing --max-tokens above {max_tokens})"
            )
        raise ValueError(f"failed to parse model output as JSON object: {parse_error}{hint}")

    dates_converted = _normalize_ai_payload_dates(parsed)
    if dates_converted:
        logger.warning("AI returned %d non-ISO date(s) — normalized before validation", dates_converted)
    validation_kwargs.setdefault("pdf_text", text)
    if account_type_hint is not None:
        validation_kwargs["account_type_hint"] = account_type_hint
    if tieout_tolerance_cents is not None:
        validation_kwargs["tieout_tolerance_cents"] = tieout_tolerance_cents
    if summary_labels is not None:
        validation_kwargs["summary_labels"] = summary_labels
    validation = validate_ai_parse(parsed, **validation_kwargs)
    elapsed_ms = int((time.perf_counter() - started_at) * 1000)
    logger.info(
        "AI parse validation complete file=%s passed=%s errors=%s warnings=%s reconcile_status=%s",
        pdf_path,
        validation.passed,
        len(validation.errors),
        len(validation.warnings),
        validation.reconcile_status,
    )
    logger.info(
        "AI parse complete file=%s provider=%s model=%s input_tokens=%s output_tokens=%s elapsed_ms=%s",
        pdf_path,
        provider_name,
        model_name,
        total_input_tokens,
        total_output_tokens,
        elapsed_ms,
    )
    return AIParseResult(
        raw_json=raw_response,
        parsed=parsed,
        validation=validation,
        provider=provider_name,
        model=model_name,
        prompt_version=PROMPT_VERSION,
        prompt_hash=prompt_hash,
        input_tokens=total_input_tokens,
        output_tokens=total_output_tokens,
        elapsed_ms=elapsed_ms,
        extracted_text=text,
    )


def _format_validation_warning(item: Any) -> str:
    prefix = f"[{item.gate}]"
    if item.row_index is not None:
        prefix += f" row={item.row_index}"
    if item.field:
        prefix += f" field={item.field}"
    return f"{prefix} {item.message}"


def _safe_dollars_to_cents(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    try:
        return dollars_to_cents(Decimal(str(value)))
    except (TypeError, ValueError, decimal.InvalidOperation):
        logger.warning("Invalid numeric value for %s: %r", field_name, value)
        return None


def _safe_apr_float(value: Any, field_name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        logger.warning("Invalid APR value for %s: %r", field_name, value)
        return None
    try:
        apr_value = float(value)
    except (TypeError, ValueError):
        logger.warning("Invalid APR value for %s: %r", field_name, value)
        return None
    if not math.isfinite(apr_value) or apr_value < 0 or apr_value > 100:
        logger.warning("APR out of range for %s: %r", field_name, value)
        return None
    return apr_value


def _coerce_expected_txn_count(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def ai_result_to_extract_result(
    result: AIParseResult,
    *,
    allow_partial: bool = False,
    require_reconciled: bool = False,
    pdf_text: str | None = None,
    account_type_hint: str | None = None,
    tieout_tolerance_cents: int | None = None,
    summary_labels: dict[str, Any] | None = None,
    card_ending_hint: str | None = None,
) -> ExtractResult:
    if not result.validation.passed:
        raise ValueError("cannot convert AI parse result with validation errors")

    blocked_rows = sorted(set(result.validation.blocked_row_indices))
    if blocked_rows:
        logger.warning(
            "AI parse produced blocked rows count=%s rows=%s allow_partial=%s",
            len(blocked_rows),
            blocked_rows,
            allow_partial,
        )
    if blocked_rows and not allow_partial:
        raise ValueError(
            "validation report includes blocked rows; set allow_partial=True to import only unblocked rows"
        )

    parsed_statement = result.parsed.get("statement")
    statement = parsed_statement if isinstance(parsed_statement, dict) else {}
    parsed_transactions = result.parsed.get("transactions")
    if not isinstance(parsed_transactions, list):
        raise ValueError("parsed payload is missing transactions array")

    raw_institution = str(statement.get("institution") or "").strip()
    if raw_institution:
        source, canonical_card_ending = _canonicalize_institution(raw_institution)
        if not source:
            source = raw_institution
    else:
        source = f"AI:{result.model}"
        canonical_card_ending = None

    statement_card_ending_raw = statement.get("card_ending")
    statement_card_ending = str(statement_card_ending_raw).strip() if statement_card_ending_raw is not None else ""
    if not statement_card_ending:
        account_label = str(statement.get("account_label") or "")
        last4_match = _LAST4_RE.search(account_label)
        if last4_match:
            statement_card_ending = last4_match.group(1)
    # The model's reading of the statement first, then the caller's hint (the
    # user's --card-ending or the ending the statement's text layer names), as
    # the Azure and BSC extractors do.
    statement_card_ending = statement_card_ending or str(card_ending_hint or "").strip() or None

    blocked_set = set(blocked_rows)
    transactions: list[dict[str, object]] = []
    for idx, raw_row in enumerate(parsed_transactions):
        if idx in blocked_set:
            continue
        if not isinstance(raw_row, dict):
            continue
        raw_amount_cents = dollars_to_cents(Decimal(str(raw_row.get("amount"))))
        description = str(raw_row.get("description") or "").strip()
        amount_cents = raw_amount_cents
        per_txn_card_ending_raw = raw_row.get("card_ending")
        per_txn_card_ending = (
            str(per_txn_card_ending_raw).strip() if per_txn_card_ending_raw is not None else None
        )
        card_ending = canonical_card_ending or statement_card_ending or per_txn_card_ending
        transactions.append(
            {
                "date": str(raw_row.get("date") or ""),
                "description": description,
                "amount_cents": amount_cents,
                "card_ending": card_ending or None,
                "source": source,
            }
        )

    # Tie out against the rows actually kept (post-block). The tie-out leaves out rows the statement does
    # not print and holds them in ``rows_not_in_statement``; the import keeps them only when the user says so.
    effective_text = pdf_text if pdf_text is not None else result.extracted_text
    kind = statement_kind(statement)
    if kind is None and isinstance(account_type_hint, str) and account_type_hint.strip():
        probe = account_type_hint.strip().lower().replace(" ", "_").replace("-", "_")
        if probe in ("credit_card", "credit", "card", "checking", "savings", "depository"):
            kind = probe
    tieout_res = tieout(
        effective_text or "",
        transactions,
        kind=kind,
        model_summary=statement,
        tolerance_cents=tieout_tolerance_cents if tieout_tolerance_cents is not None else 0,
        labels=summary_labels,
    )
    unprinted = {int(item["index"]) for item in tieout_res.not_in_statement}
    held = [txn for idx, txn in enumerate(transactions) if idx in unprinted]
    transactions = [txn for idx, txn in enumerate(transactions) if idx not in unprinted]
    extracted_total_cents = sum(int(t["amount_cents"]) for t in transactions)
    reconcile_status = tieout_res.status
    reconciled = reconcile_status == "matched"
    if require_reconciled and not reconciled:
        raise ValueError(
            reconcile_failure_message(
                reconcile_status,
                tieout_res.as_dict(),
                requirement="require_reconciled=True",
            )
        )

    closing_cents = tieout_res.closing_cents
    if closing_cents is None:
        closing_cents = _safe_dollars_to_cents(
            statement.get("closing_balance") if statement.get("closing_balance") is not None else statement.get("new_balance"),
            "new_balance",
        )

    period_start_raw = statement.get("statement_period_start")
    period_end_raw = statement.get("statement_period_end")
    statement_period_start = str(period_start_raw).strip() if isinstance(period_start_raw, str) else None
    statement_period_end = str(period_end_raw).strip() if isinstance(period_end_raw, str) else None
    statement_period_start = statement_period_start or None
    statement_period_end = statement_period_end or None
    currency_raw = statement.get("currency")
    currency = str(currency_raw).strip().upper() if isinstance(currency_raw, str) else None
    currency = currency or None
    apr_purchase = _safe_apr_float(statement.get("apr_purchase"), "apr_purchase")
    apr_balance_transfer = _safe_apr_float(statement.get("apr_balance_transfer"), "apr_balance_transfer")
    apr_cash_advance = _safe_apr_float(statement.get("apr_cash_advance"), "apr_cash_advance")

    parsed_meta = result.parsed.get("extraction_meta")
    raw_expected_count = parsed_meta.get("expected_transaction_count") if isinstance(parsed_meta, dict) else None
    expected_transaction_count = _coerce_expected_txn_count(raw_expected_count)

    warnings = [_format_validation_warning(item) for item in result.validation.warnings]
    if blocked_rows and result.validation.reconcile_status not in (None, reconcile_status):
        warnings.append(
            f"reconciliation status changed from '{result.validation.reconcile_status}' to "
            f"'{reconcile_status}' after dropping blocked rows"
        )

    return ExtractResult(
        transactions=transactions,
        extracted_total_cents=extracted_total_cents,
        reconciled=reconciled,
        warnings=warnings,
        statement_card_ending=statement_card_ending,
        # One owner for what the account is: the kind the tie-out rolled with (the
        # model's stated type, else the caller's account type, else the document's).
        statement_account_type=account_type_for_kind(tieout_res.kind),
        statement_total_cents=None,
        new_balance_cents=closing_cents,
        total_charges_cents=tieout_res.debits_cents,
        total_payments_cents=tieout_res.credits_cents,
        statement_period_start=statement_period_start,
        statement_period_end=statement_period_end,
        currency=currency,
        apr_purchase=apr_purchase,
        apr_balance_transfer=apr_balance_transfer,
        apr_cash_advance=apr_cash_advance,
        expected_transaction_count=expected_transaction_count,
        opening_balance_cents=tieout_res.opening_cents,
        tieout=tieout_res.as_dict(),
        reconcile_status=reconcile_status,
        rows_not_in_statement=held,
    )


__all__ = [
    "AIParseResult",
    "PROMPT_VERSION",
    "DEFAULT_MAX_TEXT_CHARS",
    "DEFAULT_MAX_TOKENS",
    "DEFAULT_TIMEOUT",
    "ai_parse_statement",
    "ai_result_to_extract_result",
    "_build_parse_prompt",
    "_extract_json_object",
]
