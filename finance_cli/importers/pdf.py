"""Deprecated legacy PDF statement importers.

DEPRECATION NOTICE: PDF statement extraction is now handled by the AI
extractor stack in ``finance_cli/extractors/``. The regex-based parsers in
this module are superseded and should not receive new institution logic.

This file remains in the codebase for backward compatibility and test
coverage. Legacy regex extractors for chase_credit and apple_card are
retained here.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
import uuid
from collections.abc import Mapping, Sequence
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from ..categorizer import match_transaction
from ..models import dollars_to_cents
from ..ledger_guard import record_inserts, resolve_backup
from ..rulings import RulesOnImport

logger = logging.getLogger(__name__)


@dataclass
class ExtractResult:
    transactions: list[dict[str, object]]
    extracted_total_cents: int
    reconciled: bool
    warnings: list[str]
    statement_card_ending: str | None = None
    statement_account_type: str | None = None
    statement_total_cents: int | None = None
    new_balance_cents: int | None = None
    total_charges_cents: int | None = None
    total_payments_cents: int | None = None
    statement_period_start: str | None = None
    statement_period_end: str | None = None
    currency: str | None = None
    apr_purchase: float | None = None
    apr_balance_transfer: float | None = None
    apr_cash_advance: float | None = None
    expected_transaction_count: int | None = None
    opening_balance_cents: int | None = None
    tieout: dict[str, Any] | None = None
    reconcile_status: str | None = None
    section_key: str | None = None
    section_pages: list[int] | None = None
    # Extracted rows the statement does not print (``statement_totals.rows_not_in_statement``), held out of
    # ``transactions``: shown in the preview, never imported unless the user keeps them.
    rows_not_in_statement: list[dict[str, object]] = field(default_factory=list)


# A match starts only at the first digit of a digit/comma run (or after one leading comma), and `[\d,]*+` never
# gives back: otherwise each digit of a long run without `.dd` rescans the rest of the run (quadratic).
_AMOUNT_TOKEN_RE = re.compile(r"-?\$?\(?(?<!\d)(?<![\d,]{2})\d[\d,]*+\.\d{2}\)?")
_MMDD_RE = re.compile(r"^(\d{2}/\d{2})(?:/(\d{2,4}))?$")
_STATEMENT_RANGE_RE = re.compile(r"(\d{1,2}/\d{1,2}/\d{2,4})\s*(?:-|to|through)\s*(\d{1,2}/\d{1,2}/\d{2,4})", re.IGNORECASE)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _backend_from_bank_parser(bank_parser: str) -> str:
    probe = str(bank_parser or "").strip().lower()
    if not probe:
        return "unknown"
    return probe.split(":", 1)[0]


def batch_key_prefix(bank_parser: str | None, file_hash: str, section_key: str | None) -> str:
    """The ``dedupe_key`` namespace of one statement batch; its rows are keyed ``<prefix><idx>``."""
    section = str(section_key or "").strip()
    return f"pdf:{_backend_from_bank_parser(bank_parser or '')}:{file_hash}:" + (f"{section}:" if section else "")


def batch_namespace_where(prefix: str) -> tuple[str, tuple[Any, ...]]:
    """``WHERE`` clause and params selecting the rows of the batch namespace ``prefix``.

    Exact prefix plus a colon-free row index: a whole-file namespace excludes its sibling sections, and no LIKE
    wildcard in a file hash or section key is interpreted.
    """
    return "substr(dedupe_key, 1, ?) = ? AND instr(substr(dedupe_key, ?), ':') = 0", (len(prefix), prefix, len(prefix) + 1)


def classify_statement_row(
    conn: sqlite3.Connection, txn: Mapping[str, Any], *, rules_path: Path | None, match: bool
) -> dict[str, Any]:
    """The category columns and ``is_payment`` an imported statement row lands with.

    Read-only: ``match_transaction`` reads rules and the ledger. ``ledger replay-delta`` preview calls it to plan
    a row it will import as the importer will insert it. ``match=False`` (the importer's dry run) skips the matcher.
    """
    raw_is_payment = txn.get("is_payment")
    is_payment = 0
    if isinstance(raw_is_payment, str):
        is_payment = 1 if raw_is_payment.strip().lower() in {"1", "true", "yes", "y"} else 0
    elif raw_is_payment is not None:
        is_payment = 1 if bool(raw_is_payment) else 0
    out: dict[str, Any] = {"category_id": None, "category_source": None, "category_confidence": None, "category_rule_id": None, "is_payment": is_payment}
    if not match:
        return out
    match_kwargs: dict[str, object] = {}
    if rules_path is not None:
        match_kwargs["rules_path"] = rules_path
    result = match_transaction(conn, str(txn.get("description") or ""), use_type=None, is_payment=bool(is_payment), **match_kwargs)
    if result and result.category_id:
        out.update(
            category_id=result.category_id,
            category_source=result.category_source,
            category_confidence=result.category_confidence,
            category_rule_id=result.category_rule_id,
        )
    if result is not None and result.category_source != "ambiguous":
        out["is_payment"] = 1 if result.is_payment else 0
    return out


def _parse_amount_to_cents(value: str) -> int:
    cleaned = value.strip().replace("$", "").replace(",", "")
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = f"-{cleaned[1:-1]}"
    try:
        return dollars_to_cents(Decimal(cleaned))
    except InvalidOperation as exc:
        raise ValueError(f"invalid amount token '{value}'") from exc


def _normalize_credit_sign(amount_cents: int, description: str) -> int:
    desc = description.lower()
    is_credit_like = any(token in desc for token in ["payment", "refund", "credit", "reversal", "deposit"])
    if is_credit_like:
        return abs(amount_cents)
    return -abs(amount_cents)


def extract_pdf_pages_text(pdf_path: Path) -> list[str]:
    try:
        import pdfplumber  # type: ignore
    except Exception as exc:  # pragma: no cover - dependency may be absent in some envs
        raise RuntimeError("pdfplumber is required for PDF imports") from exc

    pages: list[str] = []
    with pdfplumber.open(str(pdf_path)) as pdf:
        for page in pdf.pages:
            pages.append(page.extract_text() or "")
    return pages


def extract_pdf_text(pdf_path: Path, *, pages: Sequence[int] | None = None) -> str:
    pages_text = extract_pdf_pages_text(pdf_path)
    if pages is not None:
        wanted = {int(p) for p in pages}
        selected = [
            text for idx, text in enumerate(pages_text, start=1) if idx in wanted
        ]
    else:
        selected = list(pages_text)
    chunks = [text for text in selected if text.strip()]
    combined = "\n".join(chunks).strip()
    if not combined:
        logger.warning("PDF text extraction produced empty text file=%s pages=%s", pdf_path, len(pages_text))
        raise ValueError("No text could be extracted from PDF; OCR/scanned PDFs are not supported")
    logger.info("PDF text extraction complete file=%s pages=%s chars=%s", pdf_path, len(pages_text), len(combined))
    return combined


def _extract_pdf_text(pdf_path: Path, *, pages: Sequence[int] | None = None) -> str:
    # Backward-compatible private alias used by legacy parser helpers and tests.
    return extract_pdf_text(pdf_path, pages=pages)


def _infer_statement_year(text: str) -> int:
    range_match = _STATEMENT_RANGE_RE.search(text)
    if range_match:
        end_token = range_match.group(2)
        parsed = datetime.strptime(end_token, "%m/%d/%Y") if len(end_token.split("/")[-1]) == 4 else datetime.strptime(end_token, "%m/%d/%y")
        return parsed.year

    date_match = re.search(r"\b\d{1,2}/\d{1,2}/(\d{2,4})\b", text)
    if date_match:
        year = int(date_match.group(1))
        if year < 100:
            year += 2000
        return year

    return datetime.now(UTC).year


def _to_iso_date(token: str, default_year: int) -> str | None:
    probe = token.strip()
    if not probe:
        return None

    if re.match(r"^\d{2}/\d{2}/\d{4}$", probe):
        return datetime.strptime(probe, "%m/%d/%Y").date().isoformat()
    if re.match(r"^\d{2}/\d{2}/\d{2}$", probe):
        return datetime.strptime(probe, "%m/%d/%y").date().isoformat()

    mmdd = _MMDD_RE.match(probe)
    if not mmdd:
        return None

    month = int(mmdd.group(1).split("/")[0])
    day = int(mmdd.group(1).split("/")[1])
    year_group = mmdd.group(2)
    year = default_year
    if year_group:
        year = int(year_group)
        if year < 100:
            year += 2000

    try:
        return datetime(year, month, day).date().isoformat()
    except ValueError:
        return None


def _extract_statement_total_cents(text: str) -> int | None:
    patterns = [
        r"(?:New Balance|Ending Balance|Statement Balance)\s+(-?\$?\(?\d[\d,]*\.\d{2}\)?)",
        r"(?:Total Debits|Total Withdrawals|Total Charges)\s+(-?\$?\(?\d[\d,]*\.\d{2}\)?)",
        r"(?:Amount Due)\s+(-?\$?\(?\d[\d,]*\.\d{2}\)?)",
    ]
    for pattern in patterns:
        matches = re.findall(pattern, text, flags=re.IGNORECASE)
        if not matches:
            continue
        token = matches[-1]
        try:
            return _parse_amount_to_cents(token)
        except ValueError:
            continue
    return None


def _finalize_result(
    transactions: list[dict[str, object]],
    statement_total_cents: int | None,
    warnings: list[str],
    *,
    statement_account_type: str | None = None,
) -> ExtractResult:
    extracted_total = sum(int(row["amount_cents"]) for row in transactions)
    reconciled = statement_total_cents is not None and abs(statement_total_cents - extracted_total) <= 1
    if statement_total_cents is not None and not reconciled:
        warnings.append(
            f"statement total {statement_total_cents} does not match extracted total {extracted_total}"
        )
    return ExtractResult(
        transactions=transactions,
        extracted_total_cents=extracted_total,
        reconciled=reconciled,
        warnings=warnings,
        statement_total_cents=statement_total_cents,
        statement_account_type=statement_account_type,
    )


def _extract_common_mmdd_lines(text: str, source: str, credit_mode: bool, default_year: int, card_ending: str | None = None) -> list[dict[str, object]]:
    transactions: list[dict[str, object]] = []
    patterns = [
        # The description can't start or end inside a run of blanks (`\S.*?(?<!\s)`, or one blank before the last), so the match stays linear.
        re.compile(r"^(\d{2}/\d{2})(?:/\d{2,4})?\s+\d{2}/\d{2}\s+(\S.*?(?<!\s)|\s(?=\s(?!\s)))\s++(-?\$?\(?\d[\d,]*\.\d{2}\)?)$"),
        # The description can't start or end inside a run of blanks (`\S.*?(?<!\s)`, or one blank before the last), so the match stays linear.
        re.compile(r"^(\d{2}/\d{2})(?:/\d{2,4})?\s+(\S.*?(?<!\s)|\s(?=\s(?!\s)))\s++(-?\$?\(?\d[\d,]*\.\d{2}\)?)$"),
    ]

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue

        matched = None
        for pattern in patterns:
            matched = pattern.match(line)
            if matched:
                break
        if not matched:
            continue

        date_token, description, amount_token = matched.groups()
        iso_date = _to_iso_date(date_token, default_year)
        if not iso_date:
            continue

        amount_cents = _parse_amount_to_cents(amount_token)
        if credit_mode:
            amount_cents = _normalize_credit_sign(amount_cents, description)

        transactions.append(
            {
                "date": iso_date,
                "description": description.strip(),
                "amount_cents": amount_cents,
                "card_ending": card_ending,
                "source": source,
            }
        )

    return transactions


def _extract_chase_credit(pdf_path: Path) -> ExtractResult:
    text = _extract_pdf_text(pdf_path)
    year = _infer_statement_year(text)
    transactions = _extract_common_mmdd_lines(text, source="Chase Credit", credit_mode=True, default_year=year)
    return _finalize_result(transactions, _extract_statement_total_cents(text), [])


def _extract_apple_card(pdf_path: Path) -> ExtractResult:
    text = _extract_pdf_text(pdf_path)

    transactions: list[dict[str, object]] = []
    carry_date: str | None = None

    # The description can't start or end inside a run of blanks (`\S.*?(?<!\s)`, or one blank before the last), so the match stays linear.
    standard_line_re = re.compile(r"^(\d{2}/\d{2}/\d{4})\s+(\S.*?(?<!\s)|\s(?=\s(?!\s)))\s++(-?\$?\(?\d[\d,]*\.\d{2}\)?)$")

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue

        standard_match = standard_line_re.match(line)
        if standard_match:
            date_token, description, amount_token = standard_match.groups()
            iso_date = _to_iso_date(date_token, datetime.now(UTC).year)
            if not iso_date:
                continue
            carry_date = iso_date

            amount_cents = _normalize_credit_sign(_parse_amount_to_cents(amount_token), description)
            transactions.append(
                {
                    "date": iso_date,
                    "description": description.strip(),
                    "amount_cents": amount_cents,
                    "card_ending": None,
                    "source": "Apple Card",
                }
            )
            continue

        if "installment" in line.lower() and "$" in line and carry_date:
            amount_match = _AMOUNT_TOKEN_RE.search(line)
            if not amount_match:
                continue
            amount_cents = -abs(_parse_amount_to_cents(amount_match.group(0)))
            transactions.append(
                {
                    "date": carry_date,
                    "description": "Monthly Installment Payment",
                    "amount_cents": amount_cents,
                    "card_ending": None,
                    "source": "Apple Card",
                }
            )

    return _finalize_result(
        transactions,
        _extract_statement_total_cents(text),
        [],
        statement_account_type="credit_card",
    )


def extract_transactions(pdf_path: Path, bank: str) -> ExtractResult:
    """Extract transactions from a bank PDF statement."""
    parser_map = {
        "chase_credit": _extract_chase_credit,
        "apple": _extract_apple_card,
        "apple_card": _extract_apple_card,
    }

    parser = parser_map.get(bank)
    if not parser:
        supported = ", ".join(sorted(parser_map))
        raise ValueError(f"Unsupported bank parser '{bank}'. Supported: {supported}")

    return parser(Path(pdf_path))


def _already_imported(
    file_path: Path, bank_parser: str, file_hash: str, batches: Sequence[sqlite3.Row]
) -> dict[str, object]:
    """The report for a statement the ledger already holds, from the batches that imported it.

    Nothing is added now; the rows the statement holds are the ones those imports added, so they are this
    report's duplicates: a reader of the counts alone sees a statement already in the ledger, not an empty one.
    """
    imported_at = min(str(batch["created_at"]) for batch in batches)
    added = sum(int(batch["imported_count"] or 0) for batch in batches)
    extracted = sum(int(batch["extracted_count"] or 0) for batch in batches)
    return {
        "file": str(file_path),
        "bank": bank_parser,
        "already_imported": True,
        "imported_at": imported_at,
        "inserted": 0,
        "skipped_duplicates": added,
        "extracted_count": extracted,
        "message": f"Already imported on {imported_at[:10]}: its {added} rows are in the ledger; nothing added.",
        "reconciled": None,
        "warnings": [],
        "file_hash": file_hash,
    }


def _section_identity(section_key: str | None, section_pages: Sequence[int] | None) -> tuple[str | None, list[int]]:
    """A section's batch identity: its page set when known (``p3-4``), else its label; none for a whole file."""
    key = (str(section_key).strip() or None) if section_key else None
    pages = sorted({int(page) for page in section_pages or []})
    if key and pages:
        key = "p" + "-".join(str(page) for page in pages)
    return key, pages


def _file_batches(
    conn: sqlite3.Connection,
    file_hash: str,
    backend: str,
    section_key: str | None,
    section_pages: list[int],
) -> list[sqlite3.Row]:
    """This file's import batches from ``backend`` that an import of ``section_key`` would repeat.

    A whole-file import repeats every batch of the file; a section repeats a whole-file batch and its own
    section, matched by label or by page set.
    """
    _batch_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(import_batches)").fetchall()}
    section_key_column = "section_key" if "section_key" in _batch_cols else "NULL AS section_key"
    section_pages_column = "section_pages" if "section_pages" in _batch_cols else "NULL AS section_pages"
    file_batches = conn.execute(
        f"""
        SELECT id, bank_parser, created_at, imported_count, extracted_count, {section_key_column}, {section_pages_column}
          FROM import_batches
         WHERE file_hash_sha256 = ?
           AND (bank_parser = ? OR instr(bank_parser, ?) = 1)
        """,
        (file_hash, backend, f"{backend}:"),
    ).fetchall()
    matched_batches = []
    for batch in file_batches:
        persisted_key = str(batch["section_key"] or "").strip()
        if not section_key or not persisted_key or persisted_key == section_key:
            matched_batches.append(batch)
            continue
        if section_pages and batch["section_pages"]:
            try:
                persisted_pages = json.loads(batch["section_pages"])
                if isinstance(persisted_pages, list) and {
                    int(page) for page in persisted_pages
                } == set(section_pages):
                    matched_batches.append(batch)
            except (TypeError, ValueError):
                # Malformed historical metadata cannot establish a page match.
                pass
    return matched_batches


def statement_already_imported(
    conn: sqlite3.Connection,
    file_path: Path,
    backend: str,
    *,
    section_key: str | None = None,
    section_pages: Sequence[int] | None = None,
) -> dict[str, object] | None:
    """The already-imported report for a statement file this ledger holds, decided by the file's hash alone.

    It is the match ``import_extracted_statement`` makes before writing, so a caller asks it before paying
    for an extraction: a re-dropped statement answers at once and costs nothing.
    """
    file_path = Path(file_path)
    file_hash = _sha256_file(file_path)
    key, pages = _section_identity(section_key, section_pages)
    batches = _file_batches(conn, file_hash, _backend_from_bank_parser(backend), key, pages)
    if not batches:
        return None
    return _already_imported(file_path, backend, file_hash, batches)


def import_pdf_statement(
    conn: sqlite3.Connection,
    pdf_path: Path,
    bank: str,
    account_id: str | None = None,
    dry_run: bool = False,
    rules_path: Path | None = None,
) -> dict[str, object]:
    pdf_path = Path(pdf_path)
    if not pdf_path.exists():
        raise FileNotFoundError(f"PDF statement not found: {pdf_path}")

    already = statement_already_imported(conn, pdf_path, bank)
    if already is not None:
        return already

    extracted = extract_transactions(pdf_path, bank)
    return import_extracted_statement(
        conn,
        extracted=extracted,
        file_path=pdf_path,
        bank_parser=bank,
        account_id=account_id,
        dry_run=dry_run,
        rules_path=rules_path,
    )


def _statement_balance_is_current(conn: sqlite3.Connection, account_id: str, as_of: str) -> bool:
    """Whether a balance stated as of ``as_of`` is the newest balance evidence for the account.

    Evidence is the account's balance snapshots (Plaid sync, manual updates and
    statements date theirs as of the balance), its balance write when it has no
    snapshot, and its transactions: a row dated after ``as_of`` moved the
    balance since the statement closed.
    """
    row = conn.execute(
        """
        SELECT (SELECT MAX(snapshot_date) FROM balance_snapshots WHERE account_id = a.id) AS snapshot_date,
               CASE WHEN a.balance_current_cents IS NOT NULL THEN date(a.balance_updated_at) END AS updated_date,
               (SELECT MAX(date) FROM transactions
                 WHERE account_id = a.id AND is_active = 1) AS latest_txn_date
          FROM accounts a
         WHERE a.id = ?
        """,
        (account_id,),
    ).fetchone()
    if row is None:
        return False
    newest = row["snapshot_date"] or row["updated_date"]
    return all(
        evidence is None or str(as_of) >= str(evidence)[:10]
        for evidence in (newest, row["latest_txn_date"])
    )


def record_statement_balance(conn: sqlite3.Connection, account_id: str, balance_cents: int, as_of: str) -> None:
    """Record the balance an imported file states for its account as of ``as_of`` (a PDF statement's closing
    balance at its period end, a CSV export's last running balance at that row's date).

    The figure is history at its date (a balance snapshot); it is the account's current balance only when
    nothing newer is known, so an old statement never replaces a newer balance.
    """
    conn.execute(
        """
        INSERT INTO balance_snapshots (
            id, account_id, balance_current_cents, source, snapshot_date
        ) VALUES (?, ?, ?, 'manual', ?)
        ON CONFLICT(account_id, snapshot_date, source) DO UPDATE SET
            balance_current_cents = excluded.balance_current_cents
        """,
        (uuid.uuid4().hex, account_id, balance_cents, as_of),
    )
    if _statement_balance_is_current(conn, account_id, as_of):
        conn.execute(
            "UPDATE accounts SET balance_current_cents = ?, balance_updated_at = datetime('now') WHERE id = ?",
            (balance_cents, account_id),
        )


def import_extracted_statement(
    conn: sqlite3.Connection,
    extracted: ExtractResult,
    file_path: Path,
    bank_parser: str,
    account_id: str | None = None,
    dry_run: bool = False,
    replace_existing_hash: bool = False,
    content_text: str | None = None,
    ai_raw_output_json: str | None = None,
    ai_validation_json: str | None = None,
    ai_model: str | None = None,
    ai_prompt_version: str | None = None,
    ai_prompt_hash: str | None = None,
    auto_commit: bool = True,
    rules_path: Path | None = None,
    *,
    allow_whole_file_replace: bool = False,
    file_hash: str | None = None,
    content_hash: str | None = None,
    batch_columns: Mapping[str, Any] | None = None,
    ledger_batch: bool = True,
) -> dict[str, object]:
    """Import once per source page set, including legacy ordinal/whole-file batches.

    Whole-file batches encompass sections; whole-file replacement matches every
    section. Only orchestration importing all sections atomically may enable
    allow_whole_file_replace for a section replacing a whole-file batch.
    Content identity ignores section labels, and replacement removes only the
    transaction namespaces belonging to matched source batches.

    ``file_hash``/``content_hash`` stand in for the file when the caller replays
    a batch whose statement is not on disk (``ledger replay-delta``); the
    dedupe-key namespace and batch identity then come from those values.
    ``batch_columns`` overrides ``import_batches`` provenance columns (id,
    timestamps, totals) for such a replay; unknown columns are ignored.

    A commit applies the user's active rules to the rows it saves and records its ledger batch (the rows, the import
    batch and what the rules did; `rulings.RulesOnImport`, `ledger_guard.record_inserts`), so undoing that batch
    removes them together; ``rule_effects`` and ``rules_signature`` say what the rules did (a preview: will do).
    ``ledger_batch=False`` is for ``ledger replay-delta``, which carries rows another ledger already ruled on and
    records its own batch: no rule is applied and no batch recorded here.
    """
    file_path = Path(file_path)
    if file_hash is None:
        if not file_path.exists():
            raise FileNotFoundError(f"PDF statement not found: {file_path}")
        file_hash = _sha256_file(file_path)
    backend = _backend_from_bank_parser(bank_parser)
    parser_prefix = f"{backend}:"
    section_key, section_pages = _section_identity(extracted.section_key, extracted.section_pages)
    matched_batches = _file_batches(conn, file_hash, backend, section_key, section_pages)
    if (
        section_key
        and replace_existing_hash
        and not allow_whole_file_replace
        and any(not str(batch["section_key"] or "").strip() for batch in matched_batches)
    ):
        raise ValueError(
            "Cannot --replace a single section of a statement that was previously imported "
            "as a whole file; re-run with --sections all --replace"
        )
    matched_batch_ids = {batch["id"] for batch in matched_batches}
    if matched_batches and not replace_existing_hash:
        logger.info("PDF file already imported file=%s bank=%s file_hash=%s", file_path, bank_parser, file_hash)
        return _already_imported(file_path, bank_parser, file_hash, matched_batches)

    if content_hash is None and content_text is not None:
        text_payload = str(content_text).strip()
        if text_payload:
            content_hash = _sha256_text(text_payload)
    elif content_hash is None:
        try:
            text_payload = (
                extract_pdf_text(file_path, pages=section_pages)
                if section_key and section_pages
                else extract_pdf_text(file_path)
            )
            content_hash = _sha256_text(text_payload)
        except Exception as exc:
            logger.debug("Skipping PDF content hash file=%s error=%s", file_path, exc)

    if content_hash:
        content_matches = conn.execute(
            """
            SELECT id, created_at, imported_count, extracted_count
              FROM import_batches
             WHERE source_type = 'pdf'
               AND content_hash_sha256 = ?
               AND (bank_parser = ? OR instr(bank_parser, ?) = 1)
            """,
            (content_hash, backend, parser_prefix),
        ).fetchall()
        unmatched_content = any(row["id"] not in matched_batch_ids for row in content_matches)
        if content_matches and (not replace_existing_hash or unmatched_content):
            logger.info(
                "PDF content already imported file=%s bank=%s file_hash=%s content_hash=%s replace=%s",
                file_path,
                bank_parser,
                file_hash,
                content_hash,
                replace_existing_hash,
            )
            return _already_imported(file_path, bank_parser, file_hash, content_matches)

    # A commit's ledger batch keeps the ledger as it was before this import's first write (`resolve_backup`).
    backup_path = resolve_backup(conn) if ledger_batch and not dry_run else None
    effective_account_id = account_id
    source_name = ""
    derived_card_ending: str | None = None
    destination: dict[str, Any] | None = None
    if effective_account_id is None:
        for txn in extracted.transactions:
            candidate = str(txn.get("source") or "").strip()
            if candidate:
                source_name = candidate
                break

        statement_card_ending = str(extracted.statement_card_ending or "").strip() or None
        card_counts: Counter[str] = Counter()
        for txn in extracted.transactions:
            card_ending_raw = txn.get("card_ending")
            card_ending = str(card_ending_raw).strip() if card_ending_raw is not None else ""
            if card_ending:
                card_counts[card_ending] += 1

        if card_counts:
            max_count = max(card_counts.values())
            top_choices = sorted(value for value, count in card_counts.items() if count == max_count)
            if statement_card_ending in top_choices:
                derived_card_ending = statement_card_ending
            else:
                derived_card_ending = top_choices[0]
        elif statement_card_ending:
            derived_card_ending = statement_card_ending

        from . import _scrub_card_ending

        if source_name:
            scrubbed_ending = _scrub_card_ending(derived_card_ending) or ""
            if dry_run:
                from . import _resolve_statement_account

                destination = _resolve_statement_account(
                    conn,
                    source_name,
                    scrubbed_ending,
                    account_type=extracted.statement_account_type,
                )
                effective_account_id = str(destination["account_id"])
            else:
                from . import _get_or_create_account

                effective_account_id, _ = _get_or_create_account(
                    conn,
                    source_name,
                    scrubbed_ending,
                    cli_source_type="pdf_import",
                    account_type=extracted.statement_account_type,
                )
    if destination is None and effective_account_id:
        from . import describe_import_account

        destination = describe_import_account(conn, effective_account_id)

    replacement_keys: set[str] = set()
    if replace_existing_hash:
        logger.info("PDF replace mode active file=%s bank=%s file_hash=%s", file_path, bank_parser, file_hash)
        namespaces = {batch_key_prefix(batch["bank_parser"], file_hash, batch["section_key"]) for batch in matched_batches}
        for dedupe_prefix in namespaces:
            namespace_where, namespace_params = batch_namespace_where(dedupe_prefix)
            rows = conn.execute(
                f"SELECT dedupe_key FROM transactions WHERE {namespace_where}",
                namespace_params,
            ).fetchall()
            replacement_keys.update(str(row["dedupe_key"]) for row in rows if row["dedupe_key"])
            if not dry_run:
                conn.execute(
                    f"DELETE FROM transactions WHERE {namespace_where}",
                    namespace_params,
                )
        if not dry_run:
            for batch in matched_batches:
                conn.execute("DELETE FROM import_batches WHERE id = ?", (batch["id"],))

    currency = str(extracted.currency or "").strip().upper() or None
    if not dry_run and currency and effective_account_id:
        conn.execute(
            "UPDATE accounts SET iso_currency_code = ? WHERE id = ? AND iso_currency_code IS NULL",
            (currency, effective_account_id),
        )

    inserted = 0
    skipped_duplicates = 0
    uncategorized = 0
    uncategorized_ids: list[str] = []
    preview_rows: list[dict[str, Any]] = []
    inserted_ids: list[str] = []
    # The new rows' money in and out and first and last date, as the import card and the commit's result state them.
    from . import ImportReport

    new_money = ImportReport()
    rulings = RulesOnImport(conn) if ledger_batch else None
    category_names: dict[str, str] = {}

    def preview(txn: Mapping[str, Any], status: str, category_id: str | None, txn_id: str | None = None) -> None:
        from . import PREVIEW_ROW_LIMIT

        if len(preview_rows) >= PREVIEW_ROW_LIMIT:
            return
        if category_id and category_id not in category_names:
            name_row = conn.execute("SELECT name FROM categories WHERE id = ?", (category_id,)).fetchone()
            category_names[category_id] = str(name_row["name"]) if name_row else ""
        row: dict[str, Any] = {
            "date": str(txn.get("date") or ""),
            "description": str(txn.get("description") or ""),
            "amount": int(txn.get("amount_cents") or 0) / 100,
            "category": (category_names.get(category_id) or None) if category_id else None,
            "status": status,
        }
        if txn.get("not_in_statement"):
            row["not_in_statement"] = True
        if txn_id:
            # Until `RulesOnImport.mark` replaces it with what the user's rules do to this row.
            row["_txn_id"] = txn_id
        preview_rows.append(row)

    # Rows the statement does not print come first: they are the ones the user decides on.
    for txn in extracted.rows_not_in_statement:
        preview(txn, "not_in_statement", None)

    key_prefix = batch_key_prefix(bank_parser, file_hash, section_key)
    for idx, txn in enumerate(extracted.transactions):
        dedupe_key = f"{key_prefix}{idx}"
        txn_date = str(txn.get("date") or "")
        description = str(txn.get("description") or "")
        amount_cents = int(txn.get("amount_cents") or 0)
        # The matcher only reads, so a preview shows the categories the import assigns.
        classified = classify_statement_row(conn, txn, rules_path=rules_path, match=True)
        category_id = classified["category_id"]
        category_source = classified["category_source"]
        category_confidence = classified["category_confidence"]
        category_rule_id = classified["category_rule_id"]
        is_payment = classified["is_payment"]

        txn_id = uuid.uuid4().hex
        params = (
            txn_id,
            effective_account_id,
            dedupe_key,
            txn_date,
            description,
            amount_cents,
            category_id,
            category_source,
            category_confidence,
            category_rule_id,
            is_payment,
            "pdf_import",
        )
        entered = {
            "id": txn_id, "account_id": effective_account_id, "date": txn_date, "description": description,
            "amount_cents": amount_cents, "category_id": category_id, "category_source": category_source,
            "is_payment": is_payment, "source": "pdf_import",
        }

        if dry_run:
            exists = conn.execute("SELECT 1 FROM transactions WHERE dedupe_key = ?", (dedupe_key,)).fetchone()
            if exists and dedupe_key not in replacement_keys:
                skipped_duplicates += 1
                preview(txn, "duplicate", None)
            else:
                inserted += 1
                uncategorized += category_id is None
                new_money.count_new(txn_date, amount_cents)
                preview(txn, "new", category_id, txn_id)
                if rulings is not None:
                    rulings.add(entered)
            continue

        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO transactions (
                id,
                account_id,
                dedupe_key,
                date,
                description,
                amount_cents,
                category_id,
                category_source,
                category_confidence,
                category_rule_id,
                is_payment,
                source
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            params,
        )
        if cursor.rowcount == 0:
            skipped_duplicates += 1
            preview(txn, "duplicate", None)
        else:
            inserted += 1
            uncategorized += category_id is None
            if category_id is None:
                uncategorized_ids.append(txn_id)
            new_money.count_new(txn_date, amount_cents)
            preview(txn, "new", category_id, txn_id)
            inserted_ids.append(txn_id)
            if rulings is not None:
                rulings.add(entered)

    tieout_payload_for_status = extracted.tieout if isinstance(extracted.tieout, dict) else None
    reconcile_status = "no_totals"
    if extracted.reconcile_status is not None:
        reconcile_status = extracted.reconcile_status
    elif tieout_payload_for_status is not None and tieout_payload_for_status.get("status"):
        reconcile_status = str(tieout_payload_for_status["status"])
    elif extracted.reconciled:
        reconcile_status = "matched"
    elif (
        extracted.total_charges_cents is not None
        or extracted.total_payments_cents is not None
        or extracted.statement_total_cents is not None
    ):
        reconcile_status = "mismatch"
    total_charges_cents = extracted.total_charges_cents
    total_payments_cents = extracted.total_payments_cents
    if tieout_payload_for_status is not None:
        if total_charges_cents is None:
            total_charges_cents = tieout_payload_for_status.get("debits_cents")
        if total_payments_cents is None:
            total_payments_cents = tieout_payload_for_status.get("credits_cents")

    statement_period = None
    if extracted.statement_period_start and extracted.statement_period_end:
        statement_period = f"{extracted.statement_period_start}..{extracted.statement_period_end}"

    if not dry_run:
        if extracted.new_balance_cents is not None and effective_account_id and extracted.statement_period_end:
            record_statement_balance(
                conn, effective_account_id, extracted.new_balance_cents, str(extracted.statement_period_end)
            )

        statement_account_type = str(extracted.statement_account_type or "").strip().lower()
        is_credit_statement = statement_account_type in {"credit_card", "credit card", "credit"}
        has_apr_data = any(
            apr_value is not None
            for apr_value in (
                extracted.apr_purchase,
                extracted.apr_balance_transfer,
                extracted.apr_cash_advance,
            )
        )
        if has_apr_data and effective_account_id and is_credit_statement:
            conn.execute(
                """
                INSERT INTO liabilities (
                    id,
                    account_id,
                    liability_type,
                    is_active,
                    last_statement_balance_cents,
                    last_statement_issue_date,
                    apr_purchase,
                    apr_balance_transfer,
                    apr_cash_advance,
                    updated_at
                ) VALUES (?, ?, 'credit', 1, ?, ?, ?, ?, ?, datetime('now'))
                ON CONFLICT(account_id, liability_type) DO UPDATE SET
                    is_active = 1,
                    last_statement_balance_cents = COALESCE(excluded.last_statement_balance_cents, last_statement_balance_cents),
                    last_statement_issue_date = COALESCE(excluded.last_statement_issue_date, last_statement_issue_date),
                    apr_purchase = COALESCE(excluded.apr_purchase, apr_purchase),
                    apr_balance_transfer = COALESCE(excluded.apr_balance_transfer, apr_balance_transfer),
                    apr_cash_advance = COALESCE(excluded.apr_cash_advance, apr_cash_advance),
                    updated_at = datetime('now')
                -- An older statement is history: it never replaces a newer statement's terms.
                WHERE liabilities.last_statement_issue_date IS NULL
                   OR excluded.last_statement_issue_date >= liabilities.last_statement_issue_date
                """,
                (
                    uuid.uuid4().hex,
                    effective_account_id,
                    extracted.new_balance_cents,
                    extracted.statement_period_end,
                    extracted.apr_purchase,
                    extracted.apr_balance_transfer,
                    extracted.apr_cash_advance,
                ),
            )

        batch_schema = {str(row[1]) for row in conn.execute("PRAGMA table_info(import_batches)").fetchall()}
        tieout_payload = extracted.tieout if isinstance(extracted.tieout, dict) else None
        batch_values: dict[str, object] = {
            "id": uuid.uuid4().hex,
            "source_type": "pdf",
            "file_path": str(file_path),
            "file_hash_sha256": file_hash,
            "content_hash_sha256": content_hash,
            "bank_parser": bank_parser,
            "statement_period": statement_period,
            "extracted_count": len(extracted.transactions),
            "imported_count": inserted,
            "skipped_count": skipped_duplicates,
            "reconcile_status": reconcile_status,
            "statement_total_cents": extracted.statement_total_cents,
            "extracted_total_cents": extracted.extracted_total_cents,
            "total_charges_cents": total_charges_cents,
            "total_payments_cents": total_payments_cents,
            "new_balance_cents": extracted.new_balance_cents,
            "expected_transaction_count": extracted.expected_transaction_count,
            "ai_raw_output_json": ai_raw_output_json,
            "ai_validation_json": ai_validation_json,
            "ai_model": ai_model,
            "ai_prompt_version": ai_prompt_version,
            "ai_prompt_hash": ai_prompt_hash,
        }
        _section_pages_value: object = json.dumps(section_pages) if extracted.section_pages is not None else None
        tieout_batch_values: dict[str, object] = {
            "account_id": effective_account_id,
            "section_key": section_key,
            "section_pages": _section_pages_value,
            "opening_balance_cents": extracted.opening_balance_cents,
            "tieout_method": tieout_payload.get("method") if tieout_payload else None,
            "tieout_json": json.dumps(tieout_payload, ensure_ascii=True) if tieout_payload else None,
        }
        # Migration 100 columns; absent on pre-100 schemas.
        batch_values.update({name: value for name, value in tieout_batch_values.items() if name in batch_schema})
        if batch_columns:
            batch_values.update({name: value for name, value in batch_columns.items() if name in batch_schema})
        conn.execute(
            f"""
            INSERT INTO import_batches ({", ".join(batch_values)})
            VALUES ({", ".join("?" for _ in batch_values)})
            """,
            tuple(batch_values.values()),
        )
        batch_ids: list[str] = []
        if rulings is not None:
            changes = rulings.apply()
            batch_ids = record_inserts(
                conn,
                op="import.statement",
                reason=f"Import {file_path.name}",
                selector={
                    "file": file_path.name, "import_batch_id": str(batch_values["id"]),
                    **({"section_key": section_key} if section_key else {}),
                },
                inserted=[("import_batches", batch_values["id"])] + [("transactions", i) for i in inserted_ids],
                changes=changes,
                backup_path=str(backup_path),
                actor="user",
            )
        if auto_commit:
            conn.commit()

    if rulings is not None:
        rulings.mark(preview_rows)
    else:
        for row in preview_rows:
            row.pop("_txn_id", None)

    logger.info(
        "PDF statement import complete file=%s bank=%s inserted=%s skipped_duplicates=%s extracted_count=%s dry_run=%s",
        file_path,
        bank_parser,
        inserted,
        skipped_duplicates,
        len(extracted.transactions),
        dry_run,
    )
    report: dict[str, object] = {
        "file": str(file_path),
        "bank": bank_parser,
        "already_imported": False,
        "account_id": effective_account_id,
        "account": destination,
        "inserted": inserted,
        "skipped_duplicates": skipped_duplicates,
        "extracted_count": len(extracted.transactions),
        # Extracted rows the statement does not print, held out of the import (``rows_not_in_statement``).
        "rows_not_in_statement": len(extracted.rows_not_in_statement),
        "statement_total_cents": extracted.statement_total_cents,
        "extracted_total_cents": extracted.extracted_total_cents,
        "total_charges_cents": extracted.total_charges_cents,
        "total_payments_cents": extracted.total_payments_cents,
        "new_balance_cents": extracted.new_balance_cents,
        "reconciled": extracted.reconciled,
        "reconcile_status": reconcile_status,
        "warnings": extracted.warnings,
        "file_hash": file_hash,
        "preview_rows": preview_rows,
        # New rows no rule or vendor memory categorized (``ImportReport.uncategorized``).
        "uncategorized": uncategorized,
        # The saved ones among them, for an explicit ``cat auto-categorize --ai --ids``.
        "uncategorized_ids": uncategorized_ids,
        # Every new row's money in and out (cents) and its first and last date (``ImportReport.count_new``).
        "money_in_cents": new_money.money_in_cents,
        "money_out_cents": new_money.money_out_cents,
        "first_date": new_money.first_date,
        "last_date": new_money.last_date,
        # What the user's active rules did (a preview: will do) to the new rows (`rulings.RulesOnImport.effects`),
        # and the same as one hash a statement commit compares with its approved preview's.
        "rule_effects": rulings.effects() if rulings is not None else None,
        "rules_signature": rulings.signature() if rulings is not None else None,
    }
    if not dry_run:
        # The ledger batches the commit recorded: undoing them removes the import with what the rules did.
        report["batch_ids"] = batch_ids
    if section_key:
        report["section_key"] = section_key
    return report


__all__ = [
    "ExtractResult",
    "extract_pdf_text",
    "extract_pdf_pages_text",
    "extract_transactions",
    "import_extracted_statement",
    "import_pdf_statement",
]
