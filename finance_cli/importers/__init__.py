"""Importers for transaction and vendor-memory CSVs plus income-source imports."""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import re
import sqlite3
import unicodedata
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable

from ..categorizer import normalize_description, match_transaction
from ..exceptions import ValidationError
from ..institution_names import canonicalize as canonicalize_institution_name
from ..institution_names import is_known, register_user_institution
from ..institution_names import normalize_key as normalize_institution_key
from ..models import dollars_to_cents, normalize_date
from ..ledger_guard import record_inserts, resolve_backup
from ..rulings import RulesOnImport
from ..user_rules import UserRules, _empty_rules, load_rules, resolve_category_alias

logger = logging.getLogger(__name__)


@dataclass
class ImportReport:
    inserted: int = 0
    skipped_duplicates: int = 0
    errors: int = 0
    reconcile_status: str = "no_totals"
    reconciled: bool = False
    tieout_method: str = "no_totals"
    tieout: dict[str, Any] | None = None
    opening_balance_cents: int | None = None
    new_balance_cents: int | None = None
    # The date ``new_balance_cents`` is stated as of (the last running-balance row's date).
    new_balance_date: str | None = None
    # What a preview shows: the destination accounts and the first rows with their outcome.
    accounts: list[dict[str, Any]] = field(default_factory=list)
    preview_rows: list[dict[str, Any]] = field(default_factory=list)
    # Every new row's money in and out (cents, all rows, not only the listed ones) and its first and last date: what
    # an import card totals for the user to check against their statement (`count_new`).
    money_in_cents: int = 0
    money_out_cents: int = 0
    first_date: str | None = None
    last_date: str | None = None
    # New rows the rules and vendor memory left without a category: they wait for the user (the
    # Transactions page's Uncategorized list) or an explicit ``cat auto-categorize --ai``.
    uncategorized: int = 0
    # The saved rows among them (a commit only): what an explicit ``cat auto-categorize --ai --ids`` scopes to.
    uncategorized_ids: list[str] = field(default_factory=list)
    # When this same file was imported before (its first batch's time): a repeat import adds nothing new.
    imported_at: str | None = None
    # What the user's active rules did (or, in a preview, will do) to the new rows (`rulings.RulesOnImport.effects`).
    rule_effects: dict[str, Any] | None = None
    # The same as one hash (`rulings.RulesOnImport.signature`): a bound commit saves only the effect its preview showed.
    rules_signature: str | None = field(default=None, repr=False)
    # The ledger batches a commit recorded (`ledger_guard.record_inserts`): undoing them removes the import's rows
    # with what the rules did to them.
    batch_ids: list[str] = field(default_factory=list)
    # The rows a commit saved, for its ledger batch.
    inserted_ids: list[str] = field(default_factory=list, repr=False)

    def count_new(self, date_value: str, amount_cents: int) -> None:
        """One more new row (saved, or a preview's would-save): the count and the money and dates the card totals."""
        self.inserted += 1
        if amount_cents > 0:
            self.money_in_cents += amount_cents
        else:
            self.money_out_cents -= amount_cents
        self.first_date = min(self.first_date or date_value, date_value)
        self.last_date = max(self.last_date or date_value, date_value)

    def as_dict(self) -> dict[str, Any]:
        return {
            "inserted": self.inserted,
            "skipped_duplicates": self.skipped_duplicates,
            "errors": self.errors,
            "reconcile_status": self.reconcile_status,
            "reconciled": self.reconciled,
            "tieout_method": self.tieout_method,
            "tieout": self.tieout,
            "opening_balance_cents": self.opening_balance_cents,
            "new_balance_cents": self.new_balance_cents,
            "accounts": self.accounts,
            "preview_rows": self.preview_rows,
            "uncategorized": self.uncategorized,
            "uncategorized_ids": self.uncategorized_ids,
            "imported_at": self.imported_at,
            "rule_effects": self.rule_effects,
            "batch_ids": self.batch_ids,
        }


def _sha256(parts: list[str]) -> str:
    payload = "|".join(parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _row_value(row: dict[str, str], *keys: str) -> str:
    for key in keys:
        if key in row and row[key] is not None:
            return str(row[key]).strip()
    return ""


def _to_bool(value: str) -> int:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "y"}:
        return 1
    return 0


def _parse_amount_to_cents(value: str) -> int:
    # CSV import convention: negative values represent expenses, positive values represent income.
    cleaned = value.strip().replace("$", "").replace(",", "")
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = f"-{cleaned[1:-1]}"
    try:
        dec = Decimal(cleaned)
    except InvalidOperation as exc:
        raise ValueError(f"invalid amount '{value}'") from exc
    return dollars_to_cents(dec)


def _apply_running_balance_tieout(report: ImportReport, rows: list[dict[str, str]]) -> None:
    """Check the exported order without sorting away intra-day chain breaks.

    Dates select ascending/descending transaction order while gross/fee legs
    are kept in chronological order. If all dates coincide, the ordering with
    fewer broken transitions wins, with ascending as the stable tie-break.
    Break row indexes are zero-based positions in the original normalized rows.
    """
    tieout: dict[str, Any] = {
        "status": "no_totals",
        "method": "no_totals",
        "opening_cents": None,
        "closing_cents": None,
        "net_cents": 0,
        "expected_closing_cents": None,
        "delta_cents": None,
        "breaks": [],
    }
    report.tieout = tieout

    def parse_cents(value: str) -> int | None:
        try:
            return _parse_amount_to_cents(value)
        except (ValueError, InvalidOperation, OverflowError):
            return None

    # Adapters omit balances on wallet-neutral external funding legs.
    # Nonempty malformed balances stay in the chain and fail reconciliation.
    entries: list[tuple[int, str, int | None, int | None]] = []
    for row_index, row in enumerate(rows):
        balance_raw = _row_value(row, "Running Balance")
        if not balance_raw:
            continue
        date_raw = _row_value(row, "Date", "date")
        try:
            date_value = normalize_date(date_raw)
        except ValueError:
            date_value = date_raw
        entries.append((
            row_index, date_value,
            parse_cents(_row_value(row, "Amount", "amount")),
            parse_cents(balance_raw),
        ))
    if not entries:
        return

    def break_count(ordered: list[tuple[int, str, int | None, int | None]]) -> int:
        return sum(
            previous[3] is None or current[2] is None or current[3] is None
            or previous[3] + current[2] != current[3]
            for previous, current in zip(ordered, ordered[1:])
        )

    def is_gross_fee_pair(
        gross: tuple[int, str, int | None, int | None],
        fee: tuple[int, str, int | None, int | None],
    ) -> bool:
        gross_row = rows[gross[0]]
        fee_row = rows[fee[0]]
        gross_id = _row_value(gross_row, "Transaction ID", "transaction_id", "id")
        fee_id = _row_value(fee_row, "Transaction ID", "transaction_id", "id")
        if gross_id or fee_id:
            return bool(gross_id and fee_id == f"{gross_id}:fee")
        # PayPal can omit transaction IDs. Match its emitted fee description
        # and balance transition rather than joining unrelated adjacent rows.
        return (
            _row_value(gross_row, "Source") == "PayPal"
            and _row_value(fee_row, "Source") == "PayPal"
            and _row_value(fee_row, "Description", "description")
            == f"PayPal Fee - {_row_value(gross_row, 'Description', 'description')}"
            and gross[3] is not None and fee[2] is not None and fee[3] is not None
            and gross[3] + fee[2] == fee[3]
        )

    # Normalizers may emit either gross/fee or fee/gross for newest-first
    # exports. Canonicalize each pair before choosing transaction direction.
    groups: list[list[tuple[int, str, int | None, int | None]]] = []
    index = 0
    while index < len(entries):
        current = entries[index]
        group = [current]
        if index + 1 < len(entries):
            following = entries[index + 1]
            if following[0] == current[0] + 1 and following[1] == current[1]:
                if is_gross_fee_pair(current, following):
                    group.append(following)
                    index += 1
                elif is_gross_fee_pair(following, current):
                    group = [following, current]
                    index += 1
        groups.append(group)
        index += 1
    entries = [entry for group in groups for entry in group]
    descending = False
    for previous, current in zip(entries, entries[1:]):
        if previous[1] and current[1] and previous[1] != current[1]:
            descending = previous[1] > current[1]
            break
    else:
        reversed_entries = [entry for group in reversed(groups) for entry in group]
        if break_count(reversed_entries) < break_count(entries):
            entries = reversed_entries
    if descending:
        entries = [entry for group in reversed(groups) for entry in group]

    first_amount, first_balance = entries[0][2:]
    opening = first_balance - first_amount if first_balance is not None and first_amount is not None else None
    closing = entries[-1][3]
    closing_date = entries[-1][1]
    net = sum(entry[2] for entry in entries) if all(entry[2] is not None for entry in entries) else None
    expected_closing = opening + net if opening is not None and net is not None else None
    delta = closing - expected_closing if closing is not None and expected_closing is not None else None
    breaks = []
    for index, (row_index, date_value, amount, balance) in enumerate(entries):
        previous_balance = entries[index - 1][3] if index else opening
        expected = previous_balance + amount if previous_balance is not None and amount is not None else None
        if expected is None or balance is None or balance != expected:
            breaks.append({
                "row_index": row_index,
                "date": date_value,
                "expected_balance_cents": expected,
                "actual_balance_cents": balance,
                "delta_cents": balance - expected if balance is not None and expected is not None else None,
            })

    report.reconcile_status = "matched" if delta == 0 and not breaks else "mismatch"
    report.reconciled = report.reconcile_status == "matched"
    report.tieout_method = "csv_running_balance"
    report.opening_balance_cents = opening
    report.new_balance_cents = closing
    report.new_balance_date = closing_date
    tieout.update(
        status=report.reconcile_status,
        method=report.tieout_method,
        opening_cents=opening,
        closing_cents=closing,
        net_cents=net,
        expected_closing_cents=expected_closing,
        delta_cents=delta,
        breaks=breaks,
    )


def _insert_csv_import_batch(
    conn: sqlite3.Connection,
    *,
    file_path: Path,
    file_hash: str,
    source_name: str,
    report: ImportReport,
    account_id: str | None,
) -> str:
    batch_columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(import_batches)").fetchall()}
    values: dict[str, Any] = {
        "id": uuid.uuid4().hex,
        "source_type": "csv",
        "file_path": str(file_path),
        "file_hash_sha256": file_hash,
        "bank_parser": source_name,
        "extracted_count": report.inserted + report.skipped_duplicates + report.errors,
        "imported_count": report.inserted,
        "skipped_count": report.skipped_duplicates,
        "reconcile_status": report.reconcile_status,
        "statement_total_cents": None,
        "extracted_total_cents": None,
        "account_id": account_id,
        "opening_balance_cents": report.opening_balance_cents,
        "new_balance_cents": report.new_balance_cents,
        "tieout_method": report.tieout_method,
        "tieout_json": json.dumps(report.tieout, sort_keys=True) if report.tieout is not None else None,
    }
    values = {name: value for name, value in values.items() if name in batch_columns}
    conn.execute(
        f"INSERT INTO import_batches ({', '.join(values)}) VALUES ({', '.join('?' for _ in values)})",
        tuple(values.values()),
    )
    return str(values["id"])


def _record_csv_import(
    conn: sqlite3.Connection,
    report: ImportReport,
    rules: RulesOnImport,
    *,
    backup_path: str,
    import_batch_id: str | None,
    file_path: Path | None,
    source_name: str,
) -> None:
    """A committed CSV import's last writes, inside its transaction: the user's active rules applied to the rows it
    saved (`rulings.RulesOnImport`), then its ledger batch: the rows in their final state, the import batch and what
    the rules did, so undoing the batch removes them together."""
    changes = rules.apply()
    report.rule_effects, report.rules_signature = rules.effects(), rules.signature()
    rules.mark(report.preview_rows)
    inserted = [("import_batches", import_batch_id)] if import_batch_id else []
    inserted += [("transactions", txn_id) for txn_id in report.inserted_ids]
    report.batch_ids = record_inserts(
        conn,
        op="import.csv",
        reason=f"Import {file_path.name if file_path is not None else source_name}",
        selector={
            "source": source_name,
            **({"file": file_path.name} if file_path is not None else {}),
            **({"import_batch_id": import_batch_id} if import_batch_id else {}),
        },
        inserted=inserted,
        changes=changes,
        backup_path=backup_path,
        actor="user",
    )


_ALLOWED_ACCOUNT_TYPES = {"checking", "savings", "credit_card", "investment", "loan"}
_INSTITUTION_EQUIVALENTS: dict[str, list[str]] = {
    "Bank of America": ["Merrill"],
    "Merrill": ["Bank of America"],
}


_BANK_ACCOUNT_TYPES = frozenset({"checking", "savings"})


def _normalize_account_type(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if normalized in _ALLOWED_ACCOUNT_TYPES:
        return normalized
    return None


def _scrub_card_ending(card_ending: str | None) -> str | None:
    value = str(card_ending or "").strip()
    if value and re.fullmatch(r"\d{4}", value):
        return value
    return None


def _source_feed_identity(cli_source: str, row: dict[str, str]) -> str:
    row_source = _row_value(row, "Source", "source")
    return canonicalize_institution_name(row_source or cli_source)


def _record_institution(institution_name: str) -> None:
    """Add a new account's institution to this ledger's registry, as the teach flow's register step does.

    The registry canonicalises spellings, it does not decide which banks an account may be at. A name it
    already knows (built in, taught or recorded earlier) is left alone; any other name is recorded under
    the label the file states, so a later file spelling it with other case, spacing or punctuation (the
    same ``normalize_key``) maps to this label and therefore to the same account (account identity is
    institution + ending, ``_canonical_account``). The parser's ``AI:<model>`` placeholder names no
    institution and is not recorded.
    """
    if not institution_name or institution_name == "AI" or institution_name.startswith("AI:"):
        logger.warning("No real institution name derived - account may need manual review source=%s", institution_name)
        return
    if not is_known(institution_name):
        register_user_institution(institution_name)


def _account_id_for_source(cli_source: str, card_ending: str, account_type: str | None = None) -> str:
    canonical_source = canonicalize_institution_name(cli_source)
    digest = _sha256(["account", canonical_source, card_ending or "none", *([account_type] if account_type else [])])
    return digest[:24]


def _import_account_ids(institution_name: str, card_ending: str, account_type: str | None) -> set[str]:
    """The ids an import gives an account of this institution, ending and type (see ``_hash_account``)."""
    ids = {_account_id_for_source(institution_name, card_ending)}
    if account_type:
        ids.add(_account_id_for_source(institution_name, card_ending, account_type))
    return ids


def _hash_account(
    conn: sqlite3.Connection,
    cli_source: str,
    card_ending: str,
    account_type: str | None,
) -> tuple[str, sqlite3.Row | None, str | None]:
    """The id an import keys a file's rows by, the account row at that id, and the type the file is.

    The id is the institution + ending hash. A file whose layout declares another type than the account
    holding that id (its own row, or the account an alias already moved it into) is a different account: a
    Chase checking export and a Chase card export that name no ending hash alike, and the checking rows must
    never land in the card. Such a file's id also carries its type. The type is the file's, else the row's.
    Whether a bank statement is checking or savings is read from its text; when the user has set the holding
    account's type (``account set-type``) to checking or savings, that type is the file's.
    """
    declared_type = _normalize_account_type(account_type)
    account_id = _account_id_for_source(cli_source, card_ending)

    def held_by(candidate_id: str) -> tuple[sqlite3.Row | None, str | None, str | None]:
        row = conn.execute(
            "SELECT id, account_type, account_type_override FROM accounts WHERE id = ?", (candidate_id,)
        ).fetchone()
        holder = row or conn.execute(
            """
            SELECT a.account_type, a.account_type_override
              FROM account_aliases aa JOIN accounts a ON a.id = aa.canonical_id
             WHERE aa.hash_account_id = ?
            """,
            (candidate_id,),
        ).fetchone()
        if holder is None:
            return row, None, None
        return (
            row,
            _normalize_account_type(str(holder["account_type"] or "")),
            _normalize_account_type(holder["account_type_override"]),
        )

    existing, holder_type, user_type = held_by(account_id)
    if declared_type in _BANK_ACCOUNT_TYPES and user_type in _BANK_ACCOUNT_TYPES:
        declared_type = user_type
    if declared_type and holder_type and holder_type != declared_type:
        account_id = _account_id_for_source(cli_source, card_ending, declared_type)
        existing, holder_type, _ = held_by(account_id)
    existing_type = _normalize_account_type(str(existing["account_type"] or "")) if existing else None
    return account_id, existing, declared_type or existing_type


def _clean_account_name(institution_name: str, card_ending: str) -> str:
    scrubbed = _scrub_card_ending(card_ending)
    if scrubbed:
        return f"{institution_name} {scrubbed}"
    return institution_name


def _account_type_unknown(institution_name: str, card_ending: str | None) -> ValidationError:
    identity = f"{canonicalize_institution_name(institution_name)} {card_ending or ''}".strip()
    return ValidationError(
        f"The {identity} file does not say whether the account is a bank account or a credit card; "
        "choose the account type.",
        error_code="account_type_unknown",
        next_steps=[
            "Ask the user whether this is a checking, savings or credit card account, then re-run the same "
            "import with account_type set to checking, savings or credit_card (CLI: --account-type; "
            "a CSV may instead carry an Account Type column), or with account_id set to an existing account"
        ],
        context={
            "institution": canonicalize_institution_name(institution_name),
            "card_ending": card_ending or None,
            "choices": ["checking", "savings", "credit_card"],
        },
    )


def _new_account_type(institution_name: str, card_ending: str | None, declared_type: str | None) -> str:
    """The type an import-created account row is given.

    The statement's own type (the extractor's, or what the document's balance roll
    shows; see ``statement_totals.tieout``) decides. An ending is not evidence of a
    card: without a type the import asks rather than guessing a liability. A file
    that belongs to an existing account goes to that account and creates no row.
    """
    if declared_type:
        return declared_type
    raise _account_type_unknown(institution_name, card_ending)


def describe_import_account(conn: sqlite3.Connection, account_id: str) -> dict[str, Any]:
    """The destination-account summary an import report carries.

    ``closed``: the account is deactivated (closed or unlinked); an import adds to its history.
    """
    row = conn.execute(
        "SELECT id, account_name, account_type, card_ending, institution_name, is_active FROM accounts WHERE id = ?",
        (account_id,),
    ).fetchone()
    if row is None:
        return {"account_id": account_id, "account_name": None, "account_type": None,
                "card_ending": None, "institution": None, "is_new": True, "closed": False}
    return {
        "account_id": str(row["id"]),
        "account_name": row["account_name"],
        "account_type": row["account_type"],
        "card_ending": row["card_ending"],
        "institution": row["institution_name"],
        "is_new": False,
        "closed": not row["is_active"],
    }


# Joiners inside a word: "Co-operative" is "Cooperative", "Mary's" is "Marys".
_WORD_JOINER_RE = re.compile(r"(?<=[a-z0-9])[-\u2010\u2011\u2012\u2013'\u2019](?=[a-z0-9])")


def _institution_compare_key(name: str) -> str:
    """The key two institution names are the same bank by: the registry's label, then folded.

    Folded: case, accents ("Crédit" is "Credit"), spacing, punctuation, and hyphens and apostrophes
    inside a word (joined, so "Co-operative" is "Cooperative"). Not folded: words ("&" is not "and",
    "St" is not "Saint", "CU" is not "Credit Union") and word order, which can name another bank.
    """
    label = unicodedata.normalize("NFKD", canonicalize_institution_name(name)).encode("ascii", "ignore").decode()
    return normalize_institution_key(_WORD_JOINER_RE.sub("", label.lower()))


def _canonical_account(
    conn: sqlite3.Connection,
    institution_name: str,
    card_ending: str | None,
    declared_type: str | None,
    *,
    hash_account_id: str,
) -> str | None:
    """Return the existing account an import's hash account belongs to, if any.

    Identity is institution + card ending, whatever created the account (Plaid
    link, manual entry, an earlier import). Institutions compare by the registry's
    label with case, spacing and punctuation folded, so a statement spelling the
    bank differently from the account's own name still finds it. A declared type (from the file or the
    import's own account row) rules out accounts of another type, so a checking
    and a card account sharing four digits at one bank stay apart. Without an
    ending the file names no account, so the identity is a provider-linked account of the
    file's type, or the account an earlier ending-less import of this bank created (a manual
    account is never guessed from type alone; see ingest's filename-hint rule).
    Equivalent institutions (Bank of America/Merrill) are consulted only for an
    ending the institution itself does not match: without an ending, another
    bank's account of the same type is not this one. Candidates exclude the hash account itself
    and accounts already aliased into another. Active accounts are the candidates; a deactivated
    (closed or unlinked) account is one only when no active account matches and the import has no
    account of its own, so an old statement of a closed account goes to that account's history
    instead of opening a twin. An alias already recorded for the hash account settles the choice
    while its target still matches. Two or more candidates otherwise raise ``ValidationError``
    naming them; the import is re-run with an explicit ``account_id``.
    """
    recorded_row = conn.execute(
        "SELECT canonical_id FROM account_aliases WHERE hash_account_id = ?",
        (hash_account_id,),
    ).fetchone()
    recorded = str(recorded_row["canonical_id"]) if recorded_row else None
    has_own_account = conn.execute("SELECT 1 FROM accounts WHERE id = ?", (hash_account_id,)).fetchone() is not None
    rows = conn.execute(
        """
        SELECT id, institution_name, account_name, card_ending, account_type, plaid_account_id, is_active
          FROM accounts
         WHERE id != ?
           AND id NOT IN (SELECT hash_account_id FROM account_aliases)
         ORDER BY id
        """,
        (hash_account_id,),
    ).fetchall()
    wanted_type = declared_type

    def same_account(row: sqlite3.Row, institutions: set[str]) -> bool:
        if _institution_compare_key(str(row["institution_name"] or "")) not in institutions:
            return False
        if card_ending:
            if str(row["card_ending"] or "") != card_ending:
                return False
        elif row["plaid_account_id"] is None and (
            row["card_ending"]
            or str(row["id"]) not in _import_account_ids(
                str(row["institution_name"] or ""), "", _normalize_account_type(str(row["account_type"] or ""))
            )
        ):
            # Without an ending, the account is a provider-linked one, or the one an earlier
            # ending-less import of this bank created (under its own spelling of the name).
            return False
        return wanted_type is None or str(row["account_type"] or "") == wanted_type

    canonical_institution = canonicalize_institution_name(institution_name)

    def matching(candidates: list[sqlite3.Row]) -> list[sqlite3.Row]:
        found = [row for row in candidates if same_account(row, {_institution_compare_key(institution_name)})]
        if not found and card_ending:
            equivalents = {_institution_compare_key(name) for name in _INSTITUTION_EQUIVALENTS.get(canonical_institution, [])}
            found = [row for row in candidates if same_account(row, equivalents)]
        return found

    matches = matching([row for row in rows if row["is_active"]])
    if not matches and not has_own_account:
        matches = matching([row for row in rows if not row["is_active"]])
    match_ids = [str(row["id"]) for row in matches]
    if recorded in match_ids:
        return recorded
    if len(matches) > 1:
        identity = f"{canonical_institution} {card_ending or ''}".strip()
        raise ValidationError(
            f"More than one account matches {identity}; choose the account to import into.",
            error_code="ambiguous_account",
            next_steps=[f"Re-run the import with account_id set to one of: {', '.join(match_ids)}"],
            context={
                "institution": canonical_institution,
                "card_ending": card_ending or None,
                "candidates": [
                    {
                        "account_id": str(row["id"]),
                        "account_name": row["account_name"],
                        "account_type": row["account_type"],
                        "card_ending": row["card_ending"],
                    }
                    for row in matches
                ],
            },
        )
    return match_ids[0] if match_ids else recorded


def _upsert_account_alias(conn: sqlite3.Connection, *, hash_account_id: str, canonical_id: str) -> None:
    existing = conn.execute(
        "SELECT canonical_id FROM account_aliases WHERE hash_account_id = ?",
        (hash_account_id,),
    ).fetchone()
    if existing and str(existing["canonical_id"]) == canonical_id:
        return

    conn.execute(
        """
        INSERT INTO account_aliases (hash_account_id, canonical_id)
        VALUES (?, ?)
        ON CONFLICT(hash_account_id) DO UPDATE SET
            canonical_id = excluded.canonical_id,
            created_at = datetime('now')
        """,
        (hash_account_id, canonical_id),
    )
    conn.execute(
        "UPDATE account_aliases SET canonical_id = ? WHERE canonical_id = ?",
        (canonical_id, hash_account_id),
    )
    conn.execute(
        "UPDATE transactions SET account_id = ?, updated_at = datetime('now') WHERE account_id = ?",
        (canonical_id, hash_account_id),
    )
    conn.execute(
        "UPDATE subscriptions SET account_id = ? WHERE account_id = ?",
        (canonical_id, hash_account_id),
    )
    conn.execute(
        """
        DELETE FROM subscriptions
         WHERE account_id = ?
           AND rowid IN (
               SELECT rowid
                 FROM (
                     SELECT rowid,
                            ROW_NUMBER() OVER (
                                PARTITION BY vendor_name, frequency, account_id
                                ORDER BY is_auto_detected ASC, rowid ASC
                            ) AS rn
                       FROM subscriptions
                      WHERE account_id = ?
                 ) ranked
                WHERE rn > 1
           )
        """,
        (canonical_id, canonical_id),
    )


def upsert_account_alias(conn: sqlite3.Connection, *, hash_account_id: str, canonical_id: str) -> None:
    _upsert_account_alias(
        conn,
        hash_account_id=hash_account_id,
        canonical_id=canonical_id,
    )


def _check_equivalence_gap(
    conn: sqlite3.Connection,
    canonical_source: str,
    card_ending: str,
    account_id: str,
) -> None:
    equivalent_names = _INSTITUTION_EQUIVALENTS.get(canonical_source, [])
    normalized_card_ending = _scrub_card_ending(card_ending)
    if not equivalent_names or not normalized_card_ending:
        return

    placeholders = ", ".join("?" for _ in equivalent_names)
    rows = conn.execute(
        f"""
        SELECT a.id, a.institution_name
          FROM accounts a
         WHERE a.plaid_account_id IS NOT NULL
           AND a.institution_name IN ({placeholders})
           AND a.card_ending = ?
           AND a.is_active = 1
           AND NOT EXISTS (
               SELECT 1
                 FROM account_aliases aa
                WHERE aa.canonical_id = a.id
                  AND aa.hash_account_id = ?
           )
        """,
        (*equivalent_names, normalized_card_ending, account_id),
    ).fetchall()
    if not rows:
        return

    logger.warning(
        "INSTITUTION_EQUIV_GAP: new '%s' (card_ending=%s) has equivalent '%s' with Plaid account but no alias - possible missing account_aliases entry",
        canonical_source,
        normalized_card_ending,
        str(rows[0]["institution_name"] or equivalent_names[0]),
    )


def _resolve_statement_account(
    conn: sqlite3.Connection,
    cli_source: str,
    card_ending: str,
    *,
    account_type: str | None = None,
) -> dict[str, Any]:
    """Read-only twin of ``_get_or_create_account``: where an import would land, as a report summary."""
    account_id, existing, declared_type = _hash_account(conn, cli_source, card_ending, account_type)
    canonical_id = _canonical_account(
        conn,
        cli_source,
        _scrub_card_ending(card_ending),
        declared_type,
        hash_account_id=account_id,
    )
    if canonical_id or existing:
        return describe_import_account(conn, canonical_id or account_id)
    canonical_source = canonicalize_institution_name(cli_source)
    return {
        "account_id": account_id,
        "account_name": _clean_account_name(canonical_source, card_ending),
        "account_type": _new_account_type(cli_source, _scrub_card_ending(card_ending), declared_type),
        "card_ending": _scrub_card_ending(card_ending),
        "institution": canonical_source,
        "is_new": True,
        "closed": False,
    }


def _resolve_statement_account_id_readonly(
    conn: sqlite3.Connection,
    cli_source: str,
    card_ending: str,
    *,
    account_type: str | None = None,
) -> str:
    return str(_resolve_statement_account(conn, cli_source, card_ending, account_type=account_type)["account_id"])


def _get_or_create_account(
    conn: sqlite3.Connection,
    cli_source: str,
    card_ending: str,
    *,
    cli_source_type: str = "csv_import",
    account_type: str | None = None,
) -> tuple[str, str]:
    canonical_source = canonicalize_institution_name(cli_source)
    account_id, existing, declared_type = _hash_account(conn, cli_source, card_ending, account_type)
    canonical_id = _canonical_account(
        conn,
        canonical_source,
        _scrub_card_ending(card_ending),
        declared_type,
        hash_account_id=account_id,
    )

    if canonical_id:
        if existing:
            # An earlier import created this hash account before the existing account was found. The
            # alias moves that account's rows into the existing one and records the identity decision,
            # which settles the choice for later files (see ``_canonical_account``); readers exclude it.
            _upsert_account_alias(conn, hash_account_id=account_id, canonical_id=canonical_id)
            logger.info("Linked account alias hash_account_id=%s canonical_id=%s", account_id, canonical_id)
        # The hash id still keys the rows' dedupe fingerprints; no account row is made for it.
        return canonical_id, account_id
    if not existing:
        effective_type = _new_account_type(canonical_source, _scrub_card_ending(card_ending), declared_type)
        account_name = _clean_account_name(canonical_source, card_ending)
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, source)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                account_id,
                canonical_source,
                account_name,
                effective_type,
                _scrub_card_ending(card_ending),
                cli_source_type,
            ),
        )
        logger.info(
            "Created account id=%s source=%s type=%s card_ending=%s",
            account_id,
            canonical_source,
            effective_type,
            card_ending or "",
        )
        _record_institution(canonical_source)
        _check_equivalence_gap(conn, canonical_source, card_ending, account_id)
    return account_id, account_id


def backfill_account_aliases(conn: sqlite3.Connection, *, dry_run: bool = False) -> dict[str, Any]:
    """Alias each import-created account into the existing account it duplicates.

    Import-created accounts are those whose id is the import hash of their own
    institution and ending; manual and provider-linked accounts are never
    aliased away. Identity and ambiguity are `_canonical_account`'s: an
    ambiguous account is listed for the user to resolve, not picked.
    """
    rows = [
        row
        for row in conn.execute(
            "SELECT id, institution_name, card_ending, account_type FROM accounts ORDER BY id"
        ).fetchall()
        if str(row["id"])
        in _import_account_ids(
            str(row["institution_name"] or ""),
            str(row["card_ending"] or ""),
            _normalize_account_type(str(row["account_type"] or "")),
        )
    ]

    report: dict[str, Any] = {
        "scanned": len(rows),
        "aliased": 0,
        "unchanged": 0,
        "ambiguous": [],
    }

    for row in rows:
        hash_account_id = str(row["id"])
        recorded = conn.execute(
            "SELECT canonical_id FROM account_aliases WHERE hash_account_id = ?",
            (hash_account_id,),
        ).fetchone()
        try:
            canonical_id = _canonical_account(
                conn,
                str(row["institution_name"] or ""),
                _scrub_card_ending(str(row["card_ending"] or "")),
                _normalize_account_type(str(row["account_type"] or "")),
                hash_account_id=hash_account_id,
            )
        except ValidationError as exc:
            report["ambiguous"].append({"account_id": hash_account_id, **exc.context})
            continue

        if canonical_id is None or (recorded and str(recorded["canonical_id"]) == canonical_id):
            report["unchanged"] += 1
            continue
        report["aliased"] += 1
        if not dry_run:
            _upsert_account_alias(conn, hash_account_id=hash_account_id, canonical_id=canonical_id)

    return report

def _get_or_create_category(
    conn: sqlite3.Connection,
    category_name: str,
    rules: UserRules | None = None,
    rules_path: Path | None = None,
) -> str | None:
    effective_rules = rules
    if effective_rules is None:
        try:
            effective_rules = load_rules(path=rules_path)
        except ValueError:
            effective_rules = _empty_rules()

    resolved = resolve_category_alias(category_name, effective_rules)
    if resolved is None:
        return None

    row = conn.execute(
        "SELECT id FROM categories WHERE lower(name) = lower(?)",
        (resolved,),
    ).fetchone()
    if row:
        return row["id"]

    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)",
        (category_id, resolved),
    )
    return category_id


def _existing_csv_signatures(conn: sqlite3.Connection, account_id: str) -> dict[tuple[str, int, str], int]:
    """Count an account's active CSV transactions without a Stripe ID by content signature.

    Read once per account per batch (a per-row query rescanned the account for every
    row). Dates and descriptions are normalized in Python because legacy rows may use
    non-ISO formats.

    Split children are excluded because they intentionally duplicate the parent
    row's metadata and are not same-source reimport duplicates. Stripe rows use
    their transaction IDs instead of this lossy content signature.
    """
    counts: dict[tuple[str, int, str], int] = defaultdict(int)
    for row in conn.execute(
        """
        SELECT date, description, amount_cents
          FROM transactions
         WHERE account_id = ?
           AND source = 'csv_import'
           AND stripe_txn_id IS NULL
           AND is_active = 1
           AND parent_transaction_id IS NULL
        """,
        (account_id,),
    ):
        counts[(normalize_date(str(row["date"])), int(row["amount_cents"]), normalize_description(str(row["description"])))] += 1
    return counts


PREVIEW_ROW_LIMIT = 25


def _preview_date(value: str) -> str:
    try:
        return normalize_date(value)
    except ValueError:
        return value


def _resolve_guard_account_id(
    conn: sqlite3.Connection,
    effective_account_id: str,
    dry_run: bool,
) -> str:
    """Resolve account IDs for same-source guard DB queries."""
    if not dry_run:
        return effective_account_id
    alias_row = conn.execute(
        "SELECT canonical_id FROM account_aliases WHERE hash_account_id = ?",
        (effective_account_id,),
    ).fetchone()
    return str(alias_row["canonical_id"]) if alias_row else effective_account_id


def _import_row_iter(
    conn: sqlite3.Connection,
    row_iter: Iterable[dict[str, str]],
    source_name: str,
    dry_run: bool = False,
    rules_path: Path | None = None,
    *,
    account_id: str | None = None,
    account_type: str | None = None,
    rulings: RulesOnImport,
) -> ImportReport:
    """Read and (unless ``dry_run``) save the rows; each new row also goes to ``rulings``, the user's active rules for
    this import (a preview's report says what they will do; a commit's caller applies them, `_record_csv_import`)."""
    if account_id is not None:
        if conn.execute("SELECT 1 FROM accounts WHERE id = ?", (account_id,)).fetchone() is None:
            raise ValidationError(f"Account '{account_id}' not found")
    report = ImportReport()
    occurrences: dict[str, int] = defaultdict(int)
    legacy_occurrences: dict[str, int] = defaultdict(int)
    _raw_existing: dict[tuple[str, str, int, str], int] = {}
    signatures: dict[str, dict[tuple[str, int, str], int]] = {}
    _batch_ordinal: dict[tuple[str, str, int, str], int] = {}
    _dedupe_consumed: dict[tuple[str, str, int, str], int] = {}
    stripe_categories: dict[str, str] | None = None
    rules_broken = False
    rules: UserRules | None = None
    try:
        rules = load_rules(path=rules_path)
    except Exception as exc:
        logger.warning("rules.yaml invalid; skipping categorization pipeline during CSV import: %s", exc)
        rules_broken = True

    rows = [
        {str(k).strip(): str(v).strip() for k, v in raw_row.items() if k is not None}
        for raw_row in row_iter
    ]

    def row_account_key(row: dict[str, str]) -> tuple[str, str | None]:
        return (
            _row_value(row, "Card Ending", "card_ending", "CardEnding"),
            _normalize_account_type(_row_value(row, "Account Type", "account_type") or account_type),
        )

    # Account identity is decided once per batch, before any row is written, so
    # an ambiguous account stops the import instead of failing every row. A dry
    # run resolves the same identity without writing.
    resolved_accounts: dict[tuple[str, str | None], tuple[str, str]] = {}
    if account_id is None:
        for key in dict.fromkeys(row_account_key(row) for row in rows):
            if dry_run:
                destination = _resolve_statement_account(conn, source_name, key[0], account_type=key[1])
                resolved_accounts[key] = (str(destination["account_id"]), _hash_account(conn, source_name, key[0], key[1])[0])
            else:
                resolved_accounts[key] = _get_or_create_account(conn, source_name, key[0], account_type=key[1])
                destination = describe_import_account(conn, resolved_accounts[key][0])
            if destination not in report.accounts:
                report.accounts.append(destination)
    elif rows:
        report.accounts.append(describe_import_account(conn, account_id))

    category_names: dict[str, str] = {}

    def preview(status: str, category_id: str | None = None, txn_id: str | None = None) -> None:
        if len(report.preview_rows) >= PREVIEW_ROW_LIMIT:
            return
        category = None
        if category_id:
            if category_id not in category_names:
                name_row = conn.execute("SELECT name FROM categories WHERE id = ?", (category_id,)).fetchone()
                category_names[category_id] = str(name_row["name"]) if name_row else ""
            category = category_names[category_id] or None
        raw_amount = _row_value(row, "Amount", "amount")
        try:
            amount: float | None = float(_parse_amount_to_cents(raw_amount)) / 100
        except ValueError:
            amount = None
        report.preview_rows.append(
            {
                "date": _preview_date(_row_value(row, "Date", "date")),
                "description": _row_value(row, "Description", "description"),
                "amount": amount,
                "category": category,
                "status": status,
                # Until `RulesOnImport.mark` replaces it with what the user's rules do to this row.
                **({"_txn_id": txn_id} if txn_id else {}),
            }
        )

    for row_idx, row in enumerate(rows, start=1):
        try:
            date_value = normalize_date(_row_value(row, "Date", "date"))
            description = _row_value(row, "Description", "description")
            amount_cents = _parse_amount_to_cents(_row_value(row, "Amount", "amount"))
            card_ending = _row_value(row, "Card Ending", "card_ending", "CardEnding")
            use_type = _row_value(row, "Use Type", "use_type") or None
            category_name = _row_value(row, "Category", "category") or None
            stripe_txn_id = str(row.get("Stripe Txn ID") or "").strip() or None
            external_ref = stripe_txn_id or _row_value(row, "Transaction ID", "transaction_id", "id")
            is_payment = _to_bool(_row_value(row, "Is Payment", "is_payment"))

            if account_id is not None:
                effective_account_id = account_id
                hash_account_id = account_id
            else:
                effective_account_id, hash_account_id = resolved_accounts[row_account_key(row)]
            source_feed = _source_feed_identity(source_name, row)

            fingerprint_parts = [
                source_feed,
                hash_account_id,
                date_value,
                normalize_description(description),
                str(amount_cents),
                card_ending or "null",
                external_ref or "null",
            ]
            base_fingerprint = _sha256(fingerprint_parts)
            occurrences[base_fingerprint] += 1
            duplicate_ordinal = occurrences[base_fingerprint]
            dedupe_key = _sha256([base_fingerprint, str(duplicate_ordinal)])
            legacy_dedupe_key = dedupe_key
            if account_id is not None:
                # Preserve legacy identities only inside the routed account.
                raw_card_ending = row.get("_raw_card_ending", card_ending) or ""
                fingerprint_parts[1] = _account_id_for_source(source_name, raw_card_ending)
                fingerprint_parts[5] = raw_card_ending or "null"
                legacy_fingerprint = _sha256(fingerprint_parts)
                legacy_occurrences[legacy_fingerprint] += 1
                legacy_dedupe_key = _sha256(
                    [legacy_fingerprint, str(legacy_occurrences[legacy_fingerprint])]
                )
            if stripe_txn_id and stripe_txn_id.endswith(":fee"):
                # Sync's generated fee has no stripe_txn_id; share its stable key.
                dedupe_key = f"stripe:{stripe_txn_id}"

            existing_dk = conn.execute(
                """
                SELECT account_id, is_active, source, parent_transaction_id, stripe_txn_id
                  FROM transactions
                 WHERE dedupe_key = ?
                    OR (dedupe_key = ? AND account_id = ?)
                    OR (stripe_txn_id = ? AND ? IS NOT NULL)
                 LIMIT 1
                """,
                (dedupe_key, legacy_dedupe_key, effective_account_id, stripe_txn_id, stripe_txn_id),
            ).fetchone()
            norm_desc = normalize_description(description)
            guard_acct = effective_account_id
            content_key = (guard_acct, date_value, amount_cents, norm_desc)

            if existing_dk:
                # Identified Stripe rows never participate in the content guard.
                # Consume only the anonymous CSV rows counted by that guard.
                dk_qualifies = (
                    not stripe_txn_id
                    and existing_dk["stripe_txn_id"] is None
                    and existing_dk["account_id"] == guard_acct
                    and existing_dk["is_active"]
                    and existing_dk["source"] == "csv_import"
                    and existing_dk["parent_transaction_id"] is None
                )
                if dk_qualifies:
                    _dedupe_consumed[content_key] = _dedupe_consumed.get(content_key, 0) + 1
                report.skipped_duplicates += 1
                preview("duplicate")
                logger.debug(
                    "Skipped exact dedupe_key match source=%s row_index=%s dedupe_key=%s qualified=%s",
                    source_name,
                    row_idx,
                    dedupe_key[:16],
                    bool(dk_qualifies),
                )
                continue

            if not stripe_txn_id:
                if content_key not in _raw_existing:
                    if guard_acct not in signatures:
                        signatures[guard_acct] = _existing_csv_signatures(conn, guard_acct)
                    _raw_existing[content_key] = signatures[guard_acct].get(
                        (normalize_date(date_value), amount_cents, norm_desc), 0
                    )
                _batch_ordinal[content_key] = _batch_ordinal.get(content_key, 0) + 1
                effective_existing = max(
                    0,
                    _raw_existing[content_key] - _dedupe_consumed.get(content_key, 0),
                )
                if _batch_ordinal[content_key] <= effective_existing:
                    report.skipped_duplicates += 1
                    preview("duplicate")
                    logger.debug(
                        "Skipped same-source duplicate source=%s row_index=%s batch_ordinal=%s "
                        "effective_existing=%s (raw=%s consumed=%s)",
                        source_name,
                        row_idx,
                        _batch_ordinal[content_key],
                        effective_existing,
                        _raw_existing[content_key],
                        _dedupe_consumed.get(content_key, 0),
                    )
                    continue

            category_id = None
            source_category = category_name
            category_source = None
            category_confidence = None
            category_rule_id = None

            if stripe_txn_id:
                # Preserve Stripe's accounting contract even when CSV is ingested
                # before sync (whose unique-ID guard then skips these rows).
                from .normalizers.stripe_balance import _classify_transaction_type

                if stripe_txn_id.endswith(":fee"):
                    source_category = "fee"
                elif not source_category:
                    source_category = "payout" if is_payment else (
                        "charge" if amount_cents >= 0 else "refund"
                    )
                source_category, category_key = _classify_transaction_type(source_category)
                if category_key == "payments_transfers":
                    is_payment = 1
                elif is_payment:
                    category_key = "payments_transfers"
                if category_key in {"income_business", "cogs"}:
                    use_type = "Business"
                if category_key is not None:
                    category_source = "institution"
                    if not dry_run:
                        from ..stripe_client import _ensure_stripe_categories

                        if stripe_categories is None:
                            stripe_categories = _ensure_stripe_categories(conn)
                        category_id = stripe_categories[category_key]
            elif not rules_broken:
                # The matcher only reads rules and the ledger, so a preview shows the
                # categories the import will assign.
                try:
                    result = match_transaction(
                        conn,
                        description,
                        use_type,
                        source_category=source_category,
                        is_payment=bool(is_payment),
                        rules=rules,
                    )
                except Exception as exc:
                    logger.warning(
                        "match_transaction() failed for %s row %d: %s",
                        source_name,
                        row_idx,
                        exc,
                    )
                    rules_broken = True
                    result = None

                if result and result.category_id:
                    category_id = result.category_id
                    category_source = result.category_source
                    category_confidence = result.category_confidence
                    category_rule_id = result.category_rule_id
                if result is not None and result.category_source != "ambiguous":
                    is_payment = 1 if result.is_payment else 0

            txn_id = uuid.uuid4().hex
            params = (
                txn_id,
                effective_account_id,
                dedupe_key,
                date_value,
                description,
                amount_cents,
                category_id,
                source_category,
                category_source,
                category_confidence,
                category_rule_id,
                use_type if use_type in {"Business", "Personal"} else None,
                is_payment,
                "csv_import",
                stripe_txn_id,
            )

            entered = {
                "id": txn_id, "account_id": effective_account_id, "date": date_value, "description": description,
                "amount_cents": amount_cents, "category_id": category_id, "category_source": category_source,
                "use_type": use_type if use_type in {"Business", "Personal"} else None, "is_payment": is_payment,
                "source": "csv_import",
            }
            if dry_run:
                report.count_new(date_value, amount_cents)
                report.uncategorized += category_id is None
                preview("new", category_id, txn_id)
                rulings.add(entered)
                logger.debug(
                    "Dry-run insert row source=%s row_index=%s dedupe_key=%s",
                    source_name,
                    row_idx,
                    dedupe_key,
                )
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
                    source_category,
                    category_source,
                    category_confidence,
                    category_rule_id,
                    use_type,
                    is_payment,
                    source,
                    stripe_txn_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                params,
            )

            if cursor.rowcount == 0:
                report.skipped_duplicates += 1
                preview("duplicate")
                logger.debug(
                    "Skipped duplicate row source=%s row_index=%s dedupe_key=%s",
                    source_name,
                    row_idx,
                    dedupe_key,
                )
            else:
                report.count_new(date_value, amount_cents)
                report.uncategorized += category_id is None
                if category_id is None:
                    report.uncategorized_ids.append(txn_id)
                preview("new", category_id, txn_id)
                report.inserted_ids.append(txn_id)
                rulings.add(entered)
                logger.debug(
                    "Inserted transaction source=%s row_index=%s txn_id=%s dedupe_key=%s",
                    source_name,
                    row_idx,
                    txn_id,
                    dedupe_key,
                )
        except Exception as exc:
            report.errors += 1
            preview("error")
            logger.warning(
                "Failed to import row source=%s row_index=%s error=%s",
                source_name,
                row_idx,
                exc,
            )

    if dry_run:
        report.rule_effects, report.rules_signature = rulings.effects(), rulings.signature()
        rulings.mark(report.preview_rows)
    return report


def import_csv(
    conn: sqlite3.Connection,
    file_path: str | Path,
    source_name: str,
    dry_run: bool = False,
    rules_path: Path | None = None,
    account_type: str | None = None,
) -> ImportReport:
    file_path = Path(file_path)

    if not file_path.exists():
        raise FileNotFoundError(f"CSV not found: {file_path}")

    # A bank's own export (a Chase card CSV) is read by that bank's format, which says what its rows are (account
    # type, card ending, payments) exactly as `ingest csv` and the web import read it. Any other file holds rows
    # already in the import's columns (Date, Description, Amount, Account Type, ...).
    bank_format = detect_csv_institution(file_path, source_name)
    if bank_format is not None:
        normalized = normalize_csv(file_path, bank_format)
        return import_normalized_rows(
            conn,
            normalized.rows,
            normalized.source_name,
            dry_run=dry_run,
            file_path=file_path,
            rules_path=rules_path,
        )

    file_hash = _sha256_file(file_path)
    existing_batch = None
    backup_path = None if dry_run else resolve_backup(conn)
    if not dry_run:
        existing_batch = conn.execute(
            "SELECT id FROM import_batches WHERE file_hash_sha256 = ?",
            (file_hash,),
        ).fetchone()

    rulings = RulesOnImport(conn)
    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        report = _import_row_iter(
            conn,
            reader,
            source_name=source_name,
            dry_run=dry_run,
            rules_path=rules_path,
            account_type=account_type,
            rulings=rulings,
        )

    if not dry_run:
        import_batch_id = None
        if not existing_batch:
            import_batch_id = uuid.uuid4().hex
            conn.execute(
                """
                INSERT INTO import_batches (
                    id,
                    source_type,
                    file_path,
                    file_hash_sha256,
                    bank_parser,
                    extracted_count,
                    imported_count,
                    skipped_count,
                    reconcile_status,
                    statement_total_cents,
                    extracted_total_cents
                ) VALUES (?, 'csv', ?, ?, ?, ?, ?, ?, 'no_totals', NULL, NULL)
                """,
                (
                    import_batch_id,
                    str(file_path),
                    file_hash,
                    source_name,
                    report.inserted + report.skipped_duplicates + report.errors,
                    report.inserted,
                    report.skipped_duplicates,
                ),
            )
        _record_csv_import(
            conn, report, rulings, backup_path=str(backup_path), import_batch_id=import_batch_id,
            file_path=file_path, source_name=source_name,
        )
        conn.commit()

    return report


def import_normalized_rows(
    conn: sqlite3.Connection,
    rows: list[dict[str, str]],
    source_name: str,
    dry_run: bool = False,
    *,
    file_path: str | Path | None = None,
    account_id: str | None = None,
    auto_commit: bool = True,
    rules_path: Path | None = None,
) -> ImportReport:
    normalized_file_path: Path | None = None
    file_hash: str | None = None
    existing_batch = None

    if file_path is not None:
        normalized_file_path = Path(file_path)
        if not normalized_file_path.exists():
            raise FileNotFoundError(f"CSV not found: {normalized_file_path}")
        file_hash = _sha256_file(normalized_file_path)
        if not dry_run:
            existing_batch = conn.execute(
                "SELECT id, created_at FROM import_batches WHERE file_hash_sha256 = ? ORDER BY created_at LIMIT 1",
                (file_hash,),
            ).fetchone()
            if existing_batch:
                logger.info(
                    "CSV file already imported file=%s source=%s file_hash=%s",
                    normalized_file_path,
                    source_name,
                    file_hash,
                )

    backup_path = None if dry_run else resolve_backup(conn)
    rulings = RulesOnImport(conn)
    report = _import_row_iter(
        conn,
        rows,
        source_name=source_name,
        dry_run=dry_run,
        rules_path=rules_path,
        account_id=account_id,
        rulings=rulings,
    )
    _apply_running_balance_tieout(report, rows)
    if existing_batch:
        report.imported_at = str(existing_batch["created_at"])

    if not dry_run:
        # The account every row went to (given, or resolved once for the batch); a file spanning
        # several accounts has none, and its running balance is no one account's.
        destination_id = account_id if account_id is not None else (
            str(report.accounts[0]["account_id"]) if len(report.accounts) == 1 else None
        )
        if destination_id is not None and report.new_balance_cents is not None and report.new_balance_date:
            record_statement_balance(conn, destination_id, report.new_balance_cents, report.new_balance_date)
        import_batch_id = None
        if normalized_file_path is not None and file_hash and not existing_batch:
            import_batch_id = _insert_csv_import_batch(
                conn,
                file_path=normalized_file_path,
                file_hash=file_hash,
                source_name=source_name,
                report=report,
                account_id=destination_id,
            )
        _record_csv_import(
            conn, report, rulings, backup_path=str(backup_path), import_batch_id=import_batch_id,
            file_path=normalized_file_path, source_name=source_name,
        )
        if auto_commit:
            conn.commit()

    logger.info(
        "CSV normalized import complete source=%s inserted=%s skipped_duplicates=%s errors=%s dry_run=%s",
        source_name,
        report.inserted,
        report.skipped_duplicates,
        report.errors,
        dry_run,
    )

    return report


def import_income_csv(
    conn: sqlite3.Connection,
    file_path: str | Path,
    source_name: str,
    rules: UserRules | None = None,
    dry_run: bool = False,
    rules_path: Path | None = None,
) -> ImportReport:
    report = ImportReport()
    file_path = Path(file_path)

    if not file_path.exists():
        raise FileNotFoundError(f"Income CSV not found: {file_path}")

    if rules is None:
        rules = load_rules(path=rules_path)

    source_cfg = rules.income_sources.get(source_name)
    if not source_cfg:
        raise ValueError(f"income source '{source_name}' not configured in rules.yaml")

    columns = source_cfg.get("csv_columns") or {}
    if not isinstance(columns, dict):
        raise ValueError(f"income_sources.{source_name}.csv_columns must be a mapping")

    date_col = str(columns.get("date") or "").strip()
    amount_col = str(columns.get("amount") or "").strip()
    description_col_raw = columns.get("description")
    description_col = str(description_col_raw).strip() if description_col_raw else ""

    if not date_col or not amount_col:
        raise ValueError(f"income_sources.{source_name}.csv_columns must define date and amount")

    platform = str(source_cfg.get("platform") or source_name).strip() or source_name
    default_description = str(source_cfg.get("default_description") or platform).strip() or platform
    configured_use_type = str(source_cfg.get("use_type") or "").strip()
    use_type = configured_use_type if configured_use_type in {"Business", "Personal"} else None
    category_name = str(source_cfg.get("category") or "").strip()

    file_hash = _sha256_file(file_path)
    backup_path = None if dry_run else resolve_backup(conn)
    rulings = RulesOnImport(conn)
    if not dry_run:
        existing_batch = conn.execute(
            "SELECT id FROM import_batches WHERE file_hash_sha256 = ?",
            (file_hash,),
        ).fetchone()
        if existing_batch:
            report.skipped_duplicates = 1
            return report

    category_id = None
    if category_name:
        if dry_run:
            existing_category = conn.execute(
                "SELECT id FROM categories WHERE name = ?",
                (category_name,),
            ).fetchone()
            category_id = existing_category["id"] if existing_category else "dryrun_category"
        else:
            category_id = _get_or_create_category(conn, category_name, rules_path=rules_path)

    effective_account_id = _account_id_for_source(platform, "")
    if not dry_run:
        # An income platform's account is its payout balance, an asset.
        effective_account_id, _ = _get_or_create_account(conn, platform, "", account_type="checking")

    occurrences: dict[str, int] = defaultdict(int)
    inc_raw_existing: dict[tuple[str, str, int, str], int] = {}
    inc_signatures: dict[str, dict[tuple[str, int, str], int]] = {}
    inc_batch_ordinal: dict[tuple[str, str, int, str], int] = {}
    inc_dedupe_consumed: dict[tuple[str, str, int, str], int] = {}

    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)

        for row_idx, raw_row in enumerate(reader, start=1):
            row = {str(k).strip(): str(v).strip() for k, v in raw_row.items() if k is not None}
            try:
                date_value = normalize_date(_row_value(row, date_col, date_col.lower()))
                raw_amount = _row_value(row, amount_col, amount_col.lower())
                description = _row_value(row, description_col, description_col.lower()) if description_col else ""
                if not description:
                    description = default_description

                amount_cents = abs(_parse_amount_to_cents(raw_amount))

                base_fingerprint = _sha256(
                    [
                        "income_csv",
                        source_name,
                        date_value,
                        normalize_description(description),
                        str(amount_cents),
                    ]
                )
                occurrences[base_fingerprint] += 1
                dedupe_key = _sha256([base_fingerprint, str(occurrences[base_fingerprint])])

                inc_existing_dk = conn.execute(
                    "SELECT 1 FROM transactions WHERE dedupe_key = ?",
                    (dedupe_key,),
                ).fetchone()
                inc_norm_desc = normalize_description(description)
                inc_guard_acct = _resolve_guard_account_id(conn, effective_account_id, dry_run)
                inc_content_key = (inc_guard_acct, date_value, amount_cents, inc_norm_desc)

                if inc_existing_dk:
                    inc_dk_row = conn.execute(
                        """
                        SELECT 1
                          FROM transactions
                         WHERE dedupe_key = ?
                           AND is_active = 1
                           AND source = 'csv_import'
                           AND parent_transaction_id IS NULL
                        """,
                        (dedupe_key,),
                    ).fetchone()
                    if inc_dk_row:
                        inc_dedupe_consumed[inc_content_key] = inc_dedupe_consumed.get(inc_content_key, 0) + 1
                    report.skipped_duplicates += 1
                    logger.debug(
                        "Skipped exact income dedupe_key match source=%s row_index=%s dedupe_key=%s qualified=%s",
                        source_name,
                        row_idx,
                        dedupe_key[:16],
                        bool(inc_dk_row),
                    )
                    continue

                if inc_content_key not in inc_raw_existing:
                    if inc_guard_acct not in inc_signatures:
                        inc_signatures[inc_guard_acct] = _existing_csv_signatures(conn, inc_guard_acct)
                    inc_raw_existing[inc_content_key] = inc_signatures[inc_guard_acct].get(
                        (normalize_date(date_value), amount_cents, inc_norm_desc), 0
                    )
                inc_batch_ordinal[inc_content_key] = inc_batch_ordinal.get(inc_content_key, 0) + 1
                inc_effective = max(
                    0,
                    inc_raw_existing[inc_content_key] - inc_dedupe_consumed.get(inc_content_key, 0),
                )
                if inc_batch_ordinal[inc_content_key] <= inc_effective:
                    report.skipped_duplicates += 1
                    logger.debug(
                        "Skipped same-source income duplicate source=%s row_index=%s batch_ordinal=%s "
                        "effective_existing=%s (raw=%s consumed=%s)",
                        source_name,
                        row_idx,
                        inc_batch_ordinal[inc_content_key],
                        inc_effective,
                        inc_raw_existing[inc_content_key],
                        inc_dedupe_consumed.get(inc_content_key, 0),
                    )
                    continue

                txn_id = uuid.uuid4().hex
                entered = {
                    "id": txn_id, "account_id": effective_account_id, "date": date_value, "description": description,
                    "amount_cents": amount_cents, "category_id": category_id, "category_source": "keyword_rule",
                    "use_type": use_type, "is_payment": 0, "source": "csv_import",
                }
                if dry_run:
                    existing = conn.execute(
                        "SELECT 1 FROM transactions WHERE dedupe_key = ?",
                        (dedupe_key,),
                    ).fetchone()
                    if existing:
                        report.skipped_duplicates += 1
                    else:
                        report.count_new(date_value, amount_cents)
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
                        use_type,
                        source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'keyword_rule', 0.9, ?, 'csv_import')
                    """,
                    (
                        txn_id,
                        effective_account_id,
                        dedupe_key,
                        date_value,
                        description,
                        amount_cents,
                        category_id,
                        use_type,
                    ),
                )

                if cursor.rowcount == 0:
                    report.skipped_duplicates += 1
                else:
                    report.count_new(date_value, amount_cents)
                    report.inserted_ids.append(txn_id)
                    rulings.add(entered)
            except Exception as exc:
                report.errors += 1
                logger.warning(
                    "Failed income CSV row import source=%s error=%s",
                    source_name,
                    exc,
                )

    if dry_run:
        report.rule_effects = rulings.effects()
        conn.rollback()
        return report

    import_batch_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO import_batches (
            id,
            source_type,
            file_path,
            file_hash_sha256,
            bank_parser,
            extracted_count,
            imported_count,
            skipped_count,
            reconcile_status,
            statement_total_cents,
            extracted_total_cents
        ) VALUES (?, 'income_csv', ?, ?, ?, ?, ?, ?, 'no_totals', NULL, NULL)
        """,
        (
            import_batch_id,
            str(file_path),
            file_hash,
            source_name,
            report.inserted + report.skipped_duplicates + report.errors,
            report.inserted,
            report.skipped_duplicates,
        ),
    )
    _record_csv_import(
        conn, report, rulings, backup_path=str(backup_path), import_batch_id=import_batch_id,
        file_path=file_path, source_name=source_name,
    )
    conn.commit()
    return report


def import_vendor_memory_csv(
    conn: sqlite3.Connection,
    file_path: str | Path,
    dry_run: bool = False,
) -> dict[str, int]:
    file_path = Path(file_path)
    if not file_path.exists():
        raise FileNotFoundError(f"Vendor memory CSV not found: {file_path}")

    inserted = 0
    updated = 0
    errors = 0

    with file_path.open("r", newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        for raw_row in reader:
            row = {str(k).strip(): str(v).strip() for k, v in raw_row.items() if k is not None}
            try:
                raw_pattern = _row_value(row, "Description", "description", "Pattern", "pattern")
                if not raw_pattern:
                    continue
                pattern = normalize_description(raw_pattern)

                use_type = _row_value(row, "Use Type", "use_type")
                if use_type not in {"Business", "Personal"}:
                    use_type = "Any"

                category_name = _row_value(row, "Category", "category")
                category_id = _get_or_create_category(conn, category_name) if category_name else None
                canonical = _row_value(row, "Canonical Name", "canonical_name") or None

                existing = conn.execute(
                    "SELECT id FROM vendor_memory WHERE description_pattern = ? AND use_type = ?",
                    (pattern, use_type),
                ).fetchone()
                if existing:
                    if not dry_run:
                        conn.execute(
                            """
                            UPDATE vendor_memory
                               SET canonical_name = ?,
                                   category_id = ?,
                                   confidence = 1.0,
                                   is_enabled = 1,
                                   is_confirmed = 1
                             WHERE id = ?
                            """,
                            (canonical, category_id, existing["id"]),
                        )
                    updated += 1
                else:
                    if not dry_run:
                        conn.execute(
                            """
                            INSERT INTO vendor_memory (
                                id,
                                description_pattern,
                                canonical_name,
                                category_id,
                                use_type,
                                confidence,
                                priority,
                                is_enabled,
                                is_confirmed,
                                match_count
                            ) VALUES (?, ?, ?, ?, ?, 1.0, 0, 1, 1, 0)
                            """,
                            (uuid.uuid4().hex, pattern, canonical, category_id, use_type),
                        )
                    inserted += 1
            except Exception as exc:
                errors += 1
                logger.warning(
                    "Failed vendor-memory CSV row import file=%s error=%s",
                    file_path,
                    exc,
                )

    if not dry_run:
        conn.commit()

    return {"inserted": inserted, "updated": updated, "errors": errors}


from .csv_normalizers import NormalizeResult, detect_csv_institution, normalize_csv, supported_institutions  # noqa: E402
from .pdf import ExtractResult, extract_transactions, import_pdf_statement, record_statement_balance  # noqa: E402

__all__ = [
    "ExtractResult",
    "ImportReport",
    "NormalizeResult",
    "backfill_account_aliases",
    "detect_csv_institution",
    "extract_transactions",
    "import_csv",
    "import_income_csv",
    "import_normalized_rows",
    "import_pdf_statement",
    "import_vendor_memory_csv",
    "normalize_csv",
    "supported_institutions",
    "upsert_account_alias",
]
