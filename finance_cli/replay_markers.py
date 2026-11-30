"""Owner of the ledger facts ``replication compare`` and ``ledger replay-delta`` both read.

- The overlap quarantine marker. ``ledger replay-delta`` quarantines an undecided overlap row on the record
  ledger: the row is inactive (``inactive_reason='user'``) and its notes carry one replay-owned line per remote
  candidate, exactly ``overlap_pending:<remote_key>``. Only the replay writes or removes these lines; any other
  note text is the user's. ``compare`` lists every marker as an unresolved overlap, whatever else the note says.
- The superseded-pending proof (REPLAY-SUPERSEDED-PENDING): ``active_successors``.
- The compare key of a transaction row: ``txn_key``.
"""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Iterable
from typing import Any

_OVERLAP_PENDING_LINE = re.compile(r"overlap_pending:(\S+)")

# Fields a superseded pending row's local edits carry onto its posted successor; never is_active or lifecycle.
SUPERSEDED_FIELDS = ("use_type", "category_id", "category_source", "notes", "memo")


def overlap_pending_keys(notes: Any) -> list[str]:
    """Remote keys named by the exact ``overlap_pending:<remote_key>`` lines of a note."""
    if not notes:
        return []
    return [m.group(1) for line in str(notes).split("\n") if (m := _OVERLAP_PENDING_LINE.fullmatch(line))]


def strip_overlap_pending(notes: Any) -> str | None:
    """The note without its overlap-pending marker lines (``None`` when nothing else remains)."""
    if not notes:
        return notes
    kept = [line for line in str(notes).split("\n") if not _OVERLAP_PENDING_LINE.fullmatch(line)]
    return "\n".join(kept) or None


def txn_key(row: sqlite3.Row, columns: set[str]) -> str:
    """The compare key of a transaction row: its ``dedupe_key``, else its ``plaid_txn_id``, else ``id:<id>``."""
    for column in ("dedupe_key", "plaid_txn_id"):
        if column in columns and row[column]:
            return str(row[column])
    return f"id:{row['id']}"


def _qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def active_successors(conn: sqlite3.Connection, *, pending_id: str | None = None, columns: Iterable[str] = ()) -> dict[str, list[dict]]:
    """Active rows naming a Plaid pending id in their stored ``raw_plaid_json.pending_transaction_id``, by that id.

    The single proof of a superseded pending row (REPLAY-SUPERSEDED-PENDING), read by ``compare`` and re-checked by
    ``ledger replay-delta``: exactly one active row naming the id proves it; two or more prove nothing. Each row
    carries ``id``/``dedupe_key``/``plaid_txn_id``, ``key`` (the compare key) and the requested ``columns``.
    """
    cols = {r[1] for r in conn.execute("PRAGMA table_info(transactions)")}
    if not {"raw_plaid_json", "is_active"} <= cols:
        return {}
    key_cols = {c for c in ("id", "dedupe_key", "plaid_txn_id") if c in cols}
    wanted = key_cols | {c for c in columns if c in cols}
    sql = (
        f"SELECT {', '.join(_qident(c) for c in sorted(wanted | {'raw_plaid_json'}))} FROM transactions"
        " WHERE is_active = 1 AND raw_plaid_json LIKE ?"
    )
    out: dict[str, list[dict]] = {}
    for row in conn.execute(sql, (f"%{pending_id}%" if pending_id else "%pending_transaction_id%",)):
        try:
            named = (json.loads(row["raw_plaid_json"]) or {}).get("pending_transaction_id")
        except (TypeError, ValueError, AttributeError):
            continue
        if named and (pending_id is None or str(named) == pending_id):
            out.setdefault(str(named), []).append({**{c: row[c] for c in wanted}, "key": txn_key(row, key_cols)})
    return out
