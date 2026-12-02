"""Ledger guard: preview/commit/undo substrate for auditable mutations."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4
from collections.abc import Mapping, Sequence

from . import db as _db
from .exceptions import ValidationError


# An unfilled placeholder copied from a printed command: "..." or any <...> token such as <why> or <reason>.
_PLACEHOLDER_REASON_RE = re.compile(r"<[^<>]*>")


def reject_placeholder(value: Any, *, flag: str = "--reason") -> None:
    """The one rule for every free-text flag recorded as someone's words (a reason, the user's acknowledgement, a
    rationale, a quote): a printed command's placeholder is never recorded as them. ``None`` (not given) passes; an
    empty or missing value is the caller's question."""
    text = str(value or "").strip().strip("\"'").strip()
    if not text or (text.strip(".") and not _PLACEHOLDER_REASON_RE.search(text)):
        return
    shown = f"{flag} {str(value).strip()!r} is the placeholder from a printed command"
    if flag == "--reason":
        raise ValidationError(
            f"{shown}, not a reason; replace it with your own words saying why this change is made.",
            error_code="placeholder_reason",
        )
    raise ValidationError(f"{shown}; replace it with the user's own words.", error_code="placeholder_text",
                          context={"flag": flag})


def require_reason(reason: Any, *, message: str = "--reason is required with --commit", **error: Any) -> str:
    """The owner of reason validation: a committed change needs a reason in words, never a placeholder."""
    text = str(reason or "").strip()
    if not text.strip("\"'").strip():
        raise ValidationError(message, **error)
    reject_placeholder(text)
    return text


def _require_reason(plan: "LedgerPlan") -> None:
    """Every ledger batch records why it was made; the reason is what ``ledger batches`` shows."""
    require_reason(
        plan.reason,
        message="reason is required for ledger commit",
        next_steps=[
            'Re-run the same command with --reason "<why this change>" next to --commit '
            "(MCP tools: pass the reason argument).",
        ],
    )


MAX_BATCH_ROWS = 5000
DEFAULT_REUSE_BACKUP_MINUTES = 10
# What every commit bound to a preview says when the ledger no longer matches it; shown as is on approval cards.
STALE_PLAN = (
    "Nothing was saved: your ledger changed after the preview was shown, so it no longer shows what this would "
    "change. Ask again for a new preview."
)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class LedgerDriftError(ValueError):
    """Raised when undo detects post-batch drift."""

    def __init__(self, message: str, drifted_rows: list[dict[str, Any]] | None = None) -> None:
        super().__init__(message)
        self.drifted_rows = drifted_rows or []


@dataclass
class LedgerRowChange:
    table_name: str = ""
    row_pk: Any = None
    old: dict[str, Any] | None = None
    new: dict[str, Any] | None = None
    # aliases
    table: str | None = None
    pk: Any = None
    volatile: frozenset[str] = field(default_factory=frozenset)
    def __post_init__(self) -> None:
        if self.table:
            self.table_name = self.table
        if self.pk is not None:
            self.row_pk = self.pk
        # normalize empty dicts to None for insert/delete semantics
        if isinstance(self.old, dict) and len(self.old) == 0:
            self.old = None
        if isinstance(self.new, dict) and len(self.new) == 0:
            self.new = None


def _row_parts(row: Any) -> tuple[str, Any, dict[str, Any] | None, dict[str, Any] | None]:
    if isinstance(row, LedgerRowChange):
        table = row.table_name or row.table or ""
        pk = row.row_pk if row.row_pk is not None else row.pk
        old = row.old
        new = row.new
    elif isinstance(row, dict):
        table = row.get("table_name") or row.get("table") or ""
        pk = row.get("row_pk", row.get("pk"))
        old = row.get("old", row.get("old_json"))
        new = row.get("new", row.get("new_json"))
        if isinstance(old, str):
            old = json.loads(old) if old else None
        if isinstance(new, str):
            new = json.loads(new) if new else None
    else:
        # tuple/list (table, pk, old, new)
        table, pk, old, new = row  # type: ignore[misc]
    if isinstance(old, dict) and len(old) == 0:
        old = None
    if isinstance(new, dict) and len(new) == 0:
        new = None
    return str(table), pk, old, new


@dataclass
class LedgerPlan:
    op: str
    selector: dict[str, Any] = field(default_factory=dict)
    reason: str | None = None
    rows: list[Any] = field(default_factory=list)

    def _canonical_rows(self) -> list[Any]:
        out: list[Any] = []
        for row in self.rows:
            table, pk, old, new = _row_parts(row)
            vol = row.volatile if isinstance(row, LedgerRowChange) else frozenset()
            if vol:
                old = {k: v for k, v in old.items() if k not in vol} if isinstance(old, dict) else old
                new = {k: v for k, v in new.items() if k not in vol} if isinstance(new, dict) else new
            out.append([str(table), str(pk), old, new])
        return out
    @property
    def hash(self) -> str:
        canonical = json.dumps(self._canonical_rows(), sort_keys=True, separators=(",", ":"))
        return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @property
    def plan_hash(self) -> str:
        return self.hash


# What a write result says it wrote, for every preview and commit (ledger-guarded or not, CLI and MCP alike). Only a
# commit says ``saved: true`` and names its counts in the past tense (``inserted``); a preview saved nothing, says
# ``saved: false`` and names each count as what a commit would do (``would_insert``). A model reading
# ``inserted: 13`` tells the user the change was made, so no preview carries a past-tense count. ``saved`` says which
# of the two the result is, not whether rows moved: a commit with nothing to do still says ``saved: true`` with zero
# counts (the ledger already holds what the call was asked to write), and ``saved: false`` is only ever a preview or a
# commit that could not save (status ``not_saved``).
_WRITE_VERBS = {
    "inserted": "insert",
    "created": "create",
    "upserted": "upsert",
    "freed": "free",
    "updated": "update",
    "deleted": "delete",
    "deactivated": "deactivate",
    "reactivated": "reactivate",
    "activated": "activate",
    "applied": "apply",
    "aliased": "alias",
    "changed": "change",
    "removed": "remove",
    "categorized": "categorize",
    "tagged": "tag",
    "moved": "move",
    "nulled": "null",
    "seeded": "seed",
    "backfilled": "backfill",
    "remapped": "remap",
    "marked": "mark",
    "normalized": "normalize",
    "flagged": "flag",
    "reviewed": "review",
    "copied": "copy",
}


def write_counts(*, saved: bool, **counts: Any) -> dict[str, Any]:
    """``saved`` and each count under its commit name (``metered_inserted``) or, for a preview, its preview name.

    A count is named by the past-tense word it holds: the preview name puts ``would_<verb>`` first and keeps the
    rest (``metered_inserted`` -> ``would_insert_metered``, ``rows_changed`` -> ``would_change_rows``).
    """
    out: dict[str, Any] = {"saved": bool(saved)}
    for key, value in counts.items():
        out[count_key(key, saved=saved)] = value
    return out


def count_key(key: str, *, saved: bool) -> str:
    """The name ``write_counts`` gives the count ``key`` in a commit (``saved``) or a preview result."""
    parts = key.split("_")
    verbs = [part for part in parts if part in _WRITE_VERBS]
    if len(verbs) != 1:
        raise ValueError(f"write count {key!r} must name exactly one past-tense write ({sorted(_WRITE_VERBS)})")
    if saved:
        return key
    rest = [part for part in parts if part != verbs[0]]
    return "_".join(["would", _WRITE_VERBS[verbs[0]], *rest])


def canonical_mutation_envelope(
    *,
    dry_run: bool,
    would_change: int,
    plan_hash: str | None,
    batch_id: str | None = None,
    backup_path: str | None = None,
    next_command: str | None = None,
    extra: dict[str, Any] | None = None,
    counts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "dry_run": bool(dry_run),
        "would_change": int(would_change),
        "plan_hash": plan_hash,
        "batch_id": batch_id,
        "backup_path": backup_path,
        "next": next_command,
    }
    if extra:
        payload.update(extra)
    counts = dict(counts or {})
    if not dry_run:
        # ``would_change`` is the plan size every envelope carries (R-M4); a commit also says what it changed.
        counts = {"changed": int(payload["would_change"]), **counts}
    payload.update(write_counts(saved=not dry_run, **counts))
    return payload


def preview_plan(
    plan: LedgerPlan,
    *,
    next_command: str | None = None,
    extra: dict[str, Any] | None = None,
    counts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if len(plan.rows) > MAX_BATCH_ROWS:
        raise ValueError(
            f"ledger batch exceeds {MAX_BATCH_ROWS:,} rows (5,000-row cap); split with --from/--to"
        )
    return canonical_mutation_envelope(
        dry_run=True,
        would_change=len(plan.rows),
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=next_command,
        extra=extra,
        counts=counts,
    )


def _validate_ident(name: Any) -> str:
    text = str(name)
    if not _IDENT_RE.fullmatch(text):
        raise ValueError(f"Unsafe SQLite identifier: {text!r}")
    return text


def _quote(name: str) -> str:
    return '"' + _validate_ident(name).replace('"', '""') + '"'


def _pk_column(conn: sqlite3.Connection, table_name: str) -> str:
    rows = conn.execute(f"PRAGMA table_info({_quote(table_name)})").fetchall()
    if not rows:
        raise ValueError(f"ledger changed since plan; unknown table {table_name!r}; re-run preview")
    # rows may be sqlite Row or tuple
    pk_rows: list[tuple[int, str]] = []
    cols: list[str] = []
    for r in rows:
        try:
            name = r["name"]  # type: ignore[index]
            pk = r["pk"]  # type: ignore[index]
        except Exception:
            name = r[1]  # type: ignore[index]
            pk = r[5]  # type: ignore[index]
        cols.append(str(name))
        if int(pk or 0) > 0:
            pk_rows.append((int(pk), str(name)))
    if pk_rows:
        pk_rows.sort()
        return pk_rows[0][1]
    if table_name == "settings" and "key" in cols:
        return "key"
    if "id" in cols:
        return "id"
    raise ValueError(f"ledger changed since plan; table {table_name!r} has no primary key; re-run preview")


_INSERT_VOLATILE_COLUMNS = frozenset({"created_at", "updated_at"})
_VOLATILE_COLUMNS = {
    "rulings": frozenset({"updated_at", "confirmed_at"}),
}


def _backup_age_seconds(created_at_val: Any) -> float | None:
    if not created_at_val:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S.%f"):
        try:
            parsed = datetime.strptime(str(created_at_val), fmt).replace(tzinfo=timezone.utc)
            return (datetime.now(timezone.utc) - parsed).total_seconds()
        except Exception:
            continue
    return None


def resolve_backup(conn: sqlite3.Connection, reuse_backup_minutes: int = DEFAULT_REUSE_BACKUP_MINUTES) -> str:
    """Return a backup path, reusing a recent one when possible.

    Call it before the caller opens its write transaction. A caller already inside one (an import written in its
    caller's transaction) gets a backup of the committed ledger taken through a connection of its own: the backup API
    on a connection holding uncommitted writes waits on itself.
    """
    if reuse_backup_minutes and int(reuse_backup_minutes) > 0:
        try:
            row = conn.execute(
                "SELECT backup_path, created_at FROM ledger_batches WHERE backup_path IS NOT NULL ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
        except Exception:
            row = None
        if row is not None:
            try:
                backup_path_val = row["backup_path"]  # type: ignore[index]
                created_at_val = row["created_at"]  # type: ignore[index]
            except Exception:
                backup_path_val = row[0]  # type: ignore[index]
                created_at_val = row[1]  # type: ignore[index]
            if backup_path_val:
                candidate = Path(str(backup_path_val))
                # Only reuse local paths that still exist
                try:
                    exists = candidate.exists()
                except Exception:
                    exists = False
                if exists:
                    age_seconds = _backup_age_seconds(created_at_val)
                    if age_seconds is None:
                        try:
                            age_seconds = datetime.now(timezone.utc).timestamp() - candidate.stat().st_mtime
                        except Exception:
                            age_seconds = None
                    if age_seconds is not None and age_seconds <= int(reuse_backup_minutes) * 60:
                        return str(backup_path_val)
                    # also honour file mtime window
                    try:
                        mtime_age = datetime.now(timezone.utc).timestamp() - candidate.stat().st_mtime
                        if mtime_age <= int(reuse_backup_minutes) * 60:
                            return str(backup_path_val)
                    except Exception:
                        pass
    if conn.in_transaction:
        return str(_db.backup_database(db_path=_db._connected_main_db_path(conn)))
    backup_path = _db.backup_database(conn=conn)
    return str(backup_path)


def _apply_row(conn: sqlite3.Connection, table_name: str, row_pk: Any, old: dict[str, Any] | None, new: dict[str, Any] | None, plan_hash: str) -> None:
    table = _validate_ident(table_name)
    pk_col = _pk_column(conn, table)
    # validate columns
    old_dict = dict(old) if old else None
    new_dict = dict(new) if new else None
    for d in (old_dict, new_dict):
        if d:
            for col in d.keys():
                _validate_ident(col)
    if old_dict and new_dict:
        # UPDATE
        set_cols = list(new_dict.keys())
        set_sql = ", ".join(f"{_quote(c)} = ?" for c in set_cols)
        where_parts = [f"{_quote(pk_col)} IS ?"]
        params: list[Any] = [new_dict[c] for c in set_cols]
        params.append(row_pk)
        for col in old_dict.keys():
            where_parts.append(f"{_quote(col)} IS ?")
            params.append(old_dict[col])
        sql = f"UPDATE {_quote(table)} SET {set_sql} WHERE {' AND '.join(where_parts)}"
        cur = conn.execute(sql, params)
        if cur.rowcount != 1:
            raise ValueError(STALE_PLAN)
    elif not old_dict and new_dict:
        # INSERT
        insert_dict = dict(new_dict)
        if pk_col not in insert_dict:
            insert_dict[pk_col] = row_pk
        cols = list(insert_dict.keys())
        cols_sql = ", ".join(_quote(c) for c in cols)
        placeholders = ", ".join("?" for _ in cols)
        sql = f"INSERT INTO {_quote(table)} ({cols_sql}) VALUES ({placeholders})"
        try:
            cur = conn.execute(sql, [insert_dict[c] for c in cols])
        except sqlite3.IntegrityError as exc:
            raise ValueError(STALE_PLAN) from exc
        if cur.rowcount != 1:
            raise ValueError(STALE_PLAN)
    elif old_dict and not new_dict:
        where_parts = [f"{_quote(pk_col)} IS ?"]
        params: list[Any] = [row_pk]
        for col in old_dict.keys():
            where_parts.append(f"{_quote(col)} IS ?")
            params.append(old_dict[col])
        sql = f"DELETE FROM {_quote(table)} WHERE {' AND '.join(where_parts)}"
        cur = conn.execute(sql, params)
        if cur.rowcount != 1:
            raise ValueError(STALE_PLAN)
    else:
        raise ValueError(STALE_PLAN)


def _stored_insert_new(conn: sqlite3.Connection, table_name: str, row_pk: Any, new_dict: dict[str, Any]) -> dict[str, Any]:
    try:
        full = _current_row(conn, table_name, row_pk)
    except Exception:
        full = None
    if full is None:
        return dict(new_dict)
    return {
        key: value
        for key, value in full.items()
        if key not in _INSERT_VOLATILE_COLUMNS or key in new_dict
    }

def _insert_batch(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    op: str,
    surface: str,
    actor: str,
    reason: str,
    selector: dict[str, Any] | None,
    plan_hash: str,
    backup_path: str,
    stored_rows: Sequence[tuple[str, Any, dict[str, Any] | None, dict[str, Any] | None]],
) -> None:
    conn.execute(
        """
        INSERT INTO ledger_batches (id, op, surface, actor, reason, selector_json, plan_hash, rows_changed, backup_path, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'committed')
        """,
        (
            batch_id,
            op,
            surface,
            actor,
            str(reason).strip(),
            json.dumps(selector or {}, sort_keys=True),
            plan_hash,
            len(stored_rows),
            str(backup_path),
        ),
    )
    conn.executemany(
        """
        INSERT INTO ledger_batch_rows (id, batch_id, table_name, row_pk, old_json, new_json, seq)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                f"{batch_id}:{idx}",
                batch_id,
                str(table),
                str(pk),
                json.dumps(old, sort_keys=True) if old is not None else None,
                json.dumps(new, sort_keys=True) if new is not None else None,
                idx,
            )
            for idx, (table, pk, old, new) in enumerate(stored_rows)
        ],
    )


def record_batch(
    conn: sqlite3.Connection,
    plan: LedgerPlan,
    applied_rows: Sequence[Mapping[str, Any]],
    *,
    backup_path: str,
    actor: str = "agent",
    surface: str = "cli",
) -> str:
    """Record one ledger batch for rows the caller already applied.

    The caller must have applied ``applied_rows`` inside its own open
    transaction; this does not apply rows, back up, or commit. Call
    :func:`resolve_backup` before opening that transaction.
    """
    _require_reason(plan)
    if len(applied_rows) > MAX_BATCH_ROWS:
        raise ValueError(
            f"ledger batch exceeds {MAX_BATCH_ROWS:,} rows (5,000-row cap); split with --from/--to"
        )
    if actor not in ("user", "agent", "system"):
        raise ValueError(f"invalid actor {actor!r}")
    batch_id = f"batch_{uuid4().hex[:12]}"
    stored_rows: list[tuple[str, Any, dict[str, Any] | None, dict[str, Any] | None]] = []
    for row in applied_rows:
        table, pk, old, new = _row_parts(row)
        if old is None and new is not None:
            new = {key: value for key, value in new.items() if key not in _INSERT_VOLATILE_COLUMNS}
        stored_rows.append((str(table), pk, old, new))
    _insert_batch(
        conn,
        batch_id,
        op=plan.op,
        surface=surface,
        actor=actor,
        reason=str(plan.reason),
        selector=plan.selector,
        plan_hash=plan.hash,
        backup_path=backup_path,
        stored_rows=stored_rows,
    )
    return batch_id


def record_inserts(
    conn: sqlite3.Connection,
    *,
    op: str,
    reason: str,
    selector: Mapping[str, Any],
    inserted: Sequence[tuple[str, Any]],
    changes: Sequence[LedgerRowChange] = (),
    backup_path: str,
    actor: str = "agent",
    surface: str = "cli",
) -> list[str]:
    """Record the rows one insert wrote (an import, a sync, a manual add) as ledger batches, inside the caller's open
    transaction after it wrote them (:func:`resolve_backup` before that transaction), and return the batch ids.

    ``inserted`` names the rows the insert created; each is recorded as an insert in its final state, so a change to
    it in ``changes`` (rows the caller also wrote: the user's rules splitting it) is part of that insert rather than a
    row of its own. Undoing a batch deletes its rows with the halves and applications ``changes`` added for them. A
    batch holds at most ``MAX_BATCH_ROWS`` rows, each row together with the changes made for it.
    """
    # Each inserted row in its final state, read a table at a time (an import inserts tens of thousands).
    pks_by_table: dict[str, list[Any]] = {}
    for table, pk in inserted:
        pks_by_table.setdefault(str(table), []).append(pk)
    saved: dict[tuple[str, str], dict[str, Any]] = {}
    for table, pks in pks_by_table.items():
        pk_col = _pk_column(conn, _validate_ident(table))
        for start in range(0, len(pks), 500):
            chunk = pks[start:start + 500]
            sql = f"SELECT * FROM {_quote(table)} WHERE {_quote(pk_col)} IN ({', '.join('?' for _ in chunk)})"
            for row in _fetchall_dict(conn, sql, tuple(chunk)):
                saved[(table, str(row[pk_col]))] = row
    units: dict[tuple[str, str], list[LedgerRowChange]] = {}
    for table, pk in inserted:
        row = saved.get((str(table), str(pk)))
        if row is not None:
            units[(str(table), str(pk))] = [LedgerRowChange(table_name=str(table), row_pk=pk, old=None, new=row)]
    created = set(units)
    for change in changes:
        table, pk, _old, new = _row_parts(change)
        if (str(table), str(pk)) in created:
            continue  # the insert's final state holds it
        # The row a change belongs to: a half's parent, an application's transaction, else the row itself.
        owner = (new or {}).get("parent_transaction_id") or (new or {}).get("txn_id") or pk
        key = ("transactions", str(owner)) if owner != pk else (str(table), str(pk))
        units.setdefault(key, []).append(change)
    parts: list[list[LedgerRowChange]] = [[]]
    for unit in units.values():
        if parts[-1] and len(parts[-1]) + len(unit) > MAX_BATCH_ROWS:
            parts.append([])
        parts[-1].extend(unit)
    if not parts[-1]:
        return []
    batch_ids: list[str] = []
    for index, rows in enumerate(parts, start=1):
        part_selector = dict(selector)
        if len(parts) > 1:
            part_selector.update(part=index, parts=len(parts))
        plan = LedgerPlan(op=op, selector=part_selector, reason=reason, rows=rows)
        batch_ids.append(record_batch(conn, plan, rows, backup_path=backup_path, actor=actor, surface=surface))
    return batch_ids


def apply_rows(conn: sqlite3.Connection, plan: LedgerPlan) -> None:
    """Apply ``plan.rows`` inside the caller's open transaction; no backup, record or commit.

    Pair with :func:`resolve_backup` before the transaction and :func:`record_batch` after,
    for callers that compose several ledger batches into one atomic commit.
    """
    plan_hash = plan.hash  # hashes every row of the plan: once, not once per row
    for row in plan.rows:
        table, pk, old, new = _row_parts(row)
        _apply_row(conn, str(table), pk, old, new, plan_hash)


def commit_plan(
    conn: sqlite3.Connection,
    plan: LedgerPlan,
    *,
    expect_plan: str | None = None,
    expect_rows: int | None = None,
    actor: str = "agent",
    surface: str = "cli",
    reuse_backup_minutes: int = DEFAULT_REUSE_BACKUP_MINUTES,
    next_command: str | None = None,
    extra: dict[str, Any] | None = None,
    counts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    _require_reason(plan)
    if len(plan.rows) > MAX_BATCH_ROWS:
        raise ValueError(
            f"ledger batch exceeds {MAX_BATCH_ROWS:,} rows (5,000-row cap); split with --from/--to"
        )
    if expect_plan is not None and expect_plan != plan.hash:
        raise ValueError(STALE_PLAN)
    if expect_rows is not None and int(expect_rows) != len(plan.rows):
        raise ValueError(f"expected {expect_rows} rows to change, got {len(plan.rows)}; re-run preview")
    if actor not in ("user", "agent", "system"):
        raise ValueError(f"invalid actor {actor!r}")

    backup_path_str = resolve_backup(conn, reuse_backup_minutes)
    batch_id = f"batch_{uuid4().hex[:12]}"

    conn.execute("SAVEPOINT ledger_guard_commit")
    try:
        stored_rows: list[tuple[str, Any, dict[str, Any] | None, dict[str, Any] | None]] = []
        for row in plan.rows:
            table, pk, old, new = _row_parts(row)
            _apply_row(conn, str(table), pk, old, new, plan.hash)
            stored_new = new
            if old is None and new:
                stored_new = _stored_insert_new(conn, str(table), pk, dict(new))
            stored_rows.append((str(table), pk, old, stored_new))
        _insert_batch(
            conn,
            batch_id,
            op=plan.op,
            surface=surface,
            actor=actor,
            reason=str(plan.reason),
            selector=plan.selector,
            plan_hash=plan.hash,
            backup_path=str(backup_path_str),
            stored_rows=stored_rows,
        )
        conn.execute("RELEASE ledger_guard_commit")
    except Exception:
        try:
            conn.execute("ROLLBACK TO SAVEPOINT ledger_guard_commit")
            conn.execute("RELEASE ledger_guard_commit")
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
        raise
    try:
        conn.commit()
    except Exception:
        pass
    return canonical_mutation_envelope(
        dry_run=False,
        would_change=len(plan.rows),
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=str(backup_path_str),
        next_command=next_command or f"finance_cli ledger undo {batch_id} --commit",
        extra=extra,
        counts=counts,
    )


def _fetchone_dict(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    cur = conn.execute(sql, params)
    row = cur.fetchone()
    if row is None:
        return None
    if isinstance(row, dict):
        return dict(row)
    try:
        return dict(row)  # sqlite3.Row
    except Exception:
        cols = [d[0] for d in cur.description or []]
        return dict(zip(cols, row))


def _fetchall_dict(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    cur = conn.execute(sql, params)
    rows = cur.fetchall()
    out: list[dict[str, Any]] = []
    cols = [d[0] for d in cur.description or []]
    for row in rows:
        if isinstance(row, dict):
            out.append(dict(row))
        else:
            try:
                out.append(dict(row))
            except Exception:
                out.append(dict(zip(cols, row)))
    return out


def _current_row(conn: sqlite3.Connection, table_name: str, row_pk: Any) -> dict[str, Any] | None:
    table = _validate_ident(table_name)
    pk_col = _pk_column(conn, table)
    return _fetchone_dict(conn, f"SELECT * FROM {_quote(table)} WHERE {_quote(pk_col)} IS ?", (row_pk,))


def _is_split_child(new_dict: dict[str, Any] | None) -> bool:
    if not new_dict:
        return False
    if new_dict.get("parent_txn_id") or new_dict.get("parent_transaction_id"):
        return True
    if new_dict.get("split_group_id"):
        return True
    if new_dict.get("is_split_child") in (1, True, "1"):
        return True
    return False


def _later_batches_touching(
    conn: sqlite3.Connection, batch_id: str, drifted: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Committed batches recorded after ``batch_id`` that wrote any drifted row, newest first."""
    keys = {(d["table_name"], d["row_pk"]) for d in drifted}
    rows = _fetchall_dict(
        conn,
        """SELECT b.id, b.op, b.reason, b.created_at, r.table_name, r.row_pk
             FROM ledger_batches b JOIN ledger_batch_rows r ON r.batch_id = b.id
            WHERE b.status = 'committed'
              AND b.rowid > (SELECT rowid FROM ledger_batches WHERE id = ?)
            ORDER BY b.rowid DESC""",
        (batch_id,),
    )
    later: dict[str, dict[str, Any]] = {}
    for row in rows:
        if (row["table_name"], str(row["row_pk"])) in keys:
            later.setdefault(row["id"], {k: row[k] for k in ("id", "op", "reason", "created_at")})
    return list(later.values())


def undo_batch(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    commit: bool = False,
    reason: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    reuse_backup_minutes: int = DEFAULT_REUSE_BACKUP_MINUTES,
) -> dict[str, Any]:
    batch = _fetchone_dict(conn, "SELECT * FROM ledger_batches WHERE id = ?", (batch_id,))
    if batch is None:
        raise ValueError(f"Unknown ledger batch: {batch_id}")
    if batch.get("status") == "undone":
        raise ValueError(f"Ledger batch {batch_id} is already undone")

    batch_rows = _fetchall_dict(
        conn,
        "SELECT * FROM ledger_batch_rows WHERE batch_id = ? ORDER BY seq DESC",
        (batch_id,),
    )
    if int(batch.get("rows_changed") or 0) > 0 and len(batch_rows) != int(batch["rows_changed"]):
        raise ValueError(
            f"Cannot undo ledger batch {batch_id}: row payloads were pruned "
            f"({len(batch_rows)}/{batch['rows_changed']} rows available)"
        )
    if commit and (
        surface == "mcp" or (reason is not None and not str(reason).strip())
    ) and not (reason and str(reason).strip()):
        raise ValueError("reason is required for ledger undo commit")
    # Fallback ordering if seq all zero handled by query; reverse application is seq DESC

    drifted: list[dict[str, Any]] = []
    reverse_rows: list[LedgerRowChange] = []
    preview_rows: list[dict[str, Any]] = []

    for br in batch_rows:
        table_name = str(br.get("table_name"))
        row_pk = br.get("row_pk")
        old_json = br.get("old_json")
        new_json = br.get("new_json")
        old_dict = json.loads(old_json) if isinstance(old_json, str) and old_json else (old_json if isinstance(old_json, dict) else None)
        new_dict = json.loads(new_json) if isinstance(new_json, str) and new_json else (new_json if isinstance(new_json, dict) else None)
        if isinstance(old_dict, dict) and len(old_dict) == 0:
            old_dict = None
        if isinstance(new_dict, dict) and len(new_dict) == 0:
            new_dict = None
        if table_name == "vendor_memory" and old_dict is None and new_dict is not None:
            # Normal rule use changes these counters; it must not prevent undoing its creation.
            new_dict = {key: value for key, value in new_dict.items() if key not in {"match_count", "last_matched"}}
        if new_dict is not None and table_name in _VOLATILE_COLUMNS:
            # Compare stable values only; retain old timestamps for restoration.
            new_dict = {
                key: value
                for key, value in new_dict.items()
                if key not in _VOLATILE_COLUMNS[table_name]
            }
        current = None
        try:
            current = _current_row(conn, table_name, row_pk)
        except Exception:
            current = None
        fields: list[str] = []
        if new_dict is not None:
            if current is None:
                fields = list(new_dict.keys())
                drifted.append({"table_name": table_name, "row_pk": str(row_pk), "fields": fields, "reason": "row missing since batch"})
            else:
                for k, v in new_dict.items():
                    if current.get(k) != v:
                        fields.append(k)
                if fields:
                    drifted.append({"table_name": table_name, "row_pk": str(row_pk), "fields": fields})
        else:
            # batch deleted this row; it should still be absent
            if current is not None:
                drifted.append({"table_name": table_name, "row_pk": str(row_pk), "fields": list(old_dict.keys()) if old_dict else [], "reason": "row recreated since batch"})
        reverse_rows.append(LedgerRowChange(table_name=table_name, row_pk=row_pk, old=new_dict, new=old_dict))
        preview_rows.append({"table_name": table_name, "row_pk": str(row_pk), "old": old_dict, "new": new_dict})

    if drifted:
        pks = ", ".join(f"{d['table_name']}:{d['row_pk']}({','.join(d['fields'])})" for d in drifted)
        later = _later_batches_touching(conn, batch_id, drifted)
        if later:
            named = "; ".join(
                f"{b['id']} ({b['op']}, {b['created_at']}, reason: {b['reason']!r})" for b in later
            )
            undo_first = " then ".join(
                f"finance_cli ledger undo {b['id']} --commit --reason 'undo {b['id']} so {batch_id} can be undone'"
                for b in later
            )
            plain = (
                f"ledger batch {batch_id} cannot be undone because later batch(es) changed its rows: {named}. "
                f"Undo the later batch(es) first, newest first: {undo_first}."
            )
        else:
            plain = f"ledger batch {batch_id} cannot be undone because its rows were changed outside any ledger batch."
        raise LedgerDriftError(
            f"{plain} Drifted rows: {pks}; drifted_rows={drifted!r}",
            drifted_rows=drifted,
        )

    undo_plan = LedgerPlan(
        op="ledger.undo",
        selector={"target_batch_id": batch_id},
        reason=reason or f"undo {batch_id}",
        rows=reverse_rows,
    )

    if not commit:
        return canonical_mutation_envelope(
            dry_run=True,
            would_change=len(batch_rows),
            plan_hash=undo_plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=f"finance_cli ledger undo {batch_id} --commit",
            extra={"target_batch_id": batch_id, "op": "ledger.undo", "rows": preview_rows},
        )

    if actor not in ("user", "agent", "system"):
        raise ValueError(f"invalid actor {actor!r}")
    backup_path_str = resolve_backup(conn, reuse_backup_minutes)
    undo_batch_id = f"batch_{uuid4().hex[:12]}"
    conn.execute("SAVEPOINT ledger_guard_undo")
    try:
        conn.execute("PRAGMA defer_foreign_keys = ON")
        for r in reverse_rows:
            _apply_row(conn, r.table_name, r.row_pk, r.old, r.new, undo_plan.hash)
        for table in dict.fromkeys(r.table_name for r in reverse_rows):
            violations = conn.execute(f"PRAGMA foreign_key_check({_quote(table)})").fetchall()
            if violations:
                first = violations[0]
                try:
                    rowid_val = first["rowid"]  # type: ignore[index]
                except Exception:
                    rowid_val = first[1]  # type: ignore[index]
                raise ValueError(f"foreign key violation undoing ledger batch {batch_id}: table {table} rowid {rowid_val}")
        conn.execute(
            """
            INSERT INTO ledger_batches (id, op, surface, actor, reason, selector_json, plan_hash, rows_changed, backup_path, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'committed')
            """,
            (
                undo_batch_id,
                "ledger.undo",
                surface,
                actor,
                str(undo_plan.reason).strip(),
                json.dumps(undo_plan.selector, sort_keys=True),
                undo_plan.hash,
                len(reverse_rows),
                str(backup_path_str),
            ),
        )
        for idx, r in enumerate(reverse_rows):
            conn.execute(
                """
                INSERT INTO ledger_batch_rows (id, batch_id, table_name, row_pk, old_json, new_json, seq)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"{undo_batch_id}:{idx}",
                    undo_batch_id,
                    r.table_name,
                    str(r.row_pk),
                    json.dumps(r.old, sort_keys=True) if r.old is not None else None,
                    json.dumps(r.new, sort_keys=True) if r.new is not None else None,
                    idx,
                ),
            )
        conn.execute(
            "UPDATE ledger_batches SET status = 'undone', undone_by = ? WHERE id = ?",
            (undo_batch_id, batch_id),
        )
        conn.execute("RELEASE ledger_guard_undo")
    except Exception:
        try:
            conn.execute("ROLLBACK TO SAVEPOINT ledger_guard_undo")
            conn.execute("RELEASE ledger_guard_undo")
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
        raise
    try:
        conn.commit()
    except Exception:
        pass
    return canonical_mutation_envelope(
        dry_run=False,
        would_change=len(batch_rows),
        plan_hash=undo_plan.hash,
        batch_id=undo_batch_id,
        backup_path=str(backup_path_str),
        next_command=f"finance_cli ledger show {undo_batch_id}",
        extra={"target_batch_id": batch_id, "op": "ledger.undo", "rows": preview_rows},
    )


def prune_old_batch_payloads(conn: sqlite3.Connection, *, retention_days: int = 400) -> int:
    cur = conn.execute(
        """
        DELETE FROM ledger_batch_rows
         WHERE batch_id IN (
            SELECT id FROM ledger_batches WHERE created_at < datetime('now', ?)
         )
        """,
        (f"-{int(retention_days)} days",),
    )
    count = int(cur.rowcount or 0)
    try:
        conn.commit()
    except Exception:
        pass
    return count
