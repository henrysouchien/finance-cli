"""Replay a ``cashnerd replication compare --delta-out`` delta into the record ledger.

The delta is the local ledger's work product that the record ledger lacks
(``local_only_batches``, ``edits_pending``, ``overlap_candidates``; shape owned by
``finance_cli.local_runtime.replication``). Replay re-imports each pdf batch
through the real statement importer (``importers.pdf.import_extracted_statement``
with the batch's own hashes, so the dedupe keys come out identical; the importer's
dry run is the oracle for whether a batch can land), carries the local rows' edit
fields onto the re-imported rows, and replays field edits onto common rows by key
when the row still matches the delta's remote snapshot. Every write is a
``ledger_guard`` batch: one per replayed import batch, one for the edit set, each
undoable with ``ledger undo``; the whole commit is one transaction. An overlap
candidate (a replayed row that may be a record-ledger row under another key) is
never counted twice and never merged without an explicit decision: an undecided
row is imported inactive (``inactive_reason='user'``) with one replay-owned note
line ``overlap_pending:<remote_key>`` per candidate, written in the import
transaction. ``compare`` lists those markers as unresolved overlaps
(``replay_markers.overlap_pending_keys``) until ``--accept-overlap``
or ``--reject-overlap`` resolves them, from the original delta or a fresh one.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import db as _db
from .dedup import inheritance_for, provider_identity_transfer
from .exceptions import ValidationError
from .importers.pdf import ExtractResult, _backend_from_bank_parser, batch_key_prefix, batch_namespace_where, classify_statement_row, import_extracted_statement
from .ledger_guard import STALE_PLAN, LedgerPlan, LedgerRowChange, apply_rows, canonical_mutation_envelope, preview_plan, record_batch, resolve_backup
from .plaid_client import REACTIVATION_BLOCKING_REASONS
from .replay_markers import SUPERSEDED_FIELDS, active_successors, overlap_pending_keys, strip_overlap_pending
from .use_type_plan import build_use_type_plan, make_decision

BATCH_OP = "ledger.replay-delta.batch"
EDITS_OP = "ledger.replay-delta.edits"
_DELTA_SECTIONS = ("local_only_batches", "edits_pending", "overlap_candidates")
# The delta's edit fields are replication._TXN_EDIT_FIELDS; the lifecycle pair rides with is_active.
_LIFECYCLE = ("inactive_reason", "removed_at")
# What replay lands from a delta row: the importer's columns and the local edits `_carry_changes` carries. Every
# other local column (is_reviewed, project_id, ...) lands at the record ledger's default.
_IMPORTED_COLUMNS = ("id", "account_id", "dedupe_key", "date", "description", "amount_cents")
_CARRIED_COLUMNS = ("use_type", "notes", "memo")
_HASH_VOLATILE = frozenset({"removed_at"})  # a commit-time stamp; excluded from the plan hash, still applied
_ROW_VOLATILE = frozenset({"id", "created_at", "updated_at", "category_rule_id", "idempotency_key"})
_BATCH_PROVENANCE = (
    "id", "file_path", "statement_period", "created_at", "ai_raw_output_json", "ai_validation_json", "ai_model",
    "ai_prompt_version", "ai_prompt_hash", "statement_total_cents", "extracted_total_cents", "total_charges_cents",
    "total_payments_cents", "new_balance_cents", "expected_transaction_count", "opening_balance_cents",
    "tieout_method", "tieout_json", "reconcile_status",
)


class RecordLedgerTargetError(ValidationError):
    """The DB this command would write is not a pinned, populated, tenant-marked ledger."""

    error_code = "replay_target_refused"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.next_steps = [
            "export FINANCE_CLI_DB=<record ledger finance.db>  (or FINANCE_CLI_DATA_DIR=<its directory>)",
            "finance_cli db status",
        ]


def _delta_replica_tenant(delta: Mapping[str, Any]) -> str:
    """The tenant of the replica a delta was compared against (``compare`` writes ``replica.tenant_id``)."""
    replica = delta.get("replica")
    tenant = replica.get("tenant_id") if isinstance(replica, Mapping) else None
    if tenant is None or not str(tenant).strip():
        raise ValidationError(
            "replay-delta refused: the delta does not name the tenant of the replica it was compared against; "
            "re-run `cashnerd replication compare --delta-out` and replay the new delta"
        )
    return str(tenant)


def _refuse_other_tenant(where: str, tenant: str, delta_tenant: str) -> None:
    if tenant != delta_tenant:
        raise RecordLedgerTargetError(
            f"replay-delta refused: {where} belongs to tenant {tenant}, but the delta was compared against tenant "
            f"{delta_tenant}'s replica; it is not this delta's record ledger"
        )


def check_record_ledger_target(
    *, delta: Mapping[str, Any], db_path: Path | str | None = None, conn: sqlite3.Connection | None = None
) -> dict[str, Any]:
    """Refuse to replay ``delta`` into anything but its record ledger (data-integrity invariant).

    Called before the CLI's migrate-on-open (``__main__``, with ``db_path``) and by the handler (with ``conn``,
    the MCP path). A ledger qualifies when it is explicitly pinned (``FINANCE_CLI_DB``/``FINANCE_CLI_DATA_DIR``,
    never the platform-default directory such as ``~/Library/Application Support/finance_cli``), exists, holds
    transactions and carries the tenant marker of the replica the delta was compared against (read from the replica
    ledger itself, not taken from the replication ``storage_id``).
    The probe is read-only: a refused DB is left byte-identical.
    """
    delta_tenant = _delta_replica_tenant(delta)
    if conn is not None:
        connected = _db._connected_main_db_path(conn)
        resolved = Path(str(connected)).expanduser().resolve() if connected else Path(_db._effective_get_db_path()).expanduser().resolve()
        env_source = _db._resolve_env_source()  # reported only: the connection is the caller's pinned target (MCP user scope)
    else:
        resolved = Path(db_path if db_path is not None else _db._effective_get_db_path()).expanduser().resolve()
        env_source = _db._resolve_env_source()
    platform_dir = Path(_db._effective_platform_data_dir()).expanduser().resolve()
    target: dict[str, Any] = {"db_path": str(resolved), "storage_mode": "local", "env_source": env_source}
    if conn is None and env_source == "platform_default":
        raise RecordLedgerTargetError(
            f"replay-delta refused: no ledger is pinned (FINANCE_CLI_DB/FINANCE_CLI_DATA_DIR unset); the default DB "
            f"{resolved} is never the record ledger"
        )
    under_platform = resolved.parent == platform_dir or platform_dir in resolved.parents
    if not under_platform and str(resolved).lower().startswith(str(platform_dir).lower() + "/"):
        variant = Path(str(resolved)[: len(str(platform_dir))])
        try:
            under_platform = variant.exists() and platform_dir.exists() and platform_dir.samefile(variant)
        except OSError:
            under_platform = False
    if under_platform:
        raise RecordLedgerTargetError(
            f"replay-delta refused: {resolved} is the platform-default directory (a legacy or scratch DB), not the record ledger"
        )
    if not resolved.is_file() or resolved.stat().st_size == 0:
        raise RecordLedgerTargetError(f"replay-delta refused: no ledger at {resolved}; replay never creates one")
    if conn is not None:
        facts = _db.ledger_facts(conn)
    else:
        try:
            facts = _db.probe_ledger(resolved)
        except Exception as exc:
            raise RecordLedgerTargetError(
                f"replay-delta refused: cannot read a ledger at {resolved} ({type(exc).__name__}); it is not the record ledger"
            ) from exc
    txn_total, tenant = facts.txn_total, facts.tenant_id
    target.update(txn_total=txn_total, tenant_id=tenant)
    if txn_total == 0:
        raise RecordLedgerTargetError(f"replay-delta refused: {resolved} holds no transactions; it is not the record ledger")
    if tenant is None:
        raise RecordLedgerTargetError(f"replay-delta refused: {resolved} has no tenant marker; it is not the record ledger")
    _refuse_other_tenant(str(resolved), tenant, delta_tenant)
    return target


def load_delta(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    except OSError as exc:
        raise ValidationError(f"Cannot read delta file {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ValidationError(f"Delta file {path} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict) or not all(isinstance(payload.get(k), list) for k in _DELTA_SECTIONS):
        raise ValidationError(
            f"Delta file {path} is not a `cashnerd replication compare --delta-out` report "
            f"(needs lists {', '.join(_DELTA_SECTIONS)})"
        )
    return payload


def _overlap_marked(notes: Any, keys: Iterable[str]) -> str:
    """``notes`` with exactly one ``overlap_pending:<remote_key>`` line per key (the replay's quarantine marker)."""
    base = strip_overlap_pending(notes)
    return "\n".join([*([base] if base else []), *(f"overlap_pending:{key}" for key in keys)])


def _with_note(notes: Any, text: str) -> str:
    base = strip_overlap_pending(notes)
    return f"{base} | {text}" if base else text


def parse_overlap_decisions(accept: Iterable[str], reject: Iterable[str]) -> tuple[dict[str, tuple[str | None, str]], set[str]]:
    """``--accept-overlap LOCAL_KEY[=REMOTE_KEY[:keep-remote]]`` / ``--reject-overlap LOCAL_KEY``.

    Returns (local key -> (remote key or None, survivor ``local``|``remote``), reject set). Accept keeps the
    replayed local row and retires the remote row as dedup; ``:keep-remote`` keeps the remote row instead.
    """
    accepted: dict[str, tuple[str | None, str]] = {}
    for item in accept:
        local_key, sep, remote_key = str(item).partition("=")
        local_key = local_key.strip()
        if not local_key:
            raise ValidationError("--accept-overlap needs a local key")
        remote = remote_key.strip() if sep else ""
        survivor = "local"
        if remote.endswith(":keep-remote"):
            remote, survivor = remote[: -len(":keep-remote")].strip(), "remote"
            if not remote:
                raise ValidationError(f"--accept-overlap {item}: :keep-remote needs the remote key (LOCAL_KEY=REMOTE_KEY:keep-remote)")
        decision = (remote or None, survivor)
        if local_key in accepted and accepted[local_key] != decision:
            raise ValidationError(f"overlap {local_key} accepted twice with different decisions")
        accepted[local_key] = decision
    rejected = {str(k).strip() for k in reject if str(k).strip()}
    both = sorted(set(accepted) & rejected)
    if both:
        raise ValidationError(f"overlap {both[0]} is both accepted and rejected")
    return accepted, rejected


# ---------------------------------------------------------------------------
# Row lookup by the delta's key convention (replay_markers.txn_key)
# ---------------------------------------------------------------------------


def _columns(conn: sqlite3.Connection, table: str) -> list[str]:
    return [str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]


def _find_by_key(conn: sqlite3.Connection, key: str, columns: set[str]) -> dict[str, Any] | None:
    """Row for a delta key: ``dedupe_key``, else ``plaid_txn_id``, else ``id:<id>``."""
    if key.startswith("id:"):
        row = conn.execute("SELECT * FROM transactions WHERE id = ?", (key[3:],)).fetchone()
        return dict(row) if row is not None else None
    for column in ("dedupe_key", "plaid_txn_id"):
        if column in columns:
            row = conn.execute(f"SELECT * FROM transactions WHERE {column} = ?", (key,)).fetchone()
            if row is not None:
                return dict(row)
    return None


def _category_ids(conn: sqlite3.Connection) -> set[str]:
    return {str(r[0]) for r in conn.execute("SELECT id FROM categories")}


def parse_category_adds(conn: sqlite3.Connection, items: Iterable[str]) -> list[LedgerRowChange]:
    """``--add-category LOCAL_ID=NAME`` → category rows created on the record ledger under the LOCAL id.

    `compare` matches transactions' categories by id, so convergence (`edits_pending = 0`) needs the record
    ledger to carry the local id; the delta has the id, the operator supplies the name (`cat list` locally).
    The rows ride in the first replayed batch whose rows carry the category, else in the edit set's ledger batch, so
    `ledger undo` (newest batch first) removes them after the rows that reference them.
    """
    rows: list[LedgerRowChange] = []
    seen: dict[str, str] = {}
    for item in items:
        local_id, sep, name = str(item).partition("=")
        local_id, name = local_id.strip(), name.strip()
        if not sep or not local_id or not name:
            raise ValidationError(f"--add-category needs LOCAL_ID=NAME (got {item!r})")
        if local_id in seen:
            if seen[local_id] != name:
                raise ValidationError(f"--add-category {local_id} given twice with different names")
            continue
        if conn.execute("SELECT 1 FROM categories WHERE id = ?", (local_id,)).fetchone() is not None:
            raise ValidationError(f"--add-category {local_id}: that id already exists in the record ledger; it needs no mapping")
        clash = conn.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()
        if clash is not None:
            raise ValidationError(
                f"--add-category {local_id}: a category named {name!r} already exists as {clash[0]}; "
                f"category names are unique, so give {local_id} a name the record ledger does not use"
            )
        seen[local_id] = name
        rows.append(LedgerRowChange(table_name="categories", row_pk=local_id, old=None, new={"id": local_id, "name": name, "parent_id": None, "is_system": 0}))
    return rows


def _is_split_row(row: Mapping[str, Any]) -> bool:
    return bool(row.get("split_group_id")) or row.get("parent_transaction_id") is not None or row.get("inactive_reason") == "split_parent"


def _has_split_children(conn: sqlite3.Connection, txn_id: str) -> bool:
    return conn.execute("SELECT 1 FROM transactions WHERE parent_transaction_id = ? LIMIT 1", (txn_id,)).fetchone() is not None


def _split_family(conn: sqlite3.Connection, row: Mapping[str, Any]) -> bool:
    return _is_split_row(row) or _has_split_children(conn, str(row["id"]))


def _transfer_linked(conn: sqlite3.Connection, txn_id: str) -> str | None:
    """Any link that is not rejected protects the row (the cross-format dedup rule, dedup.apply protections)."""
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'transfer_links'").fetchone() is None:
        return None
    row = conn.execute(
        "SELECT id FROM transfer_links WHERE status != 'rejected' AND (leg_a_txn_id = ? OR leg_b_txn_id = ?) ORDER BY id LIMIT 1",
        (txn_id, txn_id),
    ).fetchone()
    return None if row is None else str(row[0])


# ---------------------------------------------------------------------------
# Batches
# ---------------------------------------------------------------------------


@dataclass
class BatchPlan:
    batch: dict[str, Any]
    status: str  # replay | present | blocked
    reason: str | None = None
    batch_id: str | None = None
    rows: list[dict[str, Any]] = field(default_factory=list)  # local rows ordered by idx
    missing_keys: list[str] = field(default_factory=list)
    carry_conflicts: list[dict[str, Any]] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        batch = self.batch
        out = {
            "id": batch.get("id"),
            "batch_id": self.batch_id,
            "status": self.status,
            "reason": self.reason,
            "source_type": batch.get("source_type"),
            "bank_parser": batch.get("bank_parser"),
            "section_key": batch.get("section_key"),
            "file_hash_sha256": batch.get("file_hash_sha256"),
            "extracted_count": batch.get("extracted_count"),
            "transactions": len(self.rows),
        }
        if self.missing_keys:
            out["missing_keys"] = len(self.missing_keys)
        if self.carry_conflicts:
            out["carry_conflicts"] = self.carry_conflicts
        return out

    def hash_rows(self) -> list[LedgerRowChange]:
        """What the commit will insert, for the plan hash: every delta row minus volatile columns."""
        return [
            LedgerRowChange(
                table_name="transactions",
                row_pk=str(row.get("dedupe_key")),
                old=None,
                new={k: v for k, v in sorted(row.items()) if k not in _ROW_VOLATILE},
            )
            for row in self.rows
        ] + [
            LedgerRowChange(
                table_name="import_batches",
                row_pk=str(self.batch.get("id")),
                old=None,
                new={k: self.batch.get(k) for k in ("file_hash_sha256", "content_hash_sha256", "bank_parser", "section_key", "account_id")},
            )
        ]


def _extracted_for(batch: Mapping[str, Any], rows: list[dict[str, Any]]) -> ExtractResult:
    section_key = str(batch.get("section_key") or "").strip() or None
    section_pages = None
    raw_pages = batch.get("section_pages")
    if section_key and raw_pages:
        try:
            pages = sorted({int(p) for p in json.loads(raw_pages)}) if isinstance(raw_pages, str) else sorted({int(p) for p in raw_pages})
        except (TypeError, ValueError):
            pages = []
        if pages and "p" + "-".join(str(p) for p in pages) == section_key:
            section_pages = pages
    return ExtractResult(
        transactions=[
            {
                "date": row.get("date"),
                "description": row.get("description"),
                "amount_cents": row.get("amount_cents"),
                "is_payment": row.get("is_payment"),
            }
            for row in rows
        ],
        extracted_total_cents=int(batch.get("extracted_total_cents") or 0),
        reconciled=str(batch.get("reconcile_status") or "") == "matched",
        warnings=[],
        statement_total_cents=batch.get("statement_total_cents"),
        total_charges_cents=batch.get("total_charges_cents"),
        total_payments_cents=batch.get("total_payments_cents"),
        expected_transaction_count=batch.get("expected_transaction_count"),
        opening_balance_cents=batch.get("opening_balance_cents"),
        reconcile_status=batch.get("reconcile_status"),
        section_key=section_key,
        section_pages=section_pages,
    )


def _import_call(conn: sqlite3.Connection, plan: BatchPlan, *, dry_run: bool, rules_path: Path | None) -> dict[str, Any]:
    batch = plan.batch
    provenance = {k: batch[k] for k in _BATCH_PROVENANCE if k in batch and batch[k] is not None}
    provenance.pop("id", None)
    if plan.batch_id:
        provenance["id"] = plan.batch_id
    return import_extracted_statement(  # type: ignore[return-value]
        conn,
        _extracted_for(batch, plan.rows),
        Path(str(batch.get("file_path") or f"replayed:{batch.get('id')}")),
        str(batch.get("bank_parser") or ""),
        account_id=str(batch.get("account_id") or plan.rows[0]["account_id"]),
        dry_run=dry_run,
        auto_commit=False,
        rules_path=rules_path,
        file_hash=str(batch["file_hash_sha256"]),
        content_hash=batch.get("content_hash_sha256"),
        batch_columns=provenance,
        # The rows carry the other ledger's own rule decisions, and `replay_batch` records the batch.
        ledger_batch=False,
    )


def plan_batch(
    conn: sqlite3.Connection, batch: Mapping[str, Any], *, category_ids: set[str], earlier: Iterable[BatchPlan]
) -> BatchPlan:
    """Plan one batch against the ledger. ``earlier`` are this delta's batches planned before it: the dry-run
    probe cannot see their imports, so a content hash one of them imports is checked here with the importer's
    own match (same ``content_hash_sha256``, stored ``bank_parser`` equal to this backend or under ``backend:``)."""
    batch = dict(batch)
    rows = list(batch.get("transactions") or [])
    if batch.get("source_type") != "pdf" or not batch.get("file_hash_sha256"):
        return BatchPlan(batch, "blocked", "not a pdf batch with a file hash; the delta carries no rows for it")
    if not rows:
        return BatchPlan(batch, "blocked", "the delta carries no transactions for this batch")
    prefix = batch_key_prefix(batch.get("bank_parser"), batch["file_hash_sha256"], batch.get("section_key"))
    by_idx: dict[int, dict[str, Any]] = {}
    for row in rows:
        key = str(row.get("dedupe_key") or "")
        suffix = key[len(prefix):] if key.startswith(prefix) else ""
        if not suffix.isdigit() or int(suffix) in by_idx:
            return BatchPlan(batch, "blocked", f"row key {key!r} is not {prefix}<idx> or repeats an index")
        by_idx[int(suffix)] = row
    ordered = [by_idx[i] for i in sorted(by_idx)]
    if sorted(by_idx) != list(range(len(ordered))):
        gaps = [i for i in range(max(by_idx) + 1) if i not in by_idx]
        return BatchPlan(batch, "blocked", f"row indices have gaps ({gaps[:5]}); the importer cannot reproduce the keys", rows=ordered)
    split = [str(r.get("dedupe_key")) for r in ordered if _is_split_row(r)]
    if split:
        # Split children carry `split:` keys outside the batch namespace; re-importing the parent alone
        # would drop the amount. Owners of the split invariant: categorizer.py / rulings.py.
        return BatchPlan(batch, "blocked", f"{len(split)} row(s) belong to a split family ({split[0]}); replay the split by hand", rows=ordered)
    account_ids = {str(r.get("account_id") or "") for r in ordered} | {str(batch.get("account_id") or "")}
    account_ids.discard("")
    if len(account_ids) != 1:
        return BatchPlan(batch, "blocked", f"rows name {len(account_ids)} accounts; one account per batch", rows=ordered)
    account_id = next(iter(account_ids))
    if conn.execute("SELECT 1 FROM accounts WHERE id = ?", (account_id,)).fetchone() is None:
        return BatchPlan(batch, "blocked", f"account {account_id} does not exist in the record ledger", rows=ordered)
    plan = BatchPlan(batch, "replay", rows=ordered)
    where, params = batch_namespace_where(prefix)
    present_keys = {str(r[0]) for r in conn.execute(f"SELECT dedupe_key FROM transactions WHERE {where}", params)}
    local_id = str(batch.get("id") or "")
    id_taken = bool(batch.get("id_collision")) or (
        local_id and conn.execute("SELECT 1 FROM import_batches WHERE id = ?", (local_id,)).fetchone() is not None
    )
    plan.batch_id = None if id_taken or not local_id else local_id
    # The importer decides whether this batch can land (file hash, content hash, whole-file vs section).
    probe = _import_call(conn, plan, dry_run=True, rules_path=None)
    if probe.get("already_imported"):
        plan.missing_keys = [str(r["dedupe_key"]) for r in ordered if str(r["dedupe_key"]) not in present_keys]
        if plan.missing_keys:
            plan.status = "blocked"
            plan.reason = f"importer refuses it ({', '.join(str(w) for w in probe.get('warnings') or [])}) and {len(plan.missing_keys)} of its rows are missing"
        else:
            plan.status = "present"
            same = conn.execute(
                "SELECT id FROM import_batches WHERE file_hash_sha256 = ? AND IFNULL(section_key, '') = ? ORDER BY created_at LIMIT 1",
                (batch["file_hash_sha256"], str(batch.get("section_key") or "").strip()),
            ).fetchone()
            plan.batch_id = str(same[0]) if same is not None else None
        return plan
    content_hash = batch.get("content_hash_sha256")
    backend = _backend_from_bank_parser(str(batch.get("bank_parser") or ""))
    first = next(
        (
            p for p in earlier
            if p.status == "replay" and content_hash and p.batch.get("content_hash_sha256") == content_hash
            and (str(p.batch.get("bank_parser") or "") == backend or str(p.batch.get("bank_parser") or "").startswith(f"{backend}:"))
        ),
        None,
    )
    if first is not None:
        plan.status = "blocked"
        plan.reason = f"duplicate_content_hash_in_delta: batch {first.batch.get('id')} in this delta imports content hash {content_hash} first; the importer refuses the second"
        return plan
    if int(probe.get("inserted") or 0) != len(ordered):
        plan.status = "blocked"
        plan.reason = f"importer would insert {probe.get('inserted')} of {len(ordered)} rows ({probe.get('skipped_duplicates')} duplicate keys)"
        return plan
    if present_keys:
        # Rows already live under this batch's key namespace without its import_batches row; a replay must
        # never adopt them as its own inserts (undo would delete them).
        plan.status = "blocked"
        plan.reason = f"{len(present_keys)} row(s) with this batch's keys exist without its import_batches row"
        return plan
    for row in ordered:
        cat = row.get("category_id")
        if cat and str(cat) not in category_ids:
            plan.carry_conflicts.append({"key": row.get("dedupe_key"), "field": "category_id", "why": "category_missing", "local": cat})
    return plan


def _carried_category(local: Mapping[str, Any], current: Mapping[str, Any], category_ids: set[str]) -> dict[str, Any]:
    """Category columns replay sets on an imported row; empty keeps what the importer assigned."""
    want_cat = local.get("category_id") or None
    if want_cat is not None and str(want_cat) not in category_ids:
        return {}  # reported by plan_batch as category_missing
    if want_cat != (current.get("category_id") or None) or (
        local.get("category_source") == "user" and current.get("category_source") != "user"
    ):
        # A category confirmed locally (user source) outranks what the record ledger's matcher assigned.
        return {
            "category_id": want_cat,
            "category_source": local.get("category_source"),
            "category_confidence": local.get("category_confidence"),
            "category_rule_id": None,
        }
    return {}


def _as_landed(conn: sqlite3.Connection, row: Mapping[str, Any], category_ids: set[str], rules_path: Path | None) -> dict[str, Any]:
    """A delta row as replay lands it, for planning overlap decisions on rows this commit imports: what the
    importer inserts (`classify_statement_row`, read-only) with `_carry_changes`' columns on top. Every other
    local column (is_reviewed, project_id, ...) lands at the record ledger's default."""
    landed = {k: row.get(k) for k in (*_IMPORTED_COLUMNS, *_CARRIED_COLUMNS, "is_active", *_LIFECYCLE)}
    landed.update(classify_statement_row(conn, row, rules_path=rules_path, match=True))
    landed.update(_carried_category(row, landed, category_ids))
    return landed


def _carry_changes(
    conn: sqlite3.Connection,
    plan: BatchPlan,
    *,
    txn_columns: set[str],
    category_ids: set[str],
    quarantine: Mapping[str, list[str]],
    now_str: str,
) -> list[LedgerRowChange]:
    """Local edit-field values applied onto the rows the importer just inserted, plus the overlap quarantine."""
    changes: list[LedgerRowChange] = []
    for local in plan.rows:
        key = str(local["dedupe_key"])
        current = conn.execute("SELECT * FROM transactions WHERE dedupe_key = ?", (key,)).fetchone()
        if current is None:
            raise ValueError(f"ledger changed during replay: {key} missing after import")
        current = dict(current)
        old: dict[str, Any] = {}
        new: dict[str, Any] = {}

        def carry(column: str, value: Any) -> None:
            if column in txn_columns and value != current.get(column) and not (value in (None, "") and current.get(column) in (None, "")):
                old[column] = current.get(column)
                new[column] = value

        for column in _CARRIED_COLUMNS:
            carry(column, local.get(column))
        for column, value in _carried_category(local, current, category_ids).items():
            if column in txn_columns:
                old[column] = current.get(column)
                new[column] = value
        if int(local.get("is_active") or 0) != int(current.get("is_active") or 0):
            carry("is_active", int(local.get("is_active") or 0))
            for column in _LIFECYCLE:
                carry(column, local.get(column))
        if quarantine.get(key):
            # Undecided overlap: inactive with its marker from the moment it lands, so it never counts twice.
            for column, value in (
                ("is_active", 0),
                ("inactive_reason", "user"),
                ("removed_at", now_str),
                ("notes", _overlap_marked(local.get("notes"), quarantine[key])),
            ):
                if column in txn_columns:
                    old.setdefault(column, current.get(column))
                    new[column] = value
        changed = [c for c in new if new[c] != old[c]]
        if changed:
            changes.append(LedgerRowChange(table_name="transactions", row_pk=current["id"], old={c: old[c] for c in changed}, new={c: new[c] for c in changed}))
    return changes


def replay_batch(
    conn: sqlite3.Connection,
    plan: BatchPlan,
    *,
    reason: str,
    backup_path: str,
    txn_columns: set[str],
    category_ids: set[str],
    quarantine: Mapping[str, list[str]],
    leading_rows: list[LedgerRowChange],
    rules_path: Path | None,
    actor: str,
    surface: str,
    now_str: str,
) -> dict[str, Any]:
    """Import one batch through the statement importer and record it as a ledger batch.

    ``leading_rows`` (categories this batch's rows carry, already applied) are recorded first, so undoing the
    batch deletes its rows before the category they reference.
    """
    batch = plan.batch
    report = _import_call(conn, plan, dry_run=False, rules_path=rules_path)
    inserted = int(str(report.get("inserted") or 0))
    if report.get("already_imported") or inserted != len(plan.rows):
        warnings = [str(w) for w in (report.get("warnings") or [])]
        raise ValueError(
            f"ledger changed during replay: batch {batch.get('id')} imported {inserted} of {len(plan.rows)} rows "
            f"({', '.join(warnings) or 'no warning'}); re-run preview"
        )
    new_batch = conn.execute(
        "SELECT * FROM import_batches WHERE file_hash_sha256 = ? AND bank_parser = ? AND IFNULL(section_key, '') = ? ORDER BY created_at DESC LIMIT 1",
        (batch["file_hash_sha256"], batch.get("bank_parser"), str(batch.get("section_key") or "").strip()),
    ).fetchone()
    # Carried fields and the quarantine are applied before recording so each inserted row is recorded once, in
    # its final state, inside the import transaction.
    carry = _carry_changes(conn, plan, txn_columns=txn_columns, category_ids=category_ids, quarantine=quarantine, now_str=now_str)
    apply_rows(conn, LedgerPlan(op=BATCH_OP, rows=carry))
    applied: list[Any] = [*leading_rows, LedgerRowChange(table_name="import_batches", row_pk=new_batch["id"], old=None, new=dict(new_batch))]
    for local in plan.rows:
        row = conn.execute("SELECT * FROM transactions WHERE dedupe_key = ?", (str(local["dedupe_key"]),)).fetchone()
        if row is None:
            raise ValueError(f"ledger changed during replay: {local['dedupe_key']} missing after import")
        applied.append(LedgerRowChange(table_name="transactions", row_pk=row["id"], old=None, new=dict(row)))
    ledger_plan = LedgerPlan(
        op=BATCH_OP,
        selector={
            "import_batch_id": new_batch["id"],
            "local_batch_id": batch.get("id"),
            "file_hash_sha256": batch["file_hash_sha256"],
            "categories_added": [str(r.row_pk) for r in leading_rows],
        },
        reason=reason,
        rows=applied,
    )
    batch_id = record_batch(conn, ledger_plan, applied, backup_path=backup_path, actor=actor, surface=surface)
    plan.batch_id = str(new_batch["id"])
    quarantined = sum(1 for r in plan.rows if quarantine.get(str(r["dedupe_key"])))
    return {"ledger_batch_id": batch_id, "import_batch_id": str(new_batch["id"]), "inserted": len(plan.rows), "carried": len(carry), "quarantined": quarantined}


# ---------------------------------------------------------------------------
# Edits and overlaps
# ---------------------------------------------------------------------------


@dataclass
class EditPlan:
    changes: list[LedgerRowChange]
    use_type_decisions: dict[str | None, list[str]]  # target use_type -> txn ids
    dispositions: list[dict[str, Any]]
    key_by_id: dict[str, str] = field(default_factory=dict)
    applied_fields: int = 0
    already_applied: int = 0
    conflicts: int = 0


def plan_edits(
    conn: sqlite3.Connection,
    edits: Iterable[Mapping[str, Any]],
    *,
    txn_columns: set[str],
    category_ids: set[str],
) -> EditPlan:
    plan = EditPlan([], {}, [])
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for edit in edits:
        key = str(edit.get("key") or "")
        fields = edit.get("fields") or {}
        row = _find_by_key(conn, key, txn_columns)
        if row is None:
            plan.dispositions.append({"key": key, "status": "conflict", "why": "row_missing", "fields": sorted(fields)})
            plan.conflicts += len(fields)
            continue
        plan.key_by_id[str(row["id"])] = key
        old: dict[str, Any] = {}
        new: dict[str, Any] = {}
        use_type_target: tuple[bool, Any] = (False, None)
        blocked_companion: dict[str, str] = {}

        def conflict(column: str, why: str, **extra: Any) -> None:
            plan.dispositions.append({"key": key, "field": column, "status": "conflict", "why": why, **extra})
            plan.conflicts += 1

        # category_source rides with category_id: order the pair so a blocked category blocks its source too.
        for column, values in sorted(fields.items(), key=lambda item: item[0] != "category_id"):
            if column in blocked_companion:
                conflict(column, blocked_companion[column])
                continue
            if column not in txn_columns or not isinstance(values, Mapping):
                conflict(column, "unknown_field")
                continue
            markers = overlap_pending_keys(row.get("notes"))
            if column == "is_active" and markers:
                # A quarantined overlap row changes state only through an overlap decision.
                conflict(column, "overlap_pending", remote_keys=markers)
                continue
            local, remote = values.get("local"), values.get("remote")
            current = strip_overlap_pending(row.get(column)) if column == "notes" and markers else row.get(column)
            if current == local:
                plan.dispositions.append({"key": key, "field": column, "status": "already_applied"})
                plan.already_applied += 1
                continue
            if current != remote:
                conflict(column, "remote_changed", snapshot=remote, current=current, local=local)
                if column == "category_id":
                    blocked_companion["category_source"] = "remote_changed"
                continue
            if column == "category_id" and local and str(local) not in category_ids:
                conflict(column, "category_missing", local=local)
                blocked_companion["category_source"] = "category_missing"
                continue
            if column == "is_active" and _split_family(conn, row):
                # A split family's activity is owned by its children; the delta cannot carry them.
                conflict(column, "split_family")
                continue
            if column == "is_active" and int(local or 0) == 1 and row.get("inactive_reason") in REACTIVATION_BLOCKING_REASONS:
                conflict(column, "reactivation_blocked", inactive_reason=row.get("inactive_reason"))
                continue
            if column == "is_active" and int(local or 0) == 1 and row.get("inactive_reason") == "plaid_removed":
                # Plaid removed it on the record ledger (a pending charge since posted under a new id, or cancelled);
                # the local copy is older. Reviving it would count the posted row's charge twice.
                conflict(column, "provider_removed", inactive_reason="plaid_removed")
                continue
            if column == "use_type":
                use_type_target = (True, local)
                continue
            old[column] = row.get(column)
            new[column] = _overlap_marked(local, markers) if column == "notes" and markers else local
            if column == "category_id" and "category_rule_id" in txn_columns and row.get("category_rule_id") is not None:
                old["category_rule_id"] = row.get("category_rule_id")
                new["category_rule_id"] = None
            if column == "is_active":
                # The lifecycle columns ride with is_active: a user deactivation per `txn deactivate`, a
                # reactivation clears them (only non-blocking reasons reach here).
                for lifecycle, value in (("inactive_reason", "user" if int(local or 0) == 0 else None), ("removed_at", now_str if int(local or 0) == 0 else None)):
                    if lifecycle in txn_columns:
                        old[lifecycle] = row.get(lifecycle)
                        new[lifecycle] = value
        reactivating = new.get("is_active") == 1 and int(row.get("is_active") or 0) == 0
        if use_type_target[0]:
            if reactivating or not int(row.get("is_active") or 0):
                # A reactivated row carries its use_type with the reactivation; an inactive row that stays
                # inactive is skipped by the set-use-type plan, so it is applied as a plain field here too.
                old["use_type"] = row.get("use_type")
                new["use_type"] = use_type_target[1]
            else:
                plan.use_type_decisions.setdefault(use_type_target[1], []).append(str(row["id"]))
            plan.applied_fields += 1
            plan.dispositions.append({"key": key, "field": "use_type", "status": "apply", "local": use_type_target[1]})
        for column in new:
            if column in ("category_rule_id", "use_type", *_LIFECYCLE):
                continue
            plan.applied_fields += 1
            plan.dispositions.append({"key": key, "field": column, "status": "apply", "local": new[column]})
        if new:
            plan.changes.append(LedgerRowChange(table_name="transactions", row_pk=row["id"], old=old, new=new, volatile=_HASH_VOLATILE))
    return plan


def _sequenced(first: list[LedgerRowChange], then: list[LedgerRowChange]) -> list[LedgerRowChange]:
    """One recorded change per row (``ledger_batch_rows`` is unique on batch, table, pk) for two change sets applied
    in sequence (``first``, then ``then``).

    Per column the earliest old value and the latest new value. ``then``'s rows come first, in their own order, so
    undo (newest row first) reverses them last: a survivor lets go of an adopted Plaid id before the retired row
    takes it back.
    """
    earlier = {(c.table_name, str(c.row_pk)): c for c in first}
    out: list[LedgerRowChange] = []
    for change in then:
        slot = (change.table_name, str(change.row_pk))
        prior = earlier.pop(slot, None)
        if prior is None:
            out.append(change)
            continue
        old = {**(change.old or {}), **(prior.old or {})}
        new = {**(prior.new or {}), **(change.new or {})}
        out.append(LedgerRowChange(table_name=change.table_name, row_pk=change.row_pk, old=old, new=new, volatile=prior.volatile | change.volatile))
    return out + list(earlier.values())



def _use_type_changes(conn: sqlite3.Connection, decisions: dict[str | None, list[str]], *, op: str) -> tuple[list[LedgerRowChange], list[dict[str, Any]]]:
    """use_type edits through the `txn set-use-type` plan builder (transfer-link guard, split/reviewed rows allowed)."""
    if not decisions:
        return [], []
    plan, info = build_use_type_plan(
        conn,
        op=op,
        decisions=[
            make_decision({"ids": ids}, use_type_set=True, use_type=use_type, category=None)
            for use_type, ids in sorted(decisions.items(), key=lambda item: str(item[0]))
        ],
        reason="replay",
        include_reviewed=True,
        include_splits=True,
        allow_transfer=False,
        strict_ids=True,
    )
    return list(plan.rows), list(info["skipped"])


def _with_use_type(conn: sqlite3.Connection, plan: EditPlan) -> list[LedgerRowChange]:
    """The plan's rows plus its use_type edits; a use_type the set-use-type builder skips becomes a conflict."""
    rows, skipped = _use_type_changes(conn, plan.use_type_decisions, op=EDITS_OP)
    for skip in skipped:
        plan.dispositions.append({"key": plan.key_by_id.get(str(skip["id"])), "field": "use_type", "status": "conflict", "why": skip["why"], **({"link_id": skip["link_id"]} if "link_id" in skip else {})})
        plan.conflicts += 1
        plan.applied_fields -= 1
    return _sequenced(plan.changes, rows)


def redirect_superseded(
    conn: sqlite3.Connection, entries: Iterable[Mapping[str, Any]], *, txn_columns: set[str], category_ids: set[str]
) -> tuple[EditPlan, list[dict[str, Any]]]:
    """The delta's ``superseded`` entries → field edits on each proven posted successor (REPLAY-SUPERSEDED-PENDING (iv)).

    The proof is re-checked here by its owner, ``replay_markers.active_successors``: exactly one active row must still name
    the pending id, and it must be the delta's posted row. Each field then follows the per-field rule of
    ``plan_edits`` (apply only where the successor holds the delta's snapshot); is_active and lifecycle are never carried.
    """
    redirected: list[dict[str, Any]] = []
    listing: list[dict[str, Any]] = []
    for entry in entries:
        item = {"pending_key": entry.get("pending_key"), "posted_key": entry.get("posted_key"), "evidence": entry.get("evidence")}
        pending_id = str((entry.get("evidence") or {}).get("raw_plaid_json.pending_transaction_id") or "")
        found = active_successors(conn, pending_id=pending_id).get(pending_id, []) if pending_id else []
        if len(found) != 1 or found[0]["key"] != entry.get("posted_key"):
            why = "successor_ambiguous" if len(found) > 1 else "successor_unproven"
            listing.append({**item, "status": "conflict", "why": why, "successors": sorted(s["key"] for s in found)})
            continue
        fields = {c: v for c, v in (entry.get("fields") or {}).items() if c in SUPERSEDED_FIELDS}
        listing.append({**item, "status": "redirect", "fields": sorted(fields)})
        if fields:
            redirected.append({"key": entry["posted_key"], "fields": fields})
    return plan_edits(conn, redirected, txn_columns=txn_columns, category_ids=category_ids), listing


@dataclass
class OverlapPlan:
    changes: list[LedgerRowChange]  # resolution rows for local rows already in the ledger (edit set)
    listing: list[dict[str, Any]]  # one entry per candidate, with its decision
    quarantine: dict[str, list[str]]  # rows this commit imports inactive with their markers: local key -> remote keys
    # Resolution rows for rows this commit imports, planned on the row as it will land: counted and hashed in
    # preview, never applied (the commit re-plans them on the imported rows).
    pending_changes: list[LedgerRowChange] = field(default_factory=list)


def _unquarantine(local: Mapping[str, Any], *, active: bool, note: str | None, now_str: str, txn_columns: set[str]) -> LedgerRowChange:
    """Resolve a local row's overlap: drop its markers and set the decided state (active, or retired as dedup)."""
    target: dict[str, Any] = {"is_active": 1, "inactive_reason": None, "removed_at": None} if active else {
        "is_active": 0,
        "inactive_reason": "dedup",
        "removed_at": local.get("removed_at") or now_str,
    }
    target["notes"] = _with_note(local.get("notes"), note) if note else strip_overlap_pending(local.get("notes"))
    target = {k: v for k, v in target.items() if k in txn_columns and v != local.get(k)}
    return LedgerRowChange(table_name="transactions", row_pk=local["id"], old={k: local.get(k) for k in target}, new=target, volatile=_HASH_VOLATILE)


def _merge_guard(conn: sqlite3.Connection, row: Mapping[str, Any]) -> dict[str, Any] | None:
    if _split_family(conn, row):
        return {"why": "split_family"}
    link = _transfer_linked(conn, str(row["id"]))
    return None if link is None else {"why": "transfer_link", "link_id": link}


def plan_overlaps(
    conn: sqlite3.Connection,
    candidates: Iterable[Mapping[str, Any]],
    *,
    incoming: Mapping[str, Mapping[str, Any]],
    accept: Mapping[str, tuple[str | None, str]],
    reject: set[str],
    txn_columns: set[str],
) -> OverlapPlan:
    """Overlap candidates → decisions, the import-time quarantine, and resolution rows.

    Candidates come from the original delta (local-only rows) or a fresh compare (``unresolved`` marker rows);
    ``incoming`` is the candidate rows this commit imports, as they will land (``_as_landed``). Undecided local rows are quarantined; ``reject`` keeps
    both (activates the row); accept keeps the local row and retires the remote one as dedup, the survivor
    adopting its Plaid identity (``dedup.provider_identity_transfer``), or with ``:keep-remote`` retires the
    local row. A local row with several candidates is accepted only as ``LOCAL=REMOTE``.
    """
    plan = OverlapPlan([], [], {})
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    grouped: dict[str, list[dict[str, Any]]] = {}
    for cand in candidates:
        entry = {k: cand.get(k) for k in ("local_key", "remote_key", "account_id", "date", "amount_cents")}
        grouped.setdefault(str(cand.get("local_key") or ""), []).append(entry)
    unknown = sorted((set(accept) | reject) - set(grouped))
    if unknown:
        raise ValidationError(f"overlap decision names a key that is not an overlap candidate: {unknown[0]}")
    touched_remote: set[str] = set()
    for local_key, entries in grouped.items():
        remotes = [str(e["remote_key"]) for e in entries]
        chosen, survivor = accept.get(local_key, (None, "local"))
        if local_key in reject:
            decision = "keep_both"
        elif local_key in accept:
            if chosen is None and len(remotes) > 1:
                raise ValidationError(
                    f"overlap {local_key} has {len(remotes)} remote candidates ({', '.join(remotes)}); accept it as LOCAL_KEY=REMOTE_KEY"
                )
            chosen = chosen or remotes[0]
            if chosen not in remotes:
                raise ValidationError(f"overlap {local_key}: {chosen} is not one of its remote candidates")
            decision = "merge" if survivor == "local" else "keep_remote"
        else:
            decision = "undecided"
        for entry in entries:
            entry["decision"] = decision if decision not in ("merge", "keep_remote") or entry["remote_key"] == chosen else "not_chosen"
            plan.listing.append(entry)
        local = _find_by_key(conn, local_key, txn_columns)
        pending_import = local is None and local_key in incoming
        if pending_import:
            local = dict(incoming[local_key])
            if decision != "keep_both" and int(local.get("is_active") or 0) == 1:
                plan.quarantine[local_key] = remotes
                local.update(is_active=0, inactive_reason="user", notes=_overlap_marked(local.get("notes"), remotes))
        if local is None:
            for entry in entries:
                entry["decision"] = "not_replayed"
            continue
        marked = bool(overlap_pending_keys(local.get("notes")))
        active = int(local.get("is_active") or 0) == 1
        if decision == "undecided":
            if not marked and not active:
                for entry in entries:
                    entry["decision"] = "local_inactive"
            continue
        if decision == "keep_both":
            if marked and not pending_import:
                plan.changes.append(_unquarantine(local, active=True, note=None, now_str=now_str, txn_columns=txn_columns))
            continue
        entry = next(e for e in entries if e["remote_key"] == chosen)
        entry["survivor"] = "local" if decision == "merge" else "remote"
        remote = _find_by_key(conn, str(chosen), txn_columns)
        # After an accept the survivor holds the remote row's Plaid id, so a plaid_txn_id key resolves to it.
        adopted = remote is not None and not pending_import and str(remote["id"]) == str(local["id"])
        if decision == "merge" and (adopted or (remote is not None and not marked and active and remote.get("inactive_reason") == "dedup")):
            entry["decision"] = "already_merged"
            continue
        if decision == "keep_remote" and not marked and not active and local.get("inactive_reason") == "dedup":
            entry["decision"] = "already_merged"
            continue
        # Guards run in preview too (the remote side and rows already present), so the previewed decision is the
        # committed one. A guarded row stays quarantined and listed.
        if remote is None:
            entry.update(decision="conflict", why="remote_row_missing")
            continue
        if int(remote.get("is_active") or 0) != 1:
            entry.update(decision="conflict", why="remote_inactive", remote_inactive_reason=remote.get("inactive_reason"))
            continue
        guard = _merge_guard(conn, remote) or (None if pending_import else _merge_guard(conn, local))
        if guard is not None:
            entry.update(decision="conflict", **guard)
            continue
        if not marked and not active:
            entry.update(decision="conflict", why="local_inactive", local_inactive_reason=local.get("inactive_reason"))
            continue
        if str(remote["id"]) in touched_remote:
            entry.update(decision="conflict", why="remote_already_decided")
            continue
        touched_remote.add(str(remote["id"]))
        if decision == "merge":
            try:
                retired_new, survivor_new = provider_identity_transfer(local, remote)
            except ValueError as exc:
                entry.update(decision="conflict", why="survivor_has_plaid_id", detail=str(exc))
                continue
            entry["adopts"] = sorted(survivor_new)
            resolution = plan.pending_changes if pending_import else plan.changes
            if pending_import:
                entry["pending_import"] = True
            # The retired row first: it releases plaid_txn_id (UNIQUE) before the survivor adopts it, and undo
            # (newest row first) gives it back after the survivor lets go.
            retire = {
                "is_active": 0,
                "inactive_reason": "dedup",
                "removed_at": now_str,
                "notes": _with_note(remote.get("notes"), f"cross-format-dedup: kept {local['id']} ({local.get('source') or 'local'})"),
                **retired_new,
            }
            retire = {k: v for k, v in retire.items() if k in txn_columns}
            resolution.append(LedgerRowChange(table_name="transactions", row_pk=remote["id"], old={k: remote.get(k) for k in retire}, new=retire, volatile=_HASH_VOLATILE))
            keep = _unquarantine(local, active=True, note=None, now_str=now_str, txn_columns=txn_columns)
            keep.old = {**(keep.old or {}), **{k: local.get(k) for k in survivor_new}}
            keep.new = {**(keep.new or {}), **survivor_new}
            if keep.new:
                resolution.append(keep)
            # A row this commit imports gets its ledger id from the importer, so preview names the survivor by
            # its dedupe key (which the import keeps); the commit re-plan reports the id.
            if pending_import:
                entry["kept_key"] = local_key
            else:
                entry["kept"] = local["id"]
            continue
        resolution = plan.pending_changes if pending_import else plan.changes
        if pending_import:
            entry["pending_import"] = True
        inherited = inheritance_for(remote, {**local, "notes": strip_overlap_pending(local.get("notes"))})
        if inherited:
            resolution.append(LedgerRowChange(table_name="transactions", row_pk=remote["id"], old={k: remote.get(k) for k in inherited}, new=dict(inherited)))
        reason_text = f"cross-format-dedup: kept {remote['id']} ({remote.get('source') or 'remote'})"
        resolution.append(_unquarantine(local, active=False, note=reason_text, now_str=now_str, txn_columns=txn_columns))
        entry["kept"] = remote["id"]
        entry["inherited"] = sorted(inherited)
    return plan


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def _overlap_summary(overlaps: OverlapPlan, *, quarantined_on_import: Mapping[str, list[str]]) -> dict[str, Any]:
    """Decision counts; ``unresolved`` are the candidates whose local row stays quarantined (or, for a row a
    pre-quarantine replay left active, still undecided). ``quarantined_on_import`` is the import-time plan's
    quarantine: after the import the re-planned overlaps find those rows in the ledger and quarantine nothing."""
    listing = overlaps.listing
    count = lambda *names: sum(1 for e in listing if e["decision"] in names)  # noqa: E731
    return {
        "candidates": listing,
        "unresolved": [{"local_key": e["local_key"], "remote_key": e["remote_key"], "why": e.get("why") or e["decision"]} for e in listing if e["decision"] in ("undecided", "conflict")],
        "undecided": count("undecided"),
        "conflict": count("conflict"),
        "merge": count("merge"),
        "keep_remote": count("keep_remote"),
        "keep_both": count("keep_both"),
        "already_merged": count("already_merged"),
        "quarantined_on_import": sorted(quarantined_on_import),
    }


def replay_delta(
    conn: sqlite3.Connection,
    delta: Mapping[str, Any],
    *,
    commit: bool,
    reason: str | None,
    accept_overlap: Iterable[str] = (),
    reject_overlap: Iterable[str] = (),
    add_category: Iterable[str] = (),
    expect_plan: str | None = None,
    rules_path: Path | None = None,
    actor: str = "agent",
    surface: str = "cli",
    reuse_backup_minutes: int = 10,
) -> dict[str, Any]:
    target = check_record_ledger_target(delta=delta, conn=conn)
    txn_columns = set(_columns(conn, "transactions"))
    category_rows = parse_category_adds(conn, add_category)
    category_ids = _category_ids(conn) | {str(r.row_pk) for r in category_rows}
    accept, reject = parse_overlap_decisions(accept_overlap, reject_overlap)

    batch_plans: list[BatchPlan] = []
    for b in delta["local_only_batches"]:
        batch_plans.append(plan_batch(conn, b, category_ids=category_ids, earlier=batch_plans))
    to_replay = [p for p in batch_plans if p.status == "replay"]
    # Only overlap candidates are planned as they land (the matcher runs once per such row).
    candidate_keys = {str(c.get("local_key") or "") for c in delta["overlap_candidates"]}
    incoming = {
        str(r["dedupe_key"]): _as_landed(conn, r, category_ids, rules_path)
        for p in to_replay
        for r in p.rows
        if str(r["dedupe_key"]) in candidate_keys
    }
    edit_plan = plan_edits(conn, delta["edits_pending"], txn_columns=txn_columns, category_ids=category_ids)
    superseded_plan, superseded_listing = redirect_superseded(conn, delta.get("superseded") or [], txn_columns=txn_columns, category_ids=category_ids)
    edits_rows = _sequenced(_with_use_type(conn, edit_plan), _with_use_type(conn, superseded_plan))
    # Rows this commit imports are judged as they will land (quarantined unless rejected); their resolution rows
    # are built after the import, so preview lists the decision and counts it.
    overlaps = plan_overlaps(conn, delta["overlap_candidates"], incoming=incoming, accept=accept, reject=reject, txn_columns=txn_columns)
    would_insert = sum(len(p.rows) for p in to_replay)

    # Plan hash: the rows each batch will insert and which of them land quarantined, the edit rows and every
    # overlap decision, so a stale or altered preview is refused at commit.
    hash_plan = LedgerPlan(
        op="ledger.replay-delta",
        selector={"accept_overlap": {k: list(v) for k, v in sorted(accept.items())}, "reject_overlap": sorted(reject)},
        reason=reason,
        rows=[row for p in to_replay for row in p.hash_rows()]
        + edits_rows
        + overlaps.changes
        + overlaps.pending_changes
        + [
            LedgerRowChange(table_name="overlap", row_pk=f"{e['local_key']}={e['remote_key']}", old=None, new={"decision": e["decision"], "survivor": e.get("survivor")})
            for e in overlaps.listing
        ]
        + [LedgerRowChange(table_name="overlap_quarantine", row_pk=k, old=None, new={"remote_keys": v}) for k, v in sorted(overlaps.quarantine.items())]
        + [LedgerRowChange(table_name="superseded", row_pk=str(e["pending_key"]), old=None, new={"posted_key": e["posted_key"], "status": e["status"]}) for e in superseded_listing]
        + category_rows,
    )
    missing_categories = sorted(
        {str(d["local"]) for p in (edit_plan, superseded_plan) for d in p.dispositions if d.get("why") == "category_missing" and d.get("local")}
        | {str(c["local"]) for p in batch_plans for c in p.carry_conflicts if c.get("local")}
    )
    summary = {
        "target": target,
        "missing_categories": [
            {
                "local_id": local_id,
                "next": f'--add-category {local_id}="<its local name>" (created here under the local id, so compare converges)',
            }
            for local_id in missing_categories
        ],
        "categories_to_add": {str(r.row_pk): (r.new or {}).get("name") for r in category_rows},
        "batches": [p.summary() for p in batch_plans],
        "batches_to_replay": len(to_replay),
        "batches_present": sum(1 for p in batch_plans if p.status == "present"),
        "batches_blocked": sum(1 for p in batch_plans if p.status == "blocked"),
        "transactions_to_insert": would_insert,
        "edits": {
            "apply": edit_plan.applied_fields,
            "already_applied": edit_plan.already_applied,
            "conflict": edit_plan.conflicts,
            "rows": len(edits_rows),
            "dispositions": edit_plan.dispositions,
        },
        "superseded": {
            "entries": superseded_listing,
            "unproven": sum(1 for e in superseded_listing if e["status"] == "conflict"),
            "apply": superseded_plan.applied_fields,
            "already_applied": superseded_plan.already_applied,
            "conflict": superseded_plan.conflicts,
            "dispositions": superseded_plan.dispositions,
        },
        "overlaps": _overlap_summary(overlaps, quarantined_on_import=overlaps.quarantine),
    }
    resolving = len(overlaps.changes) + len(overlaps.pending_changes)
    would_change = would_insert + len(to_replay) + len(edits_rows) + resolving + len(category_rows)
    if not commit:
        return preview_plan(hash_plan, next_command="finance_cli ledger replay-delta <delta.json> --commit --reason \"...\"", extra={**summary, "would_change": would_change})
    if not reason or not str(reason).strip():
        raise ValidationError("--reason is required for --commit")
    if expect_plan is not None and expect_plan != hash_plan.hash:
        raise ValueError(STALE_PLAN)
    if would_change == 0:
        return canonical_mutation_envelope(dry_run=False, would_change=0, plan_hash=hash_plan.hash, extra={**summary, "ledger_batches": []})

    # A category is recorded in the first ledger batch whose rows carry it, else in the edit set, so undoing the
    # batches newest-first never deletes a category a remaining row still references.
    category_home: dict[str, int] = {}
    added = {str(r.row_pk) for r in category_rows}
    for index, plan in enumerate(to_replay):
        for row in plan.rows:
            cat = row.get("category_id")
            if cat and str(cat) in added:
                category_home.setdefault(str(cat), index)
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    # One backup, taken before the write transaction (ledger_guard.resolve_backup's contract), shared by
    # every ledger batch this commit records.
    backup_path = resolve_backup(conn, reuse_backup_minutes)
    ledger_batches: list[dict[str, Any]] = []
    conn.execute("SAVEPOINT ledger_replay_delta")
    try:
        # Categories first: a replayed batch row may carry one of them.
        apply_rows(conn, LedgerPlan(op=EDITS_OP, rows=category_rows))
        for index, plan in enumerate(to_replay):
            result = replay_batch(
                conn, plan, reason=str(reason), backup_path=backup_path, txn_columns=txn_columns, category_ids=category_ids,
                quarantine=overlaps.quarantine,
                leading_rows=[r for r in category_rows if category_home.get(str(r.row_pk)) == index],
                rules_path=rules_path, actor=actor, surface=surface, now_str=now_str,
            )
            ledger_batches.append({"op": BATCH_OP, **result})
        # Field edits land first; the overlap decisions are then planned on the edited rows, so a resolution
        # strips the marker from the notes the edit just wrote (only the decision owns the marker).
        apply_rows(conn, LedgerPlan(op=EDITS_OP, rows=edits_rows))
        imported = overlaps
        overlaps = plan_overlaps(conn, delta["overlap_candidates"], incoming={}, accept=accept, reject=reject, txn_columns=txn_columns)
        summary["overlaps"] = _overlap_summary(overlaps, quarantined_on_import=imported.quarantine)
        would_change += len(overlaps.changes) - len(imported.changes) - len(imported.pending_changes)
        apply_rows(conn, LedgerPlan(op=EDITS_OP, rows=overlaps.changes))
        field_rows = _sequenced(edits_rows, overlaps.changes)
        edit_categories = [r for r in category_rows if str(r.row_pk) not in category_home]
        edit_rows = edit_categories + field_rows
        if edit_rows:
            edits_plan = LedgerPlan(
                op=EDITS_OP,
                selector={"edits": len(edits_rows), "overlap_rows": len(overlaps.changes), "categories_added": [str(r.row_pk) for r in edit_categories], "accept_overlap": {k: list(v) for k, v in sorted(accept.items())}, "reject_overlap": sorted(reject)},
                reason=str(reason),
                rows=edit_rows,
            )
            batch_id = record_batch(conn, edits_plan, edit_rows, backup_path=backup_path, actor=actor, surface=surface)
            ledger_batches.append({"op": EDITS_OP, "ledger_batch_id": batch_id, "rows": len(edit_rows)})
        conn.execute("RELEASE ledger_replay_delta")
    except Exception:
        conn.rollback()
        raise
    conn.commit()
    return canonical_mutation_envelope(
        dry_run=False,
        would_change=would_change,
        plan_hash=hash_plan.hash,
        batch_id=ledger_batches[0]["ledger_batch_id"] if ledger_batches else None,
        backup_path=backup_path,
        next_command=f"finance_cli ledger undo {ledger_batches[-1]['ledger_batch_id']} --commit --reason \"...\"" if ledger_batches else None,
        extra={**summary, "ledger_batches": ledger_batches},
    )
