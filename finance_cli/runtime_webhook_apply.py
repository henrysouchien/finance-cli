"""Idempotent runtime-side apply of one queued webhook (cutover replay into a private runtime).

The edge replays ``webhook_migration_queue`` rows into the user's private runtime. Each row
carries an idempotency key; the runtime records it in ``_operation_log`` so a redelivery
that finished (retry after a lost response) is reported as ``duplicate`` instead of
being applied twice. Unfinished claims from an earlier process boot are retryable.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any, Callable

OP_TYPE = "webhook_replay"
SURFACE = "webhook"
PROCESS_BOOT_ID = uuid.uuid4().hex


def _result_is_applied(result: Any) -> bool:
    return isinstance(result, dict) and (result == {} or result.get("status") == "applied")


def key_applied(conn: sqlite3.Connection, key: str) -> bool:
    """Return whether this replay key finished, not merely whether it was claimed.

    Legacy replay rows stored ``{}``; newer rows explicitly record ``applied``.
    Any completed row wins over unfinished claims for the same key. Missing
    operation logs in older ledgers do not establish that a key was applied.
    """
    if not key or not hasattr(conn, "execute"):
        return False
    try:
        rows = conn.execute(
            """
            SELECT result_json
              FROM _operation_log
             WHERE op_type = ? AND surface = ? AND idempotency_key = ? AND status = 'success'
            """,
            (OP_TYPE, SURFACE, key),
        ).fetchall()
    except sqlite3.Error:
        return False
    return any(_result_is_applied(json.loads(row[0])) for row in rows)


def apply_idempotent(
    conn: sqlite3.Connection,
    *,
    idempotency_key: str,
    source: str,
    queue_id: int | None,
    apply: Callable[[sqlite3.Connection], dict[str, Any] | None],
) -> dict[str, Any]:
    """Claim a key before invoking handlers, which may commit their own transactions.

    A committed claim returns ``in_progress`` to concurrent requests from the same
    process boot until the handler completes. Any applied row takes precedence and
    releases stale claims in the same transaction. Otherwise all earlier-boot claims
    are released for retry, as are failed handlers. Handlers must make their own work
    idempotent. The schema constrains SQL ``status`` to success/error, so replay's
    claim state and boot identity live in ``result_json``; legacy ``{}`` success rows
    are applied.
    """

    key = str(idempotency_key or "").strip()
    if not key:
        raise ValueError("idempotency_key is required")
    if conn.in_transaction:
        raise RuntimeError("apply_idempotent requires a connection with no open transaction")

    conn.execute("BEGIN IMMEDIATE")
    try:
        rows = conn.execute(
            """
            SELECT id, result_json
              FROM _operation_log
             WHERE op_type = ? AND surface = ? AND idempotency_key = ? AND status = 'success'
            """,
            (OP_TYPE, SURFACE, key),
        ).fetchall()
        applied = False
        in_progress = False
        stale_claim_ids = []
        for row in rows:
            result = json.loads(row[1])
            if _result_is_applied(result):
                applied = True
            elif isinstance(result, dict) and result.get("status") == "started":
                if result.get("boot_id") == PROCESS_BOOT_ID:
                    in_progress = True
                else:
                    stale_claim_ids.append(row[0])
        if in_progress and not applied:
            conn.rollback()
            return {"status": "in_progress", "idempotency_key": key}
        for claim_id in stale_claim_ids:
            conn.execute("DELETE FROM _operation_log WHERE id = ?", (claim_id,))
        if applied:
            conn.commit()
            return {"status": "duplicate", "idempotency_key": key}
        cursor = conn.execute(
            """
            INSERT INTO _operation_log (
                op_type, surface, tool_name, status, started_at, finished_at,
                idempotency_key, request_json, result_json
            )
            VALUES (?, ?, ?, 'success', datetime('now'), datetime('now'), ?, ?, ?)
            """,
            (
                OP_TYPE,
                SURFACE,
                f"webhook_replay.{source}",
                key,
                json.dumps({"source": source, "queue_id": queue_id}),
                json.dumps({"status": "started", "boot_id": PROCESS_BOOT_ID}),
            ),
        )
        claim_id = cursor.lastrowid
        conn.commit()
    except BaseException:
        conn.rollback()
        raise

    try:
        result = apply(conn) or {}
        conn.execute(
            """
            UPDATE _operation_log
               SET result_json = ?, finished_at = datetime('now')
             WHERE id = ?
            """,
            (json.dumps({"status": "applied"}), claim_id),
        )
        conn.commit()
    except BaseException:
        conn.rollback()
        conn.execute("DELETE FROM _operation_log WHERE id = ?", (claim_id,))
        conn.commit()
        raise
    return {**result, "status": "applied", "idempotency_key": key}


__all__ = ["PROCESS_BOOT_ID", "apply_idempotent", "key_applied"]
