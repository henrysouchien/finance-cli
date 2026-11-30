"""Runtime-side projection of PG ``user_billing_ledger`` movements into the SQLite credit ledger.

While a user is migrating/replaying/private_runtime the edge writes external credit movements to
PG. The cutover orchestrator ships those rows to the ledger the runtime serves
(``POST /api/internal/billing-apply``) and, on rollback, to the storage-server ledger; both land here.
Runtime-local AI settlement independently debits SQLite; PG egress consume rows and backfill
snapshots must never be projected into that ledger.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any

CREDIT_SOURCES = frozenset({"topup", "refund", "promo", "adjustment", "invoice_paid"})

# SQLite columns that are UNIQUE for a source: (column, row field supplying the value).
_UNIQUE_COLUMNS = {
    "topup": ("stripe_payment_intent_id", "stripe_payment_intent_id"),
    "refund": ("refund_idempotency_key", "idempotency_key"),
}


def sqlite_utc(value: Any) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def project_billing_rows(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Apply external PG credit movements to SQLite once each, in one transaction.

    ``consume`` and ``backfill`` are ignored entirely, including in the result lists: SQLite
    already settles runtime spend under independent keys, and backfill is a PG balance snapshot.
    Supported sources in ``CREDIT_SOURCES`` with a nonzero ``credit_delta_usd6`` are written to
    ``credit_ledger`` and added to ``credit_balance``. ``invoice_paid`` normally has zero delta;
    any nonzero credit movement is stored as ``adjustment`` because SQLite has no invoice source.
    The PG ``idempotency_key`` is carried as a ``[pg-ledger:<key>]`` marker in ``credit_ledger.notes``
    and, where SQLite has a unique column for it, in ``stripe_payment_intent_id`` (topup) or
    ``refund_idempotency_key`` (refund), so a re-run applies nothing twice. The balance never goes
    below zero (``clamped_usd6`` reports what the floor absorbed).

    Raises ``ValueError`` (nothing written) for an unknown source.
    """

    applied: list[dict[str, Any]] = []
    already_applied: list[str] = []
    clamped = 0
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("INSERT OR IGNORE INTO credit_balance (id, balance_usd6, updated_at) VALUES (1, 0, datetime('now'))")
        for row in rows:
            source = str(row["source"])
            if source in {"consume", "backfill"}:
                continue
            key = str(row["idempotency_key"])
            if source not in CREDIT_SOURCES:
                raise ValueError(f"user_billing_ledger row {key!r} has unknown source {source!r}")
            delta = int(row["credit_delta_usd6"])
            if delta == 0:
                continue
            marker = f"[pg-ledger:{key}]"
            unique = _UNIQUE_COLUMNS.get(source)
            unique_value = row.get(unique[1]) if unique is not None else None
            duplicate = conn.execute(
                "SELECT 1 FROM credit_ledger WHERE instr(COALESCE(notes, ''), ?) > 0 LIMIT 1", (marker,)
            ).fetchone()
            if duplicate is None and unique is not None and unique_value:
                duplicate = conn.execute(
                    f"SELECT 1 FROM credit_ledger WHERE {unique[0]} = ? LIMIT 1", (unique_value,)
                ).fetchone()
            if duplicate is not None:
                already_applied.append(key)
                continue
            columns = ["source", "amount_usd6", "created_at", "notes"]
            sqlite_source = "adjustment" if source == "invoice_paid" else source
            values: list[Any] = [
                sqlite_source, delta, sqlite_utc(row["created_at"]), f"{row.get('notes') or ''} {marker}".strip()
            ]
            if unique is not None and unique_value:
                columns.append(unique[0])
                values.append(unique_value)
            conn.execute(
                f"INSERT INTO credit_ledger ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})", tuple(values)
            )
            before = int(conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()[0])
            after = max(before + delta, 0)
            clamped += after - (before + delta)
            conn.execute("UPDATE credit_balance SET balance_usd6 = ?, updated_at = datetime('now') WHERE id = 1", (after,))
            applied.append(
                {
                    **({"pg_ledger_id": int(row["id"])} if row.get("id") is not None else {}),
                    "source": source,
                    "credit_delta_usd6": delta,
                    "idempotency_key": key,
                }
            )
        balance = int(conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()[0])
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"applied": applied, "already_applied": already_applied, "clamped_usd6": clamped, "balance_usd6": balance}


def read_sqlite_billing(conn: sqlite3.Connection) -> tuple[int, dict[str, dict[str, int | None]]]:
    """The SQLite credit balance (clamped at ``>= 0``) and active monthly ``cost_limits`` caps, keyed by provider.

    ``conn`` must return name-addressable rows (``sqlite3.Row``). Caps use PG ``user_billing_caps`` field names.
    """

    balance_row = conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()
    limit_rows = conn.execute(
        """
        SELECT provider, limit_usd6, system_limit_usd6
          FROM cost_limits
         WHERE period = 'monthly' AND is_active = 1
         ORDER BY provider
        """
    ).fetchall()
    balance = max(int(balance_row["balance_usd6"]), 0) if balance_row is not None else 0
    caps = {
        row["provider"]: {
            "system_cap_usd6": None if row["system_limit_usd6"] is None else int(row["system_limit_usd6"]),
            "user_cap_usd6": None if row["limit_usd6"] is None else int(row["limit_usd6"]),
        }
        for row in limit_rows
    }
    return balance, caps


def project_billing_caps(conn: sqlite3.Connection, caps: list[dict[str, Any]]) -> dict[str, Any]:
    """Upsert PG ``user_billing_caps`` rows into SQLite monthly ``cost_limits`` (PG owns the caps after a flip).

    Each cap dict carries ``provider``, ``system_cap_usd6``, ``user_cap_usd6`` and ``cap_action``. A provider
    ``cost_limits`` does not accept is skipped (reported, never written); ``cap_action`` is ``block`` only when it
    is exactly ``block``, else ``warn``. Commits.
    """

    # The provider set is owned by ``mcp_server`` (the cost-limit writer). Imported here, not at module level: that
    # module is a large FastMCP surface and this module sits on the runtime's ``/api/internal`` import path.
    from finance_cli.mcp_server import COST_LIMIT_PROVIDERS

    written: list[str] = []
    skipped: list[str] = []
    for cap in caps:
        provider = str(cap["provider"])
        if provider not in COST_LIMIT_PROVIDERS:
            skipped.append(provider)
            continue
        action = "block" if str(cap["cap_action"]) == "block" else "warn"
        conn.execute(
            "INSERT INTO cost_limits (provider, period, limit_usd6, system_limit_usd6, action, is_active) "
            "VALUES (?, 'monthly', ?, ?, ?, 1) ON CONFLICT(provider, period) DO UPDATE SET "
            "limit_usd6 = excluded.limit_usd6, system_limit_usd6 = excluded.system_limit_usd6, "
            "action = excluded.action, is_active = 1",
            (provider, cap["user_cap_usd6"], cap["system_cap_usd6"], action),
        )
        written.append(provider)
    conn.commit()
    return {"reprojected": True, "caps": written, "skipped_providers": skipped}


__all__ = ["CREDIT_SOURCES", "project_billing_caps", "project_billing_rows", "read_sqlite_billing", "sqlite_utc"]
