"""Stripe integration boundary for finance_cli."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from . import crypto_envelope
from .cost_tracking import record_api_call
from .exceptions import IntegrationError
from .ledger_guard import count_key, record_inserts, resolve_backup
from .provider_routing import check_provider_allowed
from .rulings import RulesOnImport
from .secrets_store import (
    _is_secrets_manager_ref,
    egress_handle,
    migrate_provider_ref_to_vault,
    resolve_secret_ref,
    retire_legacy_provider_ref,
    store_user_api_key,
)
from .transfer_pairs import link_transfer_candidates

logger = logging.getLogger(__name__)

_STRIPE_API_KEY_ENV = "STRIPE_API_KEY"
_STRIPE_SECRET_KEY_ENV = "STRIPE_SECRET_KEY"
_STRIPE_API_BASE_ENV = "STRIPE_API_BASE"
_STRIPE_CONNECTION_ID = "default"
_COOLDOWN_SECONDS = 300


@dataclass(frozen=True)
class StripeConfigStatus:
    configured: bool
    has_sdk: bool
    missing_env: list[str]
    account_name: str | None
    connection_count: int


class StripeUnavailableError(IntegrationError):
    """Raised when Stripe operations are requested but setup is incomplete."""


class StripeSyncError(IntegrationError):
    """Raised when Stripe sync fails."""


def _has_stripe_sdk() -> bool:
    try:
        import stripe  # noqa: F401

        return True
    except Exception:
        return False


def _import_stripe() -> Any:
    import stripe

    return stripe


def _sync_cooldown_seconds() -> int:
    raw = str(os.getenv("STRIPE_SYNC_COOLDOWN", "")).strip()
    if raw:
        try:
            return max(0, int(raw))
        except ValueError:
            return _COOLDOWN_SECONDS
    return _COOLDOWN_SECONDS


def _stripe_get(value: Any, key: str, default: Any = None) -> Any:
    if isinstance(value, dict):
        return value.get(key, default)
    try:
        return getattr(value, key)
    except Exception:
        pass
    try:
        return value[key]
    except Exception:
        return default


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return default


def _utc_date_from_unix(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=UTC).date().isoformat()


def _category_id_by_name(conn: sqlite3.Connection, name: str) -> str | None:
    row = conn.execute(
        """
        SELECT id
          FROM categories
         WHERE lower(trim(name)) = lower(trim(?))
         ORDER BY rowid ASC
         LIMIT 1
        """,
        (name,),
    ).fetchone()
    if row:
        return str(row["id"])
    return None


def _get_or_create_system_category(conn: sqlite3.Connection, name: str, *, is_income: int = 0) -> str:
    existing = _category_id_by_name(conn, name)
    if existing:
        return existing

    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_income, is_system) VALUES (?, ?, ?, 1)",
        (category_id, name, int(is_income)),
    )
    return category_id


def _ensure_stripe_categories(conn: sqlite3.Connection) -> dict[str, str]:
    return {
        "income_business": _get_or_create_system_category(conn, "Income: Business", is_income=1),
        "cogs": _get_or_create_system_category(conn, "Cost of Goods Sold", is_income=0),
        "payments_transfers": _get_or_create_system_category(conn, "Payments & Transfers", is_income=0),
    }


def _ensure_stripe_balance_account(conn: sqlite3.Connection) -> str:
    row = conn.execute(
        """
        SELECT id
          FROM accounts
         WHERE institution_name = 'Stripe'
           AND account_name = 'Stripe Balance'
         ORDER BY rowid ASC
         LIMIT 1
        """
    ).fetchone()
    if row:
        account_id = str(row["id"])
        conn.execute(
            """
            UPDATE accounts
               SET source = 'stripe',
                   is_business = 1,
                   is_active = 1,
                   updated_at = datetime('now')
             WHERE id = ?
            """,
            (account_id,),
        )
        return account_id

    account_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO accounts (
            id,
            institution_name,
            account_name,
            account_type,
            source,
            is_active,
            is_business,
            created_at,
            updated_at
        ) VALUES (?, 'Stripe', 'Stripe Balance', 'checking', 'stripe', 1, 1, datetime('now'), datetime('now'))
        """,
        (account_id,),
    )
    return account_id


def _connection_row(conn: sqlite3.Connection) -> sqlite3.Row | None:
    try:
        return conn.execute(
            """
            SELECT *
              FROM stripe_connections
             WHERE status != 'disconnected'
             ORDER BY created_at ASC
             LIMIT 1
            """
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            raise StripeUnavailableError("Stripe schema missing. Run database migrations (021).") from exc
        raise


def _tenant_marker_user_id(conn: sqlite3.Connection | None) -> str | None:
    if conn is None:
        return None
    try:
        row = conn.execute(
            "SELECT user_id FROM tenant_marker WHERE singleton = 1"
        ).fetchone()
    except sqlite3.OperationalError:
        return None
    if not row:
        return None
    raw = row["user_id"] if isinstance(row, sqlite3.Row) else row[0]
    value = str(raw or "").strip()
    return value or None


def _effective_user_id(conn: sqlite3.Connection | None, user_id: str | None) -> str | None:
    value = str(user_id or "").strip()
    if value:
        return value
    return _tenant_marker_user_id(conn)


def _stored_api_key_ref(connection_row: sqlite3.Row | None) -> str | None:
    if connection_row is None:
        return None
    value = str(connection_row["api_key_ref"] or "").strip()
    return value or None


def _resolve_stripe_api_key(
    conn: sqlite3.Connection | None = None,
    *,
    user_id: str | None = None,
    connection_row: sqlite3.Row | None = None,
) -> tuple[str | None, str | None]:
    effective_user_id = _effective_user_id(conn, user_id)
    row = connection_row if connection_row is not None else (_connection_row(conn) if conn is not None else None)
    stored_ref = _stored_api_key_ref(row)

    # Hosted private runtime: the env key is an opaque egress handle and the edge relay swaps in the real
    # key at STRIPE_API_BASE. providers.enc is server-only, so the vault ref is never resolved here.
    handle = egress_handle(_STRIPE_SECRET_KEY_ENV)
    if handle:
        if stored_ref:
            return handle, stored_ref
        if effective_user_id:
            return handle, crypto_envelope.format_vault_ref(effective_user_id, "stripe", "secret_key")
        return handle, _STRIPE_API_KEY_ENV

    if stored_ref and _is_secrets_manager_ref(stored_ref):
        if effective_user_id:
            api_key = resolve_secret_ref(stored_ref, effective_user_id, missing_ok=True)
            if api_key and not stored_ref.startswith("vault://"):
                new_ref = migrate_provider_ref_to_vault(
                    effective_user_id,
                    provider="stripe",
                    path=("secret_key",),
                    plaintext=api_key,
                    old_sm_ref=stored_ref,
                )
                if conn is not None and row is not None:
                    row_keys = set(row.keys()) if hasattr(row, "keys") else set()
                    row_id = str(row["id"]) if "id" in row_keys else _STRIPE_CONNECTION_ID
                    conn.execute(
                        """
                        UPDATE stripe_connections
                           SET api_key_ref = ?,
                               updated_at = datetime('now')
                         WHERE id = ?
                           AND api_key_ref = ?
                        """,
                        (new_ref, row_id, stored_ref),
                    )
                    conn.commit()
                    retire_legacy_provider_ref(stored_ref)
                return api_key, new_ref
            return api_key, stored_ref
        return None, stored_ref

    legacy_ref = stored_ref or _STRIPE_API_KEY_ENV
    api_key = str(os.getenv(legacy_ref) or "").strip() or None
    return api_key, legacy_ref


def _stripe_api_base() -> str | None:
    return str(os.getenv(_STRIPE_API_BASE_ENV) or "").strip() or None


def _configure_stripe_sdk(stripe: Any, api_key: str) -> None:
    """Point the module-level SDK at the key and API base for this call (hosted runtime: egress URL)."""
    stripe.api_key = api_key
    api_base = _stripe_api_base()
    if api_base:
        stripe.api_base = api_base


def _api_key_ref_to_record(user_id: str | None, api_key: str, resolved_ref: str | None) -> str | None:
    """The ref to persist in stripe_connections for a key that was just used to connect."""
    if egress_handle(_STRIPE_SECRET_KEY_ENV) == api_key:
        # The edge holds the real key; the handle must never be written to the server-only providers.enc.
        return resolved_ref
    if user_id:
        return store_user_api_key(user_id, "stripe", api_key)
    return resolved_ref


def _upsert_connection(
    conn: sqlite3.Connection,
    *,
    account_id: str | None,
    account_name: str | None,
    api_key_ref: str = _STRIPE_API_KEY_ENV,
) -> None:
    conn.execute(
        """
        INSERT INTO stripe_connections (
            id,
            account_id,
            account_name,
            api_key_ref,
            sync_cursor,
            last_sync_at,
            status,
            created_at,
            updated_at
        ) VALUES (?, ?, ?, ?, NULL, NULL, 'active', datetime('now'), datetime('now'))
        ON CONFLICT(id) DO UPDATE SET
            account_id = COALESCE(excluded.account_id, stripe_connections.account_id),
            account_name = COALESCE(excluded.account_name, stripe_connections.account_name),
            api_key_ref = excluded.api_key_ref,
            status = 'active',
            updated_at = datetime('now')
        """,
        (_STRIPE_CONNECTION_ID, account_id, account_name, api_key_ref),
    )


def _account_name_from_payload(account_payload: Any) -> str:
    business_profile = _stripe_get(account_payload, "business_profile", {})
    if isinstance(business_profile, dict):
        business_name = str(business_profile.get("name") or "").strip()
    else:
        business_name = str(_stripe_get(business_profile, "name", "") or "").strip()
    if business_name:
        return business_name

    settings = _stripe_get(account_payload, "settings", {})
    dashboard = _stripe_get(settings, "dashboard", {}) if settings else {}
    dashboard_name = str(_stripe_get(dashboard, "display_name", "") or "").strip()
    if dashboard_name:
        return dashboard_name

    account_id = str(_stripe_get(account_payload, "id", "") or "").strip()
    if account_id:
        return account_id
    return "Stripe"


def _raw_payload(
    *,
    txn_id: str,
    reporting_category: str,
    txn_type: str,
    amount_cents: int,
    fee_cents: int,
    currency: str,
    created: int,
    source_id: str | None,
) -> str:
    payload = {
        "id": txn_id,
        "reporting_category": reporting_category,
        "type": txn_type,
        "amount": int(amount_cents),
        "fee": int(fee_cents),
        "currency": currency,
        "created": int(created),
        "source_id": source_id,
    }
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _within_cooldown(conn: sqlite3.Connection, last_sync_at: str | None, cooldown_seconds: int) -> bool:
    if not last_sync_at or cooldown_seconds <= 0:
        return False
    row = conn.execute(
        "SELECT datetime(?) > datetime('now', ? || ' seconds') AS is_fresh",
        (last_sync_at, f"-{cooldown_seconds}"),
    ).fetchone()
    return bool(row and row["is_fresh"])


def _insert_transaction(
    conn: sqlite3.Connection,
    *,
    account_id: str,
    stripe_txn_id: str | None,
    dedupe_key: str,
    txn_date: str,
    description: str,
    amount_cents: int,
    category_id: str | None,
    source_category: str,
    raw_json: str,
    is_payment: int = 0,
    rulings: RulesOnImport | None = None,
) -> bool:
    """Insert one Stripe row (False when its dedupe key is already stored) and give it to ``rulings``, the user's
    active rules for this sync."""
    txn_id = uuid.uuid4().hex
    try:
        conn.execute(
            """
            INSERT INTO transactions (
                id,
                account_id,
                stripe_txn_id,
                dedupe_key,
                date,
                description,
                amount_cents,
                category_id,
                source_category,
                category_source,
                use_type,
                is_payment,
                source,
                raw_plaid_json,
                created_at,
                updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'institution', 'Business', ?, 'stripe', ?, datetime('now'), datetime('now'))
            """,
            (
                txn_id,
                account_id,
                stripe_txn_id,
                dedupe_key,
                txn_date,
                description,
                int(amount_cents),
                category_id,
                source_category,
                int(is_payment),
                raw_json,
            ),
        )
        if rulings is not None:
            rulings.add({
                "id": txn_id, "account_id": account_id, "date": txn_date, "description": description,
                "amount_cents": int(amount_cents), "category_id": category_id, "category_source": "institution",
                "use_type": "Business", "is_payment": int(is_payment), "source": "stripe",
            })
        return True
    except sqlite3.IntegrityError as exc:
        if "unique" in str(exc).lower():
            return False
        raise


def _mark_connection_error(conn: sqlite3.Connection) -> None:
    try:
        conn.execute(
            """
            UPDATE stripe_connections
               SET status = 'error',
                   updated_at = datetime('now')
             WHERE id = ?
            """,
            (_STRIPE_CONNECTION_ID,),
        )
        conn.commit()
    except Exception:
        conn.rollback()


def _stripe_call(
    conn: sqlite3.Connection | None,
    operation: str,
    fn: Any,
    *args: Any,
    **kwargs: Any,
) -> Any:
    try:
        return fn(*args, **kwargs)
    finally:
        record_api_call(conn, "stripe", operation)


def _iter_balance_transactions(
    stripe: Any,
    created_gte: int,
    conn: sqlite3.Connection | None = None,
) -> list[Any]:
    all_rows: list[Any] = []
    starting_after: str | None = None
    while True:
        params: dict[str, Any] = {
            "created": {"gte": int(created_gte)},
            "limit": 100,
            "expand": ["data.source"],
        }
        if starting_after:
            params["starting_after"] = starting_after
        page = _stripe_call(conn, "balance_transactions_list", stripe.BalanceTransaction.list, **params)
        data = list(_stripe_get(page, "data", []) or [])
        if not data:
            break
        all_rows.extend(data)
        has_more = bool(_stripe_get(page, "has_more", False))
        last_id = str(_stripe_get(data[-1], "id", "") or "").strip()
        if not has_more or not last_id:
            break
        starting_after = last_id
    return all_rows


def config_status(conn: sqlite3.Connection | None = None, user_id: str | None = None) -> StripeConfigStatus:
    has_sdk = _has_stripe_sdk()

    account_name: str | None = None
    connection_count = 0
    connection_row: sqlite3.Row | None = None

    if conn is not None:
        try:
            connection_count_row = conn.execute(
                "SELECT COUNT(*) AS n FROM stripe_connections"
            ).fetchone()
            connection_count = int(connection_count_row["n"] or 0) if connection_count_row else 0
            account_row = conn.execute(
                """
                SELECT account_name, api_key_ref
                  FROM stripe_connections
                 WHERE status = 'active'
                 ORDER BY updated_at DESC
                 LIMIT 1
                """
            ).fetchone()
            connection_row = account_row
            if connection_row:
                account_name = str(connection_row["account_name"] or "").strip() or None
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc).lower():
                raise

    api_key, api_key_ref = _resolve_stripe_api_key(
        conn,
        user_id=user_id,
        connection_row=connection_row,
    )
    missing: list[str] = []
    if not api_key and api_key_ref and not _is_secrets_manager_ref(api_key_ref):
        missing.append(api_key_ref)

    return StripeConfigStatus(
        configured=api_key is not None,
        has_sdk=has_sdk,
        missing_env=missing,
        account_name=account_name,
        connection_count=connection_count,
    )


def link_connection(conn: sqlite3.Connection, user_id: str | None = None) -> dict[str, Any]:
    effective_user_id = _effective_user_id(conn, user_id)
    status = config_status(conn, user_id=effective_user_id)
    if not status.has_sdk:
        raise StripeUnavailableError("stripe package not installed")
    if not status.configured:
        if status.missing_env:
            raise StripeUnavailableError("missing env: " + ",".join(status.missing_env))
        raise StripeUnavailableError("missing Stripe API key")

    stripe = _import_stripe()
    api_key, resolved_ref = _resolve_stripe_api_key(conn, user_id=effective_user_id)
    if not api_key:
        raise StripeUnavailableError("missing Stripe API key")
    _configure_stripe_sdk(stripe, api_key)

    account_payload = _stripe_call(conn, "account_retrieve", stripe.Account.retrieve)
    stripe_account_id = str(_stripe_get(account_payload, "id", "") or "").strip() or None
    account_name = _account_name_from_payload(account_payload)
    api_key_ref = _api_key_ref_to_record(effective_user_id, api_key, resolved_ref) or _STRIPE_API_KEY_ENV

    _upsert_connection(
        conn,
        account_id=stripe_account_id,
        account_name=account_name,
        api_key_ref=api_key_ref,
    )
    local_account_id = _ensure_stripe_balance_account(conn)
    conn.commit()

    return {
        "stripe_account_id": stripe_account_id,
        "account_name": account_name,
        "local_account_id": local_account_id,
        "api_key_ref": api_key_ref,
    }


def unlink_connection(conn: sqlite3.Connection) -> dict[str, Any]:
    row = _connection_row(conn)
    if not row:
        return {"updated": 0, "status": "not_found"}

    conn.execute(
        """
        UPDATE stripe_connections
           SET status = 'disconnected',
               updated_at = datetime('now')
         WHERE id = ?
        """,
        (str(row["id"]),),
    )
    conn.commit()
    return {"updated": 1, "status": "disconnected", "id": str(row["id"])}


def balance_status(
    conn: sqlite3.Connection | None = None,
    user_id: str | None = None,
) -> dict[str, int]:
    """Fetch current Stripe balance (USD cents)."""
    status = config_status(conn, user_id=user_id)
    if not status.has_sdk:
        raise StripeUnavailableError("stripe package not installed")
    if not status.configured:
        if status.missing_env:
            raise StripeUnavailableError("missing env: " + ",".join(status.missing_env))
        raise StripeUnavailableError("missing Stripe API key")

    stripe = _import_stripe()
    api_key, _api_key_ref = _resolve_stripe_api_key(conn, user_id=user_id)
    if not api_key:
        raise StripeUnavailableError("missing Stripe API key")
    _configure_stripe_sdk(stripe, api_key)
    payload = _stripe_call(conn, "balance_retrieve", stripe.Balance.retrieve)

    available_rows = _stripe_get(payload, "available", []) or []
    pending_rows = _stripe_get(payload, "pending", []) or []

    available_cents = 0
    pending_cents = 0

    for row in available_rows:
        if str(_stripe_get(row, "currency", "") or "").lower() != "usd":
            continue
        available_cents += _as_int(_stripe_get(row, "amount"), 0)

    for row in pending_rows:
        if str(_stripe_get(row, "currency", "") or "").lower() != "usd":
            continue
        pending_cents += _as_int(_stripe_get(row, "amount"), 0)

    return {"available_cents": available_cents, "pending_cents": pending_cents}


def _read_client(conn: sqlite3.Connection | None, user_id: str | None = None) -> tuple[Any, str]:
    api_key, _ = _resolve_stripe_api_key(conn, user_id=user_id)
    if not api_key:
        raise StripeUnavailableError("missing Stripe API key")
    try:
        api_base = _stripe_api_base()
        base_addresses = {"api": api_base} if api_base else None
        return _import_stripe().StripeClient(api_key, base_addresses=base_addresses).v1, api_key
    except ImportError as exc:
        raise StripeUnavailableError("stripe package not installed") from exc


def _key_mode(api_key: str) -> str:
    if api_key.startswith(("sk_live_", "rk_live_")):
        return "live"
    if api_key.startswith(("sk_test_", "rk_test_")):
        return "test"
    return "unknown"


def key_read_status(
    conn: sqlite3.Connection | None = None, user_id: str | None = None
) -> dict[str, Any]:
    """Probe read permissions without exposing credentials or provider error text."""
    client, api_key = _read_client(conn, user_id)
    mode = _key_mode(api_key)
    probes = {
        "accounts": lambda: _stripe_call(
            conn, "accounts_retrieve_current", client.accounts.retrieve_current
        ),
        "balance": lambda: _stripe_call(conn, "balance_retrieve", client.balance.retrieve),
        "balance_transactions": lambda: _stripe_call(
            conn, "balance_transactions_list", client.balance_transactions.list, {"limit": 1}
        ),
        "charges": lambda: _stripe_call(conn, "charges_list", client.charges.list, {"limit": 1}),
        "refunds": lambda: _stripe_call(conn, "refunds_list", client.refunds.list, {"limit": 1}),
        "payouts": lambda: _stripe_call(conn, "payouts_list", client.payouts.list, {"limit": 1}),
        "disputes": lambda: _stripe_call(
            conn, "disputes_list", client.disputes.list, {"limit": 1}
        ),
    }
    permissions = {}
    for resource, probe in probes.items():
        try:
            probe()
            permissions[resource] = {"status": "pass"}
        except Exception as exc:
            permissions[resource] = {"status": "fail", "error_type": type(exc).__name__}
    return {
        "key_kind": "restricted" if api_key.startswith("rk_") else mode,
        "key_mode": mode,
        "read_permissions": permissions,
    }


def _summary_pages(
    resource: Any,
    params: dict[str, Any],
    *,
    conn: sqlite3.Connection | None = None,
    operation: str = "resource_list",
) -> tuple[list[Any], dict[str, Any]]:
    rows: list[Any] = []
    pages = 0
    cursor = None
    seen_cursors: set[str] = set()
    while True:
        request = {**params, "limit": 100}
        if cursor:
            request["starting_after"] = cursor
        page = _stripe_call(conn, operation, resource.list, request)
        pages += 1
        data = list(_stripe_get(page, "data", []) or [])
        rows.extend(data)
        has_more = bool(_stripe_get(page, "has_more", False))
        if not has_more:
            return rows, {"pages": pages, "rows": len(rows), "has_more_final": False}
        cursor = str(_stripe_get(data[-1], "id", "") or "") if data else ""
        if not cursor or cursor in seen_cursors:
            raise StripeSyncError("pagination incomplete: has_more without an advancing cursor")
        seen_cursors.add(cursor)


def tax_summary(
    conn: sqlite3.Connection,
    *,
    year: int,
    tz: str = "UTC",
    basis: str = "created",
    tail_days: int = 90,
    allow_test: bool = False,
    link_payouts: bool = False,
    commit: bool = False,
    reason: str | None = None,
    user_id: str | None = None,
) -> dict[str, Any]:
    """Read a complete Stripe year; optionally commit guarded processor-payout links."""
    if basis not in {"created", "available_on"}:
        raise ValueError("basis must be created or available_on")
    if tail_days < 0:
        raise ValueError("tail_days must be nonnegative")
    if commit and (not link_payouts or not str(reason or "").strip()):
        raise ValueError("--commit requires --link-payouts and --reason")
    zone = ZoneInfo(tz)
    start = datetime(int(year), 1, 1, tzinfo=zone)
    end = datetime(int(year) + 1, 1, 1, tzinfo=zone)
    lo, hi = int(start.timestamp()), int(end.timestamp())
    tail_hi = int((end + timedelta(days=tail_days)).timestamp())
    fetch_lo = int((start - timedelta(days=tail_days)).timestamp()) if basis == "available_on" else lo
    client, api_key = _read_client(conn, user_id)
    try:
        account = _stripe_call(conn, "accounts_retrieve_current", client.accounts.retrieve_current)
        # Stripe Account has no guaranteed livemode field; restricted-key mode is
        # encoded in its prefix. A payload field, when supplied, is authoritative.
        livemode = _stripe_get(account, "livemode")
        if livemode is None:
            mode = _key_mode(api_key)
            if mode == "unknown":
                raise StripeSyncError("livemode could not be determined")
            livemode = mode == "live"
        livemode = bool(livemode)
        if not livemode and not allow_test:
            raise StripeSyncError("livemode: test key rejected; use --allow-test for sandbox data")
        # Stripe only filters by created. Include the explicit lookback window
        # for prior-year charges settling in the requested availability year.
        balance_rows, balance_pages = _summary_pages(
            client.balance_transactions,
            {"created": {"gte": fetch_lo, "lt": tail_hi}},
            conn=conn,
            operation="balance_transactions_list",
        )
        payout_rows, payout_pages = _summary_pages(
            client.payouts,
            {"created": {"gte": lo, "lt": tail_hi}},
            conn=conn,
            operation="payouts_list",
        )
        dispute_rows, dispute_pages = _summary_pages(
            client.disputes,
            {"created": {"gte": lo, "lt": tail_hi}},
            conn=conn,
            operation="disputes_list",
        )
    except (StripeSyncError, StripeUnavailableError):
        raise
    except Exception as exc:
        # Provider exception text may embed request credentials.
        raise StripeSyncError(f"Stripe tax-summary API read failed ({type(exc).__name__})") from exc

    money_fields = (
        "gross_charges_cents", "refunds_cents", "fees_cents", "disputes_cents",
        "adjustments_cents", "net_cents", "charge_count",
    )
    monthly = [
        {"month": f"{year:04d}-{month:02d}", **dict.fromkeys(money_fields, 0)}
        for month in range(1, 13)
    ]
    expected_ids: set[str] = set()
    fetched_ids = {str(_stripe_get(entry, "id", "")) for entry in balance_rows}
    expected_gross = 0
    pending_balance_net = 0
    excluded_non_usd = []
    for entry in balance_rows:
        txn_id = str(_stripe_get(entry, "id", ""))
        if str(_stripe_get(entry, "currency", "usd")).lower() != "usd":
            excluded_non_usd.append(txn_id)
            continue
        stamp = _as_int(_stripe_get(entry, basis))
        if not lo <= stamp < hi:
            continue
        category = str(
            _stripe_get(entry, "reporting_category") or _stripe_get(entry, "type", "")
        ).lower()
        if category in {"payout", "payout_reversal", "transfer", "transfer_reversal"}:
            continue
        expected_ids.add(txn_id)
        row = monthly[datetime.fromtimestamp(stamp, zone).month - 1]
        amount, fee = _as_int(_stripe_get(entry, "amount")), _as_int(_stripe_get(entry, "fee"))
        net = _as_int(_stripe_get(entry, "net"), amount - fee)
        row["fees_cents"] += fee
        row["net_cents"] += net
        if category == "charge":
            row["gross_charges_cents"] += amount
            row["charge_count"] += 1
            expected_gross += amount
        elif category in {"refund", "partial_capture_reversal"}:
            row["refunds_cents"] -= amount
        elif category in {"dispute", "dispute_reversal"}:
            row["disputes_cents"] -= amount
        elif category in {"fee", "stripe_fee"}:
            row["fees_cents"] -= amount
        else:
            row["adjustments_cents"] += amount
        if _as_int(_stripe_get(entry, "available_on")) >= hi:
            pending_balance_net += net
    totals = {field: sum(row[field] for row in monthly) for field in money_fields}

    payouts = []
    for entry in payout_rows:
        created = _as_int(_stripe_get(entry, "created"))
        if not lo <= created < tail_hi:
            continue
        arrival = _as_int(_stripe_get(entry, "arrival_date"), created)
        payouts.append({
            "id": str(_stripe_get(entry, "id", "")),
            "arrival_date": _utc_date_from_unix(arrival),
            "created": datetime.fromtimestamp(created, zone).isoformat(),
            "amount_cents": _as_int(_stripe_get(entry, "amount")),
            "currency": str(_stripe_get(entry, "currency", "usd")).lower(),
            "status": str(_stripe_get(entry, "status", "")),
            "bank_leg": {"status": "unmatched", "txn_id": None, "link_id": None},
        })
    expected_payouts = [
        payout for payout in payouts
        if payout["status"] in {"paid", "pending", "in_transit"}
    ]
    legs = [
        {"external_ref": payout["id"], "kind": "processor_payout",
         "amount_cents": abs(payout["amount_cents"]), "date": payout["arrival_date"]}
        for payout in expected_payouts if payout["currency"] == "usd"
    ]
    pairing = link_transfer_candidates(
        conn, legs, kind="processor_payout", commit=bool(link_payouts and commit), reason=reason
    )
    proposed = {
        link["external_ref"]: link
        for link in [*pairing["matched"], *pairing["review"]]
    }
    for payout in payouts:
        persisted = conn.execute(
            "SELECT l.id, l.status, l.leg_a_txn_id FROM transfer_links l "
            "JOIN transactions ta ON ta.id = l.leg_a_txn_id AND ta.is_active = 1 "
            "LEFT JOIN transactions tb ON tb.id = l.leg_b_txn_id "
            "WHERE l.kind = 'processor_payout' AND l.external_ref = ? "
            "AND l.status IN ('matched', 'review') "
            "AND (l.leg_b_txn_id IS NULL OR tb.is_active = 1) ORDER BY l.status LIMIT 1",
            (payout["id"],),
        ).fetchone()
        if persisted is not None:
            payout["bank_leg"] = {
                "status": persisted["status"], "txn_id": persisted["leg_a_txn_id"],
                "link_id": persisted["id"],
            }
        elif payout["id"] in proposed:
            link = proposed[payout["id"]]
            payout["bank_leg"] = {
                "status": "proposed" if link["status"] == "matched" else "review",
                "txn_id": link["leg_a_txn_id"], "link_id": link["link_id"],
            }
    unmatched = [
        {key: payout[key] for key in ("id", "amount_cents", "arrival_date")}
        for payout in expected_payouts if payout["bank_leg"]["status"] != "matched"
    ]
    arriving_next_year = [
        payout for payout in expected_payouts
        if payout["created"][:4] == str(year)
        and payout["arrival_date"] >= end.date().isoformat()
        and payout["currency"] == "usd"
    ]
    disputes = []
    for entry in dispute_rows:
        evidence = _stripe_get(entry, "evidence_details", {}) or {}
        due = _stripe_get(evidence, "due_by")
        disputes.append({
            "id": str(_stripe_get(entry, "id", "")),
            "status": str(_stripe_get(entry, "status", "")),
            "amount_cents": _as_int(_stripe_get(entry, "amount")),
            "evidence_due_by": datetime.fromtimestamp(int(due), zone).isoformat() if due else None,
            "workflow_id": None,
        })
    # CSV fee legs have synthetic :fee ids; sync fee legs have no balance id.
    book_rows = conn.execute(
        "SELECT stripe_txn_id, source_category, amount_cents, date FROM transactions "
        "WHERE (LOWER(source) = 'stripe' OR stripe_txn_id IS NOT NULL) "
        "AND is_active = 1 AND stripe_txn_id IS NOT NULL "
        "AND COALESCE(source_category, '') NOT IN "
        "('payout', 'payout_reversal', 'transfer', 'transfer_reversal') "
        "AND COALESCE(stripe_txn_id, '') NOT LIKE '%:fee'"
    ).fetchall()
    # Ledger dates are created-date based. For available_on reports, match by
    # fetched balance id instead of incorrectly filtering by the ledger date.
    books = [
        row for row in book_rows
        if row["stripe_txn_id"] in expected_ids
        or (row["stripe_txn_id"] not in fetched_ids
            and start.date().isoformat() <= row["date"] < end.date().isoformat())
    ]
    book_ids = {row["stripe_txn_id"] for row in books}
    books_gross = sum(row["amount_cents"] for row in books if row["source_category"] == "charge")
    return {
        "account": {"id_tail": str(_stripe_get(account, "id", ""))[-8:],
                    "livemode": livemode, "country": _stripe_get(account, "country")},
        "livemode": livemode, "year": year, "tz": tz, "basis": basis, "currency": "usd",
        "fetch_window": {
            "created_gte": fetch_lo, "created_lt": tail_hi,
            "created_from": datetime.fromtimestamp(fetch_lo, zone).isoformat(),
            "created_to_exclusive": datetime.fromtimestamp(tail_hi, zone).isoformat(),
            "lookback_days": tail_days if basis == "available_on" else 0,
            "tail_days": tail_days,
        },
        "pagination": {"balance_transactions": balance_pages, "payouts": payout_pages,
                       "disputes": dispute_pages},
        "monthly": monthly, "totals": totals, "payouts": payouts,
        "unmatched_payouts": unmatched,
        "year_end_tail": {
            "undelivered_net_cents": sum(payout["amount_cents"] for payout in arriving_next_year),
            "pending_balance_net_cents": pending_balance_net,
            "payouts_arriving_next_year": arriving_next_year,
            "tail_days": tail_days,
        },
        "disputes": disputes,
        "ledger_tieout": {
            "books_gross_cents": books_gross, "delta_cents": expected_gross - books_gross,
            "missing_in_books": sorted(expected_ids - book_ids),
            "extra_in_books": sorted(book_ids - expected_ids),
        },
        "form_1099k": {
            "state": "unknown",
            "next_step": f"tax doc attest-none --year {year} --issuer-key stripe --type 1099-K "
                         "or tax doc import --file <pdf>",
        },
        "checks": [
            {"id": "livemode", "status": "pass" if livemode else "warn"},
            {"id": "pagination_complete", "status": "pass"},
            {"id": "payouts_all_paired", "status": "pass" if not unmatched else "fail",
             "detail": f"{len(unmatched)} of {len(expected_payouts)} unmatched",
             "next_step": "txn transfers review --kind processor_payout"},
            {"id": "usd_only", "status": "fail" if excluded_non_usd else "pass",
             "excluded_balance_transaction_ids": excluded_non_usd},
        ],
    }


def _dedup_payout_against_plaid(
    conn: sqlite3.Connection,
    payout_amount_cents: int,
    payout_date: str,
    payout_id: str,
) -> str:
    """Link a Stripe payout to its bank deposit; the deposit stays active (never deactivated).

    Matching, the lag window and ambiguity handling belong to
    ``transfer_pairs.link_transfer_candidates``; returns ``matched``/``ambiguous``/``unmatched``.
    """
    # The ledger commit backs the database up from this connection, which cannot proceed while the
    # sync's own writes are still pending; they are idempotent (dedupe_key) and the cursor moves later.
    conn.commit()
    result = link_transfer_candidates(
        conn,
        [
            {
                "external_ref": payout_id,
                "kind": "processor_payout",
                "amount_cents": abs(int(payout_amount_cents)),
                "date": payout_date,
            }
        ],
        kind="processor_payout",
        commit=True,
        reason=f"Stripe sync payout {payout_id}",
        actor="system",
        surface="cli",
    )
    if result["matched_count"]:
        return "matched"
    if result["review_count"]:
        logger.warning(
            "Stripe payout ambiguous payout_id=%s amount_cents=%s payout_date=%s",
            payout_id,
            payout_amount_cents,
            payout_date,
        )
        return "ambiguous"
    if result["skipped"]:
        # Already linked or rejected by an earlier sync/operator decision.
        row = conn.execute(
            "SELECT status FROM transfer_links WHERE external_ref = ? AND status IN ('matched', 'review')",
            (payout_id,),
        ).fetchone()
        if row is not None:
            return "matched" if row["status"] == "matched" else "ambiguous"
    logger.warning(
        "Stripe payout unmatched payout_id=%s amount_cents=%s payout_date=%s",
        payout_id,
        payout_amount_cents,
        payout_date,
    )
    return "unmatched"


def run_sync(
    conn: sqlite3.Connection,
    days: int | None = None,
    force: bool = False,
    backfill: bool = False,
    user_id: str | None = None,
) -> dict[str, Any]:
    """Sync Stripe balance transactions into local storage."""
    effective_user_id = _effective_user_id(conn, user_id)
    status = config_status(conn, user_id=effective_user_id)
    if not status.has_sdk or not status.configured:
        missing_parts: list[str] = []
        if not status.has_sdk:
            missing_parts.append("stripe package not installed")
        if status.missing_env:
            missing_parts.append("missing env: " + ",".join(status.missing_env))
        if not status.missing_env and not status.configured:
            missing_parts.append("missing Stripe API key")
        raise StripeUnavailableError("Stripe sync unavailable: " + "; ".join(missing_parts))

    allowed, designated = check_provider_allowed(conn, "Stripe", "stripe")
    if not allowed:
        return {
            "charges_added": 0,
            "fees_added": 0,
            "refunds_added": 0,
            "adjustments_added": 0,
            "payouts_matched": 0,
            "payouts_ambiguous": 0,
            "payouts_unmatched": 0,
            "unmatched_payouts": [],
            "skipped_existing": 0,
            "skipped_non_usd": 0,
            "skipped_unknown_type": 0,
            "errors": [],
            "skipped_reason": f"institution routed to {designated}",
            "skipped_cooldown": False,
        }

    result: dict[str, Any] = {
        "charges_added": 0,
        "fees_added": 0,
        "refunds_added": 0,
        "adjustments_added": 0,
        "payouts_matched": 0,
        "payouts_ambiguous": 0,
        "payouts_unmatched": 0,
        "unmatched_payouts": [],
        "skipped_existing": 0,
        "skipped_non_usd": 0,
        "skipped_unknown_type": 0,
        "errors": [],
        "skipped_cooldown": False,
        "created_gte": 0,
        "max_created": 0,
        "transactions_seen": 0,
    }

    try:
        stripe = _import_stripe()
        connection = _connection_row(conn)
        api_key, api_key_ref = _resolve_stripe_api_key(
            conn,
            user_id=effective_user_id,
            connection_row=connection,
        )
        if not api_key:
            raise StripeUnavailableError("Stripe sync unavailable: missing Stripe API key")
        _configure_stripe_sdk(stripe, api_key)

        if not connection:
            account_payload = _stripe_call(conn, "account_retrieve", stripe.Account.retrieve)
            api_key_ref = _api_key_ref_to_record(effective_user_id, api_key, api_key_ref)
            _upsert_connection(
                conn,
                account_id=str(_stripe_get(account_payload, "id", "") or "").strip() or None,
                account_name=_account_name_from_payload(account_payload),
                api_key_ref=api_key_ref or _STRIPE_API_KEY_ENV,
            )
            conn.commit()
            connection = _connection_row(conn)

        if not connection:
            raise StripeSyncError("Unable to initialize stripe connection row")

        cooldown_seconds = _sync_cooldown_seconds()
        last_sync_at = str(connection["last_sync_at"] or "").strip() or None
        if not force and _within_cooldown(conn, last_sync_at, cooldown_seconds):
            result["skipped_cooldown"] = True
            result["last_sync_at"] = last_sync_at
            return result

        if backfill:
            created_gte = 0
        elif days is not None:
            created_gte = max(0, int(time.time()) - (max(0, int(days)) * 86400))
        else:
            created_gte = max(0, _as_int(connection["sync_cursor"], 0))

        result["created_gte"] = created_gte
        max_created = created_gte

        # The user's active rules apply to the rows this sync adds, in its transaction; the Stripe rows are the
        # feed's, so the ledger batch holds only the rules' changes (`rulings.RulesOnImport`).
        rulings = RulesOnImport(conn)
        backup_path = resolve_backup(conn) if rulings.active else None

        txns = _iter_balance_transactions(stripe, created_gte=created_gte, conn=conn)

        local_account_id = _ensure_stripe_balance_account(conn)
        categories = _ensure_stripe_categories(conn)

        for entry in txns:
            result["transactions_seen"] += 1

            txn_id = str(_stripe_get(entry, "id", "") or "").strip()
            if not txn_id:
                result["skipped_unknown_type"] += 1
                logger.warning("Stripe balance transaction missing id; skipping")
                continue

            created_ts = _as_int(_stripe_get(entry, "created"), 0)
            if created_ts > max_created:
                max_created = created_ts

            currency = str(_stripe_get(entry, "currency", "usd") or "usd").strip().lower()
            if currency != "usd":
                result["skipped_non_usd"] += 1
                logger.warning("Stripe transaction skipped non-USD txn_id=%s currency=%s", txn_id, currency)
                continue

            reporting_category = str(_stripe_get(entry, "reporting_category", "") or "").strip().lower()
            txn_type = str(_stripe_get(entry, "type", "") or "").strip().lower()
            amount_cents = _as_int(_stripe_get(entry, "amount"), 0)
            fee_cents = _as_int(_stripe_get(entry, "fee"), 0)
            txn_date = _utc_date_from_unix(created_ts)

            source_obj = _stripe_get(entry, "source")
            source_id = str(_stripe_get(source_obj, "id", source_obj) or "").strip() or None
            base_description = str(_stripe_get(entry, "description", "") or "").strip()
            if not base_description:
                base_description = f"Stripe {reporting_category or txn_type or 'transaction'}"

            payload_json = _raw_payload(
                txn_id=txn_id,
                reporting_category=reporting_category,
                txn_type=txn_type,
                amount_cents=amount_cents,
                fee_cents=fee_cents,
                currency=currency,
                created=created_ts,
                source_id=source_id,
            )

            if reporting_category == "charge":
                inserted_charge = _insert_transaction(
                    conn,
                    rulings=rulings,
                    account_id=local_account_id,
                    stripe_txn_id=txn_id,
                    dedupe_key=f"stripe:{txn_id}:charge",
                    txn_date=txn_date,
                    description=base_description,
                    amount_cents=amount_cents,
                    category_id=categories["income_business"],
                    source_category="charge",
                    raw_json=payload_json,
                )
                if inserted_charge:
                    result["charges_added"] += 1
                else:
                    result["skipped_existing"] += 1

                inserted_fee = _insert_transaction(
                    conn,
                    rulings=rulings,
                    account_id=local_account_id,
                    stripe_txn_id=None,
                    dedupe_key=f"stripe:{txn_id}:fee",
                    txn_date=txn_date,
                    description=f"{base_description} (Stripe fee)",
                    amount_cents=-abs(fee_cents),
                    category_id=categories["cogs"],
                    source_category="fee",
                    raw_json=payload_json,
                )
                if inserted_fee:
                    result["fees_added"] += 1
                else:
                    result["skipped_existing"] += 1
                continue

            if reporting_category == "fee":
                inserted = _insert_transaction(
                    conn,
                    rulings=rulings,
                    account_id=local_account_id,
                    stripe_txn_id=txn_id,
                    dedupe_key=f"stripe:{txn_id}:fee",
                    txn_date=txn_date,
                    description=base_description,
                    amount_cents=amount_cents if amount_cents <= 0 else -abs(amount_cents),
                    category_id=categories["cogs"],
                    source_category="fee",
                    raw_json=payload_json,
                )
                if inserted:
                    result["fees_added"] += 1
                else:
                    result["skipped_existing"] += 1
                continue

            if reporting_category in {"refund", "partial_capture_reversal"}:
                inserted = _insert_transaction(
                    conn,
                    rulings=rulings,
                    account_id=local_account_id,
                    stripe_txn_id=txn_id,
                    dedupe_key=f"stripe:{txn_id}",
                    txn_date=txn_date,
                    description=base_description,
                    amount_cents=amount_cents,
                    category_id=categories["income_business"],
                    source_category=reporting_category,
                    raw_json=payload_json,
                )
                if inserted:
                    result["refunds_added"] += 1
                else:
                    result["skipped_existing"] += 1
                continue

            if reporting_category in {"dispute", "dispute_reversal", "other_adjustment"}:
                inserted = _insert_transaction(
                    conn,
                    rulings=rulings,
                    account_id=local_account_id,
                    stripe_txn_id=txn_id,
                    dedupe_key=f"stripe:{txn_id}",
                    txn_date=txn_date,
                    description=base_description,
                    amount_cents=amount_cents,
                    category_id=categories["income_business"],
                    source_category=reporting_category,
                    raw_json=payload_json,
                )
                if inserted:
                    result["adjustments_added"] += 1
                else:
                    result["skipped_existing"] += 1
                continue

            if reporting_category == "payout":
                payout_id = source_id or txn_id
                match_status = _dedup_payout_against_plaid(
                    conn,
                    payout_amount_cents=amount_cents,
                    payout_date=txn_date,
                    payout_id=payout_id,
                )
                if match_status == "matched":
                    result["payouts_matched"] += 1
                elif match_status == "ambiguous":
                    result["payouts_ambiguous"] += 1
                else:
                    result["payouts_unmatched"] += 1
                if match_status != "matched":
                    source_arrival = _stripe_get(source_obj, "arrival_date")
                    result["unmatched_payouts"].append({
                        "id": payout_id,
                        "amount_cents": abs(amount_cents),
                        "arrival_date": _utc_date_from_unix(int(source_arrival)) if source_arrival else txn_date,
                    })
                continue

            if reporting_category == "payout_reversal":
                inserted = _insert_transaction(
                    conn,
                    rulings=rulings,
                    account_id=local_account_id,
                    stripe_txn_id=txn_id,
                    dedupe_key=f"stripe:{txn_id}",
                    txn_date=txn_date,
                    description=base_description,
                    amount_cents=amount_cents,
                    category_id=categories["payments_transfers"],
                    source_category=reporting_category,
                    raw_json=payload_json,
                    is_payment=1,
                )
                if inserted:
                    result["adjustments_added"] += 1
                else:
                    result["skipped_existing"] += 1
                continue

            result["skipped_unknown_type"] += 1
            logger.warning(
                "Stripe transaction skipped unknown reporting_category txn_id=%s reporting_category=%s type=%s",
                txn_id,
                reporting_category,
                txn_type,
            )

        rule_changes = rulings.apply()
        effects = rulings.effects()
        result[count_key("rules_applied", saved=True)] = effects["count"] if effects else 0
        result["rule_effects"] = effects
        result["batch_ids"] = record_inserts(
            conn, op="stripe.sync", reason="Your rules on the transactions synced from Stripe",
            selector={"source": "stripe"}, inserted=[], changes=rule_changes, backup_path=str(backup_path),
            actor="system",
        ) if rule_changes else []
        conn.execute(
            """
            UPDATE stripe_connections
               SET sync_cursor = ?,
                   last_sync_at = datetime('now'),
                   status = 'active',
                   updated_at = datetime('now')
             WHERE id = ?
            """,
            (str(max_created), _STRIPE_CONNECTION_ID),
        )
        conn.commit()
        result["max_created"] = max_created
        return result
    except Exception as exc:
        conn.rollback()
        _mark_connection_error(conn)
        raise StripeSyncError(str(exc)) from exc
