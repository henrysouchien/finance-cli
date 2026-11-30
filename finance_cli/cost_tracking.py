"""Cost ledger, guardrails, and alert helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import logging
import math
import sqlite3
from pathlib import Path
from typing import Any, Literal, Mapping

try:
    import alerts

    _HAS_ALERTS = True
except ImportError:  # pragma: no cover - optional dependency
    alerts = None  # type: ignore[assignment]
    _HAS_ALERTS = False

from .analytics import log_event
from .billing import cost_limit_in_force_usd6
from .preview_guard import record_preview_cost_write
from .config import get_db_path
from .db import (
    _create_sync_changelog_trigger_set,
    _resolve_connection_user_id,
    _table_columns,
    _table_exists,
    connect,
)
from .notification_utils import resolve_notification_creds
from .perf import get_request_id

log = logging.getLogger(__name__)

PLAID_ITEM_MONTHLY_USD6 = 300_000
# USD-microdollars per call. Estimates; Plaid pricing varies by plan.
# Bundled endpoints record cost=0 to preserve call-count visibility without
# double-counting (they are gated by PLAID_ITEM_MONTHLY_USD6 at link time).
PLAID_OPERATION_COSTS_USD6: dict[str, int] = {
    "accounts_balance_get": 100_000,
    "liabilities_get": 0,
    "transactions_sync": 0,
    "investments_transactions_get": 0,
    "auth_get": 0,
    "identity_get": 0,
    "item_get": 0,
    "item_remove": 0,
    "link_token_create": 0,
    "item_public_token_exchange": 0,
    "institutions_get_by_id": 0,
}
_MICRODOLLARS_PER_DOLLAR = 1_000_000
_ONE_MILLION_TOKENS = 1_000_000
_CREDENTIAL_REF_HASH_LEN = 16
_GATEWAY_ROUTES_PATH = Path(__file__).resolve().parent / "data" / "gateway_routes.yaml"
ROLE_SETTINGS_PREFIX = "agent.role."
ROLES_SETTINGS_KEY = "agent.roles"
_COST_LEDGER_ATTRIBUTION_COLUMNS: tuple[tuple[str, str], ...] = (
    ("role", "TEXT"),
    ("job_id", "TEXT"),
    ("route", "TEXT"),
    ("credential_ref_hash", "TEXT"),
    ("unit_kind", "TEXT"),
    ("unit_id", "TEXT"),
    ("cost_known", "INTEGER NOT NULL DEFAULT 1"),
)
# Provider spellings that map to one canonical ledger provider.
_PROVIDER_ALIASES: dict[str, str] = {"anthropic": "claude"}
# Non-AI providers that write ledger rows (Plaid API calls); not present in the model catalog.
_KNOWN_API_CALL_PROVIDERS: frozenset[str] = frozenset({"plaid", "stripe", "schwab"})
_COST_LEDGER_REBUILD_COLUMNS: tuple[str, ...] = (
    "id",
    "provider",
    "operation",
    "cost_usd6",
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "model",
    "request_id",
    "is_estimated",
    "idempotency_key",
    "created_at",
    "is_byok",
    "allowance_debit_usd6",
    "credits_debit_usd6",
    "overflow_unattributed_usd6",
    "role",
    "job_id",
    "route",
    "credential_ref_hash",
    "unit_kind",
    "unit_id",
    "cost_known",
)


@dataclass(frozen=True)
class TokenPricing:
    input_usd6_per_million: int
    output_usd6_per_million: int
    cache_creation_usd6_per_million: int = 0
    cache_read_usd6_per_million: int = 0


@dataclass(frozen=True)
class SettlementResult:
    status: Literal["settled", "replay_no_op"]
    ledger_id: int | None
    allowance_debited: int
    credits_debited: int
    overflow_unattributed: int


def _catalog_pricing_tuples(provider: str) -> tuple[tuple[str, TokenPricing], ...]:
    from .ai_model_catalog import load_packaged_catalog

    rows: list[tuple[str, TokenPricing]] = []
    catalog = load_packaged_catalog()
    for entry in catalog.get("models") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("provider") or "").strip().lower() != provider:
            continue
        pricing = entry.get("pricing")
        if not isinstance(pricing, dict):
            continue
        rows.append(
            (
                str(entry.get("prefix") or ""),
                TokenPricing(
                    int(pricing.get("in") or 0),
                    int(pricing.get("out") or 0),
                    int(pricing.get("cache_w") or 0),
                    int(pricing.get("cache_r") or 0),
                ),
            )
        )
    return tuple(rows)


_OPENAI_MODEL_PRICING: tuple[tuple[str, TokenPricing], ...] = _catalog_pricing_tuples("openai")
_CLAUDE_MODEL_PRICING: tuple[tuple[str, TokenPricing], ...] = _catalog_pricing_tuples("claude")


def _coerce_db_path(db_path: str | Path | None) -> str | None:
    if db_path is None:
        return None
    if isinstance(db_path, str) and (db_path == ":memory:" or db_path.startswith("file:")):
        return db_path
    return str(Path(db_path).expanduser().resolve())


def _open_db(db_path: str) -> sqlite3.Connection:
    """Open a DB connection, handling file: URIs correctly."""
    if db_path.startswith("file:"):
        conn = sqlite3.connect(db_path, uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    resolved = Path(db_path).expanduser().resolve()
    try:
        user_id = _resolve_connection_user_id(resolved)
    except ValueError:
        return connect(db_path=resolved, check_same_thread=True)
    return connect(
        db_path=resolved,
        check_same_thread=True,
        user_id=user_id,
    )


def dollars_to_usd6(value: Any) -> int:
    try:
        return max(int(round(float(value) * _MICRODOLLARS_PER_DOLLAR)), 0)
    except (TypeError, ValueError):
        return 0


def _tokens_to_usd6(tokens: int | None, usd6_per_million: int) -> int:
    token_count = max(int(tokens or 0), 0)
    if token_count <= 0 or usd6_per_million <= 0:
        return 0
    return int(round((token_count * usd6_per_million) / _ONE_MILLION_TOKENS))


def _pricing_for_model(
    provider: str, model: str | None, *, conn: sqlite3.Connection | None = None
) -> TokenPricing | None:
    from .ai_model_catalog import resolve_model_entry

    entry = resolve_model_entry(provider, model, conn=conn)
    if entry.pricing is None:
        return None
    return TokenPricing(
        int(entry.pricing.get("in") or 0),
        int(entry.pricing.get("out") or 0),
        int(entry.pricing.get("cache_w") or 0),
        int(entry.pricing.get("cache_r") or 0),
    )


def inspect_model_pricing(
    provider: str, model: str | None, *, conn: sqlite3.Connection | None = None
) -> dict[str, Any]:
    from .ai_model_catalog import resolve_model_entry

    entry = resolve_model_entry(provider, model, conn=conn)
    return {
        "provider": entry.provider,
        "model": entry.model,
        "matched_prefix": entry.matched_prefix,
        "source": entry.source,
        "pricing": dict(entry.pricing) if entry.pricing is not None else None,
        "pricing_source": entry.pricing_source,
        "verified_on": entry.verified_on,
        "pricing_verified": entry.pricing_verified,
        "unpriced": entry.unpriced,
        "tier": entry.tier,
    }


def estimate_ai_cost_usd6(
    provider: str,
    *,
    model: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    cache_creation_tokens: int | None = None,
    cache_read_tokens: int | None = None,
) -> int:
    pricing = _pricing_for_model(provider, model)
    if pricing is None:
        return 0

    return (
        _tokens_to_usd6(input_tokens, pricing.input_usd6_per_million)
        + _tokens_to_usd6(output_tokens, pricing.output_usd6_per_million)
        + _tokens_to_usd6(cache_creation_tokens, pricing.cache_creation_usd6_per_million)
        + _tokens_to_usd6(cache_read_tokens, pricing.cache_read_usd6_per_million)
    )


def hash_credential_ref(credential_ref: str | None) -> str | None:
    """Return the SHA-256 hex prefix stored in ``cost_ledger.credential_ref_hash`` (never the ref itself)."""
    text = str(credential_ref or "").strip()
    if not text:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:_CREDENTIAL_REF_HASH_LEN]


def session_idempotency_key(job_id: str | None, session_id: str, request_id: str) -> str:
    """Deterministic ``cost_ledger.idempotency_key`` for one ``(job_id, session_id, request_id)`` usage record."""
    session = str(session_id or "").strip()
    request = str(request_id or "").strip()
    if not session or not request:
        raise ValueError("session_id and request_id are required for a session usage idempotency key")
    return f"session:{str(job_id or '').strip() or '-'}:{session}:{request}"


def _record_cost_strict(
    conn: sqlite3.Connection,
    provider: str,
    operation: str,
    cost_usd6: int,
    *,
    idempotency_key: str | None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    cache_creation_tokens: int | None = None,
    cache_read_tokens: int | None = None,
    model: str | None = None,
    request_id: str | None = None,
    is_estimated: bool = False,
    is_byok: bool = False,
    allowance_debit_usd6: int = 0,
    credits_debit_usd6: int = 0,
    overflow_unattributed_usd6: int = 0,
    role: str | None = None,
    job_id: str | None = None,
    route: str | None = None,
    credential_ref_hash: str | None = None,
    unit_kind: str | None = None,
    unit_id: str | None = None,
    cost_known: bool = True,
) -> int:
    normalized_cost = max(int(cost_usd6), 0)
    normalized_provider, provider_known = normalize_cost_provider(provider)
    if provider_known and not cost_known and normalized_cost != 0:
        raise ValueError("cost_known=False rows must record cost_usd6 = 0 (unpriced, not priced)")
    effective_cost_known = bool(cost_known) and provider_known
    columns: dict[str, Any] = {
        "provider": normalized_provider,
        "operation": str(operation or "").strip(),
        "cost_usd6": normalized_cost,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_tokens": cache_creation_tokens,
        "cache_read_tokens": cache_read_tokens,
        "model": model,
        "request_id": get_request_id() if request_id is None else request_id,
        "is_estimated": 1 if is_estimated else 0,
        "idempotency_key": idempotency_key,
        "is_byok": 1 if is_byok else 0,
        "allowance_debit_usd6": max(int(allowance_debit_usd6), 0),
        "credits_debit_usd6": max(int(credits_debit_usd6), 0),
        "overflow_unattributed_usd6": max(int(overflow_unattributed_usd6), 0),
    }
    # Migration 112 attribution columns are written only when supplied so
    # unattributed callers keep the pre-112 insert shape (cost_known defaults to 1).
    for name, value in (
        ("role", role),
        ("job_id", job_id),
        ("route", route),
        ("credential_ref_hash", credential_ref_hash),
        ("unit_kind", unit_kind),
        ("unit_id", unit_id),
    ):
        if value is not None:
            columns[name] = str(value)
    if not effective_cost_known:
        columns["cost_known"] = 0
    names = ", ".join(columns)
    placeholders = ", ".join("?" for _ in columns)
    cursor = conn.execute(
        f"INSERT INTO cost_ledger ({names}) VALUES ({placeholders})",
        tuple(columns.values()),
    )
    record_preview_cost_write(1)
    return int(cursor.lastrowid)


def record_cost(
    db_path: str | Path | None,
    provider: str,
    operation: str,
    cost_usd6: int,
    *,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    cache_creation_tokens: int | None = None,
    cache_read_tokens: int | None = None,
    model: str | None = None,
    request_id: str | None = None,
    is_estimated: bool = False,
    idempotency_key: str | None = None,
    role: str | None = None,
    job_id: str | None = None,
    route: str | None = None,
    credential_ref: str | None = None,
    unit_kind: str | None = None,
    unit_id: str | None = None,
    cost_known: bool = True,
) -> None:
    resolved_db_path = _coerce_db_path(db_path)
    if resolved_db_path is None:
        return

    try:
        with _open_db(resolved_db_path) as conn:
            _record_cost_strict(
                conn,
                provider,
                operation,
                cost_usd6,
                idempotency_key=idempotency_key,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cache_creation_tokens=cache_creation_tokens,
                cache_read_tokens=cache_read_tokens,
                model=model,
                request_id=request_id,
                is_estimated=is_estimated,
                role=role,
                job_id=job_id,
                route=route,
                credential_ref_hash=hash_credential_ref(credential_ref),
                unit_kind=unit_kind,
                unit_id=unit_id,
                cost_known=cost_known,
            )
            conn.commit()
    except Exception as exc:
        log.warning("Failed to record cost: %s", exc)


def resolve_cost_db_path(db_path_or_conn: Any) -> str | Path | None:
    """Resolve the ledger DB path for a local connection, path, or ``None``."""
    if isinstance(db_path_or_conn, sqlite3.Connection):
        from .db import _connected_main_db_path

        return _connected_main_db_path(db_path_or_conn)

    return db_path_or_conn


def record_api_call(
    conn: Any,
    provider: str,
    operation: str,
    *,
    cost_usd6: int = 0,
    request_id: str | None = None,
    is_estimated: bool = False,
) -> None:
    """Write one ``cost_ledger`` row for an outbound API request. Never raises."""
    try:
        db_path = resolve_cost_db_path(conn)
        if db_path is None or _coerce_db_path(db_path) is None:
            return
        if (
            isinstance(conn, sqlite3.Connection)
            and getattr(conn, "in_transaction", False)
        ):
            # An open write transaction on ``conn`` would block a second connection; write on it directly.
            _record_cost_strict(
                conn,
                provider,
                operation,
                cost_usd6,
                idempotency_key=None,
                request_id=request_id,
                is_estimated=is_estimated,
            )
            return
        record_cost(
            db_path,
            provider=provider,
            operation=operation,
            cost_usd6=cost_usd6,
            request_id=request_id,
            is_estimated=is_estimated,
            idempotency_key=None,
        )
    except Exception as exc:
        log.warning("Failed to record cost: %s", exc)


def _effective_cost_limit(conn: sqlite3.Connection, provider: str, period: str) -> int | None:
    row = conn.execute(
        """
        SELECT limit_usd6, system_limit_usd6
        FROM cost_limits
        WHERE provider = ?
          AND period = ?
          AND is_active = 1
        """,
        (provider, period),
    ).fetchone()
    if row is None:
        return None
    return cost_limit_in_force_usd6(provider, period, row["limit_usd6"], row["system_limit_usd6"])


def _credit_balance_usd6(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()
    return max(int(row["balance_usd6"] if row is not None else 0), 0)


def _idempotency_key_exists(conn: sqlite3.Connection, idempotency_key: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM cost_ledger WHERE idempotency_key = ? LIMIT 1",
        (idempotency_key,),
    ).fetchone()
    return row is not None


def _settle_in_open_transaction(
    conn: sqlite3.Connection,
    provider: str,
    operation: str,
    cost_usd6: int,
    idempotency_key: str,
    *,
    is_byok: bool,
    input_tokens: int | None,
    output_tokens: int | None,
    cache_creation_tokens: int | None,
    cache_read_tokens: int | None,
    model: str | None,
    request_id: str | None,
    is_estimated: bool,
    attribution: Mapping[str, Any],
) -> SettlementResult:
    """Insert one ``cost_ledger`` row and settle allowance/credits; the caller owns the open transaction.

    Returns ``replay_no_op`` (nothing written) when ``idempotency_key`` already exists. Any other
    ``sqlite3.IntegrityError`` (for example a ``provider`` CHECK failure) propagates.
    """
    common: dict[str, Any] = {
        "idempotency_key": idempotency_key,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_tokens": cache_creation_tokens,
        "cache_read_tokens": cache_read_tokens,
        "model": model,
        "request_id": request_id,
        "is_estimated": is_estimated,
        **attribution,
    }
    if is_byok:
        try:
            ledger_id = _record_cost_strict(conn, provider, operation, cost_usd6, is_byok=True, **common)
        except sqlite3.IntegrityError:
            if not _idempotency_key_exists(conn, idempotency_key):
                raise
            return SettlementResult("replay_no_op", None, 0, 0, 0)
        return SettlementResult("settled", ledger_id, 0, 0, 0)

    effective_cap = _effective_cost_limit(conn, provider, "monthly")
    if effective_cap is None:
        allowance_debit = cost_usd6
    else:
        mtd_prior = _provider_spent_in_period(conn, provider, "monthly")
        remaining_allowance = max(effective_cap - mtd_prior, 0)
        allowance_debit = min(cost_usd6, remaining_allowance)

    overflow = cost_usd6 - allowance_debit
    credit_debit = min(overflow, _credit_balance_usd6(conn)) if overflow > 0 else 0
    overflow_unattributed = overflow - credit_debit

    try:
        ledger_id = _record_cost_strict(
            conn,
            provider,
            operation,
            cost_usd6,
            allowance_debit_usd6=allowance_debit,
            credits_debit_usd6=credit_debit,
            overflow_unattributed_usd6=overflow_unattributed,
            **common,
        )
    except sqlite3.IntegrityError:
        if not _idempotency_key_exists(conn, idempotency_key):
            raise
        return SettlementResult("replay_no_op", None, 0, 0, 0)

    if credit_debit > 0:
        conn.execute(
            """
            INSERT INTO credit_ledger (source, amount_usd6, cost_ledger_idempotency_key, notes)
            VALUES ('consume', ?, ?, ?)
            """,
            (-credit_debit, idempotency_key, f"auto: {operation}"),
        )
        conn.execute(
            """
            UPDATE credit_balance
               SET balance_usd6 = balance_usd6 - ?,
                   updated_at = datetime('now')
             WHERE id = 1
            """,
            (credit_debit,),
        )

    return SettlementResult(
        status="settled",
        ledger_id=ledger_id,
        allowance_debited=allowance_debit,
        credits_debited=credit_debit,
        overflow_unattributed=overflow_unattributed,
    )


def _attribution_kwargs(
    *,
    role: str | None,
    job_id: str | None,
    route: str | None,
    credential_ref: str | None,
    unit_kind: str | None,
    unit_id: str | None,
    cost_known: bool,
) -> dict[str, Any]:
    return {
        "role": role,
        "job_id": job_id,
        "route": route,
        "credential_ref_hash": hash_credential_ref(credential_ref),
        "unit_kind": unit_kind,
        "unit_id": unit_id,
        "cost_known": cost_known,
    }


def record_and_settle_cost(
    db_path: str | Path,
    provider: str,
    operation: str,
    cost_usd6: int,
    idempotency_key: str,
    *,
    is_byok: bool = False,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    cache_creation_tokens: int | None = None,
    cache_read_tokens: int | None = None,
    model: str | None = None,
    request_id: str | None = None,
    is_estimated: bool = False,
    role: str | None = None,
    job_id: str | None = None,
    route: str | None = None,
    credential_ref: str | None = None,
    unit_kind: str | None = None,
    unit_id: str | None = None,
    cost_known: bool = True,
) -> SettlementResult:
    resolved_db_path = _coerce_db_path(db_path)
    if resolved_db_path is None:
        raise ValueError("db_path is required")
    normalized_key = str(idempotency_key or "").strip()
    if not normalized_key:
        raise ValueError("idempotency_key is required")

    normalized_provider = normalize_cost_provider(provider)[0]
    normalized_cost = max(int(cost_usd6), 0)
    attribution = _attribution_kwargs(
        role=role,
        job_id=job_id,
        route=route,
        credential_ref=credential_ref,
        unit_kind=unit_kind,
        unit_id=unit_id,
        cost_known=cost_known,
    )
    conn = _open_db(resolved_db_path)
    try:
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("BEGIN IMMEDIATE")
        result = _settle_in_open_transaction(
            conn,
            normalized_provider,
            operation,
            normalized_cost,
            normalized_key,
            is_byok=is_byok,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_creation_tokens=cache_creation_tokens,
            cache_read_tokens=cache_read_tokens,
            model=model,
            request_id=request_id,
            is_estimated=is_estimated,
            attribution=attribution,
        )
        if result.status == "replay_no_op":
            conn.rollback()
        else:
            conn.commit()
        return result
    except Exception:
        if getattr(conn, "in_transaction", False):
            conn.rollback()
        raise
    finally:
        conn.close()


def _period_bucket(period: str) -> str:
    now = datetime.now(timezone.utc)
    if period == "monthly":
        return now.strftime("%Y-%m")
    return now.strftime("%Y-%m-%d")


def _provider_spent_in_period(conn: sqlite3.Connection, provider: str, period: str) -> int:
    if period == "daily":
        row = conn.execute(
            """
            SELECT COALESCE(SUM(cost_usd6), 0) AS spent
            FROM cost_ledger
            WHERE provider = ?
              AND COALESCE(is_byok, 0) = 0
              AND created_at >= datetime('now', 'start of day')
            """,
            (provider,),
        ).fetchone()
    else:
        row = conn.execute(
            """
            SELECT COALESCE(SUM(cost_usd6), 0) AS spent
            FROM cost_ledger
            WHERE provider = ?
              AND COALESCE(is_byok, 0) = 0
              AND strftime('%Y-%m', created_at) = strftime('%Y-%m', 'now')
            """,
            (provider,),
        ).fetchone()
    return int(row["spent"] if row is not None else 0)


def _total_spent_in_period(conn: sqlite3.Connection, period: str) -> int:
    if period == "daily":
        row = conn.execute(
            """
            SELECT COALESCE(SUM(cost_usd6), 0) AS spent
            FROM cost_ledger
            WHERE COALESCE(is_byok, 0) = 0
              AND created_at >= datetime('now', 'start of day')
            """
        ).fetchone()
    else:
        row = conn.execute(
            """
            SELECT COALESCE(SUM(cost_usd6), 0) AS spent
            FROM cost_ledger
            WHERE COALESCE(is_byok, 0) = 0
              AND strftime('%Y-%m', created_at) = strftime('%Y-%m', 'now')
            """
        ).fetchone()
    return int(row["spent"] if row is not None else 0)


def _fire_cost_alert(
    db_path: str | Path | None,
    provider: str,
    period: str,
    spent_usd6: int,
    limit_usd6: int,
    source: str = "api",
) -> None:
    resolved_db_path = _coerce_db_path(db_path)
    if resolved_db_path is None:
        return

    period_bucket = _period_bucket(period)
    try:
        with _open_db(resolved_db_path) as conn:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO cost_alert_log (
                    provider,
                    period,
                    threshold,
                    period_bucket
                ) VALUES (?, ?, ?, ?)
                """,
                (provider, period, "100pct", period_bucket),
            )
            conn.commit()
            if cursor.rowcount == 0:
                return

            if _HAS_ALERTS:
                try:
                    _db_str = str(resolved_db_path)
                    if _db_str == ":memory:" or _db_str.startswith("file:"):
                        _is_user_scoped = False
                    else:
                        _is_user_scoped = Path(resolved_db_path).resolve() != get_db_path()
                    creds = resolve_notification_creds(conn, "telegram", require=_is_user_scoped)
                    alerts.send(
                        (
                            f"Cost alert: {provider} {period} spend "
                            f"${spent_usd6 / _MICRODOLLARS_PER_DOLLAR:.2f} "
                            f"reached limit ${limit_usd6 / _MICRODOLLARS_PER_DOLLAR:.2f}"
                        ),
                        channel="telegram",
                        **creds,
                    )
                except Exception as exc:  # pragma: no cover - optional dependency path
                    log.warning("Failed to send cost alert notification: %s", exc)
    except Exception:
        return

    log_event(
        resolved_db_path,
        "cost.limit_warning",
        outcome="succeeded",
        source=source,
        properties={"provider": provider, "period": period, "spent_pct": 100},
    )


def check_cost_limit(
    db_path: str | Path | None,
    provider: str,
    projected_cost_usd6: int = 0,
    source: str = "api",
) -> tuple[bool, str | None]:
    resolved_db_path = _coerce_db_path(db_path)
    if resolved_db_path is None:
        return True, None

    raw_provider = str(provider or "").strip().lower()
    normalized_provider = "all" if raw_provider == "all" else normalize_cost_provider(raw_provider)[0]
    projected_total = max(int(projected_cost_usd6), 0)
    blocked_reason: str | None = None

    with _open_db(resolved_db_path) as conn:
        # Use COMPAT_ROW_FACTORY so it works with both sqlite3 and sqlcipher connections
        from finance_cli.db import COMPAT_ROW_FACTORY
        conn.row_factory = COMPAT_ROW_FACTORY
        conn.execute("PRAGMA query_only = ON")

        for check_provider in (normalized_provider, "all"):
            for period in ("daily", "monthly"):
                limit_row = conn.execute(
                    """
                    SELECT limit_usd6, system_limit_usd6, action
                    FROM cost_limits
                    WHERE provider = ?
                      AND period = ?
                      AND is_active = 1
                    """,
                    (check_provider, period),
                ).fetchone()
                if limit_row is None:
                    continue
                limit_usd6 = cost_limit_in_force_usd6(
                    check_provider,
                    period,
                    limit_row["limit_usd6"],
                    limit_row["system_limit_usd6"],
                )
                if limit_usd6 is None:
                    continue

                if check_provider == "all":
                    spent = _total_spent_in_period(conn, period)
                else:
                    spent = _provider_spent_in_period(conn, normalized_provider, period)

                projected_spend = spent + projected_total
                if projected_spend < limit_usd6:
                    continue

                projected_dollars = projected_spend / _MICRODOLLARS_PER_DOLLAR
                limit_dollars = limit_usd6 / _MICRODOLLARS_PER_DOLLAR
                message = (
                    f"{check_provider} {period} limit reached "
                    f"(${projected_dollars:.2f} / ${limit_dollars:.2f})"
                )

                if str(limit_row["action"] or "warn") == "block" and blocked_reason is None:
                    blocked_reason = message

                _fire_cost_alert(
                    resolved_db_path,
                    check_provider,
                    period,
                    projected_spend,
                    limit_usd6,
                    source=source,
                )

    if blocked_reason is not None:
        return False, blocked_reason
    return True, None


def prune_cost_ledger(conn: sqlite3.Connection, retention_days: int = 365) -> None:
    conn.execute(
        """
        DELETE FROM cost_ledger
        WHERE created_at < datetime('now', ?)
        """,
        (f"-{int(retention_days)} days",),
    )


def apply_migration_112(conn: Any) -> None:
    """Migration 112: ``cost_ledger`` attribution columns and 061 sync-trigger refresh.

    Idempotent: adds only the missing attribution columns (``role``, ``job_id``, ``route``,
    ``credential_ref_hash``, ``unit_kind``, ``unit_id``, ``cost_known``), then regenerates the
    ``_sync_log_cost_ledger_insert|update|delete`` triggers from the live schema so
    ``_sync_changelog`` payloads carry them.
    The caller records the ``schema_version`` row.
    """
    existing = _table_columns(conn, "cost_ledger")
    for name, declaration in _COST_LEDGER_ATTRIBUTION_COLUMNS:
        if name not in existing:
            conn.execute(f"ALTER TABLE cost_ledger ADD COLUMN {name} {declaration}")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cost_ledger_role_job ON cost_ledger(role, job_id)"
    )
    if _table_exists(conn, "_sync_changelog"):
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_cost_ledger_{op}"')
        _create_sync_changelog_trigger_set(conn, "cost_ledger")


def known_cost_providers() -> frozenset[str]:
    """Canonical provider names the ledger prices or meters.

    Union of ``ai_model_catalog.yaml`` (``providers`` keys and ``models[*].provider``),
    ``gateway_routes.yaml`` (role ``provider``, ``routes[*].provider`` and
    ``egress.allowed_providers``) and ``_KNOWN_API_CALL_PROVIDERS``, each normalized through
    ``_PROVIDER_ALIASES``.
    """
    from .ai_model_catalog import load_packaged_catalog

    raw_names: list[Any] = list(_KNOWN_API_CALL_PROVIDERS)
    catalog = load_packaged_catalog()
    providers = catalog.get("providers") or {}
    if isinstance(providers, Mapping):
        raw_names.extend(providers)
    for model in catalog.get("models") or []:
        if isinstance(model, Mapping):
            raw_names.append(model.get("provider"))

    gateway = load_packaged_gateway_routes()
    roles = gateway.get("roles") or {}
    if isinstance(roles, Mapping):
        for role in roles.values():
            if not isinstance(role, Mapping):
                continue
            raw_names.append(role.get("provider"))
            for route in role.get("routes") or []:
                if isinstance(route, Mapping):
                    raw_names.append(route.get("provider"))
    egress = gateway.get("egress") or {}
    if isinstance(egress, Mapping):
        allowed = egress.get("allowed_providers") or []
        if isinstance(allowed, (list, tuple)):
            raw_names.extend(allowed)

    names: set[str] = set()
    for value in raw_names:
        name = str(value or "").strip().lower()
        if name:
            names.add(_PROVIDER_ALIASES.get(name, name))
    return frozenset(names)


def normalize_cost_provider(provider: Any) -> tuple[str, bool]:
    """Return ``(ledger_provider, is_known)`` for a caller-supplied provider.

    Known providers (see :func:`known_cost_providers`) normalize to their canonical name. Any other
    non-empty provider becomes ``unknown:<name>`` with ``is_known = False``. Empty input yields
    ``("", False)``; ``unknown:`` inputs are kept (idempotent) unless the name is empty.
    """
    raw = str(provider or "").strip().lower()
    if not raw:
        return "", False
    if raw.startswith("unknown:"):
        inner = raw[len("unknown:"):].strip()
        if not inner:
            return "", False
        return f"unknown:{inner}", False
    canon = _PROVIDER_ALIASES.get(raw, raw)
    if canon in known_cost_providers():
        return canon, True
    return f"unknown:{canon}", False


def apply_migration_114(conn: Any) -> None:
    """Migration 114: rebuild ``cost_ledger`` with an open ``provider`` CHECK.

    Replaces ``CHECK (provider IN ('claude', 'openai', 'plaid'))`` with
    ``CHECK (length(trim(provider)) > 0)``. SQLite cannot alter a CHECK in place, so the table is
    rebuilt inside a savepoint: rows are copied ordered by ``id``, ``sqlite_sequence`` is restored to
    at least its prior value, the four indexes are recreated, and the ``_sync_log_cost_ledger_*``
    triggers are regenerated afterwards. Idempotent. The caller records the
    ``schema_version`` row.
    """
    if not _table_exists(conn, "cost_ledger") and _table_exists(conn, "cost_ledger_new"):
        conn.execute("ALTER TABLE cost_ledger_new RENAME TO cost_ledger")

    existing = _table_columns(conn, "cost_ledger")
    if any(name not in existing for name, _ in _COST_LEDGER_ATTRIBUTION_COLUMNS):
        apply_migration_112(conn)

    prior_seq: int | None = None
    if _table_exists(conn, "sqlite_sequence"):
        seq_row = conn.execute("SELECT seq FROM sqlite_sequence WHERE name = 'cost_ledger'").fetchone()
        if seq_row is not None and seq_row[0] is not None:
            prior_seq = int(seq_row[0])

    columns = ", ".join(_COST_LEDGER_REBUILD_COLUMNS)
    conn.execute("SAVEPOINT cost_ledger_114_rebuild")
    try:
        conn.execute("DROP TABLE IF EXISTS cost_ledger_new")
        conn.execute(
            """
            CREATE TABLE cost_ledger_new (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT NOT NULL CHECK (length(trim(provider)) > 0),
                operation TEXT NOT NULL,
                cost_usd6 INTEGER NOT NULL,
                input_tokens INTEGER,
                output_tokens INTEGER,
                cache_creation_tokens INTEGER,
                cache_read_tokens INTEGER,
                model TEXT,
                request_id TEXT,
                is_estimated INTEGER NOT NULL DEFAULT 0,
                idempotency_key TEXT UNIQUE,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                is_byok INTEGER NOT NULL DEFAULT 0,
                allowance_debit_usd6 INTEGER NOT NULL DEFAULT 0,
                credits_debit_usd6 INTEGER NOT NULL DEFAULT 0,
                overflow_unattributed_usd6 INTEGER NOT NULL DEFAULT 0,
                role TEXT,
                job_id TEXT,
                route TEXT,
                credential_ref_hash TEXT,
                unit_kind TEXT,
                unit_id TEXT,
                cost_known INTEGER NOT NULL DEFAULT 1
            )
            """
        )
        conn.execute(
            f"INSERT INTO cost_ledger_new ({columns}) SELECT {columns} FROM cost_ledger ORDER BY id"
        )
        conn.execute("DROP TABLE cost_ledger")
        conn.execute("ALTER TABLE cost_ledger_new RENAME TO cost_ledger")

        if prior_seq is not None:
            updated = conn.execute(
                "UPDATE sqlite_sequence SET seq = ? WHERE name = 'cost_ledger' AND seq < ?",
                (prior_seq, prior_seq),
            )
            if updated.rowcount == 0 and conn.execute(
                "SELECT 1 FROM sqlite_sequence WHERE name = 'cost_ledger'"
            ).fetchone() is None:
                conn.execute(
                    "INSERT INTO sqlite_sequence (name, seq) VALUES ('cost_ledger', ?)", (prior_seq,)
                )

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cost_provider_created ON cost_ledger(provider, created_at)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cost_operation_created ON cost_ledger(operation, created_at)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_cost_created ON cost_ledger(created_at)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cost_ledger_role_job ON cost_ledger(role, job_id)"
        )
        conn.execute("RELEASE cost_ledger_114_rebuild")
    except Exception:
        conn.execute("ROLLBACK TO SAVEPOINT cost_ledger_114_rebuild")
        conn.execute("RELEASE cost_ledger_114_rebuild")
        raise

    if _table_exists(conn, "_sync_changelog"):
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_cost_ledger_{op}"')
        _create_sync_changelog_trigger_set(conn, "cost_ledger")

def _ledger_provider_for_summary(summary: Any, route: str | None) -> str:
    raw = str(getattr(summary, "provider", None) or "").strip().lower()
    if not raw and route:
        raw = str(route).split("/", 1)[0].strip().lower()
    provider, _known = normalize_cost_provider(raw)
    if not provider:
        raise ValueError(
            "cannot derive a cost_ledger provider: session usage summary provider and route are empty"
        )
    return provider


def record_session_usage_summary(
    db_path_or_conn: str | Path | Any,
    summary: Any,
    *,
    role: str | None = None,
    job_id: str | None = None,
    route: str | None = None,
    credential_ref: str | None = None,
    operation: str | None = None,
    is_byok: bool = False,
) -> SettlementResult:
    """Write one attributed ``cost_ledger`` row for a ``SessionUsageSummary`` (per-child billing).

    Idempotent on ``(job_id, session_id, request_id)``: a replay returns ``replay_no_op`` and writes
    nothing. ``summary.cost_known is False`` records ``cost_usd6 = 0`` with ``cost_known = 0`` (unpriced,
    never a priced ``$0``). Given a path, settlement runs through :func:`record_and_settle_cost`; given an
    open connection, the row is settled inside the caller's transaction (committed only when this call
    opened it).
    """
    session_id = str(getattr(summary, "session_id", "") or "").strip()
    request_id = str(getattr(summary, "request_id", "") or "").strip()
    idempotency_key = session_idempotency_key(job_id, session_id, request_id)
    provider = _ledger_provider_for_summary(summary, route)
    provider_known = normalize_cost_provider(provider)[1]
    summary_cost_known = bool(getattr(summary, "cost_known", True))
    cost_known = summary_cost_known and provider_known
    cost_usd6 = dollars_to_usd6(getattr(summary, "cost", 0.0)) if summary_cost_known else 0
    raw_unit_kind = str(getattr(summary, "unit_kind", "") or "").strip()
    unit_kind = None if raw_unit_kind.lower() in {"", "none"} else raw_unit_kind
    raw_unit_id = getattr(summary, "unit_id", None)
    unit_id = None if raw_unit_id is None or not str(raw_unit_id).strip() else str(raw_unit_id)
    effective_operation = operation or f"agent_{str(role or 'session').strip() or 'session'}"
    model = getattr(summary, "model", None) or getattr(summary, "provider_reported_model", None)
    usage = {
        "input_tokens": int(getattr(summary, "input_tokens", 0) or 0),
        "output_tokens": int(getattr(summary, "output_tokens", 0) or 0),
        "cache_creation_tokens": int(getattr(summary, "cache_creation_tokens", 0) or 0),
        "cache_read_tokens": int(getattr(summary, "cache_read_tokens", 0) or 0),
        "model": model,
        "request_id": request_id,
        "is_estimated": False,
    }

    if isinstance(db_path_or_conn, (str, Path)):
        return record_and_settle_cost(
            db_path_or_conn,
            provider,
            effective_operation,
            cost_usd6,
            idempotency_key,
            is_byok=is_byok,
            role=role,
            job_id=job_id,
            route=route,
            credential_ref=credential_ref,
            unit_kind=unit_kind,
            unit_id=unit_id,
            cost_known=cost_known,
            **usage,
        )

    conn = db_path_or_conn
    owns_transaction = not getattr(conn, "in_transaction", False)
    try:
        if owns_transaction:
            conn.execute("BEGIN IMMEDIATE")
        result = _settle_in_open_transaction(
            conn,
            provider,
            effective_operation,
            cost_usd6,
            idempotency_key,
            is_byok=is_byok,
            attribution=_attribution_kwargs(
                role=role,
                job_id=job_id,
                route=route,
                credential_ref=credential_ref,
                unit_kind=unit_kind,
                unit_id=unit_id,
                cost_known=cost_known,
            ),
            **usage,
        )
        if owns_transaction:
            if result.status == "replay_no_op":
                conn.rollback()
            else:
                conn.commit()
        return result
    except Exception:
        if owns_transaction and getattr(conn, "in_transaction", False):
            conn.rollback()
        raise


def load_packaged_gateway_routes() -> dict[str, Any]:
    """Parse the packaged ``gateway_routes.yaml`` role defaults and egress policy."""
    import yaml

    raw = yaml.safe_load(_GATEWAY_ROUTES_PATH.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError("gateway_routes.yaml must parse to a mapping")
    return raw


def role_setting_key(role: str, field: str) -> str:
    """``settings.key`` holding one DB-resident role override (for example ``agent.role.advisor.max_budget_usd``)."""
    return f"{ROLE_SETTINGS_PREFIX}{str(role).strip().lower()}.{field}"


def _coerce_budget_usd(value: Any, *, source: str) -> float:
    try:
        budget = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"invalid max_budget_usd {value!r} from {source}") from None
    if not math.isfinite(budget) or budget < 0:
        raise ValueError(f"invalid max_budget_usd {value!r} from {source}: must be a finite number >= 0")
    return budget


def load_role_overrides(conn: Any, role: str) -> dict[str, Any]:
    """DB-resident overrides for ``role`` from ``settings``.

    Reads the JSON object at ``agent.roles`` (``{role: {max_budget_usd, provider, model}}``), then
    per-key rows ``agent.role.<role>.max_budget_usd|provider|model``, which win over the JSON object.
    """
    overrides: dict[str, Any] = {}
    if conn is None or not _table_exists(conn, "settings"):
        return overrides
    role_key = str(role or "").strip().lower()
    row = conn.execute("SELECT value FROM settings WHERE key = ?", (ROLES_SETTINGS_KEY,)).fetchone()
    if row is not None and row[0] not in (None, ""):
        try:
            parsed = json.loads(row[0])
        except (TypeError, ValueError):
            raise ValueError(f"settings {ROLES_SETTINGS_KEY!r} must be a JSON object") from None
        if not isinstance(parsed, Mapping):
            raise ValueError(f"settings {ROLES_SETTINGS_KEY!r} must be a JSON object")
        entry = parsed.get(role_key)
        if isinstance(entry, Mapping):
            for field in ("max_budget_usd", "provider", "model"):
                if entry.get(field) not in (None, ""):
                    overrides[field] = entry[field]
    for field in ("max_budget_usd", "provider", "model"):
        row = conn.execute(
            "SELECT value FROM settings WHERE key = ?", (role_setting_key(role_key, field),)
        ).fetchone()
        if row is not None and row[0] not in (None, ""):
            overrides[field] = row[0]
    return overrides


def resolve_effective_role_budget_usd(
    role: str,
    *,
    conn: Any | None = None,
    skill_max_budget_usd: float | None = None,
) -> float | None:
    """Soft per-run dollar budget for ``role``: ``min(role cap, skill_max_budget_usd)`` when both exist.

    The role cap is the ``gateway_routes.yaml`` default overlaid by the DB-resident ``settings`` override
    (see :func:`load_role_overrides`). Returns ``None`` when neither a role cap nor a skill cap exists.
    """
    role_key = str(role or "").strip().lower()
    roles = load_packaged_gateway_routes().get("roles") or {}
    role_entry = roles.get(role_key)
    role_cap: float | None = None
    if isinstance(role_entry, Mapping) and role_entry.get("max_budget_usd") is not None:
        role_cap = _coerce_budget_usd(role_entry["max_budget_usd"], source="gateway_routes.yaml")
    override = load_role_overrides(conn, role_key).get("max_budget_usd")
    if override is not None:
        role_cap = _coerce_budget_usd(override, source=f"settings override for role {role_key!r}")
    caps = [cap for cap in (role_cap, None if skill_max_budget_usd is None else _coerce_budget_usd(skill_max_budget_usd, source="skill max_budget_usd")) if cap is not None]
    return min(caps) if caps else None


def cost_report_by_role(conn: Any, *, job_id: str | None = None) -> dict[str, Any]:
    """Aggregate ``cost_ledger`` by ``role`` (optionally one ``job_id``).

    Per-role totals sum to ``total_cost_usd6``. ``unpriced_rows`` counts ``cost_known = 0`` rows,
    which carry ``cost_usd6 = 0`` because their price is unknown, not because they were free.
    Rows without a role are reported under ``"unattributed"``.
    """
    where = ""
    params: tuple[Any, ...] = ()
    if job_id is not None:
        where = "WHERE job_id = ?"
        params = (str(job_id),)
    rows = conn.execute(
        f"""
        SELECT COALESCE(role, 'unattributed'),
               COUNT(*),
               COALESCE(SUM(cost_usd6), 0),
               COALESCE(SUM(CASE WHEN cost_known = 0 THEN 0 ELSE 1 END), 0),
               COALESCE(SUM(CASE WHEN cost_known = 0 THEN 1 ELSE 0 END), 0),
               COALESCE(SUM(input_tokens), 0),
               COALESCE(SUM(output_tokens), 0)
          FROM cost_ledger
          {where}
         GROUP BY COALESCE(role, 'unattributed')
         ORDER BY 3 DESC, 1 ASC
        """,
        params,
    ).fetchall()
    roles: dict[str, dict[str, Any]] = {}
    for name, count, cost, known, unpriced, input_tokens, output_tokens in (tuple(row) for row in rows):
        roles[str(name)] = {
            "rows": int(count),
            "cost_usd6": int(cost),
            "cost_usd": int(cost) / _MICRODOLLARS_PER_DOLLAR,
            "known_cost_rows": int(known),
            "unpriced_rows": int(unpriced),
            "input_tokens": int(input_tokens),
            "output_tokens": int(output_tokens),
        }
    total_cost = sum(entry["cost_usd6"] for entry in roles.values())
    return {
        "by": "role",
        "job_id": job_id,
        "total_cost_usd6": total_cost,
        "total_cost_usd": total_cost / _MICRODOLLARS_PER_DOLLAR,
        "rows": sum(entry["rows"] for entry in roles.values()),
        "known_cost_rows": sum(entry["known_cost_rows"] for entry in roles.values()),
        "unpriced_rows": sum(entry["unpriced_rows"] for entry in roles.values()),
        "roles": roles,
    }


def cost_report_by_provider(
    conn: Any, *, job_id: str | None = None, calls: bool = False
) -> dict[str, Any]:
    """Aggregate ``cost_ledger`` by ``provider`` then ``operation`` (optionally one ``job_id``).

    Default view excludes zero-cost priced rows (``cost_usd6 > 0 OR cost_known = 0``); ``calls=True``
    counts every ledger row, so zero-cost API-call rows appear. ``unpriced_rows`` counts
    ``cost_known = 0`` rows.
    """
    clauses: list[str] = []
    params: list[Any] = []
    if not calls:
        clauses.append("(cost_usd6 > 0 OR cost_known = 0)")
    if job_id is not None:
        clauses.append("job_id = ?")
        params.append(str(job_id))
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = conn.execute(
        f"""
        SELECT provider,
               operation,
               COUNT(*),
               COALESCE(SUM(cost_usd6), 0),
               COALESCE(SUM(CASE WHEN cost_known = 0 THEN 0 ELSE 1 END), 0),
               COALESCE(SUM(CASE WHEN cost_known = 0 THEN 1 ELSE 0 END), 0),
               COALESCE(SUM(input_tokens), 0),
               COALESCE(SUM(output_tokens), 0)
          FROM cost_ledger
          {where}
         GROUP BY provider, operation
         ORDER BY provider ASC, 4 DESC, operation ASC
        """,
        tuple(params),
    ).fetchall()
    providers: dict[str, dict[str, Any]] = {}
    for provider, operation, count, cost, known, unpriced, input_tokens, output_tokens in (
        tuple(row) for row in rows
    ):
        entry = providers.setdefault(
            str(provider),
            {
                "rows": 0,
                "calls": 0,
                "cost_usd6": 0,
                "cost_usd": 0.0,
                "known_cost_rows": 0,
                "unpriced_rows": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "operations": {},
            },
        )
        entry["rows"] += int(count)
        entry["calls"] += int(count)
        entry["cost_usd6"] += int(cost)
        entry["known_cost_rows"] += int(known)
        entry["unpriced_rows"] += int(unpriced)
        entry["input_tokens"] += int(input_tokens)
        entry["output_tokens"] += int(output_tokens)
        entry["operations"][str(operation)] = {
            "rows": int(count),
            "calls": int(count),
            "cost_usd6": int(cost),
            "cost_usd": int(cost) / _MICRODOLLARS_PER_DOLLAR,
            "known_cost_rows": int(known),
            "unpriced_rows": int(unpriced),
        }
    for entry in providers.values():
        entry["cost_usd"] = entry["cost_usd6"] / _MICRODOLLARS_PER_DOLLAR
    total_cost = sum(entry["cost_usd6"] for entry in providers.values())
    return {
        "by": "provider",
        "calls": bool(calls),
        "job_id": job_id,
        "total_cost_usd6": total_cost,
        "total_cost_usd": total_cost / _MICRODOLLARS_PER_DOLLAR,
        "rows": sum(entry["rows"] for entry in providers.values()),
        "total_calls": sum(entry["calls"] for entry in providers.values()),
        "known_cost_rows": sum(entry["known_cost_rows"] for entry in providers.values()),
        "unpriced_rows": sum(entry["unpriced_rows"] for entry in providers.values()),
        "providers": providers,
    }


__all__ = [
    "PLAID_ITEM_MONTHLY_USD6",
    "PLAID_OPERATION_COSTS_USD6",
    "ROLES_SETTINGS_KEY",
    "ROLE_SETTINGS_PREFIX",
    "SettlementResult",
    "apply_migration_112",
    "apply_migration_114",
    "check_cost_limit",
    "cost_report_by_provider",
    "cost_report_by_role",
    "dollars_to_usd6",
    "estimate_ai_cost_usd6",
    "hash_credential_ref",
    "inspect_model_pricing",
    "known_cost_providers",
    "load_packaged_gateway_routes",
    "load_role_overrides",
    "normalize_cost_provider",
    "prune_cost_ledger",
    "record_and_settle_cost",
    "record_api_call",
    "record_cost",
    "record_session_usage_summary",
    "resolve_cost_db_path",
    "resolve_effective_role_budget_usd",
    "role_setting_key",
    "session_idempotency_key",
]
