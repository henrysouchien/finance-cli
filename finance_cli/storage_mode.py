"""A user's ``users.storage_mode`` (PostgreSQL), read with a short cache.

The edge routes by it: a ``private_runtime`` user's ledger lives in their own
runtime and is never opened on the edge (``PrivateRuntimeModeError``). Without
PostgreSQL configuration (the CLI, a user runtime), every user reads as ``local``.
A configured PostgreSQL lookup failure raises ``StorageModeLookupUnavailable``;
the edge must not create a local ledger when the user's placement is unknown.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any

log = logging.getLogger(__name__)

STORAGE_MODE_CACHE_TTL_SECONDS = 30.0
_VALID_STORAGE_MODES = frozenset({"local", "private_runtime"})

_cache_lock = threading.RLock()
_storage_mode_cache: dict[str, tuple[str, float]] = {}
_DEFAULT_SESSION_MANAGER = object()


class StorageModeLookupUnavailable(RuntimeError):
    """Configured PostgreSQL could not determine the user's storage mode."""


class PrivateRuntimeModeError(RuntimeError):
    """User's storage_mode is 'private_runtime'; their ledger lives in their own runtime, never the edge."""


def storage_mode_for_user(
    user_id: str | int,
    *,
    session_manager: Any | None = _DEFAULT_SESSION_MANAGER,
    now: float | None = None,
) -> str:
    """Return the cached mode; only an absent PG manager implies local storage."""

    normalized_user_id = str(user_id).strip()
    if not normalized_user_id:
        return "local"

    manager = (
        default_session_manager()
        if session_manager is _DEFAULT_SESSION_MANAGER
        else session_manager
    )
    if manager is None:
        return "local"

    now_value = time.monotonic() if now is None else float(now)
    with _cache_lock:
        cached = _storage_mode_cache.get(normalized_user_id)
        if cached is not None:
            mode, expires_at = cached
            if expires_at > now_value:
                return mode

    mode = _lookup_storage_mode(normalized_user_id, session_manager=manager)

    with _cache_lock:
        _storage_mode_cache[normalized_user_id] = (
            mode,
            now_value + STORAGE_MODE_CACHE_TTL_SECONDS,
        )
    return mode


def invalidate_storage_mode(user_id: str | int) -> None:
    with _cache_lock:
        _storage_mode_cache.pop(str(user_id).strip(), None)


def clear_storage_mode_cache() -> None:
    with _cache_lock:
        _storage_mode_cache.clear()


def _lookup_storage_mode(user_id: str, *, session_manager: Any | None) -> str:
    manager = session_manager

    try:
        with manager.get_db_session() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT storage_mode FROM users WHERE id::text = %s",
                (user_id,),
            )
            row = cursor.fetchone()
    except Exception as exc:
        log.warning("storage_mode_lookup_unavailable reason=%s", exc.__class__.__name__)
        raise StorageModeLookupUnavailable(exc.__class__.__name__) from exc

    mode = _extract_storage_mode(row)
    if mode not in _VALID_STORAGE_MODES:
        return "local"
    return mode


def postgres_configured(database_url: str | None = None) -> bool:
    """Whether PostgreSQL is configured: `database_url`, or the `DATABASE_URL` env when not given.

    The CLI, `cashnerd start` and the private runtime VM run with `DATABASE_URL=""`; there a
    session manager may still exist (app_platform's lazy one, local mode's in-memory one) but
    no PG-backed coordination applies.
    """
    value = os.getenv("DATABASE_URL") if database_url is None else database_url
    return bool(str(value or "").strip())


def default_session_manager() -> Any | None:
    """Return the default manager only when PostgreSQL is configured."""
    # app_platform.db.pool.PoolManager reads DATABASE_URL lazily. Constructing
    # a SessionManager alone does not mean PostgreSQL is configured.
    if not postgres_configured():
        return None
    try:
        from app_platform.db.session import SessionManager

        return SessionManager._get_default_manager()
    except Exception as exc:
        log.warning("storage_mode_lookup_unavailable reason=%s", exc.__class__.__name__)
        raise StorageModeLookupUnavailable(exc.__class__.__name__) from exc


def _extract_storage_mode(row: Any) -> str:
    if row is None:
        return "local"
    if isinstance(row, dict):
        return str(row.get("storage_mode") or "local").strip().lower()
    try:
        return str(row["storage_mode"] or "local").strip().lower()
    except Exception:
        pass
    try:
        return str(row[0] or "local").strip().lower()
    except Exception:
        return "local"

