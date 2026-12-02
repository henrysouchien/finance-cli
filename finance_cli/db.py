"""SQLite connection and migration runner.

SQLCipher keys are applied via raw hex (`PRAGMA key = "x'...'"`), not
passphrase mode. Do not switch this to passphrase mode: raw hex avoids the
default SQLCipher PBKDF2 cost on every connection open.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from contextlib import closing, contextmanager
from contextvars import ContextVar
from datetime import datetime
import logging
import os
import re
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from . import config as _config_module
from .config import _platform_data_dir, get_db_path, runtime_cli_settings
from . import db_keys
from .exceptions import TenantMismatchError
from .settings_base import (
    DB_ENCRYPTION_MODE_ENV,
    VALID_DB_ENCRYPTION_MODES,
    normalize_db_encryption_mode,
)
from finance_cli import storage_mode

try:
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    _fcntl = None

try:
    import sqlcipher3 as sqlcipher
except ImportError:  # pragma: no cover - fallback for environments without wheels
    from pysqlcipher3 import dbapi2 as sqlcipher

_SQLCIPHER_CONNECTION_TYPE = getattr(sqlcipher, "Connection", sqlite3.Connection)
log = logging.getLogger(__name__)

MIGRATION_RE = re.compile(r"^(?P<version>\d+)_.*\.sql$")
SCHEMA_VERSION = 120

# Reserved migration-number ranges per TAXPREP plan (00-OVERVIEW §3 C15/C30).
# Gaps inside a range are legal; numbers outside every range are illegal.
MIGRATION_PLAN_RANGES: dict[str, tuple[int, int]] = {
    "legacy": (1, 79),
    "01-ledger-classification": (80, 85),
    "03-tax-engine-filing-bridge": (90, 98),
    "02-ingest-connectors": (100, 102),
    "05-harness-agent-gateway": (110, 112),
    "04-agent-workflow-skills": (113, 113),
    "cost-ledger-completeness": (114, 115),
    "web-chat-display": (116, 116),
    "schedule-c-line-27b": (117, 117),
    "receipt-transaction-link": (118, 118),
    "interest-income-category": (119, 119),
    "ruling-business-cents": (120, 120),
}

# Explicit reserved assignments within the ranges above. 084 and 085 are
# split (C15): 084 is strictly transactions.inactive_reason and 085 is
# strictly data_origin, never bundled, so either can land first.
RESERVED_MIGRATION_ASSIGNMENTS: dict[int, str] = {
    80: "080_ledger_batches.sql",
    81: "rulings",
    82: "transfer_links",
    83: "dedup_pair_decisions",
    84: "transactions.inactive_reason",
    85: "mileage_log.data_origin; contractors.data_origin",
    90: "090_tax_profile.sql",
    91: "091_tax_config_to_profile.sql",
    92: "092_tax_sources.sql",
    93: "093_tax_adjustments.sql",
    94: "094_tax_filing_snapshots.sql",
    95: "095_tax_payments.sql",
    96: "096_tax_prior_year.sql",
    97: "097_tax_closeouts.sql",
    98: "098_retire_tax_config.sql",
    101: "101_tax_documents.sql",
    110: "agent_artifacts only",
    111: "agent_command_outcomes",
    112: "cost_ledger attribution columns only",
    113: "113_tax_review_gate.sql",
    114: "114_cost_ledger_provider_open.sql",
    116: "116_bot_chat_display.sql",
    117: "117_schedule_c_other_expenses_27b.sql",
    118: "118_transaction_evidence.sql",
    119: "119_interest_income_category.sql",
    120: "120_ruling_business_cents.sql",
}

DEFAULT_BACKUP_RETENTION_COUNT = 20
BACKUP_RETENTION_ENV = "FINANCE_CLI_BACKUP_RETENTION"
ENCRYPTION_MODE_ENV = DB_ENCRYPTION_MODE_ENV
VALID_ENCRYPTION_MODES = VALID_DB_ENCRYPTION_MODES
_DB_ENCRYPTION_MODE_OVERRIDE: str | None = None
_HEX_KEY_RE = re.compile(r"[0-9a-f]{64}")
_SQLITE_CORRUPTION_HINTS = (
    "database disk image is malformed",
    "disk i/o error",
)
# SECURITY: table names must be string literals in this tuple, never dynamic.
# This tuple is the allowlist for wipe_runtime_data(). Do not construct
# table names from user input or runtime values.
RUNTIME_RESET_TABLES: tuple[str, ...] = (
    "ai_categorization_log",
    "transactions",
    "import_batches",
    "balance_snapshots",
    "liabilities",
    "account_aliases",
    "subscriptions",
    "recurring_flows",
    "monthly_plans",
    "accounts",
)
PREFERENCE_TABLES: tuple[str, ...] = (
    "budgets",
    "goals",
    "vendor_memory",
    "manual_loans",
    "debt_balance_portions",
    "category_mappings",
    "user_strategy_preferences",
    "account_alert_rules",
    "retirement_contribution_targets",
    "rulings",
    "ruling_applications",
    "dedup_pair_decisions",
)
RESET_KEEP_TABLES = frozenset(
    {
        "schema_version",
        "mileage_rates",
        "pl_section_map",
        "schedule_c_map",
    }
)
_AI_LOG_NEW_COLUMNS: dict[str, str] = {
    "input_tokens": "INTEGER NOT NULL DEFAULT 0",
    "output_tokens": "INTEGER NOT NULL DEFAULT 0",
    "elapsed_ms": "INTEGER NOT NULL DEFAULT 0",
}
_BOT_SESSION_COLUMNS: dict[str, str] = {
    "bot_chat_messages": "bot_session_id TEXT",
    "bot_requests": "bot_session_id TEXT",
}
_PLAID_RESET_ALLOWED = frozenset(
    {
        "sync_cursor",
        "last_sync_at",
        "last_balance_refresh_at",
        "last_liabilities_fetch_at",
        "last_investment_sync_at",
    }
)
_SYNC_CHANGELOG_TRACKED_TABLES: tuple[str, ...] = (
    "transactions",
    "categories",
    "vendor_memory",
    "budgets",
    "subscriptions",
    "goals",
    "manual_loans",
    "debt_balance_portions",
    "accounts",
    "balance_snapshots",
    "liabilities",
    "import_batches",
    "category_mappings",
    "notification_channels",
    "mileage_log",
    "contractors",
    "contractor_payments",
    "contractor_tax_prep_flags",
    "reminders",
    "user_strategy_preferences",
    "account_alert_rules",
    "spending_freeze_flags",
    "card_paydown_flags",
    "retirement_contribution_targets",
    "hysa_transfer_flags",
    "savings_automations",
    "transaction_dispute_workflows",
    "ledger_batches",
    "transfer_links",
    "ledger_batch_rows",
    "rulings",
    "ruling_applications",
    "dedup_pair_decisions",
    "tax_profile",
    "tax_sources",
    "tax_source_accounts",
    "tax_source_evidence",
    "tax_source_candidates",
    "tax_payments",
    "tax_adjustments",
    "tax_filing_snapshots",
    "tax_prior_returns",
    "carryforwards",
    "tax_documents",
    "tax_document_boxes",
    "tax_document_lines",
    "agent_artifacts",
    "transaction_evidence",
    "tax_closeouts",
    "tax_reviews",
    "tax_review_items",
    "tax_review_dispositions",
    "tax_gate_events",
    "tax_policy_overrides",
)
_SYNC_CHANGELOG_UPDATE_COLUMN_FILTERS: dict[str, tuple[str, ...]] = {
    "notification_channels": ("channel", "config", "label"),
}
_SQLITE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_install_id_var: ContextVar[str] = ContextVar("_install_id", default="")


class MigrationError(RuntimeError):
    """Raised when a DB migration fails."""


_CLI_ENTRYPOINT_ACTIVE: bool = False
_CLI_ENV_SOURCE: str | None = None
_CLI_GUARD_WARNED: bool = False
_ORIGINAL_PLATFORM_DATA_DIR = _platform_data_dir
_ORIGINAL_GET_DB_PATH = get_db_path


def set_cli_context(active: bool, env_source: str | None = None) -> None:
    """Record whether the CLI entrypoint is active (set by ``__main__.main``)."""
    global _CLI_ENTRYPOINT_ACTIVE, _CLI_ENV_SOURCE, _CLI_GUARD_WARNED
    _CLI_ENTRYPOINT_ACTIVE = bool(active)
    _CLI_GUARD_WARNED = False
    if env_source is not None or not active:
        _CLI_ENV_SOURCE = env_source if active else None

def _effective_platform_data_dir() -> Path:
    patched_db = globals().get("_platform_data_dir")
    if callable(patched_db) and patched_db is not _ORIGINAL_PLATFORM_DATA_DIR:
        return Path(str(patched_db())).expanduser()
    config_fn = getattr(_config_module, "_platform_data_dir", None)
    if callable(config_fn) and config_fn is not _ORIGINAL_PLATFORM_DATA_DIR:
        return Path(str(config_fn())).expanduser()
    return Path(_ORIGINAL_PLATFORM_DATA_DIR()).expanduser()


def _effective_get_db_path() -> Path:
    patched_db = globals().get("get_db_path")
    if callable(patched_db) and patched_db is not _ORIGINAL_GET_DB_PATH:
        return Path(str(patched_db())).expanduser()
    config_fn = getattr(_config_module, "get_db_path", None)
    if callable(config_fn) and config_fn is not _ORIGINAL_GET_DB_PATH:
        return Path(str(config_fn())).expanduser()
    return Path(_ORIGINAL_GET_DB_PATH()).expanduser()

def _resolve_env_source() -> str:
    if _CLI_ENV_SOURCE:
        return str(_CLI_ENV_SOURCE)
    if str(os.getenv("FINANCE_CLI_DB") or "").strip():
        return "env:FINANCE_CLI_DB"
    if str(os.getenv("FINANCE_CLI_DATA_DIR") or "").strip():
        return "env:FINANCE_CLI_DATA_DIR"
    return "platform_default"


def _row_first(row: Any) -> Any:
    if row is None:
        return None
    try:
        return row[0]
    except Exception:
        return None


def _table_columns(conn: Any, table: str) -> set[str]:
    try:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    except Exception:
        return set()
    cols: set[str] = set()
    for row in rows or ():
        try:
            cols.add(str(row[1]))
        except Exception:
            continue
    return cols


def _stats_from_conn(conn: Any, year: int | None) -> dict[str, Any]:
    stats: dict[str, Any] = {"txn_total": 0, "txn_year": 0, "accounts": 0, "source_mix": {}}
    try:
        if not _table_exists(conn, "transactions"):
            return stats
    except Exception:
        return stats
    try:
        stats["txn_total"] = int(_row_first(conn.execute("SELECT COUNT(*) FROM transactions").fetchone()) or 0)
    except Exception:
        stats["txn_total"] = 0
    if year is not None:
        try:
            row = conn.execute(
                "SELECT COUNT(*) FROM transactions WHERE substr(date, 1, 4) = ?", (str(int(year)),)
            ).fetchone()
            stats["txn_year"] = int(_row_first(row) or 0)
        except Exception:
            stats["txn_year"] = 0
    else:
        stats["txn_year"] = int(stats["txn_total"])
    txn_cols = _table_columns(conn, "transactions")
    try:
        if _table_exists(conn, "accounts"):
            acct_cols = _table_columns(conn, "accounts")
            if "is_active" in acct_cols:
                row = conn.execute("SELECT COUNT(*) FROM accounts WHERE is_active = 1").fetchone()
            else:
                row = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()
            stats["accounts"] = int(_row_first(row) or 0)
    except Exception:
        stats["accounts"] = 0
    try:
        if "source" in txn_cols:
            if "is_active" in txn_cols:
                rows = conn.execute(
                    "SELECT COALESCE(source, 'unknown') AS s, COUNT(*) AS n FROM transactions "
                    "WHERE is_active = 1 GROUP BY COALESCE(source, 'unknown')"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT COALESCE(source, 'unknown') AS s, COUNT(*) AS n FROM transactions "
                    "GROUP BY COALESCE(source, 'unknown')"
                ).fetchall()
            mix: dict[str, int] = {}
            for row in rows or ():
                try:
                    mix[str(row[0])] = int(row[1] or 0)
                except Exception:
                    continue
            stats["source_mix"] = mix
    except Exception:
        stats["source_mix"] = {}
    return stats


def _probe_file_stats(db_file: Path, year: int | None = None) -> dict[str, Any]:
    empty: dict[str, Any] = {"txn_total": 0, "txn_year": 0, "accounts": 0, "source_mix": {}}
    try:
        if not db_file.exists() or not db_file.is_file():
            return empty
    except Exception:
        return empty
    probe = None
    try:
        probe = sqlite3.connect(f"{db_file.expanduser().resolve().as_uri()}?mode=ro", uri=True)
        return _stats_from_conn(probe, year)
    except Exception:
        return empty
    finally:
        if probe is not None:
            try:
                probe.close()
            except Exception:
                pass


def _candidate_dirs_from_dotenv() -> list[Path]:
    override = str(os.getenv("FINANCE_CLI_ENV_FILE") or "").strip()
    env_path = Path(override).expanduser() if override else Path(_config_module.DEFAULT_ENV_PATH)
    out: list[Path] = []
    try:
        if not env_path.exists() or not env_path.is_file():
            return out
        parser = getattr(_config_module, "_parse_env_line", None)
        values: dict[str, str] = {}
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            parsed = parser(raw) if callable(parser) else None
            if parsed:
                values[str(parsed[0])] = str(parsed[1])
        if values.get("FINANCE_CLI_DB"):
            out.append(Path(values["FINANCE_CLI_DB"]).expanduser())
        if values.get("FINANCE_CLI_DATA_DIR"):
            out.append(Path(values["FINANCE_CLI_DATA_DIR"]).expanduser())
    except Exception:
        return out
    return out


def _candidate_db_file(entry: Path) -> Path:
    entry = entry.expanduser()
    if entry.name == "finance.db" or entry.suffix == ".db":
        return entry
    return entry / "finance.db"


def resolve_target(
    conn: Any = None,
    *,
    db_path: Path | str | None = None,
    year: int | None = None,
    candidate_dirs: Sequence[Path] | None = None,
) -> dict[str, Any]:
    """Pure DB target resolution: path/mode, counts, env_source, wrong-DB trap."""
    resolved: Path | None = None
    if db_path is not None:
        resolved = Path(db_path).expanduser().resolve()
    elif conn is not None:
        try:
            connected = _connected_main_db_path(conn)
        except Exception:
            connected = None
        if connected is not None:
            resolved = Path(connected).expanduser().resolve()
    if resolved is None:
        try:
            resolved = _effective_get_db_path().resolve()
        except Exception:
            resolved = (_effective_platform_data_dir() / "finance.db").resolve()
    db_path_str = str(resolved)
    if conn is not None:
        stats = _stats_from_conn(conn, year)
    else:
        stats = _probe_file_stats(resolved, year)
    platform_dir = _effective_platform_data_dir()
    try:
        platform_resolved = platform_dir.expanduser().resolve()
    except Exception:
        platform_resolved = platform_dir
    try:
        is_platform_default = resolved.parent.resolve() == platform_resolved
    except Exception:
        is_platform_default = resolved.parent == platform_resolved
    env_source = _resolve_env_source()
    candidate_data_dir: str | None = None
    wrong_db_trap = False
    next_step: str | None = None
    effective_empty = int(stats["txn_year"] if year is not None else stats["txn_total"]) == 0
    if is_platform_default and effective_empty:
        candidates: list[Path] = []
        if candidate_dirs:
            candidates.extend(Path(entry) for entry in candidate_dirs)
        raw_candidates = str(os.getenv("FINANCE_CLI_CANDIDATE_DATA_DIRS") or "")
        if raw_candidates.strip():
            candidates.extend(Path(part) for part in raw_candidates.split(os.pathsep) if part.strip())
        candidates.extend(_candidate_dirs_from_dotenv())
        project_root = Path(getattr(_config_module, "PROJECT_ROOT", Path(__file__).resolve().parent.parent))
        candidates.extend(
            [
                project_root / "finance_cli" / "data",
                Path.home() / ".finance_cli",
                Path.home() / "Library" / "Application Support" / "CashNerd",
            ]
        )
        seen: set[str] = set()
        for entry in candidates:
            db_file = _candidate_db_file(Path(entry))
            try:
                db_file_resolved = db_file.expanduser().resolve()
            except Exception:
                continue
            if db_file_resolved == resolved:
                continue
            key = str(db_file_resolved)
            if key in seen:
                continue
            seen.add(key)
            if _probe_file_stats(db_file_resolved).get("txn_total", 0) > 0:
                candidate_data_dir = str(db_file_resolved.parent)
                wrong_db_trap = True
                next_step = f"export FINANCE_CLI_DATA_DIR={candidate_data_dir}"
                break
    return {
        "db_path": db_path_str,
        "storage_mode": "local",
        "is_platform_default": bool(is_platform_default),
        "env_source": env_source,
        "txn_total": int(stats["txn_total"]),
        "txn_year": int(stats["txn_year"]),
        "accounts": int(stats["accounts"]),
        "source_mix": dict(stats["source_mix"]),
        "candidate_data_dir": candidate_data_dir,
        "wrong_db_trap": bool(wrong_db_trap),
        "next_step": next_step,
    }


def check_wrong_db_guard(
    conn: Any = None,
    *,
    db_path: Path | str | None = None,
    cli_caller: bool | None = None,
    year: int | None = None,
    candidate_dirs: Sequence[Path] | None = None,
) -> dict[str, Any]:
    """Raise in entrypoint-less callers, warn loudly in CLI (TAXPREP-X1-GUARD-STRICTNESS)."""
    target = resolve_target(conn, db_path=db_path, year=year, candidate_dirs=candidate_dirs)
    if target.get("wrong_db_trap"):
        is_cli = bool(_CLI_ENTRYPOINT_ACTIVE) if cli_caller is None else bool(cli_caller)
        message = (
            f"WARNING: empty default DB at {target['db_path']} (mode={target['storage_mode']}, "
            f"txn_total={int(target['txn_total'])}, env_source={target['env_source']}) "
            f"while candidate data dir {target['candidate_data_dir']} is populated; "
            f"next_step: {target['next_step']}"
        )
        target["warning"] = message
        if not is_cli:
            raise RuntimeError(message)
        global _CLI_GUARD_WARNED
        if cli_caller is not None or not _CLI_GUARD_WARNED:
            _CLI_GUARD_WARNED = True
            print(message, file=sys.stderr)
            log.warning("%s", message)
    return target

class CompatRow:
    """Row wrapper that supports both tuple and mapping-style access."""

    def __init__(self, columns: tuple[str, ...], values: tuple[object, ...]) -> None:
        self._columns = columns
        self._values = values
        self._index = {name: idx for idx, name in enumerate(columns)}

    def __getitem__(self, key):
        if isinstance(key, str):
            return self._values[self._index[key]]
        return self._values[key]

    def __iter__(self):
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def get(self, key: str, default=None):
        index = self._index.get(key)
        if index is None:
            return default
        return self._values[index]

    def keys(self) -> tuple[str, ...]:
        return self._columns


def COMPAT_ROW_FACTORY(cursor, row) -> CompatRow:
    columns = tuple(str(description[0]) for description in cursor.description or ())
    return CompatRow(columns, tuple(row))


def _normalize_encryption_mode(raw_value: object, *, source: str) -> str:
    return normalize_db_encryption_mode(raw_value, source=source)


def set_db_encryption_mode_override(mode: str | None) -> str | None:
    """Override DB encryption mode for the current process.

    ``None`` restores env-based behavior. Entry points that intentionally own
    a local plaintext DB can call this instead of mutating
    ``FINANCE_CLI_REQUIRE_DB_ENCRYPTION`` globally.
    """
    global _DB_ENCRYPTION_MODE_OVERRIDE
    previous = _DB_ENCRYPTION_MODE_OVERRIDE
    _DB_ENCRYPTION_MODE_OVERRIDE = (
        None
        if mode is None
        else _normalize_encryption_mode(mode, source="DB_ENCRYPTION_MODE_OVERRIDE")
    )
    return previous


def db_encryption_mode() -> str:
    """Return the configured DB encryption mode."""
    if _DB_ENCRYPTION_MODE_OVERRIDE is not None:
        return _DB_ENCRYPTION_MODE_OVERRIDE
    return runtime_cli_settings().db_encryption_mode


def _resolve_connection_user_id(
    path: Path,
    *,
    user_id: str | None = None,
    expected_user_id: str | None = None,
    allow_env: bool = True,
) -> str:
    if expected_user_id is not None:
        return str(expected_user_id)
    if user_id is not None and str(user_id).strip():
        return str(user_id).strip()
    if allow_env:
        env_user_id = str(os.getenv("FINANCE_CLI_USER_ID") or "").strip()
        if env_user_id:
            return env_user_id

    from .user_provisioning import user_id_from_db_path

    return user_id_from_db_path(path)


def _refuse_private_runtime(
    path: Path,
    *,
    user_id: str | None,
    expected_user_id: str | None,
    session_manager,
) -> None:
    try:
        resolved_user_id = _resolve_connection_user_id(
            path,
            user_id=user_id,
            expected_user_id=expected_user_id,
            allow_env=False,
        )
    except (RuntimeError, ValueError):
        return
    manager = (
        session_manager
        if session_manager is not None
        else storage_mode.default_session_manager()
    )
    if storage_mode.storage_mode_for_user(resolved_user_id, session_manager=manager) == "private_runtime":
        raise storage_mode.PrivateRuntimeModeError(
            f"user {resolved_user_id!r} is in storage_mode=private_runtime"
        )


def _compatible_connection_factory(
    factory: object | None,
    driver_connection_type: type,
    *,
    lease_checked: bool = False,
) -> type | None:
    compatible: type | None = None
    if factory is None:
        pass
    elif isinstance(factory, type) and issubclass(factory, driver_connection_type):
        compatible = factory
    else:
        log.warning(
            "Ignoring incompatible DB connection factory %r for driver %s",
            factory,
            driver_connection_type.__name__,
        )
    if lease_checked:
        return _lease_checked_connection_class(compatible or driver_connection_type)
    return compatible


_LEASE_CHECKED_CLASSES: dict[type, type] = {}
_LEASE_GATED_CURSORS: dict[type, type] = {}
# The statements that can end a transaction with a commit: COMMIT / END [TRANSACTION] and RELEASE [SAVEPOINT] (the
# outermost savepoint's release commits). Read after leading whitespace and comments.
_TRANSACTION_END_KEYWORDS = frozenset({"COMMIT", "END", "RELEASE"})
_LEADING_KEYWORD = re.compile(r"(?:\s+|--[^\n]*(?:\n|$)|/\*.*?(?:\*/|$))*([A-Za-z]+)", re.S)
_SQLITE_WRITE_ACTIONS = frozenset(
    getattr(sqlite3, name)
    for name in (
        "SQLITE_INSERT", "SQLITE_UPDATE", "SQLITE_DELETE", "SQLITE_ALTER_TABLE", "SQLITE_REINDEX", "SQLITE_ANALYZE",
        "SQLITE_CREATE_INDEX", "SQLITE_CREATE_TABLE", "SQLITE_CREATE_TRIGGER", "SQLITE_CREATE_VIEW",
        "SQLITE_CREATE_VTABLE", "SQLITE_DROP_INDEX", "SQLITE_DROP_TABLE", "SQLITE_DROP_TRIGGER", "SQLITE_DROP_VIEW",
        "SQLITE_DROP_VTABLE",
    )
)


# Statements that would commit by themselves outside a transaction run inside the connection's own transaction instead,
# so their commit is checked (``_lease_own_commit``). Never wrapped: reads, transaction control, and statements SQLite
# refuses inside a transaction (PRAGMA mode changes, VACUUM, ATTACH, DETACH). Legacy transaction control opens a
# transaction before INSERT/UPDATE/DELETE/REPLACE by itself.
_IMPLICIT_TRANSACTION_DML = frozenset({"INSERT", "UPDATE", "DELETE", "REPLACE"})
_NEVER_OWN_TRANSACTION = frozenset(
    {"SELECT", "VALUES", "EXPLAIN", "PRAGMA", "BEGIN", "SAVEPOINT", "ROLLBACK", "COMMIT", "END", "RELEASE", "VACUUM",
     "ATTACH", "DETACH"}
)
_DML_WORD = re.compile(r"\b(?:INSERT|UPDATE|DELETE|REPLACE)\b", re.I)
_LEASE_ITEM_CHECK_SECONDS = 0.05  # executemany: how often the lease is re-read between items


def _leading_keyword(sql: Any) -> str:
    match = _LEADING_KEYWORD.match(sql) if isinstance(sql, str) else None
    return match.group(1).upper() if match else ""


class _LeaseGated:
    """Marker of a ``db.connect()`` connection to a replicated ledger (``_lease_checked_connection_class``)."""


class _LeaseLapsedMidStatement(Exception):
    """Raised from ``executemany``'s parameters when the lease lapsed between items (``_lease_checked_items``)."""


def _lease_checked_connection_class(base: type) -> type:
    """``base`` that cannot commit once this machine no longer holds the writer lease (PRIVRUNTIME-LOCAL-WRITER-LEASE).

    ``connect()`` opens a replicated ledger with it. The lease (``durability.workspace_writes_locked``: two stats while
    ``config.json`` and ``replication.json`` are unchanged) is checked where a commit happens:
    - ``commit()``, the context-manager exit, setting ``isolation_level = None`` (it commits an open transaction), and
      any ``COMMIT``/``END``/``RELEASE`` statement on the connection or its cursors (``RELEASE`` of the outermost
      savepoint commits) are checked right before the commit; without the lease the transaction is rolled back and
      the call raises. A statement still running when the lease lapses (a slow write, an ``executemany`` over a slow
      iterable) belongs to a transaction whose end is checked, so it cannot commit after the deadline either.
    - A write that would commit by itself outside a transaction (with ``isolation_level = None``, DDL, ``WITH ...
      INSERT``; ``_lease_own_commit``) runs inside the connection's own transaction, whose commit is checked after the
      statement finished, however long it ran or waited for the write lock. ``executemany`` also re-reads the lease
      between items. Outside a transaction a connection without the lease is ``query_only`` as well, so such writes
      fail at once; reads keep working. It is switched back once the lease is held again.
    - ``executescript`` refuses before it starts; an authorizer refuses its ``COMMIT``/``RELEASE`` and its writes
      outside a transaction that are prepared after the lease lapsed.
    Not reached: a statement inside ``executescript`` (migrations at start, under a fresh lease) that is already
    running when the lease lapses commits when it finishes; ``PRAGMA`` writes, ``VACUUM``, ``ATTACH``/``DETACH`` admitted
    before the deadline finish under it; and a commit that passed its check completes within its own fsync.
    A refused transaction is rolled back, the connection stays usable for reads, and the error reads as the
    ``query_only`` one (``readonly database``), so ``durability.refusal_for_error`` turns it into the writer-lease
    refusal.
    """
    cls = _LEASE_CHECKED_CLASSES.get(base)
    if cls is not None:
        return cls
    driver_connection = [klass for klass in base.__mro__ if klass is not object][-1]  # sqlite3/sqlcipher3 Connection
    driver = sys.modules.get(driver_connection.__module__)
    operational_error = getattr(driver, "OperationalError", sqlite3.OperationalError)
    database_error = getattr(driver, "DatabaseError", sqlite3.DatabaseError)
    isolation_level = driver_connection.isolation_level
    driver_cursor = getattr(driver, "Cursor", sqlite3.Cursor)

    class LeaseCheckedConnection(base, _LeaseGated):  # type: ignore[misc, valid-type]
        _lease_default_cursor: type | None = None

        def __init__(self, database: Any, *args: Any, **kwargs: Any) -> None:
            super().__init__(database, *args, **kwargs)
            self._lease_workspace = Path(database).resolve().parent
            self._lease_armed = False  # set by _apply_writer_lock once the opener's own pragmas ran
            self._lease_query_only = False
            self._lease_denied = False

        def _lease_locked(self) -> bool:
            from .durability import workspace_writes_locked

            return workspace_writes_locked(self._lease_workspace)

        def _lease_refuse(self) -> None:
            if self.in_transaction:
                driver_connection.rollback(self)
            raise operational_error(
                "attempt to write a readonly database: this machine does not hold the writer lease (it lapsed before "
                "this transaction ended); the transaction was rolled back"
            )

        def _lease_gate(self, sql: Any) -> bool:
            """Check the lease before a statement that can commit; True when it is not held (the statement then runs
            ``query_only``). Inside a transaction only a statement that ends it reads the lease: no other one can
            commit, and the end is checked (an import's tens of thousands of statements cost no lease read)."""
            if not self._lease_armed:
                return False
            if self.in_transaction:
                if _leading_keyword(sql) in _TRANSACTION_END_KEYWORDS and self._lease_locked():
                    self._lease_refuse()
                return False
            if not self._lease_locked():
                if self._lease_query_only:
                    self._lease_pragma("PRAGMA query_only = 0")
                    self._lease_query_only = False
                return False
            if not self._lease_query_only:
                self._lease_pragma("PRAGMA query_only = 1")
                self._lease_query_only = True
            return True

        def _lease_pragma(self, sql: str) -> None:
            # A plain driver cursor: sqlcipher3's Connection.execute looks up self.cursor(), which would re-enter the gate.
            driver_connection.cursor(self, driver_cursor).execute(sql)

        def _lease_own_commit(self, sql: Any) -> bool:
            """True when ``sql`` would commit by itself here (outside a transaction): it then runs in the connection's
            own transaction, whose commit is checked (``_lease_run``)."""
            if not self._lease_armed or self.in_transaction:
                return False
            keyword = _leading_keyword(sql)
            if keyword in _NEVER_OWN_TRANSACTION:
                return False
            if keyword in _IMPLICIT_TRANSACTION_DML:
                return self.isolation_level is None  # legacy control opens (and commit() checks) its own transaction
            if keyword == "WITH":
                return bool(_DML_WORD.search(sql))
            return True  # DDL, REINDEX, ANALYZE, ...

        def _lease_run(self, sql: Any, run: Any) -> Any:
            """Run one statement past the gate. A write that would commit by itself, admitted while the lease is held,
            runs in the connection's own transaction and commits only if the lease is still held when it finished
            (without the lease at entry it runs ``query_only``: a real write fails, a no-op passes)."""
            if self._lease_gate(sql) or not self._lease_own_commit(sql):
                return run()
            self._lease_pragma("BEGIN")
            try:
                result = run()
            except BaseException:
                if self.in_transaction:
                    driver_connection.rollback(self)
                raise
            if self._lease_locked():  # it finished after the lease lapsed: its write is not committed
                self._lease_refuse()
            self._lease_pragma("COMMIT")
            return result

        def _lease_checked_items(self, items: Any) -> Any:
            """``executemany``'s parameters, with the lease re-read between items (at most every
            ``_LEASE_ITEM_CHECK_SECONDS``): a slow or endless iterable stops at the first item after the lease lapsed."""
            next_check = time.monotonic() + _LEASE_ITEM_CHECK_SECONDS
            for item in items:
                now = time.monotonic()
                if now >= next_check:
                    next_check = now + _LEASE_ITEM_CHECK_SECONDS
                    if self._lease_armed and self._lease_locked():
                        raise _LeaseLapsedMidStatement  # the cursor rolls back and refuses once the driver returns
                yield item

        def _lease_arm(self) -> None:
            self._lease_armed = True
            self._lease_gate("")

        def _lease_script(self, run: Any) -> Any:
            if self._lease_armed and self._lease_locked():
                self._lease_refuse()
            self._lease_denied = False
            self.set_authorizer(self._lease_script_authorizer)
            try:
                return run()
            except database_error:
                if self._lease_denied:
                    self._lease_refuse()
                raise
            finally:
                self.set_authorizer(None)

        def _lease_script_authorizer(self, action: int, arg1: Any, _arg2: Any, dbname: Any, _source: Any) -> int:
            ends = (action == sqlite3.SQLITE_TRANSACTION and arg1 == "COMMIT") or (
                action == sqlite3.SQLITE_SAVEPOINT and arg1 == "RELEASE"
            )
            writes = action in _SQLITE_WRITE_ACTIONS and dbname != "temp" and not self.in_transaction
            if (ends or writes) and self._lease_armed and self._lease_locked():
                self._lease_denied = True
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        def cursor(self, factory: Any = None) -> Any:
            if factory is None:
                cls = type(self)
                if cls._lease_default_cursor is None:
                    cls._lease_default_cursor = type(base.cursor(self))
                factory = cls._lease_default_cursor
            return base.cursor(self, _lease_gated_cursor_class(factory))

        def execute(self, sql: str, *parameters: Any) -> Any:
            return self.cursor().execute(sql, *parameters)

        def executemany(self, sql: str, *parameters: Any) -> Any:
            return self.cursor().executemany(sql, *parameters)

        def executescript(self, sql_script: str) -> Any:
            return self.cursor().executescript(sql_script)

        def commit(self) -> None:
            if self.in_transaction and self._lease_armed and self._lease_locked():
                self._lease_refuse()
            driver_connection.commit(self)

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
            if exc_type is None:
                try:
                    self.commit()
                except BaseException:
                    driver_connection.rollback(self)
                    raise
            else:
                driver_connection.rollback(self)
            return False

        @property
        def isolation_level(self) -> Any:
            return isolation_level.__get__(self)

        @isolation_level.setter
        def isolation_level(self, value: Any) -> None:
            if value is None and self.in_transaction:
                self.commit()  # the driver commits an open transaction when autocommit is switched on
            isolation_level.__set__(self, value)

    LeaseCheckedConnection.__qualname__ = LeaseCheckedConnection.__name__ = f"LeaseChecked{base.__name__}"
    _LEASE_CHECKED_CLASSES[base] = LeaseCheckedConnection
    return LeaseCheckedConnection


def _lease_gated_cursor_class(base: type) -> type:
    """``base`` cursor whose statements pass their connection's lease gate first (``_lease_checked_connection_class``)."""
    cls = _LEASE_GATED_CURSORS.get(base)
    if cls is not None:
        return cls

    class LeaseGatedCursor(base):  # type: ignore[misc, valid-type]
        def execute(self, sql: str, *parameters: Any) -> Any:
            return self.connection._lease_run(sql, lambda: super(LeaseGatedCursor, self).execute(sql, *parameters))

        def executemany(self, sql: str, parameters: Any) -> Any:
            connection = self.connection
            items = connection._lease_checked_items(parameters)
            try:
                return connection._lease_run(sql, lambda: super(LeaseGatedCursor, self).executemany(sql, items))
            except _LeaseLapsedMidStatement:
                connection._lease_refuse()

        def executescript(self, sql_script: str) -> Any:
            return self.connection._lease_script(lambda: super(LeaseGatedCursor, self).executescript(sql_script))

    LeaseGatedCursor.__qualname__ = LeaseGatedCursor.__name__ = f"LeaseGated{base.__name__}"
    _LEASE_GATED_CURSORS[base] = LeaseGatedCursor
    _LEASE_GATED_CURSORS[LeaseGatedCursor] = LeaseGatedCursor
    return LeaseGatedCursor


def _open_plaintext_connection(
    path: Path,
    *,
    check_same_thread: bool,
    factory: object | None = None,
) -> sqlite3.Connection:
    connect_kwargs: dict[str, object] = {}
    if factory is not None:
        connect_kwargs["factory"] = factory
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(
            str(path),
            check_same_thread=check_same_thread,
            **connect_kwargs,
        )
        conn.row_factory = sqlite3.Row
        _apply_pragmas(conn)
        _apply_writer_lock(conn, path)
        return conn
    except sqlite3.Error as exc:
        if conn is not None:
            conn.close()
        raise _rewrite_sqlite_open_error(path, exc) from exc


def _immutable_sqlite_uri(path: Path) -> str:
    return f"{path.expanduser().resolve().as_uri()}?immutable=1"


def _probe_plaintext_sqlite(path: Path, *, immutable: bool = False, integrity_check: bool = False) -> bool:
    sql = "PRAGMA integrity_check" if integrity_check else "SELECT count(*) FROM sqlite_master"
    target = _immutable_sqlite_uri(path) if immutable else str(path)
    try:
        with closing(sqlite3.connect(target, uri=immutable)) as probe_conn:
            probe_conn.execute(sql).fetchone()
        return True
    except sqlite3.Error:
        return False


def _rewrite_sqlite_open_error(path: Path, exc: sqlite3.Error) -> sqlite3.Error:
    message = str(exc).strip() or exc.__class__.__name__
    wal_path = path.with_name(f"{path.name}-wal")
    shm_path = path.with_name(f"{path.name}-shm")
    lowered = message.lower()
    if (
        wal_path.exists()
        and any(hint in lowered for hint in _SQLITE_CORRUPTION_HINTS)
        and _probe_plaintext_sqlite(path, immutable=True, integrity_check=True)
    ):
        return exc.__class__(
            "SQLite open failed because the WAL sidecar appears corrupt. "
            f"Main DB {path} is still readable without WAL. "
            f"Back up the DB, then archive/remove {wal_path} and {shm_path} "
            "to recover the checkpointed main DB; uncheckpointed WAL writes may be lost. "
            f"Original SQLite error: {message}"
        )
    return exc.__class__(f"SQLite open failed for {path}: {message}")


def _is_plaintext_sqlite(path: Path) -> bool:
    return _probe_plaintext_sqlite(path) or _probe_plaintext_sqlite(path, immutable=True)


def open_encrypted_connection(
    path: Path,
    *,
    user_id: str,
    check_same_thread: bool,
    factory: object | None = None,
    data_dir: Path | None = None,
) -> sqlite3.Connection:
    connect_kwargs: dict[str, object] = {}
    if factory is not None:
        connect_kwargs["factory"] = factory
    conn = sqlcipher.connect(
        str(path),
        check_same_thread=check_same_thread,
        **connect_kwargs,
    )
    try:
        dek = db_keys.get_user_db_key(str(user_id), data_dir=data_dir)
        hex_key = dek.hex()
        assert _HEX_KEY_RE.fullmatch(hex_key)
        conn.execute(f"PRAGMA key = \"x'{hex_key}'\"")
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        conn.row_factory = COMPAT_ROW_FACTORY
        _apply_pragmas(conn)
        _apply_writer_lock(conn, path)
        return conn
    except Exception:
        conn.close()
        raise


def _db_dek_data_dir_for_path(path: Path, user_id: str) -> Path | None:
    if path.name == "finance.db" and path.parent.name == str(user_id):
        return path.parent.parent
    return None


def connect(
    db_path: Path | None = None,
    busy_timeout: int | None = None,
    check_same_thread: bool = True,
    expected_user_id: str | None = None,
    user_id: str | None = None,
    session_id: str | None = None,
    storage_session_manager=None,
) -> sqlite3.Connection:
    resolved = (db_path or get_db_path()).expanduser().resolve()
    _refuse_private_runtime(
        resolved,
        user_id=user_id,
        expected_user_id=expected_user_id,
        session_manager=storage_session_manager,
    )
    if expected_user_id is not None:
        if not resolved.exists():
            raise TenantMismatchError(
                f"DB file missing for expected user {expected_user_id!r}: {resolved}",
                expected_user_id=expected_user_id,
                db_path=str(resolved),
                reason="missing_file",
            )
    else:
        resolved.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_ledger_file(resolved)
    raw_slow_query_ms = str(os.getenv("FINANCE_CLI_SLOW_QUERY_MS", "0")).strip()
    try:
        slow_query_ms = max(int(raw_slow_query_ms), 0)
    except ValueError:
        slow_query_ms = 0
    factory: object | None = None
    if slow_query_ms > 0:
        from .perf import TimedConnection

        factory = TimedConnection
    from .durability import barrier_mode

    lease_checked = barrier_mode(db_path=resolved) == "local"  # the replicated ledger: commits need the writer lease

    encryption_mode = db_encryption_mode()
    conn: sqlite3.Connection
    resolved_user_id: str | None = None
    if encryption_mode == "off" and not resolved.exists():
        conn = _open_plaintext_connection(
            resolved,
            check_same_thread=check_same_thread,
            factory=_compatible_connection_factory(factory, sqlite3.Connection, lease_checked=lease_checked),
        )
    elif encryption_mode == "off" and _is_plaintext_sqlite(resolved):
        conn = _open_plaintext_connection(
            resolved,
            check_same_thread=check_same_thread,
            factory=_compatible_connection_factory(factory, sqlite3.Connection, lease_checked=lease_checked),
        )
    else:
        try:
            resolved_user_id = _resolve_connection_user_id(
                resolved,
                user_id=user_id,
                expected_user_id=expected_user_id,
            )
            conn = open_encrypted_connection(
                resolved,
                user_id=resolved_user_id,
                check_same_thread=check_same_thread,
                data_dir=_db_dek_data_dir_for_path(resolved, resolved_user_id),
                factory=_compatible_connection_factory(factory, _SQLCIPHER_CONNECTION_TYPE, lease_checked=lease_checked),
            )
        except (RuntimeError, ValueError) as exc:
            if encryption_mode != "off":
                raise
            log.info(
                "DB encryption disabled fallback path=%s reason=%s",
                resolved,
                exc,
            )
            conn = _open_plaintext_connection(
                resolved,
                check_same_thread=check_same_thread,
                factory=_compatible_connection_factory(factory, sqlite3.Connection, lease_checked=lease_checked),
            )
        except (sqlite3.DatabaseError, sqlcipher.DatabaseError) as exc:
            crypto_failure = TenantMismatchError(
                f"Failed decrypting DB for user {resolved_user_id!r}: {resolved}",
                expected_user_id=resolved_user_id,
                db_path=str(resolved),
                reason="crypto_failure",
            )
            if encryption_mode != "off":
                raise crypto_failure from exc
            log.info(
                "DB encryption disabled fallback path=%s reason=%s",
                resolved,
                crypto_failure.reason,
            )
            conn = _open_plaintext_connection(
                resolved,
                check_same_thread=check_same_thread,
                factory=factory,
            )
    if busy_timeout is not None:
        conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout)}")
    if expected_user_id is not None:
        try:
            _verify_tenant_marker(conn, expected_user_id, resolved)
        except TenantMismatchError:
            conn.close()
            raise
    effective_session = session_id if session_id is not None else _install_id_var.get()
    conn.create_function(
        "current_session_id",
        0,
        lambda: effective_session,
        deterministic=True,
    )
    if db_path is None:
        try:
            check_wrong_db_guard(conn)
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise
    return conn


@dataclass(frozen=True)
class LedgerFacts:
    """What a preflight reads from a ledger; a missing table reads as absent (``None``/``0``/empty)."""

    tenant_id: str | None
    txn_total: int
    txn_active: int
    schema_versions: frozenset[int]


def _ledger_scalar(conn: Any, sql: str) -> Any:
    try:
        row = conn.execute(sql).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc) or "no such column" in str(exc):
            return None
        raise
    return row[0] if row else None


def ledger_facts(conn: Any) -> LedgerFacts:
    """Tenant marker, transaction counts and applied migration versions of an open ledger."""
    tenant = _ledger_scalar(conn, "SELECT user_id FROM tenant_marker WHERE singleton = 1")
    versions = _ledger_scalar(conn, "SELECT group_concat(version) FROM schema_version")
    return LedgerFacts(
        tenant_id=None if tenant is None else str(tenant),
        txn_total=int(_ledger_scalar(conn, "SELECT COUNT(*) FROM transactions") or 0),
        txn_active=int(_ledger_scalar(conn, "SELECT COUNT(*) FROM transactions WHERE is_active = 1") or 0),
        schema_versions=frozenset(int(v) for v in str(versions).split(",")) if versions is not None else frozenset(),
    )


def probe_ledger(db_path: Path) -> LedgerFacts:
    """``ledger_facts`` of the existing ledger at ``db_path``, read without writing to it.

    A plain SQLite file is opened ``mode=ro``; one SQLite cannot read (an encrypted ledger) is read through
    ``connect``, which owns SQLCipher and would create a missing file, so callers check the file exists first.
    The fallback's errors propagate: each caller names its own refusal.
    """
    try:
        probe = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)
        try:
            return ledger_facts(probe)
        finally:
            probe.close()
    except sqlite3.DatabaseError:
        pass
    with connect(db_path=db_path) as conn:
        return ledger_facts(conn)


def _verify_tenant_marker(
    conn: sqlite3.Connection,
    expected_user_id: str,
    db_path: Path,
) -> None:
    try:
        row = conn.execute(
            "SELECT user_id FROM tenant_marker WHERE singleton = 1"
        ).fetchone()
    except sqlite3.OperationalError as exc:
        raise TenantMismatchError(
            f"DB missing tenant marker table for expected user {expected_user_id!r}: {db_path}",
            expected_user_id=expected_user_id,
            db_path=str(db_path),
            reason="missing_table",
        ) from exc

    if row is None:
        raise TenantMismatchError(
            f"DB missing tenant marker row for expected user {expected_user_id!r}: {db_path}",
            expected_user_id=expected_user_id,
            db_path=str(db_path),
            reason="missing_row",
        )

    actual_user_id = str(row[0])
    if actual_user_id != str(expected_user_id):
        raise TenantMismatchError(
            f"DB tenant marker {actual_user_id!r} does not match expected user {expected_user_id!r}: {db_path}",
            expected_user_id=str(expected_user_id),
            actual_user_id=actual_user_id,
            db_path=str(db_path),
            reason="mismatch",
        )


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    if os.getenv("CASHNERD_LOCAL_READONLY") == "1":
        # Offline read-only local start (`cashnerd start --offline-readonly`): writes fail.
        conn.execute("PRAGMA query_only = 1")


def _apply_writer_lock(conn: sqlite3.Connection, path: Path) -> None:
    """Open a replicated ledger ``query_only`` while this machine does not hold the writer lease.

    A replicated ledger's connection (``_lease_checked_connection_class``) gates every statement from here on, which
    includes switching it to ``query_only`` now when the lease is not held (and back once it is). Any other connection
    is locked only by an offline read-only start.
    """

    from .durability import local_writes_locked

    if isinstance(conn, _LeaseGated):
        conn._lease_arm()
    elif local_writes_locked(path):
        conn.execute("PRAGMA query_only = 1")


# Canonical Schedule C seed rows: (category name, Schedule C line label, deduction_pct, notes). The line number is
# not stored here: ``seed_schedule_c_map_for_year`` takes it from the year's ``schedule_c_lines`` for the label
# (other expenses were line 27a through TY2024 and are 27b from TY2025). ``migrations/020_business_accounting.sql``
# seeded the same rows for TY2025 with the old 27a, which ``117_schedule_c_other_expenses_27b.sql`` corrects.
SCHEDULE_C_SEED_ROWS: tuple[tuple[str, str, float, str | None], ...] = (
    ("Advertising", "Advertising", 1.0, None),
    ("Transportation", "Car and truck expenses", 1.0, "Requires mileage substantiation; commuting is nondeductible."),
    ("Bank Charges & Fees", "Commissions and fees", 1.0, "Includes platform and payment-processing commissions."),
    ("Contract Labor", "Contract labor", 1.0, "1099 contractors."),
    ("Depreciation", "Depreciation and section 179", 1.0, "Equipment and computers."),
    ("Insurance", "Insurance (other than health)", 1.0, None),
    ("Professional Fees", "Legal and professional services", 1.0, None),
    ("Office Expense", "Office expense", 1.0, None),
    ("Rent", "Rent or lease (other business property)", 1.0, None),
    ("Supplies", "Supplies", 1.0, None),
    ("Taxes & Licenses", "Taxes and licenses", 1.0, None),
    ("Travel", "Travel", 1.0, None),
    ("Dining", "Deductible meals", 0.5, "Business meals only."),
    ("Utilities", "Utilities", 1.0, None),
    ("Software & Subscriptions", "Other expenses", 1.0, "SaaS tools and subscriptions."),
    ("Cost of Goods Sold", "COGS (Part III)", 1.0, "Platform fees and payment processing."),
)

# Canonical categories whose business rows never take a Schedule C line, with why. ``Taxes`` holds income-tax
# payments (federal and state estimated payments, balance due, extension payments; Plaid's TAX_PAYMENT): the return
# credits them as payments (``tax payments``), and they are deductible on no line of Schedule C even when the
# business account pays them. Business taxes and licenses (sales tax, business licenses, the employer share of
# payroll tax) are ``Taxes & Licenses``, line 23. A map row the user adds for one of these categories still wins.
SCHEDULE_C_OFF_FORM_CATEGORIES: dict[str, str] = {
    "Taxes": "income-tax payment: credited on the return as a tax payment (tax payments), not a Schedule C expense",
}


def validate_schedule_c_seed_for_year(tax_year: int = 2026) -> list[dict[str, Any]]:
    """Return violations of ``SCHEDULE_C_SEED_ROWS`` against ``tax_year``'s ``schedule_c_lines``.

    An empty list means every canonical seed label names a line in the year's shipped Schedule C line map.
    """
    from .advisory.tax_tables import load_year

    tables = load_year(int(tax_year))
    return [
        {
            "category_name": category_name,
            "schedule_c_line": label,
            "reason": f"label {label!r} names no line in TY{tax_year} schedule_c_lines",
        }
        for category_name, label, _pct, _notes in SCHEDULE_C_SEED_ROWS
        if tables.schedule_c_line_for(label) is None
    ]


def seed_schedule_c_map_for_year(conn: sqlite3.Connection, tax_year: int = 2026) -> int:
    """Idempotently seed ``schedule_c_map`` for ``tax_year``; returns rows inserted.

    Each row's line number is the year's line for its label. Validates the canonical seed against
    ``load_year(tax_year)`` first and raises ``ValueError`` on any violation. Does not commit.
    """
    from .advisory.tax_tables import load_year

    violations = validate_schedule_c_seed_for_year(tax_year)
    if violations:
        raise ValueError(f"Schedule C seed invalid for TY{tax_year}: {violations}")
    year = int(tax_year)
    tables = load_year(year)

    def _count() -> int:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM schedule_c_map WHERE tax_year = ?", (year,)).fetchone()
        return int(row["cnt"] if hasattr(row, "keys") else row[0])

    from .category_seed import seed_canonical_categories

    seed_canonical_categories(conn, dry_run=False)
    before = _count()
    for category_name, label, pct, notes in SCHEDULE_C_SEED_ROWS:
        conn.execute(
            """
            INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year, notes)
            SELECT lower(hex(randomblob(16))), c.id, ?, ?, ?, ?, ?
              FROM categories c
             WHERE lower(trim(c.name)) = lower(trim(?))
            ON CONFLICT(category_id, tax_year) DO NOTHING
            """,
            (label, tables.schedule_c_line_for(label), pct, year, notes, category_name),
        )
    return _count() - before


def initialize_database(
    db_path: Path | None = None,
    *,
    expected_user_id: str | None = None,
    storage_session_manager=None,
) -> None:
    # Closed here: Python's sqlite3 connection sits in a reference cycle (its statement cache), so one left to
    # go out of scope stays open, holding the WAL, until the garbage collector runs.
    with closing(
        connect(
            db_path,
            expected_user_id=expected_user_id,
            storage_session_manager=storage_session_manager,
        )
    ) as conn, conn:
        initialize_connection(conn)


def initialize_connection(
    conn: sqlite3.Connection,
    *,
    create_migration_backup: bool = True,
) -> None:
    """Initialize schema objects on an already-open sqlite-compatible connection."""
    _ensure_schema_version_table(conn)
    _run_pending_migrations(conn, create_migration_backup=create_migration_backup)
    if getattr(conn, "in_transaction", False):
        conn.commit()


def _ensure_schema_version_table(conn: sqlite3.Connection) -> None:
    if _table_exists(conn, "schema_version"):
        return
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_version (
            version     INTEGER PRIMARY KEY,
            applied_at  TEXT DEFAULT (datetime('now')),
            description TEXT
        )
        """
    )


def _migration_dir() -> Path:
    return Path(__file__).resolve().parent / "migrations"


def _list_migrations() -> list[tuple[int, Path]]:
    migrations: list[tuple[int, Path]] = []
    for path in _migration_dir().glob("*.sql"):
        match = MIGRATION_RE.match(path.name)
        if not match:
            continue
        migrations.append((int(match.group("version")), path))
    migrations.sort(key=lambda x: x[0])
    return migrations


def validate_migration_ranges(
    migrations_dir: Path | None = None,
    *,
    schema_version: int | None = None,
) -> dict[str, Any]:
    """Validate migration file numbers against MIGRATION_PLAN_RANGES.

    Every ``*.sql`` file must match MIGRATION_RE, have a unique version,
    and sit inside a reserved plan range. The effective SCHEMA_VERSION
    must equal the maximum migration version present; gaps are legal.
    Migration 084 must not bundle ``data_origin`` (that is 085).
    Raises ValueError with a descriptive message on any failure.
    """
    directory = Path(migrations_dir) if migrations_dir is not None else _migration_dir()
    effective_schema_version = SCHEMA_VERSION if schema_version is None else int(schema_version)
    paths = sorted(directory.glob("*.sql"))
    versions: list[int] = []
    seen: dict[int, Path] = {}
    for path in paths:
        match = MIGRATION_RE.match(path.name)
        if not match:
            raise ValueError(
                f"Migration file {path.name!r} does not match MIGRATION_RE "
                f"{MIGRATION_RE.pattern!r} in {directory}"
            )
        version = int(match.group("version"))
        if version in seen:
            raise ValueError(
                f"Duplicate migration version {version}: {seen[version].name!r} "
                f"and {path.name!r} in {directory}"
            )
        seen[version] = path
        versions.append(version)
        if not any(low <= version <= high for low, high in MIGRATION_PLAN_RANGES.values()):
            ranges = ", ".join(
                f"{name}={low}-{high}" for name, (low, high) in MIGRATION_PLAN_RANGES.items()
            )
            raise ValueError(
                f"Migration file {path.name!r} version {version} is out of range: "
                f"not inside any reserved MIGRATION_PLAN_RANGES range ({ranges})"
            )
    if not versions:
        raise ValueError(f"No migration files found in {directory}; cannot check SCHEMA_VERSION")
    # Reserved assignments (RESERVED_MIGRATION_ASSIGNMENTS) are enforced
    # both in the registry itself and, when the file is present, against
    # the file's name/SQL: 084 is strictly inactive_reason (never
    # data_origin), 085 is strictly data_origin, 110 is strictly
    # agent_artifacts (never agent_jobs), and 112 is strictly cost_ledger
    # (never agent_advisories/agent_roles).
    reserved_expectations: dict[int, tuple[str, tuple[str, ...]]] = {
        84: ("inactive_reason", ("data_origin",)),
        85: ("data_origin", ()),
        110: ("agent_artifacts", ("agent_jobs",)),
        112: ("cost_ledger", ("agent_advisories", "agent_roles")),
    }
    for reserved_version, (required_token, forbidden_tokens) in reserved_expectations.items():
        assignment = str(RESERVED_MIGRATION_ASSIGNMENTS.get(reserved_version, "")).lower()
        if required_token not in assignment or any(
            token in assignment for token in forbidden_tokens
        ):
            raise ValueError(
                f"RESERVED_MIGRATION_ASSIGNMENTS[{reserved_version}] must be "
                f"{required_token!r} and must not mention "
                f"{', '.join(forbidden_tokens) or 'nothing forbidden'}; "
                f"got {RESERVED_MIGRATION_ASSIGNMENTS.get(reserved_version)!r} "
                f"({reserved_version:03d})"
            )
        if reserved_version not in seen:
            continue
        reserved_path = seen[reserved_version]
        try:
            reserved_sql = reserved_path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            reserved_sql = ""
        reserved_text = f"{reserved_path.name}\n{reserved_sql}".lower()
        if required_token not in reserved_text or any(
            token in reserved_text for token in forbidden_tokens
        ):
            raise ValueError(
                f"Migration file {reserved_path.name!r} ({reserved_version:03d}) must be "
                f"{required_token} per RESERVED_MIGRATION_ASSIGNMENTS"
                f"[{reserved_version}]={RESERVED_MIGRATION_ASSIGNMENTS[reserved_version]!r} "
                f"and must not mention {', '.join(forbidden_tokens) or 'forbidden tokens'}"
            )
    max_version = max(versions)
    if effective_schema_version != max_version:
        raise ValueError(
            f"SCHEMA_VERSION mismatch: SCHEMA_VERSION={effective_schema_version} "
            f"!= max migration version {max_version} in {directory}"
        )
    return {
        "ok": True,
        "migrations_dir": str(directory),
        "versions": sorted(versions),
        "max_version": max_version,
        "schema_version": effective_schema_version,
        "ranges": dict(MIGRATION_PLAN_RANGES),
        "assignments": dict(RESERVED_MIGRATION_ASSIGNMENTS),
    }


def _connected_main_db_path(conn: sqlite3.Connection) -> Path | None:
    rows = conn.execute("PRAGMA database_list").fetchall()
    for row in rows:
        name = str(row["name"] if isinstance(row, sqlite3.Row) else row[1])
        if name != "main":
            continue
        raw_path = str(row["file"] if isinstance(row, sqlite3.Row) else row[2]).strip()
        if not raw_path:
            return None
        return Path(raw_path).expanduser().resolve()
    return None


@contextmanager
def _migration_file_lock(conn: sqlite3.Connection):
    if _fcntl is None:
        yield
        return

    db_path = _connected_main_db_path(conn)
    if db_path is None:
        yield
        return

    lock_path = db_path.with_name(f"{db_path.name}.migration.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as lock_file:
        _fcntl.flock(lock_file.fileno(), _fcntl.LOCK_EX)
        try:
            yield
        finally:
            _fcntl.flock(lock_file.fileno(), _fcntl.LOCK_UN)


def _run_pending_migrations(
    conn: sqlite3.Connection,
    *,
    create_migration_backup: bool = True,
) -> None:
    with _migration_file_lock(conn):
        _run_pending_migrations_locked(
            conn,
            create_migration_backup=create_migration_backup,
        )


def _run_pending_migrations_locked(
    conn: sqlite3.Connection,
    *,
    create_migration_backup: bool = True,
) -> None:
    applied = {
        int(row["version"])
        for row in conn.execute("SELECT version FROM schema_version").fetchall()
    }
    migration_backup_created = False

    def _raise_migration_error(exc: Exception, message: str, migration_name: str) -> None:
        from .error_capture import capture_error

        capture_error(exc, source="startup", endpoint=Path(migration_name).stem)
        migration_error = MigrationError(message)
        try:
            setattr(migration_error, "_b3_captured", True)
        except Exception:
            pass
        raise migration_error from exc

    for version, path in _list_migrations():
        if version in applied:
            continue

        if create_migration_backup and version >= 15 and not migration_backup_created:
            db_path = _connected_main_db_path(conn)
            if db_path and db_path.exists():
                try:
                    backup_database(conn=conn, db_path=db_path)
                except Exception as exc:
                    _raise_migration_error(
                        exc,
                        f"Failed creating pre-migration backup before {path.name}: {exc}",
                        path.name,
                    )
            migration_backup_created = True

        sql = path.read_text(encoding="utf-8")
        # Keep the version insert in the same script to minimize the window
        # where migration SQL succeeds but the schema_version insert does not.
        escaped_desc = path.name.replace("'", "''")
        sql_with_version = (
            sql.rstrip().rstrip(";")
            + f";\nINSERT INTO schema_version (version, description) VALUES ({int(version)}, '{escaped_desc}');\n"
        )
        try:
            if _apply_special_migration(conn, version, path.name):
                continue
            conn.executescript(sql_with_version)
        except sqlite3.Error as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            _raise_migration_error(
                exc,
                f"Failed applying migration {path.name}: {exc}",
                path.name,
            )

    _repair_special_migration_invariants(conn)


def _apply_special_migration(conn: sqlite3.Connection, version: int, description: str) -> bool:
    if version == 33:
        _apply_ai_log_token_tracking(conn)
    elif version == 34:
        _apply_bot_sessions(conn)
    elif version == 44:
        _apply_cost_backfill(conn)
    elif version == 51:
        _apply_scrub_card_ending_migration(conn, description)
    elif version == 56:
        _apply_sync_changelog_migration(conn)
    elif version == 58 and _change_feed_requires_compat_path(conn):
        _apply_change_feed_migration_compat(conn)
    elif version == 61:
        _apply_cost_ledger_downstream_sync_migration(conn)
    elif version == 65:
        _apply_liability_intro_apr_end_date_migration(conn)
    elif version == 66:
        _apply_reminders_migration(conn)
    elif version == 68:
        _apply_user_strategy_preferences_migration(conn)
    elif version == 69:
        _apply_account_alert_rules_migration(conn)
    elif version == 70:
        _apply_contractor_tax_prep_flags_migration(conn)
    elif version == 71:
        _apply_spending_freeze_flags_migration(conn)
    elif version == 72:
        _apply_card_paydown_flags_migration(conn)
    elif version == 73:
        _apply_retirement_contribution_targets_migration(conn)
    elif version == 74:
        _apply_hysa_transfer_flags_migration(conn)
    elif version == 75:
        _apply_savings_automations_migration(conn)
    elif version == 76:
        _apply_transaction_dispute_workflows_migration(conn)
    elif version == 78:
        _apply_plaid_consent_expiration_migration(conn)
    elif version == 79:
        _apply_debt_balance_portions_migration(conn)
    elif version == 80:
        _apply_ledger_batches_migration(conn)
    elif version == 82:
        _apply_transfer_links_migration(conn)
    elif version == 81:
        _apply_rulings_migration(conn)
    elif version == 83:
        _apply_dedup_pair_decisions_migration(conn)
    elif version == 84:
        _apply_inactive_reason_migration(conn)
    elif version == 85:
        _apply_data_origin_migration(conn)
    elif version == 90:
        _apply_tax_profile_migration(conn)
    elif version == 91:
        _apply_tax_config_to_profile_migration(conn)
    elif version == 92:
        _apply_tax_sources_migration(conn)
    elif version == 93:
        _apply_tax_adjustments_migration(conn)
    elif version == 94:
        _apply_tax_filing_snapshots_migration(conn)
    elif version == 95:
        _apply_tax_payments_migration(conn)
    elif version == 96:
        _apply_tax_prior_year_migration(conn)
    elif version == 97:
        _apply_tax_closeouts_migration(conn)
    elif version == 98:
        from .tax_profile import reconcile_legacy_tax_config_facts

        # Catch rows added after 091 before retiring the legacy table.
        _apply_tax_config_to_profile_migration(conn)
        reconcile_legacy_tax_config_facts(conn)
        conn.executescript((_migration_dir() / "098_retire_tax_config.sql").read_text(encoding="utf-8"))
    elif version == 100:
        _apply_import_batch_tieout_migration(conn)
    elif version == 101:
        _apply_tax_documents_migration(conn)
    elif version == 102:
        _apply_plaid_days_requested_migration(conn)
    elif version == 110:
        _apply_agent_artifacts_migration(conn)
    elif version == 112:
        from .cost_tracking import apply_migration_112

        apply_migration_112(conn)
    elif version == 113:
        _apply_tax_review_gate_migration(conn)
    elif version == 114:
        from .cost_tracking import apply_migration_114

        apply_migration_114(conn)
    elif version == 118:
        _apply_transaction_evidence_migration(conn)
    elif version == 120:
        _apply_ruling_business_cents_migration(conn)
    else:
        return False

    conn.execute(
        "INSERT INTO schema_version (version, description) VALUES (?, ?)",
        (version, description),
    )
    return True


def _repair_special_migration_invariants(conn: sqlite3.Connection) -> None:
    """Repair idempotent special migrations whose version row already exists.

    Some migrations are implemented in Python so they can create sync triggers.
    If a DB restore or prior failed run leaves the schema_version row present but
    the actual table absent, the normal pending-migration loop will skip them and
    runtime code will fail later. These appliers are CREATE-IF-NOT-EXISTS and
    trigger-recreate safe, so rerunning them is the least surprising repair.
    """

    applied = {
        int(row["version"])
        for row in conn.execute("SELECT version FROM schema_version").fetchall()
    }
    for version, (table_name, apply_migration) in _SPECIAL_MIGRATION_INVARIANTS.items():
        if version in applied and not _table_exists(conn, table_name):
            apply_migration(conn)

    if 80 in applied and (
        not _table_exists(conn, "ledger_batches")
        or not _table_exists(conn, "ledger_batch_rows")
    ):
        _apply_ledger_batches_migration(conn)

    if 81 in applied and (
        not _table_exists(conn, "rulings")
        or not _table_exists(conn, "ruling_applications")
    ):
        _apply_rulings_migration(conn)

    if 81 in applied and _table_exists(conn, "transactions"):
        _ensure_ruling_category_source(conn)

    if 92 in applied and any(
        not _table_exists(conn, table_name) for table_name in _TAX_SOURCES_TABLES
    ):
        _apply_tax_sources_migration(conn)

    if 96 in applied and any(
        not _table_exists(conn, table_name) for table_name in _TAX_PRIOR_YEAR_TABLES
    ):
        _apply_tax_prior_year_migration(conn)

    if 97 in applied and not _table_exists(conn, "tax_closeouts"):
        _apply_tax_closeouts_migration(conn)

    if 113 in applied and any(
        not _table_exists(conn, table_name) for table_name in _TAX_REVIEW_GATE_TABLES
    ):
        _apply_tax_review_gate_migration(conn)

    if 101 in applied and any(
        not _table_exists(conn, table_name) for table_name in _TAX_DOCUMENTS_TABLES
    ):
        _apply_tax_documents_migration(conn)

    if 110 in applied:
        _ensure_agent_artifacts_schema(conn)

    if 78 in applied and _table_exists(conn, "plaid_items"):
        columns = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(plaid_items)").fetchall()
        }
        if "consent_expiration_time" not in columns:
            _apply_plaid_consent_expiration_migration(conn)

    if 102 in applied and _table_exists(conn, "plaid_items"):
        if "link_days_requested" not in _table_columns(conn, "plaid_items"):
            _apply_plaid_days_requested_migration(conn)

    if 120 in applied and _table_exists(conn, "rulings") and "business_cents" not in _table_columns(conn, "rulings"):
        _apply_ruling_business_cents_migration(conn)

    if 85 in applied and any(
        _table_exists(conn, table_name)
        and "data_origin" not in _table_columns(conn, table_name)
        for table_name in ("mileage_log", "contractors")
    ):
        _apply_data_origin_migration(conn)

    if 84 in applied and _table_exists(conn, "transactions"):
        transaction_columns = _table_columns(conn, "transactions")
        if "inactive_reason" not in transaction_columns:
            _apply_inactive_reason_migration(conn)
            transaction_columns = _table_columns(conn, "transactions")
        if {"inactive_reason", "is_active", "notes"} <= transaction_columns:
            needs_stripe_backfill = conn.execute(
                """
                SELECT 1
                  FROM transactions
                 WHERE is_active = 0
                   AND inactive_reason IS NULL
                   AND notes LIKE '%Deduped: Stripe payout%'
                 LIMIT 1
                """
            ).fetchone()
            if needs_stripe_backfill is not None:
                conn.execute(
                    """
                    UPDATE transactions
                       SET inactive_reason = 'stripe_legacy'
                     WHERE is_active = 0
                       AND inactive_reason IS NULL
                       AND notes LIKE '%Deduped: Stripe payout%'
                    """
                )

    if 100 in applied and _table_exists(conn, "import_batches"):
        batch_columns = _table_columns(conn, "import_batches")
        if (
            "tieout_json" not in batch_columns
            or "opening_balance_cents" not in batch_columns
            or not _import_batches_hash_index_has_section_key(conn)
        ):
            _apply_import_batch_tieout_migration(conn)

    if (112 in applied or 113 in applied or 114 in applied) and _table_exists(conn, "cost_ledger"):
        cost_cols = _table_columns(conn, "cost_ledger")
        if "role" not in cost_cols or "cost_known" not in cost_cols:
            from .cost_tracking import apply_migration_112

            apply_migration_112(conn)

    if 114 in applied and _table_exists(conn, "cost_ledger"):
        cost_ledger_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'cost_ledger'"
        ).fetchone()
        cost_ledger_sql = str((cost_ledger_row[0] if cost_ledger_row is not None else "") or "").lower()
        if "provider in (" in cost_ledger_sql or "length(trim(provider)) > 0" not in cost_ledger_sql:
            from .cost_tracking import apply_migration_114

            apply_migration_114(conn)


def _apply_scrub_card_ending_migration(conn: sqlite3.Connection, description: str) -> None:
    tables = {
        str(row["name"])
        for row in conn.execute(
            """
            SELECT name
              FROM sqlite_master
             WHERE type = 'table'
            """
        ).fetchall()
    }
    if "accounts" not in tables or "account_aliases" not in tables:
        return

    migration_path = _migration_dir() / description
    conn.executescript(migration_path.read_text(encoding="utf-8"))


def _validate_sqlite_identifier(identifier: str) -> str:
    if not _SQLITE_IDENT_RE.fullmatch(identifier):
        raise ValueError(f"Unsafe SQLite identifier: {identifier!r}")
    return identifier


def _quote_sqlite_identifier(identifier: str) -> str:
    if "\x00" in identifier:
        raise ValueError(f"Unsafe SQLite identifier: {identifier!r}")
    return '"' + identifier.replace('"', '""') + '"'


def _sync_changelog_columns(conn: sqlite3.Connection, table_name: str) -> list[str]:
    table_name = _validate_sqlite_identifier(table_name)
    rows = conn.execute(
        f"PRAGMA table_info({_quote_sqlite_identifier(table_name)})"
    ).fetchall()
    return [_validate_sqlite_identifier(str(row["name"])) for row in rows]


def _sync_changelog_pk_columns(conn: sqlite3.Connection, table_name: str) -> list[str]:
    table_name = _validate_sqlite_identifier(table_name)
    rows = conn.execute(
        f"PRAGMA table_info({_quote_sqlite_identifier(table_name)})"
    ).fetchall()
    pk_rows = sorted(
        (row for row in rows if int(row["pk"] or 0) > 0),
        key=lambda row: int(row["pk"]),
    )
    return [_validate_sqlite_identifier(str(row["name"])) for row in pk_rows]


def _sync_changelog_json_object(
    columns: list[str],
    row_prefix: str,
    *,
    overrides: dict[str, str] | None = None,
) -> str:
    pairs: list[str] = []
    for column in columns:
        expr = (overrides or {}).get(column, f"{row_prefix}.{column}")
        pairs.append(f"'{column}'")
        pairs.append(expr)
    return "json(json_object(" + ", ".join(pairs) + "))"


def _sync_changelog_has_origin_session_id(conn: sqlite3.Connection) -> bool:
    rows = conn.execute("PRAGMA table_info(_sync_changelog)").fetchall()
    return any(str(row["name"]) == "origin_session_id" for row in rows)


def _create_sync_changelog_trigger_set(conn: sqlite3.Connection, table_name: str) -> None:
    table_name = _validate_sqlite_identifier(table_name)
    if not _table_exists(conn, table_name):
        return

    quoted_table_name = _quote_sqlite_identifier(table_name)
    has_origin_session_id = _sync_changelog_has_origin_session_id(conn)
    columns = _sync_changelog_columns(conn, table_name)
    pk_columns = _sync_changelog_pk_columns(conn, table_name)
    if not columns or not pk_columns:
        return

    pk_new = _sync_changelog_json_object(pk_columns, "NEW")
    pk_old = _sync_changelog_json_object(pk_columns, "OLD")
    old_json = _sync_changelog_json_object(columns, "OLD")
    insert_new_json = _sync_changelog_json_object(columns, "NEW")
    update_new_overrides: dict[str, str] | None = None
    update_target = f"AFTER UPDATE ON {quoted_table_name}"
    if table_name == "notification_channels":
        filtered_columns = _SYNC_CHANGELOG_UPDATE_COLUMN_FILTERS[table_name]
        filtered_columns_sql = ", ".join(
            _quote_sqlite_identifier(_validate_sqlite_identifier(column))
            for column in filtered_columns
        )
        update_target = f"AFTER UPDATE OF {filtered_columns_sql} ON {quoted_table_name}"
        update_new_overrides = {
            "updated_at": (
                "CASE WHEN NEW.updated_at = OLD.updated_at "
                "THEN datetime('now') ELSE NEW.updated_at END"
            ),
        }
    update_new_json = _sync_changelog_json_object(
        columns,
        "NEW",
        overrides=update_new_overrides,
    )
    changelog_columns = "table_name, op, pk_json, old_json, new_json"
    changelog_values_suffix = ""
    when_clause = ""
    if has_origin_session_id:
        changelog_columns += ", origin_session_id"
        changelog_values_suffix = ", current_session_id()"
        when_clause = "\n        WHEN current_session_id() != '__STREAM__'"
    insert_trigger = _quote_sqlite_identifier(f"_sync_log_{table_name}_insert")
    update_trigger = _quote_sqlite_identifier(f"_sync_log_{table_name}_update")
    delete_trigger = _quote_sqlite_identifier(f"_sync_log_{table_name}_delete")

    conn.executescript(
        f"""
        CREATE TRIGGER IF NOT EXISTS {insert_trigger}
        AFTER INSERT ON {quoted_table_name}
        FOR EACH ROW
        {when_clause}
        BEGIN
            INSERT INTO _sync_changelog ({changelog_columns})
            VALUES ('{table_name}', 'INSERT', {pk_new}, NULL, {insert_new_json}{changelog_values_suffix});
        END;

        CREATE TRIGGER IF NOT EXISTS {update_trigger}
        {update_target}
        FOR EACH ROW
        {when_clause}
        BEGIN
            INSERT INTO _sync_changelog ({changelog_columns})
            VALUES ('{table_name}', 'UPDATE', {pk_new}, {old_json}, {update_new_json}{changelog_values_suffix});
        END;

        CREATE TRIGGER IF NOT EXISTS {delete_trigger}
        AFTER DELETE ON {quoted_table_name}
        FOR EACH ROW
        {when_clause}
        BEGIN
            INSERT INTO _sync_changelog ({changelog_columns})
            VALUES ('{table_name}', 'DELETE', {pk_old}, {old_json}, NULL{changelog_values_suffix});
        END;
        """
    )


def _apply_sync_changelog_migration(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS _sync_changelog (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            table_name TEXT NOT NULL,
            op         TEXT NOT NULL CHECK (op IN ('INSERT', 'UPDATE', 'DELETE')),
            pk_json    TEXT NOT NULL CHECK (json_valid(pk_json)),
            old_json   TEXT CHECK (old_json IS NULL OR json_valid(old_json)),
            new_json   TEXT CHECK (new_json IS NULL OR json_valid(new_json)),
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    for table_name in _SYNC_CHANGELOG_TRACKED_TABLES:
        _create_sync_changelog_trigger_set(conn, table_name)


def _change_feed_requires_compat_path(conn: sqlite3.Connection) -> bool:
    from .sync_protocol import CHANGELOG_TABLES

    for table_name in CHANGELOG_TABLES:
        if table_name == "_meta_state":
            continue
        if not _table_exists(conn, table_name):
            return True
    return False


def _apply_change_feed_migration_compat(conn: sqlite3.Connection) -> None:
    from .sync_protocol import CHANGELOG_TABLES

    if not _sync_changelog_has_origin_session_id(conn):
        conn.execute(
            "ALTER TABLE _sync_changelog ADD COLUMN origin_session_id TEXT NOT NULL DEFAULT ''"
        )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS _meta_state (
            key TEXT PRIMARY KEY,
            sha256 TEXT,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sync_state (
            id INTEGER PRIMARY KEY CHECK (id = 0),
            last_applied_op_id INTEGER NOT NULL DEFAULT 0,
            install_id TEXT NOT NULL DEFAULT '',
            subscriber_status TEXT NOT NULL DEFAULT 'healthy'
                CHECK (subscriber_status IN ('healthy','degraded','bootstrapping'))
        )
        """
    )
    conn.execute(
        "INSERT OR IGNORE INTO sync_state (id, last_applied_op_id, install_id) VALUES (0, 0, '')"
    )
    for table_name in sorted(CHANGELOG_TABLES):
        for op in ("insert", "update", "delete"):
            trigger_name = _quote_sqlite_identifier(
                f"_sync_log_{_validate_sqlite_identifier(table_name)}_{op}"
            )
            conn.execute(f"DROP TRIGGER IF EXISTS {trigger_name}")
    for table_name in sorted(CHANGELOG_TABLES):
        _create_sync_changelog_trigger_set(conn, table_name)


def _apply_cost_ledger_downstream_sync_migration(conn: sqlite3.Connection) -> None:
    for op in ("insert", "update", "delete"):
        trigger_name = _quote_sqlite_identifier(f"_sync_log_cost_ledger_{op}")
        conn.execute(f"DROP TRIGGER IF EXISTS {trigger_name}")
    _create_sync_changelog_trigger_set(conn, "cost_ledger")


def _apply_reminders_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS reminders (
            id                TEXT PRIMARY KEY,
            kind              TEXT NOT NULL,
            title             TEXT NOT NULL,
            body              TEXT NOT NULL,
            due_at            TEXT NOT NULL,
            channel           TEXT CHECK (channel IS NULL OR channel IN ('telegram', 'imessage')),
            status            TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'sent', 'cancelled', 'failed')),
            payload_json      TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payload_json)),
            idempotency_key   TEXT UNIQUE,
            sent_at           TEXT,
            cancelled_at      TEXT,
            last_error        TEXT,
            created_at        TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at        TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_reminders_status_due
            ON reminders(status, due_at);

        CREATE INDEX IF NOT EXISTS idx_reminders_kind
            ON reminders(kind);
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_reminders_{op}"')
    _create_sync_changelog_trigger_set(conn, "reminders")


def _apply_user_strategy_preferences_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS user_strategy_preferences (
            domain        TEXT PRIMARY KEY CHECK (length(domain) > 0),
            strategy      TEXT NOT NULL CHECK (length(strategy) > 0),
            rationale     TEXT,
            source        TEXT NOT NULL DEFAULT 'user'
                          CHECK (source IN ('user', 'agent', 'inferred', 'artifact', 'system')),
            evidence_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(evidence_json)),
            created_at    TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_user_strategy_preferences_source
            ON user_strategy_preferences(source, updated_at);

        CREATE TRIGGER IF NOT EXISTS user_strategy_preferences_touch_updated_at
        AFTER UPDATE ON user_strategy_preferences
        FOR EACH ROW
        BEGIN
            UPDATE user_strategy_preferences
               SET updated_at = datetime('now')
             WHERE domain = NEW.domain;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_user_strategy_preferences_{op}"')
    _create_sync_changelog_trigger_set(conn, "user_strategy_preferences")


def _apply_account_alert_rules_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS account_alert_rules (
            id                TEXT PRIMARY KEY,
            rule_type         TEXT NOT NULL CHECK (rule_type IN ('low_balance')),
            account_id        TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
            threshold_cents   INTEGER NOT NULL CHECK (threshold_cents > 0),
            channel           TEXT CHECK (channel IS NULL OR channel IN ('telegram', 'imessage')),
            label             TEXT,
            status            TEXT NOT NULL DEFAULT 'active'
                              CHECK (status IN ('active', 'paused', 'cancelled')),
            cooldown_hours    INTEGER NOT NULL DEFAULT 24 CHECK (cooldown_hours BETWEEN 1 AND 720),
            last_triggered_at TEXT,
            last_error        TEXT,
            payload_json      TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payload_json)),
            idempotency_key   TEXT NOT NULL UNIQUE,
            created_at        TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at        TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_account_alert_rules_status
            ON account_alert_rules(status, rule_type);

        CREATE INDEX IF NOT EXISTS idx_account_alert_rules_account
            ON account_alert_rules(account_id);

        CREATE TRIGGER IF NOT EXISTS account_alert_rules_touch_updated_at
        AFTER UPDATE ON account_alert_rules
        FOR EACH ROW
        BEGIN
            UPDATE account_alert_rules
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_account_alert_rules_{op}"')
    _create_sync_changelog_trigger_set(conn, "account_alert_rules")


def _apply_contractor_tax_prep_flags_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS contractor_tax_prep_flags (
            id                    TEXT PRIMARY KEY,
            contractor_id         TEXT NOT NULL REFERENCES contractors(id) ON DELETE CASCADE,
            tax_year              INTEGER NOT NULL CHECK (tax_year BETWEEN 2000 AND 2100),
            flag_type             TEXT NOT NULL DEFAULT 'january_1099_prep'
                                  CHECK (flag_type IN ('january_1099_prep')),
            status                TEXT NOT NULL DEFAULT 'active'
                                  CHECK (status IN ('active', 'resolved', 'cancelled')),
            reason                TEXT,
            source                TEXT NOT NULL DEFAULT 'agent'
                                  CHECK (source IN ('user', 'agent', 'system')),
            payment_snapshot_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payment_snapshot_json)),
            resolved_at           TEXT,
            created_at            TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at            TEXT NOT NULL DEFAULT (datetime('now')),
            UNIQUE(contractor_id, tax_year, flag_type)
        );

        CREATE INDEX IF NOT EXISTS idx_contractor_tax_prep_flags_status
            ON contractor_tax_prep_flags(status, tax_year);

        CREATE INDEX IF NOT EXISTS idx_contractor_tax_prep_flags_contractor
            ON contractor_tax_prep_flags(contractor_id, tax_year);

        CREATE TRIGGER IF NOT EXISTS contractor_tax_prep_flags_touch_updated_at
        AFTER UPDATE ON contractor_tax_prep_flags
        FOR EACH ROW
        BEGIN
            UPDATE contractor_tax_prep_flags
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_contractor_tax_prep_flags_{op}"')
    _create_sync_changelog_trigger_set(conn, "contractor_tax_prep_flags")


def _apply_spending_freeze_flags_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS spending_freeze_flags (
            id                         TEXT PRIMARY KEY,
            scope                      TEXT NOT NULL DEFAULT 'discretionary'
                                       CHECK (scope IN ('discretionary', 'all_nonessential', 'category', 'account')),
            status                     TEXT NOT NULL DEFAULT 'active'
                                       CHECK (status IN ('active', 'resolved', 'cancelled')),
            account_id                 TEXT REFERENCES accounts(id) ON DELETE SET NULL,
            category_id                TEXT REFERENCES categories(id) ON DELETE SET NULL,
            reason                     TEXT NOT NULL CHECK (length(reason) > 0),
            bill_name                  TEXT,
            bill_amount_cents          INTEGER CHECK (bill_amount_cents IS NULL OR bill_amount_cents >= 0),
            due_date                   TEXT,
            hold_until                 TEXT NOT NULL,
            target_balance_after_cents INTEGER,
            source                     TEXT NOT NULL DEFAULT 'agent'
                                       CHECK (source IN ('user', 'agent', 'system')),
            payload_json               TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payload_json)),
            idempotency_key            TEXT NOT NULL UNIQUE,
            resolved_at                TEXT,
            created_at                 TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at                 TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_spending_freeze_flags_status
            ON spending_freeze_flags(status, hold_until);

        CREATE INDEX IF NOT EXISTS idx_spending_freeze_flags_scope
            ON spending_freeze_flags(scope, account_id, category_id);

        CREATE TRIGGER IF NOT EXISTS spending_freeze_flags_touch_updated_at
        AFTER UPDATE ON spending_freeze_flags
        FOR EACH ROW
        BEGIN
            UPDATE spending_freeze_flags
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_spending_freeze_flags_{op}"')
    _create_sync_changelog_trigger_set(conn, "spending_freeze_flags")


def _apply_card_paydown_flags_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS card_paydown_flags (
            id                          TEXT PRIMARY KEY,
            account_id                  TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
            liability_id                TEXT REFERENCES liabilities(id) ON DELETE SET NULL,
            status                      TEXT NOT NULL DEFAULT 'active'
                                        CHECK (status IN ('active', 'resolved', 'cancelled')),
            reason                      TEXT,
            suggested_payment_cents     INTEGER NOT NULL DEFAULT 0 CHECK (suggested_payment_cents >= 0),
            cash_source_account_id      TEXT REFERENCES accounts(id) ON DELETE SET NULL,
            interest_saved_annual_cents INTEGER,
            source                      TEXT NOT NULL DEFAULT 'agent'
                                        CHECK (source IN ('user', 'agent', 'system')),
            snapshot_json               TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(snapshot_json)),
            idempotency_key             TEXT NOT NULL UNIQUE,
            resolved_at                 TEXT,
            created_at                  TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at                  TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_card_paydown_flags_status
            ON card_paydown_flags(status, updated_at);

        CREATE INDEX IF NOT EXISTS idx_card_paydown_flags_account
            ON card_paydown_flags(account_id);

        CREATE TRIGGER IF NOT EXISTS card_paydown_flags_touch_updated_at
        AFTER UPDATE ON card_paydown_flags
        FOR EACH ROW
        BEGIN
            UPDATE card_paydown_flags
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_card_paydown_flags_{op}"')
    _create_sync_changelog_trigger_set(conn, "card_paydown_flags")


def _apply_retirement_contribution_targets_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS retirement_contribution_targets (
            id                          TEXT PRIMARY KEY,
            tax_year                    INTEGER NOT NULL CHECK (tax_year BETWEEN 2000 AND 2100),
            account_type                TEXT NOT NULL
                                        CHECK (account_type IN (
                                            'roth_ira',
                                            'traditional_ira',
                                            'sep_ira',
                                            'solo_401k',
                                            'employer_401k',
                                            'other_retirement'
                                        )),
            status                      TEXT NOT NULL DEFAULT 'active'
                                        CHECK (status IN ('active', 'resolved', 'cancelled')),
            monthly_target_cents        INTEGER NOT NULL CHECK (monthly_target_cents > 0),
            start_month                 TEXT NOT NULL CHECK (length(start_month) = 7),
            end_month                   TEXT NOT NULL CHECK (length(end_month) = 7),
            room_remaining_cents        INTEGER CHECK (room_remaining_cents IS NULL OR room_remaining_cents >= 0),
            annual_limit_cents          INTEGER CHECK (annual_limit_cents IS NULL OR annual_limit_cents >= 0),
            contributed_ytd_cents       INTEGER CHECK (contributed_ytd_cents IS NULL OR contributed_ytd_cents >= 0),
            estimated_tax_savings_cents INTEGER CHECK (
                                            estimated_tax_savings_cents IS NULL
                                            OR estimated_tax_savings_cents >= 0
                                        ),
            deadline                    TEXT,
            reason                      TEXT,
            source                      TEXT NOT NULL DEFAULT 'agent'
                                        CHECK (source IN ('user', 'agent', 'system')),
            payload_json                TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payload_json)),
            idempotency_key             TEXT NOT NULL UNIQUE,
            resolved_at                 TEXT,
            created_at                  TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at                  TEXT NOT NULL DEFAULT (datetime('now')),
            CHECK (start_month <= end_month)
        );

        CREATE INDEX IF NOT EXISTS idx_retirement_contribution_targets_status
            ON retirement_contribution_targets(status, tax_year);

        CREATE INDEX IF NOT EXISTS idx_retirement_contribution_targets_account
            ON retirement_contribution_targets(account_type, tax_year);

        CREATE TRIGGER IF NOT EXISTS retirement_contribution_targets_touch_updated_at
        AFTER UPDATE ON retirement_contribution_targets
        FOR EACH ROW
        BEGIN
            UPDATE retirement_contribution_targets
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_retirement_contribution_targets_{op}"')
    _create_sync_changelog_trigger_set(conn, "retirement_contribution_targets")


def _apply_hysa_transfer_flags_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS hysa_transfer_flags (
            id                           TEXT PRIMARY KEY,
            account_id                   TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
            status                       TEXT NOT NULL DEFAULT 'active'
                                         CHECK (status IN ('active', 'resolved', 'cancelled')),
            current_balance_cents        INTEGER NOT NULL CHECK (current_balance_cents >= 0),
            suggested_transfer_cents     INTEGER NOT NULL CHECK (suggested_transfer_cents > 0),
            retained_buffer_cents        INTEGER NOT NULL DEFAULT 0 CHECK (retained_buffer_cents >= 0),
            minimum_balance_cents        INTEGER NOT NULL DEFAULT 200000 CHECK (minimum_balance_cents > 0),
            current_apy_bps              INTEGER NOT NULL DEFAULT 0 CHECK (current_apy_bps >= 0),
            hysa_apy_bps                 INTEGER NOT NULL CHECK (hysa_apy_bps > 0),
            estimated_annual_yield_cents INTEGER NOT NULL CHECK (estimated_annual_yield_cents >= 0),
            observed_since               TEXT NOT NULL,
            lookback_days                INTEGER NOT NULL DEFAULT 90 CHECK (lookback_days BETWEEN 1 AND 3650),
            reason                       TEXT,
            source                       TEXT NOT NULL DEFAULT 'agent'
                                         CHECK (source IN ('user', 'agent', 'system')),
            snapshot_json                TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(snapshot_json)),
            idempotency_key              TEXT NOT NULL UNIQUE,
            resolved_at                  TEXT,
            created_at                   TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at                   TEXT NOT NULL DEFAULT (datetime('now')),
            CHECK (hysa_apy_bps > current_apy_bps)
        );

        CREATE INDEX IF NOT EXISTS idx_hysa_transfer_flags_status
            ON hysa_transfer_flags(status);

        CREATE INDEX IF NOT EXISTS idx_hysa_transfer_flags_account
            ON hysa_transfer_flags(account_id);

        CREATE TRIGGER IF NOT EXISTS hysa_transfer_flags_touch_updated_at
        AFTER UPDATE ON hysa_transfer_flags
        FOR EACH ROW
        BEGIN
            UPDATE hysa_transfer_flags
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_hysa_transfer_flags_{op}"')
    _create_sync_changelog_trigger_set(conn, "hysa_transfer_flags")


def _apply_savings_automations_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS savings_automations (
            id                          TEXT PRIMARY KEY,
            goal_id                     TEXT NOT NULL REFERENCES goals(id) ON DELETE CASCADE,
            status                      TEXT NOT NULL DEFAULT 'active'
                                        CHECK (status IN ('active', 'paused', 'cancelled')),
            funding_method              TEXT NOT NULL
                                        CHECK (funding_method IN (
                                            'auto_transfer',
                                            'paycheck_split',
                                            'percentage_of_paycheck',
                                            'windfall_capture',
                                            'hybrid'
                                        )),
            cadence                     TEXT NOT NULL
                                        CHECK (cadence IN ('weekly', 'biweekly', 'monthly', 'paycheck')),
            amount_cents                INTEGER NOT NULL CHECK (amount_cents > 0),
            start_date                  TEXT NOT NULL,
            day_of_month                INTEGER CHECK (day_of_month IS NULL OR day_of_month BETWEEN 1 AND 31),
            source_account_id           TEXT REFERENCES accounts(id) ON DELETE SET NULL,
            destination_account_id      TEXT REFERENCES accounts(id) ON DELETE SET NULL,
            target_amount_cents         INTEGER CHECK (target_amount_cents IS NULL OR target_amount_cents >= 0),
            projected_end_balance_cents INTEGER CHECK (
                                            projected_end_balance_cents IS NULL
                                            OR projected_end_balance_cents >= 0
                                        ),
            goal_date                   TEXT,
            reason                      TEXT,
            source                      TEXT NOT NULL DEFAULT 'agent'
                                        CHECK (source IN ('user', 'agent', 'system')),
            snapshot_json               TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(snapshot_json)),
            idempotency_key             TEXT NOT NULL UNIQUE,
            created_at                  TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at                  TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_savings_automations_status
            ON savings_automations(status);

        CREATE INDEX IF NOT EXISTS idx_savings_automations_goal
            ON savings_automations(goal_id);

        CREATE TRIGGER IF NOT EXISTS savings_automations_touch_updated_at
        AFTER UPDATE ON savings_automations
        FOR EACH ROW
        BEGIN
            UPDATE savings_automations
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_savings_automations_{op}"')
    _create_sync_changelog_trigger_set(conn, "savings_automations")


def _apply_transaction_dispute_workflows_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS transaction_dispute_workflows (
            id                       TEXT PRIMARY KEY,
            transaction_id           TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
            duplicate_transaction_id TEXT REFERENCES transactions(id) ON DELETE SET NULL,
            account_id               TEXT REFERENCES accounts(id) ON DELETE SET NULL,
            status                   TEXT NOT NULL DEFAULT 'active'
                                     CHECK (status IN ('active', 'submitted', 'resolved', 'cancelled')),
            dispute_reason           TEXT NOT NULL
                                     CHECK (dispute_reason IN (
                                         'duplicate_charge',
                                         'unrecognized_merchant',
                                         'incorrect_amount',
                                         'unauthorized',
                                         'other'
                                     )),
            amount_cents             INTEGER NOT NULL CHECK (amount_cents > 0),
            merchant_name            TEXT NOT NULL,
            transaction_date         TEXT NOT NULL,
            duplicate_date           TEXT,
            note                     TEXT,
            source                   TEXT NOT NULL DEFAULT 'agent'
                                     CHECK (source IN ('user', 'agent', 'system')),
            snapshot_json            TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(snapshot_json)),
            idempotency_key          TEXT NOT NULL UNIQUE,
            created_at               TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at               TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_transaction_dispute_workflows_status
            ON transaction_dispute_workflows(status);

        CREATE INDEX IF NOT EXISTS idx_transaction_dispute_workflows_transaction
            ON transaction_dispute_workflows(transaction_id);

        CREATE TRIGGER IF NOT EXISTS transaction_dispute_workflows_touch_updated_at
        AFTER UPDATE ON transaction_dispute_workflows
        FOR EACH ROW
        BEGIN
            UPDATE transaction_dispute_workflows
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transaction_dispute_workflows_{op}"')
    _create_sync_changelog_trigger_set(conn, "transaction_dispute_workflows")


def _apply_debt_balance_portions_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS debt_balance_portions (
            id                    TEXT PRIMARY KEY,
            account_id            TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
            label                 TEXT NOT NULL,
            portion_type          TEXT NOT NULL DEFAULT 'installment'
                                  CHECK (portion_type IN (
                                      'purchase',
                                      'installment',
                                      'balance_transfer',
                                      'cash_advance',
                                      'promotional',
                                      'fee',
                                      'other'
                                  )),
            principal_cents       INTEGER NOT NULL CHECK (principal_cents >= 0),
            apr_pct               REAL CHECK (apr_pct IS NULL OR apr_pct >= 0),
            monthly_payment_cents INTEGER CHECK (
                                      monthly_payment_cents IS NULL
                                      OR monthly_payment_cents >= 0
                                  ),
            start_date            TEXT,
            promo_end_date        TEXT,
            source                TEXT NOT NULL DEFAULT 'manual'
                                  CHECK (source IN ('manual', 'statement', 'import', 'agent')),
            is_active             INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
            notes                 TEXT,
            created_at            TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at            TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_debt_balance_portions_account_active
            ON debt_balance_portions(account_id, is_active);

        CREATE INDEX IF NOT EXISTS idx_debt_balance_portions_active_updated
            ON debt_balance_portions(is_active, updated_at);

        CREATE TRIGGER IF NOT EXISTS debt_balance_portions_touch_updated_at
        AFTER UPDATE ON debt_balance_portions
        FOR EACH ROW
        BEGIN
            UPDATE debt_balance_portions
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_debt_balance_portions_{op}"')
    _create_sync_changelog_trigger_set(conn, "debt_balance_portions")

def _apply_ledger_batches_migration(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS ledger_batches (
            id TEXT PRIMARY KEY,
            op TEXT NOT NULL,
            surface TEXT NOT NULL DEFAULT 'cli',
            actor TEXT NOT NULL DEFAULT 'agent' CHECK (actor IN ('user', 'agent', 'system')),
            reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
            selector_json TEXT NOT NULL DEFAULT '{}',
            plan_hash TEXT NOT NULL,
            rows_changed INTEGER NOT NULL DEFAULT 0 CHECK (rows_changed >= 0),
            backup_path TEXT,
            status TEXT NOT NULL DEFAULT 'committed' CHECK (status IN ('committed', 'undone')),
            undone_by TEXT REFERENCES ledger_batches(id),
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS ledger_batch_rows (
            id TEXT PRIMARY KEY,
            batch_id TEXT NOT NULL REFERENCES ledger_batches(id) ON DELETE CASCADE,
            table_name TEXT NOT NULL,
            row_pk TEXT NOT NULL,
            old_json TEXT,
            new_json TEXT,
            seq INTEGER NOT NULL DEFAULT 0,
            UNIQUE(batch_id, table_name, row_pk)
        );

        CREATE INDEX IF NOT EXISTS idx_ledger_batches_op_created
            ON ledger_batches(op, created_at);
        CREATE INDEX IF NOT EXISTS idx_ledger_batch_rows_batch
            ON ledger_batch_rows(batch_id);
        CREATE INDEX IF NOT EXISTS idx_ledger_batch_rows_batch_seq
            ON ledger_batch_rows(batch_id, seq);
        """
    )
    if not _table_exists(conn, "_sync_changelog"):
        return
    for table_name in ("ledger_batches", "ledger_batch_rows"):
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)


def _apply_transfer_links_migration(conn: sqlite3.Connection) -> None:
    """Migration 082: replicated transfer_links table + sync triggers."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS transfer_links (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL CHECK (kind IN ('own_account', 'card_payment', 'processor_payout', 'wallet_funding')),
            status TEXT NOT NULL CHECK (status IN ('matched', 'review', 'rejected')),
            leg_a_txn_id TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
            leg_b_txn_id TEXT REFERENCES transactions(id) ON DELETE CASCADE,
            external_ref TEXT,
            amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
            evidence TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(evidence)),
            rule_id TEXT,
            created_by TEXT NOT NULL DEFAULT 'detector' CHECK (created_by IN ('detector', 'agent', 'user')),
            batch_id TEXT,
            created_at TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_transfer_links_leg_a
            ON transfer_links(leg_a_txn_id);
        CREATE INDEX IF NOT EXISTS idx_transfer_links_leg_b
            ON transfer_links(leg_b_txn_id);
        CREATE INDEX IF NOT EXISTS idx_transfer_links_status_kind
            ON transfer_links(status, kind);
        CREATE INDEX IF NOT EXISTS idx_transfer_links_external_ref
            ON transfer_links(external_ref);

        CREATE TRIGGER IF NOT EXISTS transfer_links_touch_updated_at
        AFTER UPDATE ON transfer_links
        FOR EACH ROW
        BEGIN
            UPDATE transfer_links
               SET updated_at = datetime('now')
             WHERE id = NEW.id;
        END;
        """
    )
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transfer_links_{op}"')
    _create_sync_changelog_trigger_set(conn, "transfer_links")


def _apply_dedup_pair_decisions_migration(conn: sqlite3.Connection) -> None:
    """Migration 083: replicated canonical dedup decisions + sync triggers."""
    conn.executescript(
        (_migration_dir() / "083_dedup_pair_decisions.sql").read_text(encoding="utf-8")
    )
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_dedup_pair_decisions_{op}"')
    _create_sync_changelog_trigger_set(conn, "dedup_pair_decisions")


def _ensure_ruling_category_source(conn: sqlite3.Connection) -> None:
    """Allow transactions.category_source='ruling' (written by rulings apply)."""
    if not _table_exists(conn, "transactions"):
        return
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='transactions'"
    ).fetchone()
    if row is None:
        return
    sql = str(row["sql"] if isinstance(row, sqlite3.Row) else row[0] or "")
    if "'ruling'" in sql or '"ruling"' in sql:
        return
    marker = sql.find("category_source")
    if marker < 0:
        return
    in_pos = sql.find("IN (", marker)
    if in_pos < 0:
        return
    new_sql = sql[: in_pos + 4] + "'ruling', " + sql[in_pos + 4 :]
    new_sql = re.sub(
        r'^CREATE TABLE(?:\s+IF NOT EXISTS)?\s+(?:"transactions"|transactions|\[transactions\])',
        'CREATE TABLE "transactions_rulings_new"',
        new_sql,
        count=1,
    )
    if "transactions_rulings_new" not in new_sql:
        return
    columns = [str(r["name"]) for r in conn.execute("PRAGMA table_info(transactions)").fetchall()]
    if not columns:
        return
    dependent_sql = [
        str(r["sql"] if isinstance(r, sqlite3.Row) else r[0])
        for r in conn.execute(
            "SELECT sql FROM sqlite_master WHERE tbl_name='transactions' "
            "AND type IN ('index','trigger') AND sql IS NOT NULL"
        ).fetchall()
    ]
    col_list = ", ".join(f'"{c}"' for c in columns)
    if getattr(conn, "in_transaction", False):
        conn.commit()
    conn.execute("PRAGMA foreign_keys=OFF")
    try:
        conn.execute('DROP TABLE IF EXISTS "transactions_rulings_new"')
        conn.execute(new_sql)
        conn.execute(
            f'INSERT INTO "transactions_rulings_new" (rowid, {col_list}) SELECT rowid, {col_list} FROM "transactions"'
        )
        conn.execute('DROP TABLE "transactions"')
        conn.execute('ALTER TABLE "transactions_rulings_new" RENAME TO "transactions"')
        for stmt in dependent_sql:
            try:
                conn.execute(stmt)
            except sqlite3.Error:
                # Indexes/triggers that already exist under the new table are fine.
                pass
        if _table_exists(conn, "txn_fts"):
            conn.execute("INSERT INTO txn_fts(txn_fts) VALUES('rebuild')")
    except BaseException:
        if getattr(conn, "in_transaction", False):
            conn.rollback()
        conn.execute("PRAGMA foreign_keys=ON")
        raise
    conn.commit()
    conn.execute("PRAGMA foreign_keys=ON")
    fk_row = conn.execute("PRAGMA foreign_keys").fetchone()
    assert fk_row is not None and fk_row[0] == 1, "foreign_keys must be ON after ruling migration"
    assert not conn.in_transaction, "ruling migration must not leave an open transaction"


def _apply_rulings_migration(conn: sqlite3.Connection) -> None:
    """Migration 081: replicated rulings + ruling_applications tables + sync triggers."""
    conn.executescript((_migration_dir() / "081_rulings.sql").read_text(encoding="utf-8"))
    _ensure_ruling_category_source(conn)
    if not _table_exists(conn, "_sync_changelog"):
        return
    for table_name in ("rulings", "ruling_applications"):
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)


def _apply_tax_profile_migration(conn: sqlite3.Connection) -> None:
    """Migration 090: replicated tax_profile fact store + sync triggers."""
    conn.executescript((_migration_dir() / "090_tax_profile.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_tax_profile_{op}"')
    _create_sync_changelog_trigger_set(conn, "tax_profile")


def _apply_tax_config_to_profile_migration(conn: sqlite3.Connection) -> None:
    """Migration 091: idempotent tax_config -> tax_profile needs_reconfirm copy."""
    if not _table_exists(conn, "tax_profile"):
        _apply_tax_profile_migration(conn)
    if not _table_exists(conn, "tax_config"):
        return
    conn.executescript((_migration_dir() / "091_tax_config_to_profile.sql").read_text(encoding="utf-8"))


_TAX_SOURCES_TABLES: tuple[str, ...] = (
    "tax_sources",
    "tax_source_accounts",
    "tax_source_evidence",
    "tax_source_candidates",
)


def _apply_tax_sources_migration(conn: sqlite3.Connection) -> None:
    """Migration 092: replicated tax source inventory tables + sync triggers."""
    conn.executescript((_migration_dir() / "092_tax_sources.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for table_name in _TAX_SOURCES_TABLES:
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)


def _apply_tax_payments_migration(conn: sqlite3.Connection) -> None:
    """Migration 095: replicated tax_payments table + sync triggers."""
    conn.executescript((_migration_dir() / "095_tax_payments.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_tax_payments_{op}"')
    _create_sync_changelog_trigger_set(conn, "tax_payments")


def _apply_tax_adjustments_migration(conn: sqlite3.Connection) -> None:
    """Migration 093: replicated filing-only tax adjustments + sync triggers."""
    conn.executescript((_migration_dir() / "093_tax_adjustments.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_tax_adjustments_{op}"')
    _create_sync_changelog_trigger_set(conn, "tax_adjustments")


def _apply_tax_filing_snapshots_migration(conn: sqlite3.Connection) -> None:
    """Migration 094: replicated frozen filing snapshots + sync triggers."""
    conn.executescript((_migration_dir() / "094_tax_filing_snapshots.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_tax_filing_snapshots_{op}"')
    _create_sync_changelog_trigger_set(conn, "tax_filing_snapshots")


_TAX_PRIOR_YEAR_TABLES: tuple[str, ...] = (
    "tax_prior_returns",
    "carryforwards",
)


def _apply_tax_prior_year_migration(conn: sqlite3.Connection) -> None:
    """Migration 096: replicated prior returns and carryforwards + sync triggers."""
    conn.executescript((_migration_dir() / "096_tax_prior_year.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for table_name in _TAX_PRIOR_YEAR_TABLES:
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)


_TAX_DOCUMENTS_TABLES: tuple[str, ...] = (
    "tax_documents",
    "tax_document_boxes",
    "tax_document_lines",
)


def _apply_tax_documents_migration(conn: sqlite3.Connection) -> None:
    """Migration 101: replicated tax document tables + sync triggers."""
    conn.executescript((_migration_dir() / "101_tax_documents.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for table_name in _TAX_DOCUMENTS_TABLES:
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)


def _ensure_agent_artifacts_schema(conn: sqlite3.Connection) -> None:
    """Ensure migration 110's byte index and reference guard, even at schema head."""
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='trigger' "
        "AND name='agent_artifacts_restrict_referenced_delete'"
    ).fetchone():
        return
    conn.executescript((_migration_dir() / "110_agent_artifacts.sql").read_text(encoding="utf-8"))


def _apply_agent_artifacts_migration(conn: sqlite3.Connection) -> None:
    """Migration 110: portable artifact byte index, integrity and sync triggers."""
    _ensure_agent_artifacts_schema(conn)
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_agent_artifacts_{op}"')
    _create_sync_changelog_trigger_set(conn, "agent_artifacts")


def _apply_transaction_evidence_migration(conn: sqlite3.Connection) -> None:
    """Migration 118: receipt-to-transaction links, the artifact delete guard, and sync triggers."""
    conn.executescript((_migration_dir() / "118_transaction_evidence.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transaction_evidence_{op}"')
    _create_sync_changelog_trigger_set(conn, "transaction_evidence")

def _apply_tax_closeouts_migration(conn: sqlite3.Connection) -> None:
    """Migration 097: replicated tax_closeouts table + sync triggers."""
    conn.executescript((_migration_dir() / "097_tax_closeouts.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_tax_closeouts_{op}"')
    _create_sync_changelog_trigger_set(conn, "tax_closeouts")


_TAX_REVIEW_GATE_TABLES: tuple[str, ...] = (
    "tax_reviews",
    "tax_review_items",
    "tax_review_dispositions",
    "tax_gate_events",
    "tax_policy_overrides",
)


def _apply_tax_review_gate_migration(conn: sqlite3.Connection) -> None:
    """Migration 113: replicated review-gate, disposition, gate-event, and policy-override tables + sync triggers."""
    conn.executescript((_migration_dir() / "113_tax_review_gate.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for table_name in _TAX_REVIEW_GATE_TABLES:
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)



_SPECIAL_MIGRATION_INVARIANTS = {
    68: ("user_strategy_preferences", _apply_user_strategy_preferences_migration),
    69: ("account_alert_rules", _apply_account_alert_rules_migration),
    70: ("contractor_tax_prep_flags", _apply_contractor_tax_prep_flags_migration),
    71: ("spending_freeze_flags", _apply_spending_freeze_flags_migration),
    72: ("card_paydown_flags", _apply_card_paydown_flags_migration),
    73: (
        "retirement_contribution_targets",
        _apply_retirement_contribution_targets_migration,
    ),
    74: ("hysa_transfer_flags", _apply_hysa_transfer_flags_migration),
    75: ("savings_automations", _apply_savings_automations_migration),
    76: ("transaction_dispute_workflows", _apply_transaction_dispute_workflows_migration),
    79: ("debt_balance_portions", _apply_debt_balance_portions_migration),
    80: ("ledger_batches", _apply_ledger_batches_migration),
    81: ("rulings", _apply_rulings_migration),
    82: ("transfer_links", _apply_transfer_links_migration),
    83: ("dedup_pair_decisions", _apply_dedup_pair_decisions_migration),
    90: ("tax_profile", _apply_tax_profile_migration),
    92: ("tax_sources", _apply_tax_sources_migration),
    93: ("tax_adjustments", _apply_tax_adjustments_migration),
    94: ("tax_filing_snapshots", _apply_tax_filing_snapshots_migration),
    95: ("tax_payments", _apply_tax_payments_migration),
    96: ("tax_prior_returns", _apply_tax_prior_year_migration),
    101: ("tax_documents", _apply_tax_documents_migration),
    110: ("agent_artifacts", _apply_agent_artifacts_migration),
    97: ("tax_closeouts", _apply_tax_closeouts_migration),
    113: ("tax_reviews", _apply_tax_review_gate_migration),
    118: ("transaction_evidence", _apply_transaction_evidence_migration),
}


def _apply_liability_intro_apr_end_date_migration(conn: sqlite3.Connection) -> None:
    if not _table_exists(conn, "liabilities"):
        return

    columns = {
        str(row["name"])
        for row in conn.execute("PRAGMA table_info(liabilities)").fetchall()
    }
    if "intro_apr_end_date" not in columns:
        conn.execute("ALTER TABLE liabilities ADD COLUMN intro_apr_end_date TEXT")

    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_liabilities_{op}"')
    _create_sync_changelog_trigger_set(conn, "liabilities")


def _apply_plaid_consent_expiration_migration(conn: sqlite3.Connection) -> None:
    if not _table_exists(conn, "plaid_items"):
        return

    columns = {
        str(row["name"])
        for row in conn.execute("PRAGMA table_info(plaid_items)").fetchall()
    }
    if "consent_expiration_time" not in columns:
        conn.execute("ALTER TABLE plaid_items ADD COLUMN consent_expiration_time TEXT")

    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_plaid_items_{op}"')
    _create_sync_changelog_trigger_set(conn, "plaid_items")


def _apply_data_origin_migration(conn: sqlite3.Connection) -> None:
    """Migration 085: explicit mileage/contractor origin + sync trigger regeneration."""
    for table_name in ("mileage_log", "contractors"):
        if not _table_exists(conn, table_name):
            continue
        if "data_origin" not in _table_columns(conn, table_name):
            conn.execute(
                f"ALTER TABLE {table_name} ADD COLUMN data_origin "
                "TEXT NOT NULL DEFAULT 'user' CHECK(data_origin IN ('user','seed','demo'))"
            )
        if not _table_exists(conn, "_sync_changelog"):
            continue
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        _create_sync_changelog_trigger_set(conn, table_name)


def _apply_plaid_days_requested_migration(conn: sqlite3.Connection) -> None:
    """Migration 102: preserve unknown legacy history windows and refresh sync triggers."""
    if not _table_exists(conn, "plaid_items"):
        return

    if "link_days_requested" not in _table_columns(conn, "plaid_items"):
        conn.execute("ALTER TABLE plaid_items ADD COLUMN link_days_requested INTEGER")

    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_plaid_items_{op}"')
    _create_sync_changelog_trigger_set(conn, "plaid_items")


def _apply_ruling_business_cents_migration(conn: sqlite3.Connection) -> None:
    """Migration 120: a ruling's exact business share in cents, and refreshed rulings sync triggers."""
    if not _table_exists(conn, "rulings"):
        return
    if "business_cents" not in _table_columns(conn, "rulings"):
        conn.executescript((_migration_dir() / "120_ruling_business_cents.sql").read_text(encoding="utf-8"))
    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_rulings_{op}"')
    _create_sync_changelog_trigger_set(conn, "rulings")


_IMPORT_BATCH_TIEOUT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("account_id", "TEXT"),
    ("section_key", "TEXT"),
    ("section_pages", "TEXT"),
    ("opening_balance_cents", "INTEGER"),
    ("tieout_method", "TEXT"),
    ("tieout_json", "TEXT"),
)


def _import_batches_hash_index_has_section_key(conn: sqlite3.Connection) -> bool:
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_import_batches_hash_backend'"
    ).fetchone()
    return row is not None and "section_key" in str(row["sql"] or "")


def _apply_import_batch_tieout_migration(conn: sqlite3.Connection) -> None:
    """Migration 100: import_batches tie-out columns, section-aware unique index, trigger regen."""
    if not _table_exists(conn, "import_batches"):
        return

    columns = _table_columns(conn, "import_batches")
    for column_name, column_type in _IMPORT_BATCH_TIEOUT_COLUMNS:
        if column_name not in columns:
            conn.execute(f"ALTER TABLE import_batches ADD COLUMN {column_name} {column_type}")

    conn.execute("DROP INDEX IF EXISTS idx_import_batches_hash_backend")
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_import_batches_hash_backend
            ON import_batches(file_hash_sha256, bank_parser, IFNULL(section_key, ''))
         WHERE file_hash_sha256 IS NOT NULL AND bank_parser IS NOT NULL
        """
    )

    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_import_batches_{op}"')
    _create_sync_changelog_trigger_set(conn, "import_batches")



_INACTIVE_REASON_COLUMN_DDL = (
    "ALTER TABLE transactions ADD COLUMN inactive_reason TEXT "
    "CHECK (inactive_reason IS NULL OR inactive_reason IN "
    "('user', 'dedup', 'split_parent', 'plaid_removed', 'stripe_legacy'))"
)


def _apply_inactive_reason_migration(conn: sqlite3.Connection) -> None:
    """Migration 084: transactions.inactive_reason + legacy backfill + trigger regen."""
    if not _table_exists(conn, "transactions"):
        return

    columns = {
        str(row["name"])
        for row in conn.execute("PRAGMA table_info(transactions)").fetchall()
    }
    if "inactive_reason" not in columns:
        conn.execute(_INACTIVE_REASON_COLUMN_DDL)

    if "is_active" in columns:
        if {"split_group_id", "parent_transaction_id"} <= columns:
            conn.execute(
                """
                UPDATE transactions
                   SET inactive_reason = 'split_parent'
                 WHERE is_active = 0
                   AND inactive_reason IS NULL
                   AND (
                        (split_group_id IS NOT NULL AND trim(split_group_id) != '')
                        OR EXISTS (
                            SELECT 1 FROM transactions child
                             WHERE child.parent_transaction_id = transactions.id
                        )
                   )
                """
            )
        if "notes" in columns:
            conn.execute(
                """
                UPDATE transactions
                   SET inactive_reason = 'dedup'
                 WHERE is_active = 0
                   AND inactive_reason IS NULL
                   AND (
                        notes LIKE '%cross-format-dedup:%'
                        OR notes LIKE '%same-source-dedup%'
                   )
                """
            )
            conn.execute(
                """
                UPDATE transactions
                   SET inactive_reason = 'stripe_legacy'
                 WHERE is_active = 0
                   AND inactive_reason IS NULL
                   AND (
                        notes LIKE '%stripe_payout_dedup%'
                        OR notes LIKE '%stripe-payout-dedup%'
                        OR notes LIKE '%Matched to Stripe payout%'
                        OR notes LIKE '%Deduped: Stripe payout%'
                   )
                """
            )

    if not _table_exists(conn, "_sync_changelog"):
        return
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transactions_{op}"')
    _create_sync_changelog_trigger_set(conn, "transactions")


def _apply_ai_log_token_tracking(conn: sqlite3.Connection) -> None:
    table_row = conn.execute(
        """
        SELECT 1
        FROM sqlite_master
        WHERE type = 'table' AND name = 'ai_categorization_log'
        """
    ).fetchone()
    if table_row is None:
        conn.executescript(
            """
            CREATE TABLE ai_categorization_log (
                id              TEXT PRIMARY KEY,
                batch_id        TEXT NOT NULL,
                transaction_id  TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
                provider        TEXT NOT NULL,
                model           TEXT NOT NULL,
                category_name   TEXT,
                use_type        TEXT,
                confidence      REAL,
                reasoning       TEXT,
                prompt_hash     TEXT,
                created_at      TEXT NOT NULL DEFAULT (datetime('now')),
                input_tokens    INTEGER NOT NULL DEFAULT 0,
                output_tokens   INTEGER NOT NULL DEFAULT 0,
                elapsed_ms      INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_ai_log_batch ON ai_categorization_log(batch_id);
            CREATE INDEX IF NOT EXISTS idx_ai_log_txn ON ai_categorization_log(transaction_id);
            """
        )
        return

    columns = {
        str(row["name"])
        for row in conn.execute("PRAGMA table_info(ai_categorization_log)").fetchall()
    }
    for column_name, column_def in _AI_LOG_NEW_COLUMNS.items():
        if column_name in columns:
            continue
        conn.execute(
            f"ALTER TABLE ai_categorization_log ADD COLUMN {column_name} {column_def}"
        )


def _apply_bot_sessions(conn: sqlite3.Connection) -> None:
    """Create bot_sessions table and add bot_session_id columns."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS bot_sessions (
            session_id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL DEFAULT (datetime('now')),
            ended_at TEXT,
            end_reason TEXT CHECK (end_reason IN ('idle', 'reset', 'restart')),
            last_activity_at TEXT NOT NULL DEFAULT (datetime('now')),
            message_count INTEGER DEFAULT 0,
            request_count INTEGER DEFAULT 0,
            total_cost REAL DEFAULT 0.0
        );
        CREATE INDEX IF NOT EXISTS idx_bot_sessions_started ON bot_sessions(started_at);
        CREATE INDEX IF NOT EXISTS idx_bot_sessions_ended ON bot_sessions(ended_at);
        """
    )

    for table, column_spec in _BOT_SESSION_COLUMNS.items():
        table_name = _validate_sqlite_identifier(table)
        column_name = _validate_sqlite_identifier(column_spec.split()[0])
        quoted_table_name = _quote_sqlite_identifier(table_name)
        columns = {
            str(row["name"])
            for row in conn.execute(f"PRAGMA table_info({quoted_table_name})").fetchall()
        }
        if column_name in columns:
            continue
        conn.execute(f"ALTER TABLE {quoted_table_name} ADD COLUMN {column_spec}")

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_bot_chat_messages_session ON bot_chat_messages(bot_session_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_bot_requests_session ON bot_requests(bot_session_id)"
    )


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        """
        SELECT 1
        FROM sqlite_master
        WHERE type = 'table' AND name = ?
        """,
        (table_name,),
    ).fetchone()
    return row is not None


def _apply_cost_backfill(conn: sqlite3.Connection) -> None:
    from .cost_tracking import estimate_ai_cost_usd6

    if not _table_exists(conn, "cost_ledger"):
        return

    if _table_exists(conn, "bot_requests"):
        conn.execute(
            """
            INSERT OR IGNORE INTO cost_ledger (
                provider,
                operation,
                cost_usd6,
                input_tokens,
                output_tokens,
                cache_creation_tokens,
                cache_read_tokens,
                model,
                request_id,
                is_estimated,
                idempotency_key,
                created_at
            )
            SELECT
                'claude',
                'chat',
                CAST(ROUND(estimated_cost * 1000000) AS INTEGER),
                input_tokens,
                output_tokens,
                cache_creation_tokens,
                cache_read_tokens,
                model,
                request_id,
                0,
                'backfill_bot_' || request_id,
                created_at
            FROM bot_requests
            WHERE COALESCE(estimated_cost, 0) > 0
            """
        )

    if not _table_exists(conn, "ai_categorization_log"):
        return

    rows = conn.execute(
        """
        SELECT
            batch_id,
            MIN(provider) AS provider,
            MIN(model) AS model,
            MAX(input_tokens) AS input_tokens,
            MAX(output_tokens) AS output_tokens,
            MIN(created_at) AS created_at
        FROM ai_categorization_log
        WHERE COALESCE(input_tokens, 0) > 0
           OR COALESCE(output_tokens, 0) > 0
        GROUP BY batch_id
        """
    ).fetchall()

    if not rows:
        return

    payload: list[tuple[object, ...]] = []
    for row in rows:
        provider = str(row["provider"] or "").strip().lower()
        model = str(row["model"] or "").strip() or None
        input_tokens = int(row["input_tokens"] or 0)
        output_tokens = int(row["output_tokens"] or 0)
        cost_usd6 = estimate_ai_cost_usd6(
            provider,
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )
        if cost_usd6 <= 0:
            continue
        payload.append(
            (
                provider,
                "categorize",
                cost_usd6,
                input_tokens,
                output_tokens,
                model,
                f"backfill_aicat_{row['batch_id']}",
                row["created_at"],
            )
        )

    if not payload:
        return

    conn.executemany(
        """
        INSERT OR IGNORE INTO cost_ledger (
            provider,
            operation,
            cost_usd6,
            input_tokens,
            output_tokens,
            model,
            is_estimated,
            idempotency_key,
            created_at
        ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)
        """,
        payload,
    )


def query_all(conn: sqlite3.Connection, sql: str, params: tuple | None = None) -> list[sqlite3.Row]:
    cursor = conn.execute(sql, params or ())
    return cursor.fetchall()


def query_one(conn: sqlite3.Connection, sql: str, params: tuple | None = None) -> sqlite3.Row | None:
    cursor = conn.execute(sql, params or ())
    return cursor.fetchone()


_SQLITE_SIBLING_SUFFIXES = ("-wal", "-shm", "-journal")


def private_ledger_file(path: Path) -> Path:
    """Make ``path`` an owner-only (0600) ledger file, creating it empty when absent.

    The one rule for every writer of a ledger or a copy of one (``connect``, backup copies, restore,
    replica restore and archive): the file is private before data lands in it. SQLite creates
    ``-wal``/``-shm``/``-journal`` with the main file's mode; ones left at a wider mode by an older
    build are narrowed here, so ``connect`` fixes an existing ledger the next time it is opened.

    No descriptor is ever closed on a path a SQLite connection could hold: closing any descriptor on
    a file drops every POSIX lock this process holds on it, which would release the locks of
    connections already open on the ledger. An existing file is checked with ``stat`` and narrowed
    by path only when it is wider than 0600; a new one is made under a private name and linked in.
    """
    try:
        status = path.stat()
    except FileNotFoundError:
        _create_private_file(path)
    else:
        _narrow_private(path, status, 0o600)
    for suffix in _SQLITE_SIBLING_SUFFIXES:
        sibling = path.with_name(path.name + suffix)
        try:
            sibling_status = sibling.stat()
        except FileNotFoundError:
            continue
        _narrow_private(sibling, sibling_status, 0o600, ledger=path)
    return path


def _create_private_file(path: Path) -> None:
    """Create ``path`` empty and 0600; its only descriptor is closed before the path exists."""
    staged = path.with_name(f".{path.name}.{uuid.uuid4().hex}.new")
    os.close(os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
    try:
        os.link(staged, path)
    except FileExistsError:
        # Another opener created it first; treat it as any existing ledger.
        _narrow_private(path, path.stat(), 0o600)
    finally:
        os.unlink(staged)


_UNNARROWABLE_REPORTED: set[Path] = set()


def _narrow_private(path: Path, status: os.stat_result, mode: int, *, ledger: Path | None = None) -> None:
    """Narrow ``path`` to ``mode`` when it is wider and this process owns it on a writable filesystem.

    A file or directory the program does not own, or one on a read-only filesystem, is used as it
    is; it is reported once per process instead of failing the open. A ledger's ``-wal``/``-shm``/``-journal``
    (``ledger`` is its main file) take the main file's mode, so they share its one report.
    """
    if not status.st_mode & 0o077:
        return
    read_only_fs = bool(os.statvfs(path).f_flag & os.ST_RDONLY)
    if status.st_uid == os.geteuid() and not read_only_fs:
        os.chmod(path, mode)
        return
    reported_as = ledger or path
    if reported_as not in _UNNARROWABLE_REPORTED:
        _UNNARROWABLE_REPORTED.add(reported_as)
        log.warning(
            "Ledger path %s is mode %o and cannot be narrowed to %o (owner uid %d, this uid %d, "
            "read-only filesystem: %s); opening it as it is",
            path,
            status.st_mode & 0o777,
            mode,
            status.st_uid,
            os.geteuid(),
            read_only_fs,
        )


def private_dir(path: Path) -> Path:
    """Create (with parents, 0700) a directory the program owns, or narrow it to 0700 when wider."""
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    _narrow_private(path, path.stat(), 0o700)
    return path


def _default_backup_dir(source_db_path: Path) -> Path:
    return source_db_path.parent / "backups"


def _backup_retention_count() -> int:
    raw = str(os.getenv(BACKUP_RETENTION_ENV) or "").strip()
    if not raw:
        return DEFAULT_BACKUP_RETENTION_COUNT
    try:
        return max(int(raw), 0)
    except ValueError:
        return DEFAULT_BACKUP_RETENTION_COUNT


def _generated_backup_pattern(source_db_path: Path) -> re.Pattern[str]:
    stem = re.escape(source_db_path.stem)
    suffix = re.escape(source_db_path.suffix or ".db")
    return re.compile(rf"^{stem}_backup_\d{{8}}_\d{{6}}(?:_\d+)?{suffix}$")


def _delete_backup_artifacts(path: Path) -> None:
    related = (
        path,
        path.with_name(f"{path.name}-shm"),
        path.with_name(f"{path.name}-wal"),
    )
    for candidate in related:
        try:
            candidate.unlink()
        except FileNotFoundError:
            continue


def _prune_generated_backups(source_db_path: Path, backup_dir: Path) -> None:
    keep_count = _backup_retention_count()
    if keep_count <= 0 or not backup_dir.exists():
        return

    pattern = _generated_backup_pattern(source_db_path)
    backups = sorted(
        path
        for path in backup_dir.iterdir()
        if path.is_file() and pattern.match(path.name)
    )
    for path in backups[:-keep_count]:
        _delete_backup_artifacts(path)


def _resolve_backup_target_path(source_db_path: Path, destination: Path | None = None) -> Path:
    source_db_path = source_db_path.expanduser().resolve()
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    default_name = f"{source_db_path.stem}_backup_{timestamp}{source_db_path.suffix or '.db'}"

    if destination is None:
        target = private_dir(_default_backup_dir(source_db_path)) / default_name
    else:
        resolved = destination.expanduser().resolve()
        # If destination is an existing directory, or a path without a suffix,
        # treat it as a target directory and generate a timestamped filename.
        if resolved.is_dir() or not resolved.suffix:
            target = resolved / default_name
        else:
            target = resolved

    if not target.exists():
        return target

    base = target.with_suffix("")
    suffix = target.suffix
    counter = 1
    candidate = Path(f"{base}_{counter}{suffix}")
    while candidate.exists():
        counter += 1
        candidate = Path(f"{base}_{counter}{suffix}")
    return candidate


def backup_database(
    *,
    conn: sqlite3.Connection | None = None,
    db_path: Path | None = None,
    destination: Path | None = None,
) -> Path:
    source_db_path = db_path
    if source_db_path is None and conn is not None:
        source_db_path = _connected_main_db_path(conn)
    source_db_path = (source_db_path or get_db_path()).expanduser().resolve()
    source_db_path.parent.mkdir(parents=True, exist_ok=True)
    if not source_db_path.exists():
        raise FileNotFoundError(f"Database not found: {source_db_path}")
    if conn is None:
        # Read through SQLite, never a raw descriptor (closing one drops this process's locks on the
        # ledger); the backup API also takes committed WAL content the main file alone lacks.
        source_conn = connect(source_db_path)
        try:
            return backup_database(conn=source_conn, db_path=source_db_path, destination=destination)
        finally:
            source_conn.close()

    backup_path = _resolve_backup_target_path(source_db_path, destination=destination)
    backup_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_ledger_file(backup_path)

    encryption_mode = db_encryption_mode()
    if encryption_mode == "off":
        backup_path = Path(_backup_sqlite_connection_to_path(conn, str(backup_path)))
    else:
        source_user_id = _resolve_connection_user_id(source_db_path)
        backup_path = Path(
            _backup_sqlite_connection_to_path(
                conn,
                str(backup_path),
                encrypted_user_id=source_user_id,
            )
        )

    default_backup_dir = _default_backup_dir(source_db_path)
    if backup_path.parent == default_backup_dir:
        _prune_generated_backups(source_db_path, default_backup_dir)

    return backup_path


def _backup_sqlite_connection_to_path(
    conn: sqlite3.Connection,
    target_path: str,
    *,
    encrypted_user_id: str | None = None,
) -> str:
    if encrypted_user_id is None:
        with closing(sqlite3.connect(str(target_path))) as backup_conn, backup_conn:
            conn.backup(backup_conn)
            backup_conn.commit()
        return str(target_path)

    with closing(
        open_encrypted_connection(
            Path(target_path),
            user_id=encrypted_user_id,
            check_same_thread=True,
        )
    ) as backup_conn, backup_conn:
        conn.backup(backup_conn)
        backup_conn.commit()
    return str(target_path)


def reset_plaid_sync_metadata(conn: sqlite3.Connection) -> int:
    columns = {
        str(row["name"])
        for row in conn.execute("PRAGMA table_info(plaid_items)").fetchall()
    }
    if not columns:
        return 0

    reset_columns = [
        column
        for column in (
            "sync_cursor",
            "last_sync_at",
            "last_balance_refresh_at",
            "last_liabilities_fetch_at",
            "last_investment_sync_at",
        )
        if column in columns
    ]
    if not reset_columns:
        return 0

    for column in reset_columns:
        if column not in _PLAID_RESET_ALLOWED:
            raise ValueError(f"Cannot reset unauthorized column: {column}")

    assignments = ", ".join(f"{column} = NULL" for column in reset_columns)
    cursor = conn.execute(
        f"""
        UPDATE plaid_items
           SET {assignments},
               updated_at = datetime('now')
        """
    )
    return int(cursor.rowcount or 0)


def _delete_all_rows(conn: sqlite3.Connection, table_name: str) -> sqlite3.Cursor:
    return conn.execute(f"DELETE FROM {_quote_sqlite_identifier(table_name)}")


def wipe_runtime_data(
    conn: sqlite3.Connection,
    *,
    preserve_plaid_items: bool = True,
    full: bool = False,
) -> dict[str, int]:
    report: dict[str, int] = {}
    if full:
        conn.execute("PRAGMA foreign_keys = OFF")
        try:
            tables = [
                str(row["name"])
                for row in conn.execute(
                    """
                    SELECT name
                      FROM sqlite_master
                     WHERE type = 'table'
                       AND name NOT LIKE 'sqlite_%'
                     ORDER BY name
                    """
                ).fetchall()
            ]
            # agent_artifacts refuses deleting a sha256 that tax rows still reference
            # (migration 110 trigger), so it is wiped after every referencing table.
            for table in sorted(tables, key=lambda name: name == "agent_artifacts"):
                if table.startswith("txn_fts") or table in RESET_KEEP_TABLES:
                    continue
                if table == "categories":
                    cursor = conn.execute("DELETE FROM categories WHERE is_system = 0")
                    report[table] = int(cursor.rowcount or 0)
                    continue
                if table == "plaid_items":
                    if preserve_plaid_items:
                        report["plaid_items_reset"] = reset_plaid_sync_metadata(conn)
                    else:
                        cursor = conn.execute("DELETE FROM plaid_items")
                        report["plaid_items_deleted"] = int(cursor.rowcount or 0)
                    continue
                cursor = _delete_all_rows(conn, table)
                report[table] = int(cursor.rowcount or 0)
        finally:
            if conn.in_transaction:
                conn.commit()
            conn.execute("PRAGMA foreign_keys = ON")
        return report

    # Account-scoped tax evidence goes with its accounts. Its FK is ON DELETE SET NULL,
    # so deleting accounts first would turn it into source-level evidence and could
    # roll a source up to complete_* without per-account coverage.
    cursor = conn.execute("DELETE FROM tax_source_evidence WHERE account_id IS NOT NULL")
    report["tax_source_evidence"] = int(cursor.rowcount or 0)

    for table in RUNTIME_RESET_TABLES:
        cursor = _delete_all_rows(conn, table)
        report[table] = int(cursor.rowcount or 0)

    if preserve_plaid_items:
        report["plaid_items_reset"] = reset_plaid_sync_metadata(conn)
    else:
        cursor = conn.execute("DELETE FROM plaid_items")
        report["plaid_items_deleted"] = int(cursor.rowcount or 0)

    if full:
        for table in PREFERENCE_TABLES:
            cursor = _delete_all_rows(conn, table)
            report[table] = int(cursor.rowcount or 0)

    return report
