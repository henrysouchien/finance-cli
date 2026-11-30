"""Cross-format transaction deduplication helpers."""

from __future__ import annotations

import json
import hashlib
import logging
import re
import sqlite3
import time
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date as _date
from typing import Any

from .categorizer import normalize_description
from .models import normalize_date
from .transaction_heuristics import (
    POSSIBLE_MULTI_PASSENGER_TRAVEL_FLAG,
    duplicate_charge_review_flags,
)

logger = logging.getLogger(__name__)

SOURCE_PRIORITY: dict[str, int] = {
    "manual": 0,
    "csv_import": 1,
    "schwab": 2,
    "stripe": 3,
    "plaid": 4,
    "pdf_import": 5,
}

SETTINGS_KEY_DEDUP_CONFIG = "dedup.config"


@dataclass(frozen=True)
class DedupMatch:
    keep_id: str
    remove_id: str
    sources: tuple[str, str]
    date: str
    amount_cents: int
    match_type: str
    tier: str = "likely"
    score: int = 0
    reasons: tuple[dict[str, Any], ...] = ()
    protections: tuple[str, ...] = ()
    date_diff_days: int = 0

    @property
    def keep(self) -> str:
        return self.keep_id

    @property
    def remove(self) -> str:
        return self.remove_id

    def as_dict(self) -> dict[str, object]:
        return {
            "keep_id": self.keep_id,
            "remove_id": self.remove_id,
            "keep": self.keep_id,
            "remove": self.remove_id,
            "keep_source": self.sources[0],
            "remove_source": self.sources[1],
            "date": self.date,
            "amount_cents": self.amount_cents,
            "match_type": self.match_type,
            "tier": self.tier,
            "score": self.score,
            "reasons": [dict(r) for r in self.reasons],
            "protections": list(self.protections),
            "date_diff_days": self.date_diff_days,
        }


@dataclass
class DedupReport:
    matches: list[DedupMatch]
    scan_count: int
    elapsed_ms: int = 0

    def as_dict(self) -> dict[str, object]:
        return {
            "scan_count": self.scan_count,
            "match_count": len(self.matches),
            "elapsed_ms": self.elapsed_ms,
            "matches": [match.as_dict() for match in self.matches],
        }


@dataclass
class SameSourceGroupRow:
    """Per-row detail within a same-source duplicate candidate group."""

    transaction_id: str
    date: str
    description: str
    amount_cents: int
    source: str
    created_at: str
    keep: bool

    def as_dict(self) -> dict[str, object]:
        return {
            "transaction_id": self.transaction_id,
            "date": self.date,
            "description": self.description,
            "amount_cents": self.amount_cents,
            "source": self.source,
            "created_at": self.created_at,
            "keep": self.keep,
        }


@dataclass
class SameSourceGroup:
    account_id: str
    institution_name: str
    card_ending: str
    date: str
    amount_cents: int
    normalized_desc: str
    count: int
    excess: int
    rows: list[SameSourceGroupRow]
    suspicion: str
    review_flags: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, object]:
        return {
            "account_id": self.account_id,
            "institution_name": self.institution_name,
            "card_ending": self.card_ending,
            "date": self.date,
            "amount_cents": self.amount_cents,
            "normalized_desc": self.normalized_desc,
            "count": self.count,
            "excess": self.excess,
            "rows": [row.as_dict() for row in self.rows],
            "suspicion": self.suspicion,
            "review_flags": list(self.review_flags),
        }


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    try:
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone() is not None
    except Exception:
        return False


def _keep_both_pairs(conn: sqlite3.Connection) -> set[tuple[str, str]]:
    if not _table_exists(conn, "dedup_pair_decisions"):
        return set()
    return {
        tuple(sorted((str(row["txn_a"]), str(row["txn_b"]))))
        for row in conn.execute(
            "SELECT txn_a, txn_b FROM dedup_pair_decisions WHERE decision = 'keep_both'"
        )
    }


def _default_dedup_config() -> dict[str, Any]:
    return {
        "date_lag_days": 2,
        "per_account": {},
        "min_desc_chars": 3,
        "review_amount_only_lag_days": 4,
        "source_priority": dict(SOURCE_PRIORITY),
    }


def _coerce_int(value: Any, default: int, *, lo: int, hi: int) -> int:
    try:
        out = int(value)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, out))


def load_dedup_config(conn: sqlite3.Connection) -> dict[str, Any]:
    config = _default_dedup_config()
    raw: Any = None
    if _table_exists(conn, "settings"):
        try:
            row = conn.execute(
                "SELECT value FROM settings WHERE key = ?", (SETTINGS_KEY_DEDUP_CONFIG,)
            ).fetchone()
        except Exception:
            row = None
        if row is not None:
            raw = row["value"] if hasattr(row, "keys") else row[0]  # type: ignore[index]
    if raw:
        try:
            stored = json.loads(str(raw))
        except Exception:
            stored = None
        if isinstance(stored, dict):
            if "date_lag_days" in stored:
                config["date_lag_days"] = _coerce_int(stored["date_lag_days"], 2, lo=0, hi=7)
            if "min_desc_chars" in stored:
                config["min_desc_chars"] = _coerce_int(stored["min_desc_chars"], 3, lo=1, hi=64)
            if "review_amount_only_lag_days" in stored:
                config["review_amount_only_lag_days"] = _coerce_int(
                    stored["review_amount_only_lag_days"], 4, lo=0, hi=31
                )
            if isinstance(stored.get("per_account"), dict):
                per: dict[str, Any] = {}
                for acct, entry in stored["per_account"].items():
                    if isinstance(entry, dict):
                        cleaned: dict[str, Any] = {}
                        if "date_lag_days" in entry:
                            cleaned["date_lag_days"] = _coerce_int(entry["date_lag_days"], config["date_lag_days"], lo=0, hi=7)  # type: ignore[arg-type]
                        if "min_desc_chars" in entry:
                            cleaned["min_desc_chars"] = _coerce_int(entry["min_desc_chars"], config["min_desc_chars"], lo=1, hi=64)  # type: ignore[arg-type]
                        if "review_amount_only_lag_days" in entry:
                            cleaned["review_amount_only_lag_days"] = _coerce_int(entry["review_amount_only_lag_days"], config["review_amount_only_lag_days"], lo=0, hi=31)  # type: ignore[arg-type]
                        per[str(acct)] = cleaned
                config["per_account"] = per
            if isinstance(stored.get("source_priority"), dict) and stored["source_priority"]:
                config["source_priority"] = {
                    str(k): int(v) for k, v in stored["source_priority"].items() if isinstance(v, (int, float))
                }
    return config


def _account_lags(config: dict[str, Any], account_id: str) -> tuple[int, int, int]:
    per = config.get("per_account") or {}
    entry = per.get(account_id) if isinstance(per, dict) else None
    entry = entry if isinstance(entry, dict) else {}
    return (
        int(entry.get("date_lag_days", config.get("date_lag_days", 2))),
        int(entry.get("min_desc_chars", config.get("min_desc_chars", 3))),
        int(entry.get("review_amount_only_lag_days", config.get("review_amount_only_lag_days", 4))),
    )


def set_dedup_config(
    conn: sqlite3.Connection,
    config_updates: dict[str, Any] | None = None,
    *,
    date_lag_days: int | None = None,
    min_desc_chars: int | None = None,
    review_amount_only_lag_days: int | None = None,
    account_id: str | None = None,
    per_account: dict[str, Any] | None = None,
    source_priority: dict[str, Any] | None = None,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    from .ledger_guard import STALE_PLAN, LedgerPlan, LedgerRowChange, canonical_mutation_envelope, commit_plan, preview_plan

    updates: dict[str, Any] = dict(config_updates or {})
    if date_lag_days is not None:
        updates["date_lag_days"] = date_lag_days
    if min_desc_chars is not None:
        updates["min_desc_chars"] = min_desc_chars
    if review_amount_only_lag_days is not None:
        updates["review_amount_only_lag_days"] = review_amount_only_lag_days
    if source_priority is not None:
        updates["source_priority"] = source_priority
    if per_account is not None:
        updates["per_account"] = per_account
    # Validate bounds (date_lag max 7 per spec)
    for key, val in list(updates.items()):
        if key == "date_lag_days" and (not isinstance(val, int) or isinstance(val, bool) or val < 0 or val > 7):
            raise ValueError("date_lag_days must be an integer between 0 and 7")
        if key == "min_desc_chars" and (not isinstance(val, int) or isinstance(val, bool) or val < 1):
            raise ValueError("min_desc_chars must be a positive integer")
        if key == "review_amount_only_lag_days" and (not isinstance(val, int) or isinstance(val, bool) or val < 0):
            raise ValueError("review_amount_only_lag_days must be a non-negative integer")
    acct_entry: dict[str, Any] = {}
    if account_id:
        for k in ("date_lag_days", "min_desc_chars", "review_amount_only_lag_days"):
            if k in updates:
                acct_entry[k] = updates.pop(k)
    current = load_dedup_config(conn)
    merged: dict[str, Any] = json.loads(json.dumps(current))
    if account_id:
        per = dict(merged.get("per_account") or {})
        entry = dict(per.get(str(account_id)) or {})
        entry.update(acct_entry)
        # also validate per-account lag bounds
        if "date_lag_days" in entry and (int(entry["date_lag_days"]) < 0 or int(entry["date_lag_days"]) > 7):
            raise ValueError("date_lag_days must be an integer between 0 and 7")
        per[str(account_id)] = entry
        merged["per_account"] = per
        if "per_account" in updates:
            merged["per_account"] = updates["per_account"]
        for k in ("source_priority",):
            if k in updates:
                merged[k] = updates[k]
    else:
        for k, v in updates.items():
            merged[k] = v
    # Read raw old setting
    old_value: Any = None
    old_row: dict[str, Any] | None = None
    if _table_exists(conn, "settings"):
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (SETTINGS_KEY_DEDUP_CONFIG,)).fetchone()
        if row is not None:
            old_value = row["value"] if hasattr(row, "keys") else row[0]  # type: ignore[index]
            old_row = {"key": SETTINGS_KEY_DEDUP_CONFIG, "value": old_value}
    new_value = json.dumps(merged, sort_keys=True)
    rows: list[Any] = []
    if merged != current or old_row is None:
        if old_row is None or str(old_value) != new_value:
            rows = [LedgerRowChange(table_name="settings", row_pk=SETTINGS_KEY_DEDUP_CONFIG, old=old_row, new={"key": SETTINGS_KEY_DEDUP_CONFIG, "value": new_value})]
    plan = LedgerPlan(
        op="dedup.config.set",
        selector={"key": SETTINGS_KEY_DEDUP_CONFIG, "account_id": account_id, "updates": updates, "account_updates": acct_entry},
        reason=reason,
        rows=rows,
    )
    parts = ["finance_cli dedup config set"]
    if account_id:
        parts.append(f"--account-id {account_id}")
    src = acct_entry if account_id else updates
    if "date_lag_days" in src:
        parts.append(f"--date-lag-days {src['date_lag_days']}")
    if "min_desc_chars" in src:
        parts.append(f"--min-desc-chars {src['min_desc_chars']}")
    if "review_amount_only_lag_days" in src:
        parts.append(f"--review-amount-only-lag-days {src['review_amount_only_lag_days']}")
    parts.append(f"--expect-plan {plan.hash}")
    parts.append("--commit")
    parts.append(f'--reason "{reason if reason and str(reason).strip() else "..."}"')
    next_command = " ".join(parts)
    if not commit:
        return preview_plan(plan, next_command=next_command, extra={"config": merged})
    if not reason or not str(reason).strip():
        raise ValueError("--reason is required for --commit (reason is required for ledger commit)")
    if not plan.rows:
        if expect_plan is not None and expect_plan != plan.hash:
            raise ValueError(STALE_PLAN)
        return canonical_mutation_envelope(dry_run=False, would_change=0, plan_hash=plan.hash, batch_id=None, backup_path=None, next_command=None, extra={"config": merged})
    return commit_plan(conn, plan, expect_plan=expect_plan, actor=actor, surface=surface, extra={"config": merged})


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    try:
        if hasattr(row, "keys"):
            return row[key] if key in row.keys() else default  # type: ignore[index]
        if isinstance(row, dict):
            return row.get(key, default)
    except Exception:
        return default
    return default


def _desc_tokens(norm: str) -> set[str]:
    return {t for t in re.split(r"[^a-z0-9]+", norm or "") if t}


def _description_signal(desc_a: str, desc_b: str, min_desc_chars: int) -> tuple[str, int]:
    norm_a = normalize_description(desc_a or "")
    norm_b = normalize_description(desc_b or "")
    if min(len(norm_a), len(norm_b)) < int(min_desc_chars):
        return "none", 0
    if norm_a == norm_b:
        return "exact", len(_desc_tokens(norm_a))
    if norm_a in norm_b or norm_b in norm_a:
        shared = _desc_tokens(norm_a) & _desc_tokens(norm_b)
        return "substring", len(shared)
    shared = {t for t in (_desc_tokens(norm_a) & _desc_tokens(norm_b)) if len(t) >= int(min_desc_chars)}
    if shared:
        return "token_overlap", len(shared)
    return "none", 0


def _has_classification_conflict(a: Any, b: Any) -> bool:
    a_user = str(_row_get(a, "category_source") or "") == "user"
    b_user = str(_row_get(b, "category_source") or "") == "user"
    if a_user and b_user:
        a_cat = _row_get(a, "category_id") or _row_get(a, "category")
        b_cat = _row_get(b, "category_id") or _row_get(b, "category")
        if a_cat and b_cat and str(a_cat) != str(b_cat):
            return True
    a_use, b_use = _row_get(a, "use_type"), _row_get(b, "use_type")
    if a_use and b_use and str(a_use) != str(b_use):
        # Only explicit differing use_type counts; both non-null is explicit state
        return True
    a_proj, b_proj = _row_get(a, "project_id"), _row_get(b, "project_id")
    if a_proj and b_proj and str(a_proj) != str(b_proj):
        return True
    return False


def _source_rank(source: object, priority: dict[str, int] | None = None) -> int:
    table = priority if priority is not None else SOURCE_PRIORITY
    return table.get(str(source or ""), 99)


def _descriptions_match(desc_a: str, desc_b: str, min_desc_chars: int = 3) -> str | None:
    signal, _shared = _description_signal(desc_a, desc_b, min_desc_chars)
    return signal if signal != "none" else None


def _has_meaningful_description(desc: str) -> bool:
    return len(normalize_description(desc or "")) >= 3


def _date_offset_days(date_a: str, date_b: str) -> int:
    """Absolute day difference between two ISO date strings.
    Returns 999 on parse failure to safely skip non-ISO dates."""
    try:
        return abs((_date.fromisoformat(date_a) - _date.fromisoformat(date_b)).days)
    except (ValueError, TypeError):
        return 999


def _pick_keeper(txn_a: Any, txn_b: Any, priority: dict[str, int] | None = None) -> tuple[Any, Any]:
    a_key = (_source_rank(_row_get(txn_a, "source"), priority), str(_row_get(txn_a, "id")))
    b_key = (_source_rank(_row_get(txn_b, "source"), priority), str(_row_get(txn_b, "id")))
    if a_key <= b_key:
        return txn_a, txn_b
    return txn_b, txn_a


def _same_source_review_flags(count: int, normalized_desc: str) -> tuple[str, ...]:
    return duplicate_charge_review_flags(count, normalized_desc)


def _same_source_suspicion(
    count: int,
    amount_cents: int,
    review_flags: tuple[str, ...] = (),
) -> str:
    abs_amount = abs(int(amount_cents))
    if POSSIBLE_MULTI_PASSENGER_TRAVEL_FLAG in review_flags:
        return "medium"
    if count == 2 and abs_amount > 1000:
        return "high"
    if count == 2 or abs_amount > 1000:
        return "medium"
    return "low"


def find_same_source_duplicates(
    conn: sqlite3.Connection,
    account_id: str | None = None,
    min_amount_cents: int = 0,
) -> list[SameSourceGroup]:
    alias_rows = conn.execute(
        "SELECT hash_account_id, canonical_id FROM account_aliases"
    ).fetchall()
    alias_map: dict[str, str] = {
        str(row["hash_account_id"]): str(row["canonical_id"])
        for row in alias_rows
    }
    reverse_aliases: dict[str, set[str]] = defaultdict(set)
    for hash_account_id, canonical_id in alias_map.items():
        reverse_aliases[canonical_id].add(hash_account_id)

    where = [
        "is_active = 1",
        "account_id IS NOT NULL",
        "source = 'csv_import'",
        "parent_transaction_id IS NULL",
    ]
    params: list[object] = []
    if account_id:
        canonical = alias_map.get(account_id, account_id)
        effective_ids = {account_id, canonical}
        effective_ids.update(reverse_aliases.get(canonical, set()))
        placeholders = ", ".join("?" for _ in sorted(effective_ids))
        where.append(f"account_id IN ({placeholders})")
        params.extend(sorted(effective_ids))

    rows = conn.execute(
        f"""
        SELECT id, account_id, date, amount_cents, description, source, created_at
          FROM transactions
         WHERE {' AND '.join(where)}
         ORDER BY account_id, date, amount_cents, description, created_at, id
        """,
        tuple(params),
    ).fetchall()

    account_ids = {str(row["account_id"]) for row in rows}
    resolved_account_ids = {alias_map.get(account_id_value, account_id_value) for account_id_value in account_ids}
    account_ids.update(resolved_account_ids)
    account_lookup: dict[str, sqlite3.Row] = {}
    if account_ids:
        placeholders = ", ".join("?" for _ in sorted(account_ids))
        account_rows = conn.execute(
            f"""
            SELECT id, institution_name, card_ending
              FROM accounts
             WHERE id IN ({placeholders})
            """,
            tuple(sorted(account_ids)),
        ).fetchall()
        account_lookup = {str(row["id"]): row for row in account_rows}

    grouped: dict[tuple[str, str, int], list[sqlite3.Row]] = defaultdict(list)
    for row in rows:
        resolved_account_id = alias_map.get(str(row["account_id"]), str(row["account_id"]))
        norm_date = normalize_date(str(row["date"]))
        key = (resolved_account_id, norm_date, int(row["amount_cents"]))
        grouped[key].append(row)

    threshold = max(0, int(min_amount_cents or 0))
    keep_both = _keep_both_pairs(conn)
    groups: list[SameSourceGroup] = []
    for (resolved_account_id, norm_date, amount_cents), bucket in grouped.items():
        if abs(amount_cents) < threshold:
            continue

        by_description: dict[str, list[sqlite3.Row]] = defaultdict(list)
        for row in bucket:
            by_description[normalize_description(str(row["description"] or ""))].append(row)

        compatible_groups: list[tuple[str, list[sqlite3.Row]]] = []
        for norm_desc, desc_rows in by_description.items():
            if len(desc_rows) <= 1:
                continue

            # A group must not imply a duplicate relationship explicitly rejected
            # by the user. Partition deterministically into compatible groups.
            partitions: list[list[sqlite3.Row]] = []
            for row in sorted(desc_rows, key=lambda r: (str(r["created_at"] or ""), str(r["id"]))):
                for partition in partitions:
                    if all(tuple(sorted((str(row["id"]), str(other["id"])))) not in keep_both for other in partition):
                        partition.append(row)
                        break
                else:
                    partitions.append([row])
            compatible_groups.extend((norm_desc, partition) for partition in partitions if len(partition) > 1)

        for norm_desc, ordered_rows in compatible_groups:
            if len(ordered_rows) <= 1:
                continue
            group_rows = [
                SameSourceGroupRow(
                    transaction_id=str(row["id"]),
                    date=str(row["date"]),
                    description=str(row["description"] or ""),
                    amount_cents=int(row["amount_cents"]),
                    source=str(row["source"] or ""),
                    created_at=str(row["created_at"] or ""),
                    keep=idx == 0,
                )
                for idx, row in enumerate(ordered_rows)
            ]

            account_row = account_lookup.get(resolved_account_id)
            if account_row is None and ordered_rows:
                account_row = account_lookup.get(str(ordered_rows[0]["account_id"]))

            review_flags = _same_source_review_flags(len(group_rows), norm_desc)
            groups.append(
                SameSourceGroup(
                    account_id=resolved_account_id,
                    institution_name=str(account_row["institution_name"] or "") if account_row else "",
                    card_ending=str(account_row["card_ending"] or "") if account_row else "",
                    date=norm_date,
                    amount_cents=amount_cents,
                    normalized_desc=norm_desc,
                    count=len(group_rows),
                    excess=len(group_rows) - 1,
                    rows=group_rows,
                    suspicion=_same_source_suspicion(len(group_rows), amount_cents, review_flags),
                    review_flags=review_flags,
                )
            )

    suspicion_rank = {"high": 0, "medium": 1, "low": 2}
    groups.sort(
        key=lambda group: (
            suspicion_rank.get(group.suspicion, 99),
            -abs(group.amount_cents),
            group.account_id,
            group.date,
            group.normalized_desc,
        )
    )
    return groups


def find_cross_format_duplicates(
    conn: sqlite3.Connection,
    account_id: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> DedupReport:
    started_at = time.perf_counter()
    config = load_dedup_config(conn)
    priority: dict[str, int] = dict(config.get("source_priority") or SOURCE_PRIORITY)
    alias_rows = conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall()
    alias_map: dict[str, str] = {str(row["hash_account_id"]): str(row["canonical_id"]) for row in alias_rows}
    reverse_aliases: dict[str, set[str]] = defaultdict(set)
    for hash_account_id, canonical_id in alias_map.items():
        reverse_aliases[canonical_id].add(hash_account_id)
    txn_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(transactions)").fetchall()} if _table_exists(conn, "transactions") else set()
    def _col(name: str) -> str:
        return name if name in txn_cols else f"NULL AS {name}"
    source_placeholders = ", ".join("?" for _ in priority)
    where = ["is_active = 1", "account_id IS NOT NULL", f"source IN ({source_placeholders})"]
    params: list[object] = list(priority.keys())
    if account_id:
        canonical = alias_map.get(account_id, account_id)
        effective_ids = {account_id, canonical}
        effective_ids.update(reverse_aliases.get(canonical, set()))
        placeholders = ", ".join("?" for _ in sorted(effective_ids))
        where.append(f"account_id IN ({placeholders})")
        params.extend(sorted(effective_ids))
    row_query = f"""
        SELECT id, account_id, date, amount_cents, description, source,
               {_col("category_id")}, {_col("category_source")}, {_col("use_type")},
               {_col("project_id")}, {_col("is_reviewed")}, {_col("notes")},
               {_col("split_group_id")}, {_col("parent_transaction_id")}, {_col("is_split")}, {_col("category")}
          FROM transactions WHERE {' AND '.join(where)}
         ORDER BY account_id, date, amount_cents, id
    """
    rows = conn.execute(row_query, tuple(params)).fetchall()
    norm_date_from = normalize_date(date_from) if date_from else None
    norm_date_to = normalize_date(date_to) if date_to else None
    prepared: list[dict[str, Any]] = []
    for row in rows:
        d = dict(row)
        norm_date = normalize_date(str(d.get("date") or ""))
        if norm_date_from and norm_date < norm_date_from:
            continue
        if norm_date_to and norm_date > norm_date_to:
            continue
        d["_norm_date"] = norm_date
        d["_resolved_account"] = alias_map.get(str(d.get("account_id")), str(d.get("account_id")))
        prepared.append(d)
    keep_both = _keep_both_pairs(conn)
    all_ids = [str(d["id"]) for d in prepared]
    split_parents: set[str] = set()
    if all_ids and "parent_transaction_id" in txn_cols:
        for start in range(0, len(all_ids), 500):
            chunk = all_ids[start:start + 500]
            ph = ", ".join("?" for _ in chunk)
            try:
                for r in conn.execute(f"SELECT DISTINCT parent_transaction_id FROM transactions WHERE parent_transaction_id IN ({ph})", tuple(chunk)).fetchall():
                    v = dict(r).get("parent_transaction_id")
                    if v:
                        split_parents.add(str(v))
            except Exception:
                pass
    transfer_ids: set[str] = set()
    if all_ids and _table_exists(conn, "transfer_links"):
        try:
            tl_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(transfer_links)").fetchall()}
            status_clause = " AND status != 'rejected'" if "status" in tl_cols else ""
            for r in conn.execute(f"SELECT leg_a_txn_id, leg_b_txn_id FROM transfer_links WHERE 1=1{status_clause}").fetchall():
                rd = dict(r)
                for k in ("leg_a_txn_id", "leg_b_txn_id"):
                    if rd.get(k):
                        transfer_ids.add(str(rd[k]))
        except Exception:
            transfer_ids = set()
    by_key: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for d in prepared:
        by_key[(str(d["_resolved_account"]), int(d["amount_cents"]))].append(d)
    scan_count = sum(len(v) for v in by_key.values() if len({str(r["source"]) for r in v}) > 1)
    _DESC_RANK = {"exact": 0, "substring": 1, "token_overlap": 2, "none": 3}
    matches: list[DedupMatch] = []
    for (acct, amt) in sorted(by_key.keys()):
        group = by_key[(acct, amt)]
        if len({str(r["source"]) for r in group}) <= 1:
            continue
        acct_lag, acct_min_desc, review_lag = _account_lags(config, acct)
        max_window = max(acct_lag, review_lag)
        edges: list[dict[str, Any]] = []
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                a, b = group[i], group[j]
                if str(a["source"]) == str(b["source"]):
                    continue
                lag = _date_offset_days(str(a["_norm_date"]), str(b["_norm_date"]))
                if lag > max_window:
                    continue
                if not normalize_description(str(a.get("description") or "")) or not normalize_description(str(b.get("description") or "")):
                    continue
                ida, idb = str(a["id"]), str(b["id"])
                if (min(ida, idb), max(ida, idb)) in keep_both:
                    continue
                desc_type, shared = _description_signal(str(a.get("description") or ""), str(b.get("description") or ""), acct_min_desc)
                keeper, duplicate = _pick_keeper(a, b, priority)
                protections: list[str] = []
                def _is_split(r: dict[str, Any]) -> bool:
                    return bool(r.get("split_group_id")) or r.get("parent_transaction_id") is not None or r.get("is_split") in (1, True, "1") or str(r["id"]) in split_parents
                if _is_split(a) or _is_split(b):
                    protections.append("split_family")
                if ida in transfer_ids or idb in transfer_ids:
                    protections.append("transfer_link")
                if _has_classification_conflict(a, b):
                    protections.append("classification_conflict")
                edges.append({"a": a, "b": b, "keeper": keeper, "duplicate": duplicate, "lag": lag, "desc_type": desc_type, "shared": shared, "protections": protections})
        if not edges:
            continue
        degree: Counter[str] = Counter()
        for e in edges:
            degree[str(e["a"]["id"])] += 1
            degree[str(e["b"]["id"])] += 1
        for e in edges:
            e["competitors"] = (degree[str(e["a"]["id"])] - 1) + (degree[str(e["b"]["id"])] - 1)
        def _edge_key(e: dict[str, Any]) -> tuple[Any, ...]:
            keeper, duplicate = e["keeper"], e["duplicate"]
            return (int(e["lag"]), _DESC_RANK[str(e["desc_type"])], -int(e["shared"]), int(e["competitors"]), _source_rank(keeper["source"], priority), _source_rank(duplicate["source"], priority), str(keeper["id"]), str(duplicate["id"]))
        edges.sort(key=_edge_key)
        claimed: set[str] = set()
        for e in edges:
            keeper, duplicate = e["keeper"], e["duplicate"]
            kid, did = str(keeper["id"]), str(duplicate["id"])
            if kid in claimed or did in claimed:
                continue
            claimed.add(kid); claimed.add(did)
            lag = int(e["lag"]); desc_type = str(e["desc_type"]); comp = int(e["competitors"]); protections = list(e["protections"])
            if protections:
                tier = "review"
            elif lag == 0 and desc_type != "none" and comp == 0:
                tier = "auto"
            elif (lag <= acct_lag and desc_type != "none") or (lag == 0 and desc_type == "none" and comp == 0):
                tier = "likely"
            else:
                tier = "review"
            match_type = desc_type if desc_type in ("exact", "substring") else "key_only"
            base = {"exact": 100, "substring": 85, "token_overlap": 70, "none": 40}[desc_type]
            score = int(base - lag * 5 - comp * 5 - _source_rank(keeper["source"], priority))
            reasons = [{"signal": "amount_exact"}, {"signal": "date_lag", "days": lag}, {"signal": "desc", "type": desc_type}, {"signal": "competitors", "n": comp}]
            match_date = min(str(keeper["_norm_date"]), str(duplicate["_norm_date"]))
            matches.append(DedupMatch(keep_id=kid, remove_id=did, sources=(str(keeper["source"]), str(duplicate["source"])), date=match_date, amount_cents=int(keeper["amount_cents"]), match_type=match_type, tier=tier, score=score, reasons=tuple(reasons), protections=tuple(protections), date_diff_days=lag))
    matches.sort(key=lambda m: (m.date, m.keep_id, m.remove_id))
    elapsed_ms = int((time.perf_counter() - started_at) * 1000)
    logger.info("Cross-format dedup scan complete matches=%s elapsed_ms=%s", len(matches), elapsed_ms)
    return DedupReport(matches=matches, scan_count=scan_count, elapsed_ms=elapsed_ms)


def compute_source_overlay(conn: sqlite3.Connection, *, account_id: str, year: int | None = None) -> dict[str, Any]:
    alias_rows = conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall()
    alias_map: dict[str, str] = {str(r["hash_account_id"]): str(r["canonical_id"]) for r in alias_rows}
    reverse: dict[str, set[str]] = defaultdict(set)
    for h, c in alias_map.items():
        reverse[c].add(h)
    canonical = alias_map.get(account_id, account_id)
    effective = {account_id, canonical} | reverse.get(canonical, set())
    ph = ", ".join("?" for _ in sorted(effective))
    rows = conn.execute(f"SELECT id, account_id, date, amount_cents, description, source FROM transactions WHERE is_active = 1 AND account_id IN ({ph}) ORDER BY date, id", tuple(sorted(effective))).fetchall()
    by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        d = dict(r)
        nd = normalize_date(str(d.get("date") or ""))
        try:
            parsed = _date.fromisoformat(nd)
        except Exception:
            continue
        if year is not None and parsed.year != int(year):
            continue
        d["_norm_date"] = nd
        by_source[str(d["source"])].append(d)
    sources: dict[str, Any] = {}
    for src in sorted(by_source):
        dates = [str(d["_norm_date"]) for d in by_source[src]]
        sources[src] = {"source": src, "min_date": min(dates), "max_date": max(dates), "count": len(dates)}
    if year is not None:
        report = find_cross_format_duplicates(conn, account_id=account_id, date_from=f"{int(year)}-01-01", date_to=f"{int(year)}-12-31")
    else:
        report = find_cross_format_duplicates(conn, account_id=account_id)
    paired_ids: set[str] = set()
    for m in report.matches:
        paired_ids.add(m.keep_id); paired_ids.add(m.remove_id)
    date_by_id: dict[str, str] = {}
    for src, lst in by_source.items():
        for d in lst:
            date_by_id[str(d["id"])] = str(d["_norm_date"])
    overlaps: list[dict[str, Any]] = []
    src_names = sorted(by_source.keys())
    for x in range(len(src_names)):
        for y in range(x + 1, len(src_names)):
            a_src, b_src = src_names[x], src_names[y]
            lo = max(sources[a_src]["min_date"], sources[b_src]["min_date"])
            hi = min(sources[a_src]["max_date"], sources[b_src]["max_date"])
            if lo > hi:
                continue
            paired = 0
            for m in report.matches:
                if {m.sources[0], m.sources[1]} != {a_src, b_src}:
                    continue
                kd, rd = date_by_id.get(m.keep_id), date_by_id.get(m.remove_id)
                if kd and rd and lo <= kd <= hi and lo <= rd <= hi:
                    paired += 1
            unpaired_a = [str(d["id"]) for d in by_source[a_src] if lo <= str(d["_norm_date"]) <= hi and str(d["id"]) not in paired_ids]
            unpaired_b = [str(d["id"]) for d in by_source[b_src] if lo <= str(d["_norm_date"]) <= hi and str(d["id"]) not in paired_ids]
            overlaps.append({"a": a_src, "b": b_src, "source_a": a_src, "source_b": b_src, "from": lo, "to": hi, "overlap_from": lo, "overlap_to": hi, "paired": paired, "paired_count": paired, "unpaired_a": unpaired_a, "unpaired_b": unpaired_b, "unpaired_a_count": len(unpaired_a), "unpaired_b_count": len(unpaired_b), "overlap_unpaired": unpaired_a + unpaired_b})
    return {"account_id": account_id, "year": year, "sources": sources, "windows": sources, "pairs": overlaps, "overlaps": overlaps}


def inheritance_for(keep: dict[str, Any], remove: dict[str, Any]) -> dict[str, Any]:
    inherited: dict[str, Any] = {}
    remove_source = str(remove.get("category_source") or "")
    keep_source = str(keep.get("category_source") or "")
    if remove_source == "user" and keep_source != "user":
        # A user-set category on the removed row wins over any auto-assigned
        # category (plaid/keyword_rule/ai/...) already on the keeper.
        if remove.get("category_id"):
            inherited["category_id"] = remove.get("category_id")
            inherited["category_source"] = "user"
        if remove.get("category") and remove.get("category") != keep.get("category"):
            inherited["category"] = remove.get("category")
            inherited.setdefault("category_source", "user")
    else:
        if not keep.get("category_id") and remove.get("category_id"):
            inherited["category_id"] = remove.get("category_id")
            # Preserve the removed row's actual source; never relabel an
            # auto/unknown category as user-set.
            if remove.get("category_source"):
                inherited["category_source"] = remove.get("category_source")
        if "category" in remove and not keep.get("category") and remove.get("category"):
            inherited["category"] = remove.get("category")
            if "category_source" not in inherited and remove.get("category_source"):
                inherited["category_source"] = remove.get("category_source")
    if int(remove.get("is_reviewed") or 0) == 1 and int(keep.get("is_reviewed") or 0) != 1:
        inherited["is_reviewed"] = 1
    if remove.get("use_type") and not keep.get("use_type"):
        inherited["use_type"] = remove.get("use_type")
    if remove.get("project_id") and not keep.get("project_id"):
        inherited["project_id"] = remove.get("project_id")
    if remove.get("notes") and not keep.get("notes"):
        inherited["notes"] = remove.get("notes")
    return inherited


# The columns that make a row the Plaid transaction: sync's upsert matches `plaid_txn_id` (UNIQUE) and
# keeps `raw_plaid_json` as the provider record.
PROVIDER_IDENTITY_COLUMNS = ("plaid_txn_id", "raw_plaid_json")


def provider_identity_transfer(survivor: Mapping[str, Any], retired: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Move the Plaid identity from a row retired as ``dedup`` onto its non-Plaid survivor.

    Returns ``(retired_new, survivor_new)``: column values the caller applies and records in ONE ledger batch,
    the retired row's change before the survivor's. ``plaid_txn_id`` is UNIQUE, so that order is the one that
    applies, and ``ledger undo`` (newest row first) releases the survivor before restoring the retired row.
    Later Plaid updates for the id, including pending→posted, then land on the survivor. Empty when the retired
    row has no Plaid id; ValueError when the survivor already carries a different one.
    """
    plaid_txn_id = retired.get("plaid_txn_id")
    if not plaid_txn_id:
        return {}, {}
    held = survivor.get("plaid_txn_id")
    if held and held != plaid_txn_id:
        raise ValueError(
            f"survivor {survivor.get('id')} already carries Plaid id {held}; it cannot adopt {plaid_txn_id} from {retired.get('id')}"
        )
    columns = [c for c in PROVIDER_IDENTITY_COLUMNS if c in retired]
    return {c: None for c in columns}, {c: retired.get(c) for c in columns}


def review_dedup_pairs(
    conn: sqlite3.Connection, *, account_id: str | None = None, year: int | None = None
) -> dict[str, Any]:
    """Expose ambiguous and amount-only pairs excluded from bulk dedup commits."""
    report = find_cross_format_duplicates(
        conn, account_id=account_id,
        date_from=f"{year:04d}-01-01" if year is not None else None,
        date_to=f"{year:04d}-12-31" if year is not None else None,
    )
    fields = ("id", "date", "amount_cents", "description", "source", "category_id", "use_type", "is_reviewed")
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    templates: list[dict[str, str]] = []
    aliases = dict(conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall())
    for match in report.matches:
        if match.tier != "review" and match.match_type != "key_only":
            continue
        keep = dict(conn.execute("SELECT * FROM transactions WHERE id = ?", (match.keep_id,)).fetchone())
        remove = dict(conn.execute("SELECT * FROM transactions WHERE id = ?", (match.remove_id,)).fetchone())
        pair = match.as_dict()
        pair["keep"] = {field: keep.get(field) for field in fields}
        pair["remove"] = {field: remove.get(field) for field in fields}
        account = str(aliases.get(keep["account_id"], keep["account_id"]))
        grouped[account].append(pair)
        templates.append({"keep_id": match.keep_id, "remove_id": match.remove_id,
                          "decision": "duplicate|keep_both", "reason": "..."})
    return {
        "account_id": account_id, "year": year, "pair_count": len(templates),
        "groups": [{"account_id": account, "pairs": pairs} for account, pairs in sorted(grouped.items())],
        "decision_template": templates,
    }


def decide_dedup_pairs(
    conn: sqlite3.Connection, decisions: Any, *, commit: bool = False,
    reason: str | None = None, expect_plan: str | None = None,
    actor: str = "agent", surface: str = "cli",
) -> dict[str, Any]:
    """Preview or atomically record explicit pair decisions and duplicate removals."""
    from .ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, preview_plan

    if not isinstance(decisions, list):
        raise ValueError("decisions must be a JSON list")
    if actor not in ("user", "agent", "system"):
        raise ValueError(f"invalid actor {actor!r}")
    if commit and not str(reason or "").strip():
        raise ValueError("--commit requires --reason")
    normalized: list[tuple[str, str, str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    duplicate_ids: set[str] = set()
    for decision in decisions:
        if not isinstance(decision, dict):
            raise ValueError("each decision must be an object")
        keep_id = str(decision.get("keep_id") or "").strip()
        remove_id = str(decision.get("remove_id") or "").strip()
        choice = decision.get("decision")
        if not keep_id or not remove_id or keep_id == remove_id:
            raise ValueError("each decision requires distinct keep_id and remove_id")
        if choice not in ("duplicate", "keep_both"):
            raise ValueError("decision must be duplicate or keep_both")
        pair = tuple(sorted((keep_id, remove_id)))
        if pair in seen_pairs:
            raise ValueError("duplicate pair in decisions")
        seen_pairs.add(pair)
        if choice == "duplicate":
            if duplicate_ids.intersection(pair):
                raise ValueError("duplicate decisions must use disjoint transaction pairs")
            duplicate_ids.update(pair)
        pair_reason = str(decision.get("reason") or reason or "").strip()
        normalized.append((keep_id, remove_id, str(choice), pair_reason))
    normalized.sort(key=lambda item: tuple(sorted(item[:2])))
    changes: list[LedgerRowChange] = []
    removed = 0
    for keep_id, remove_id, choice, pair_reason in normalized:
        rows = {
            str(row["id"]): dict(row)
            for row in conn.execute("SELECT * FROM transactions WHERE id IN (?, ?)", (keep_id, remove_id))
        }
        if len(rows) != 2 or any(not row.get("is_active") for row in rows.values()):
            raise ValueError("pair transactions must both exist and be active")
        keep, remove = rows[keep_id], rows[remove_id]
        txn_a, txn_b = sorted((keep_id, remove_id))
        old_row = conn.execute(
            "SELECT * FROM dedup_pair_decisions WHERE txn_a = ? AND txn_b = ?", (txn_a, txn_b)
        ).fetchone()
        old = dict(old_row) if old_row else None
        decision_id = old["id"] if old else "dedup_" + hashlib.sha256(
            json.dumps([txn_a, txn_b], separators=(",", ":")).encode()
        ).hexdigest()
        new = {
            "id": decision_id, "txn_a": txn_a, "txn_b": txn_b, "decision": choice,
            "keeper_id": keep_id if choice == "duplicate" else None,
            "reason": pair_reason, "decided_by": actor, "batch_id": None,
        }
        changes.append(LedgerRowChange(
            "dedup_pair_decisions", decision_id,
            {key: old.get(key) for key in new} if old else None, new,
        ))
        if choice == "keep_both":
            continue
        if any(row.get("split_group_id") or row.get("parent_transaction_id") or row.get("is_split")
               for row in (keep, remove)) or conn.execute(
                   "SELECT 1 FROM transactions WHERE parent_transaction_id IN (?, ?) LIMIT 1",
                   (keep_id, remove_id),
               ).fetchone():
            raise ValueError("cannot deduplicate a protected split_family pair")
        if _table_exists(conn, "transfer_links") and conn.execute(
            """SELECT 1 FROM transfer_links WHERE status != 'rejected'
               AND (leg_a_txn_id IN (?, ?) OR leg_b_txn_id IN (?, ?)) LIMIT 1""",
            (keep_id, remove_id, keep_id, remove_id),
        ).fetchone():
            raise ValueError("cannot deduplicate a protected transfer_link pair")
        inherited = inheritance_for(keep, remove)
        if inherited:
            changes.append(LedgerRowChange("transactions", keep_id,
                                           {key: keep.get(key) for key in inherited}, inherited))
        changes.append(LedgerRowChange(
            "transactions", remove_id,
            {"is_active": remove["is_active"], "inactive_reason": remove.get("inactive_reason")},
            {"is_active": 0, "inactive_reason": "dedup"},
        ))
        removed += 1
    plan = LedgerPlan(
        op="dedup.decide", selector={"pairs": [list(item[:3]) for item in normalized]},
        reason=reason, rows=changes,
    )
    extra = {"pair_count": len(normalized)}
    if not commit:
        return preview_plan(
            plan, next_command='finance_cli dedup decide --pairs decisions.json --commit --reason "reviewed duplicate pairs"',
            extra=extra, counts={"removed": removed},
        )
    return commit_plan(conn, plan, expect_plan=expect_plan, actor=actor, surface=surface, extra=extra,
                       counts={"removed": removed})


def apply_dedup(
    conn: sqlite3.Connection,
    report: DedupReport,
    exclude_match_types: set[str] | None = None,
    *,
    force: bool = False,
    include_key_only: bool = False,
    allowed_tiers: Any = ("auto", "likely"),
    selected_pairs: Any = None,
    use_ledger: bool = False,
    ledger_reason: str | None = None,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> int:
    removed = 0
    skipped = 0
    excluded = exclude_match_types or set()
    allowed = {str(t) for t in allowed_tiers} if allowed_tiers is not None else {"auto", "likely"}
    selected: set[tuple[str, str]] = set()
    if selected_pairs:
        for pair in selected_pairs:
            try:
                keep_sel, remove_sel = pair
            except (TypeError, ValueError):
                continue
            selected.add((str(keep_sel), str(remove_sel)))
    txn_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(transactions)").fetchall()} if _table_exists(conn, "transactions") else set()
    def _fetch(tid: str) -> dict[str, Any] | None:
        row = conn.execute("SELECT * FROM transactions WHERE id = ?", (tid,)).fetchone()
        return dict(row) if row is not None else None
    applicable: list[tuple[DedupMatch, dict[str, Any] | None, dict[str, Any] | None, dict[str, Any]]] = []
    for match in report.matches:
        tier = getattr(match, "tier", None)
        if isinstance(match, dict):
            tier = match.get("tier", tier)
        is_selected = (str(match.keep_id), str(match.remove_id)) in selected
        if selected_pairs is not None and not is_selected:
            skipped += 1
            continue
        if match.match_type in excluded:
            skipped += 1
            continue
        if tier is not None and str(tier) != "" and not force and not is_selected and str(tier) not in allowed:
            skipped += 1
            logger.debug("Skipped dedup removal remove_id=%s tier=%s not in allowed_tiers=%s", match.remove_id, tier, sorted(allowed))
            continue
        if match.match_type == "key_only" and not force and not is_selected and not include_key_only:
            skipped += 1
            continue
        if getattr(match, "protections", ()) and not force:
            skipped += 1
            logger.debug("Skipped protected dedup removal remove_id=%s protections=%s", match.remove_id, match.protections)
            continue
        keep_row = _fetch(match.keep_id)
        remove_row = _fetch(match.remove_id)
        inherited = inheritance_for(keep_row, remove_row) if keep_row and remove_row else {}
        applicable.append((match, keep_row, remove_row, inherited))
    if use_ledger:
        from datetime import datetime, timezone
        from .ledger_guard import LedgerPlan, LedgerRowChange, commit_plan
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        changes: list[Any] = []
        planned_removed = 0
        for match, keep_row, remove_row, inherited in applicable:
            if remove_row is None or int(remove_row.get("is_active") or 0) != 1:
                skipped += 1
                continue
            if keep_row is not None and inherited:
                changes.append(LedgerRowChange(table_name="transactions", row_pk=match.keep_id, old={k: keep_row.get(k) for k in inherited}, new=dict(inherited)))
            reason_text = f"cross-format-dedup: kept {match.keep_id} ({match.sources[0]})"
            old_notes = remove_row.get("notes")
            new_notes = f"{old_notes} | {reason_text}" if old_notes else reason_text
            old_r: dict[str, Any] = {"is_active": remove_row.get("is_active")}
            new_r: dict[str, Any] = {"is_active": 0}
            if "inactive_reason" in txn_cols:
                old_r["inactive_reason"] = remove_row.get("inactive_reason"); new_r["inactive_reason"] = "dedup"
            if "removed_at" in txn_cols:
                old_r["removed_at"] = remove_row.get("removed_at"); new_r["removed_at"] = now_str
            if "notes" in txn_cols:
                old_r["notes"] = old_notes; new_r["notes"] = new_notes
            changes.append(LedgerRowChange(table_name="transactions", row_pk=match.remove_id, old=old_r, new=new_r))
            planned_removed += 1
        if changes:
            plan = LedgerPlan(op="dedup.cross-format.apply", selector={"matches": [{"keep_id": m.keep_id, "remove_id": m.remove_id} for m, _, _, _ in applicable]}, reason=ledger_reason or reason or "cross-format dedup commit", rows=changes)
            commit_plan(conn, plan, expect_plan=expect_plan, actor=actor, surface=surface)
            removed = planned_removed
        logger.info("Cross-format dedup apply complete removed=%s skipped=%s matches=%s", removed, skipped, len(report.matches))
        return removed
    for match, keep_row, remove_row, inherited in applicable:
        if remove_row is None or int(remove_row.get("is_active") or 0) != 1:
            skipped += 1
            continue
        if keep_row is not None and inherited:
            set_sql = ", ".join(f"{k} = ?" for k in inherited)
            conn.execute(f"UPDATE transactions SET {set_sql}, updated_at = datetime('now') WHERE id = ? AND is_active = 1", (*inherited.values(), match.keep_id))
        reason_text = f"cross-format-dedup: kept {match.keep_id} ({match.sources[0]})"
        cursor = conn.execute(
            """
            UPDATE transactions
               SET is_active = 0,
                   inactive_reason = 'dedup',
                   removed_at = datetime('now'),
                   notes = COALESCE(notes || ' | ', '') || ?,
                   updated_at = datetime('now')
             WHERE id = ? AND is_active = 1
            """,
            (reason_text, match.remove_id),
        )
        removed += int(cursor.rowcount or 0)
    if removed:
        conn.commit()
    logger.info("Cross-format dedup apply complete removed=%s skipped=%s matches=%s", removed, skipped, len(report.matches))
    return removed


def apply_same_source_dedup(
    conn: sqlite3.Connection,
    ids: list[str],
    candidate_ids: set[str],
    groups: list[SameSourceGroup],
) -> tuple[int, list[tuple[str, str]]]:
    rejected: list[tuple[str, str]] = []
    valid_ids: list[str] = []

    for txn_id in ids:
        if txn_id not in candidate_ids:
            rejected.append((txn_id, "not in candidate set"))
            continue
        row = conn.execute(
            """
            SELECT 1
              FROM transactions
             WHERE id = ?
               AND is_active = 1
               AND source = 'csv_import'
            """,
            (txn_id,),
        ).fetchone()
        if row is None:
            rejected.append((txn_id, "not active csv_import"))
            continue
        valid_ids.append(txn_id)

    if not valid_ids:
        return 0, rejected

    group_by_id: dict[str, tuple[int, SameSourceGroup, SameSourceGroupRow]] = {}
    for group_index, group in enumerate(groups):
        for row in group.rows:
            group_by_id[row.transaction_id] = (group_index, group, row)

    valid_by_group: dict[int, list[str]] = defaultdict(list)
    applicable_ids: list[str] = []
    for txn_id in valid_ids:
        mapping = group_by_id.get(txn_id)
        if mapping is None:
            rejected.append((txn_id, "not in candidate set"))
            continue
        valid_by_group[mapping[0]].append(txn_id)
        applicable_ids.append(txn_id)

    group_rejections: set[str] = set()
    for group_index, group_ids in valid_by_group.items():
        group = groups[group_index]
        if not group_ids:
            continue
        member_ids = [row.transaction_id for row in group.rows]
        placeholders = ", ".join("?" for _ in member_ids)
        current_active_row = conn.execute(
            f"""
            SELECT COUNT(*) AS n
              FROM transactions
             WHERE id IN ({placeholders})
               AND is_active = 1
            """,
            tuple(member_ids),
        ).fetchone()
        current_active = int(current_active_row["n"] if current_active_row else 0)
        deactivation_count = len(group_ids)
        if current_active - deactivation_count > 0:
            continue

        needed_rejections = deactivation_count - (current_active - 1)
        row_lookup = {row.transaction_id: row for row in group.rows}
        row_position = {
            row.transaction_id: idx
            for idx, row in enumerate(group.rows)
        }
        ordered_ids = sorted(
            group_ids,
            key=lambda txn_id: (
                0 if row_lookup[txn_id].keep else 1,
                row_position[txn_id],
            ),
        )
        for txn_id in ordered_ids[:needed_rejections]:
            group_rejections.add(txn_id)
            rejected.append((txn_id, "would remove last surviving row from group"))

    deactivated = 0
    for txn_id in applicable_ids:
        if txn_id in group_rejections:
            continue
        cursor = conn.execute(
            """
            UPDATE transactions
               SET is_active = 0,
                   inactive_reason = 'dedup',
                   notes = COALESCE(notes || ' | ', '') || 'same-source-dedup',
                   removed_at = datetime('now'),
                   updated_at = datetime('now')
             WHERE id = ?
               AND is_active = 1
               AND source = 'csv_import'
            """,
            (txn_id,),
        )
        deactivated += int(cursor.rowcount or 0)

    if deactivated:
        conn.commit()
    return deactivated, rejected


__all__ = [
    "DedupMatch",
    "DedupReport",
    "SameSourceGroup",
    "SameSourceGroupRow",
    "SETTINGS_KEY_DEDUP_CONFIG",
    "SOURCE_PRIORITY",
    "_descriptions_match",
    "_pick_keeper",
    "_table_exists",
    "apply_same_source_dedup",
    "compute_source_overlay",
    "find_cross_format_duplicates",
    "find_same_source_duplicates",
    "apply_dedup",
    "load_dedup_config",
    "set_dedup_config",
    "review_dedup_pairs",
    "decide_dedup_pairs",
]
