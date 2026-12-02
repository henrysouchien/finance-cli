"""Transfer detector: pairs money moving between the user's own accounts.

Own-account sweeps, card payments, processor payouts and wallet funding are
paired deterministically (exact cents, opposite signs, two distinct accounts,
inside the configured lag window) and recorded in ``transfer_links``. A unique
candidate becomes ``matched``; anything ambiguous or without an ingested
counterpart becomes ``review`` with reasons -- the detector never guesses and
never deletes a leg. A ``matched`` link sets both legs ``is_payment = 1`` in
category "Payments & Transfers" and leaves ``use_type`` and ``is_active``
untouched.

Descriptor hints and lag windows are data: packaged defaults live in
``finance_cli/data/transfer_patterns.yaml``; per-user additions live in the
``settings`` keys ``transfers.patterns`` and ``transfers.config`` and are
written through the ledger guard (preview, then ``--commit --reason``).
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import uuid
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

import yaml

from .categorizer import source_label_is_payment
from .ledger_guard import (
    STALE_PLAN,
    LedgerPlan,
    LedgerRowChange,
    canonical_mutation_envelope,
    commit_plan,
    preview_plan,
)
from .use_type_plan import use_type_applies_sql
from .user_rules import load_rules

SETTINGS_KEY_PATTERNS = "transfers.patterns"
SETTINGS_KEY_CONFIG = "transfers.config"

TRANSFER_KINDS: tuple[str, ...] = ("own_account", "card_payment", "processor_payout", "wallet_funding")
PAYMENTS_CATEGORY_NAME = "Payments & Transfers"
_PAYMENTS_CATEGORY_NS = uuid.UUID("5d0b4a0e-7a4b-5f0e-9a55-0c6b3f1c7d11")
_PATTERNS_PATH = Path(__file__).resolve().parent / "data" / "transfer_patterns.yaml"
_MAX_LAG_DAYS = 90
# Transaction fields a matched link writes on its legs (and unlink/reject roll back).
_LEG_EFFECT_FIELDS: tuple[str, ...] = ("is_payment", "category_id", "category_source")
# Descriptor-only classification order (credit-card involvement is checked first).
_DESCRIPTOR_KIND_ORDER: tuple[str, ...] = ("card_payment", "processor_payout", "wallet_funding", "own_account")

_PACKAGED_CACHE: dict[str, Any] | None = None


# ---------------------------------------------------------------------------
# Packaged defaults + settings
# ---------------------------------------------------------------------------

def _load_packaged() -> dict[str, Any]:
    global _PACKAGED_CACHE
    if _PACKAGED_CACHE is None:
        parsed = yaml.safe_load(_PATTERNS_PATH.read_text(encoding="utf-8")) or {}
        if not isinstance(parsed, dict):
            raise ValueError("transfer_patterns.yaml root must be a mapping")
        patterns = parsed.get("patterns") or {}
        if not isinstance(patterns, dict):
            raise ValueError("transfer_patterns.yaml 'patterns' must be a mapping")
        cleaned: dict[str, list[str]] = {}
        for kind in TRANSFER_KINDS:
            values = patterns.get(kind) or []
            cleaned[kind] = [_norm(str(v)) for v in values if _norm(str(v))]
        unknown = set(patterns) - set(TRANSFER_KINDS)
        if unknown:
            raise ValueError(f"transfer_patterns.yaml has unknown kinds: {sorted(unknown)}")
        _PACKAGED_CACHE = {
            "lag_days": _validate_lag(parsed.get("lag_days", 5), "lag_days"),
            "kind_lag_days": _validate_kind_lags(parsed.get("kind_lag_days") or {}),
            "patterns": cleaned,
        }
    return _PACKAGED_CACHE


def _norm(text: str) -> str:
    return " ".join(str(text or "").lower().split())


# ---------------------------------------------------------------------------
# Revenue platforms: where the user's sales arrive
# ---------------------------------------------------------------------------

# Trailing words of a payer's legal name that a bank descriptor often leaves out ("Tallyho Payments, Inc.").
_LEGAL_SUFFIXES = frozenset(
    {"llc", "inc", "incorporated", "corp", "corporation", "co", "company", "ltd", "lp", "llp", "pllc", "plc"}
)
_WORD_RE = re.compile(r"[a-z0-9]+")
# The shortest truncation of a payer's word a descriptor is read as ("SYS" for Systems); shorter ones name too much.
_MIN_TRUNCATION = 3


def _payer_words(name: Any) -> list[str]:
    words = _WORD_RE.findall(str(name or "").casefold())
    while len(words) > 1 and words[-1] in _LEGAL_SUFFIXES:
        words.pop()
    return words


def _payer_key(name: Any) -> str:
    return "".join(_payer_words(name))


def _word_names(descriptor_word: str, payer_word: str) -> bool:
    """A descriptor word reads as a payer word: the same word, or one a truncation of the other, at least
    ``_MIN_TRUNCATION`` characters long ("SYS" for Systems, "HEALTHCARE" for Health)."""
    if descriptor_word == payer_word:
        return True
    shorter, longer = sorted((descriptor_word, payer_word), key=len)
    return len(shorter) >= _MIN_TRUNCATION and longer.startswith(shorter)


def description_names_payer(description: Any, name: Any) -> bool:
    """Whether a transaction's description (or an account's institution name) names a payer. The payer's name is its
    lowercase alphanumeric words, trailing legal-suffix words dropped while more than one word is left. It is named when
    those words, joined, are contained in the description's alphanumerics ("Tallyho Payments, Inc." in "TALLYHO
    PAYMENTS PAYOUT"), or when consecutive description words read as all of them in order: the first in full, each
    other the word itself or a truncation of at least three characters ("Tamarack Health Systems" in "TAMARACK HEALTH
    SYS AP PAYMENT"). The one rule for tying a row to a 1099 issuer (`tax_doc_reconcile`) or a declared revenue
    platform (`revenue_platforms`)."""
    payer = _payer_words(name)
    if not payer:
        return False
    words = _WORD_RE.findall(str(description or "").casefold())
    if "".join(payer) in "".join(words):
        return True
    if len(payer) < 2:
        return False
    return any(
        words[start].startswith(payer[0])
        and all(_word_names(word, payer_word) for word, payer_word in zip(words[start + 1:], payer[1:]))
        for start in range(len(words) - len(payer) + 1)
    )


def revenue_platforms(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """The platforms the user declared in intake pay them business revenue in ``year`` (``business.revenue_platforms``),
    each ``{name, key, activity_ingested}``. ``activity_ingested``: the platform's own activity is in the ledger (a
    payment_processor, platform or wallet tax source with an acquired activity export, a reconciled statement month, or
    linked account rows in the year); its bank deposits then pair with that activity as ``processor_payout`` transfers.
    Without it the platform is where sales arrive: its deposits are income, never one side of a transfer whose
    counterpart must be ingested."""
    declared: dict[str, str] = {}
    for row in conn.execute(
        """SELECT value_json FROM tax_profile WHERE tax_year = ? AND fact_key = 'business.revenue_platforms'
            AND supersedes_id IS NULL AND status NOT IN ('unknown', 'declined')""",
        (year,),
    ):
        for value in json.loads(row["value_json"]) or []:
            name = (value.get("name") or value.get("platform")) if isinstance(value, dict) else value
            if (key := _payer_key(name)) and key not in declared:
                declared[key] = " ".join(str(name).split())
    bounds = (f"{int(year):04d}-01-01", f"{int(year):04d}-12-31")
    ingested = {
        _payer_key(row["institution_name"])
        for row in conn.execute(
            """SELECT s.institution_name FROM tax_sources s
                WHERE s.tax_year = ? AND s.kind IN ('payment_processor', 'platform', 'wallet')
                  AND s.status IN ('active', 'closed') AND (
                    EXISTS (SELECT 1 FROM tax_source_evidence e WHERE e.source_id = s.id
                             AND e.supersedes_id IS NULL AND (
                                (e.evidence_kind = 'activity_export' AND e.state IN ('acquired', 'reconciled'))
                                OR (e.evidence_kind = 'statement_month' AND e.state = 'reconciled')))
                    OR EXISTS (SELECT 1 FROM tax_source_accounts sa JOIN transactions t ON t.account_id = sa.account_id
                                WHERE sa.source_id = s.id AND t.is_active = 1 AND t.date >= ? AND t.date <= ?))""",
            (year, *bounds),
        )
    }
    return [
        {"name": name, "key": key, "activity_ingested": key in ingested} for key, name in sorted(declared.items())
    ]


def unaccounted_revenue_platforms(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """Declared revenue platforms (`revenue_platforms`) the ledger shows nothing of in ``year``: no activity of their
    own and no deposit naming them counted as business income (an income category, a use type applies). Each
    ``{name, key, deposit_ids}``: the year's active deposits naming the platform that are not counted as income."""
    missing = [platform for platform in revenue_platforms(conn, year) if not platform["activity_ingested"]]
    if not missing:
        return []
    deposits = conn.execute(
        f"""SELECT t.id, t.description, COALESCE(c.is_income, 0) = 1 AND {use_type_applies_sql(conn)} AS income
              FROM transactions t LEFT JOIN categories c ON c.id = t.category_id
             WHERE t.is_active = 1 AND t.amount_cents > 0 AND t.date >= ? AND t.date <= ?
             ORDER BY t.date, t.id""",
        (f"{int(year):04d}-01-01", f"{int(year):04d}-12-31"),
    ).fetchall()
    out: list[dict[str, Any]] = []
    for platform in missing:
        named = [row for row in deposits if description_names_payer(row["description"], platform["name"])]
        if not any(row["income"] for row in named):
            out.append({"name": platform["name"], "key": platform["key"],
                        "deposit_ids": [str(row["id"]) for row in named]})
    return out


def _validate_lag(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{label} must be an integer number of days")
    if value < 0 or value > _MAX_LAG_DAYS:
        raise ValueError(f"{label} must be between 0 and {_MAX_LAG_DAYS}")
    return int(value)


def _validate_kind(kind: Any) -> str:
    text = str(kind or "").strip()
    if text not in TRANSFER_KINDS:
        raise ValueError(f"kind must be one of {', '.join(TRANSFER_KINDS)}; got {kind!r}")
    return text


def _validate_kind_lags(value: Any) -> dict[str, int]:
    if not isinstance(value, Mapping):
        raise ValueError("kind_lag_days must be a mapping of kind to days")
    return {_validate_kind(k): _validate_lag(v, f"kind_lag_days.{k}") for k, v in value.items()}


def _validate_config_updates(updates: Mapping[str, Any] | None) -> dict[str, Any]:
    if updates is None:
        return {}
    if not isinstance(updates, Mapping):
        raise ValueError("transfer config must be a mapping")
    cleaned: dict[str, Any] = {}
    for key, value in updates.items():
        if key == "lag_days":
            cleaned["lag_days"] = _validate_lag(value, "lag_days")
        elif key == "kind_lag_days":
            cleaned["kind_lag_days"] = _validate_kind_lags(value)
        else:
            raise ValueError(f"unknown transfer config key {key!r}; supported: lag_days, kind_lag_days")
    return cleaned


def _read_setting(conn: sqlite3.Connection, key: str) -> str | None:
    try:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    except sqlite3.Error:
        return None
    if row is None:
        return None
    return row["value"] if not isinstance(row, tuple) else row[0]


def _parse_json(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, (list, dict)):
        return value
    try:
        return json.loads(str(value))
    except (TypeError, ValueError):
        return default


def _user_pattern_entries(conn: sqlite3.Connection) -> list[dict[str, str]]:
    parsed = _parse_json(_read_setting(conn, SETTINGS_KEY_PATTERNS), [])
    if isinstance(parsed, Mapping):
        parsed = parsed.get("patterns") or []
    entries: list[dict[str, str]] = []
    for item in parsed if isinstance(parsed, list) else []:
        if not isinstance(item, Mapping):
            continue
        kind = str(item.get("kind") or "").strip()
        contains = _norm(str(item.get("contains") or ""))
        if kind in TRANSFER_KINDS and contains:
            entries.append({"kind": kind, "contains": contains})
    return entries


def load_transfer_patterns(conn: sqlite3.Connection) -> dict[str, list[str]]:
    """Effective descriptor patterns per kind: packaged defaults + ``transfers.patterns``."""
    merged = {kind: list(values) for kind, values in _load_packaged()["patterns"].items()}
    for entry in _user_pattern_entries(conn):
        if entry["contains"] not in merged[entry["kind"]]:
            merged[entry["kind"]].append(entry["contains"])
    return merged


def load_transfer_config(
    conn: sqlite3.Connection, override: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """Effective config: packaged defaults < ``transfers.config`` < ``override``."""
    packaged = _load_packaged()
    cfg: dict[str, Any] = {
        "lag_days": packaged["lag_days"],
        "kind_lag_days": dict(packaged["kind_lag_days"]),
    }
    stored = _parse_json(_read_setting(conn, SETTINGS_KEY_CONFIG), {})
    layers = [_validate_config_updates(stored) if isinstance(stored, Mapping) else {}]
    layers.append(_validate_config_updates(override))
    for layer in layers:
        if "lag_days" in layer:
            cfg["lag_days"] = layer["lag_days"]
        if "kind_lag_days" in layer:
            cfg["kind_lag_days"].update(layer["kind_lag_days"])
    return cfg


def _lag_for(cfg: Mapping[str, Any], kind: str) -> int:
    return int(cfg["kind_lag_days"].get(kind, cfg["lag_days"]))


def _max_lag(cfg: Mapping[str, Any]) -> int:
    return max([int(cfg["lag_days"]), *[int(v) for v in cfg["kind_lag_days"].values()]])


def _match_descriptor(description: str, patterns: Mapping[str, Sequence[str]], kinds: Sequence[str]) -> tuple[str, str] | None:
    text = _norm(description)
    for kind in kinds:
        for pattern in patterns.get(kind, ()):
            if pattern and pattern in text:
                return kind, pattern
    return None


# ---------------------------------------------------------------------------
# Plan helpers
# ---------------------------------------------------------------------------

def _row(conn_row: Any) -> dict[str, Any]:
    return dict(conn_row)


def _link_id(leg_a: str, leg_b: str | None, external_ref: str | None, variant: str = "") -> str:
    digest = hashlib.sha256(f"{leg_a}|{leg_b or ''}|{external_ref or ''}|{variant}".encode("utf-8")).hexdigest()
    return f"tl_{digest[:20]}"


def _day(value: Any) -> date:
    return date.fromisoformat(str(value)[:10])


def _brief(txn: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "txn_id": txn["id"],
        "date": str(txn["date"])[:10],
        "amount_cents": int(txn["amount_cents"]),
        "account_id": txn["account_id"],
        "description": txn["description"],
    }


def _link_row(
    *,
    kind: str,
    status: str,
    leg_a: str,
    leg_b: str | None,
    external_ref: str | None,
    amount_cents: int,
    evidence: Mapping[str, Any],
    rule_id: str | None,
    created_by: str,
    variant: str = "",
) -> dict[str, Any]:
    return {
        "id": _link_id(leg_a, leg_b, external_ref, variant),
        "kind": kind,
        "status": status,
        "leg_a_txn_id": leg_a,
        "leg_b_txn_id": leg_b,
        "external_ref": external_ref,
        "amount_cents": int(amount_cents),
        "evidence": json.dumps(evidence, sort_keys=True),
        "rule_id": rule_id,
        "created_by": created_by,
    }


def _public_link(row: Mapping[str, Any]) -> dict[str, Any]:
    out = {k: row[k] for k in ("id", "kind", "status", "leg_a_txn_id", "leg_b_txn_id", "external_ref", "amount_cents", "rule_id")}
    out["link_id"] = out["id"]
    out["evidence"] = _parse_json(row["evidence"], {})
    return out


def _created_by(actor: str) -> str:
    return "user" if actor == "user" else "agent"


def _finish(
    conn: sqlite3.Connection,
    plan: LedgerPlan,
    *,
    commit: bool,
    reason: str | None,
    expect_plan: str | None,
    actor: str,
    surface: str,
    next_command: str | None,
    extra: dict[str, Any] | None,
) -> dict[str, Any]:
    if not commit:
        return preview_plan(plan, next_command=next_command, extra=extra)
    if not reason or not str(reason).strip():
        raise ValueError("--reason is required for --commit (reason is required for ledger commit)")
    if not plan.rows:
        if expect_plan is not None and expect_plan != plan.hash:
            raise ValueError(STALE_PLAN)
        return canonical_mutation_envelope(
            dry_run=False,
            would_change=0,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=None,
            extra=extra,
        )
    return commit_plan(conn, plan, expect_plan=expect_plan, actor=actor, surface=surface, extra=extra)


def _settings_change(conn: sqlite3.Connection, key: str, new_value: str) -> LedgerRowChange:
    old_value = _read_setting(conn, key)
    old_row = {"key": key, "value": old_value} if old_value is not None or _setting_exists(conn, key) else None
    return LedgerRowChange(table_name="settings", row_pk=key, old=old_row, new={"key": key, "value": new_value})


def _setting_exists(conn: sqlite3.Connection, key: str) -> bool:
    return conn.execute("SELECT 1 FROM settings WHERE key = ?", (key,)).fetchone() is not None


def _reason_or_placeholder(reason: str | None) -> str:
    return str(reason).strip() if reason and str(reason).strip() else "..."


# ---------------------------------------------------------------------------
# Config + pattern writers (settings via ledger guard)
# ---------------------------------------------------------------------------

def add_transfer_pattern(
    conn: sqlite3.Connection,
    *,
    kind: str,
    contains: str,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    kind = _validate_kind(kind)
    needle = _norm(contains)
    if not needle:
        raise ValueError("contains must be a non-empty string")

    entries = _user_pattern_entries(conn)
    already = needle in load_transfer_patterns(conn)[kind]
    rows: list[LedgerRowChange] = []
    if not already:
        entries.append({"kind": kind, "contains": needle})
        rows.append(_settings_change(conn, SETTINGS_KEY_PATTERNS, json.dumps(entries, sort_keys=True)))
    plan = LedgerPlan(
        op="transfers.pattern.add",
        selector={"key": SETTINGS_KEY_PATTERNS, "kind": kind, "contains": needle},
        reason=reason,
        rows=rows,
    )
    next_command = (
        f'finance_cli txn transfers pattern add --kind {kind} --contains "{needle}" '
        f'--expect-plan {plan.hash} --commit --reason "{_reason_or_placeholder(reason)}"'
    )
    return _finish(
        conn,
        plan,
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=next_command,
        extra={"kind": kind, "contains": needle, "already_present": already},
    )


def set_transfer_config(
    conn: sqlite3.Connection,
    *,
    config_updates: Mapping[str, Any],
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    updates = _validate_config_updates(config_updates)
    if not updates:
        raise ValueError("config_updates must set lag_days and/or kind_lag_days")
    stored = _parse_json(_read_setting(conn, SETTINGS_KEY_CONFIG), {})
    current = _validate_config_updates(stored) if isinstance(stored, Mapping) else {}
    merged = dict(current)
    if "lag_days" in updates:
        merged["lag_days"] = updates["lag_days"]
    if "kind_lag_days" in updates:
        merged["kind_lag_days"] = {**current.get("kind_lag_days", {}), **updates["kind_lag_days"]}
    rows: list[LedgerRowChange] = []
    if merged != current:
        rows.append(_settings_change(conn, SETTINGS_KEY_CONFIG, json.dumps(merged, sort_keys=True)))
    plan = LedgerPlan(
        op="transfers.config.set",
        selector={"key": SETTINGS_KEY_CONFIG, "updates": updates},
        reason=reason,
        rows=rows,
    )
    return _finish(
        conn,
        plan,
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=None,
        extra={"config": merged},
    )


def list_transfer_patterns(conn: sqlite3.Connection) -> dict[str, Any]:
    packaged = _load_packaged()["patterns"]
    user: dict[str, list[str]] = {kind: [] for kind in TRANSFER_KINDS}
    for entry in _user_pattern_entries(conn):
        user[entry["kind"]].append(entry["contains"])
    return {
        "packaged": {k: list(v) for k, v in packaged.items()},
        "user": user,
        "effective": load_transfer_patterns(conn),
        "config": load_transfer_config(conn),
    }


# ---------------------------------------------------------------------------
# Ledger reads
# ---------------------------------------------------------------------------

_TXN_COLUMNS = """
    t.id, t.account_id, t.date, t.description, t.amount_cents,
    t.is_payment, t.category_id, t.category_source, t.source_category,
    a.account_type AS account_type, a.account_name AS account_name, a.source AS account_source,
    a.institution_name AS institution_name, a.card_ending AS card_ending
"""


def _load_pool(conn: sqlite3.Connection, lo: date | None, hi: date | None) -> list[dict[str, Any]]:
    where = ["t.is_active = 1", "t.split_group_id IS NULL", "t.amount_cents != 0"]
    params: list[Any] = []
    if lo is not None:
        where.append("t.date >= ?")
        params.append(lo.isoformat())
    if hi is not None:
        where.append("t.date <= ?")
        params.append(hi.isoformat())
    rows = conn.execute(
        f"""
        SELECT {_TXN_COLUMNS}
          FROM transactions t
          LEFT JOIN accounts a ON a.id = t.account_id
         WHERE {' AND '.join(where)}
         ORDER BY t.date, t.id
        """,
        tuple(params),
    ).fetchall()
    pool = [_row(r) for r in rows]
    card_inflows = [t for t in pool if t["account_type"] == "credit_card" and int(t["amount_cents"]) > 0]
    if any(t["source_category"] for t in card_inflows):
        rules = load_rules()
        for txn in card_inflows:
            # The card issuer's own label for the credit: a refund comes labelled with its purchase's category.
            txn["bank_says_payment"] = source_label_is_payment(conn, txn["source_category"], rules)
    return pool


def _load_txns(conn: sqlite3.Connection, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for txn_id in dict.fromkeys(ids):
        row = conn.execute(
            f"""
            SELECT {_TXN_COLUMNS}, t.is_active AS is_active, t.split_group_id AS split_group_id
              FROM transactions t
              LEFT JOIN accounts a ON a.id = t.account_id
             WHERE t.id = ?
            """,
            (txn_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"Transaction {txn_id} not found")
        out[txn_id] = _row(row)
    return out


class _LinkState:
    """Existing transfer_links rows, indexed for the detector."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        raw_rows = conn.execute(
            """
            SELECT l.*,
                   ta.is_active AS _leg_a_active,
                   tb.is_active AS _leg_b_active
              FROM transfer_links l
              LEFT JOIN transactions ta ON ta.id = l.leg_a_txn_id
              LEFT JOIN transactions tb ON tb.id = l.leg_b_txn_id
             ORDER BY l.id
            """
        ).fetchall()
        self.rows: list[dict[str, Any]] = []
        self.stale_matched_rows: list[dict[str, Any]] = []
        self.by_id: dict[str, dict[str, Any]] = {}
        self.matched_ids: set[str] = set()
        self.rejected_pairs: set[frozenset[str]] = set()
        self.rejected_leg_ids: set[str] = set()
        self.settled_refs: set[str] = set()
        for raw in raw_rows:
            d = _row(raw)
            leg_a_active = int(d.pop("_leg_a_active", 0) or 0) == 1
            leg_b_active = d["leg_b_txn_id"] is None or int(d.pop("_leg_b_active", 0) or 0) == 1
            d.pop("_leg_b_active", None)
            self.rows.append(d)
            self.by_id[d["id"]] = d
            if d["status"] == "matched":
                if leg_a_active and leg_b_active:
                    self.matched_ids.add(d["leg_a_txn_id"])
                    if d["leg_b_txn_id"]:
                        self.matched_ids.add(d["leg_b_txn_id"])
                    if d["external_ref"]:
                        self.settled_refs.add(d["external_ref"])
                else:
                    self.stale_matched_rows.append(d)
            if d["status"] == "rejected" and d["external_ref"]:
                self.settled_refs.add(d["external_ref"])
            if d["status"] == "rejected":
                self.rejected_leg_ids.add(d["leg_a_txn_id"])
                if d["leg_b_txn_id"]:
                    self.rejected_leg_ids.add(d["leg_b_txn_id"])
                    self.rejected_pairs.add(frozenset((d["leg_a_txn_id"], d["leg_b_txn_id"])))
                for edge in _parse_json(d["evidence"], {}).get("edges", []):
                    if isinstance(edge, list) and len(edge) == 2:
                        self.rejected_pairs.add(frozenset((str(edge[0]), str(edge[1]))))
                        self.rejected_leg_ids.update(str(e) for e in edge)

# ---------------------------------------------------------------------------
# Effects of a matched link
# ---------------------------------------------------------------------------

def _payments_category(conn: sqlite3.Connection) -> tuple[str, LedgerRowChange | None]:
    row = conn.execute("SELECT id FROM categories WHERE name = ?", (PAYMENTS_CATEGORY_NAME,)).fetchone()
    if row is None:
        row = conn.execute(
            "SELECT id FROM categories WHERE lower(name) = lower(?)", (PAYMENTS_CATEGORY_NAME,)
        ).fetchone()
    if row is not None:
        return str(row["id"]), None
    category_id = uuid.uuid5(_PAYMENTS_CATEGORY_NS, PAYMENTS_CATEGORY_NAME).hex
    insert = LedgerRowChange(
        table_name="categories",
        row_pk=category_id,
        old=None,
        new={"id": category_id, "name": PAYMENTS_CATEGORY_NAME, "is_income": 0, "is_system": 1},
    )
    return category_id, insert


def _effect_rows(conn: sqlite3.Connection, txns: Sequence[Mapping[str, Any]]) -> list[LedgerRowChange]:
    """Rows that make each leg ``is_payment=1`` / Payments & Transfers (use_type untouched)."""
    category_id, category_insert = _payments_category(conn)
    updates: list[LedgerRowChange] = []
    seen: set[str] = set()
    for txn in txns:
        txn_id = str(txn["id"])
        if txn_id in seen:
            continue
        seen.add(txn_id)
        old = {
            "is_payment": int(txn["is_payment"] or 0),
            "category_id": txn["category_id"],
            "category_source": txn["category_source"],
        }
        new = {"is_payment": 1, "category_id": category_id, "category_source": "keyword_rule"}
        if old == new:
            continue
        updates.append(LedgerRowChange(table_name="transactions", row_pk=txn_id, old=old, new=new))
    if updates and category_insert is not None:
        return [category_insert, *updates]
    return updates


# ---------------------------------------------------------------------------
# Detection core
# ---------------------------------------------------------------------------

def _account_matches_hint(txn: Mapping[str, Any], hint: str) -> bool:
    needle = _norm(hint)
    if not needle:
        return False
    fields = [txn.get("account_id"), txn.get("account_name"), txn.get("institution_name"), txn.get("card_ending")]
    return any(needle in _norm(str(f)) for f in fields if f)


def _plan_external_legs(
    pool: Sequence[Mapping[str, Any]],
    legs: Sequence[Mapping[str, Any]],
    *,
    cfg: Mapping[str, Any],
    default_kind: str,
    state: _LinkState,
    created_by: str,
) -> dict[str, Any]:
    """Match external payout legs against deposits already in the ledger."""
    default_kind = _validate_kind(default_kind)
    matched: list[dict[str, Any]] = []
    review: list[dict[str, Any]] = []
    unmatched: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    consumed: set[str] = set()
    deposits_by_cents: dict[int, list[Mapping[str, Any]]] = {}
    for txn in pool:
        # Deposits come from any account type or source except the processor's own balance account.
        if (
            int(txn["amount_cents"]) > 0
            and txn["id"] not in state.matched_ids
            and txn.get("account_source") != "stripe"
        ):
            deposits_by_cents.setdefault(int(txn["amount_cents"]), []).append(txn)

    for leg in legs:
        if not isinstance(leg, Mapping):
            raise ValueError("each external leg must be a mapping")
        ref = str(leg.get("external_ref") or "").strip()
        if not ref:
            raise ValueError("each external leg requires external_ref")
        kind = _validate_kind(leg.get("kind") or default_kind)
        amount = abs(int(leg.get("amount_cents") or 0))
        if amount <= 0:
            raise ValueError(f"external leg {ref} requires a non-zero amount_cents")
        leg_day = _day(leg.get("date"))
        if ref in state.settled_refs:
            skipped.append({"external_ref": ref, "reason": "already_linked_or_rejected"})
            continue
        lag = _lag_for(cfg, kind)
        candidates = [
            t
            for t in deposits_by_cents.get(amount, [])
            if t["id"] not in consumed and abs((_day(t["date"]) - leg_day).days) <= lag
        ]
        hint = str(leg.get("account_hint") or "").strip()
        hint_used = False
        if len(candidates) > 1 and hint:
            hinted = [t for t in candidates if _account_matches_hint(t, hint)]
            if len(hinted) == 1:
                candidates, hint_used = hinted, True
        leg_info = {"external_ref": ref, "amount_cents": amount, "date": leg_day.isoformat(), "account_hint": hint or None}
        if not candidates:
            unmatched.append({**leg_info, "kind": kind, "reason": "counterpart_not_ingested"})
            continue
        if len(candidates) == 1:
            txn = candidates[0]
            consumed.add(txn["id"])
            evidence = {
                "lag_days_apart": abs((_day(txn["date"]) - leg_day).days),
                "external": leg_info,
                "deposit": _brief(txn),
                "account_hint_used": hint_used,
            }
            matched.append(
                {
                    "row": _link_row(
                        kind=kind,
                        status="matched",
                        leg_a=txn["id"],
                        leg_b=None,
                        external_ref=ref,
                        amount_cents=amount,
                        evidence=evidence,
                        rule_id=None,
                        created_by=created_by,
                    ),
                    "txns": [txn],
                }
            )
            continue
        ordered = sorted(candidates, key=lambda t: (str(t["date"]), t["id"]))
        evidence = {
            "reason": "ambiguous_candidates",
            "kind": kind,
            "external": leg_info,
            "candidates": [_brief(t) for t in ordered],
        }
        review.append(
            {
                "row": _link_row(
                    kind=kind,
                    status="review",
                    leg_a=ordered[0]["id"],
                    leg_b=None,
                    external_ref=ref,
                    amount_cents=amount,
                    evidence=evidence,
                    rule_id=None,
                    created_by=created_by,
                    variant="review:ambiguous_external",
                ),
                "txns": [],
            }
        )
    return {"matched": matched, "review": review, "unmatched": unmatched, "skipped": skipped, "consumed": consumed}


def _classify_pair(
    a: Mapping[str, Any], b: Mapping[str, Any], patterns: Mapping[str, Sequence[str]]
) -> tuple[str | None, str | None]:
    # In a card payment, `a` is the bank outflow (< 0) and `b` is the credit-card inflow (> 0).
    if b.get("account_type") == "credit_card" and b.get("bank_says_payment") is False:
        # The issuer labels this credit a purchase category (a refund, a return): it is no transfer leg.
        return None, None
    if b.get("account_type") == "credit_card" and a.get("account_type") != "credit_card":
        return "card_payment", None
    for txn in (a, b):
        hit = _match_descriptor(str(txn["description"]), patterns, _DESCRIPTOR_KIND_ORDER)
        if hit is not None:
            return hit[0], f"pattern:{hit[0]}:{hit[1]}"
    if a.get("account_type") == "credit_card":
        return None, None
    return "own_account", None

def _plan_internal_pairs(
    pool: Sequence[Mapping[str, Any]],
    *,
    cfg: Mapping[str, Any],
    patterns: Mapping[str, Sequence[str]],
    state: _LinkState,
    consumed: set[str],
    window: tuple[str | None, str | None],
    created_by: str,
    sales_platforms: Mapping[int, Sequence[str]],
) -> dict[str, Any]:
    lo, hi = window

    def in_window(txn: Mapping[str, Any]) -> bool:
        day = str(txn["date"])[:10]
        return (lo is None or day >= lo) and (hi is None or day <= hi)

    live = [t for t in pool if t["id"] not in state.matched_ids and t["id"] not in consumed]
    outflows = [t for t in live if int(t["amount_cents"]) < 0]
    inflows_by_cents: dict[int, list[Mapping[str, Any]]] = {}
    for t in live:
        if int(t["amount_cents"]) > 0:
            inflows_by_cents.setdefault(int(t["amount_cents"]), []).append(t)

    edges: list[tuple[Mapping[str, Any], Mapping[str, Any], str, str | None, int]] = []
    for a in outflows:
        for b in inflows_by_cents.get(-int(a["amount_cents"]), []):
            if a["account_id"] is None or b["account_id"] is None or a["account_id"] == b["account_id"]:
                continue
            if frozenset((a["id"], b["id"])) in state.rejected_pairs:
                continue
            kind, rule_id = _classify_pair(a, b, patterns)
            if kind is None:
                continue
            gap = abs((_day(b["date"]) - _day(a["date"])).days)
            if gap > _lag_for(cfg, kind):
                continue
            edges.append((a, b, kind, rule_id, gap))

    parent: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b, *_ in edges:
        ra, rb = find(a["id"]), find(b["id"])
        if ra != rb:
            parent[ra] = rb

    components: dict[str, list[tuple[Any, ...]]] = {}
    for edge in edges:
        components.setdefault(find(edge[0]["id"]), []).append(edge)

    matched: list[dict[str, Any]] = []
    review: list[dict[str, Any]] = []
    paired_ids: set[str] = set()
    for _root, comp in sorted(components.items(), key=lambda kv: sorted(e[0]["id"] for e in kv[1])[0]):
        a_ids = {e[0]["id"] for e in comp}
        b_ids = {e[1]["id"] for e in comp}
        legs: dict[str, Mapping[str, Any]] = {}
        for a, b, *_ in comp:
            legs[a["id"]] = a
            legs[b["id"]] = b
        paired_ids.update(legs)
        if not any(in_window(leg) for leg in legs.values()):
            continue
        if len(comp) == 1 and len(a_ids) == 1 and len(b_ids) == 1:
            a, b, kind, rule_id, gap = comp[0]
            evidence = {
                "lag_days_apart": gap,
                "amount_cents": abs(int(a["amount_cents"])),
                "out": _brief(a),
                "in": _brief(b),
            }
            matched.append(
                {
                    "row": _link_row(
                        kind=kind,
                        status="matched",
                        leg_a=a["id"],
                        leg_b=b["id"],
                        external_ref=None,
                        amount_cents=abs(int(a["amount_cents"])),
                        evidence=evidence,
                        rule_id=rule_id,
                        created_by=created_by,
                    ),
                    "txns": [a, b],
                }
            )
            continue
        # Anchor both the identity and displayed leg on the deterministic outflow.
        anchor = legs[min(a_ids)]
        kinds = sorted({e[2] for e in comp})
        candidates = []
        for leg_id in sorted(legs, key=lambda i: (str(legs[i]["date"]), i)):
            if leg_id == anchor["id"]:
                continue
            candidates.append({**_brief(legs[leg_id]), "side": "outflow" if leg_id in a_ids else "inflow"})
        evidence = {
            "reason": "ambiguous_candidates",
            "kind": kinds[0],
            "candidates": candidates,
            "edges": sorted([e[0]["id"], e[1]["id"]] for e in comp),
        }
        row = _link_row(
            kind=kinds[0],
            status="review",
            leg_a=anchor["id"],
            leg_b=None,
            external_ref=None,
            amount_cents=abs(int(anchor["amount_cents"])),
            evidence=evidence,
            rule_id=None,
            created_by=created_by,
            variant="review:ambiguous",
        )
        review.append({"row": row, "txns": []})

    # Descriptor says transfer, but no counterpart leg exists in the ledger. A deposit from a revenue platform whose own
    # activity is not in the ledger is a sale arriving (`revenue_platforms`), not a transfer: it is not asked about.
    for txn in live:
        if txn["id"] in paired_ids or not in_window(txn) or txn["id"] in state.rejected_leg_ids:
            continue
        if int(txn["amount_cents"]) > 0 and any(
            description_names_payer(txn["description"], name) for name in sales_platforms.get(_day(txn["date"]).year, ())
        ):
            continue
        hit = _match_descriptor(str(txn["description"]), patterns, _DESCRIPTOR_KIND_ORDER)
        if hit is None:
            continue
        kind = "card_payment" if txn.get("account_type") == "credit_card" else hit[0]
        evidence = {
            "reason": "counterpart_not_ingested",
            "pattern": hit[1],
            "kind": kind,
            "leg": _brief(txn),
        }
        review.append(
            {
                "row": _link_row(
                    kind=kind,
                    status="review",
                    leg_a=txn["id"],
                    leg_b=None,
                    external_ref=None,
                    amount_cents=abs(int(txn["amount_cents"])),
                    evidence=evidence,
                    rule_id=f"pattern:{hit[0]}:{hit[1]}",
                    created_by=created_by,
                    variant="review:counterpart_not_ingested",
                ),
                "txns": [],
            }
        )
    return {"matched": matched, "review": review}


def _referenced_leg_ids(row: Mapping[str, Any]) -> set[str]:
    legs = {row.get("leg_a_txn_id"), row.get("leg_b_txn_id")} - {None, ""}
    evidence = _parse_json(row.get("evidence"), {})
    if isinstance(evidence, Mapping):
        for cand in evidence.get("candidates") or []:
            if isinstance(cand, Mapping) and cand.get("txn_id"):
                legs.add(str(cand["txn_id"]))
        for edge in evidence.get("edges") or []:
            if isinstance(edge, (list, tuple)):
                legs.update(str(e) for e in edge if e)
    return {str(leg) for leg in legs}


def _ambiguous_component_leg_ids(row: Mapping[str, Any], evidence: Mapping[str, Any]) -> set[str]:
    legs = {row.get("leg_a_txn_id"), row.get("leg_b_txn_id")} - {None, ""}
    for candidate in evidence.get("candidates") or []:
        if (
            isinstance(candidate, Mapping)
            and candidate.get("side") in ("outflow", "inflow")
            and candidate.get("txn_id")
        ):
            legs.add(str(candidate["txn_id"]))
    for edge in evidence.get("edges") or []:
        if isinstance(edge, (list, tuple)):
            legs.update(str(leg) for leg in edge if leg)
    return {str(leg) for leg in legs}


def _inherit_leg_history(
    conn: sqlite3.Connection, stale_row: Mapping[str, Any], shared_leg_ids: set[str], target_row: dict[str, Any]
) -> None:
    """Carry a superseded link's pre-match leg history into its replacement's evidence."""
    if not shared_leg_ids:
        return
    history = _batch_leg_history(conn, str(stale_row["id"]))
    evidence = _parse_json(target_row.get("evidence"), {})
    if not isinstance(evidence, dict):
        evidence = {}
    inherited = evidence.get("inherited_leg_history")
    merged: dict[str, Any] = dict(inherited) if isinstance(inherited, Mapping) else {}
    for leg_id in sorted(shared_leg_ids):
        if leg_id in history:
            before, applied = history[leg_id]
            merged[leg_id] = {"before": before, "applied": applied}
    if merged:
        evidence["inherited_leg_history"] = merged
        target_row["evidence"] = json.dumps(evidence, sort_keys=True)


def _assemble_plan(
    conn: sqlite3.Connection,
    state: _LinkState,
    *,
    matched: Sequence[Mapping[str, Any]],
    review: Sequence[Mapping[str, Any]],
) -> tuple[list[LedgerRowChange], list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[LedgerRowChange] = []
    matched_out: list[dict[str, Any]] = []
    review_out: list[dict[str, Any]] = []
    new_matched_ids: set[str] = set()
    new_matched_refs: set[str] = set()
    new_matched_by_leg: dict[str, dict[str, Any]] = {}
    effect_txns: list[Mapping[str, Any]] = []

    for item in matched:
        row = item["row"]
        existing = state.by_id.get(row["id"])
        if existing is not None and existing["status"] == "rejected":
            continue
        rows.append(LedgerRowChange(table_name="transfer_links", row_pk=row["id"], old=None, new=row))
        matched_out.append(_public_link(row))
        new_matched_ids.add(row["leg_a_txn_id"])
        if row["leg_b_txn_id"]:
            new_matched_ids.add(row["leg_b_txn_id"])
        if row["external_ref"]:
            new_matched_refs.add(str(row["external_ref"]))
        new_matched_by_leg[row["leg_a_txn_id"]] = row
        if row["leg_b_txn_id"]:
            new_matched_by_leg[row["leg_b_txn_id"]] = row
        effect_txns.extend(item["txns"])

    new_review_ids: set[str] = set()
    new_internal_ambiguous_leg_ids: set[str] = set()
    new_internal_counterpart_anchor_ids: set[str] = set()
    new_external_review_leg_ids: dict[tuple[str, str], set[str]] = {}
    for item in review:
        row = item["row"]
        existing = state.by_id.get(row["id"])
        if existing is not None and existing["status"] in ("rejected", "matched"):
            continue
        new_review_ids.add(row["id"])
        evidence = _parse_json(row["evidence"], {})
        if isinstance(evidence, Mapping):
            reason = evidence.get("reason")
            if row["external_ref"] is None and reason == "ambiguous_candidates":
                new_internal_ambiguous_leg_ids.update(_ambiguous_component_leg_ids(row, evidence))
            elif row["external_ref"] is None and reason == "counterpart_not_ingested":
                new_internal_counterpart_anchor_ids.add(row["leg_a_txn_id"])
            elif row["external_ref"] is not None and reason == "ambiguous_candidates":
                # Separate payouts remain independent questions even when their candidates overlap.
                scope = (row["kind"], row["external_ref"])
                new_external_review_leg_ids.setdefault(scope, set()).update(_referenced_leg_ids(row))
        review_out.append(_public_link(row))
        if existing is None:
            rows.append(LedgerRowChange(table_name="transfer_links", row_pk=row["id"], old=None, new=row))
        elif existing["evidence"] != row["evidence"] or existing["kind"] != row["kind"]:
            rows.append(
                LedgerRowChange(
                    table_name="transfer_links",
                    row_pk=row["id"],
                    old={"kind": existing["kind"], "evidence": existing["evidence"]},
                    new={"kind": row["kind"], "evidence": row["evidence"]},
                )
            )

    # Ambiguous questions track their component; missing counterparts track only their anchor.
    new_matched_row_ids = {item["row"]["id"] for item in matched}
    for existing in state.rows:
        if existing["id"] in new_matched_row_ids or existing["id"] in new_review_ids:
            continue
        if existing["status"] == "review":
            legs = {existing["leg_a_txn_id"], existing["leg_b_txn_id"]} - {None}
            evidence = _parse_json(existing["evidence"], {})
            review_overlap: set[str] = set()
            if isinstance(evidence, Mapping):
                reason = evidence.get("reason")
                if existing["external_ref"] is None and reason in ("ambiguous_candidates", "counterpart_not_ingested"):
                    anchor = existing["leg_a_txn_id"]
                    if anchor in new_internal_counterpart_anchor_ids or anchor in new_internal_ambiguous_leg_ids:
                        review_overlap.add(anchor)
                    if reason == "ambiguous_candidates":
                        review_overlap.update(
                            _ambiguous_component_leg_ids(existing, evidence) & new_internal_ambiguous_leg_ids
                        )
                elif existing["external_ref"] is not None and reason == "ambiguous_candidates":
                    scope = (existing["kind"], existing["external_ref"])
                    review_overlap = _referenced_leg_ids(existing) & new_external_review_leg_ids.get(scope, set())
            if legs & new_matched_ids or review_overlap:
                old = {k: v for k, v in existing.items() if k not in ("created_at", "updated_at")}
                rows.append(LedgerRowChange(table_name="transfer_links", row_pk=existing["id"], old=old, new=None))
        elif existing in state.stale_matched_rows:
            legs = {existing["leg_a_txn_id"], existing["leg_b_txn_id"]} - {None}
            ref_hit = bool(existing["external_ref"] and str(existing["external_ref"]) in new_matched_refs)
            if (legs & new_matched_ids) or ref_hit:
                shared = legs & new_matched_ids
                if ref_hit and not shared:
                    shared = legs
                for leg_id in sorted(shared):
                    target = new_matched_by_leg.get(leg_id)
                    if target is not None:
                        _inherit_leg_history(conn, existing, {leg_id}, target)
                old = {k: v for k, v in existing.items() if k not in ("created_at", "updated_at")}
                rows.append(LedgerRowChange(table_name="transfer_links", row_pk=existing["id"], old=old, new=None))
    # Plan ordering: link rows first, then leg effects (category insert leads its updates).
    rows.extend(_effect_rows(conn, effect_txns))
    return rows, matched_out, review_out


def _window_bounds(date_from: str | None, date_to: str | None) -> tuple[str | None, str | None]:
    lo = _day(date_from).isoformat() if date_from else None
    hi = _day(date_to).isoformat() if date_to else None
    return lo, hi


def _shift(day_iso: str | None, days: int) -> date | None:
    if day_iso is None:
        return None
    return _day(day_iso) + timedelta(days=days)


def _detect_next_command(
    year: int | None, lo: str | None, hi: str | None, plan_hash: str, reason: str | None
) -> str:
    """The commit of this preview, selecting the window as the caller did: ``--year`` and any date given."""
    parts = ["finance_cli txn transfers detect"]
    if year is not None:
        parts.append(f"--year {int(year)}")
    if lo:
        parts.append(f"--from {lo}")
    if hi:
        parts.append(f"--to {hi}")
    parts.append(f"--expect-plan {plan_hash}")
    parts.append("--commit")
    parts.append(f'--reason "{_reason_or_placeholder(reason)}"')
    return " ".join(parts)


def _proposal_rows(pool: Sequence[Mapping[str, Any]], links: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Every ledger row a proposed link or review question names, by id: its brief and the account it sits in, as a
    person reads it (name and last four)."""
    by_id = {str(txn["id"]): txn for txn in pool}
    ids: list[str] = []
    for link in links:
        ids.extend(str(leg) for leg in (link.get("leg_a_txn_id"), link.get("leg_b_txn_id")) if leg)
        ids.extend(str(cand["txn_id"]) for cand in link["evidence"].get("candidates") or [] if cand.get("txn_id"))
    rows: dict[str, dict[str, Any]] = {}
    for txn_id in dict.fromkeys(ids):
        txn = by_id.get(txn_id)
        if txn is None:
            continue
        name = str(txn.get("account_name") or txn.get("institution_name") or txn.get("account_id") or "")
        ending = str(txn.get("card_ending") or "")
        account = f"{name} ••{ending}" if ending and ending not in name else name
        rows[txn_id] = {**_brief(txn), "account": account, "account_type": txn.get("account_type")}
    return rows


def detect_transfers(
    conn: sqlite3.Connection,
    date_from: str | None = None,
    date_to: str | None = None,
    cfg: Mapping[str, Any] | None = None,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    external_legs: Sequence[Mapping[str, Any]] | None = None,
    year: int | None = None,
) -> dict[str, Any]:
    """Pair transfer legs in ``[date_from, date_to]``; preview by default. ``year`` selects that calendar year (a date
    given sets its own end), and the printed commit then selects it the same way."""
    effective = load_transfer_config(conn, override=cfg)
    patterns = load_transfer_patterns(conn)
    state = _LinkState(conn)
    lo, hi = _window_bounds(
        date_from or (f"{int(year):04d}-01-01" if year is not None else None),
        date_to or (f"{int(year):04d}-12-31" if year is not None else None),
    )
    lag = _max_lag(effective)
    created_by = "detector"

    pool_lo = _shift(lo, -lag)
    pool_hi = _shift(hi, lag)
    legs = list(external_legs or [])
    leg_days = [_day(leg.get("date")) for leg in legs if isinstance(leg, Mapping) and leg.get("date")]
    if leg_days:
        if pool_lo is not None:
            pool_lo = min(pool_lo, min(leg_days) - timedelta(days=lag))
        if pool_hi is not None:
            pool_hi = max(pool_hi, max(leg_days) + timedelta(days=lag))
    pool = _load_pool(conn, pool_lo, pool_hi)

    ext = {"matched": [], "review": [], "unmatched": [], "skipped": [], "consumed": set()}
    if legs:
        ext = _plan_external_legs(
            pool, legs, cfg=effective, default_kind="processor_payout", state=state, created_by=created_by
        )
    internal = _plan_internal_pairs(
        pool,
        cfg=effective,
        patterns=patterns,
        state=state,
        consumed=ext["consumed"],
        window=(lo, hi),
        created_by=created_by,
        sales_platforms={
            year: [platform["name"] for platform in revenue_platforms(conn, year) if not platform["activity_ingested"]]
            for year in sorted({_day(txn["date"]).year for txn in pool})
        },
    )
    rows, matched_out, review_out = _assemble_plan(
        conn,
        state,
        matched=[*ext["matched"], *internal["matched"]],
        review=[*ext["review"], *internal["review"]],
    )
    plan = LedgerPlan(
        op="transfers.detect",
        selector={"date_from": lo, "date_to": hi, "config": effective, "external_legs": len(legs)},
        reason=reason,
        rows=rows,
    )
    extra = {
        "matched_count": len(matched_out),
        "review_count": len(review_out),
        "matched": matched_out,
        "review": review_out,
        "unmatched": ext["unmatched"],
        "skipped": ext["skipped"],
        "rows": _proposal_rows(pool, [*matched_out, *review_out]),
    }
    return _finish(
        conn,
        plan,
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=_detect_next_command(
            year, lo if date_from or year is None else None, hi if date_to or year is None else None, plan.hash, reason
        ),
        extra=extra,
    )


def link_transfer_candidates(
    conn: sqlite3.Connection,
    legs: Sequence[Mapping[str, Any]],
    *,
    kind: str = "processor_payout",
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
    cfg: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Shared hook: match external payout legs to deposits already in the ledger."""
    kind = _validate_kind(kind)
    legs = list(legs or [])
    effective = load_transfer_config(conn, override=cfg)
    state = _LinkState(conn)
    lag = _max_lag(effective)
    leg_days = [_day(leg.get("date")) for leg in legs if isinstance(leg, Mapping) and leg.get("date")]
    if len(leg_days) != len(legs):
        raise ValueError("each external leg requires a date")
    pool = (
        _load_pool(conn, min(leg_days) - timedelta(days=lag), max(leg_days) + timedelta(days=lag))
        if leg_days
        else []
    )
    ext = _plan_external_legs(
        pool, legs, cfg=effective, default_kind=kind, state=state, created_by=_created_by(actor)
    )
    rows, matched_out, review_out = _assemble_plan(conn, state, matched=ext["matched"], review=ext["review"])
    plan = LedgerPlan(
        op="transfers.link_candidates",
        selector={"kind": kind, "legs": [dict(leg) for leg in legs], "config": effective},
        reason=reason,
        rows=rows,
    )
    return _finish(
        conn,
        plan,
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=None,
        extra={
            "matched_count": len(matched_out),
            "review_count": len(review_out),
            "matched": matched_out,
            "review": review_out,
            "unmatched": ext["unmatched"],
            "skipped": ext["skipped"],
        },
    )


_STRIPE_LEGACY_NOTE_RE = re.compile(r"Stripe payout\s+(\S+)")
_STRIPE_LEGACY_SQL = """
    SELECT t.id, t.account_id, t.date, t.description, t.amount_cents, t.notes,
           t.is_active, t.inactive_reason, t.removed_at, t.is_payment,
           t.category_id, t.category_source, t.split_group_id
      FROM transactions t
     WHERE t.is_active = 0
       AND (t.notes LIKE '%Deduped: Stripe payout%' OR t.inactive_reason = 'stripe_legacy')
     ORDER BY t.date, t.id
"""


def _legacy_payout_ref(txn: Mapping[str, Any]) -> str:
    match = _STRIPE_LEGACY_NOTE_RE.search(str(txn["notes"] or ""))
    if match:
        return match.group(1).strip()
    return f"stripe_legacy_{txn['id']}"


def migrate_stripe_dedup(
    conn: sqlite3.Connection,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    """Re-activate deposits the legacy Stripe dedup deactivated and link them as processor payouts.

    Each legacy row (``is_active = 0`` with a ``Deduped: Stripe payout <id>`` note or
    ``inactive_reason = 'stripe_legacy'``) becomes active, ``is_payment = 1`` in Payments &
    Transfers, with a matched ``processor_payout`` link carrying the payout id. Preview by default.
    """
    state = _LinkState(conn)
    legacy = [_row(r) for r in conn.execute(_STRIPE_LEGACY_SQL).fetchall()]
    category_id, category_insert = _payments_category(conn)
    created_by = _created_by(actor)

    link_rows: list[LedgerRowChange] = []
    txn_rows: list[LedgerRowChange] = []
    migrated: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    seen_refs: set[str] = set()
    for txn in legacy:
        txn_id = str(txn["id"])
        ref = _legacy_payout_ref(txn)
        if str(txn.get("removed_at") or "").strip():
            skipped.append({"txn_id": txn_id, "external_ref": ref, "reason": "plaid_removed"})
            continue
        link = _link_row(
            kind="processor_payout",
            status="matched",
            leg_a=txn_id,
            leg_b=None,
            external_ref=ref,
            amount_cents=abs(int(txn["amount_cents"])),
            evidence={
                "migrated_from": "stripe_dedup",
                "external": {"external_ref": ref},
                "deposit": _brief(txn),
            },
            rule_id=None,
            created_by=created_by,
        )
        if str(txn["split_group_id"] or "").strip():
            skipped.append({"txn_id": txn_id, "external_ref": ref, "reason": "split_leg"})
            continue
        if link["id"] in state.by_id or ref in state.settled_refs or ref in seen_refs:
            skipped.append({"txn_id": txn_id, "external_ref": ref, "reason": "already_linked_or_rejected"})
            continue
        seen_refs.add(ref)
        link_rows.append(LedgerRowChange(table_name="transfer_links", row_pk=link["id"], old=None, new=link))
        txn_rows.append(
            LedgerRowChange(
                table_name="transactions",
                row_pk=txn_id,
                old={
                    "is_active": int(txn["is_active"] or 0),
                    "inactive_reason": txn["inactive_reason"],
                    "removed_at": txn["removed_at"],
                    "is_payment": int(txn["is_payment"] or 0),
                    "category_id": txn["category_id"],
                    "category_source": txn["category_source"],
                },
                new={
                    "is_active": 1,
                    "inactive_reason": None,
                    "removed_at": None,
                    "is_payment": 1,
                    "category_id": category_id,
                    "category_source": "keyword_rule",
                },
            )
        )
        migrated.append(_public_link(link))

    rows: list[LedgerRowChange] = [*link_rows]
    if txn_rows and category_insert is not None:
        rows.append(category_insert)
    rows.extend(txn_rows)
    plan = LedgerPlan(op="transfers.migrate-stripe-dedup", selector={}, reason=reason, rows=rows)
    return _finish(
        conn,
        plan,
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=(
            f"finance_cli txn transfers migrate-stripe-dedup --expect-plan {plan.hash} --commit "
            f'--reason "{_reason_or_placeholder(reason)}"'
        ),
        extra={"legacy_count": len(migrated), "migrated": migrated, "skipped": skipped},
    )


# ---------------------------------------------------------------------------
# Review queue, link, reject, unlink
# ---------------------------------------------------------------------------

def review_transfers(conn: sqlite3.Connection, *, year: int | None = None) -> dict[str, Any]:
    rows = conn.execute(
        "SELECT * FROM transfer_links WHERE status = 'review' ORDER BY created_at, id"
    ).fetchall()
    items: list[dict[str, Any]] = []
    for raw in rows:
        row = _row(raw)
        evidence = _parse_json(row["evidence"], {})
        ids = [row["leg_a_txn_id"]] + ([row["leg_b_txn_id"]] if row["leg_b_txn_id"] else [])
        txns = _load_txns(conn, ids)
        if year is not None:
            year_prefix = f"{int(year):04d}-"
            cand_dates = [
                str(c.get("date") or "")
                for c in (evidence.get("candidates") or [])
                if isinstance(c, Mapping)
            ]
            ext_date = str((evidence.get("external") or {}).get("date") or "") if isinstance(evidence.get("external"), Mapping) else ""
            leg_dates = [str(txns[i]["date"]) for i in ids if i in txns]
            if not any(d.startswith(year_prefix) for d in [*leg_dates, *cand_dates, ext_date]):
                continue
        reason = evidence.get("reason")
        next_commands: list[str] = []
        if reason == "ambiguous_candidates":
            edges = evidence.get("edges") or []
            for edge in edges:
                next_commands.append(
                    f'finance_cli txn transfers link --a {edge[0]} --b {edge[1]} --reason "..."'
                )
            if row["external_ref"]:
                for cand in evidence.get("candidates", []):
                    next_commands.append(
                        f'finance_cli txn transfers link --a {cand["txn_id"]} --external-ref {row["external_ref"]} '
                        f'--kind {row["kind"]} --reason "..."'
                    )
        else:
            next_commands.append(
                "ingest the counterpart account's statement, then rerun: finance_cli txn transfers detect"
            )
        next_commands.append(f'finance_cli txn transfers reject {row["id"]} --reason "..."')
        items.append(
            {
                "link_id": row["id"],
                "kind": row["kind"],
                "status": row["status"],
                "reason": reason,
                "external_ref": row["external_ref"],
                "amount_cents": int(row["amount_cents"]),
                "legs": [_brief(txns[i]) for i in ids],
                "candidates": evidence.get("candidates", []),
                "evidence": evidence,
                "next": next_commands,
            }
        )
    return {"items": items, "count": len(items), "year": year}


def _require_active_leg(txn: Mapping[str, Any]) -> None:
    if not int(txn.get("is_active") or 0):
        raise ValueError(f"Transaction {txn['id']} is inactive")
    if txn.get("split_group_id"):
        raise ValueError(f"Transaction {txn['id']} is part of a split; link the unsplit leg")


def _touching_review_rows(state: _LinkState, txn_ids: set[str]) -> list[dict[str, Any]]:
    out = []
    for row in state.rows:
        if row["status"] != "review":
            continue
        touched = {row["leg_a_txn_id"], row["leg_b_txn_id"]} - {None}
        for cand in _parse_json(row["evidence"], {}).get("candidates", []):
            if isinstance(cand, Mapping) and cand.get("txn_id"):
                touched.add(str(cand["txn_id"]))
        if touched & txn_ids:
            out.append(row)
    return out


def link_transfer(
    conn: sqlite3.Connection,
    *,
    a: str,
    b: str | None = None,
    external_ref: str | None = None,
    kind: str | None = None,
    reason: str | None = None,
    dry_run: bool = False,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    """Declared dual-path leaf: commits by default, ``dry_run`` previews."""
    if bool(b) == bool(external_ref):
        raise ValueError("provide exactly one of --b or --external-ref")
    if kind is not None:
        kind = _validate_kind(kind)
    ids = [a] + ([b] if b else [])
    if len(set(ids)) != len(ids):
        raise ValueError("--a and --b must be different transactions")
    txns = _load_txns(conn, ids)
    for txn in txns.values():
        _require_active_leg(txn)
    state = _LinkState(conn)
    already = state.matched_ids & set(ids)
    if already:
        raise ValueError(f"Transaction(s) {sorted(already)} already in a matched transfer link; unlink first")

    patterns = load_transfer_patterns(conn)
    if b:
        leg_out, leg_in = txns[a], txns[b]
        if int(leg_out["amount_cents"]) > 0 and int(leg_in["amount_cents"]) < 0:
            leg_out, leg_in = leg_in, leg_out
        if not (int(leg_out["amount_cents"]) < 0 < int(leg_in["amount_cents"])):
            raise ValueError("legs must have opposite signs (one outflow, one inflow)")
        if abs(int(leg_out["amount_cents"])) != int(leg_in["amount_cents"]):
            raise ValueError("legs must match on exact cents")
        if leg_out["account_id"] is None or leg_out["account_id"] == leg_in["account_id"]:
            raise ValueError("legs must be in two distinct accounts")
        derived_kind, rule_id = _classify_pair(leg_out, leg_in, patterns)
        effective_kind = kind or derived_kind or "own_account"
        link = _link_row(
            kind=effective_kind,
            status="matched",
            leg_a=leg_out["id"],
            leg_b=leg_in["id"],
            external_ref=None,
            amount_cents=abs(int(leg_out["amount_cents"])),
            evidence={"source": "manual", "out": _brief(leg_out), "in": _brief(leg_in)},
            rule_id=rule_id if kind is None else None,
            created_by=_created_by(actor),
        )
        effect = [leg_out, leg_in]
    else:
        leg = txns[a]
        ref = str(external_ref or "").strip()
        if not ref:
            raise ValueError("external_ref cannot be empty")
        if ref in state.settled_refs:
            raise ValueError(f"external_ref {ref!r} is already linked or rejected")
        if int(leg["amount_cents"]) <= 0:
            raise ValueError("processor payout leg must be a positive inflow (amount_cents > 0)")
        link = _link_row(
            kind=kind or "processor_payout",
            status="matched",
            leg_a=leg["id"],
            leg_b=None,
            external_ref=ref,
            amount_cents=abs(int(leg["amount_cents"])),
            evidence={"source": "manual", "deposit": _brief(leg)},
            rule_id=None,
            created_by=_created_by(actor),
        )
        effect = [leg]
    rows: list[LedgerRowChange] = []
    collision = state.by_id.get(link["id"])
    drop = {r["id"]: r for r in _touching_review_rows(state, set(ids))}
    for stale in state.stale_matched_rows:
        stale_legs = {stale["leg_a_txn_id"], stale["leg_b_txn_id"]} - {None}
        stale_ref = stale["external_ref"]
        if (stale_legs & set(ids)) or (external_ref and stale_ref == str(external_ref).strip()):
            drop[stale["id"]] = stale
            shared = stale_legs & set(ids)
            if not shared and external_ref and stale_ref == str(external_ref).strip():
                shared = stale_legs
            _inherit_leg_history(conn, stale, shared, link)
    if collision is not None:
        drop[collision["id"]] = collision
    for existing in drop.values():
        old = {k: v for k, v in existing.items() if k not in ("created_at", "updated_at")}
        rows.append(LedgerRowChange(table_name="transfer_links", row_pk=existing["id"], old=old, new=None))
    rows.append(LedgerRowChange(table_name="transfer_links", row_pk=link["id"], old=None, new=link))
    rows.extend(_effect_rows(conn, effect))
    plan = LedgerPlan(
        op="transfers.link",
        selector={"a": a, "b": b, "external_ref": external_ref, "kind": link["kind"]},
        reason=reason,
        rows=rows,
    )
    return _finish(
        conn,
        plan,
        commit=not dry_run,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=None,
        extra={"link": _public_link(link)},
    )


def reject_transfer(
    conn: sqlite3.Connection,
    *,
    link_id: str | None = None,
    a: str | None = None,
    b: str | None = None,
    reason: str | None = None,
    dry_run: bool = False,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    """Declared dual-path leaf: persist a rejection so the pair is never re-proposed."""
    if link_id and (a or b):
        raise ValueError("provide a link id or --a/--b, not both")
    state = _LinkState(conn)
    rows: list[LedgerRowChange] = []
    restored: list[dict[str, Any]] = []

    def _leg_held_by_other_active_match(leg_id: str, target_link_id: str) -> bool:
        stale_ids = {r["id"] for r in state.stale_matched_rows}
        for r in state.rows:
            if r["id"] == target_link_id or r["id"] in stale_ids or r["status"] != "matched":
                continue
            if leg_id in (r["leg_a_txn_id"], r["leg_b_txn_id"]):
                return True
        return False

    def _restore_matched_legs(matched_row: Mapping[str, Any]) -> None:
        target_id = str(matched_row["id"])
        history = _batch_leg_history(conn, target_id)
        for leg_id in [matched_row["leg_a_txn_id"], matched_row["leg_b_txn_id"]]:
            if not leg_id or leg_id not in history:
                continue
            if _leg_held_by_other_active_match(str(leg_id), target_id):
                continue
            before, applied = history[leg_id]
            current = conn.execute(
                "SELECT is_payment, category_id, category_source FROM transactions WHERE id = ?", (leg_id,)
            ).fetchone()
            if current is None:
                continue
            old_vals = {k: current[k] for k in applied if current[k] == applied[k] and applied[k] != before.get(k)}
            if not old_vals:
                continue
            new_vals = {k: before.get(k) for k in old_vals}
            rows.append(LedgerRowChange(table_name="transactions", row_pk=leg_id, old=old_vals, new=new_vals))
            restored.append({"txn_id": leg_id, "restored": new_vals})
    if link_id:
        existing = state.by_id.get(link_id)
        if existing is None:
            raise ValueError(f"Transfer link {link_id} not found")
        if existing["status"] == "rejected":
            raise ValueError(f"Transfer link {link_id} is already rejected")
        prev_status = str(existing["status"])
        rows.append(
            LedgerRowChange(
                table_name="transfer_links", row_pk=link_id, old={"status": prev_status}, new={"status": "rejected"}
            )
        )
        if prev_status == "matched":
            _restore_matched_legs(existing)
        target = _public_link(existing)
        target["status"] = "rejected"
    else:
        if not (a and b):
            raise ValueError("provide a link id, or both --a and --b")
        if a == b:
            raise ValueError("--a and --b must be different transactions")
        txns = _load_txns(conn, [a, b])
        leg_out, leg_in = txns[a], txns[b]
        if int(leg_out["amount_cents"]) > 0 and int(leg_in["amount_cents"]) < 0:
            leg_out, leg_in = leg_in, leg_out
        kind, rule_id = _classify_pair(leg_out, leg_in, load_transfer_patterns(conn))
        link = _link_row(
            kind=kind or "own_account",
            status="rejected",
            leg_a=leg_out["id"],
            leg_b=leg_in["id"],
            external_ref=None,
            amount_cents=abs(int(leg_out["amount_cents"])),
            evidence={"reason": "user_rejected", "out": _brief(leg_out), "in": _brief(leg_in)},
            rule_id=rule_id,
            created_by=_created_by(actor),
        )
        existing = state.by_id.get(link["id"])
        if existing is not None:
            if existing["status"] == "rejected":
                raise ValueError(f"Transfer link {existing['id']} is already rejected")
            prev_status = str(existing["status"])
            rows.append(
                LedgerRowChange(
                    table_name="transfer_links",
                    row_pk=existing["id"],
                    old={"status": prev_status},
                    new={"status": "rejected"},
                )
            )
            if prev_status == "matched":
                _restore_matched_legs(existing)
            target = _public_link(existing)
            target["status"] = "rejected"
        else:
            rows.append(LedgerRowChange(table_name="transfer_links", row_pk=link["id"], old=None, new=link))
            target = _public_link(link)
    plan = LedgerPlan(
        op="transfers.reject",
        selector={"link_id": link_id, "a": a, "b": b},
        reason=reason,
        rows=rows,
    )
    return _finish(
        conn,
        plan,
        commit=not dry_run,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=None,
        extra={"link": target},
    )


def _batch_leg_history(conn: sqlite3.Connection, link_id: str) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    """Old/new leg values from the live batch that inserted ``link_id``.

    A link that superseded a stale link also carries the stale link's
    pre-match values in ``evidence["inherited_leg_history"]``; those are
    returned for any leg the link's own batch did not record.
    """
    history: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
    link_row = conn.execute("SELECT evidence FROM transfer_links WHERE id = ?", (link_id,)).fetchone()
    if link_row is not None:
        evidence = _parse_json(link_row["evidence"], {})
        inherited = evidence.get("inherited_leg_history") if isinstance(evidence, Mapping) else None
        if isinstance(inherited, Mapping):
            for txn_id, entry in inherited.items():
                if not isinstance(entry, Mapping):
                    continue
                if isinstance(entry.get("before"), Mapping) or isinstance(entry.get("applied"), Mapping):
                    raw_before = entry.get("before") if isinstance(entry.get("before"), Mapping) else {}
                    raw_applied = entry.get("applied") if isinstance(entry.get("applied"), Mapping) else {}
                else:
                    raw_before, raw_applied = entry, {}
                before = {k: raw_before[k] for k in _LEG_EFFECT_FIELDS if k in raw_before}
                applied = {k: raw_applied[k] for k in _LEG_EFFECT_FIELDS if k in raw_applied}
                history[str(txn_id)] = (before, applied)
    batch = conn.execute(
        """
        SELECT b.id AS id
          FROM ledger_batch_rows r
          JOIN ledger_batches b ON b.id = r.batch_id
         WHERE r.table_name = 'transfer_links'
           AND r.row_pk = ?
           AND r.old_json IS NULL
           AND r.new_json IS NOT NULL
           AND b.status = 'committed'
         ORDER BY b.created_at DESC, b.rowid DESC
         LIMIT 1
        """,
        (link_id,),
    ).fetchone()
    if batch is None:
        return history
    for r in conn.execute(
        "SELECT row_pk, old_json, new_json FROM ledger_batch_rows WHERE batch_id = ? AND table_name = 'transactions'",
        (batch["id"],),
    ).fetchall():
        old = _parse_json(r["old_json"], None)
        new = _parse_json(r["new_json"], None)
        if isinstance(old, dict) and isinstance(new, dict):
            # Only the fields a matched link owns are rolled back; lifecycle fields written by the
            # same batch (e.g. migrate-stripe-dedup re-activation) stay as they are.
            applied = {k: new[k] for k in _LEG_EFFECT_FIELDS if k in new}
            before = {k: old[k] for k in applied if k in old}
            history[str(r["row_pk"])] = (before, applied)
    return history


def unlink_transfer(
    conn: sqlite3.Connection,
    link_id: str,
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    """Delete a link and restore its legs from the batch that matched them."""
    state = _LinkState(conn)
    existing = state.by_id.get(link_id)
    if existing is None:
        raise ValueError(f"Transfer link {link_id} not found")
    old = {k: v for k, v in existing.items() if k not in ("created_at", "updated_at")}
    rows: list[LedgerRowChange] = [LedgerRowChange(table_name="transfer_links", row_pk=link_id, old=old, new=None)]
    restored: list[dict[str, Any]] = []
    if existing["status"] == "matched":
        stale_ids = {r["id"] for r in state.stale_matched_rows}
        history = _batch_leg_history(conn, link_id)
        for leg_id in [existing["leg_a_txn_id"], existing["leg_b_txn_id"]]:
            if not leg_id or leg_id not in history:
                continue
            if any(
                r["id"] != link_id
                and r["id"] not in stale_ids
                and r["status"] == "matched"
                and leg_id in (r["leg_a_txn_id"], r["leg_b_txn_id"])
                for r in state.rows
            ):
                continue
            before, applied = history[leg_id]
            current = conn.execute(
                "SELECT is_payment, category_id, category_source FROM transactions WHERE id = ?", (leg_id,)
            ).fetchone()
            if current is None:
                continue
            # Only roll back fields that still hold the value the match wrote.
            old_vals = {k: current[k] for k in applied if current[k] == applied[k] and applied[k] != before.get(k)}
            if not old_vals:
                continue
            new_vals = {k: before.get(k) for k in old_vals}
            rows.append(LedgerRowChange(table_name="transactions", row_pk=leg_id, old=old_vals, new=new_vals))
            restored.append({"txn_id": leg_id, "restored": new_vals})
    plan = LedgerPlan(op="transfers.unlink", selector={"link_id": link_id}, reason=reason, rows=rows)
    return _finish(
        conn,
        plan,
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        next_command=(
            f'finance_cli txn transfers unlink {link_id} --expect-plan {plan.hash} --commit '
            f'--reason "{_reason_or_placeholder(reason)}"'
        ),
        extra={"link": _public_link(existing), "legs_restored": restored},
    )


__all__ = [
    "SETTINGS_KEY_CONFIG",
    "SETTINGS_KEY_PATTERNS",
    "TRANSFER_KINDS",
    "add_transfer_pattern",
    "detect_transfers",
    "link_transfer",
    "link_transfer_candidates",
    "list_transfer_patterns",
    "load_transfer_config",
    "load_transfer_patterns",
    "migrate_stripe_dedup",
    "reject_transfer",
    "review_transfers",
    "set_transfer_config",
    "unlink_transfer",
]
