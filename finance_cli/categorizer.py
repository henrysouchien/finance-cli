"""Vendor-memory based categorization engine."""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

from .commands.common import month_completeness, transaction_date_span
from .exceptions import NotFoundError
from .ledger_guard import LedgerPlan, LedgerRowChange, commit_plan
from .rulings import split_cents
from .user_rules import (
    UserRules,
    get_category_override,
    get_split_rule,
    load_rules,
    match_keyword_rule,
    match_payment_exclusion,
    match_payment_keyword,
    resolve_category_alias,
)

ID_TOKEN_RE = re.compile(r"\b(?:id|ref|txn|confirmation|conf|trace|auth)[:#\-\s]*[a-z0-9]{4,}\b", re.IGNORECASE)
DATE_TOKEN_RE = re.compile(r"\b\d{1,4}[/-]\d{1,2}[/-]\d{1,4}\b")
LONG_NUMBER_RE = re.compile(r"\b\d{5,}\b")
WHITESPACE_RE = re.compile(r"\s+")

PFC_PRIMARY_MAP: dict[str, str | None] = {
    "INCOME": "Income: Other",
    "TRANSFER_IN": None,
    "TRANSFER_OUT": None,
    "LOAN_PAYMENTS": "Bank Charges & Fees",
    "BANK_FEES": "Bank Charges & Fees",
    "ENTERTAINMENT": "Entertainment",
    "FOOD_AND_DRINK": "Dining",
    "GENERAL_MERCHANDISE": "Shopping",
    "HOME_IMPROVEMENT": "Home Improvement",
    "MEDICAL": "Health & Wellness",
    "PERSONAL_CARE": "Personal Expense",
    "GENERAL_SERVICES": "Professional Fees",
    "GOVERNMENT_AND_NON_PROFIT": "Donations",
    "TRANSPORTATION": "Transportation",
    "TRAVEL": "Travel",
    "RENT_AND_UTILITIES": "Utilities",
}


@dataclass(frozen=True)
class MatchResult:
    category_id: str | None
    category_source: str | None
    category_confidence: float | None
    category_rule_id: str | None
    matched_rule_id: str | None = None
    is_payment: bool = False
    resolved_use_type: str | None = None


def map_plaid_pfc_to_category(personal_finance_category: dict | None) -> tuple[str | None, bool]:
    """Return (local_category_name, is_payment_flag) for Plaid PFC objects."""
    if not personal_finance_category:
        return None, False

    primary = str(personal_finance_category.get("primary") or "").strip().upper()
    detailed = str(personal_finance_category.get("detailed") or "").strip().upper()

    if primary in {"TRANSFER_IN", "TRANSFER_OUT"}:
        return None, True

    if detailed == "INCOME_WAGES":
        return "Income: Salary", False
    if detailed == "INCOME_OTHER_INCOME":
        return "Income: Other", False
    if detailed.startswith("FOOD_AND_DRINK_GROCERIES"):
        return "Groceries", False
    if detailed.startswith("FOOD_AND_DRINK_COFFEE"):
        return "Coffee", False
    if detailed.startswith("FOOD_AND_DRINK_"):
        return "Dining", False
    if detailed.startswith("RENT_AND_UTILITIES_RENT"):
        return "Rent", False
    if detailed.startswith("RENT_AND_UTILITIES_"):
        return "Utilities", False
    if detailed.startswith("GOVERNMENT_AND_NON_PROFIT_TAX_PAYMENT"):
        return "Taxes", False
    if detailed.startswith("GOVERNMENT_AND_NON_PROFIT_DONATIONS"):
        return "Donations", False
    if detailed.startswith("GENERAL_SERVICES_INSURANCE"):
        return "Insurance", False
    if detailed.startswith("GENERAL_SERVICES_EDUCATION"):
        return "Professional Fees", False
    if detailed.startswith("GENERAL_SERVICES_CHILDCARE"):
        return "Childcare", False
    if detailed.startswith("TRANSPORTATION_GAS"):
        return "Transportation", False
    if detailed.startswith("LOAN_PAYMENTS_CREDIT_CARD_PAYMENT"):
        return None, True
    if detailed.startswith("LOAN_PAYMENTS_MORTGAGE_PAYMENT"):
        return "Rent", False

    mapped = PFC_PRIMARY_MAP.get(primary)
    if mapped is None:
        return None, primary in {"LOAN_PAYMENTS", "TRANSFER_IN", "TRANSFER_OUT"}
    return mapped, False


def source_label_is_payment(conn: sqlite3.Connection, label: str | None, rules: UserRules) -> bool | None:
    """Whether a provider's own label for a row (``source_category``: a CSV's Category, a Plaid PFC ``detailed``) says
    the row is a payment or transfer: True, False when it names another category (a card refund labelled Shopping),
    None when the label is absent or maps to no ledger category."""
    text = str(label or "").strip()
    if not text:
        return None
    primary = next((key for key in PFC_PRIMARY_MAP if text.startswith(key)), None) if text.isupper() else None
    if primary is not None:
        name, is_payment = map_plaid_pfc_to_category({"primary": primary, "detailed": text})
        return True if is_payment else (False if name else None)
    category_id = category_for_source_label(conn, text, rules)
    return None if category_id is None else _is_payments_category(conn, category_id)


def lookup_category_mapping(
    conn: sqlite3.Connection,
    source_category: str,
    source: str | None,
) -> str | None:
    """Read a mapping; application counters belong to the ledger mutation plan."""
    normalized = source_category.strip().lower()
    if not normalized:
        return None

    row = conn.execute(
        """
        SELECT category_id
          FROM category_mappings
         WHERE lower(source_category) = ?
           AND source = ?
           AND is_enabled = 1
        """,
        (normalized, source),
    ).fetchone()
    if row and row["category_id"]:
        return str(row["category_id"])

    row = conn.execute(
        """
        SELECT category_id
          FROM category_mappings
         WHERE lower(source_category) = ?
           AND source IS NULL
           AND is_enabled = 1
        """,
        (normalized,),
    ).fetchone()
    if row and row["category_id"]:
        return str(row["category_id"])

    return None


def category_for_source_label(conn: sqlite3.Connection, source_category: str, rules: UserRules) -> str | None:
    """The ledger category a provider's own label maps to, if any.

    A learned mapping first, then by name: a rules.yaml category alias or a ledger category of that name.
    ``match_transaction`` applies it after vendor memory and keyword rules.
    """
    return lookup_category_mapping(conn, source_category, source=None) or _category_id_for_name(
        conn, source_category, rules
    )


def normalize_description(description: str) -> str:
    text = description.strip().lower()
    text = ID_TOKEN_RE.sub(" ", text)
    text = DATE_TOKEN_RE.sub(" ", text)
    text = LONG_NUMBER_RE.sub(" ", text)
    text = WHITESPACE_RE.sub(" ", text)
    return text.strip()


def _fetch_rules(
    conn: sqlite3.Connection,
    normalized: str,
    use_type: str | None,
    exact_only: bool,
) -> list[sqlite3.Row]:
    params: list[object] = [normalized]
    where = ["is_enabled = 1"]

    if exact_only:
        where.append("description_pattern = ?")
    else:
        where.append("? LIKE description_pattern || '%' ")

    if use_type in {"Business", "Personal"}:
        where.append("use_type IN (?, 'Any')")
        params.append(use_type)
    else:
        where.append("use_type = 'Any'")

    query = f"""
        SELECT id, description_pattern, category_id, use_type, confidence, priority, match_count, is_confirmed
        FROM vendor_memory
        WHERE {' AND '.join(where)}
    """
    rows = conn.execute(query, tuple(params)).fetchall()

    if use_type in {"Business", "Personal"}:
        exact_use = [r for r in rows if r["use_type"] == use_type]
        if exact_use:
            return exact_use
    return rows


def _resolve_prefix_match(
    rows: list[sqlite3.Row],
    normalized: str,
    conn: sqlite3.Connection | None = None,
) -> MatchResult | None:
    if not rows:
        return None

    max_len = max(len(row["description_pattern"] or "") for row in rows)
    scoped = [row for row in rows if len(row["description_pattern"] or "") == max_len and normalized.startswith(row["description_pattern"])]
    if not scoped:
        return None

    max_priority = max(int(row["priority"] or 0) for row in scoped)
    scoped = [row for row in scoped if int(row["priority"] or 0) == max_priority]

    max_conf = max(float(row["confidence"] or 0.0) for row in scoped)
    scoped = [row for row in scoped if float(row["confidence"] or 0.0) == max_conf]

    max_match_count = max(int(row["match_count"] or 0) for row in scoped)
    scoped = [row for row in scoped if int(row["match_count"] or 0) == max_match_count]

    if len(scoped) > 1:
        return MatchResult(
            category_id=None,
            category_source="ambiguous",
            category_confidence=None,
            category_rule_id=None,
            matched_rule_id=None,
        )

    winner = scoped[0]
    confidence = 0.8
    if isinstance(winner, dict):
        is_confirmed = winner.get("is_confirmed", 1)
    else:
        try:
            is_confirmed = winner["is_confirmed"]
        except Exception:
            is_confirmed = 1

    if int(is_confirmed or 0) == 0:
        confidence = min(confidence, 0.7)

    resolved_use_type = str(winner["use_type"] or "").strip()
    if resolved_use_type not in {"Business", "Personal"}:
        resolved_use_type = None

    return MatchResult(
        category_id=winner["category_id"],
        category_source="auto_prefix",
        category_confidence=confidence,
        category_rule_id=winner["id"],
        matched_rule_id=winner["id"],
        is_payment=_is_payments_category(conn, winner["category_id"]),
        resolved_use_type=resolved_use_type,
    )


def _category_id_for_name(conn: sqlite3.Connection, category_name: str | None, rules: UserRules) -> str | None:
    if not category_name:
        return None

    canonical_name = resolve_category_alias(category_name, rules)
    if canonical_name is None:
        return None
    row = conn.execute(
        "SELECT id FROM categories WHERE lower(name) = lower(?)",
        (canonical_name,),
    ).fetchone()
    if row:
        return str(row["id"])
    return None


def _is_payments_category(conn: sqlite3.Connection | None, category_id: str | None) -> bool:
    """Return True when category_id refers to 'Payments & Transfers'."""
    if conn is None or not category_id:
        return False
    row = conn.execute("SELECT name FROM categories WHERE id = ?", (category_id,)).fetchone()
    return row is not None and str(row["name"]).lower() == "payments & transfers"


def _apply_split_rule(
    conn: sqlite3.Connection,
    txn_id: str,
    rules: UserRules,
) -> None:
    txn = conn.execute(
        """
        SELECT t.id, t.account_id, t.date, t.description, t.amount_cents, t.category_id,
               t.category_source, t.is_payment, t.is_recurring, t.is_reviewed,
               t.project_id, t.notes, t.source, t.raw_plaid_json, t.is_active,
               t.parent_transaction_id, t.split_group_id, c.name AS category_name
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.id = ?
        """,
        (txn_id,),
    ).fetchone()
    if not txn:
        return
    if int(txn["is_active"] or 0) != 1:
        return
    if txn["parent_transaction_id"]:
        return
    if txn["split_group_id"]:
        return

    existing_children = conn.execute(
        "SELECT 1 FROM transactions WHERE parent_transaction_id = ? LIMIT 1",
        (txn_id,),
    ).fetchone()
    if existing_children:
        return

    split_rule = get_split_rule(
        str(txn["description"] or ""),
        str(txn["category_name"] or ""),
        rules,
    )
    if not split_rule:
        return

    business_category_id = _category_id_for_name(conn, split_rule.business_category, rules)
    personal_category_id = _category_id_for_name(conn, split_rule.personal_category, rules)
    if not business_category_id or not personal_category_id:
        return

    amount_cents = int(txn["amount_cents"] or 0)
    business_amount_cents, personal_amount_cents = split_cents(int(amount_cents), int(round(float(split_rule.business_pct) * 100)))
    split_group_id = uuid.uuid4().hex
    business_pct = split_rule.business_pct / 100.0
    personal_pct = 1.0 - business_pct

    children = [
        ("Business", business_amount_cents, business_category_id, business_pct, "business"),
        ("Personal", personal_amount_cents, personal_category_id, personal_pct, "personal"),
    ]
    for use_type, child_amount_cents, child_category_id, child_pct, side in children:
        conn.execute(
            """
            INSERT INTO transactions (
                id,
                account_id,
                dedupe_key,
                date,
                description,
                amount_cents,
                category_id,
                category_source,
                category_confidence,
                category_rule_id,
                use_type,
                is_payment,
                is_recurring,
                is_reviewed,
                is_active,
                project_id,
                notes,
                source,
                raw_plaid_json,
                split_group_id,
                parent_transaction_id,
                split_pct,
                split_note
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'keyword_rule', 0.9, NULL, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uuid.uuid4().hex,
                txn["account_id"],
                f"split:{txn_id}:{split_group_id}:{side}",
                txn["date"],
                txn["description"],
                child_amount_cents,
                child_category_id,
                use_type,
                int(txn["is_payment"] or 0),
                int(txn["is_recurring"] or 0),
                int(txn["is_reviewed"] or 0),
                txn["project_id"],
                txn["notes"],
                txn["source"],
                txn["raw_plaid_json"],
                split_group_id,
                txn_id,
                child_pct,
                split_rule.note,
            ),
        )

    conn.execute(
        """
        UPDATE transactions
           SET is_active = 0,
               inactive_reason = 'split_parent',
               split_group_id = ?,
               split_note = ?,
               updated_at = datetime('now')
         WHERE id = ?
        """,
        (split_group_id, split_rule.note, txn_id),
    )


def match_transaction(
    conn: sqlite3.Connection,
    description: str,
    use_type: str | None = None,
    plaid_category: str | None = None,
    source_category: str | None = None,
    is_payment: bool = False,
    rules_path: Path | None = None,
    rules: UserRules | None = None,
) -> MatchResult | None:
    if rules is None:
        rules = load_rules(path=rules_path) if rules_path is not None else load_rules()

    # Priority 1: Payment keywords from rules.yaml (user-configured, highest priority)
    if match_payment_keyword(description, rules):
        payments_category_id = _category_id_for_name(conn, "Payments & Transfers", rules)
        if payments_category_id:
            return MatchResult(
                category_id=payments_category_id,
                category_source="keyword_rule",
                category_confidence=0.9,
                category_rule_id=None,
                matched_rule_id=None,
                is_payment=True,
            )

    # Priority 2: Payment exclusions suppress Plaid is_payment flag
    payment_excluded = False
    if is_payment and match_payment_exclusion(description, rules):
        is_payment = False
        payment_excluded = True

    normalized = normalize_description(description)
    if not normalized:
        # No normalizable description — honor Plaid is_payment if still set.
        if is_payment:
            payments_category_id = _category_id_for_name(conn, "Payments & Transfers", rules)
            if payments_category_id:
                return MatchResult(
                    category_id=payments_category_id,
                    category_source="keyword_rule",
                    category_confidence=0.9,
                    category_rule_id=None,
                    matched_rule_id=None,
                    is_payment=True,
                )
        return None

    # Priority 3: Vendor memory (exact match) — overrides Plaid is_payment.
    exact_rows = _fetch_rules(conn, normalized=normalized, use_type=use_type, exact_only=True)
    if exact_rows:
        winner = sorted(
            exact_rows,
            key=lambda row: (
                0 if row["use_type"] == use_type else 1,
                -int(row["priority"] or 0),
                -float(row["confidence"] or 0.0),
                -int(row["match_count"] or 0),
                row["id"],
            ),
        )[0]
        confidence = 1.0
        if int(winner["is_confirmed"] or 0) == 0:
            confidence = min(confidence, 0.7)
        return MatchResult(
            category_id=winner["category_id"],
            category_source="vendor_memory",
            category_confidence=confidence,
            category_rule_id=winner["id"],
            matched_rule_id=winner["id"],
            is_payment=_is_payments_category(conn, winner["category_id"]),
            resolved_use_type=(
                str(winner["use_type"]).strip()
                if str(winner["use_type"]).strip() in {"Business", "Personal"}
                else None
            ),
        )

    # Priority 4: Vendor memory (prefix match).
    prefix_rows = _fetch_rules(conn, normalized=normalized, use_type=use_type, exact_only=False)
    prefix = _resolve_prefix_match(prefix_rows, normalized, conn=conn)
    if prefix:
        return prefix

    # Priority 5: Plaid is_payment flag (demoted below vendor memory).
    if is_payment:
        payments_category_id = _category_id_for_name(conn, "Payments & Transfers", rules)
        if payments_category_id:
            return MatchResult(
                category_id=payments_category_id,
                category_source="keyword_rule",
                category_confidence=0.9,
                category_rule_id=None,
                matched_rule_id=None,
                is_payment=True,
            )

    # Priority 6+: keyword rules, category mappings, and plaid PFC fallback.
    keyword_match = match_keyword_rule(description, rules)
    if keyword_match:
        category_id = _category_id_for_name(conn, keyword_match.category, rules)
        if category_id:
            return MatchResult(
                category_id=category_id,
                category_source="keyword_rule",
                category_confidence=0.9,
                category_rule_id=None,
                matched_rule_id=None,
                is_payment=_is_payments_category(conn, category_id),
                resolved_use_type=keyword_match.use_type,
            )

    if source_category:
        mapping_id = category_for_source_label(conn, source_category, rules)
        if mapping_id:
            return MatchResult(
                category_id=mapping_id,
                category_source="category_mapping",
                category_confidence=0.8,
                category_rule_id=None,
                matched_rule_id=None,
                is_payment=_is_payments_category(conn, mapping_id),
            )

    if plaid_category:
        plaid_category_id = _category_id_for_name(conn, plaid_category, rules)
        return MatchResult(
            category_id=plaid_category_id,
            category_source="plaid",
            category_confidence=0.5,
            category_rule_id=None,
            matched_rule_id=None,
            is_payment=_is_payments_category(conn, plaid_category_id),
        )

    if payment_excluded:
        # Sentinel result: explicit non-payment without category assignment.
        return MatchResult(
            category_id=None,
            category_source=None,
            category_confidence=None,
            category_rule_id=None,
            matched_rule_id=None,
            is_payment=False,
        )

    return None


# Which rows automatic categorisation (the rules pass and the AI pass of `cat auto-categorize`) may change. A row
# whose category or use type a person or a ruling decided is not a candidate: a reviewed row or one the user
# categorised (`category_source='user'`), and a row a ruling application wrote (`category_source='ruling'`: both
# children of a split, and a row re-classified without splitting; a split parent is inactive). Such a row changes
# only by an explicit user action or by retiring or replacing the ruling.
_HAND_SOURCES_SQL = "('user', 'ruling')"
AUTO_CATEGORIZABLE_SQL = f"is_reviewed = 0 AND COALESCE(category_source, '') NOT IN {_HAND_SOURCES_SQL}"

# A category assigned without the user's hand: the rules pass, vendor memory, the AI pass, a bank file or Plaid set
# it. A row the user or a ruling categorised is the user's work, and a row with no recorded source is not claimed.
AUTO_CATEGORIZED_SQL = f"category_id IS NOT NULL AND COALESCE(category_source, 'user') NOT IN {_HAND_SOURCES_SQL}"


def auto_categorization(conn: sqlite3.Connection, today: date, months: int = 8) -> dict[str, Any]:
    """Share of active non-payment transactions categorised without the user's hand, per calendar month.

    ``months`` runs oldest first and ends with ``today``'s month; a month with no such transactions has
    ``rate`` None (no data, not 0%). ``handled_count`` is every active non-payment row ever so categorised.
    ``complete_months`` / ``partial_month_labels`` (``commands.common.month_completeness``): a rate is
    compared with another month's only when both months are complete.
    """
    index = today.year * 12 + today.month - 1
    keys = [f"{(index - back) // 12:04d}-{(index - back) % 12 + 1:02d}" for back in range(months - 1, -1, -1)]
    rows = {
        row[0]: (int(row[1]), int(row[2]))
        for row in conn.execute(
            f"""
            SELECT substr(date, 1, 7), COUNT(*), SUM(CASE WHEN {AUTO_CATEGORIZED_SQL} THEN 1 ELSE 0 END)
              FROM transactions
             WHERE is_active = 1 AND is_payment = 0 AND date >= ? AND date < ?
             GROUP BY substr(date, 1, 7)
            """,
            (f"{keys[0]}-01", f"{(index + 1) // 12:04d}-{(index + 1) % 12 + 1:02d}-01"),
        )
    }
    handled = conn.execute(
        f"SELECT COUNT(*) FROM transactions WHERE is_active = 1 AND is_payment = 0 AND {AUTO_CATEGORIZED_SQL}"
    ).fetchone()[0]
    series = []
    for key in keys:
        total, auto = rows.get(key, (0, 0))
        series.append({
            "month": key,
            "transaction_count": total,
            "auto_count": auto,
            "rate": round(auto / total, 4) if total else None,
        })
    return {
        "months": series,
        "handled_count": int(handled),
        **month_completeness(transaction_date_span(conn), keys, today),
    }


def plan_match(
    conn: sqlite3.Connection,
    txn_id: str,
    result: MatchResult,
    rules_path: Path | None = None,
) -> list[LedgerRowChange]:
    """Plan the exact changes for a match without mutating the ledger.

    Counters use the latest matched transaction date, not the wall clock, so
    approval hashes remain stable between preview and commit. The caller selects rows by `AUTO_CATEGORIZABLE_SQL`.
    """
    fetched = conn.execute("SELECT * FROM transactions WHERE id = ?", (txn_id,)).fetchone()
    if fetched is None:
        return []
    row = dict(fetched)
    has_links = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='transfer_links'"
    ).fetchone()
    if has_links and conn.execute(
        """SELECT 1 FROM transfer_links WHERE status='matched'
           AND (leg_a_txn_id=? OR leg_b_txn_id=?)""", (txn_id, txn_id)
    ).fetchone():
        return []
    rules = load_rules(path=rules_path) if rules_path is not None else load_rules()
    values = {
        "category_id": result.category_id,
        "category_source": result.category_source,
        "category_confidence": result.category_confidence,
        "category_rule_id": result.category_rule_id,
    }
    if row.get("use_type") is None:
        use_type = result.resolved_use_type
        if use_type not in {"Business", "Personal"} and result.category_id:
            category = conn.execute(
                "SELECT name FROM categories WHERE id=?", (result.category_id,)
            ).fetchone()
            if category:
                use_type = get_category_override(category["name"], result.category_source or "", rules)
        if use_type in {"Business", "Personal"}:
            values["use_type"] = use_type
    if result.category_source not in ("ambiguous", None):
        values["is_payment"] = int(result.is_payment)
    changed = {key: value for key, value in values.items() if row.get(key) != value}
    if not changed:
        return []
    changes = [LedgerRowChange(
        table_name="transactions", row_pk=txn_id,
        old={key: row.get(key) for key in changed}, new=changed,
    )]
    counter_table = None
    counter = None
    if result.matched_rule_id:
        counter_table = "vendor_memory"
        counter = conn.execute(
            "SELECT id, match_count, last_matched FROM vendor_memory WHERE id=?",
            (result.matched_rule_id,),
        ).fetchone()
    elif result.category_source == "category_mapping" and row.get("source_category"):
        counter_table = "category_mappings"
        counter = conn.execute(
            """SELECT id, match_count, last_matched FROM category_mappings
               WHERE lower(source_category)=lower(?) AND source IS NULL AND is_enabled=1""",
            (str(row["source_category"]).strip(),),
        ).fetchone()
    if counter is not None:
        last_matched = max(str(counter["last_matched"] or ""), str(row.get("date") or "")) or None
        changes.append(LedgerRowChange(
            table_name=counter_table, row_pk=counter["id"],
            old={"match_count": counter["match_count"], "last_matched": counter["last_matched"]},
            new={"match_count": int(counter["match_count"] or 0) + 1, "last_matched": last_matched},
        ))
    return changes


def apply_match(
    conn: sqlite3.Connection,
    txn_id: str,
    result: MatchResult,
    dry_run: bool = False,
    rules_path: Path | None = None,
) -> bool:
    """Return whether a match changes the ledger, committing unless ``dry_run``.

    Preview and commit use the same change plan; an already-applied match returns
    False in either mode. Legacy YAML split rules never execute through this path.
    """
    changes = plan_match(conn, txn_id, result, rules_path=rules_path)
    if not changes:
        return False
    if not dry_run:
        commit_plan(conn, LedgerPlan(
            op="cat.auto-categorize", selector={"ids": [txn_id]},
            reason="Apply categorization match (legacy helper)", rows=changes,
        ))
    return True


def explain_transaction_matching(
    conn: sqlite3.Connection,
    txn_id: str,
    rules: UserRules | None = None,
) -> dict:
    """Evaluate every tier, including shadowed candidates, without writes.

    Vendor candidates use the matcher's SQL LIKE lookup before its existing
    literal-prefix and ranking guards; wildcard matches can suppress a shorter
    literal prefix without themselves becoming the winner.
    """
    fetched = conn.execute("SELECT * FROM transactions WHERE id=?", (txn_id,)).fetchone()
    if fetched is None:
        raise NotFoundError(f"Transaction '{txn_id}' not found")
    txn = dict(fetched)
    rules = rules if rules is not None else load_rules()
    description = str(txn.get("description") or "")
    normalized = normalize_description(description)
    use_type = txn.get("use_type")
    waterfall: list[dict] = []

    def entry(tier, candidates, would_set=None, why=None):
        item = {
            "tier": tier, "matched": bool(candidates),
            "why": why or ("matching candidates evaluated" if candidates else "no matching candidates"),
            "would_set": would_set, "candidates": candidates,
        }
        waterfall.append(item)
        return item

    payments_id = _category_id_for_name(conn, "Payments & Transfers", rules)
    payment_candidates = [
        {"pattern": pattern} for pattern in rules.payment_keywords
        if pattern.lower() in description.lower()
    ]
    entry("payment_keyword", payment_candidates,
          {"category_id": payments_id, "is_payment": True} if payment_candidates and payments_id else None,
          "payment keywords have highest automatic priority" if payment_candidates else None)
    excluded = bool(txn.get("is_payment")) and match_payment_exclusion(description, rules)
    entry("exclusion", [
        {"pattern": pattern} for pattern in rules.payment_exclusions
        if pattern.lower() in description.lower()
    ] if excluded else [], {"is_payment": False} if excluded else None,
          "exclusion suppresses the upstream payment flag, not vendor memory")

    def vendor_tier(exact):
        predicate = "description_pattern = ?" if exact else "? LIKE description_pattern || '%'"
        rows = [dict(row) for row in conn.execute(
            f"SELECT * FROM vendor_memory WHERE is_enabled=1 AND {predicate} ORDER BY id",
            (normalized,),
        ).fetchall()] if normalized else []
        eligible = [
            row for row in rows if row["use_type"] == "Any"
            or (use_type in {"Business", "Personal"} and row["use_type"] == use_type)
        ]
        if use_type in {"Business", "Personal"} and any(row["use_type"] == use_type for row in eligible):
            eligible = [row for row in eligible if row["use_type"] == use_type]
        selected = None
        ambiguous = False
        if exact and eligible:
            selected = sorted(eligible, key=lambda row: (
                -int(row["priority"] or 0), -float(row["confidence"] or 0),
                -int(row["match_count"] or 0), row["id"],
            ))[0]["id"]
        elif eligible:
            resolved = _resolve_prefix_match(eligible, normalized, conn)
            if resolved:
                selected = resolved.matched_rule_id
                ambiguous = resolved.category_source == "ambiguous"
        eligible_ids = {row["id"] for row in eligible}
        def prefix_rank(row):
            return (
                len(row["description_pattern"] or ""), int(row["priority"] or 0),
                float(row["confidence"] or 0), int(row["match_count"] or 0),
            )
        top_rank = max((prefix_rank(row) for row in eligible), default=None)
        for row in rows:
            row["selected"] = row["id"] == selected
            row["eligible"] = row["id"] in eligible_ids
            row["why"] = (
                "wins tie-break" if row["selected"] else
                "use-type scope loses" if not row["eligible"] else
                "unresolved equal-rank prefix tie" if ambiguous and prefix_rank(row) == top_rank else
                "loses tie-break"
            )
        winner_row = next((row for row in rows if row["selected"]), None)
        values = None
        if winner_row:
            values = {
                "category_id": winner_row["category_id"],
                "use_type": winner_row["use_type"] if winner_row["use_type"] != "Any" else use_type,
                "category_rule_id": selected,
                "is_payment": _is_payments_category(conn, winner_row["category_id"]),
            }
        elif ambiguous:
            values = {"category_id": None, "category_source": "ambiguous"}
        explanation = (
            "scope-specific use type before Any; "
            + ("priority, confidence, match_count, then id" if exact else
               "longest prefix, priority, confidence, match_count; equal ranks are ambiguous")
        )
        item = entry("vendor_memory_exact" if exact else "vendor_memory_prefix", rows, values, explanation)
        item["matched"] = bool(eligible)

    vendor_tier(True)
    vendor_tier(False)
    raw = txn.get("raw_plaid_json")
    try:
        plaid = json.loads(raw) if isinstance(raw, str) and raw else (raw or {})
    except (ValueError, TypeError):
        plaid = {}
    pfc = plaid.get("personal_finance_category") if isinstance(plaid, dict) else None
    pfc_category, _ = map_plaid_pfc_to_category(pfc)
    pfc_id = _category_id_for_name(conn, pfc_category, rules)
    upstream_payment = bool(txn.get("is_payment")) and not excluded
    pfc_entry = entry("pfc", [{"pfc": pfc, "is_payment": upstream_payment}] if pfc or upstream_payment else [],
          {"category_id": payments_id if upstream_payment else pfc_id,
           "is_payment": upstream_payment or _is_payments_category(conn, pfc_id)}
          if upstream_payment or pfc_category else None,
          "persisted upstream payment flag precedes keywords (unless excluded); "
          "raw PFC category is a fallback after mappings")
    pfc_entry["matched"] = bool(upstream_payment or pfc_category)
    keyword = match_keyword_rule(description, rules)
    keyword_candidates = []
    for rule in rules.keyword_rules:
        matches = [word for word in rule.keywords if word.lower() in description.lower()]
        if matches:
            keyword_candidates.append({
                "id": rule.rule_index, "keywords": matches, "category": rule.category,
                "priority": rule.priority, "use_type": rule.use_type,
            })
    entry("keyword", keyword_candidates,
          {"category_id": _category_id_for_name(conn, keyword.category, rules),
           "use_type": keyword.use_type} if keyword else None,
          "longest keyword, then priority, then file order")
    mappings = [dict(row) for row in conn.execute(
        """SELECT * FROM category_mappings WHERE lower(source_category)=lower(?)
           AND source IS NULL AND is_enabled=1 ORDER BY id""",
        (str(txn.get("source_category") or "").strip(),),
    ).fetchall()] if txn.get("source_category") else []
    entry("mapping", mappings, {"category_id": mappings[0]["category_id"]} if mappings else None)
    result = match_transaction(
        conn, description, use_type, plaid_category=pfc_category,
        source_category=txn.get("source_category"), is_payment=bool(txn.get("is_payment")), rules=rules,
    )
    winner = None
    if result:
        if payment_candidates and payments_id:
            winner = "payment_keyword"
        elif result.category_source == "vendor_memory":
            winner = "vendor_memory_exact"
        elif result.category_source in {"auto_prefix", "ambiguous"}:
            winner = "vendor_memory_prefix"
        elif upstream_payment:
            winner = "pfc"
        elif result.category_source == "keyword_rule":
            winner = "keyword"
        elif result.category_source == "category_mapping":
            winner = "mapping"
        elif result.category_source == "plaid":
            winner = "pfc"
        elif excluded:
            winner = "exclusion"
    target_category = result.category_id if result else txn.get("category_id")
    category = conn.execute("SELECT name FROM categories WHERE id=?", (target_category,)).fetchone()
    target_source = result.category_source if result else txn.get("category_source")
    override = get_category_override(category["name"], target_source or "", rules) if category else None
    entry("category_override", [{"category": category["name"], "use_type": override}] if override else [],
          {"use_type": override} if override and use_type is None else None,
          "only fills missing use_type after category assignment")
    from .rulings import explain_ruling_for_txn
    ruling_trace = explain_ruling_for_txn(conn, txn_id)
    ruling_winner = ruling_trace.get("winner")
    ruling_candidates = ruling_trace.get("matches", [])
    ruling_why = ruling_trace.get("reason")
    ruling_values = None
    if ruling_winner:
        ruling_values = {
            **ruling_winner["outcome"], "treatment": ruling_winner["treatment"],
        }
        ruling_why = f"{ruling_winner['treatment']}: {ruling_why}"
    if result and result.is_payment and ruling_winner:
        ruling_values = None
        ruling_why = "automatic payment match excludes this transaction from ruling application"
    elif ruling_winner:
        winner = "rulings"
    entry("rulings", ruling_candidates, ruling_values, ruling_why)
    links = []
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='transfer_links'").fetchone():
        links = [dict(row) for row in conn.execute(
            """SELECT * FROM transfer_links WHERE status='matched'
               AND (leg_a_txn_id=? OR leg_b_txn_id=?) ORDER BY id""", (txn_id, txn_id)
        ).fetchall()]
    entry("transfer_links", links, {"is_payment": True} if links else None,
          "matched transfer links protect both legs from automatic reclassification")
    protection_reasons = []
    if txn.get("is_reviewed"):
        protection_reasons.append("reviewed_user_edit")
    if links:
        protection_reasons.append("transfer_link")
        winner = "transfer_links"
    if txn.get("is_reviewed"):
        winner = "user_edit"
    return {
        "txn_id": txn_id, "waterfall": waterfall, "winner": winner,
        "protected": bool(protection_reasons), "protection_reasons": protection_reasons,
        "result": asdict(result) if result else None,
    }
