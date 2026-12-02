"""Use-type/category plan building.

Owns the decision -> ``LedgerPlan`` resolution shared by ``txn set-use-type`` /
``txn categorize`` and ``ledger replay-delta``. Core module: no ``commands`` imports.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any

from .categorizer import normalize_description
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, LedgerRowChange

_ID_CHUNK = 500

_ROW_SELECT = """
    SELECT t.id, t.date, t.description, t.amount_cents, t.account_id, t.source,
           t.use_type, t.category_id, c.name AS category_name, c.is_income AS category_is_income,
           t.category_source, t.category_confidence, t.category_rule_id, t.is_payment, t.is_reviewed, t.is_active,
           t.split_group_id, t.parent_transaction_id,
           EXISTS (
               SELECT 1 FROM transactions child WHERE child.parent_transaction_id = t.id
           ) AS has_split_children
      FROM transactions t
      LEFT JOIN categories c ON c.id = t.category_id
"""


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)).fetchone()
        is not None
    )


def use_type_applies_sql(conn: sqlite3.Connection, alias: str = "t") -> str:
    """SQL predicate for the rows a use type applies to: income and spending, never a card payment
    (``is_payment``) or a matched transfer leg, which are neither.

    The one owner of that set: filter-selected use-type edits (``txn set-use-type``, bulk ``txn categorize
    --use-type``, ``account set-business --backfill``, ``cat classify-use-type``), ``txn list --use-type`` and the
    ``ledger health`` ``null_use_type_active`` count all read it, so a bulk edit changes exactly the rows the
    matching list shows and the blocker counts.
    """
    clause = f"COALESCE({alias}.is_payment, 0) = 0"
    if _table_exists(conn, "transfer_links"):
        clause += (
            " AND NOT EXISTS (SELECT 1 FROM transfer_links tl WHERE tl.status = 'matched'"
            f" AND (tl.leg_a_txn_id = {alias}.id OR tl.leg_b_txn_id = {alias}.id))"
        )
    return f"({clause})"


def _selector_clauses(
    conn: sqlite3.Connection, selector: dict[str, Any], *, sets_use_type: bool
) -> tuple[list[str], list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if "ids" not in selector:
        clauses.append("t.is_active = 1")
        if sets_use_type:
            # Named ids are the user's explicit choice (transfer legs go through the --allow-transfer guard).
            clauses.append(use_type_applies_sql(conn))
    if "date_from" in selector:
        clauses.append("t.date >= ?")
        params.append(selector["date_from"])
    if "date_to" in selector:
        clauses.append("t.date <= ?")
        params.append(selector["date_to"])
    if "account_id" in selector:
        clauses.append("t.account_id = ?")
        params.append(selector["account_id"])
    if "category" in selector:
        if conn.execute("SELECT 1 FROM categories WHERE name = ?", (selector["category"],)).fetchone() is None:
            raise NotFoundError(f"Category '{selector['category']}' not found")
        clauses.append("c.name = ?")
        params.append(selector["category"])
    if "query" in selector:
        clauses.append("t.description LIKE ?")
        params.append(selector["query"].replace("*", "%"))
    if "description_contains" in selector:
        clauses.append("instr(lower(t.description), lower(?)) > 0")
        params.append(selector["description_contains"])
    if "source" in selector:
        clauses.append("t.source = ?")
        params.append(selector["source"])
    if "current" in selector:
        if selector["current"] == "NULL":
            clauses.append("t.use_type IS NULL")
        else:
            clauses.append("t.use_type = ?")
            params.append(selector["current"])
    return clauses, params


def _select_rows(
    conn: sqlite3.Connection, selector: dict[str, Any], *, strict_ids: bool, sets_use_type: bool
) -> list[sqlite3.Row]:
    clauses, params = _selector_clauses(conn, selector, sets_use_type=sets_use_type)
    ids = selector.get("ids")
    if not ids:
        return conn.execute(f"{_ROW_SELECT} WHERE {' AND '.join(clauses)}", tuple(params)).fetchall()
    rows: list[sqlite3.Row] = []
    for start in range(0, len(ids), _ID_CHUNK):
        chunk = ids[start : start + _ID_CHUNK]
        where = [f"t.id IN ({','.join('?' for _ in chunk)})", *clauses]
        rows.extend(conn.execute(f"{_ROW_SELECT} WHERE {' AND '.join(where)}", (*chunk, *params)).fetchall())
    if strict_ids and set(selector) == {"ids"}:
        found = {str(row["id"]) for row in rows}
        missing = [txn_id for txn_id in ids if txn_id not in found]
        if missing:
            raise NotFoundError(f"{len(missing)} transaction id(s) not found: {', '.join(missing[:10])}")
    return rows


def _is_split_family(row: sqlite3.Row) -> bool:
    return (
        bool(str(row["split_group_id"] or "").strip())
        or row["parent_transaction_id"] is not None
        or bool(row["has_split_children"])
    )


def _matched_transfer_link_id(conn: sqlite3.Connection, txn_id: str) -> str | None:
    row = conn.execute(
        """
        SELECT tl.id
          FROM transfer_links tl
         WHERE tl.status = 'matched'
           AND (tl.leg_a_txn_id = ? OR tl.leg_b_txn_id = ?)
         ORDER BY tl.id
         LIMIT 1
        """,
        (txn_id, txn_id),
    ).fetchone()
    return None if row is None else str(row["id"])


def make_decision(
    selector: dict[str, Any],
    *,
    use_type_set: bool,
    use_type: str | None,
    category: dict[str, Any] | None,
    note: str | None = None,
) -> dict[str, Any]:
    return {
        "selector": selector,
        "use_type_set": use_type_set,
        "use_type": use_type,
        "category": category,
        "note": note,
    }


def _sample(ids: list[str]) -> str:
    shown = ", ".join(ids[:5])
    return shown + (f", +{len(ids) - 5} more" if len(ids) > 5 else "")


def build_use_type_plan(
    conn: sqlite3.Connection,
    *,
    op: str,
    decisions: list[dict[str, Any]],
    reason: str | None,
    include_reviewed: bool,
    include_splits: bool,
    allow_transfer: bool,
    strict_ids: bool,
    remember: bool = False,
) -> tuple[LedgerPlan, dict[str, Any]]:
    """Resolve decisions into one LedgerPlan without writing anything."""
    has_transfer_table = _table_exists(conn, "transfer_links")
    claimed: dict[str, int] = {}
    matched: list[tuple[sqlite3.Row, dict[str, Any]]] = []
    for index, decision in enumerate(decisions):
        for row in _select_rows(
            conn, decision["selector"], strict_ids=strict_ids, sets_use_type=decision["use_type_set"]
        ):
            txn_id = str(row["id"])
            if txn_id in claimed:
                raise ValidationError(
                    f"transaction {txn_id} is matched by decisions {claimed[txn_id] + 1} and {index + 1}; "
                    "make the selectors disjoint"
                )
            claimed[txn_id] = index
            matched.append((row, decision))
    matched.sort(key=lambda item: str(item[0]["id"]))

    changes: list[LedgerRowChange] = []
    skipped: list[dict[str, Any]] = []
    eligible_ids: list[str] = []
    reviewed_ids: list[str] = []
    split_ids: list[str] = []
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    unchanged = 0
    memory_changes: dict[str, LedgerRowChange] = {}
    rule_by_txn: dict[str, str] = {}
    remembered_patterns: set[tuple[str, str]] = set()

    for row, decision in matched:
        txn_id = str(row["id"])
        old: dict[str, Any] = {}
        new: dict[str, Any] = {}
        if decision["use_type_set"]:
            old["use_type"] = row["use_type"]
            new["use_type"] = decision["use_type"]
        category = decision["category"]
        link_id = (
            _matched_transfer_link_id(conn, txn_id)
            if has_transfer_table and (category is not None or "use_type" in new)
            else None
        )
        if category is not None:
            # A remembered rule stamp is bookkeeping, not a reviewed category/use-type change.
            rule_id = row["category_rule_id"] if remember else None
            old.update(
                category_id=row["category_id"],
                category_source=row["category_source"],
                category_confidence=row["category_confidence"],
                category_rule_id=row["category_rule_id"],
                is_payment=int(row["is_payment"] or 0),
            )
            new.update(
                category_id=category["id"],
                category_source="user",
                category_confidence=1.0,
                category_rule_id=rule_id,
                # A matched transfer leg stays is_payment=1 whatever category it is moved to.
                is_payment=1 if link_id is not None else category["is_payment"],
            )
        changed = [column for column in new if new[column] != old[column]]
        split_family = _is_split_family(row)
        if not row["is_active"] and not (split_family and "use_type" in changed):
            skipped.append({"id": txn_id, "why": "inactive"})
            continue
        if split_family and "use_type" in changed and not include_splits:
            split_ids.append(txn_id)
            continue
        tags_business = "use_type" in changed and new["use_type"] == "Business"
        tags_income = category is not None and category["is_income"] and "category_id" in changed
        leaves_payments = (
            category is not None and not category["is_payment"] and "category_id" in changed
        )
        if (tags_business or tags_income or leaves_payments) and link_id is not None and not allow_transfer:
            skipped.append(
                {
                    "id": txn_id,
                    "why": "transfer_link",
                    "link_id": link_id,
                    "fix": (
                        f'txn transfers unlink {link_id} --commit --reason "...", '
                        'or --allow-transfer --reason "..."'
                    ),
                }
            )
            continue
        if remember and category is not None:
            pattern = normalize_description(str(row["description"] or ""))
            rule_use_type = decision["use_type"] if decision["use_type_set"] else row["use_type"]
            rule_use_type = rule_use_type if rule_use_type in {"Business", "Personal"} else "Any"
            rule_id, memory_change = _plan_vendor_memory_rule(
                conn, pattern=pattern, use_type=rule_use_type, category_id=category["id"]
            )
            new["category_rule_id"] = rule_id
            if rule_id != old["category_rule_id"]:
                changed.append("category_rule_id")
            remembered_patterns.add((pattern, rule_use_type))
            rule_by_txn[txn_id] = rule_id
            if memory_change is not None:
                memory_changes[rule_id] = memory_change
        if changed and row["is_reviewed"] and not include_reviewed:
            if (
                "category_id" in changed
                or "use_type" in changed
                or not remember
                or "category_rule_id" not in changed
            ):
                reviewed_ids.append(txn_id)
                continue
            # Remember may stamp a rule, but must preserve reviewed categorization metadata.
            changed = ["category_rule_id"]
            new = {"category_rule_id": new["category_rule_id"]}
        if not changed:
            unchanged += 1
            eligible_ids.append(txn_id)
            continue
        changes.append(
            LedgerRowChange(
                table_name="transactions",
                row_pk=txn_id,
                old={column: old[column] for column in changed},
                new={column: new[column] for column in changed},
            )
        )
        eligible_ids.append(txn_id)
        group_category = category["name"] if category is not None else row["category_name"]
        group_key = (str(group_category or ""), str(row["account_id"] or ""))
        group = groups.setdefault(
            group_key,
            {"category": group_category, "account_id": row["account_id"], "rows": 0, "sum_cents": 0},
        )
        group["rows"] += 1
        group["sum_cents"] += int(row["amount_cents"] or 0)

    if reviewed_ids:
        raise ValidationError(
            f"{len(reviewed_ids)} matched row(s) are already reviewed ({_sample(reviewed_ids)}); "
            "pass --include-reviewed to change them"
        )
    if split_ids:
        raise ValidationError(
            f"{len(split_ids)} matched row(s) belong to a split family ({_sample(split_ids)}); "
            "pass --include-splits to change their use_type"
        )

    plan = LedgerPlan(
        op=op,
        selector={
            "decisions": [
                {
                    "selector": decision["selector"],
                    "set": {
                        **({"use_type": decision["use_type"]} if decision["use_type_set"] else {}),
                        **({"category": decision["category"]["name"]} if decision["category"] else {}),
                    },
                    "note": decision["note"],
                }
                for decision in decisions
            ],
            "include_reviewed": include_reviewed,
            "include_splits": include_splits,
            "allow_transfer": allow_transfer,
        },
        reason=reason,
        rows=[memory_changes[key] for key in sorted(memory_changes)] + changes,
    )
    info = {
        "matched": len(matched),
        "unchanged": unchanged,
        "skipped": skipped,
        "by_group": [groups[key] for key in sorted(groups)],
        "eligible_ids": eligible_ids,
        "remembered_count": len(remembered_patterns),
        "rule_by_txn": rule_by_txn,
    }
    return plan, info


def _plan_vendor_memory_rule(
    conn: sqlite3.Connection, *, pattern: str, use_type: str, category_id: str
) -> tuple[str, LedgerRowChange | None]:
    """Plan vendor memory before its transaction stamps so commit and undo are atomic."""
    existing = conn.execute(
        "SELECT * FROM vendor_memory WHERE description_pattern = ? AND use_type = ?",
        (pattern, use_type),
    ).fetchone()
    values = {"category_id": category_id, "confidence": 1.0, "is_enabled": 1, "is_confirmed": 1}
    if existing:
        rule_id = str(existing["id"])
        changed = {key: value for key, value in values.items() if existing[key] != value}
        if not changed:
            return rule_id, None
        return rule_id, LedgerRowChange(
            table_name="vendor_memory",
            row_pk=rule_id,
            old={key: existing[key] for key in changed},
            new=changed,
        )
    # A preview and its commit must produce the same rule id without writing first.
    rule_id = uuid.uuid5(uuid.NAMESPACE_URL, json.dumps(["vendor_memory", pattern, use_type])).hex
    return rule_id, LedgerRowChange(
        table_name="vendor_memory",
        row_pk=rule_id,
        old=None,
        new={
            "id": rule_id,
            "description_pattern": pattern,
            "use_type": use_type,
            **values,
            "priority": 0,
            "match_count": 0,
        },
    )
