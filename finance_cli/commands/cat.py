"""Category and vendor-memory commands."""

from __future__ import annotations

import base64
import json
import shlex
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from finance_cli.exceptions import NotFoundError, ValidationError

from ..ai_categorizer import categorize_uncategorized, configured_provider, rows_to_send
from ..categorizer import AUTO_CATEGORIZABLE_SQL, match_transaction, normalize_description, plan_match
from ..ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, count_key, preview_plan, write_counts
from ..user_rules import (
    CANONICAL_CATEGORIES,
    get_category_override,
    load_rules,
    match_keyword_rule,
    resolve_category_alias,
)
from .common import get_category_id_by_name
from .txn import _read_ids_file, _reject_placeholder_reason


def _make_restore_token(payload: dict[str, Any]) -> str:
    token_payload = {"version": 1, **payload}
    raw = json.dumps(token_payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _parse_restore_token(restore_token: str) -> dict[str, Any]:
    try:
        raw = base64.urlsafe_b64decode(restore_token.encode("ascii"))
        payload = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        raise ValidationError("Invalid restore_token") from exc
    if not isinstance(payload, dict) or payload.get("version") != 1:
        raise ValidationError("Invalid restore_token")
    return payload


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser(
        "cat",
        parents=[format_parent],
        help="Categorization knowledge: vendor memory, rules, and auto-categorize",
    )
    cat_sub = parser.add_subparsers(dest="cat_command", required=True)

    p_list = cat_sub.add_parser("list", parents=[format_parent], help="List categories")
    p_list.set_defaults(func=handle_list, command_name="cat.list")

    p_add = cat_sub.add_parser("add", parents=[format_parent], help="Add category")
    p_add.add_argument("name")
    p_add.add_argument("--parent")
    p_add.set_defaults(func=handle_add, command_name="cat.add")

    p_memory = cat_sub.add_parser("memory", parents=[format_parent], help="Vendor memory")
    memory_sub = p_memory.add_subparsers(dest="memory_command", required=True)

    p_m_list = memory_sub.add_parser("list", parents=[format_parent], help="List memory")
    p_m_list.add_argument("--unconfirmed", action="store_true")
    p_m_list.add_argument("--limit", type=int, default=50)
    p_m_list.add_argument("--search", help="Filter by pattern substring")
    p_m_list.set_defaults(func=handle_memory_list, command_name="cat.memory.list")

    p_m_add = memory_sub.add_parser("add", parents=[format_parent], help="Add memory rule")
    p_m_add.add_argument("--pattern", required=True)
    p_m_add.add_argument("--category", required=True)
    p_m_add.add_argument("--use-type", default="Any", choices=["Business", "Personal", "Any"])
    p_m_add.set_defaults(func=handle_memory_add, command_name="cat.memory.add")

    p_m_disable = memory_sub.add_parser("disable", parents=[format_parent], help="Disable memory rule")
    p_m_disable.add_argument("id")
    p_m_disable.set_defaults(func=handle_memory_disable, command_name="cat.memory.disable")

    p_m_confirm = memory_sub.add_parser("confirm", parents=[format_parent], help="Confirm memory rule")
    p_m_confirm.add_argument("id")
    p_m_confirm.set_defaults(func=handle_memory_confirm, command_name="cat.memory.confirm")

    p_m_delete = memory_sub.add_parser("delete", parents=[format_parent], help="Delete memory rule")
    p_m_delete.add_argument("id")
    p_m_delete.set_defaults(func=handle_memory_delete, command_name="cat.memory.delete")

    p_m_restore = memory_sub.add_parser("restore", parents=[format_parent], help="Restore a soft-deleted memory rule")
    p_m_restore.add_argument("restore_token")
    p_m_restore.set_defaults(func=handle_memory_restore, command_name="cat.memory.restore")

    p_m_undo = memory_sub.add_parser("undo", parents=[format_parent], help="Undo memory from transaction")
    p_m_undo.add_argument("txn_id")
    p_m_undo.set_defaults(func=handle_memory_undo, command_name="cat.memory.undo")

    p_auto = cat_sub.add_parser("auto-categorize", parents=[format_parent], help="Auto-categorize transactions")
    p_auto.add_argument("--commit", action="store_true", help="Write changes (default is preview)")
    p_auto.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_auto.add_argument("--expect-plan", help="Expected plan hash from preview")
    p_auto.add_argument("--ai", action="store_true")
    p_auto.add_argument("--provider", choices=["claude", "openai"])
    p_auto.add_argument("--batch-size", type=int)
    p_auto.add_argument("--from", dest="date_from", help="Start date (YYYY-MM-DD)")
    p_auto.add_argument("--to", dest="date_to", help="End date (YYYY-MM-DD)")
    p_auto.add_argument("--ids", help="Only these transactions (comma-separated ids), e.g. the rows an import left uncategorized")
    p_auto.add_argument("--ids-file", dest="ids_file", help="JSON list or newline-separated file of transaction ids")
    p_auto.set_defaults(func=handle_auto_categorize, command_name="cat.auto-categorize")

    p_classify_use_type = cat_sub.add_parser("classify-use-type", parents=[format_parent], help="Classify missing use_type from rules")
    p_classify_use_type.add_argument("--commit", action="store_true")
    p_classify_use_type.add_argument("--reason", help="Reason for the classification")
    p_classify_use_type.add_argument("--from", dest="date_from", help="Start date (YYYY-MM-DD)")
    p_classify_use_type.add_argument("--to", dest="date_to", help="End date (YYYY-MM-DD)")
    p_classify_use_type.set_defaults(func=handle_classify_use_type, command_name="cat.classify-use-type")

    p_tree = cat_sub.add_parser("tree", parents=[format_parent], help="Show category hierarchy tree")
    p_tree.set_defaults(func=handle_tree, command_name="cat.tree")

    p_normalize = cat_sub.add_parser("normalize", parents=[format_parent], help="Normalize categories")
    p_normalize.add_argument("--commit", action="store_true", help="Write changes (default is preview)")
    p_normalize.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_normalize.add_argument("--expect-plan", help="Expected plan hash from preview")
    p_normalize.set_defaults(func=handle_normalize, command_name="cat.normalize")


def handle_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    rows = conn.execute(
        """
        SELECT c.id, c.name, p.name AS parent_name, c.is_income, c.is_system, c.sort_order
          FROM categories c
          LEFT JOIN categories p ON p.id = c.parent_id
         ORDER BY c.sort_order ASC, c.name ASC
        """
    ).fetchall()

    categories = [dict(row) for row in rows]
    cli_report = "\n".join(row["name"] for row in categories) if categories else "No categories"
    return {
        "data": {"categories": categories},
        "summary": {"total_categories": len(categories)},
        "cli_report": cli_report,
    }


def handle_tree(args, conn: sqlite3.Connection) -> dict[str, Any]:
    rows = conn.execute(
        """
        SELECT c.id, c.name, c.parent_id, c.is_income,
               COUNT(t.id) AS txn_count,
               COALESCE(SUM(CASE WHEN t.amount_cents < 0 THEN t.amount_cents ELSE 0 END), 0) AS spend_cents
          FROM categories c
          LEFT JOIN transactions t ON t.category_id = c.id AND t.is_active = 1 AND t.is_payment = 0
         GROUP BY c.id
         ORDER BY c.name ASC
        """
    ).fetchall()

    categories = {row["id"]: dict(row) for row in rows}

    # Build parent → children mapping
    parents: list[dict] = []
    children_map: dict[str, list[dict]] = {}
    standalone: list[dict] = []
    for cat in categories.values():
        if cat["parent_id"] is None:
            # Check if this category has children
            has_children = any(c["parent_id"] == cat["id"] for c in categories.values())
            if has_children:
                parents.append(cat)
            else:
                standalone.append(cat)
        else:
            children_map.setdefault(cat["parent_id"], []).append(cat)

    # Sort parents and standalone by name
    parents.sort(key=lambda c: c["name"])
    standalone.sort(key=lambda c: c["name"])

    tree_data: list[dict] = []
    cli_lines: list[str] = []

    for parent in parents:
        children = sorted(children_map.get(parent["id"], []), key=lambda c: c["name"])
        child_txn_total = sum(c["txn_count"] for c in children)
        parent_total = parent["txn_count"] + child_txn_total

        cli_lines.append(f"{parent['name']} ({parent_total})")
        node = {"name": parent["name"], "txn_count": parent_total, "children": []}
        for i, child in enumerate(children):
            connector = "└── " if i == len(children) - 1 else "├── "
            cli_lines.append(f"{connector}{child['name']} ({child['txn_count']})")
            node["children"].append({"name": child["name"], "txn_count": child["txn_count"]})
        tree_data.append(node)

    for cat in standalone:
        cli_lines.append(f"{cat['name']} ({cat['txn_count']})")
        tree_data.append({"name": cat["name"], "txn_count": cat["txn_count"], "children": []})

    cli_report = "\n".join(cli_lines) if cli_lines else "No categories"
    return {
        "data": {"tree": tree_data},
        "summary": {"total_categories": len(categories)},
        "cli_report": cli_report,
    }


def handle_add(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    existing = conn.execute("SELECT id FROM categories WHERE name = ?", (args.name,)).fetchone()
    if existing:
        return {
            "data": {
                "category_id": existing["id"],
                "created": False,
                **({"dry_run": True} if dry_run else {}),
            },
            "summary": {"total_categories": 1},
            "cli_report": (
                f"[DRY RUN] Category '{args.name}' already exists"
                if dry_run
                else f"Category '{args.name}' already exists"
            ),
        }

    parent_id = None
    if args.parent:
        parent = conn.execute("SELECT id FROM categories WHERE name = ?", (args.parent,)).fetchone()
        if not parent:
            raise NotFoundError(f"Parent category '{args.parent}' not found")
        parent_id = parent["id"]

    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, parent_id, is_system) VALUES (?, ?, ?, 0)",
        (category_id, args.name, parent_id),
    )
    result = {
        "data": {
            "category_id": category_id,
            "created": True,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_categories": 1},
        "cli_report": (
            f"[DRY RUN] Would add category '{args.name}'"
            if dry_run
            else f"Added category '{args.name}'"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_memory_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    where = []
    params: list[Any] = []
    if args.unconfirmed:
        where.append("m.is_confirmed = 0")
    if args.search:
        where.append("m.description_pattern LIKE ?")
        params.append(f"%{args.search}%")

    query = """
        SELECT m.id, m.description_pattern, m.use_type, m.confidence, m.priority,
               m.is_enabled, m.is_confirmed, m.match_count, c.name AS category_name
          FROM vendor_memory m
          LEFT JOIN categories c ON c.id = m.category_id
    """
    if where:
        query += f" WHERE {' AND '.join(where)}"
    query += " ORDER BY m.priority DESC, m.match_count DESC, m.description_pattern ASC LIMIT ?"
    params.append(int(args.limit))

    rows = conn.execute(query, tuple(params)).fetchall()
    rules = [dict(row) for row in rows]
    cli_report = (
        "\n".join(f"{r['description_pattern']} -> {r['category_name']}" for r in rules[: args.limit])
        if rules
        else "No memory rules"
    )

    return {
        "data": {"rules": rules},
        "summary": {"total_rules": len(rules)},
        "cli_report": cli_report,
    }


def handle_memory_add(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    category_id = get_category_id_by_name(conn, args.category)
    if not category_id:
        raise NotFoundError(f"Category '{args.category}' not found")

    pattern = normalize_description(args.pattern)
    if not pattern:
        raise ValidationError("Pattern cannot be empty after normalization")

    existing = conn.execute(
        "SELECT id FROM vendor_memory WHERE description_pattern = ? AND use_type = ?",
        (pattern, args.use_type),
    ).fetchone()

    if existing:
        rule_id = existing["id"]
        conn.execute(
            """
            UPDATE vendor_memory
               SET category_id = ?,
                   confidence = 1.0,
                   is_enabled = 1,
                   is_confirmed = 1
             WHERE id = ?
            """,
            (category_id, rule_id),
        )
        created = False
    else:
        rule_id = uuid.uuid4().hex
        conn.execute(
            """
            INSERT INTO vendor_memory (
                id,
                description_pattern,
                category_id,
                use_type,
                confidence,
                priority,
                is_enabled,
                is_confirmed,
                match_count
            ) VALUES (?, ?, ?, ?, 1.0, 0, 1, 1, 0)
            """,
            (rule_id, pattern, category_id, args.use_type),
        )
        created = True

    result = {
        "data": {
            "rule_id": rule_id,
            "created": created,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_rules": 1},
        "cli_report": (
            f"[DRY RUN] Would save vendor memory rule {rule_id}"
            if dry_run
            else f"Saved vendor memory rule {rule_id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_memory_disable(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    cursor = conn.execute(
        "UPDATE vendor_memory SET is_enabled = 0 WHERE id = ?",
        (args.id,),
    )
    if cursor.rowcount == 0:
        raise NotFoundError(f"Rule {args.id} not found")

    result = {
        "data": {
            "rule_id": args.id,
            "is_enabled": False,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_rules": 1},
        "cli_report": (
            f"[DRY RUN] Would disable rule {args.id}"
            if dry_run
            else f"Disabled rule {args.id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_memory_confirm(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    cursor = conn.execute(
        """
        UPDATE vendor_memory
           SET is_confirmed = 1,
               is_enabled = 1
         WHERE id = ?
        """,
        (args.id,),
    )
    if cursor.rowcount == 0:
        raise NotFoundError(f"Rule {args.id} not found")

    result = {
        "data": {
            "rule_id": args.id,
            "is_confirmed": True,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_rules": 1},
        "cli_report": (
            f"[DRY RUN] Would confirm rule {args.id}"
            if dry_run
            else f"Confirmed rule {args.id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_memory_delete(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    rule = conn.execute(
        """
        SELECT id, description_pattern, canonical_name, category_id, use_type,
               confidence, priority, is_enabled, is_confirmed, match_count, last_matched
          FROM vendor_memory
         WHERE id = ?
        """,
        (args.id,),
    ).fetchone()
    if rule is None:
        raise NotFoundError(f"Rule {args.id} not found")

    linked_txn_ids = [
        row["id"]
        for row in conn.execute(
            "SELECT id FROM transactions WHERE category_rule_id = ?",
            (args.id,),
        ).fetchall()
    ]
    conn.execute(
        "UPDATE transactions SET category_rule_id = NULL WHERE category_rule_id = ?",
        (args.id,),
    )
    conn.execute("UPDATE vendor_memory SET is_enabled = 0 WHERE id = ?", (args.id,))
    restore_token = _make_restore_token(
        {
            "operation": "cat_memory_delete",
            "rule": dict(rule),
            "linked_txn_ids": linked_txn_ids,
        }
    )

    result = {
        "data": {
            "rule_id": args.id,
            "deleted": True,
            "soft_deleted": True,
            "linked_transaction_count": len(linked_txn_ids),
            "restore_token": restore_token,
            "undo_tool": "cat_memory_restore",
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_rules": 1},
        "cli_report": (
            f"[DRY RUN] Would soft-delete rule {args.id}"
            if dry_run
            else f"Soft-deleted rule {args.id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_memory_restore(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    payload = _parse_restore_token(args.restore_token)
    if payload.get("operation") != "cat_memory_delete":
        raise ValidationError("restore_token operation is not supported by cat memory restore")

    rule = payload.get("rule")
    if not isinstance(rule, dict) or not rule.get("id"):
        raise ValidationError("restore_token is missing vendor memory rule data")
    linked_txn_ids = [
        str(txn_id)
        for txn_id in payload.get("linked_txn_ids", [])
        if isinstance(txn_id, str) and txn_id
    ]

    conn.execute(
        """
        INSERT INTO vendor_memory (
            id,
            description_pattern,
            canonical_name,
            category_id,
            use_type,
            confidence,
            priority,
            is_enabled,
            is_confirmed,
            match_count,
            last_matched
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            description_pattern = excluded.description_pattern,
            canonical_name = excluded.canonical_name,
            category_id = excluded.category_id,
            use_type = excluded.use_type,
            confidence = excluded.confidence,
            priority = excluded.priority,
            is_enabled = excluded.is_enabled,
            is_confirmed = excluded.is_confirmed,
            match_count = excluded.match_count,
            last_matched = excluded.last_matched
        """,
        (
            rule["id"],
            rule.get("description_pattern"),
            rule.get("canonical_name"),
            rule.get("category_id"),
            rule.get("use_type") or "Any",
            float(rule.get("confidence", 1.0)),
            int(rule.get("priority", 0)),
            int(rule.get("is_enabled", 1)),
            int(rule.get("is_confirmed", 1)),
            int(rule.get("match_count", 0)),
            rule.get("last_matched"),
        ),
    )
    restored_links = 0
    for txn_id in linked_txn_ids:
        cursor = conn.execute(
            "UPDATE transactions SET category_rule_id = ? WHERE id = ?",
            (rule["id"], txn_id),
        )
        restored_links += int(cursor.rowcount or 0)

    result = {
        "data": {
            "rule_id": rule["id"],
            "restored": True,
            "restored_transaction_links": restored_links,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_rules": 1},
        "cli_report": (
            f"[DRY RUN] Would restore rule {rule['id']}"
            if dry_run
            else f"Restored rule {rule['id']}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_memory_undo(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    txn = conn.execute(
        "SELECT category_rule_id FROM transactions WHERE id = ?",
        (args.txn_id,),
    ).fetchone()
    if not txn:
        raise NotFoundError(f"Transaction {args.txn_id} not found")
    rule_id = txn["category_rule_id"]
    if not rule_id:
        raise ValidationError(f"Transaction {args.txn_id} has no category rule")

    conn.execute(
        "UPDATE transactions SET category_rule_id = NULL, category_id = NULL, category_source = NULL, category_confidence = NULL WHERE category_rule_id = ?",
        (rule_id,),
    )
    conn.execute("DELETE FROM vendor_memory WHERE id = ?", (rule_id,))
    result = {
        "data": {
            "transaction_id": args.txn_id,
            "removed_rule_id": rule_id,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_rules": 1},
        "cli_report": (
            f"[DRY RUN] Would remove rule {rule_id}"
            if dry_run
            else f"Removed rule {rule_id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def _mutation_options(args, operation: str) -> tuple[bool, str | None]:
    # Internal callers historically supplied dry_run=False to apply immediately.
    legacy = not hasattr(args, "commit") and hasattr(args, "dry_run")
    commit = bool(getattr(args, "commit", False)) or (legacy and not args.dry_run)
    reason = str(getattr(args, "reason", None) or "").strip() or None
    if commit and not reason:
        if legacy:
            reason = f"Legacy internal {operation}"
        else:
            raise ValidationError(
                "--reason is required with --commit"
                if str(getattr(args, "surface", "cli") or "cli") == "cli"
                else "a reason is required to commit this change"
            )
    return commit, reason


def _changed_since_preview(args, shown_hash: str, *, sends: bool = False) -> None:
    """Refuse a commit bound to a preview (``--expect-plan``) whose plan is no longer ``shown_hash``, in words its
    approval card can show: nothing was saved (or, for an AI pass, sent)."""
    expect_plan = getattr(args, "expect_plan", None)
    if expect_plan is not None and expect_plan != shown_hash:
        raise ValueError(
            f"Nothing was {'sent or saved' if sends else 'saved'}: your transactions changed after the preview was "
            "shown, so it no longer shows what this would change. Ask again for a new preview."
        )


def _finish_category_plan(
    args, conn, plan: LedgerPlan, command: str, extra: dict[str, Any], counts: dict[str, Any], *,
    shown_hash: str | None = None,
):
    """Preview or commit ``plan``. ``shown_hash`` is what the preview shows and a commit is bound by when it is not the
    plan's own hash: an AI pass, whose choices are not known until its rows are sent (`_ai_send_hash`); its caller
    checks it before sending anything."""
    shown_hash = shown_hash or plan.hash
    _changed_since_preview(args, shown_hash)
    commit, _reason = _mutation_options(args, plan.op)
    counts.setdefault("rows_changed", len(plan.rows))
    extra.setdefault("would_change", counts["rows_changed"])
    if commit:
        legacy = not hasattr(args, "commit") and hasattr(args, "dry_run")
        actor = str(getattr(args, "actor", None) or ("agent" if legacy else "user"))
        surface = str(getattr(args, "surface", None) or "cli")
        return commit_plan(conn, plan, actor=actor, surface=surface, extra=extra, counts=counts)
    next_command = (
        f"{command} --commit --expect-plan {shown_hash} "
        f"--reason {shlex.quote(plan.reason or 'Review categorization plan')}"
    )
    return {**preview_plan(plan, next_command=next_command, extra=extra, counts=counts), "plan_hash": shown_hash}


def _merge_match_changes(changes: dict[tuple[str, str], LedgerRowChange], incoming) -> None:
    """Combine independent match plans against the same original row."""
    for row in incoming:
        key = (row.table_name, str(row.row_pk))
        prior = changes.get(key)
        if prior is None:
            changes[key] = row
            continue
        for column, value in row.new.items():
            if column == "match_count":
                prior.new[column] = int(prior.new[column] or 0) + int(value or 0) - int(row.old[column] or 0)
            elif column == "last_matched":
                prior.new[column] = max(str(prior.new.get(column) or ""), str(value or "")) or None
            else:
                prior.new[column] = value
        prior.old.update(row.old)


_ROWS_SHOWN = 25
_ROW_CHANGE_LABELS = (("category_id", "category"), ("use_type", "use_type"), ("category_source", "source"))


def _auto_categorize_rows(
    conn: sqlite3.Connection,
    changes: dict[tuple[str, str], LedgerRowChange],
    source_by_id: dict[str, str],
    date_filter: str,
    date_params: list[Any],
) -> dict[str, Any]:
    """Per changed transaction, which of category, use type and source this run sets; and what stays uncategorized and why.

    Counts come from the transaction deltas themselves, so a row whose use type or source changes
    while its category stays is listed and is not counted as categorized.
    """
    new_category_names = {
        str(pk): str(change.new.get("name"))
        for (table, pk), change in changes.items()
        if table == "categories" and change.new is not None and change.new.get("name")
    }
    set_rows: list[dict[str, Any]] = []
    set_ids: set[str] = set()
    for (table, pk), change in sorted(changes.items()):
        if table != "transactions" or change.new is None:
            continue
        txn = conn.execute("SELECT description, use_type, category_id FROM transactions WHERE id = ?", (pk,)).fetchone()
        category_id = change.new.get("category_id", txn["category_id"] if txn else None)
        stored = conn.execute("SELECT name FROM categories WHERE id = ?", (category_id,)).fetchone() if category_id else None
        if change.new.get("category_id") is not None:
            set_ids.add(str(pk))
        set_rows.append({
            "id": str(pk),
            "description": txn["description"] if txn else None,
            "category": stored["name"] if stored else new_category_names.get(str(category_id)),
            "use_type": change.new.get("use_type", txn["use_type"] if txn else None),
            "by": source_by_id.get(str(pk), "none"),
            "changed": [label for column, label in _ROW_CHANGE_LABELS if column in change.new],
        })
    left: dict[str, dict[str, Any]] = {}
    for row in conn.execute(
        f"""SELECT id, description, category_source, is_reviewed FROM transactions
             WHERE is_active = 1 AND category_id IS NULL {date_filter} ORDER BY date, id""",
        date_params,
    ).fetchall():
        if str(row["id"]) in set_ids:
            continue
        reason = (
            "decided_by_ruling" if row["category_source"] == "ruling"
            else "decided_by_you" if row["is_reviewed"] or row["category_source"] == "user"
            else "no_match"
        )
        group = left.setdefault(reason, {"count": 0, "rows": []})
        group["count"] += 1
        if len(group["rows"]) < _ROWS_SHOWN:
            group["rows"].append({"id": str(row["id"]), "description": row["description"]})
    return {"rows": set_rows[:_ROWS_SHOWN], "rows_count": len(set_rows), "categorized_count": len(set_ids), "left": left}


def _txn_ids(value: Any) -> list[str]:
    """`--ids` as given on the command line (comma-separated) or by a caller (a list)."""
    parts = value.split(",") if isinstance(value, str) else list(value or ())
    return [str(part).strip() for part in parts if str(part).strip()]


def ai_categorize_hint(txn_ids: list[str], surface: str = "cli") -> str | None:
    """How to categorize the given rows (an import's uncategorized rows) with AI, naming what it sends: the CLI line
    (``surface`` "cli"), or for chat ("mcp") the one ``cat_auto_categorize`` call that shows the user one card counting
    them. The user asks for it, an import never does it (no AI spend or egress without asking). None when there are
    none."""
    if not txn_ids:
        return None
    if surface == "mcp":
        count = len(txn_ids)
        return (
            f"{count} of the saved transaction{'s' if count != 1 else ''} need{'s' if count == 1 else ''} a category. "
            "When the user asks to categorize them with AI, that is ONE call: cat_auto_categorize(dry_run=False, "
            f"ai=True, ids={json.dumps(txn_ids)}), which shows one card counting them and sends their descriptions and "
            "amounts to the user's AI provider only if approved; never a series of manual categorize calls, one per row."
        )
    return (
        f"Categorize {'it' if len(txn_ids) == 1 else 'them'} with AI (sends the descriptions and amounts to your AI "
        f"provider): finance_cli cat auto-categorize --ai --ids {','.join(txn_ids)}"
    )


def _plan_order(changes: Any) -> list[LedgerRowChange]:
    """Categories and memory inserts precede the transaction rows that reference them."""
    order = {"categories": 0, "vendor_memory": 1, "transactions": 2}
    return sorted(changes, key=lambda row: (order.get(row.table_name, 3), row.table_name, str(row.row_pk)))


def _ai_send_hash(changes: dict[tuple[str, str], LedgerRowChange], sent: list[sqlite3.Row]) -> str:
    """What an AI categorization preview shows and its commit is bound by: the rules pass's planned rows and each row the
    AI pass sends, as it sends it (description and amount). Which category the AI picks is not known until the rows are
    sent, so approving approves sending exactly these rows and saving what comes back."""
    sends = [
        ("ai_sends", str(row["id"]), None, {"description": row["description"], "amount_cents": row["amount_cents"]})
        for row in sent
    ]
    return LedgerPlan("cat.auto-categorize", rows=[*_plan_order(changes.values()), *sends]).hash


def handle_auto_categorize(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    commit, reason = _mutation_options(args, "cat.auto-categorize")
    date_from = getattr(args, "date_from", None)
    date_to = getattr(args, "date_to", None)
    date_filter = ""
    date_params: list[Any] = []
    if date_from is not None:
        date_filter += " AND date >= ?"
        date_params.append(date_from)
    if date_to is not None:
        date_filter += " AND date <= ?"
        date_params.append(date_to)
    # An explicit selection is the whole scope, even when it is empty: no other row reaches the rules or the AI provider.
    scoped = getattr(args, "ids", None) is not None or bool(getattr(args, "ids_file", None))
    txn_ids = _txn_ids(getattr(args, "ids", None))
    if getattr(args, "ids_file", None):
        txn_ids.extend(_read_ids_file(args.ids_file))
    if scoped:
        date_filter += f" AND id IN ({','.join('?' for _ in txn_ids)})"
        date_params.extend(txn_ids)
    rows = conn.execute(
        f"""
        SELECT id, description, use_type, source_category, is_payment, amount_cents
          FROM transactions
         WHERE is_active = 1 AND {AUTO_CATEGORIZABLE_SQL}
           AND (category_id IS NULL OR category_source IN ('ambiguous', 'institution', 'plaid', 'category_mapping'))
           {date_filter}
         ORDER BY id
        """,
        date_params,
    ).fetchall()
    changes: dict[tuple[str, str], LedgerRowChange] = {}
    source_by_id: dict[str, str] = {}
    matched_ids: set[str] = set()
    for row in rows:
        result = match_transaction(
            conn, row["description"], row["use_type"],
            source_category=row["source_category"], is_payment=bool(row["is_payment"]),
            **({"rules_path": rules_path} if rules_path is not None else {}),
        )
        if result is None or (result.category_source is None and result.category_id is None):
            continue
        planned = plan_match(conn, row["id"], result, rules_path=rules_path)
        if not planned:
            continue
        _merge_match_changes(changes, planned)
        if result.category_id is not None:
            matched_ids.add(str(row["id"]))
        source_by_id[str(row["id"])] = result.category_source or "none"

    ai_report = None
    shown_hash: str | None = None
    if getattr(args, "ai", False):
        uncategorized_ids = {
            pk for (table, pk), change in changes.items()
            if table == "transactions" and change.new is not None and change.new.get("category_id") is None
        }
        ai_kwargs: dict[str, Any] = {}
        if uncategorized_ids:
            ai_kwargs["include_transaction_ids"] = uncategorized_ids
        if date_from is not None:
            ai_kwargs["date_from"] = date_from
        if date_to is not None:
            ai_kwargs["date_to"] = date_to
        if scoped:
            ai_kwargs["only_transaction_ids"] = set(txn_ids)
        # The rows the AI pass sends, chosen without calling the provider: a preview lists them and spends nothing, and
        # a commit bound to that preview sends them only while they are still the ones it listed.
        to_send = rows_to_send(
            conn, limit=max(len(rows), 1), plan_only=True, exclude_transaction_ids=matched_ids, **ai_kwargs
        )
        shown_hash = _ai_send_hash(changes, to_send)
        if not commit:
            configured_provider(getattr(args, "provider", None), rules_path)
            ai_report = {
                "would_send": len(to_send),
                "sent_rows": [
                    {"id": str(row["id"]), "date": row["date"], "description": row["description"],
                     "amount": int(row["amount_cents"] or 0) / 100}
                    for row in to_send[:_ROWS_SHOWN]
                ],
            }
        else:
            _changed_since_preview(args, shown_hash, sends=True)
            ai_report = categorize_uncategorized(
                conn, limit=max(len(rows), 1), dry_run=True, plan_only=True,
                exclude_transaction_ids=matched_ids,
                provider=getattr(args, "provider", None), batch_size=getattr(args, "batch_size", None),
                api_key=getattr(args, "api_key", None), rules_path=rules_path,
                **ai_kwargs,
            )
            ai_changes = ai_report.pop("ledger_changes")
            # The AI pass only planned here; its rows are written with the rest by this command's commit.
            ai_report.update(write_counts(saved=commit, categorized=ai_report.pop("categorized")))
            # AI follows the rule waterfall, so its final transaction proposal wins.
            for change in ai_changes:
                key = (change.table_name, str(change.row_pk))
                if change.table_name == "transactions":
                    source_by_id[str(change.row_pk)] = "ai"
                    changes[key] = change
                    continue
                prior = changes.get(key)
                if prior is not None and prior.new is not None and change.new is not None:
                    prior.new.update(change.new)
                    prior.old.update(change.old or {})
                    prior.volatile = frozenset(prior.volatile | change.volatile)
                else:
                    changes[key] = change
    shown = _auto_categorize_rows(conn, changes, source_by_id, date_filter, date_params)
    # A matched row whose plan changes no transaction column (only a memory counter) is not a changed row.
    changed_ids = {str(pk) for (table, pk), change in changes.items() if table == "transactions" and change.new is not None}
    updated = shown["rows_count"]
    newly_categorized = shown.pop("categorized_count")
    by_source: dict[str, int] = {}
    for txn_id, source in source_by_id.items():
        if txn_id in changed_ids:
            by_source[source] = by_source.get(source, 0) + 1
    ambiguous = by_source.get("ambiguous", 0) + int((ai_report or {}).get("failed", 0))
    total_cents = sum(int(row["amount_cents"] or 0) for row in rows if str(row["id"]) in changed_ids)

    planned_rows = _plan_order(changes.values())
    selector: dict[str, Any] = {"ai": bool(getattr(args, "ai", False))}
    if date_from is not None:
        selector["date_from"] = date_from
    if date_to is not None:
        selector["date_to"] = date_to
    if txn_ids:
        selector["ids"] = txn_ids
    plan = LedgerPlan("cat.auto-categorize", selector=selector, reason=reason, rows=planned_rows)
    command = "finance_cli cat auto-categorize"
    if date_from is not None:
        command += f" --from {shlex.quote(str(date_from))}"
    if date_to is not None:
        command += f" --to {shlex.quote(str(date_to))}"
    if txn_ids:
        command += f" --ids {','.join(txn_ids)}"
    if getattr(args, "ai", False):
        command += " --ai"
        if getattr(args, "provider", None):
            command += f" --provider {shlex.quote(args.provider)}"
        if getattr(args, "batch_size", None):
            command += f" --batch-size {args.batch_size}"
    data = _finish_category_plan(
        args, conn, plan, command,
        {"ambiguous": ambiguous, "by_source": by_source, "ai": ai_report, **shown},
        {"updated": updated, "categorized": newly_categorized, "rows_changed": updated},
        shown_hash=shown_hash,
    )
    other = updated - newly_categorized
    if commit:
        first = f"Auto-categorized {newly_categorized} transactions"
        first += f"; changed use type or source on {other} more" if other else ""
    else:
        first = f"[PREVIEW] Would auto-categorize {newly_categorized} transactions"
        first += f"; would change use type or source on {other} more" if other else ""
    cli_lines = [first]
    if ai_report is not None and not commit:
        cli_lines.append(
            f"ai: would send {ai_report['would_send']} transactions (their descriptions and amounts) to your AI "
            "provider; nothing is sent until you commit"
        )
    elif ai_report is not None:
        categorized = count_key("categorized", saved=commit)
        cli_lines.append(
            f"ai: {categorized}={ai_report[categorized]} "
            "failed={failed} batches={batches} "
            "tokens=in:{input_tokens}/out:{output_tokens} elapsed={elapsed_ms}ms".format(**ai_report)
        )
        if ai_report.get("error"):
            cli_lines.append(str(ai_report["error"]))
    cli_lines.append(f"next: {data['next']}")
    return {
        "data": data,
        "summary": {"total_transactions": updated, "total_amount": total_cents / 100},
        "cli_report": "\n".join(cli_lines),
    }


def handle_classify_use_type(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Classify eligible rows within inclusive date bounds, retaining the optional change reason."""
    classification_reason = str(getattr(args, "reason", None) or "").strip() or None
    if args.commit:
        _reject_placeholder_reason(classification_reason)
    date_from = getattr(args, "date_from", None)
    date_to = getattr(args, "date_to", None)
    date_filter = ""
    date_params = []
    if date_from is not None:
        date_filter += " AND t.date >= ?"
        date_params.append(date_from)
    if date_to is not None:
        date_filter += " AND t.date <= ?"
        date_params.append(date_to)
    rules = load_rules(path=rules_path)
    has_transfer_links = (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'transfer_links'").fetchone()
        is not None
    )
    # Transfer legs are never classified: payments and matched transfer legs are not income or expense.
    transfer_filter = (
        """
           AND NOT EXISTS (
               SELECT 1 FROM transfer_links tl
                WHERE tl.status = 'matched'
                  AND (tl.leg_a_txn_id = t.id OR tl.leg_b_txn_id = t.id)
           )
        """
        if has_transfer_links
        else ""
    )
    rows = conn.execute(
        f"""
        SELECT t.id, t.description, t.category_source, c.name AS category_name
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.is_active = 1
           AND t.use_type IS NULL
           AND COALESCE(t.is_payment, 0) = 0
           {transfer_filter}
           {date_filter}
        """,
        date_params,
    ).fetchall()

    updates: list[tuple[str, str, str]] = []
    by_reason = {"keyword_rule": 0, "category_override": 0}
    for row in rows:
        txn_id = str(row["id"])
        description = str(row["description"] or "")
        category_name = str(row["category_name"] or "").strip()
        category_source = str(row["category_source"] or "")

        resolved_use_type: str | None = None
        reason: str | None = None

        if category_source == "keyword_rule":
            keyword_match = match_keyword_rule(description, rules)
            if keyword_match and keyword_match.use_type in {"Business", "Personal"}:
                resolved_keyword_category = resolve_category_alias(keyword_match.category, rules)
                if category_name and resolved_keyword_category and resolved_keyword_category.lower() == category_name.lower():
                    resolved_use_type = keyword_match.use_type
                    reason = "keyword_rule"

        if resolved_use_type is None and category_name:
            override_use_type = get_category_override(category_name, category_source, rules)
            if override_use_type in {"Business", "Personal"}:
                resolved_use_type = override_use_type
                reason = "category_override"

        if resolved_use_type and reason:
            updates.append((txn_id, resolved_use_type, reason))
            by_reason[reason] += 1

    updated = 0
    if args.commit and updates:
        for txn_id, use_type, _reason in updates:
            conn.execute(
                """
                UPDATE transactions
                   SET use_type = ?,
                       updated_at = datetime('now')
                 WHERE id = ?
                   AND is_active = 1
                   AND use_type IS NULL
                """,
                (use_type, txn_id),
            )
            updated += 1
        conn.commit()

    candidate_updates = len(updates)
    cli_report = (
        f"{updated} transactions updated"
        if args.commit
        else f"{candidate_updates} transactions would be updated"
    )
    return {
        "data": {
            "commit": bool(args.commit),
            "reason": classification_reason,
            "date_from": date_from,
            "date_to": date_to,
            "scanned_null_use_type": len(rows),
            "candidate_updates": candidate_updates,
            **write_counts(saved=bool(args.commit), updated=updated if args.commit else candidate_updates),
            "by_reason": by_reason,
        },
        "summary": {
            "total_transactions": updated if args.commit else candidate_updates,
            "total_amount": 0,
        },
        "cli_report": cli_report,
    }


def _plan_normalize(conn: sqlite3.Connection, rules_path: Path | None = None):
    """Build the normalization state in memory, without issuing any writes."""
    rules = load_rules(path=rules_path)
    references: dict[str, list[tuple[str, str]]] = {}
    for table in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"):
        name = str(table["name"])
        quoted = '"' + name.replace('"', '""') + '"'
        for fk in conn.execute(f"PRAGMA foreign_key_list({quoted})"):
            if fk["table"] == "categories":
                references.setdefault(name, []).append((str(fk["from"]), str(fk["on_delete"])))
    tables = sorted(set(references) | {"categories", "transactions", "category_mappings"})
    original = {}
    state = {}
    for table in tables:
        quoted = '"' + table.replace('"', '""') + '"'
        original[table] = {str(row["id"]): dict(row) for row in conn.execute(f"SELECT * FROM {quoted} ORDER BY id")}
        state[table] = {pk: dict(row) for pk, row in original[table].items()}

    def canonical_id(name):
        for row in state["categories"].values():
            if row["name"].lower() == name.lower():
                row["is_system"] = 1
                return row["id"]
        pk = uuid.uuid5(uuid.NAMESPACE_URL, f"finance_cli:canonical-category:{name.lower()}").hex
        state["categories"][pk] = {"id": pk, "name": name, "is_system": 1}
        return pk

    plaid = csv_pdf = 0
    canonical_lc = {name.lower() for name in CANONICAL_CATEGORIES}
    for row in state["transactions"].values():
        if row["source_category"] is not None:
            continue
        if row["source"] == "plaid" and row["raw_plaid_json"]:
            try:
                payload = json.loads(row["raw_plaid_json"])
            except (json.JSONDecodeError, TypeError):
                continue
            pfc = payload.get("personal_finance_category") if isinstance(payload, dict) else None
            detailed = str(pfc.get("detailed") or "").strip() if isinstance(pfc, dict) else ""
            if detailed:
                row["source_category"] = detailed
                plaid += 1
        elif row["source"] in {"csv_import", "pdf_import"}:
            category = state["categories"].get(row["category_id"])
            name = str(category["name"] or "").strip() if category else ""
            if name and name.lower() not in canonical_lc:
                row["source_category"] = name
                csv_pdf += 1

    seeded = 0
    for source, target in sorted(rules.category_aliases.items()):
        target_id = canonical_id(target) if target else None
        mapping = next(
            (row for row in state["category_mappings"].values()
             if row["source_category"].lower() == source.lower() and not row["source"]),
            None,
        )
        if mapping is None:
            pk = uuid.uuid5(uuid.NAMESPACE_URL, f"finance_cli:category-mapping:{source.lower()}").hex
            mapping = {"id": pk, "source_category": source, "source": None}
            state["category_mappings"][pk] = mapping
        mapping.update(category_id=target_id, created_by="system", confidence=1.0, is_enabled=1)
        seeded += 1

    remapped = moved = nulled = 0
    unmapped = []
    for pk, category in sorted(list(state["categories"].items()), key=lambda item: (item[1]["name"], item[0])):
        name = str(category["name"] or "").strip()
        if not name or name in CANONICAL_CATEGORIES:
            continue
        resolved = resolve_category_alias(name, rules)
        if resolved is not None and resolved not in CANONICAL_CATEGORIES:
            unmapped.append(name)
            continue
        target_id = canonical_id(resolved) if resolved else None
        if target_id == pk:
            continue
        for table, columns in references.items():
            for row_id, row in list(state[table].items()):
                for column, on_delete in columns:
                    if row.get(column) != pk:
                        continue
                    if target_id is None and on_delete == "CASCADE":
                        del state[table][row_id]
                        break
                    if target_id is None and on_delete not in {"SET NULL", "CASCADE"}:
                        # Preserve SQLite's refusal to delete a restricted category.
                        raise ValidationError(f"Cannot normalize category {name!r}: referenced by {table}.{column}")
                    if table == "categories" and column == "parent_id":
                        ancestor = target_id
                        seen_ancestors = {row_id}
                        while ancestor in state["categories"]:
                            if ancestor in seen_ancestors:
                                row[column] = None
                                break
                            seen_ancestors.add(ancestor)
                            ancestor = state["categories"][ancestor].get("parent_id")
                        else:
                            row[column] = None if target_id == row_id else target_id
                    else:
                        row[column] = target_id
                    if table == "transactions" and column == "category_id":
                        if target_id is None:
                            row.update(category_source=None, category_confidence=None)
                            nulled += 1
                        else:
                            moved += 1
        del state["categories"][pk]
        remapped += 1
    for name in sorted(CANONICAL_CATEGORIES):
        canonical_id(name)

    changes = []
    for table in tables:
        for pk in sorted(original[table].keys() | state[table].keys()):
            old, new = original[table].get(pk), state[table].get(pk)
            if old == new:
                continue
            if old is not None and new is not None:
                fields = {column: value for column, value in new.items() if old.get(column) != value}
                changes.append(LedgerRowChange(table, pk, {column: old[column] for column in fields}, fields))
            else:
                changes.append(LedgerRowChange(table, pk, old, new))
    def _category_delete_depth(pk: str) -> int:
        depth = 0
        seen: set[str] = set()
        cur = pk
        while cur and cur not in seen:
            seen.add(cur)
            row = original["categories"].get(cur)
            parent_id = str(row.get("parent_id") or "") if row else ""
            if not parent_id:
                break
            depth += 1
            cur = parent_id
        return depth

    # Insert canonical targets, move all references, then delete old categories (children before parents).
    changes.sort(key=lambda row: (
        0 if row.table_name == "categories" and row.old is None else
        2 if row.table_name == "categories" and row.new is None else 1,
        -_category_delete_depth(str(row.row_pk)) if row.table_name == "categories" and row.new is None else 0,
        row.table_name, str(row.row_pk),
    ))
    # A canonical category is marked when the plan inserts it or sets its ``is_system`` flag; one already marked is not.
    marked = sum(
        1 for row in changes
        if row.table_name == "categories" and row.new is not None and row.new.get("is_system") == 1
    )
    return changes, {
        "source_category_backfilled": {"plaid": plaid, "csv_pdf": csv_pdf, "total": plaid + csv_pdf},
        "mappings_seeded": seeded,
        "categories_remapped": remapped,
        "transactions_moved": moved,
        "transactions_nulled": nulled,
        "canonical_marked": marked,
        "normalized": len(changes),
    }, {"unmapped_categories": sorted(set(unmapped))}


def handle_normalize(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    commit, reason = _mutation_options(args, "cat.normalize")
    changes, counts, report = _plan_normalize(conn, rules_path)
    plan = LedgerPlan("cat.normalize", reason=reason, rows=changes)
    data = _finish_category_plan(args, conn, plan, "finance_cli cat normalize", report, counts)
    shown = ("source_category_backfilled", "mappings_seeded", "categories_remapped", "transactions_moved",
             "transactions_nulled", "canonical_marked")
    lines = ["Normalized categories" if commit else "[PREVIEW] Would normalize categories"]
    for name in shown:
        key = count_key(name, saved=commit)
        value = data[key]["total"] if name == "source_category_backfilled" else data[key]
        lines.append(f"{key}={value}")
    if data["unmapped_categories"]:
        lines.append("unmapped: " + ", ".join(data["unmapped_categories"]))
    lines.append(f"next: {data['next']}")
    return {
        "data": data,
        "summary": {"total_categories": data[count_key("categories_remapped", saved=commit)]},
        "cli_report": "\n".join(lines),
    }
