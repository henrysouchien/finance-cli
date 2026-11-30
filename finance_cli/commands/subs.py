"""Subscription commands."""

from __future__ import annotations

import shlex
import sqlite3
import uuid
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from finance_cli.exceptions import NotFoundError, ValidationError

from ..analytics import log_event
from ..db import _connected_main_db_path
from ..ledger_guard import LedgerPlan, commit_plan, preview_plan, write_counts
from ..debt_calculator import (
    MAX_SIM_MONTHS,
    compute_dashboard,
    extra_payment_impact,
    load_debt_cards,
)
from ..models import cents_to_dollars, dollars_to_cents
from ..subscriptions import (
    apply_recurring_flags,
    is_fixed_subscription_candidate,
    _monthly_equivalent,
    detect_recurring_patterns,
    plan_subscription_detection,
    subscription_burn,
    subscription_spend_history,
)
from ..spending_analysis import (
    _DEFAULT_ESSENTIAL_CATEGORIES as _DEFAULT_ESSENTIAL_CATEGORIES,
    is_essential as _is_essential,
    load_essential_categories as _load_essential_categories,
)
from .common import fmt_dollars
from .common import get_category_id_by_name
from .common import local_today, month_completeness, transaction_date_span


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("subs", parents=[format_parent], help="Subscription tracking")
    subs_sub = parser.add_subparsers(dest="subs_command", required=True)

    p_list = subs_sub.add_parser("list", parents=[format_parent], help="List subscriptions")
    p_list.add_argument("--all", dest="show_all", action="store_true", help="Include inactive subscriptions")
    p_list.set_defaults(func=handle_list, command_name="subs.list")

    p_detect = subs_sub.add_parser("detect", parents=[format_parent], help="Detect subscriptions (preview; --commit writes)")
    p_detect.add_argument("--commit", action="store_true", help="Write detected subscriptions (default is preview)")
    p_detect.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_detect.add_argument("--expect-plan", help="Expected plan hash from preview")
    p_detect.set_defaults(func=handle_detect, command_name="subs.detect")

    p_recurring = subs_sub.add_parser("recurring", parents=[format_parent], help="List recurring patterns")
    p_recurring.set_defaults(func=handle_recurring, command_name="subs.recurring")

    p_add = subs_sub.add_parser("add", parents=[format_parent], help="Add subscription")
    p_add.add_argument("--vendor", required=True)
    p_add.add_argument("--amount", required=True)
    p_add.add_argument("--frequency", required=True, choices=["weekly", "biweekly", "monthly", "quarterly", "yearly"])
    p_add.add_argument("--category")
    p_add.add_argument("--use-type", choices=["Business", "Personal"])
    p_add.set_defaults(func=handle_add, command_name="subs.add")

    p_update = subs_sub.add_parser("update", parents=[format_parent], help="Update subscription")
    p_update.add_argument("id")
    p_update.add_argument("--vendor")
    p_update.add_argument("--amount")
    p_update.add_argument("--frequency", choices=["weekly", "biweekly", "monthly", "quarterly", "yearly"])
    p_update.add_argument("--category")
    p_update.add_argument("--clear-category", action="store_true")
    p_update.add_argument("--use-type", choices=["Business", "Personal"])
    p_update.add_argument("--clear-use-type", action="store_true")
    p_update.set_defaults(func=handle_update, command_name="subs.update")

    p_cancel = subs_sub.add_parser("cancel", parents=[format_parent], help="Cancel subscription")
    p_cancel.add_argument("id")
    p_cancel.set_defaults(func=handle_cancel, command_name="subs.cancel")

    p_total = subs_sub.add_parser("total", parents=[format_parent], help="Subscription burn totals")
    p_total.set_defaults(func=handle_total, command_name="subs.total")

    p_audit = subs_sub.add_parser("audit", parents=[format_parent], help="Audit subs vs debt payoff impact")
    p_audit.set_defaults(func=handle_audit, command_name="subs.audit")


_MONTHLY_MULTIPLIERS = {
    "weekly": 52 / 12,
    "biweekly": 26 / 12,
    "monthly": 1.0,
    "quarterly": 1 / 3,
    "yearly": 1 / 12,
}


def _resolve_subscription_id(conn: sqlite3.Connection, subscription_id: str) -> str:
    subscription_id = subscription_id.strip()
    if not subscription_id:
        raise ValidationError("Subscription id is required")
    row = conn.execute(
        "SELECT id FROM subscriptions WHERE id = ?",
        (subscription_id,),
    ).fetchone()
    if row is not None:
        return str(row["id"])

    matches = conn.execute(
        """
        SELECT id
          FROM subscriptions
         WHERE substr(id, 1, ?) = ?
         ORDER BY id
         LIMIT 2
        """,
        (len(subscription_id), subscription_id),
    ).fetchall()
    if not matches:
        raise NotFoundError(f"Subscription {subscription_id} not found")
    if len(matches) > 1:
        raise ValidationError(f"Subscription id prefix {subscription_id} is ambiguous; use the full id")
    return str(matches[0]["id"])


def _fetch_subscription(conn: sqlite3.Connection, subscription_id: str) -> sqlite3.Row:
    row = conn.execute(
        """
        SELECT s.*, c.name AS category_name
          FROM subscriptions s
          LEFT JOIN categories c ON c.id = s.category_id
         WHERE s.id = ?
        """,
        (subscription_id,),
    ).fetchone()
    if row is None:
        raise NotFoundError(f"Subscription {subscription_id} not found")
    return row


def handle_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    rows = conn.execute(
        """
        SELECT s.*, c.name AS category_name
          FROM subscriptions s
          LEFT JOIN categories c ON c.id = s.category_id
         ORDER BY s.is_active DESC, s.vendor_name ASC
        """
    ).fetchall()

    all_subs = []
    for row in rows:
        item = dict(row)
        item["amount"] = cents_to_dollars(int(item["amount_cents"]))
        freq = str(item.get("frequency") or "monthly")
        multiplier = _MONTHLY_MULTIPLIERS.get(freq, 1.0)
        item["monthly_amount"] = abs(item["amount"]) * multiplier
        all_subs.append(item)

    active_subs = [s for s in all_subs if int(s.get("is_active", 0))]
    inactive_subs = [s for s in all_subs if not int(s.get("is_active", 0))]
    listed_subs = all_subs if args.show_all else active_subs

    # Sort by monthly cost descending
    display_subs = sorted(listed_subs, key=lambda s: s["monthly_amount"], reverse=True)

    total_monthly_burn = sum(s["monthly_amount"] for s in active_subs)

    if display_subs:
        header = f"{len(active_subs)} active subscription{'s' if len(active_subs) != 1 else ''} \u2014 {fmt_dollars(total_monthly_burn)}/mo"
        cli_lines = [header, ""]
        for s in display_subs:
            short_id = str(s.get("id") or "")[:8].ljust(8)
            vendor = (s.get("vendor_name") or "")[:30].ljust(30)
            freq = (s.get("frequency") or "")[:10].ljust(10)
            amt = fmt_dollars(abs(s["amount"]))
            monthly = fmt_dollars(s["monthly_amount"])
            sub_type_tag = " [metered]" if s.get("sub_type") == "metered" else ""
            cli_lines.append(f"  {short_id} {vendor} {freq} {amt:>10s}  {monthly:>10s}/mo{sub_type_tag}")
        if not args.show_all and inactive_subs:
            cli_lines.append("")
            cli_lines.append(f"({len(inactive_subs)} inactive hidden \u2014 use --all to show)")
        cli_report = "\n".join(cli_lines)
    else:
        cli_report = "No subscriptions"

    return {
        "data": {"subscriptions": listed_subs},
        "summary": {
            "total_subscriptions": len(all_subs),
            "active_subscriptions": len(active_subs),
            "inactive_subscriptions": len(inactive_subs),
        },
        "cli_report": cli_report,
    }


def handle_detect(args, conn: sqlite3.Connection) -> dict[str, Any]:
    commit = bool(args.commit)
    rows, flag_changes, report = plan_subscription_detection(conn)
    counts = report.pop("counts")
    plan = LedgerPlan("subs.detect", reason=getattr(args, "reason", None), rows=rows)
    surface = str(getattr(args, "surface", None) or "cli")
    if commit:
        data = commit_plan(
            conn,
            plan,
            expect_plan=getattr(args, "expect_plan", None),
            actor="user" if surface == "cli" else "agent",
            surface=surface,
            extra=report,
            counts=counts,
        )
        apply_recurring_flags(conn, flag_changes)
        log_event(
            _connected_main_db_path(conn),
            "feature.subscription_detected",
            properties={"count": int(report.get("detected", 0))},
        )
    else:
        data = preview_plan(
            plan,
            next_command=(
                f"finance_cli subs detect --commit --expect-plan {plan.hash} "
                f"--reason {shlex.quote('Record detected subscriptions')}"
            ),
            extra=report,
            counts=counts,
        )
    # The batch holds the subscription rows; the is_recurring refresh is written beside it, so both counts cover it.
    data["would_change"] = len(rows) + len(flag_changes)
    if commit:
        data["changed"] = data["would_change"]
    shown = ("inserted", "updated", "deactivated", "recurring_flags_changed")
    shaped = write_counts(saved=commit, **{key: counts[key] for key in shown})
    cli_report = (
        f"detected={report['detected']} matched_manual={report['matched_manual']} "
        + " ".join(f"{key}={value}" for key, value in shaped.items() if key != "saved")
        + f" recurring={report['recurring_patterns']} recurring_txns={report['recurring_txns']}\n"
        f"{'After commit' if not commit else 'Now'}: {report['active_after']} active subscriptions, "
        f"{fmt_dollars(cents_to_dollars(report['monthly_burn_after_cents']))}/mo"
        + "".join(
            f"\n  {item['vendor_name'][:30]:<30s} {fmt_dollars(cents_to_dollars(item['monthly_cents'])):>10s}/mo"
            for item in report["top_after"]
        )
    )
    if commit:
        cli_report += (
            f"\nbatch {data['batch_id']}: {len(rows)} subscription rows (undo with: {data['next']}); "
            f"{len(flag_changes)} recurring flags refreshed"
        )
    else:
        cli_report = (
            f"[PREVIEW] {cli_report}\nNothing written; {data['would_change']} rows would change. "
            f"Apply with: {data['next']}"
        )
    return {
        "data": data,
        "summary": {"total_detected": report["detected"], "dry_run": not commit, "would_change": data["would_change"]},
        "cli_report": cli_report,
    }


def handle_recurring(args, conn: sqlite3.Connection) -> dict[str, Any]:
    patterns = detect_recurring_patterns(conn)
    category_rows = conn.execute("SELECT id, name FROM categories").fetchall()
    category_by_id = {str(row["id"]): str(row["name"]) for row in category_rows}

    recurring: list[dict[str, Any]] = []
    for pattern in patterns:
        is_subscription_eligible = is_fixed_subscription_candidate(
            pattern, category_by_id.get(pattern.category_id, "")
        )
        category_name = category_by_id.get(pattern.category_id, pattern.category_id)
        recurring.append(
            {
                "vendor_name": pattern.vendor_name,
                "account_id": pattern.account_id,
                "frequency": pattern.frequency,
                "median_amount_cents": pattern.median_amount_cents,
                "median_amount": cents_to_dollars(pattern.median_amount_cents),
                "amount_variance": pattern.amount_variance,
                "amount_variance_pct": round(pattern.amount_variance * 100, 2),
                "category_id": pattern.category_id,
                "category": category_name,
                "use_type": pattern.use_type,
                "next_expected": pattern.next_expected,
                "occurrence_count": pattern.occurrence_count,
                "transaction_count": len(pattern.transaction_ids),
                "subscription_eligible": is_subscription_eligible,
            }
        )

    cli_report = (
        "\n".join(
            (
                f"{row['vendor_name']} {row['frequency']} {row['median_amount']:.2f} "
                f"var={row['amount_variance_pct']:.1f}% n={row['occurrence_count']} "
                f"category={row['category'] or '-'} "
                f"{'subscription' if row['subscription_eligible'] else 'recurring'}"
            )
            for row in recurring
        )
        if recurring
        else "No recurring patterns"
    )
    return {
        "data": {"patterns": recurring},
        "summary": {"total_patterns": len(recurring)},
        "cli_report": cli_report,
    }


def handle_add(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    idempotency_key = getattr(args, "idempotency_key", None)
    category_id = get_category_id_by_name(conn, args.category, required=True)
    sub_id = uuid.uuid4().hex

    try:
        conn.execute(
            """
            INSERT INTO subscriptions (
                id,
                vendor_name,
                category_id,
                amount_cents,
                frequency,
                next_expected,
                is_active,
                use_type,
                is_auto_detected,
                idempotency_key
            ) VALUES (?, ?, ?, ?, ?, NULL, 1, ?, 0, ?)
            """,
            (
                sub_id,
                args.vendor,
                category_id,
                dollars_to_cents(args.amount),
                args.frequency,
                args.use_type,
                idempotency_key,
            ),
        )
    except sqlite3.IntegrityError as exc:
        if idempotency_key and "idempotency_key" in str(exc):
            conn.rollback()
            existing = conn.execute(
                "SELECT id FROM subscriptions WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if existing is None:
                raise
            return {
                "data": {
                    "subscription_id": existing["id"],
                    "already_existed": True,
                    **({"dry_run": True} if dry_run else {}),
                },
                "summary": {"total_subscriptions": 1},
                "cli_report": f"Subscription {existing['id']} already exists (idempotent retry)",
            }
        raise
    result = {
        "data": {"subscription_id": sub_id, **({"dry_run": True} if dry_run else {})},
        "summary": {"total_subscriptions": 1},
        "cli_report": (
            f"[DRY RUN] Would add subscription {args.vendor}"
            if dry_run
            else f"Added subscription {args.vendor}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_update(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    subscription_id = _resolve_subscription_id(conn, str(args.id))
    existing = _fetch_subscription(conn, subscription_id)

    if getattr(args, "category", None) and bool(getattr(args, "clear_category", False)):
        raise ValidationError("subs update accepts --category or --clear-category, not both")
    if getattr(args, "use_type", None) and bool(getattr(args, "clear_use_type", False)):
        raise ValidationError("subs update accepts --use-type or --clear-use-type, not both")

    updates: list[tuple[str, Any]] = []
    changes: dict[str, dict[str, Any]] = {}
    field_requested = False

    def add_change(column: str, old_value: Any, new_value: Any, *, public_name: str | None = None) -> None:
        if old_value == new_value:
            return
        updates.append((column, new_value))
        changes[public_name or column] = {"old": old_value, "new": new_value}

    vendor = getattr(args, "vendor", None)
    if vendor is not None:
        field_requested = True
        vendor = str(vendor).strip()
        if not vendor:
            raise ValidationError("subs update --vendor cannot be empty")
        add_change("vendor_name", existing["vendor_name"], vendor, public_name="vendor")

    amount = getattr(args, "amount", None)
    if amount is not None:
        field_requested = True
        amount_cents = dollars_to_cents(amount)
        if amount_cents <= 0:
            raise ValidationError("Subscription amount must be greater than zero")
        existing_amount_cents = int(existing["amount_cents"])
        if existing_amount_cents != amount_cents:
            updates.append(("amount_cents", amount_cents))
            changes["amount"] = {
                "old": cents_to_dollars(existing_amount_cents),
                "new": cents_to_dollars(amount_cents),
            }

    frequency = getattr(args, "frequency", None)
    if frequency is not None:
        field_requested = True
        add_change("frequency", existing["frequency"], frequency)

    if bool(getattr(args, "clear_category", False)):
        field_requested = True
        if existing["category_id"] is not None:
            updates.append(("category_id", None))
            changes["category"] = {"old": existing["category_name"], "new": None}
    elif getattr(args, "category", None) is not None:
        field_requested = True
        category_name = str(args.category).strip()
        if not category_name:
            raise ValidationError("subs update --category cannot be empty")
        category_id = get_category_id_by_name(conn, category_name)
        if not category_id:
            raise NotFoundError(f"Category '{category_name}' not found")
        if existing["category_id"] != category_id:
            updates.append(("category_id", category_id))
            changes["category"] = {"old": existing["category_name"], "new": category_name}

    if bool(getattr(args, "clear_use_type", False)):
        field_requested = True
        add_change("use_type", existing["use_type"], None)
    elif getattr(args, "use_type", None) is not None:
        field_requested = True
        add_change("use_type", existing["use_type"], args.use_type)

    if not field_requested:
        raise ValidationError(
            "subs update requires at least one field: --vendor, --amount, --frequency, "
            "--category, --clear-category, --use-type, or --clear-use-type"
        )

    if not updates:
        return {
            "data": {
                "subscription_id": subscription_id,
                "changes": {},
                "no_changes": True,
                **({"dry_run": True} if dry_run else {}),
            },
            "summary": {"total_subscriptions": 1, **write_counts(saved=False, fields_changed=0)},
            "cli_report": f"No changes needed for subscription {subscription_id}",
        }

    if not dry_run:
        set_clause = ", ".join(f"{column} = ?" for column, _value in updates)
        conn.execute(
            f"UPDATE subscriptions SET {set_clause} WHERE id = ?",
            [value for _column, value in updates] + [subscription_id],
        )
        conn.commit()

    changed_fields = ", ".join(changes.keys())
    return {
        "data": {
            "subscription_id": subscription_id,
            "changes": changes,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_subscriptions": 1, **write_counts(saved=not dry_run, fields_changed=len(changes))},
        "cli_report": (
            f"[DRY RUN] Would update subscription {subscription_id}: {changed_fields}"
            if dry_run
            else f"Updated subscription {subscription_id}: {changed_fields}"
        ),
    }


def handle_cancel(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    subscription_id = _resolve_subscription_id(conn, str(args.id))
    cursor = conn.execute(
        "UPDATE subscriptions SET is_active = 0 WHERE id = ?",
        (subscription_id,),
    )
    if cursor.rowcount == 0:
        raise NotFoundError(f"Subscription {subscription_id} not found")

    result = {
        "data": {
            "subscription_id": subscription_id,
            "is_active": False,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_subscriptions": 1},
        "cli_report": (
            f"[DRY RUN] Would cancel subscription {subscription_id}"
            if dry_run
            else f"Canceled subscription {subscription_id}"
        ),
    }
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return result


def handle_total(args, conn: sqlite3.Connection) -> dict[str, Any]:
    totals = subscription_burn(conn)
    totals_out = {
        **totals,
        "monthly_burn": cents_to_dollars(totals["monthly_burn_cents"]),
        "yearly_burn": cents_to_dollars(totals["yearly_burn_cents"]),
    }
    return {
        "data": totals_out,
        "summary": {"total_subscriptions": totals["active_subscriptions"]},
        "cli_report": (
            f"Subscription Burn: {fmt_dollars(totals_out['monthly_burn'])}/mo "
            f"({fmt_dollars(totals_out['yearly_burn'])}/yr)\n"
            f"{totals['active_subscriptions']} active subscriptions"
        ),
    }


def handle_history(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Monthly subscription burn history for sparklines."""
    months_count = max(1, getattr(args, "months", 6))
    essential_categories = _load_essential_categories(rules_path=rules_path)
    history = subscription_spend_history(
        conn,
        months=months_count,
        essential_categories=essential_categories,
    )
    month_keys = list(history["months"])
    # A month-to-month burn change is read only between complete months.
    completeness = month_completeness(transaction_date_span(conn), month_keys, local_today())

    if not month_keys:
        return {
            "data": {
                "months": month_keys,
                "totals_cents": {},
                "essential_cents": {},
                "discretionary_cents": {},
            },
            "summary": {"months": 0},
            "cli_report": "No months.",
        }

    transaction_count = int(history.get("transaction_count", 0))
    if transaction_count > 0:
        return {
            "data": {
                "months": month_keys,
                "totals_cents": history["totals_cents"],
                "essential_cents": history["essential_cents"],
                "discretionary_cents": history["discretionary_cents"],
                **completeness,
            },
            "summary": {
                "months": len(month_keys),
                "source": "transactions",
                "transaction_count": transaction_count,
            },
            "cli_report": (
                f"Subscription burn history: {transaction_count} matched charge"
                f"{'' if transaction_count == 1 else 's'} across {len(month_keys)} months"
            ),
        }

    rows = conn.execute(
        """
        SELECT s.amount_cents,
               s.frequency,
               c.name AS category_name
          FROM subscriptions s
          LEFT JOIN categories c ON c.id = s.category_id
         WHERE s.is_active = 1
        """
    ).fetchall()

    if not rows:
        zero_months = {month: 0 for month in month_keys}
        return {
            "data": {
                "months": month_keys,
                "totals_cents": zero_months,
                "essential_cents": zero_months.copy(),
                "discretionary_cents": zero_months.copy(),
                **completeness,
            },
            "summary": {"months": len(month_keys)},
            "cli_report": "No active subscriptions.",
        }

    total_cents = 0
    essential_cents = 0
    discretionary_cents = 0

    for row in rows:
        monthly_cents = _monthly_equivalent(
            abs(int(row["amount_cents"] or 0)),
            str(row["frequency"] or "monthly"),
        )
        total_cents += monthly_cents
        category_name = str(row["category_name"] or "")
        if _is_essential(category_name, essential_categories):
            essential_cents += monthly_cents
        else:
            discretionary_cents += monthly_cents

    totals = {month: total_cents for month in month_keys}
    essentials = {month: essential_cents for month in month_keys}
    discretionaries = {month: discretionary_cents for month in month_keys}

    return {
        "data": {
            "months": month_keys,
            "totals_cents": totals,
            "essential_cents": essentials,
            "discretionary_cents": discretionaries,
            **completeness,
        },
        "summary": {"months": len(month_keys)},
        "cli_report": f"Subscription burn: {total_cents} cents/mo projected across {len(month_keys)} months",
    }


def handle_audit(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    essential_categories = _load_essential_categories(rules_path=rules_path)

    rows = conn.execute(
        """
        SELECT s.id,
               s.vendor_name,
               s.amount_cents,
               s.frequency,
               c.name AS category_name
          FROM subscriptions s
          LEFT JOIN categories c ON c.id = s.category_id
         WHERE s.is_active = 1
         ORDER BY s.vendor_name ASC
        """
    ).fetchall()

    subscriptions: list[dict[str, Any]] = []
    for row in rows:
        category_name = str(row["category_name"] or "")
        monthly_cents = _monthly_equivalent(
            abs(int(row["amount_cents"] or 0)),
            str(row["frequency"] or "monthly"),
        )
        classification = "essential" if _is_essential(category_name, essential_categories) else "discretionary"
        subscriptions.append(
            {
                "id": str(row["id"]),
                "vendor_name": str(row["vendor_name"] or ""),
                "monthly_cents": int(monthly_cents),
                "category": category_name,
                "classification": classification,
                "est_interest_saved_cents": 0,
                "est_months_saved": 0.0,
            }
        )

    subscriptions.sort(key=lambda item: (-int(item["monthly_cents"]), str(item["vendor_name"]).casefold()))

    essential_subs = [item for item in subscriptions if item["classification"] == "essential"]
    discretionary_subs = [item for item in subscriptions if item["classification"] == "discretionary"]

    essential_monthly_cents = sum(int(item["monthly_cents"]) for item in essential_subs)
    discretionary_monthly_cents = sum(int(item["monthly_cents"]) for item in discretionary_subs)
    total_monthly_cents = essential_monthly_cents + discretionary_monthly_cents

    zero_baseline = {
        "total_debt_cents": 0,
        "weighted_avg_apr": None,
        "monthly_minimums_cents": 0,
        "monthly_interest_cents": 0,
        "months_to_payoff": 0,
        "fully_paid_off": True,
        "total_interest_cents": 0,
        "apr_unknown_count": 0,
        "apr_unknown_balance_cents": 0,
    }

    cards = load_debt_cards(conn)
    if not cards:
        cli_lines = [
            "SUBSCRIPTION AUDIT",
            "==================",
            "",
            f"{len(subscriptions)} active subscriptions - {fmt_dollars(cents_to_dollars(total_monthly_cents))}/mo",
            f"  Essential:     {len(essential_subs)} subs   {fmt_dollars(cents_to_dollars(essential_monthly_cents))}/mo",
            (
                f"  Discretionary: {len(discretionary_subs)} subs   "
                f"{fmt_dollars(cents_to_dollars(discretionary_monthly_cents))}/mo"
            ),
            "",
            "DEBT CONTEXT",
            "  No active credit card debt balances.",
            "",
            "DISCRETIONARY SUBSCRIPTIONS (by monthly cost)",
            "  None" if not discretionary_subs else "",
            "",
            "SCENARIOS",
            "  No debt cards with balance > 0; scenarios unavailable.",
        ]
        if discretionary_subs:
            cli_lines[11] = "                                   Monthly  Est Interest Saved  Est Months Saved"
            for sub in discretionary_subs:
                vendor = str(sub["vendor_name"])[:32].ljust(32)
                monthly = f"{fmt_dollars(cents_to_dollars(int(sub['monthly_cents'])))}"
                interest_saved = fmt_dollars(cents_to_dollars(int(sub["est_interest_saved_cents"])))
                months_saved = f"{float(sub['est_months_saved']):.1f}"
                cli_lines.append(
                    f"  {vendor} {monthly:>8s}/mo {interest_saved:>18s} {months_saved:>17s}"
                )
        cli_report = "\n".join(line for line in cli_lines if line != "")

        return {
            "data": {
                "subscriptions": subscriptions,
                "essential_count": len(essential_subs),
                "essential_monthly_cents": essential_monthly_cents,
                "discretionary_count": len(discretionary_subs),
                "discretionary_monthly_cents": discretionary_monthly_cents,
                "scenarios": [],
                "baseline": zero_baseline,
            },
            "summary": {
                "total_subscriptions": len(subscriptions),
                "essential_count": len(essential_subs),
                "discretionary_count": len(discretionary_subs),
                "discretionary_monthly_cents": discretionary_monthly_cents,
            },
            "cli_report": cli_report,
        }

    debt_context = compute_dashboard(cards)
    no_change = extra_payment_impact(cards, 0)
    baseline_outcome = no_change["baseline"]
    baseline_fully_paid_off = bool(no_change["baseline_paid_off"])
    baseline = {
        "total_debt_cents": int(debt_context.get("total_balance_cents", 0)),
        "weighted_avg_apr": debt_context.get("weighted_avg_apr"),
        "monthly_minimums_cents": int(debt_context.get("total_min_payment_cents", 0)),
        "monthly_interest_cents": int(debt_context.get("total_monthly_interest_cents", 0)),
        "months_to_payoff": baseline_outcome["months_to_payoff"],
        "fully_paid_off": baseline_fully_paid_off,
        "total_interest_cents": int(baseline_outcome["total_interest_cents"]),
        "apr_unknown_count": int(no_change["apr_unknown_count"]),
        "apr_unknown_balance_cents": int(no_change["apr_unknown_balance_cents"]),
    }

    def _scenario(name: str, affected: list[dict[str, Any]]) -> dict[str, Any]:
        monthly_savings_cents = sum(int(item["monthly_cents"]) for item in affected)
        impact = extra_payment_impact(cards, monthly_savings_cents)
        outcome = impact["scenario"]
        return {
            "name": name,
            "subs_affected": [str(item["vendor_name"]) for item in affected],
            "monthly_savings_cents": int(monthly_savings_cents),
            "months_to_payoff": outcome["months_to_payoff"],
            "fully_paid_off": bool(outcome["paid_off"]),
            "total_interest_cents": int(outcome["total_interest_cents"]),
            "baseline_paid_off": bool(impact["baseline_paid_off"]),
            "months_shaved": impact["months_saved"],
            "interest_saved_cents": impact["interest_saved_cents"],
        }

    # A narrower cut is a scenario only when it changes something and differs
    # from every broader one: with two discretionary subscriptions "Cut top 3"
    # is "Cut all discretionary" under another name.
    scenarios = [_scenario("Cut all discretionary", discretionary_subs)]
    for name, affected in (
        ("Cut top 3", discretionary_subs[:3]),
        (
            "Cut all discretionary over $50/mo",
            [item for item in discretionary_subs if int(item["monthly_cents"]) > 5000],
        ),
    ):
        vendors = [str(item["vendor_name"]) for item in affected]
        if vendors and all(vendors != scenario["subs_affected"] for scenario in scenarios):
            scenarios.append(_scenario(name, affected))

    all_discretionary_interest_saved_cents = scenarios[0]["interest_saved_cents"]
    all_discretionary_months_saved = scenarios[0]["months_shaved"]

    for item in discretionary_subs:
        sub_monthly_cents = int(item["monthly_cents"])
        if discretionary_monthly_cents <= 0:
            item["est_interest_saved_cents"] = 0
            item["est_months_saved"] = 0.0
            continue
        if all_discretionary_interest_saved_cents is None:
            item["est_interest_saved_cents"] = None
            item["est_months_saved"] = None
            continue
        item["est_interest_saved_cents"] = int(
            (
                Decimal(sub_monthly_cents)
                / Decimal(discretionary_monthly_cents)
                * Decimal(all_discretionary_interest_saved_cents)
            ).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        )
        item["est_months_saved"] = round(
            sub_monthly_cents / discretionary_monthly_cents * float(all_discretionary_months_saved),
            1,
        )

    avg_apr = baseline.get("weighted_avg_apr")
    avg_apr_text = f"{float(avg_apr):.2f}%" if avg_apr is not None else "N/A"
    unknown_apr_caveat = ""
    unknown_apr_count = int(baseline.get("apr_unknown_count") or 0)
    unknown_apr_balance_cents = int(baseline.get("apr_unknown_balance_cents") or 0)
    if unknown_apr_count > 0:
        unknown_apr_caveat = (
            f"{unknown_apr_count} debt card(s) totaling "
            f"{fmt_dollars(cents_to_dollars(unknown_apr_balance_cents))} have unknown APR; "
            "interest and payoff estimates are lower-bound because those balances use 0% APR."
        )
    if baseline["fully_paid_off"]:
        min_only_text = f"~{baseline['months_to_payoff']} months"
    else:
        min_only_text = f">{MAX_SIM_MONTHS} months (not paid off in {MAX_SIM_MONTHS}-mo cap)"

    cli_lines = [
        "SUBSCRIPTION AUDIT",
        "==================",
        "",
        f"{len(subscriptions)} active subscriptions - {fmt_dollars(cents_to_dollars(total_monthly_cents))}/mo",
        f"  Essential:     {len(essential_subs)} subs   {fmt_dollars(cents_to_dollars(essential_monthly_cents))}/mo",
        (
            f"  Discretionary: {len(discretionary_subs)} subs   "
            f"{fmt_dollars(cents_to_dollars(discretionary_monthly_cents))}/mo"
        ),
        "",
        "DEBT CONTEXT",
        (
            f"  Total debt: {fmt_dollars(cents_to_dollars(int(baseline['total_debt_cents'])))}"
            f" | Avg APR: {avg_apr_text}"
        ),
        (
            f"  Minimums: {fmt_dollars(cents_to_dollars(int(baseline['monthly_minimums_cents'])))}"
            f"/mo | Interest: {fmt_dollars(cents_to_dollars(int(baseline['monthly_interest_cents'])))}"
            "/mo"
        ),
        (
            f"  Min-only payoff: {min_only_text}, "
            f"{fmt_dollars(cents_to_dollars(int(baseline['total_interest_cents'])))} interest"
        ),
    ]
    if unknown_apr_caveat:
        cli_lines.append(f"  Note: {unknown_apr_caveat}")
    if not baseline_fully_paid_off:
        cli_lines.append(
            f"  Note: Minimum payments never clear the balance within {MAX_SIM_MONTHS} months; "
            "interest saved is not estimated, scenarios show their own payoff time."
        )
    cli_lines.extend(["", "DISCRETIONARY SUBSCRIPTIONS (by monthly cost)"])

    if discretionary_subs:
        cli_lines.append("                                   Monthly  Est Interest Saved  Est Months Saved")
        for sub in discretionary_subs:
            vendor = str(sub["vendor_name"])[:32].ljust(32)
            monthly = fmt_dollars(cents_to_dollars(int(sub["monthly_cents"])))
            interest_saved = (
                "n/a"
                if sub["est_interest_saved_cents"] is None
                else fmt_dollars(cents_to_dollars(int(sub["est_interest_saved_cents"])))
            )
            months_saved = "n/a" if sub["est_months_saved"] is None else f"{float(sub['est_months_saved']):.1f}"
            cli_lines.append(
                f"  {vendor} {monthly:>8s}/mo {interest_saved:>18s} {months_saved:>17s}"
            )
    else:
        cli_lines.append("  None")

    cli_lines.extend(["", "SCENARIOS"])
    for scenario in scenarios:
        savings_text = fmt_dollars(cents_to_dollars(int(scenario["monthly_savings_cents"])))
        subs_affected = list(scenario["subs_affected"])
        if scenario["name"] == "Cut all discretionary":
            cli_lines.append(
                f"  {scenario['name']} ({len(subs_affected)} subs, {savings_text}/mo freed):"
            )
        elif scenario["name"] == "Cut top 3":
            joined = ", ".join(subs_affected)
            if joined:
                cli_lines.append(f"  {scenario['name']} ({savings_text}/mo freed: {joined}):")
            else:
                cli_lines.append(f"  {scenario['name']} ({savings_text}/mo freed):")
        else:
            cli_lines.append(
                f"  {scenario['name']} ({len(subs_affected)} subs, {savings_text}/mo freed):"
            )

        if scenario["months_to_payoff"] is None:
            payoff_text = f">{MAX_SIM_MONTHS} months"
        else:
            payoff_text = f"{scenario['months_to_payoff']} months"
        if scenario["interest_saved_cents"] is None:
            cli_lines.append(f"    Payoff: {payoff_text}")
        else:
            cli_lines.append(
                f"    Payoff: {payoff_text} - saves {int(scenario['months_shaved'])} months and "
                f"{fmt_dollars(cents_to_dollars(int(scenario['interest_saved_cents'])))} in interest"
            )
        cli_lines.append("")

    data = {
        "subscriptions": subscriptions,
        "essential_count": len(essential_subs),
        "essential_monthly_cents": essential_monthly_cents,
        "discretionary_count": len(discretionary_subs),
        "discretionary_monthly_cents": discretionary_monthly_cents,
        "scenarios": scenarios,
        "baseline": baseline,
    }
    if unknown_apr_caveat:
        data["caveat"] = unknown_apr_caveat

    return {
        "data": data,
        "summary": {
            "total_subscriptions": len(subscriptions),
            "essential_count": len(essential_subs),
            "discretionary_count": len(discretionary_subs),
            "discretionary_monthly_cents": discretionary_monthly_cents,
        },
        "cli_report": "\n".join(cli_lines).rstrip(),
    }
