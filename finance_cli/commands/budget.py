"""Budget commands."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

from finance_cli.exceptions import NotFoundError, ValidationError

from ..analytics import log_event
from ..db import _connected_main_db_path
from ..budget_engine import (
    _today_month,
    budget_alerts,
    budget_on,
    delete_budget,
    find_budget,
    list_budgets,
    monthly_budget_forecast,
    monthly_budget_status,
    reallocate_budget,
    set_budget,
    suggest_budget_cuts,
    update_budget,
)
from ..models import cents_to_dollars
from .common import (
    fmt_dollars,
    get_category_id_by_name,
    local_today,
    month_covered,
    month_note,
    month_on_track,
    month_pace_ready,
    month_through_label,
    transaction_date_span,
)


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("budget", parents=[format_parent], help="Budget commands")
    budget_sub = parser.add_subparsers(dest="budget_command", required=True)

    p_set = budget_sub.add_parser("set", parents=[format_parent], help="Set budget")
    p_set.add_argument("--category", required=True)
    p_set.add_argument("--amount", required=True)
    p_set.add_argument("--period", required=True, choices=["monthly", "weekly", "yearly"])
    p_set.add_argument("--view", choices=["personal", "business", "all"], default="personal")
    p_set.set_defaults(func=handle_set, command_name="budget.set")

    p_update = budget_sub.add_parser("update", parents=[format_parent], help="Update budget amount")
    p_update.add_argument("--id")
    p_update.add_argument("--category")
    p_update.add_argument("--amount", required=True)
    p_update.add_argument("--period", choices=["monthly", "weekly", "yearly"], default="monthly")
    p_update.add_argument("--view", choices=["personal", "business", "all"], default="personal")
    p_update.set_defaults(func=handle_update, command_name="budget.update")

    p_reallocate = budget_sub.add_parser("reallocate", parents=[format_parent], help="Move budget room between categories")
    p_reallocate.add_argument("--from-category", required=True)
    p_reallocate.add_argument("--to-category", required=True)
    p_reallocate.add_argument("--amount", required=True)
    p_reallocate.add_argument("--period", choices=["monthly", "weekly", "yearly"], default="monthly")
    p_reallocate.add_argument("--view", choices=["personal", "business", "all"], default="personal")
    p_reallocate.set_defaults(func=handle_reallocate, command_name="budget.reallocate")

    p_delete = budget_sub.add_parser("delete", parents=[format_parent], help="Delete budget")
    p_delete.add_argument("--id")
    p_delete.add_argument("--category")
    p_delete.add_argument("--period", choices=["monthly", "weekly", "yearly"], default="monthly")
    p_delete.add_argument("--view", choices=["personal", "business", "all"], default="personal")
    p_delete.set_defaults(func=handle_delete, command_name="budget.delete")

    p_list = budget_sub.add_parser("list", parents=[format_parent], help="List budgets")
    p_list.add_argument("--view", choices=["personal", "business", "all"], default="all")
    p_list.set_defaults(func=handle_list, command_name="budget.list")

    p_status = budget_sub.add_parser("status", parents=[format_parent], help="Budget status")
    p_status.add_argument("--month")
    p_status.add_argument("--view", choices=["personal", "business", "all"], default="all")
    p_status.set_defaults(func=handle_status, command_name="budget.status")

    p_forecast = budget_sub.add_parser("forecast", parents=[format_parent], help="Budget forecast")
    p_forecast.add_argument("--month")
    p_forecast.add_argument("--view", choices=["personal", "business", "all"], default="all")
    p_forecast.set_defaults(func=handle_forecast, command_name="budget.forecast")

    p_alerts = budget_sub.add_parser("alerts", parents=[format_parent], help="Budget run-rate alerts")
    p_alerts.add_argument("--month")
    p_alerts.add_argument("--view", choices=["personal", "business", "all"], default="all")
    p_alerts.set_defaults(func=handle_alerts, command_name="budget.alerts")

    p_suggest = budget_sub.add_parser("suggest", parents=[format_parent], help="Suggest budget cuts")
    p_suggest.add_argument("--goal", required=True, choices=["savings"])
    p_suggest.add_argument("--target", required=True)
    p_suggest.add_argument("--view", choices=["personal", "business", "all"], default="all")
    p_suggest.set_defaults(func=handle_suggest, command_name="budget.suggest")


def handle_set(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    if float(args.amount) < 0:
        raise ValidationError("Budget amount cannot be negative")
    category_id = get_category_id_by_name(conn, args.category)
    if not category_id:
        raise NotFoundError(f"Category '{args.category}' not found")

    view = getattr(args, "view", "personal")
    if view == "all":
        raise ValidationError(_view_required_message("budget set", args))
    use_type = "Business" if view == "business" else "Personal"
    existing = find_budget(conn, category_id=category_id, period=args.period, use_type=use_type)
    # The budget applies from this month on; the months before keep the budget they had (``set_budget``).
    start = local_today().replace(day=1)
    before = start - timedelta(days=1)
    earlier = budget_on(conn, category_id, args.period, use_type, before.isoformat())

    budget_id = set_budget(
        conn,
        category_id=category_id,
        amount_dollars=args.amount,
        period=args.period,
        use_type=use_type,
        effective_from=start.isoformat(),
        dry_run=dry_run,
    )
    created = existing is None
    action = "created" if created else "updated"
    per = {"monthly": "a month", "weekly": "a week", "yearly": "a year"}.get(args.period, args.period)
    starts = start.strftime("%B %Y")
    earlier_months = (
        f"Keep {fmt_dollars(cents_to_dollars(int(earlier['amount_cents'])))} {per}, through {before:%B %Y}"
        if earlier
        else f"No budget before {starts}"
    )
    if not dry_run:
        log_event(_connected_main_db_path(conn), "feature.budget_set")
    return {
        "data": {
            "budget_id": budget_id,
            "category": args.category,
            "period": args.period,
            "amount": float(args.amount),
            "use_type": use_type,
            "action": action,
            "created": created,
            "effective_from": start.isoformat(),
            "starts": starts,
            "earlier_months": earlier_months,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_budgets": 1},
        "cli_report": (
            f"[DRY RUN] Would {action} {args.period} budget for {args.category} [{use_type}] from {starts}; "
            f"earlier months: {earlier_months}"
            if dry_run
            else f"{action.title()} {args.period} budget for {args.category} [{use_type}] from {starts}; "
            f"earlier months: {earlier_months}"
        ),
    }


def _cli_surface(args) -> bool:
    """``args.surface`` ("cli" default, "mcp" from tools): CLI messages name CLI flags."""
    return str(getattr(args, "surface", "cli") or "cli") == "cli"


def _view_required_message(command: str, args) -> str:
    if _cli_surface(args):
        return f"{command} requires --view personal or --view business"
    return f"{command} needs view 'personal' or 'business', not 'all'"


def _resolve_active_budget_by_category(
    args,
    conn: sqlite3.Connection,
    *,
    action: str,
) -> tuple[str, str, str, str]:
    category_name = getattr(args, "category", None)
    if not category_name:
        raise ValidationError(
            f"budget {action} requires --id or --category"
            if _cli_surface(args)
            else f"budget {action} needs a budget id or a category"
        )

    view = getattr(args, "view", "personal")
    if view == "all":
        raise ValidationError(_view_required_message(f"budget {action}", args))
    use_type = "Business" if view == "business" else "Personal"

    period = getattr(args, "period", "monthly")
    category_id = get_category_id_by_name(conn, category_name)
    if not category_id:
        raise NotFoundError(f"Category '{category_name}' not found")

    budget_row = find_budget(conn, category_id=category_id, period=period, use_type=use_type)
    if not budget_row:
        raise NotFoundError(f"no budget found for {category_name} ({use_type}, {period})")

    return str(budget_row["id"]), category_name, period, use_type


def handle_update(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    if float(args.amount) < 0:
        raise ValidationError("Budget amount cannot be negative")
    if getattr(args, "id", None):
        budget_id = update_budget(conn, budget_id=args.id, amount_dollars=args.amount, dry_run=dry_run)
        return {
            "data": {
                "budget_id": budget_id,
                "amount": float(args.amount),
                **({"dry_run": True} if dry_run else {}),
            },
            "summary": {"total_budgets": 1},
            "cli_report": (
                f"[DRY RUN] Would update budget {budget_id}"
                if dry_run
                else f"Updated budget {budget_id}"
            ),
        }

    budget_id, category_name, period, use_type = _resolve_active_budget_by_category(
        args,
        conn,
        action="update",
    )
    update_budget(conn, budget_id=budget_id, amount_dollars=args.amount, dry_run=dry_run)
    return {
        "data": {
            "budget_id": budget_id,
            "category": category_name,
            "period": period,
            "amount": float(args.amount),
            "use_type": use_type,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_budgets": 1},
        "cli_report": (
            f"[DRY RUN] Would update {period} budget for {category_name} [{use_type}]"
            if dry_run
            else f"Updated {period} budget for {category_name} [{use_type}]"
        ),
    }


def handle_reallocate(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    if float(args.amount) <= 0:
        raise ValidationError("Reallocation amount must be positive")

    period = getattr(args, "period", "monthly")
    from_budget_id, from_category, _from_period, use_type = _resolve_active_budget_by_category(
        SimpleNamespace(category=args.from_category, period=period, view=args.view),
        conn,
        action="reallocate",
    )
    to_budget_id, to_category, _to_period, to_use_type = _resolve_active_budget_by_category(
        SimpleNamespace(category=args.to_category, period=period, view=args.view),
        conn,
        action="reallocate",
    )
    if use_type != to_use_type:
        raise ValidationError("Budget reallocation requires source and target budgets in the same view")

    result = reallocate_budget(
        conn,
        from_budget_id=from_budget_id,
        to_budget_id=to_budget_id,
        amount_dollars=args.amount,
        dry_run=dry_run,
    )
    return {
        "data": {
            **result,
            "from_category": from_category,
            "to_category": to_category,
            "period": period,
            "amount": cents_to_dollars(int(result["transfer_cents"])),
            "use_type": use_type,
            "from_amount": cents_to_dollars(int(result["from_after_cents"])),
            "to_amount": cents_to_dollars(int(result["to_after_cents"])),
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_budgets": 2},
        "cli_report": (
            f"[DRY RUN] Would move {fmt_dollars(cents_to_dollars(int(result['transfer_cents'])))} "
            f"from {from_category} to {to_category} [{use_type}]"
            if dry_run
            else f"Moved {fmt_dollars(cents_to_dollars(int(result['transfer_cents'])))} "
            f"from {from_category} to {to_category} [{use_type}]"
        ),
    }


def handle_delete(args, conn: sqlite3.Connection) -> dict[str, Any]:
    dry_run = bool(getattr(args, "dry_run", False))
    if getattr(args, "id", None):
        budget_id = delete_budget(conn, budget_id=args.id, dry_run=dry_run)
        return {
            "data": {
                "budget_id": budget_id,
                "deleted": True,
                **({"dry_run": True} if dry_run else {}),
            },
            "summary": {"total_budgets": 1},
            "cli_report": (
                f"[DRY RUN] Would delete budget {budget_id}"
                if dry_run
                else f"Deleted budget {budget_id}"
            ),
        }

    budget_id, category_name, period, use_type = _resolve_active_budget_by_category(
        args,
        conn,
        action="delete",
    )
    delete_budget(conn, budget_id=budget_id, dry_run=dry_run)
    return {
        "data": {
            "budget_id": budget_id,
            "category": category_name,
            "period": period,
            "use_type": use_type,
            "deleted": True,
            **({"dry_run": True} if dry_run else {}),
        },
        "summary": {"total_budgets": 1},
        "cli_report": (
            f"[DRY RUN] Would delete {period} budget for {category_name} [{use_type}]"
            if dry_run
            else f"Deleted {period} budget for {category_name} [{use_type}]"
        ),
    }


def handle_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    budgets = list_budgets(conn, view=getattr(args, "view", "all"))
    out = []
    for row in budgets:
        item = dict(row)
        item["amount"] = cents_to_dollars(int(row["amount_cents"]))
        item["use_type"] = row["use_type"]
        out.append(item)

    cli_report = (
        "\n".join(
            f"{b['category_name']} [{b['use_type']}] {b['period']} {b['amount']:.2f}"
            for b in out
        )
        if out
        else "No budgets"
    )
    return {
        "data": {"budgets": out},
        "summary": {"total_budgets": len(out)},
        "cli_report": cli_report,
    }


def handle_status(args, conn: sqlite3.Connection) -> dict[str, Any]:
    month = args.month or _today_month()
    rows = monthly_budget_status(conn, month=month, view=getattr(args, "view", "all"))
    span = transaction_date_span(conn)
    today = local_today()
    # A month the ledger does not reach has no spending figure (unknown, not $0); a month the
    # data stops partway through shows what it holds, labelled "through <date>"
    # (``common.month_note`` says which, for the reader and the chat model alike).
    covered = month_covered(span, month)
    pace_ready = month_pace_ready(span, month, today)
    # A percent of the budget used is read as a pace ("70% by mid-month"): the chat tool (``surface``
    # "mcp") carries it only when a pace may be stated. The CLI and the Budget page's gauges show it as is.
    with_utilization = pace_ready or _cli_surface(args)
    data_rows = []
    for row in rows:
        data_rows.append(
            {
                "category_id": row.category_id,
                "category_name": row.category_name,
                "group_name": row.group_name,
                "use_type": row.use_type,
                "budget_cents": row.budget_cents,
                "actual_cents": row.actual_cents if covered else None,
                "remaining_cents": row.remaining_cents if covered else None,
                "budget": cents_to_dollars(row.budget_cents),
                "actual": cents_to_dollars(row.actual_cents) if covered else None,
                "remaining": cents_to_dollars(row.remaining_cents) if covered else None,
                **({"utilization": row.utilization if covered else None} if with_utilization else {}),
            }
        )

    groups: dict[str, dict[str, int]] = {}
    group_children: dict[str, list[dict[str, Any]]] = {}
    for row in data_rows:
        group_name = str(row["group_name"])
        groups.setdefault(group_name, {"budget_cents": 0, "actual_cents": 0})
        groups[group_name]["budget_cents"] += int(row["budget_cents"])
        groups[group_name]["actual_cents"] += int(row["actual_cents"] or 0)
        group_children.setdefault(group_name, []).append(row)

    def _spent_and_left(budget_cents: int, actual_cents: int) -> str:
        if not covered:
            return f"spent=no data budget={cents_to_dollars(budget_cents):.2f} remaining=—"
        return (
            f"spent={cents_to_dollars(abs(actual_cents)):.2f} budget={cents_to_dollars(budget_cents):.2f} "
            f"remaining={cents_to_dollars(budget_cents - abs(actual_cents)):.2f}"
        )

    sorted_groups = sorted(
        groups.items(),
        key=lambda item: (-abs(item[1]["actual_cents"]), item[0]),
    )
    cli_lines: list[str] = []
    for group_name, totals in sorted_groups:
        children = group_children[group_name]
        if len(children) == 1 and children[0]["category_name"] == group_name:
            child = children[0]
            cli_lines.append(
                f"{child['category_name']} [{child['use_type']}]: "
                f"{_spent_and_left(int(child['budget_cents']), int(child['actual_cents'] or 0))}"
            )
            continue
        cli_lines.append(f"{group_name}: {_spent_and_left(int(totals['budget_cents']), int(totals['actual_cents']))}")
        for child in sorted(
            children,
            key=lambda r: (-abs(int(r["actual_cents"] or 0)), str(r["category_name"]), str(r["use_type"])),
        ):
            cli_lines.append(
                f"  {child['category_name']} [{child['use_type']}]: "
                f"{_spent_and_left(int(child['budget_cents']), int(child['actual_cents'] or 0))}"
            )

    note = month_note(span, month, today)
    if note and cli_lines:
        cli_lines.insert(0, note)
    cli_report = "\n".join(cli_lines) if cli_lines else "No active monthly budgets"

    return {
        "data": {
            # The answer to "am I on track?", read before any row (``common.month_on_track``).
            "on_track": month_on_track(
                span, month, today, [(row.category_name, abs(row.actual_cents), row.budget_cents) for row in rows]
            ),
            "month": month,
            "latest_transaction_date": span[1],
            "current_period_covered": covered,
            "partial_month_label": month_through_label(span, month, today),
            "pace_ready": pace_ready,
            "month_note": note,
            "status": data_rows,
        },
        "summary": {"total_budgets": len(data_rows)},
        "cli_report": cli_report,
    }


def handle_forecast(args, conn: sqlite3.Connection) -> dict[str, Any]:
    month = args.month or _today_month()
    rows = monthly_budget_forecast(conn, month=month, view=getattr(args, "view", "all"))
    span = transaction_date_span(conn)
    today = local_today()
    covered = month_covered(span, month)
    out = []
    for row in rows:
        item = dict(row)
        if not covered:
            item["actual_cents"] = None
        item["budget"] = cents_to_dollars(item["budget_cents"])
        item["actual"] = None if item["actual_cents"] is None else cents_to_dollars(item["actual_cents"])
        # The engine leaves the forecast null when ``month_pace_ready`` is false.
        item["forecast"] = None if item["forecast_cents"] is None else cents_to_dollars(item["forecast_cents"])
        item["forecast_over_budget"] = (
            None if item["forecast_over_budget_cents"] is None else cents_to_dollars(item["forecast_over_budget_cents"])
        )
        out.append(item)

    def _money(cents: int | None) -> str:
        return "—" if cents is None else f"{cents_to_dollars(cents):.2f}"

    def _figure(forecast_cents: int | None, spent_cents: int | None) -> str:
        # Without a forecast the line states what was spent so far; the month note says why.
        return f"spent={_money(spent_cents)}" if forecast_cents is None else f"forecast={_money(forecast_cents)}"

    groups: dict[str, dict[str, Any]] = {}
    group_children: dict[str, list[dict[str, Any]]] = {}
    for row in out:
        group_name = str(row["group_name"])
        groups.setdefault(group_name, {"budget_cents": 0, "forecast_cents": 0, "spent_cents": 0})
        groups[group_name]["budget_cents"] += int(row["budget_cents"])
        for key, value in (("forecast_cents", row["forecast_cents"]), ("spent_cents", row["actual_cents"])):
            if value is None:
                groups[group_name][key] = None
            elif groups[group_name][key] is not None:
                groups[group_name][key] += abs(int(value))
        group_children.setdefault(group_name, []).append(row)

    sorted_groups = sorted(
        groups.items(),
        key=lambda item: (-abs(item[1]["forecast_cents"] or item[1]["spent_cents"] or 0), item[0]),
    )
    cli_lines: list[str] = []
    for group_name, totals in sorted_groups:
        budget_cents = int(totals["budget_cents"])
        cli_lines.append(
            f"{group_name}: {_figure(totals['forecast_cents'], totals['spent_cents'])} "
            f"budget={cents_to_dollars(budget_cents):.2f}"
        )
        children = group_children[group_name]
        if len(children) == 1 and children[0]["category_name"] == group_name:
            continue
        for child in sorted(
            children, key=lambda r: (-abs(r["forecast_cents"] or r["actual_cents"] or 0), str(r["category_name"]))
        ):
            cli_lines.append(
                f"  {child['category_name']}: "
                f"{_figure(child['forecast_cents'], None if child['actual_cents'] is None else abs(child['actual_cents']))} "
                f"budget={child['budget']:.2f}"
            )

    note = month_note(span, month, today)
    if note and cli_lines:
        cli_lines.insert(0, note)
    cli_report = "\n".join(cli_lines) if cli_lines else "No active monthly budgets"

    return {
        "data": {
            "on_track": month_on_track(
                span, month, today, [(row["category_name"], abs(row["actual_cents"]), row["budget_cents"]) for row in rows]
            ),
            "month": month,
            "current_period_covered": covered,
            "partial_month_label": month_through_label(span, month, today),
            "pace_ready": month_pace_ready(span, month, today),
            "month_note": note,
            "forecast": out,
        },
        "summary": {"total_budgets": len(out)},
        "cli_report": cli_report,
    }


def handle_alerts(args, conn: sqlite3.Connection) -> dict[str, Any]:
    result = budget_alerts(conn, month=args.month, view=getattr(args, "view", "all"))
    span = transaction_date_span(conn)
    today = local_today()
    partial_month_label = month_through_label(span, result["month"], today)
    note = month_note(span, result["month"], today)

    def _dollars(cents: int | None) -> float | None:
        return None if cents is None else cents_to_dollars(int(cents))

    out_alerts: list[dict[str, Any]] = []
    for row in result["alerts"]:
        out_alerts.append(
            {
                **row,
                "budget": cents_to_dollars(int(row["budget_cents"])),
                "actual": cents_to_dollars(abs(int(row["actual_cents"]))),
                "forecast": _dollars(row["forecast_cents"]),
                "daily_run_rate": _dollars(row["daily_run_rate_cents"]),
                "remaining_daily_budget": _dollars(row["remaining_daily_budget_cents"]),
            }
        )

    try:
        month_label = datetime.strptime(result["month"], "%Y-%m").strftime("%B %Y")
    except ValueError:
        month_label = str(result["month"])

    # Day counts describe a pace; without one (``pace_ready`` false) the heading names only what the data covers.
    if result["pace_ready"]:
        span_text = (
            f" (day {result['days_elapsed']} of {result['days_in_month']}, "
            f"{result['days_remaining']} day{'' if result['days_remaining'] == 1 else 's'} remaining)"
        )
    else:
        span_text = f" ({partial_month_label})" if partial_month_label else ""
    lines: list[str] = [f"Budget Alerts - {month_label}{span_text}"]
    if note:
        lines.append(note)

    over_rows = [row for row in out_alerts if row.get("severity") == "over"]
    alert_rows = [row for row in out_alerts if row.get("severity") == "alert"]
    warn_rows = [row for row in out_alerts if row.get("severity") == "warn"]

    if over_rows:
        lines.append("")
        lines.append("OVER BUDGET:")
        for row in over_rows:
            spent_cents = abs(int(row["actual_cents"]))
            budget_cents = int(row["budget_cents"])
            over_cents = max(spent_cents - budget_cents, 0)
            lines.append(
                f"  {row['category_name']} [{row['use_type']}]: "
                f"{fmt_dollars(cents_to_dollars(spent_cents))} spent / "
                f"{fmt_dollars(cents_to_dollars(budget_cents))} budget "
                f"({row['utilization'] * 100:.0f}%) - "
                f"{fmt_dollars(cents_to_dollars(over_cents))} over"
            )

    if alert_rows:
        lines.append("")
        lines.append("AT RISK (projected to exceed):")
        for row in alert_rows:
            spent_cents = abs(int(row["actual_cents"]))
            budget_cents = int(row["budget_cents"])
            forecast_cents = int(row["forecast_cents"])
            over_cents = max(forecast_cents - budget_cents, 0)
            lines.append(
                f"  {row['category_name']} [{row['use_type']}]: "
                f"{fmt_dollars(cents_to_dollars(spent_cents))} spent / "
                f"{fmt_dollars(cents_to_dollars(budget_cents))} budget - "
                f"on pace for {fmt_dollars(cents_to_dollars(forecast_cents))} "
                f"({fmt_dollars(cents_to_dollars(over_cents))} over)"
            )

    if warn_rows:
        lines.append("")
        lines.append("WARNING (>80% projected):")
        for row in warn_rows:
            spent_cents = abs(int(row["actual_cents"]))
            budget_cents = int(row["budget_cents"])
            forecast_cents = int(row["forecast_cents"])
            lines.append(
                f"  {row['category_name']} [{row['use_type']}]: "
                f"{fmt_dollars(cents_to_dollars(spent_cents))} spent / "
                f"{fmt_dollars(cents_to_dollars(budget_cents))} budget - "
                f"on pace for {fmt_dollars(cents_to_dollars(forecast_cents))} "
                f"({forecast_cents / budget_cents * 100:.0f}% of budget)"
            )

    # No pace without data that reaches today or the month's end: nothing is called on track.
    if result["pace_ready"] and not out_alerts and int(result["ok_count"]) == 0:
        lines.append("")
        lines.append("No active monthly budgets to evaluate")
    elif result["pace_ready"]:
        lines.append("")
        lines.append(f"{result['ok_count']} {'category' if result['ok_count'] == 1 else 'categories'} on track")

    return {
        "data": {
            "on_track": month_on_track(
                span,
                result["month"],
                today,
                [
                    (row.category_name, abs(row.actual_cents), row.budget_cents)
                    for row in monthly_budget_status(conn, month=result["month"], view=getattr(args, "view", "all"))
                ],
            ),
            "month": result["month"],
            "latest_transaction_date": span[1],
            "current_period_covered": month_covered(span, result["month"]),
            "partial_month_label": partial_month_label,
            "pace_ready": result["pace_ready"],
            "month_note": note,
            # The day counts describe a pace: the chat tool (``surface`` "mcp") carries them only with one.
            # The CLI and the Budget page show them as is.
            **(
                {
                    "days_elapsed": result["days_elapsed"],
                    "days_remaining": result["days_remaining"],
                    "days_in_month": result["days_in_month"],
                }
                if result["pace_ready"] or _cli_surface(args)
                else {}
            ),
            "alerts": out_alerts,
            "ok_count": result["ok_count"],
            "over_count": result["over_count"],
            "alert_count": result["alert_count"],
            "warn_count": result["warn_count"],
        },
        "summary": {
            "total_alerts": len(out_alerts),
            "over_count": result["over_count"],
            "alert_count": result["alert_count"],
            "warn_count": result["warn_count"],
            "ok_count": result["ok_count"],
        },
        "cli_report": "\n".join(lines),
    }


def handle_suggest(args, conn: sqlite3.Connection) -> dict[str, Any]:
    suggestion = suggest_budget_cuts(conn, target_dollars=args.target, view=getattr(args, "view", "all"))
    out = {
        "goal": args.goal,
        "target_cents": suggestion["target_cents"],
        "target": cents_to_dollars(suggestion["target_cents"]),
        "month": suggestion["month"],
        "suggestions": [
            {
                **item,
                "current_spend": cents_to_dollars(item["current_spend_cents"]),
                "suggested_cut": cents_to_dollars(item["suggested_cut_cents"]),
            }
            for item in suggestion["suggestions"]
        ],
    }

    cli_report = "\n".join(
        f"{s['category_name']}: cut {s['suggested_cut']:.2f}"
        for s in out["suggestions"]
    ) if out["suggestions"] else "No spending data available"

    return {
        "data": out,
        "summary": {"total_suggestions": len(out["suggestions"])},
        "cli_report": cli_report,
    }
