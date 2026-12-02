"""Monthly pipeline runner command."""

from __future__ import annotations

import logging
import time
from argparse import Namespace
from datetime import datetime
from typing import Any

from ..cost_tracking import prune_cost_ledger
from ..db import backup_database
from ..exceptions import ValidationError
from ..ledger_guard import count_key
from ..models import cents_to_dollars
from ..subscriptions import subscription_burn
from ..use_type_plan import use_type_applies_sql

logger = logging.getLogger(__name__)


def prune_analytics(*args, **kwargs):
    from ..analytics import prune_analytics as _prune_analytics

    return _prune_analytics(*args, **kwargs)


def prune_errors(*args, **kwargs):
    from ..error_capture import prune_errors as _prune_errors

    return _prune_errors(*args, **kwargs)


def prune_frontend_logs(*args, **kwargs):
    from ..frontend_logs import prune_frontend_logs as _prune_frontend_logs

    return _prune_frontend_logs(*args, **kwargs)


def prune_perf_samples(*args, **kwargs):
    from ..perf import prune_perf_samples as _prune_perf_samples

    return _prune_perf_samples(*args, **kwargs)


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("monthly", parents=[format_parent], help="Monthly data quality and learning cycle")
    monthly_sub = parser.add_subparsers(dest="monthly_action")
    p_run = monthly_sub.add_parser("run", parents=[format_parent], help="Run monthly pipeline")
    p_run.add_argument("--month", default=datetime.now().strftime("%Y-%m"))
    p_run.add_argument("--sync", action="store_true")
    p_run.add_argument("--ai", action="store_true")
    p_run.add_argument("--export-dir")
    p_run.add_argument("--commit", action="store_true", help="Write the pipeline's changes (default is preview)")
    p_run.add_argument("--reason", help="Reason recorded on each step's ledger batch (required with --commit)")
    p_run.add_argument("--skip", action="append", default=[], choices=["dedup", "categorize", "detect"])
    p_run.set_defaults(func=handle_run, command_name="monthly run")


def _step_entry(status: str = "skipped", result: Any = None, error: str | None = None) -> dict:
    return {"status": status, "result": result, "error": error}


def _run_step(name: str, steps: dict, fn, *args, **kwargs) -> Any:
    """Execute a pipeline step, recording success or error."""
    try:
        result = fn(*args, **kwargs)
        steps[name] = _step_entry("success", result)
        return result
    except Exception as exc:
        logger.warning("monthly run: step '%s' failed: %s", name, exc)
        steps[name] = _step_entry("error", error=str(exc))
        return None


def run_arguments(tool_args: dict[str, Any]) -> dict[str, Any]:
    """``handle_run``'s arguments from the ``monthly_run`` tool's arguments (MCP, the web sync route).

    The one place the tool shape (``dry_run``, default a preview) meets the handler's (``commit``).
    """
    return {
        "month": str(tool_args.get("month") or datetime.now().strftime("%Y-%m")),
        "sync": bool(tool_args.get("sync", False)),
        "ai": bool(tool_args.get("ai", False)),
        "commit": not bool(tool_args.get("dry_run", True)),
        "reason": tool_args.get("reason"),
        "skip": list(tool_args.get("skip") or []),
        "export_dir": None,
    }


def handle_run(args, conn, rules_path=None) -> dict[str, Any]:
    t0 = time.monotonic()
    steps: dict[str, dict] = {}
    skips = set(args.skip)
    commit = bool(args.commit)
    reason = getattr(args, "reason", None)
    if commit and not str(reason or "").strip():
        # Every step's ledger batch records this reason; without it no step can commit, so refuse
        # before the backup and the prunes rather than run a pipeline of failing steps.
        raise ValidationError(
            "reason is required to commit monthly run",
            next_steps=[f'finance_cli monthly run --month {args.month} --commit --reason "<why>"'],
        )
    # --- DB backup before first mutating step (commit only) ---
    if commit:
        try:
            backup_database(conn=conn)
        except Exception as exc:
            logger.warning("monthly run: backup failed: %s", exc)

    # --- Step 1: Plaid sync + balance refresh ---
    if args.sync and not commit:
        steps["sync"] = _step_entry(
            "skipped", error="dry-run preview skips provider sync"
        )
        steps["balance"] = _step_entry(
            "skipped", error="dry-run preview skips balance refresh"
        )
    elif args.sync:
        try:
            from ..plaid_client import config_status

            status = config_status()
            if not status.configured:
                steps["sync"] = _step_entry("skipped", error="Plaid not configured — run setup check")
                steps["balance"] = _step_entry("skipped", error="Plaid not configured")
            else:
                from .plaid_cmd import handle_balance_refresh, handle_sync

                _run_step(
                    "sync",
                    steps,
                    handle_sync,
                    Namespace(days=None, item=None, force=False),
                    conn,
                    rules_path=rules_path,
                )
                _run_step(
                    "balance",
                    steps,
                    handle_balance_refresh,
                    Namespace(item=None, force=False),
                    conn,
                )
        except Exception as exc:
            logger.warning("monthly run: Plaid import failed: %s", exc)
            steps.setdefault("sync", _step_entry("skipped", error=str(exc)))
            steps.setdefault("balance", _step_entry("skipped", error=str(exc)))
    else:
        steps["sync"] = _step_entry("skipped")
        steps["balance"] = _step_entry("skipped")

    # --- Step 2: Cross-format dedup ---
    if "dedup" not in skips:
        from .dedup_cmd import handle_cross_format

        _run_step(
            "dedup",
            steps,
            handle_cross_format,
            Namespace(
                account_id=None,
                date_from=None,
                date_to=None,
                commit=commit,
                include_key_only=False,
                reason=reason,
            ),
            conn,
        )
    else:
        steps["dedup"] = _step_entry("skipped")

    # --- Step 3: Auto-categorize ---
    if "categorize" not in skips:
        from .cat import handle_auto_categorize

        _run_step(
            "categorize",
            steps,
            handle_auto_categorize,
            Namespace(commit=commit, reason=reason, expect_plan=None, ai=args.ai, provider=None, batch_size=None),
            conn,
            rules_path=rules_path,
        )
    else:
        steps["categorize"] = _step_entry("skipped")

    # --- Step 4: Subscription detection ---
    if "detect" not in skips:
        from .subs import handle_detect

        _run_step("detect", steps, handle_detect, Namespace(commit=commit, reason=reason, expect_plan=None), conn)
    else:
        steps["detect"] = _step_entry("skipped")

    # --- Subscription burn summary (after detect) ---
    active_count = 0
    burn_cents = 0
    try:
        burn_result = subscription_burn(conn)
        active_count = burn_result["active_subscriptions"]
        burn_cents = burn_result["monthly_burn_cents"]
    except Exception:
        pass

    # --- Step 5: Wave export ---
    if args.export_dir and not commit:
        steps["export"] = _step_entry("skipped", error="dry-run preview skips export")
    elif args.export_dir:
        from .export import handle_wave

        _run_step(
            "export",
            steps,
            handle_wave,
            Namespace(month=args.month, output=args.export_dir),
            conn,
        )
    else:
        steps["export"] = _step_entry("skipped")

    # --- Step 6: Health checks ---
    health = {
        "unreviewed_count": 0,
        "uncategorized_count": 0,
        "null_use_type_count": 0,
        "budget_over_count": 0,
        "budget_alert_count": 0,
        "budget_warn_count": 0,
    }
    try:
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM transactions WHERE is_active = 1 AND is_reviewed = 0"
        ).fetchone()
        health["unreviewed_count"] = int(row["cnt"]) if row else 0
    except Exception:
        pass
    try:
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM transactions WHERE is_active = 1 AND category_id IS NULL"
        ).fetchone()
        health["uncategorized_count"] = int(row["cnt"]) if row else 0
    except Exception:
        pass
    try:
        # Rows a use type applies to that have none (`use_type_plan.use_type_applies_sql`), as ledger health counts
        # them: card payments and linked transfer legs are neither business nor personal.
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM transactions t WHERE t.is_active = 1 AND t.use_type IS NULL"
            f" AND {use_type_applies_sql(conn)}"
        ).fetchone()
        health["null_use_type_count"] = int(row["cnt"]) if row else 0
    except Exception:
        pass
    try:
        from ..budget_engine import budget_alerts

        alert_result = budget_alerts(conn, month=args.month)
        health["budget_over_count"] = int(alert_result.get("over_count", 0))
        # Null when the data does not reach today: no pace, so nothing is counted at risk or on track.
        health["budget_alert_count"] = alert_result["alert_count"]
        health["budget_warn_count"] = alert_result["warn_count"]
    except Exception:
        pass

    if commit:
        prune_analytics(conn)
        prune_perf_samples(conn)
        prune_frontend_logs(conn)
        prune_errors(conn)
        prune_cost_ledger(conn)

    elapsed_ms = int((time.monotonic() - t0) * 1000)

    # --- Build summary counts ---
    steps_run = 0
    steps_succeeded = 0
    steps_failed = 0
    steps_skipped = 0
    for entry in steps.values():
        st = entry["status"]
        if st == "success":
            steps_run += 1
            steps_succeeded += 1
        elif st == "error":
            steps_run += 1
            steps_failed += 1
        else:
            steps_skipped += 1

    # --- Build CLI report ---
    cli_report = _build_cli_report(
        month=args.month,
        dry_run=not commit,
        elapsed_ms=elapsed_ms,
        steps=steps,
        health=health,
        active_count=active_count,
        burn_cents=burn_cents,
        export_dir=args.export_dir,
    )

    return {
        "data": {
            "month": args.month,
            "dry_run": not commit,
            "elapsed_ms": elapsed_ms,
            "steps": steps,
            "health": health,
        },
        "summary": {
            "steps_run": steps_run,
            "steps_succeeded": steps_succeeded,
            "steps_failed": steps_failed,
            "steps_skipped": steps_skipped,
        },
        "cli_report": cli_report,
    }


_STATUS_ICON = {"success": "\u2713", "error": "\u2717", "skipped": "\u2014"}


def _step_line(label: str, detail: str, status: str) -> str:
    icon = _STATUS_ICON.get(status, "?")
    return f"  {label:<14s} {detail:<50s} {icon}"


def _build_cli_report(
    *,
    month: str,
    dry_run: bool,
    elapsed_ms: int,
    steps: dict,
    health: dict,
    active_count: int,
    burn_cents: int,
    export_dir: str | None,
) -> str:
    elapsed_s = elapsed_ms / 1000
    title = (
        f"[PREVIEW] Monthly Run: {month} (nothing written; --commit --reason to apply)"
        if dry_run
        else f"Monthly Run: {month}"
    )
    lines = [f"{title} \u2014 completed in {elapsed_s:.1f}s", ""]

    # Sync
    sync_entry = steps.get("sync", {})
    if sync_entry.get("status") == "success":
        r = sync_entry.get("result", {}) or {}
        d = r.get("data", {}) if isinstance(r, dict) else {}
        detail = (
            f"{d.get('items_synced', 0)} items synced, "
            f"{d.get('added', 0)} added, "
            f"{d.get('modified', 0)} modified"
        )
    elif sync_entry.get("status") == "error":
        detail = sync_entry.get("error", "unknown error")
    else:
        detail = "skipped"
    lines.append(_step_line("Sync:", detail, sync_entry.get("status", "skipped")))

    # Dedup
    dedup_entry = steps.get("dedup", {})
    if dedup_entry.get("status") == "success":
        r = dedup_entry.get("result", {}) or {}
        d = r.get("data", {}) if isinstance(r, dict) else {}
        removed = d.get(count_key("removed", saved=not dry_run), 0)
        detail = (
            f"{removed} duplicates would be removed"
            if dry_run
            else f"{removed} duplicates removed"
        )
    elif dedup_entry.get("status") == "error":
        detail = dedup_entry.get("error", "unknown error")
    else:
        detail = "skipped"
    lines.append(_step_line("Dedup:", detail, dedup_entry.get("status", "skipped")))

    # Categorize
    cat_entry = steps.get("categorize", {})
    if cat_entry.get("status") == "success":
        r = cat_entry.get("result", {}) or {}
        d = r.get("data", {}) if isinstance(r, dict) else {}
        updated = d.get(count_key("updated", saved=not dry_run), 0)
        by_source = d.get("by_source", {}) if isinstance(d, dict) else {}
        parts = []
        for src, cnt in by_source.items():
            parts.append(f"{cnt} {src}")
        source_detail = f" ({', '.join(parts)})" if parts else ""
        detail = (
            f"{updated} would be categorized{source_detail}"
            if dry_run
            else f"{updated} categorized{source_detail}"
        )
    elif cat_entry.get("status") == "error":
        detail = cat_entry.get("error", "unknown error")
    else:
        detail = "skipped"
    lines.append(_step_line("Categorize:", detail, cat_entry.get("status", "skipped")))

    # Detect
    detect_entry = steps.get("detect", {})
    if detect_entry.get("status") == "success":
        if dry_run:
            r = detect_entry.get("result", {}) or {}
            d = r.get("data", {}) if isinstance(r, dict) else {}
            detail = (
                f"{d.get('active_after', 0)} active at ${cents_to_dollars(int(d.get('monthly_burn_after_cents', 0))):,.0f}/mo "
                f"after commit ({d.get('would_insert', 0)} new, {d.get('would_deactivate', 0)} to deactivate, "
                f"{d.get('would_change', 0)} rows)"
            )
        else:
            burn_dollars = cents_to_dollars(burn_cents)
            detail = f"{active_count} active subscriptions at ${burn_dollars:,.0f}/mo"
    elif detect_entry.get("status") == "error":
        detail = detect_entry.get("error", "unknown error")
    else:
        detail = "skipped"
    lines.append(_step_line("Detect:", detail, detect_entry.get("status", "skipped")))

    # Export
    export_entry = steps.get("export", {})
    if export_entry.get("status") == "success":
        r = export_entry.get("result", {}) or {}
        d = r.get("data", {}) if isinstance(r, dict) else {}
        files = d.get("files", [])
        detail = f"{len(files)} Wave CSVs written to {export_dir}"
    elif export_entry.get("status") == "error":
        detail = export_entry.get("error", "unknown error")
    else:
        detail = "skipped"
    lines.append(_step_line("Export:", detail, export_entry.get("status", "skipped")))

    # Health checks
    lines.append("")
    lines.append(f"  Unreviewed:    {health.get('unreviewed_count', 0)} transactions need review")
    lines.append(f"  Uncategorized: {health.get('uncategorized_count', 0)} transactions need categorization")
    lines.append(f"  Unclassified:  {health.get('null_use_type_count', 0)} transactions have NULL use_type")
    over_count = int(health.get("budget_over_count", 0))
    alert_count = health.get("budget_alert_count", 0)
    warn_count = health.get("budget_warn_count", 0)
    if alert_count is None or warn_count is None:
        lines.append(f"  \u2713 Budget check: {over_count} over budget; no pace call - the data does not reach today")
    elif over_count == 0 and alert_count == 0 and warn_count == 0:
        lines.append("  \u2713 Budget check: all on track")
    else:
        lines.append(
            f"  \u2713 Budget check: {over_count} over budget, {alert_count} at risk, {warn_count} warnings"
        )
    return "\n".join(lines)
