"""CLI entry point for finance_cli."""

from __future__ import annotations

import argparse
import contextlib
import os
import sqlite3
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .commands import (
    account_cmd,
    agent_cmd,
    balance_cmd,
    biz_cmd,
    budget,
    cat,
    daily,
    debt_cmd,
    db_cmd,
    dedup_cmd,
    export,
    goal_cmd,
    ingest,
    intervention_cmd,
    liability_cmd,
    ledger_cmd,
    liquidity_cmd,
    loan_cmd,
    monthly_cmd,
    notify_cmd,
    ops_cmd,
    plaid_cmd,
    plan,
    projection_cmd,
    provider_cmd,
    reminder_cmd,
    rules,
    rulings_cmd,
    setup_cmd,
    stripe_cmd,
    schwab_cmd,
    spending_cmd,
    subs,
    summary_cmd,
    tax_cmd,
    triage_cmd,
    txn,
    weekly,
)
from .commands.common import error_envelope, print_envelope, success_envelope
from .config import auto_migrate_data, get_db_path, load_dotenv
from .db import connect, initialize_database, resolve_target, set_cli_context
from .durability import (
    annotate_result,
    command_is_mutating,
    commit_barrier,
    local_writes_locked,
    refusal_for_error,
    sidecars_changed,
    stand_in_for_stopped_program,
    watch_sidecars,
    writer_refusal,
)
from .error_capture import capture_error
from .exceptions import FinanceCLIError
from .logging_config import setup_logging
from .migrate_legacy import migrate_legacy_source
from .preview_guard import (
    build_preview_side_effects,
    is_preview_active,
    is_preview_args,
    is_telemetry_disabled,
    preview_scope,
)
from .sync.cli_proxy import local_sync_proxy_spec, run_local_sync_proxy


_COMMAND_DEFAULT_DB_ATTR = "uses_default_db"


class CLIParseError(Exception):
    """Raised when CLI argument parsing fails with non-zero exit status."""

    def __init__(
        self,
        message: str,
        exit_code: int = 2,
        *,
        error_code: str = "parse_error",
        next_steps: list[str] | None = None,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.exit_code = int(exit_code)
        self.error_code = error_code
        self.next_steps = list(next_steps) if next_steps else None
        self.context = dict(context) if context else None


class SafeArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that raises exceptions instead of exiting on parse errors."""

    def error(self, message: str) -> None:
        raise CLIParseError(message, exit_code=2)

    def exit(self, status: int = 0, message: str | None = None) -> None:
        if status == 0:
            super().exit(status=status, message=message)
            return
        detail = (message or "").strip() or "Argument parsing failed"
        raise CLIParseError(detail, exit_code=status)


def register_migrate_command(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("migrate", parents=[format_parent], help="Migrate legacy financial_system CSVs")
    parser.add_argument("--source", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.set_defaults(func=handle_migrate, command_name="migrate")


def handle_migrate(args, conn):
    summary = migrate_legacy_source(conn, source_dir=args.source, dry_run=args.dry_run)
    txn_inserted = sum(item["inserted"] for item in summary.get("transactions", []))
    cli_report = f"Migrated {len(summary.get('transactions', []))} files, inserted={txn_inserted}"
    return {
        "data": summary,
        "summary": {
            "total_transactions": txn_inserted,
            "total_amount": 0,
        },
        "cli_report": cli_report,
    }


def _total_changes(conn: Any) -> int | None:
    """Rows changed on ``conn`` so far (0 for connections that do not track it; ``None`` once it is closed)."""

    try:
        return int(getattr(conn, "total_changes", 0) or 0)
    except Exception:  # noqa: BLE001 - sqlcipher3's ProgrammingError is not sqlite3's
        return None


def _wrote_since(conn: Any, changes_before: int | None) -> bool:
    """Whether ``conn`` changed rows since ``changes_before``.

    A connection the handler closed (``db restore`` closes it before replacing the file) counts as
    having written: the ledger file itself was replaced.
    """

    after = _total_changes(conn)
    if after is None or changes_before is None:
        return True
    return after > changes_before


def should_capture_cli_error(exc: Exception) -> bool:
    if getattr(exc, "_b3_captured", False):
        return False
    if isinstance(exc, FinanceCLIError):
        return int(getattr(exc, "http_status", 500) or 500) >= 500
    return True


def build_parser() -> argparse.ArgumentParser:
    parser = SafeArgumentParser(
        prog="finance_cli",
        description="CashNerd: personal finance tools that build understanding over time.",
    )
    format_parent = SafeArgumentParser(add_help=False)
    format_parent.add_argument("--format", choices=["json", "cli"], default="json")

    subparsers = parser.add_subparsers(dest="command", required=True)
    txn.register(subparsers, format_parent)
    account_cmd.register(subparsers, format_parent)
    cat.register(subparsers, format_parent)
    daily.register(subparsers, format_parent)
    weekly.register(subparsers, format_parent)
    budget.register(subparsers, format_parent)
    export.register(subparsers, format_parent)
    ingest.register(subparsers, format_parent)
    db_cmd.register(subparsers, format_parent)
    dedup_cmd.register(subparsers, format_parent)
    subs.register(subparsers, format_parent)
    liquidity_cmd.register(subparsers, format_parent)
    balance_cmd.register(subparsers, format_parent)
    liability_cmd.register(subparsers, format_parent)
    loan_cmd.register(subparsers, format_parent)
    plan.register(subparsers, format_parent)
    plaid_cmd.register(subparsers, format_parent)
    stripe_cmd.register(subparsers, format_parent)
    schwab_cmd.register(subparsers, format_parent)
    provider_cmd.register(subparsers, format_parent)
    rules.register(subparsers, format_parent)
    rulings_cmd.register(subparsers, format_parent)
    setup_cmd.register(subparsers, format_parent)
    monthly_cmd.register(subparsers, format_parent)
    notify_cmd.register(subparsers, format_parent)
    debt_cmd.register(subparsers, format_parent)
    biz_cmd.register(subparsers, format_parent)
    tax_cmd.register(subparsers, format_parent)
    summary_cmd.register(subparsers, format_parent)
    spending_cmd.register(subparsers, format_parent)
    projection_cmd.register(subparsers, format_parent)
    goal_cmd.register(subparsers, format_parent)
    intervention_cmd.register(subparsers, format_parent)
    reminder_cmd.register(subparsers, format_parent)
    ledger_cmd.register(subparsers, format_parent)
    triage_cmd.register(subparsers, format_parent)
    ops_cmd.register(subparsers, format_parent)
    agent_cmd.register(subparsers, format_parent)
    register_migrate_command(subparsers, format_parent)

    return parser


def _emit_db_target(target: dict) -> None:
    print(
        f"DB target: path={target.get('db_path')} mode={target.get('storage_mode')} "
        f"txn_total={target.get('txn_total')} env_source={target.get('env_source')}",
        file=sys.stderr,
    )

def main(argv: list[str] | None = None) -> int:
    pre_db = bool(str(os.getenv("FINANCE_CLI_DB") or "").strip())
    pre_data_dir = bool(str(os.getenv("FINANCE_CLI_DATA_DIR") or "").strip())
    loaded_env = load_dotenv()
    post_db = bool(str(os.getenv("FINANCE_CLI_DB") or "").strip())
    post_data_dir = bool(str(os.getenv("FINANCE_CLI_DATA_DIR") or "").strip())
    if post_db:
        env_source = "env:FINANCE_CLI_DB" if pre_db else (f"dotenv:{loaded_env}" if loaded_env is not None else "env:FINANCE_CLI_DB")
    elif post_data_dir:
        env_source = "env:FINANCE_CLI_DATA_DIR" if pre_data_dir else (f"dotenv:{loaded_env}" if loaded_env is not None else "env:FINANCE_CLI_DATA_DIR")
    else:
        env_source = "platform_default"
    set_cli_context(True, env_source)
    try:
        auto_migrate_data()
        setup_logging()
        parser = build_parser()
        effective_argv = list(sys.argv[1:] if argv is None else argv)
        try:
            args = parser.parse_args(effective_argv)
        except CLIParseError as exc:
            target = _resolve_parse_error_target(parser, effective_argv)
            attempted: list[str] = target["attempted"]
            valid: list[str] = target["valid"]
            # `command` stays the leading token (stable for existing consumers); the
            # full attempted path lives in context["command_path"].
            command_name = attempted[0] if attempted else "unknown"
            error_code = "unknown_subcommand" if target["unknown_subcommand"] else exc.error_code
            next_steps = exc.next_steps or [f"{_command_path(valid)} --help"]
            raw_parse_context = exc.context if isinstance(exc.context, Mapping) else {}
            context = {
                **raw_parse_context,
                "command": command_name,
                "command_path": _command_path(attempted),
                "argv": effective_argv,
            }
            envelope = error_envelope(
                command_name,
                str(exc),
                error_code=error_code,
                next_steps=next_steps,
                context=context,
            )
            print_envelope(envelope, "json")
            return exc.exit_code

        with preview_scope(is_preview_args(args)), contextlib.ExitStack() as ledger_hold:
            try:
                proxy_spec = local_sync_proxy_spec(args)
                if proxy_spec is not None:
                    result = run_local_sync_proxy(proxy_spec, args)
                    envelope = success_envelope(
                        command=args.command_name,
                        data=result.get("data", {}),
                        summary=result.get("summary"),
                        cli_report=result.get("cli_report"),
                    )
                    print_envelope(envelope, args.format)
                    return 0

                uses_default_db = bool(getattr(args, _COMMAND_DEFAULT_DB_ATTR, True))
                db_target: dict | None = None
                command_name = getattr(args, "command_name", "")
                sidecars_before: tuple | None = None
                if uses_default_db:
                    default_db_path = get_db_path()
                    if getattr(args, "replaces_ledger", False):
                        # A leaf that replaces the ledger file (`db restore`, declared on its parser like the
                        # `db_restore` tool's registry entry) runs in place of the stopped local program serving it
                        # (its lock and, with replication, its writer lease) until the output; it applies only with
                        # the leaf's `--yes` (`test_irreversible_database_operations_require_yes`).
                        ledger_hold.enter_context(
                            stand_in_for_stopped_program(default_db_path, replaces_ledger=bool(getattr(args, "yes", False)))
                        )
                    # A ledger this machine may not write (no writer lease / offline read-only) opens
                    # ``query_only``: refuse mutating commands up front and never run migrations on it.
                    ledger_locked = local_writes_locked(default_db_path)
                    if ledger_locked and not is_preview_args(args) and command_is_mutating(command_name):
                        raise writer_refusal(default_db_path)
                    if command_name == "ledger.replay-delta":
                        # Replay writes only into the pinned record ledger of the delta's tenant; refuse before
                        # migrate-on-open can touch an empty, legacy, unmarked or other-tenant DB (owner: ledger_replay).
                        from .ledger_replay import check_record_ledger_target, load_delta

                        check_record_ledger_target(delta=load_delta(Path(str(args.delta_file))), db_path=default_db_path)
                    needs_init = not ledger_locked
                    if needs_init and is_preview_args(args) and default_db_path.exists():
                        try:
                            from .db import SCHEMA_VERSION, _list_migrations

                            with connect() as probe_conn:
                                applied = {
                                    int(r["version"])
                                    for r in probe_conn.execute("SELECT version FROM schema_version").fetchall()
                                }
                            expected_versions = {v for v, _ in _list_migrations()}
                            if SCHEMA_VERSION in applied and expected_versions <= applied:
                                needs_init = False
                        except Exception:
                            needs_init = True
                    if needs_init:
                        initialize_database()
                    sidecars_before = watch_sidecars(default_db_path.parent)
                wrote = False
                if not uses_default_db:
                    result = args.func(args, None)
                elif command_name == "db.restore":
                    conn = connect()
                    try:
                        try:
                            db_target = resolve_target(conn)
                            _emit_db_target(db_target)
                        except Exception:
                            db_target = None
                        changes_before = _total_changes(conn)
                        result = args.func(args, conn)
                        wrote = _wrote_since(conn, changes_before)
                    finally:
                        try:
                            conn.close()
                        except Exception:
                            pass
                else:
                    with connect() as conn:
                        try:
                            db_target = resolve_target(conn)
                            _emit_db_target(db_target)
                        except Exception:
                            db_target = None
                        changes_before = _total_changes(conn)
                        result = args.func(args, conn)
                        wrote = _wrote_since(conn, changes_before)
                if uses_default_db and not wrote:
                    wrote = sidecars_changed(sidecars_before, get_db_path().parent)
                if is_preview_args(args) and isinstance(result, dict) and isinstance(result.get("data"), dict):
                    result["data"].setdefault("side_effects", build_preview_side_effects())
                # A partial_error run (some files failed) still committed the rest: it needs the barrier too.
                if uses_default_db and wrote and not is_preview_args(args) and isinstance(result, dict):
                    barrier_db_path = Path(db_target["db_path"]) if db_target and db_target.get("db_path") else get_db_path()
                    result = annotate_result(result, commit_barrier(data_dir=barrier_db_path.parent))
                handler_status = result.get("status", "success")
                summary = result.get("summary")
                cli_report = result.get("cli_report")
                if db_target is not None and db_target.get("wrong_db_trap"):
                    warning_line = (
                        f"WARNING: empty default DB at {db_target.get('db_path')} txn_total={db_target.get('txn_total')} "
                        f"env_source={db_target.get('env_source')} next_step: {db_target.get('next_step')}"
                    )
                    if isinstance(summary, dict):
                        summary = {**summary, "db_target": db_target}
                    elif summary is None:
                        summary = {"db_target": db_target}
                    cli_report = f"{cli_report}\n{warning_line}" if cli_report else warning_line
                envelope = success_envelope(
                    command=args.command_name,
                    data=result.get("data", {}),
                    summary=summary,
                    cli_report=cli_report,
                    status=handler_status,
                )
                print_envelope(envelope, args.format)
                return 0 if handler_status == "success" else 1
            except Exception as exc:
                command_name = getattr(args, "command_name", "unknown")
                refusal = refusal_for_error(exc, get_db_path())
                if refusal is not None:
                    # The ledger refused the write (lease-locked, ``query_only``): nothing changed.
                    print_envelope(
                        error_envelope(
                            command_name,
                            refusal.message,
                            error_code=refusal.code,
                            next_steps=refusal.next_steps,
                            context={"command": command_name},
                        ),
                        getattr(args, "format", "json"),
                    )
                    return 1
                if should_capture_cli_error(exc) and not (
                    is_preview_active()
                    or is_telemetry_disabled()
                    or getattr(args, "commit", True) is False
                ):
                    capture_error(
                        exc,
                        source="cli",
                        endpoint=command_name or "unknown",
                        db_path=get_db_path(),
                    )
                known_command = bool(command_name) and command_name != "unknown"
                raw_code = getattr(exc, "error_code", None)
                exc_error_code = (
                    raw_code
                    if isinstance(raw_code, str) and raw_code.strip()
                    else ("validation_error" if isinstance(exc, ValueError) else "cli_error")
                )
                raw_steps = getattr(exc, "next_steps", None)
                if isinstance(raw_steps, (list, tuple)):
                    exc_next_steps = [str(step) for step in raw_steps if str(step).strip()]
                else:
                    exc_next_steps = []
                if not exc_next_steps:
                    exc_next_steps = [
                        f"finance_cli {command_name.replace('.', ' ')} --help" if known_command else "finance_cli --help"
                    ]
                raw_ctx = getattr(exc, "context", None)
                exc_context = dict(raw_ctx) if isinstance(raw_ctx, Mapping) else {}
                exc_context["command"] = command_name
                exc_context.setdefault(
                    "command_path",
                    f"finance_cli {command_name.replace('.', ' ')}" if known_command else "finance_cli",
                )
                envelope = error_envelope(
                    command_name,
                    str(exc),
                    error_code=exc_error_code,
                    next_steps=exc_next_steps,
                    context=exc_context,
                )
                output_format = getattr(args, "format", "json")
                print_envelope(envelope, output_format)
                return 1
    finally:
        set_cli_context(False, None)


def _resolve_parse_error_target(parser: argparse.ArgumentParser, argv: list[str]) -> dict[str, Any]:
    """Walk ``argv`` through the parser tree to locate where parsing failed.

    Returns the attempted command tokens, the longest valid command prefix, and
    whether the failure was an unknown subcommand token.
    """
    current = parser
    attempted: list[str] = []
    valid: list[str] = []
    unknown_subcommand = False
    i = 0
    while i < len(argv):
        token = argv[i]
        if token.startswith("-"):
            if "=" not in token:
                action = (getattr(current, "_option_string_actions", {}) or {}).get(token)
                if action is not None and (
                    action.nargs is None
                    or (isinstance(action.nargs, int) and action.nargs > 0)
                    or action.nargs in ("?", "+", "*")
                ):
                    if action.nargs in ("+", "*"):
                        i += 1
                        while i < len(argv) and not argv[i].startswith("-"):
                            i += 1
                        continue
                    count = action.nargs if isinstance(action.nargs, int) and action.nargs > 0 else 1
                    skipped = 0
                    while skipped < count and i + 1 < len(argv) and not argv[i + 1].startswith("-"):
                        i += 1
                        skipped += 1
            i += 1
            continue
        sub_action = next(
            (action for action in current._actions if isinstance(action, argparse._SubParsersAction)),
            None,
        )
        if sub_action is None:
            break
        attempted.append(token)
        next_parser = sub_action.choices.get(token)
        if next_parser is None:
            unknown_subcommand = True
            break
        valid.append(token)
        current = next_parser
        i += 1
    return {"attempted": attempted, "valid": valid, "unknown_subcommand": unknown_subcommand}


def _command_path(tokens: list[str]) -> str:
    return " ".join(["finance_cli", *tokens])


if __name__ == "__main__":
    sys.exit(main())
