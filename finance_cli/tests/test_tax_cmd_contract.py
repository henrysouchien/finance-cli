from __future__ import annotations

import argparse
import json
import re
import sys
import types
from pathlib import Path

import pytest

from finance_cli import __main__ as cli_main
from finance_cli import tax_profile
from finance_cli import commands
from finance_cli.commands import tax_cmd
from finance_cli.db import connect, initialize_database


# ---------------------------------------------------------------------------
# Parser-tree walking helpers
# ---------------------------------------------------------------------------

def _subparsers_action(parser: argparse.ArgumentParser):
    for action in parser._actions:  # noqa: SLF001 - argparse has no public tree API
        if isinstance(action, argparse._SubParsersAction):  # noqa: SLF001
            return action
    return None


def _walk(parser: argparse.ArgumentParser, tokens: tuple[str, ...] = ()):
    """Yield ``(tokens, leaf_parser)`` for every leaf under ``parser``."""
    action = _subparsers_action(parser)
    if action is None:
        yield tokens, parser
        return
    seen: set[int] = set()
    for name, child in action.choices.items():
        if id(child) in seen:
            continue  # alias pointing at an already-visited parser
        seen.add(id(child))
        yield from _walk(child, (*tokens, name))


def _tax_parser() -> argparse.ArgumentParser:
    parser = cli_main.build_parser()
    action = _subparsers_action(parser)
    assert action is not None
    assert "tax" in action.choices, "tax group not registered in build_parser()"
    return action.choices["tax"]


def _option_strings(parser: argparse.ArgumentParser) -> set[str]:
    out: set[str] = set()
    for action in parser._actions:  # noqa: SLF001
        out.update(getattr(action, "option_strings", []) or [])
    return out


def _leaves() -> list[tuple[tuple[str, ...], argparse.ArgumentParser, str]]:
    out = []
    for tokens, leaf in _walk(_tax_parser(), ("tax",)):
        command_name = leaf.get_default("command_name")
        if command_name:
            out.append((tokens, leaf, str(command_name)))
    return out


def _mutating_leaves():
    return [
        (tokens, leaf, name)
        for tokens, leaf, name in _leaves()
        if "--commit" in _option_strings(leaf)
    ]


def _row_counts() -> dict[str, int]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        names = [row["name"] if isinstance(row, dict) or hasattr(row, "keys") else row[0] for row in rows]
        counts: dict[str, int] = {}
        for name in names:
            row = conn.execute(f'SELECT COUNT(*) AS c FROM "{name}"').fetchone()
            counts[name] = int(row["c"] if hasattr(row, "keys") else row[0])
        return counts


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_tax_help_lists_all_required_leaves_and_hooks(capsys) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli_main.main(["tax", "--help"])
    assert excinfo.value.code in (0, None)
    out = capsys.readouterr().out
    required = [
        # Core 03 leaves/groups
        "intake",
        "profile",
        "sources",
        "readiness",
        "tables",
        "payments",
        "prior-year",
        "carryforwards",
        "adjustments",
        "filing-export",
        "closeout",
        "map",
        "home-office",
        "prep",
        # 04 hook-registered
        "review",
        "handoff",
        "deadline",
        "gates",
        "gate",
        "gate-event",
        "hostility",
        "driver-brief",
        "entry",
        "presend-packet",
        # 02 hook-registered
        "doc",
    ]
    brace_blocks = re.findall(r"\{([a-z0-9_,-]+)\}", out)
    assert brace_blocks, f"tax --help missing choices brace block:\n{out}"
    choices_block = next((block for block in brace_blocks if block.startswith("intake,")), brace_blocks[0])
    listed_choices: set[str] = set(choices_block.split(","))
    summary_names: set[str] = set(re.findall(r"^\s{4}([a-z0-9-]+)\s+", out, re.MULTILINE))
    assert set(required) <= listed_choices, f"tax --help choices missing {sorted(set(required) - listed_choices)}:\n{out}"
    assert set(required) <= summary_names, f"tax --help summary missing {sorted(set(required) - summary_names)}:\n{out}"


def test_tax_profile_exposes_only_fact_commands() -> None:
    tax_subparsers = _subparsers_action(_tax_parser())
    assert tax_subparsers is not None
    profile_subparsers = _subparsers_action(tax_subparsers.choices["profile"])
    assert profile_subparsers is not None
    assert set(profile_subparsers.choices) == {"get", "list", "set"}


def test_only_declared_dual_path_leaves_have_both_commit_and_dry_run() -> None:
    dual = {
        name
        for _tokens, leaf, name in _leaves()
        if {"--commit", "--dry-run"} <= _option_strings(leaf)
    }
    assert dual == {"tax.sources.add", "tax.sources.link", "tax.sources.dismiss"}
    assert dual == set(tax_cmd.DECLARED_DUAL_PATH_TAX_LEAVES)
    # Declared leaves also carry the marker default.
    for _tokens, leaf, name in _leaves():
        if name in tax_cmd.DECLARED_DUAL_PATH_TAX_LEAVES:
            tokens, _parser = _tokens, leaf
            ns = cli_main.build_parser().parse_args(list(tokens))
            assert getattr(ns, "_dual_path_leaf", False) is True


def test_every_mutating_tax_leaf_without_commit_writes_zero_rows_and_returns_canonical_envelope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)

    mutating = _mutating_leaves()
    assert mutating, "no mutating tax leaves discovered"

    before = _row_counts()
    for tokens, leaf, command_name in mutating:
        if command_name in tax_cmd.GATED_TAX_LEAVES:
            with connect() as gate_conn:
                year = tax_cmd.default_prep_year()
                tax_profile.set_fact(gate_conn, year, "prep.mode", "self_prep", status="attested", source="user")
                tax_profile.set_fact(
                    gate_conn,
                    year,
                    "prep.ack",
                    {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00", "statement_sha256": "abc"},
                    status="attested",
                    source="user",
                )
                gate_conn.commit()
            before = _row_counts()
        argv = list(tokens)
        is_dual = "--dry-run" in _option_strings(leaf)
        if is_dual:
            argv.append("--dry-run")
        code = cli_main.main(argv)
        out = capsys.readouterr().out
        assert code == 0, f"{command_name} preview exit {code}: {out}"
        payload = json.loads(out)
        assert payload["status"] == "success", f"{command_name}: {payload}"
        assert payload["data"]["dry_run"] is True, f"{command_name}: {payload['data']}"
        assert payload["data"]["side_effects"] == [], f"{command_name}: {payload['data']}"
        # The next step is this leaf's commit form; it may name a flag the leaf needs (tax handoff --gate send).
        leaf_command = f"finance_cli {' '.join(tokens)}"
        if is_dual:
            assert payload["data"]["next"] == leaf_command, f"{command_name}: {payload['data']}"
        else:
            assert payload["data"]["next"].startswith(leaf_command), f"{command_name}: {payload['data']}"
            assert payload["data"]["next"].endswith(" --commit"), f"{command_name}: {payload['data']}"
        assert {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"} <= set(
            payload["data"].keys()
        ), f"{command_name}: {payload['data']}"
        after = _row_counts()
        assert after == before, f"{command_name} wrote rows in preview: {before} -> {after}"

    # Dual-path leaves commit by default: a bare call (no --dry-run, no
    # --commit) must take the commit path, which on the Phase 0 skeleton
    # exits non-zero with not_implemented and writes zero rows.
    dual_leaves = [(tokens, name) for tokens, leaf, name in mutating if "--dry-run" in _option_strings(leaf)]
    assert dual_leaves, "no dual-path tax leaves discovered"
    for tokens, command_name in dual_leaves:
        code = cli_main.main(list(tokens))
        out = capsys.readouterr().out
        assert code != 0, f"{command_name} bare dual-path exit {code}: {out}"
        payload = json.loads(out)
        assert payload["status"] == "error", f"{command_name} bare: {payload}"
        assert payload["error_code"] == "not_implemented", f"{command_name} bare: {payload}"
        after = _row_counts()
        assert after == before, f"{command_name} bare dual-path wrote rows: {before} -> {after}"


def test_hook_registration_override_points(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    fake_review = types.ModuleType("finance_cli.commands.tax_review_cmd")

    def _review_register(subparsers, format_parent):
        calls.append("review")
        subparsers.add_parser("review", parents=[format_parent], help="fake review")

    fake_review.register = _review_register  # type: ignore[attr-defined]

    fake_doc = types.ModuleType("finance_cli.commands.tax_doc_cmd")

    def _doc_register(subparsers, format_parent):
        calls.append("doc")
        subparsers.add_parser("doc", parents=[format_parent], help="fake doc")

    fake_doc.register = _doc_register  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "finance_cli.commands.tax_review_cmd", fake_review)
    monkeypatch.setitem(sys.modules, "finance_cli.commands.tax_doc_cmd", fake_doc)
    monkeypatch.setattr(commands, "tax_review_cmd", fake_review, raising=False)
    monkeypatch.setattr(commands, "tax_doc_cmd", fake_doc, raising=False)

    format_parent = argparse.ArgumentParser(add_help=False)
    format_parent.add_argument("--format", choices=["json", "cli"], default="json")

    root = argparse.ArgumentParser()
    sub = root.add_subparsers(dest="tax_command")
    tax_cmd._register_review_hooks(sub, format_parent)  # noqa: SLF001
    tax_cmd._register_doc_hooks(sub, format_parent)  # noqa: SLF001

    assert calls == ["review", "doc"]
    assert {"review", "doc"} <= set(sub.choices.keys())


def test_tool_registry_strict_validation() -> None:
    from finance_cli import mcp_server, tool_registry  # noqa: F401

    tool_registry.validate_registry(strict=True)
    tool_registry.validate_registry(mcp_server.REGISTERED_TOOL_NAMES, strict=True)
