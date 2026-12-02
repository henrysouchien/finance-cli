"""CLI/MCP parity (W9): MCP read-tool filters exist on the CLI leaf, and handler/parser/MCP never drift.

Three guards:
* every parameter of a mapped MCP read tool is a registered argparse dest on the corresponding CLI leaf;
* ``handle_list`` reads only registered ``p_list`` dests, with no ``hasattr``/``getattr`` guard on ``args``;
* ``mcp_server.txn_list`` hands ``txn.handle_list`` exactly the parser's dest set, and returns the same rows as the CLI.
"""

from __future__ import annotations

import argparse
import ast
import json
from pathlib import Path

import pytest

from finance_cli.__main__ import build_parser, main
from finance_cli.commands import txn as txn_module
from finance_cli.db import connect, initialize_database

REPO_ROOT = Path(__file__).resolve().parents[2]
MCP_SERVER = REPO_ROOT / "finance_cli" / "mcp_server.py"
TXN_COMMANDS = REPO_ROOT / "finance_cli" / "commands" / "txn.py"

# MCP read tool -> (CLI leaf path, {mcp param: CLI dest} where the names differ).
TOOL_TO_LEAF: dict[str, tuple[tuple[str, ...], dict[str, str]]] = {
    "txn_list": (("txn", "list"), {}),
    "txn_show": (("txn", "show"), {}),
    "txn_explain": (("txn", "explain"), {}),
    "txn_search": (("txn", "search"), {}),
    "txn_coverage": (("txn", "coverage"), {}),
    "cat_list": (("cat", "list"), {}),
    "account_list": (("account", "list"), {"account_type": "type"}),
    "ledger_batches": (("ledger", "batches"), {}),
    "ledger_show": (("ledger", "show"), {}),
    "transfers_review": (("txn", "transfers", "review"), {}),
    "txn_evidence_list": (("txn", "evidence", "list"), {}),
    "setup_check": (("setup", "check"), {}),
}

# Known drift owned outside W9's footprint. Each entry must still be a real gap (the test fails when it is
# fixed so the entry is deleted), and each names its owner.
KNOWN_GAPS: dict[tuple[str, str], str] = {
    ("account_list", "is_business"): "commands/account_cmd.py handler reads is_business but `account list` registers no flag",
}


def _mcp_tools() -> dict[str, ast.FunctionDef]:
    tree = ast.parse(MCP_SERVER.read_text(encoding="utf-8"))
    return {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}


def _is_read_only_tool(node: ast.FunctionDef) -> bool:
    for decorator in node.decorator_list:
        if isinstance(decorator, ast.Call):
            for keyword in decorator.keywords:
                if keyword.arg == "read_only" and ast.unparse(keyword.value) == "True":
                    return True
    return False


def _mcp_params(node: ast.FunctionDef) -> list[str]:
    return [arg.arg for arg in [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]]


def _leaf(parser: argparse.ArgumentParser, path: tuple[str, ...]) -> argparse.ArgumentParser:
    for name in path:
        sub = next(action for action in parser._actions if isinstance(action, argparse._SubParsersAction))
        parser = sub.choices[name]
    return parser


def _dests(parser: argparse.ArgumentParser) -> set[str]:
    return {action.dest for action in parser._actions if action.dest not in {"help", argparse.SUPPRESS}}


def _handler_source(path: Path, name: str) -> ast.FunctionDef:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == name)


def _arg_reads(handler: ast.FunctionDef) -> set[str]:
    """Attributes read as ``args.<attr>``."""
    return {
        node.attr
        for node in ast.walk(handler)
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "args"
    }


def _guard_calls(handler: ast.FunctionDef) -> list[str]:
    """``hasattr(args, ..)``/``getattr(args, ..)``/``setattr``-style guards on the args namespace."""
    found = []
    for node in ast.walk(handler):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"hasattr", "getattr"}
            and node.args
            and isinstance(node.args[0], ast.Name)
            and node.args[0].id == "args"
        ):
            found.append(f"{node.func.id}(args, {ast.unparse(node.args[1]) if len(node.args) > 1 else ''})")
    return found


# --- MCP read tool filters exist on the CLI leaf ------------------------------------------------


@pytest.mark.parametrize("tool_name", sorted(TOOL_TO_LEAF))
def test_mcp_read_tool_filters_exist_on_cli_leaf(tool_name: str) -> None:
    tools = _mcp_tools()
    assert tool_name in tools, f"{tool_name} is no longer an MCP tool; update TOOL_TO_LEAF"
    assert _is_read_only_tool(tools[tool_name]), f"{tool_name} is not read_only; it no longer belongs in this map"
    path, renames = TOOL_TO_LEAF[tool_name]
    leaf_dests = _dests(_leaf(build_parser(), path))

    missing = []
    for param in _mcp_params(tools[tool_name]):
        if (tool_name, param) in KNOWN_GAPS:
            continue
        if renames.get(param, param) not in leaf_dests:
            missing.append(param)
    assert not missing, (
        f"MCP {tool_name} accepts {missing} but `finance_cli {' '.join(path)}` registers only {sorted(leaf_dests)}"
    )


def test_known_gaps_are_still_gaps() -> None:
    tools = _mcp_tools()
    for tool_name, param in KNOWN_GAPS:
        path, renames = TOOL_TO_LEAF[tool_name]
        assert param in _mcp_params(tools[tool_name]), f"{tool_name} no longer takes {param}; drop the gap"
        assert renames.get(param, param) not in _dests(_leaf(build_parser(), path)), (
            f"{tool_name}.{param} now exists on the CLI leaf; delete it from KNOWN_GAPS"
        )


def test_txn_list_cli_registers_every_w9_filter() -> None:
    dests = _dests(_leaf(build_parser(), ("txn", "list")))
    assert {"include_inactive", "fields", "ids", "ids_file", "use_type", "account_id", "source", "is_payment"} <= dests


# --- no hasattr drift between register() and handle_list() ---------------------------------------


def test_handle_list_reads_only_registered_parser_dests_without_guards() -> None:
    handler = _handler_source(TXN_COMMANDS, "handle_list")
    dests = _dests(_leaf(build_parser(), ("txn", "list")))
    assert _guard_calls(handler) == [], "handle_list must read args.<dest> directly, not through hasattr/getattr"
    unregistered = sorted(_arg_reads(handler) - dests)
    assert not unregistered, f"handle_list reads args.{unregistered} which `txn list` does not register"


def test_every_list_dest_has_a_default_for_partial_namespaces() -> None:
    dests = _dests(_leaf(build_parser(), ("txn", "list"))) - {"format"}
    assert set(txn_module._LIST_DEFAULTS) == dests, (
        "txn._LIST_DEFAULTS must cover exactly the `txn list` parser dests; "
        f"missing {sorted(dests - set(txn_module._LIST_DEFAULTS))}, extra {sorted(set(txn_module._LIST_DEFAULTS) - dests)}"
    )
    parser_defaults = {
        action.dest: action.default
        for action in _leaf(build_parser(), ("txn", "list"))._actions
        if action.dest in txn_module._LIST_DEFAULTS
    }
    assert parser_defaults == txn_module._LIST_DEFAULTS


def test_drift_detector_catches_a_reintroduced_hasattr_guard() -> None:
    guarded = ast.parse(
        "def handle_list(args, conn):\n"
        "    if hasattr(args, 'account_id'):\n"
        "        pass\n"
        "    return getattr(args, 'source', None), args.limit, args.bogus\n"
    ).body[0]
    assert _guard_calls(guarded) == ["hasattr(args, 'account_id')", "getattr(args, 'source')"]
    dests = _dests(_leaf(build_parser(), ("txn", "list")))
    assert _arg_reads(guarded) - dests == {"bogus"}


def _txn_list_call_keys() -> set[str]:
    node = _mcp_tools()["txn_list"]
    for call in ast.walk(node):
        if (
            isinstance(call, ast.Call)
            and call.args
            and ast.unparse(call.args[0]) == "txn.handle_list"
            and len(call.args) > 1
            and isinstance(call.args[1], ast.Dict)
        ):
            return {key.value for key in call.args[1].keys if isinstance(key, ast.Constant)}
    raise AssertionError("txn_list no longer calls _call(txn.handle_list, {...})")


def test_mcp_txn_list_passes_the_full_parser_dest_set_to_handle_list() -> None:
    dests = _dests(_leaf(build_parser(), ("txn", "list"))) - {"format"}
    keys = _txn_list_call_keys()
    assert keys == dests, f"mcp txn_list handler namespace drifted: missing {sorted(dests - keys)}, extra {sorted(keys - dests)}"
    params = set(_mcp_params(_mcp_tools()["txn_list"]))
    assert params - {"limit", "offset"} <= keys
    assert {"include_inactive", "fields", "ids"} <= params


# --- same rows -----------------------------------------------------------------------------------


@pytest.fixture()
def seeded_db(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type) VALUES "
            "('acct-1', 'Bank', 'Checking', 'checking'), ('acct-2', 'Bank', 'Savings', 'savings')"
        )
        rows = [
            ("t1", "acct-1", "Business", "manual", 0, 1, None),
            ("t2", "acct-1", "Personal", "manual", 0, 1, None),
            ("t3", "acct-2", "Business", "csv_import", 0, 1, None),
            ("t4", "acct-1", "Business", "manual", 1, 1, None),
            ("t5", "acct-1", "Business", "manual", 0, 0, "user"),
            ("t6", "acct-2", None, "csv_import", 0, 0, "dedup"),
        ]
        for txn_id, account_id, use_type, source, is_payment, is_active, reason in rows:
            conn.execute(
                """
                INSERT INTO transactions (
                    id, date, description, amount_cents, use_type, account_id, source,
                    is_payment, is_active, inactive_reason
                ) VALUES (?, '2025-03-01', ?, -1000, ?, ?, ?, ?, ?, ?)
                """,
                (txn_id, f"DESC {txn_id}", use_type, account_id, source, is_payment, is_active, reason),
            )
        conn.commit()
    return path


FILTER_CASES: list[dict] = [
    {},
    {"include_inactive": True},
    {"use_type": "Business"},
    {"use_type": "Business", "account_id": "acct-1", "include_inactive": True},
    {"source": "csv_import", "include_inactive": True},
    {"is_payment": "1"},
    {"is_payment": "0", "include_inactive": True},
    {"ids": "t1,t3,t5"},
    {"ids": "t1,t3,t5", "include_inactive": True},
]


def _cli_args(case: dict) -> list[str]:
    argv = ["txn", "list", "--limit", "100"]
    for key, value in case.items():
        flag = "--" + key.replace("_", "-")
        argv.extend([flag] if value is True else [flag, str(value)])
    return argv


@pytest.mark.parametrize("case", FILTER_CASES, ids=lambda case: json.dumps(case, sort_keys=True))
def test_mcp_txn_list_selects_the_same_rows_as_the_cli(seeded_db: Path, capsys, case: dict) -> None:
    from finance_cli.mcp_server import txn_list

    assert main(_cli_args(case)) == 0
    cli_ids = [row["id"] for row in json.loads(capsys.readouterr().out)["data"]["transactions"]]
    mcp_ids = [row["id"] for row in txn_list(limit=100, **case)["data"]["transactions"]]
    assert cli_ids == mcp_ids
    assert cli_ids, "the case must select at least one row to prove anything"


def test_mcp_txn_list_fields_matches_cli_projection(seeded_db: Path, capsys) -> None:
    from finance_cli.mcp_server import txn_list

    fields = "id,date,inactive_reason"
    assert main(["txn", "list", "--include-inactive", "--fields", fields, "--limit", "100"]) == 0
    cli_rows = json.loads(capsys.readouterr().out)["data"]["transactions"]
    mcp_rows = txn_list(include_inactive=True, fields=fields, limit=100)["data"]["transactions"]
    assert cli_rows == mcp_rows
    assert all(list(row) == ["id", "date", "inactive_reason"] for row in cli_rows)
