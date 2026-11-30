"""W18: every `tax` CLI leaf has an MCP twin (or a documented `cli_only` reason), and the gated/ungated
split is read from ``ToolMetadata.regulated_scope`` rather than any pinned literal tool set."""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

import pytest
import yaml

from finance_cli.__main__ import build_parser

REPO_ROOT = Path(__file__).resolve().parents[2]
PARITY_PATH = REPO_ROOT / "finance_cli" / "data" / "tax" / "surface_parity.yaml"

# 04 W-F tools the plan names explicitly, with their registry shape.
EXPECTED_METADATA: dict[str, dict[str, Any]] = {
    "tax_review_gate_status": {
        "sync_behavior": "no_sync", "read_only": True, "regulated_scope": True, "approval_required": False,
    },
    "tax_gate_event_record": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "approval_required": True,
        "preview_arg": ["commit", False],
    },
    "tax_deadline": {"sync_behavior": "no_sync", "read_only": True, "regulated_scope": False},
    "tax_gates_show": {"sync_behavior": "no_sync", "read_only": True, "regulated_scope": False},
    "tax_gates_set": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "approval_required": True,
        "preview_arg": ["commit", False],
    },
    "tax_hostility": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": False, "approval_required": True,
        "preview_arg": ["commit", False],
    },
    "tax_driver_brief": {"sync_behavior": "no_sync", "read_only": True, "regulated_scope": False},
    "tax_connect": {"sync_behavior": "no_sync", "read_only": True, "regulated_scope": False},
    "tax_fetch": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": False, "approval_required": True,
        "preview_arg": ["commit", False],
    },
    "tax_closeout": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "excluded_from_agent": True,
        "preview_arg": ["commit", False],
    },
    "tax_closeout_checklist": {
        "sync_behavior": "no_sync", "read_only": True, "regulated_scope": False, "excluded_from_agent": False,
    },
    "tax_review": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "preview_arg": ["commit", False],
    },
    "tax_handoff": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "preview_arg": ["commit", False],
    },
    "tax_entry_verify": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "preview_arg": ["commit", False],
    },
    "tax_presend_packet": {
        "sync_behavior": "db_write", "read_only": False, "regulated_scope": True, "preview_arg": ["commit", False],
    },
}


def _parity() -> dict[str, dict[str, Any]]:
    data = yaml.safe_load(PARITY_PATH.read_text(encoding="utf-8"))
    assert data["version"] == 1
    leaves = data["leaves"]
    assert isinstance(leaves, dict) and leaves
    return leaves


def _tax_parser_leaves() -> set[str]:
    parser = build_parser()
    found: set[str] = set()

    def walk(node) -> None:
        has_children = False
        for action in node._actions:  # noqa: SLF001 - argparse has no public tree API
            choices = getattr(action, "choices", None)
            if isinstance(choices, dict) and hasattr(action, "_name_parser_map"):
                has_children = True
                for child in choices.values():
                    walk(child)
        command_name = node.get_default("command_name")
        if not has_children and command_name and node.get_default("func") is not None:
            found.add(command_name)

    tax_parser = None
    for action in parser._actions:  # noqa: SLF001
        choices = getattr(action, "choices", None)
        if isinstance(choices, dict) and "tax" in choices:
            tax_parser = choices["tax"]
    assert tax_parser is not None
    walk(tax_parser)
    return found


def _registry_snapshot() -> dict[str, Any]:
    """Run in a fresh interpreter: the tool registry is process-global and re-exec'd by other tests."""
    script = textwrap.dedent(
        """\
        import inspect, json
        from finance_cli import tool_registry
        import finance_cli.mcp_server as mcp_server
        from finance_cli.gateway.tools import (
            BRIDGE_TOOLS, REGULATED_SCOPE_EXCLUDED_TOOLS, WEB_EXCLUDED_TOOLS,
            _REGULATED_SCOPE_EXCLUDED_STATIC,
        )

        tool_registry.validate_registry(strict=True)
        tools = {}
        for name, meta in tool_registry.iter_registry():
            fn = getattr(mcp_server, name, None)
            params = list(inspect.signature(fn).parameters) if callable(fn) else []
            tools[name] = {
                "sync_behavior": meta.sync_behavior,
                "read_only": meta.read_only,
                "approval_required": meta.approval_required,
                "excluded_from_agent": meta.excluded_from_agent,
                "regulated_scope": meta.regulated_scope,
                "preview_arg": list(meta.preview_arg) if meta.preview_arg else None,
                "params": params,
            }
        print(json.dumps({
            "tools": tools,
            "regulated_excluded": sorted(REGULATED_SCOPE_EXCLUDED_TOOLS),
            "regulated_static": sorted(_REGULATED_SCOPE_EXCLUDED_STATIC),
            "web_excluded": sorted(WEB_EXCLUDED_TOOLS),
            "bridge": sorted(BRIDGE_TOOLS),
            "biz_tax_package_doc": mcp_server.biz_tax_package.__doc__ or "",
        }))
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, cwd=REPO_ROOT, text=True
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.strip().splitlines()[-1])


@pytest.fixture(scope="module")
def registry() -> dict[str, Any]:
    return _registry_snapshot()


def test_every_tax_cli_leaf_is_mapped_and_nothing_stale() -> None:
    mapped = set(_parity())
    leaves = _tax_parser_leaves()
    assert leaves - mapped == set(), f"un-twinned tax CLI leaves: {sorted(leaves - mapped)}"
    assert mapped - leaves == set(), f"surface_parity.yaml names unknown leaves: {sorted(mapped - leaves)}"


def test_each_entry_is_a_twin_or_documents_cli_only() -> None:
    for leaf, entry in _parity().items():
        assert isinstance(entry.get("regulated_scope"), bool), leaf
        if entry.get("cli_only"):
            assert "mcp_tool" not in entry, leaf
            assert str(entry.get("reason", "")).strip(), f"{leaf}: cli_only needs a reason"
        else:
            assert str(entry.get("mcp_tool", "")).strip(), f"{leaf}: needs mcp_tool or cli_only"


def test_mcp_twins_exist_and_declared_regulated_scope_matches_registry_flag(registry: dict[str, Any]) -> None:
    tools = registry["tools"]
    for leaf, entry in _parity().items():
        name = entry.get("mcp_tool")
        if name is None:
            continue
        assert name in tools, f"{leaf}: MCP twin {name!r} is not registered"
        assert tools[name]["regulated_scope"] is entry["regulated_scope"], (
            f"{leaf}: yaml regulated_scope disagrees with ToolMetadata.regulated_scope of {name}"
        )


def test_gated_cli_leaves_are_declared_regulated() -> None:
    from finance_cli.commands import tax_cmd

    parity = _parity()
    for leaf in tax_cmd.GATED_TAX_LEAVES:
        assert parity[leaf]["regulated_scope"] is True, leaf


def test_registry_classification_of_w18_tools(registry: dict[str, Any]) -> None:
    tools = registry["tools"]
    for name, expected in EXPECTED_METADATA.items():
        assert name in tools, name
        for key, value in expected.items():
            assert tools[name][key] == value, f"{name}.{key}: {tools[name][key]!r} != {value!r}"


def test_every_tax_db_write_tool_with_commit_declares_preview_arg(registry: dict[str, Any]) -> None:
    checked = 0
    for name, meta in registry["tools"].items():
        if not name.startswith("tax_") or meta["sync_behavior"] != "db_write" or "commit" not in meta["params"]:
            continue
        checked += 1
        assert meta["preview_arg"] == ["commit", False], name
    assert checked >= 10


def test_gateway_exclusions_derive_from_regulated_scope_flag(registry: dict[str, Any]) -> None:
    tools = registry["tools"]
    flagged = {name for name, meta in tools.items() if meta["regulated_scope"]}
    excluded = set(registry["regulated_excluded"])
    static = set(registry["regulated_static"])

    # No pinned tax literal: the set is the registry flag plus a non-tax static seed.
    assert not {name for name in static if name.startswith("tax_")}
    assert excluded == static | flagged
    assert flagged <= set(registry["web_excluded"])
    assert flagged.isdisjoint(registry["bridge"])
    # Read-only regulated tools are hidden too, while staying read-only.
    assert tools["tax_review_gate_status"]["read_only"] is True
    assert "tax_review_gate_status" in excluded

    for leaf, entry in _parity().items():
        name = entry.get("mcp_tool")
        if name is None:
            continue
        assert (name in excluded) is entry["regulated_scope"] or name in static, (leaf, name)


def test_biz_tax_package_docstring_notes_filing_supersession(registry: dict[str, Any]) -> None:
    doc = registry["biz_tax_package_doc"]
    assert "tax_filing_export" in doc
    assert "Superseded" in doc
    assert registry["tools"]["biz_tax_package"]["excluded_from_agent"] is True
