from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

_EXCLUDED_DOC_DIRS = {"completed", "planning", "archive", "closed", "queue", "inbox", "qa"}


def _read(relative_path: str) -> str:
    return (REPO_ROOT / relative_path).read_text(encoding="utf-8")


def _registered_cli_groups() -> list[str]:
    from finance_cli.__main__ import build_parser

    parser = build_parser()
    for action in parser._actions:
        choices = getattr(action, "choices", None)
        if choices:
            return list(choices.keys())
    raise AssertionError("build_parser() exposes no top-level subparser choices")


def _mcp_tool_count() -> int:
    from finance_cli import tool_registry

    import finance_cli.mcp_server  # noqa: F401  (registers the tools)

    return len(list(tool_registry.iter_registry()))


def test_docs_counts_drift() -> None:
    claude = _read("CLAUDE.md")

    # CLAUDE.md carries pointers only, never volatile numbers.
    assert "SCHEMA_VERSION" in claude
    assert "finance_cli/db.py" in claude
    assert "docs/architecture/CURRENT_STATE.md" in claude
    assert not re.search(r"schema version is\s*`?\d+", claude, re.IGNORECASE)
    assert not re.search(r"MCP registry size is\s*\d+", claude, re.IGNORECASE)
    assert not re.search(r"\b\d+\s+tools\b", claude)

    for relative_path in ("finance_cli/README.md", "docs/overview/PROJECT_GUIDE.md"):
        guide = _read(relative_path)
        assert "SCHEMA_VERSION" in guide, relative_path
        assert "architecture/CURRENT_STATE.md" in guide, relative_path
        assert not re.search(r"schema version(?: is)?\s*`?\d+", guide, re.IGNORECASE), relative_path
        assert not re.search(r"migration files run through\s*`?\d+", guide, re.IGNORECASE), relative_path

    # The top-level CLI groups line lists every registered group.
    groups_line = next(
        line for line in claude.splitlines() if line.startswith("- Top-level CLI groups are:")
    )
    listed_groups = re.findall(r"`([^`]+)`", groups_line)
    # The line wraps groups in one backticked span; split it if so.
    if len(listed_groups) == 1 and " " in listed_groups[0]:
        listed_groups = listed_groups[0].split()
    registered = _registered_cli_groups()
    assert "error" in listed_groups
    assert "issue" in listed_groups
    assert set(listed_groups) == set(registered), (
        f"CLAUDE.md groups {sorted(listed_groups)} != registered {sorted(registered)}"
    )

    # CURRENT_STATE.md is the only place with numbers, and they match the code.
    current_state = _read("docs/architecture/CURRENT_STATE.md")
    counts_section = current_state.split("## Current Counts", 1)[1].split("## ", 1)[0]

    cli_groups = int(re.search(r"CLI command groups:\s*(\d+)", counts_section).group(1))
    assert cli_groups == len(registered)

    migrations_match = re.search(
        r"CLI migrations:\s*(\d+) SQL files, current schema version `(\d+)`", counts_section
    )
    assert migrations_match is not None
    sql_files = len(list((REPO_ROOT / "finance_cli" / "migrations").glob("*.sql")))
    assert int(migrations_match.group(1)) == sql_files

    from finance_cli import db

    assert int(migrations_match.group(2)) == db.SCHEMA_VERSION

    mcp_tools = int(
        re.search(r"MCP tools registered in `tool_registry`:\s*(\d+)", counts_section).group(1)
    )
    assert mcp_tools == _mcp_tool_count()


def test_agent_workflows_copy_in_sync() -> None:
    docs_copy = (REPO_ROOT / "docs" / "AGENT_WORKFLOWS.md").read_text(encoding="utf-8")
    packaged_copy = (REPO_ROOT / "finance_cli" / "data" / "AGENT_WORKFLOWS.md").read_text(
        encoding="utf-8"
    )
    assert docs_copy == packaged_copy

    result = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "sync_agent_workflows.py"), "--check"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_docs_no_phantom_refs() -> None:
    phantom_patterns = ("plaid relink", "docs/BACKUP_RESTORE.md")
    scanned: list[Path] = [REPO_ROOT / "CLAUDE.md", REPO_ROOT / "README.md"]
    docs_root = REPO_ROOT / "docs"
    for path in docs_root.rglob("*.md"):
        relative_parts = path.relative_to(docs_root).parts
        if relative_parts and relative_parts[0] in _EXCLUDED_DOC_DIRS:
            continue
        if not path.is_file():
            continue
        scanned.append(path)

    offenders: list[str] = []
    for path in scanned:
        text = path.read_text(encoding="utf-8", errors="ignore")
        for pattern in phantom_patterns:
            if pattern in text:
                offenders.append(f"{path.relative_to(REPO_ROOT)}: {pattern}")
    assert offenders == [], f"phantom references found: {offenders}"

    assert (REPO_ROOT / "docs" / "runbooks" / "LEDGER_BACKUP_RESTORE.md").exists()

    project_guide = _read("docs/overview/PROJECT_GUIDE.md")
    assert project_guide.index("dedup backfill-aliases") < project_guide.index(
        "dedup cross-format"
    )


def test_ingest_doc_lists_supported_institutions() -> None:
    from scripts.gen_ingest_adapter_docs import BEGIN_MARKER, END_MARKER, render_adapter_block

    ingest_doc = _read("docs/ingest/INGEST_WORKFLOW.md")
    assert ingest_doc.count(BEGIN_MARKER) == 1
    assert ingest_doc.count(END_MARKER) == 1
    start = ingest_doc.index(BEGIN_MARKER)
    end = ingest_doc.index(END_MARKER) + len(END_MARKER)
    assert ingest_doc[start:end] == render_adapter_block()
