from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
GUIDE_RELATIVE = "docs/tax/TAX_PREP_WORKFLOW.md"
GUIDE_PATH = REPO_ROOT / GUIDE_RELATIVE
HUMAN_GATES_PATH = REPO_ROOT / "finance_cli" / "data" / "tax" / "human_gates.yaml"

CANONICAL_GATE_IDS = (
    "account_login_mfa",
    "identity_block",
    "attestations",
    "ledger_mutation_approval",
    "elections",
    "payment_and_upsells",
    "consent_prior_year_agi_signature",
    "send_click",
    "post_filing_confirmations",
)
GATE_TABLE_HEADER = ("Gate ID", "Category", "Phase", "Actor", "Blocks", "Locked")
PHASE_KEYS = (
    "preflight",
    "intake",
    "acquire",
    "ingest_reconcile",
    "rulings",
    "freeze",
    "entry",
    "review_handoff",
    "human_send",
    "closeout",
)

_LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")


def _read(relative_path: str) -> str:
    return (REPO_ROOT / relative_path).read_text(encoding="utf-8")


def _guide() -> str:
    return GUIDE_PATH.read_text(encoding="utf-8")


def _gate_table_rows(text: str) -> list[dict[str, str]]:
    """Parse the table under `## Human Gates` into dicts keyed by header cell."""
    section = text.split("\n## Human Gates", 1)[1]
    section = re.split(r"\n## ", section, maxsplit=1)[0]
    table_lines = [line.strip() for line in section.splitlines() if line.strip().startswith("|")]
    assert table_lines, "## Human Gates has no table"
    header = tuple(cell.strip() for cell in table_lines[0].strip("|").split("|"))
    assert header == GATE_TABLE_HEADER
    rows: list[dict[str, str]] = []
    for line in table_lines[2:]:
        cells = [cell.strip().strip("`") for cell in line.strip("|").split("|")]
        assert len(cells) == len(header), line
        rows.append(dict(zip(header, cells)))
    return rows


def _yaml_gate_rows() -> list[dict[str, str]]:
    """Render human_gates.yaml gates in the guide's table shape.

    To sync the guide after the YAML changes, paste the output of
    `render_gate_table_markdown()` over the table under `## Human Gates`.
    """
    import yaml

    payload = yaml.safe_load(HUMAN_GATES_PATH.read_text(encoding="utf-8"))
    rows: list[dict[str, str]] = []
    for gate in payload["gates"]:
        blocks = gate.get("blocks") or []
        rows.append(
            {
                "Gate ID": str(gate["id"]),
                "Category": str(gate["category"]),
                "Phase": str(gate["phase"]),
                "Actor": str(gate["actor"]),
                "Blocks": ", ".join(str(item) for item in blocks),
                "Locked": "true" if gate.get("locked") else "false",
            }
        )
    return rows


def render_gate_table_markdown() -> str:
    """Sync helper: the Markdown table that matches human_gates.yaml."""
    lines = [
        "| " + " | ".join(GATE_TABLE_HEADER) + " |",
        "|" + "---|" * len(GATE_TABLE_HEADER),
    ]
    for row in _yaml_gate_rows():
        cells = [f"`{row['Gate ID']}`"] + [row[name] for name in GATE_TABLE_HEADER[1:]]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def test_guide_exists_and_is_linked_from_routers() -> None:
    assert GUIDE_PATH.is_file()
    assert "docs/tax/TAX_PREP_WORKFLOW.md" in _read("README.md")
    assert "docs/tax/TAX_PREP_WORKFLOW.md" in _read("CLAUDE.md")
    assert "tax/TAX_PREP_WORKFLOW.md" in _read("docs/README.md")


def test_guide_relative_links_resolve() -> None:
    text = _guide()
    targets = [match.group(1) for match in _LINK_RE.finditer(text)]
    assert targets, "guide should link to related docs"
    for target in targets:
        if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith("#"):
            continue
        path_part = target.split("#", 1)[0]
        resolved = (GUIDE_PATH.parent / path_part).resolve()
        assert resolved.exists(), f"broken link in {GUIDE_RELATIVE}: {target}"


def test_guide_documents_all_ten_phases() -> None:
    text = _guide()
    for index, key in enumerate(PHASE_KEYS):
        heading = re.search(rf"^### Phase {index} — {key}$", text, re.MULTILINE)
        assert heading is not None, f"missing heading for Phase {index} ({key})"
    assert "Phase 10" not in text


def test_guide_documents_boundary_and_plaid_limits() -> None:
    text = _guide()
    assert "## Readiness-vs-Prep Boundary" in text
    assert "biz tax" in text
    assert "tax filing-export --freeze" in text
    assert "entry_payload.v1.json" in text
    assert "do_not_enter[]" in text
    assert "coach_tax_readiness" in text
    for skill in ("tax_prep_assist", "tax_return_review", "tax_entry_freetaxusa"):
        assert skill in text
    for store in ("agent_artifacts", "tax_source_evidence", "tax_filing_snapshots"):
        assert store in text

    plaid = text.split("## What Plaid Cannot Do For Tax Prep", 1)[1].split("\n## ", 1)[0]
    assert "history window is fixed at initial link" in plaid
    assert "plaid coverage --year" in plaid
    assert "no 1099" in plaid.lower()
    assert "backfill" in plaid.lower()


def test_guide_commands_use_module_entrypoint() -> None:
    text = _guide()
    assert "python3 -m finance_cli tax filing-export" in text
    assert "python3 -m finance_cli setup check --profile tax" in text


_COMMAND_PREFIX = "python3 -m finance_cli "
_PLACEHOLDER_VALUES = {
    "<Y>": "2025",
    "<YYYY-MM-DD>": "2025-03-01",
    "<PLAN_HASH>": "sha256:" + "0" * 64,
    "<PRIOR_Y>": "2024",
    "<AMOUNT_CENTS>": "50000",
    "<TAX_YEAR>": "2025",
}


def _guide_command_lines(text: str) -> list[str]:
    """Every `python3 -m finance_cli ...` command in the guide: fenced lines and inline code spans."""
    lines: list[str] = []
    for block in re.findall(r"```[^\n]*\n(.*?)```", text, re.DOTALL):
        lines.extend(line.strip() for line in block.splitlines() if line.strip().startswith(_COMMAND_PREFIX))
    unfenced = re.sub(r"```[^\n]*\n.*?```", "", text, flags=re.DOTALL)
    lines.extend(span.strip() for span in re.findall(r"`([^`\n]+)`", unfenced) if span.strip().startswith(_COMMAND_PREFIX))
    return lines


def _fill_placeholders(line: str) -> str:
    for placeholder, value in _PLACEHOLDER_VALUES.items():
        line = line.replace(placeholder, value)
    return re.sub(r"<[^<>]+>", "x", line)


def test_every_guide_command_parses_against_the_cli() -> None:
    from finance_cli.__main__ import CLIParseError, build_parser

    parser = build_parser()
    lines = _guide_command_lines(_guide())
    assert len(lines) > 50, "guide commands not found"
    failures: list[str] = []
    for line in lines:
        argv = shlex.split(_fill_placeholders(line))[len(shlex.split(_COMMAND_PREFIX)):]
        if argv == ["..."]:
            continue  # the intro's "run every command as python3 -m finance_cli ..."
        try:
            parser.parse_args(argv)
        except CLIParseError as exc:
            failures.append(f"{line}\n    {exc}")
        except SystemExit as exc:
            if exc.code not in (0, None):
                failures.append(line)
    assert not failures, "guide commands that do not parse:\n" + "\n".join(failures)


def test_human_gates_table_lists_canonical_gates() -> None:
    rows = _gate_table_rows(_guide())
    assert tuple(row["Gate ID"] for row in rows) == CANONICAL_GATE_IDS
    for row in rows:
        assert row["Locked"] in {"true", "false"}


@pytest.mark.skipif(not HUMAN_GATES_PATH.exists(), reason="human_gates.yaml not landed yet")
def test_human_gates_table_matches_human_gates_yaml() -> None:
    guide_rows = {row["Gate ID"]: row for row in _gate_table_rows(_guide())}
    yaml_rows = {row["Gate ID"]: row for row in _yaml_gate_rows()}
    assert set(yaml_rows) == set(guide_rows), (
        "guide gate ids differ from human_gates.yaml; sync with render_gate_table_markdown()"
    )
    for gate_id, yaml_row in yaml_rows.items():
        assert guide_rows[gate_id] == yaml_row, (
            f"{gate_id} differs from human_gates.yaml; sync with render_gate_table_markdown():\n"
            f"{render_gate_table_markdown()}"
        )


def test_planning_todo_points_to_guide_not_legacy_dogfood_block() -> None:
    todo = _read("docs/planning/TODO.md")
    assert "../tax/TAX_PREP_WORKFLOW.md" in todo
    assert "Founder 2025 Return" not in todo
    assert "BROWSER-AUTOMATION-FREETAXUSA" not in todo
    assert "Playwright MCP" not in todo
