"""W1/W5/W14/W21/W22: structure tests for the tax skills, the canonical stage list, and their registries.

The orchestrator skill's Phase 0-9 headings must equal the stage keys of
``finance_cli/data/workflows/tax_prep.yaml`` (canonical stage *list*). Stage *state* is projected by
``agent job *`` from the library TaskRegistry journal, so nothing here asserts a finance job-state table.
"""

from __future__ import annotations

import ast
import functools
import re
from pathlib import Path

import pytest
import yaml

from finance_cli.__main__ import build_parser
from finance_cli.skills import SKILL_FILES, load_skill, parse_skill_file

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS_DIR = REPO_ROOT / "docs" / "skills"
TAX_DATA = REPO_ROOT / "finance_cli" / "data" / "tax"
WORKFLOW_PATH = REPO_ROOT / "finance_cli" / "data" / "workflows" / "tax_prep.yaml"
HUMAN_GATES_PATH = TAX_DATA / "human_gates.yaml"
MCP_SERVER = REPO_ROOT / "finance_cli" / "mcp_server.py"

TAX_SKILLS = {
    "tax_prep_assist": SKILLS_DIR / "TAX_PREP_ASSIST_SKILL.md",
    "tax_return_review": SKILLS_DIR / "TAX_RETURN_REVIEW_SKILL.md",
    "tax_entry_freetaxusa": SKILLS_DIR / "TAX_ENTRY_FREETAXUSA_SKILL.md",
}
STAGE_KEYS = (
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
IPHONE_DOC_REL = "docs/skills/references/IPHONE_MIRRORING_RECIPE.md"
EXPECTED_D_IDS = frozenset(f"D{n}" for n in range(1, 13))
EXPECTED_A_IDS = frozenset(f"A{n}" for n in range(1, 11))
HUMAN_ONLY_TITLES = (
    "Personal Information Summary",
    "Your Dependents and Qualifying Children",
    "Filing Status",
    "Order Summary / Method of Payment",
    "Order Payment",
    "Prior Year AGI",
)

_SPAN_RE = re.compile(r"`([^`\n]+)`")
_FENCE_RE = re.compile(r"```[^\n]*\n(.*?)```", re.DOTALL)
_TOOL_CALL_RE = re.compile(r"\b([a-z][a-z0-9]*(?:_[a-z0-9]+)+)\(")
_GET_SKILL_RE = re.compile(r"""get_skill\(\s*["']([A-Za-z0-9_]+)["']""")
_PLACEHOLDER_START = ("-", "<", "{", "$", "[", '"', "'", "(", "~", "/", ".")


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _body(path: Path) -> str:
    """Skill text without the YAML frontmatter."""
    text = _text(path)
    assert text.startswith("---\n"), path
    return text.split("\n---\n", 1)[1]


@functools.lru_cache(maxsize=1)
def _parser():
    return build_parser()


def _subparsers(parser) -> dict:
    for action in parser._actions:  # noqa: SLF001 - argparse has no public tree API
        choices = getattr(action, "choices", None)
        if isinstance(choices, dict) and hasattr(action, "_name_parser_map"):
            return choices
    return {}


def _resolve_command(tokens: list[str]) -> str | None:
    """Return None when ``tokens`` name a real command path, else a message naming the failing token."""
    parser = _parser()
    path: list[str] = []
    for token in tokens:
        children = _subparsers(parser)
        if not children:
            if token.startswith(_PLACEHOLDER_START) or any(ch in token for ch in "|*=<>"):
                return None
            has_positionals = any(not getattr(a, "option_strings", None) for a in parser._actions)
            if not has_positionals:
                return f"unexpected positional token {token!r} after leaf {' '.join(path)!r}"
            return None
        if token.startswith(_PLACEHOLDER_START) or any(ch in token for ch in "|*=<>"):
            return None
        if token not in children:
            return f"unknown command {' '.join([*path, token])!r}"
        parser = children[token]
        path.append(token)
    return None


def _top_level_commands() -> set[str]:
    return set(_subparsers(_parser()))


def _candidate_command_strings(text: str) -> list[str]:
    spans = list(_SPAN_RE.findall(re.sub(_FENCE_RE, "", text)))
    for block in _FENCE_RE.findall(text):
        spans.extend(line.strip() for line in block.splitlines())
    prefixed: list[str] = []
    for span in spans:
        span = span.strip().lstrip("$ ").strip()
        for prefix in ("python3 -m finance_cli ", "finance_cli "):
            if span.startswith(prefix):
                span = span[len(prefix):]
        prefixed.append(span)
    return prefixed


def _referenced_cli_commands(text: str) -> list[list[str]]:
    tops = _top_level_commands()
    commands: list[list[str]] = []
    for span in _candidate_command_strings(text):
        tokens = span.split()
        if len(tokens) >= 2 and tokens[0] in tops and not tokens[1].startswith(_PLACEHOLDER_START):
            commands.append(tokens)
    return commands


@functools.lru_cache(maxsize=1)
def _mcp_tool_names() -> frozenset[str]:
    tree = ast.parse(_text(MCP_SERVER))
    return frozenset(node.name for node in tree.body if isinstance(node, ast.FunctionDef))


def _human_gate_ids() -> set[str]:
    assert HUMAN_GATES_PATH.is_file(), "finance_cli/data/tax/human_gates.yaml must exist (W16)"
    data = yaml.safe_load(_text(HUMAN_GATES_PATH))
    return {gate["id"] for gate in data["gates"]}


def _workflow() -> dict:
    return yaml.safe_load(_text(WORKFLOW_PATH))


def _h2_headings(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith("## ")]


# ---------------------------------------------------------------------------
# Registry and frontmatter
# ---------------------------------------------------------------------------


def test_tax_skills_registered_and_non_activatable() -> None:
    from finance_cli.skill_constants import NON_ACTIVATABLE_SKILLS, VALID_SKILLS

    for name, path in TAX_SKILLS.items():
        assert SKILL_FILES[name] == path.name
        assert name in NON_ACTIVATABLE_SKILLS
        assert name in VALID_SKILLS
        assert path.is_file()


@pytest.mark.parametrize(
    ("name", "interactive", "timeout"),
    [
        ("tax_prep_assist", True, 86400),
        ("tax_return_review", False, 3600),
        ("tax_entry_freetaxusa", True, 14400),
    ],
)
def test_skill_frontmatter_parses(name: str, interactive: bool, timeout: int) -> None:
    profile = parse_skill_file(TAX_SKILLS[name])
    assert profile.name == name
    assert profile.version == "0.1"
    # A tax-prep turn is bounded like every chat turn (`GatewaySettings.max_turns`, the spend ceiling); a skill's
    # own `max_turns:` would be read by nothing.
    assert "max_turns" not in (profile.metadata or {})
    assert profile.interactive is interactive
    assert profile.persist_state is True
    assert profile.timeout == timeout
    assert not profile.tool_packs
    assert profile.system_prompt.startswith("# (SK-H1)")


def test_get_skill_returns_tax_prep_assist_content() -> None:
    result = load_skill("tax_prep_assist")
    assert result["summary"]["skill"] == "tax_prep_assist"
    assert "(SK-H1) Tax Prep Assist" in result["data"]["content"]


# ---------------------------------------------------------------------------
# Canonical stage list <-> orchestrator phases
# ---------------------------------------------------------------------------


def test_workflow_yaml_stage_list_shape() -> None:
    workflow = _workflow()
    assert workflow["version"] == 1
    assert workflow["workflow"] == "tax_prep"
    stages = workflow["stages"]
    assert tuple(stage["key"] for stage in stages) == STAGE_KEYS
    assert [stage["phase_number"] for stage in stages] == list(range(10))
    for stage in stages:
        assert str(stage["title"]).strip(), stage["key"]
        assert isinstance(stage["gates"], list)
        assert isinstance(stage["commands"], list) and stage["commands"], stage["key"]
    # Stage state is a library-journal projection, never a finance table or YAML field.
    assert "state" not in {key for stage in stages for key in stage}


def test_workflow_yaml_gates_exist_in_human_gates_and_cover_all_nine() -> None:
    known = _human_gate_ids()
    referenced = {gate for stage in _workflow()["stages"] for gate in stage["gates"]}
    assert referenced <= known, sorted(referenced - known)
    assert set(CANONICAL_GATE_IDS) <= known
    assert referenced == set(CANONICAL_GATE_IDS)


def test_workflow_yaml_commands_resolve_in_parser_tree() -> None:
    for stage in _workflow()["stages"]:
        for command in stage["commands"]:
            problem = _resolve_command(command.split())
            assert problem is None, f"{stage['key']}: {command}: {problem}"


def test_orchestrator_phase_headings_equal_workflow_stage_keys() -> None:
    body = _body(TAX_SKILLS["tax_prep_assist"])
    phases = re.findall(r"^## \(SK-H2\) Phase (\d+) — ([a-z_]+)\s*$", body, re.MULTILINE)
    assert [(int(number), key) for number, key in phases] == list(enumerate(STAGE_KEYS))
    assert [stage["key"] for stage in _workflow()["stages"]] == [key for _, key in phases]
    for key in STAGE_KEYS:
        assert f"State key: `{key}`." in body


def test_orchestrator_outline_headings_present() -> None:
    body = _body(TAX_SKILLS["tax_prep_assist"])
    assert re.search(r"^# \(SK-H1\) Tax Prep Assist\s*$", body, re.MULTILINE)
    headings = _h2_headings(body)
    for label in (
        "Operating Rules",
        "Human Gates",
        "Automation-hostility",
        "Appendix A — Driver Brief Template",
        "Appendix B — Question-Response Reply Contract",
        "Appendix C — Subagent Report Header",
    ):
        assert f"## (SK-H2) {label}" in headings, label
    assert all(heading.startswith("## (SK-H2) ") for heading in headings)


def test_orchestrator_has_rules_r1_to_r12_and_skill_health_rule() -> None:
    body = _body(TAX_SKILLS["tax_prep_assist"])
    for number in range(1, 13):
        assert re.search(rf"^- \*\*R{number} ", body, re.MULTILINE), f"R{number}"
    assert "ApprovalPark" in body and "ledger_mutation_approval" in body
    assert "runner settlement" in body
    # W21 skill health: probe the filesystem, ignore memory, no unrelated docs skills.
    assert "setup check --profile tax" in body
    assert "memory notes" in body
    assert "never install unrelated docs skills" in body.lower()
    assert "Stripe docs skills" in body


def test_orchestrator_appendix_c_report_header() -> None:
    body = _body(TAX_SKILLS["tax_prep_assist"])
    appendix = body.split("## (SK-H2) Appendix C", 1)[1]
    assert "STATUS: acquired|auth_blocked|partial|failed|stale" in appendix
    assert "AS_OF: <last tool-call id or ISO time>" in appendix
    assert "FILES: <n> verified" in appendix
    assert "R12 runner-settlement rule" in appendix


def test_orchestrator_references_data_files_and_iphone_recipe() -> None:
    text = _text(TAX_SKILLS["tax_prep_assist"])
    for relative in (
        "finance_cli/data/tax/human_gates.yaml",
        "finance_cli/data/tax/hostility_register.yaml",
        "finance_cli/data/tax/fetch_recipes.yaml",
        "finance_cli/data/workflows/tax_prep.yaml",
        "finance_cli/data/tax/driver_brief.md.tmpl",
        IPHONE_DOC_REL,
    ):
        assert relative in text, relative
        assert (REPO_ROOT / relative).exists(), relative
    assert "ApprovalPark" in text


# ---------------------------------------------------------------------------
# References resolve (all three skills)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(TAX_SKILLS))
def test_get_skill_references_exist(name: str) -> None:
    text = _text(TAX_SKILLS[name])
    for key in _GET_SKILL_RE.findall(text):
        assert key in SKILL_FILES, f"{name}: get_skill({key!r}) is not in SKILL_FILES"


@pytest.mark.parametrize("name", sorted(TAX_SKILLS))
def test_cli_commands_named_in_skill_exist_in_parser_tree(name: str) -> None:
    text = _text(TAX_SKILLS[name])
    commands = _referenced_cli_commands(text)
    assert commands, f"{name}: no CLI commands found to validate"
    for tokens in commands:
        problem = _resolve_command(tokens)
        assert problem is None, f"{name}: {' '.join(tokens)}: {problem}"


@pytest.mark.parametrize("name", sorted(TAX_SKILLS))
def test_tool_calls_named_in_skill_exist_in_registry(name: str) -> None:
    text = _text(TAX_SKILLS[name])
    names = {match for span in _SPAN_RE.findall(text) for match in _TOOL_CALL_RE.findall(span)}
    for tool in sorted(names):
        assert tool in _mcp_tool_names(), f"{name}: tool call {tool}(...) is not a registered MCP tool"


def test_orchestrator_gate_ids_exist_in_human_gates() -> None:
    body = _body(TAX_SKILLS["tax_prep_assist"])
    known = _human_gate_ids()
    for gate in CANONICAL_GATE_IDS:
        assert f"`{gate}`" in body, gate
        assert gate in known, gate
    section = body.split("## (SK-H2) Human Gates", 1)[1].split("## (SK-H2) Automation-hostility", 1)[0]
    listed = set(re.findall(r"^- `([a-z_]+)`:", section, re.MULTILINE))
    assert listed == set(CANONICAL_GATE_IDS)
    # Any other gate id mentioned inline must be a real gate.
    for token in re.findall(r"gates? `([a-z_]+)`", body):
        assert token in known, token


@pytest.mark.parametrize("name", sorted(TAX_SKILLS))
def test_no_statutory_threshold_literals_in_skill_prose(name: str) -> None:
    body = _body(TAX_SKILLS[name])
    assert not re.search(r"\$\s*\d", body), "dollar literal"
    assert not re.search(r"\d\s*%", body), "percent literal"
    assert not re.search(r"\b\d{1,3}(?:,\d{3})+\b", body), "grouped number"
    for number in re.findall(r"\b\d{4,}\b", body):
        assert re.fullmatch(r"20\d\d|1040|1099|1256|4952|5498|6781|8829|8949", number), f"{name}: long numeric literal {number}"
    # Year tables are consulted, not typed.
    assert not re.search(r"standard deduction of", body, re.IGNORECASE)


# ---------------------------------------------------------------------------
# tax_return_review
# ---------------------------------------------------------------------------


def _checklist_ids() -> set[str]:
    path = TAX_DATA / "review_checklist.yaml"
    assert path.is_file(), "finance_cli/data/tax/review_checklist.yaml must exist (W4)"
    text = _text(path)
    found: set[str] = set()

    def walk(node) -> None:
        if isinstance(node, dict):
            value = node.get("id")
            if isinstance(value, str) and re.fullmatch(r"[AD]\d{1,2}", value):
                found.add(value)
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(yaml.safe_load(text))
    return found or set(re.findall(r"\b[AD]\d{1,2}\b", text))


def test_reviewer_skill_checks_match_review_checklist_one_to_one() -> None:
    body = _body(TAX_SKILLS["tax_return_review"])
    skill_d = set(re.findall(r"^- (D\d{1,2}):", body, re.MULTILINE))
    skill_a = set(re.findall(r"^- (A\d{1,2}):", body, re.MULTILINE))
    assert skill_d == EXPECTED_D_IDS
    assert skill_a == EXPECTED_A_IDS
    assert _checklist_ids() == EXPECTED_D_IDS | EXPECTED_A_IDS == skill_d | skill_a


def test_reviewer_skill_covers_state_checklist_and_verdict_schema() -> None:
    text = _text(TAX_SKILLS["tax_return_review"])
    assert (TAX_DATA / "state_checklists" / "NY.yaml").is_file()
    assert "finance_cli/data/tax/state_checklists/NY.yaml" in text
    assert "finance_cli/data/tax/review_checklist.yaml" in text
    assert (TAX_DATA / "verdict.schema.json").is_file()
    assert "finance_cli/data/tax/verdict.schema.json" in text
    assert '"schema_version": 1' in text
    for key in ("snapshot_sha256", "entry_readback_sha256", "findings", "not_performed", "summary_plain"):
        assert key in text, key


def test_reviewer_skill_distinctness_and_honesty_rules() -> None:
    body = _body(TAX_SKILLS["tax_return_review"])
    for phrase in (
        "(provider, model_id)",
        "hank.judge",
        "tax_review_judge",
        "distinctness: enforced",
        "distinctness: attested",
        "review.require_distinct_model",
        "`not_performed`",
        "Sampling Plan",
        "Evidence Rules",
        'mode: "deterministic"',
        "GO_WITH_CONDITIONS",
    ):
        assert phrase in body, phrase


# ---------------------------------------------------------------------------
# tax_entry_freetaxusa
# ---------------------------------------------------------------------------


def test_entry_skill_uses_omp_browser_vocabulary_and_state_machine() -> None:
    text = _text(TAX_SKILLS["tax_entry_freetaxusa"])
    for phrase in (
        "browser.open({name: 'freetaxusa', headed: true, persist: true, allowed_domains: ['*.freetaxusa.com']})",
        "tab.observe()",
        "tab.id(n).click()",
        "tab.title()",
        "tab.fill(",
        "tab.select(",
        "tab.check(",
        "tab.screenshot({fullPage: true})",
        "tab.text()",
        "tab.uploadFile(",
        "FreeTaxUSA® -- ",
        "finance_cli/data/tax/entry_payload.v1.json",
        "finance_cli/data/tax/ftu_screens.yaml",
        "entry_readback",
        "tax entry verify",
        "~/tax-prep/<year>/entry/readback.json",
    ):
        assert phrase in text, phrase
    lowered = text.lower()
    for banned in ("playwright", "page.goto", "browser_navigate", "page.click"):
        assert banned not in lowered, banned
    assert (TAX_DATA / "entry_payload.v1.json").is_file()
    assert (TAX_DATA / "ftu_screens.yaml").is_file()


def test_entry_skill_has_all_eleven_quirks() -> None:
    body = _body(TAX_SKILLS["tax_entry_freetaxusa"])
    section = body.split("## (SK-H2) Quirks", 1)[1].split("## (SK-H2) Readback Output", 1)[0]
    numbers = [int(n) for n in re.findall(r"^(\d+)\. \*\*", section, re.MULTILINE)]
    assert numbers == list(range(1, 12))
    for phrase in ("nol_carryforward", "Add Another Expense", "whole_dollar", "tax_payments", "isChecked", "pre-checked"):
        assert phrase in section, phrase


def test_entry_skill_hard_stops_before_checkout_and_marks_human_only_titles() -> None:
    body = _body(TAX_SKILLS["tax_entry_freetaxusa"])
    stop = body.split("## (SK-H2) Hard Stop Before Checkout", 1)[1].split("## (SK-H2) Quirks", 1)[0]
    assert "Stop before `Order Summary / Method of Payment` and before `Order Payment`" in stop
    for title in HUMAN_ONLY_TITLES:
        assert title in body, title
    screens = _text(TAX_DATA / "ftu_screens.yaml")
    for title in HUMAN_ONLY_TITLES:
        assert title in screens, f"ftu_screens.yaml is missing human-only title {title!r}"


# ---------------------------------------------------------------------------
# get_workflow index, package pointer, packaged copy
# ---------------------------------------------------------------------------


def test_agent_workflows_has_tax_prep_section_and_copy_is_byte_identical() -> None:
    docs_copy = REPO_ROOT / "docs" / "AGENT_WORKFLOWS.md"
    data_copy = REPO_ROOT / "finance_cli" / "data" / "AGENT_WORKFLOWS.md"
    assert docs_copy.read_bytes() == data_copy.read_bytes()
    text = _text(docs_copy)
    assert "\n## Tax Preparation (Self-Prep)\n" in text
    section = text.split("\n## Tax Preparation (Self-Prep)\n", 1)[1].split("\n## ", 1)[0]
    assert "get_skill('tax_prep_assist')" in section
    assert "setup_check(profile='tax', year=<tax year>, probe=True)" in section
    assert "TODO.md" not in section and "--year 2025" not in section
    assert "docs/tax/TAX_PREP_WORKFLOW.md" in section


def test_get_workflow_serves_tax_prep() -> None:
    from finance_cli.mcp_server import _WORKFLOW_SECTIONS, get_workflow

    assert _WORKFLOW_SECTIONS["tax_prep"] == "Tax Preparation (Self-Prep)"
    result = get_workflow("tax_prep")
    assert result["data"]["name"] == "tax_prep"
    assert result["summary"]["title"] == "Tax Preparation (Self-Prep)"
    assert "tax_prep_assist" in result["data"]["content"]
    assert "tax_prep" in (get_workflow.__doc__ or "")


def test_cashnerd_mcp_package_pointer_skill() -> None:
    pointer = REPO_ROOT / "packages" / "cashnerd-mcp" / "skills" / "cashnerd-tax-prep" / "SKILL.md"
    text = _text(pointer)
    assert text.startswith("---\nname: cashnerd-tax-prep\n")
    assert len(text.splitlines()) <= 15
    assert "get_skill('tax_prep_assist')" in text
    assert "setup_check(profile='tax')" in text
    for key in _GET_SKILL_RE.findall(text):
        assert key in SKILL_FILES


def test_resolve_command_rejects_extra_positional_token_after_leaf() -> None:
    assert _resolve_command(["tax", "review", "item", "add"]) is not None
    assert _resolve_command(["tax", "review", "item-add", "--kind", "user_question"]) is None
