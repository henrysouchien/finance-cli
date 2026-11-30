"""W17: deterministic driver-brief template and renderer.

Template-file tests read ``finance_cli/data/tax/driver_brief.md.tmpl`` directly. Renderer tests call
``finance_cli.tax_policy`` (pure ``render_driver_brief`` and DB-backed ``build_driver_brief``) and
``finance_cli.commands.tax_review_cmd.handle_driver_brief``; those import lazily so a missing wiring
fails the test that needs it rather than collection.

Contracts these tests pin (the wiring must match):

* ``tax_policy.DRIVER_BRIEF_FIELDS: frozenset[str]``
* ``tax_policy.render_driver_brief(*, source, hostility, recipe, institution_slug, baseline, tab,
  job_id=None) -> str`` (pure; ``str.format_map`` over the template)
* ``tax_policy.build_driver_brief(conn, *, source_id, tab, year=None) -> dict`` with keys
  ``brief``, ``source_id``, ``tab``, ``tax_year``, ``access_mode``, ``missing_months``
* ``tax_review_cmd.handle_driver_brief(args, conn) -> {"data": <build_driver_brief dict>, "summary": {...}}``
  where ``args`` carries ``source``, ``tab`` and optional ``year``; read-only.
"""

from __future__ import annotations

import importlib
import re
import string
from argparse import Namespace
from pathlib import Path

import pytest
import yaml

from finance_cli import tax_sources
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_PATH = ROOT / "finance_cli" / "data" / "tax" / "driver_brief.md.tmpl"
RECIPES_PATH = ROOT / "finance_cli" / "data" / "tax" / "fetch_recipes.yaml"
IPHONE_DOC = "docs/skills/references/IPHONE_MIRRORING_RECIPE.md"
YEAR = 2025

EXPECTED_FIELDS = frozenset(
    {
        "institution_label",
        "source_id",
        "tax_year",
        "source_kind",
        "source_role",
        "profile_label",
        "tab_name",
        "login_probe_url",
        "login_probe_selector",
        "never_actions",
        "attestation_policy",
        "interstitial_policy",
        "access_mode",
        "idle_timeout_min",
        "hazards",
        "techniques",
        "fetch_recipe_summary",
        "fetch_recipe_doc",
        "institution_slug",
        "missing_months",
        "books_baseline",
        "job_id_placeholder",
    }
)

# Names that must never appear in the shared template: the recipe slugs/aliases plus other issuers.
EXTRA_INSTITUTION_NAMES = (
    "chase", "bank of america", "bofa", "amex", "american express", "citi", "citibank", "barclays",
    "apple card", "paypal", "venmo", "schwab", "stripe", "merrill", "ibkr", "interactive brokers",
    "wells fargo", "capital one", "discover", "fidelity", "vanguard", "robinhood", "coinbase",
    "synchrony", "freetaxusa", "turbotax", "plaid",
)


def _template() -> str:
    return TEMPLATE_PATH.read_text(encoding="utf-8")


def _fields(template: str) -> set[str]:
    return {name for _, name, _, _ in string.Formatter().parse(template) if name}


def _sample_context(**overrides: str) -> dict[str, str]:
    context = {
        "institution_label": "Example Bank",
        "source_id": "src_example",
        "tax_year": "2025",
        "source_kind": "bank",
        "source_role": "business",
        "profile_label": "ops",
        "tab_name": "example_ops",
        "login_probe_url": "https://example.invalid/dashboard",
        "login_probe_selector": "a[href*='logout']",
        "never_actions": "money_movement, settings",
        "attestation_policy": "stop",
        "interstitial_policy": "stop_and_report",
        "access_mode": "managed",
        "idle_timeout_min": "10",
        "hazards": "step_up_reauth",
        "techniques": "click_download, inpage_fetch",
        "fetch_recipe_summary": "click_download then inpage_fetch",
        "fetch_recipe_doc": "finance_cli/data/tax/fetch_recipes.yaml",
        "institution_slug": "examplebank",
        "missing_months": "2025-04, 2025-05",
        "books_baseline": "2025-01: 41 rows",
        "job_id_placeholder": "<job_id>",
    }
    context.update(overrides)
    assert set(context) == EXPECTED_FIELDS
    return context


def _render_template(**overrides: str) -> str:
    return _template().format_map(_sample_context(**overrides))


def _blocks(rendered: str) -> dict[int, str]:
    parts = re.split(r"^## (\d)\. ", rendered, flags=re.MULTILINE)
    return {int(parts[i]): parts[i + 1] for i in range(1, len(parts), 2)}


def _institution_names() -> set[str]:
    data = yaml.safe_load(RECIPES_PATH.read_text(encoding="utf-8"))
    names = set(EXTRA_INSTITUTION_NAMES)
    for slug, recipe in data["recipes"].items():
        names.add(slug.replace("_", " "))
        names.update(recipe.get("aliases", []))
    return names


# ---------------------------------------------------------------------------
# Template file
# ---------------------------------------------------------------------------


def test_template_exists_with_seven_ordered_blocks() -> None:
    rendered = _render_template()
    assert sorted(_blocks(rendered)) == [1, 2, 3, 4, 5, 6, 7]
    numbers = [int(n) for n in re.findall(r"^## (\d)\. ", rendered, flags=re.MULTILINE)]
    assert numbers == [1, 2, 3, 4, 5, 6, 7]


def test_template_placeholders_are_exactly_the_documented_fields() -> None:
    assert _fields(_template()) == EXPECTED_FIELDS


def test_template_renders_with_no_unresolved_placeholders() -> None:
    rendered = _render_template()
    # Literal braces survive, but no documented placeholder is left unrendered (the slug also
    # appears literally in the naming pattern).
    leftovers = {name for name in EXPECTED_FIELDS if "{" + name + "}" in rendered}
    assert leftovers <= {"institution_slug"}
    assert "{institution_slug}_{last4}_{kind}_{year}[_{month}]" in rendered
    assert "fetch(url, {credentials: 'include'})" in rendered


def test_template_has_zero_hardcoded_institution_names() -> None:
    lowered = _template().lower()
    found = sorted(name for name in _institution_names() if re.search(rf"(?<![a-z0-9]){re.escape(name)}(?![a-z0-9])", lowered))
    assert found == []


def test_template_never_references_a_finance_job_table() -> None:
    assert "agent_jobs" not in _template()


def test_block1_role_named_tab_and_auth_stop() -> None:
    block = _blocks(_render_template())[1]
    assert 'browser.tab("example_ops")' in block
    assert "One worker owns one institution/profile/tab" in block
    assert "auth_blocked" in block
    assert "not_logged_in" in block
    assert "https://example.invalid/dashboard" in block and "a[href*='logout']" in block


def test_block2_hard_rules() -> None:
    block = _blocks(_render_template())[2]
    lowered = block.lower()
    assert "no credentials" in lowered
    assert "no money movement" in lowered and "money_movement, settings" in block
    assert "no attestations" in lowered and "`stop`" in block
    assert "stop_and_report" in block
    assert re.search(r">= 2", block)
    assert "auth_blocked" in block and "partial" in block


def test_block3_download_recipe_timeout_fetch_and_magic_bytes() -> None:
    rendered = _render_template()
    block = _blocks(rendered)[3]
    assert "waitForDownload" in block
    assert "timeout <= 25000" in block
    assert "fetch(url, {credentials: 'include'})" in block
    assert "base64" in block
    assert "%PDF-" in block
    assert "> 5 KB" in block and "5120" in block
    # No brief text may grant a download timeout above the observed 29 s cap.
    for value in re.findall(r"timeout\D{0,8}(\d+)", rendered):
        assert int(value) <= 25000


def test_block4_quirks_access_mode_and_recipe_links() -> None:
    block = _blocks(_render_template())[4]
    assert "`managed`" in block
    assert "Idle timeout (minutes): 10" in block
    assert "step_up_reauth" in block
    assert "click_download, inpage_fetch" in block
    assert "finance_cli/data/tax/fetch_recipes.yaml" in block
    assert IPHONE_DOC in block


def test_block5_file_naming_and_manifest_rows() -> None:
    block = _blocks(_render_template())[5]
    assert "{institution_slug}_{last4}_{kind}_{year}[_{month}]" in block
    assert "stmt|activity|1099|annual" in block
    for field in ("url_class", "method", "technique", "native", "rows", "sha256"):
        assert f"`{field}`" in block
    assert "click_download|inpage_fetch|url_replay|dom_scrape" in block
    assert "agent artifact put" in block
    assert "agent_artifacts" in block


def test_block6_acceptance_missing_months_none_and_baseline() -> None:
    block = _blocks(_render_template())[6]
    assert "2025-04, 2025-05" in block
    assert "`NONE`" in block
    assert "portal availability != issuer certification" in block
    assert "2025-01: 41 rows" in block


def test_block7_report_header_and_parked_job_path() -> None:
    block = _blocks(_render_template(job_id_placeholder="job-abc"))[7]
    assert "STATUS: acquired|auth_blocked|partial|failed|stale" in block
    assert "AS_OF: <last tool-call id or ISO time>" in block
    assert "FILES: <n> verified" in block
    assert "agent://Main" in block and "do not loop" in block
    assert "browser_task" in block
    assert "finance_cli agent job show --job-id job-abc" in block
    assert "finance_cli agent job continue --job-id job-abc --commit --reason" in block


# ---------------------------------------------------------------------------
# Renderer (tax_policy / tax_review_cmd)
# ---------------------------------------------------------------------------


def _tax_policy():
    return importlib.import_module("finance_cli.tax_policy")


def _hostility(**overrides):
    entry = {
        "site": "examplebank",
        "mode": "managed",
        "techniques": ["click_download", "inpage_fetch"],
        "hazards": ["step_up_reauth", "popup_viewer"],
        "idle_timeout_min": 10,
        "policy": {"attestations": "stop", "interstitial": "stop_and_report", "never": ["money_movement", "settings"]},
        "verified_on": "2026-10-15",
    }
    entry.update(overrides)
    return entry


def _source():
    return {
        "id": "src_example",
        "tax_year": YEAR,
        "institution": "Example Bank",
        "profile_label": "ops",
        "kind": "bank",
        "role": "business",
        "status": "active",
        "access_mode": "managed",
    }


def _baseline():
    months = [f"{YEAR}-{m:02d}" for m in range(1, 13)]
    return {
        "matrix": {
            **{month: "reconciled" for month in months[:3]},
            months[3]: "unknown",
            months[4]: "blocked:auth_failed",
            months[5]: "acquired",
            **{month: "requested" for month in months[6:9]},
            **{month: "unknown" for month in months[9:]},
        },
        "ledger_rows": {month: 40 + index for index, month in enumerate(months)},
        "expected_forms": {"1099-INT": "unknown"},
    }


def _recipe():
    return {
        "mode": "managed",
        "technique": "click_download",
        "fallback_techniques": ["inpage_fetch"],
        "login_probe": {"url": "https://example.invalid/dashboard", "selector": "a[href*='logout']"},
        "reference_doc": None,
        "verified_on": "2026-10-15",
    }


def _render(**overrides) -> str:
    kwargs = {
        "source": _source(),
        "hostility": _hostility(),
        "recipe": _recipe(),
        "institution_slug": "examplebank",
        "baseline": _baseline(),
        "tab": "example_ops",
    }
    kwargs.update(overrides)
    return _tax_policy().render_driver_brief(**kwargs)


def test_driver_brief_fields_constant_matches_template() -> None:
    assert _tax_policy().DRIVER_BRIEF_FIELDS == _fields(_template())


def test_render_is_deterministic_and_contains_all_seven_blocks() -> None:
    first = _render()
    assert first == _render()
    assert sorted(_blocks(first)) == [1, 2, 3, 4, 5, 6, 7]
    assert 'browser.tab("example_ops")' in first
    assert "Example Bank" in first and "src_example" in first


def test_render_projects_hostility_register_entry() -> None:
    brief = _render()
    block4 = _blocks(brief)[4]
    block2 = _blocks(brief)[2]
    assert "`managed`" in block4
    assert "Idle timeout (minutes): 10" in block4
    assert "step_up_reauth, popup_viewer" in block4
    assert "click_download, inpage_fetch" in block4
    assert "money_movement, settings" in block2
    assert "stop_and_report" in block2
    assert "{" + "hazards" + "}" not in brief


def test_render_missing_months_exclude_acquired_and_reconciled() -> None:
    block6 = _blocks(_render())[6]
    for month in ("2025-04", "2025-05", "2025-07", "2025-08", "2025-09", "2025-10", "2025-11", "2025-12"):
        assert month in block6.split("Months expected but not acquired for this source:")[1].split("\n")[0]
    missing_line = block6.split("Months expected but not acquired for this source:")[1].split("\n")[0]
    for month in ("2025-01", "2025-02", "2025-03", "2025-06"):
        assert month not in missing_line


def test_render_books_baseline_lists_ledger_rows_per_month() -> None:
    block6 = _blocks(_render())[6]
    assert "2025-01" in block6 and "40" in block6
    assert "2025-12" in block6 and "51" in block6


def test_render_all_months_acquired_states_no_missing_months() -> None:
    baseline = _baseline()
    baseline["matrix"] = {month: "reconciled" for month in baseline["matrix"]}
    block6 = _blocks(_render(baseline=baseline))[6]
    assert "Months expected but not acquired for this source: NONE." in block6


def test_render_recipe_reference_defaults_to_recipe_data_file() -> None:
    assert "`finance_cli/data/tax/fetch_recipes.yaml`" in _blocks(_render(recipe=None))[4]


def test_render_phone_mirror_recipe_links_iphone_doc() -> None:
    recipe = {**_recipe(), "mode": "phone_mirror", "technique": "iphone_mirroring_files_icloud", "reference_doc": IPHONE_DOC}
    brief = _render(recipe=recipe, hostility=_hostility(mode="phone_mirror"))
    assert f"`{IPHONE_DOC}`" in _blocks(brief)[4]
    assert "`phone_mirror`" in _blocks(brief)[4]


def test_render_unknown_idle_timeout_is_explicit() -> None:
    assert "Idle timeout (minutes): unknown" in _blocks(_render(hostility=_hostility(idle_timeout_min=None)))[4]


def test_render_job_id_placeholder_and_explicit_job_id() -> None:
    assert "agent job show --job-id <job_id>" in _blocks(_render())[7]
    assert "agent job show --job-id job-42" in _blocks(_render(job_id="job-42"))[7]


def test_render_contains_no_credentials_or_secrets() -> None:
    brief = _render()
    assert not re.search(r"(?i)\bpassword\s*[:=]\s*\S", brief)
    assert not re.search(r"\b(?:sk|rk|pk)_(?:live|test)_\w+", brief)


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _add_source(conn, **overrides) -> str:
    values = {
        "year": YEAR,
        "kind": "bank",
        "institution": "Chase",
        "profile_label": "biz",
        "role": "business",
        "access_mode": "managed",
        "expect": None,
        "opened_on": None,
        "closed_on": None,
        "notes": None,
        "dry_run": False,
    }
    values.update(overrides)
    return tax_sources.handle_sources_add(Namespace(**values), conn)["data"]["source_id"]


def _mark_acquired(conn, source_id: str, period: str) -> None:
    tax_sources.handle_sources_mark(
        Namespace(
            year=YEAR, source=source_id, account=None, kind="statement_month", period=period, state="acquired",
            artifact_sha256=None, reconcile_method=None, detail_json=None, statement=None, reason="test", commit=True,
        ),
        conn,
    )


def _row_counts(conn) -> dict[str, int]:
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()]
    return {name: conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in tables}


def test_build_driver_brief_over_seeded_source(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        for month in ("2025-01", "2025-02", "2025-03"):
            _mark_acquired(conn, source_id, month)
        result = _tax_policy().build_driver_brief(conn, source_id=source_id, tab="chase_biz", year=YEAR)

    assert result["source_id"] == source_id
    assert result["tab"] == "chase_biz"
    assert result["tax_year"] == YEAR
    assert result["access_mode"] == "managed"
    assert result["missing_months"] == [f"{YEAR}-{m:02d}" for m in range(4, 13)]
    brief = result["brief"]
    assert sorted(_blocks(brief)) == [1, 2, 3, 4, 5, 6, 7]
    assert 'browser.tab("chase_biz")' in brief
    assert source_id in brief
    assert "Months expected but not acquired" in brief
    assert "STATUS: acquired|auth_blocked|partial|failed|stale" in brief


def test_build_driver_brief_uses_register_policy_for_the_site(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        brief = _tax_policy().build_driver_brief(conn, source_id=source_id, tab="chase_biz", year=YEAR)["brief"]
    assert "stop_and_report" in _blocks(brief)[2]
    assert "waitForDownload" in _blocks(brief)[3]


def test_build_driver_brief_unknown_source_is_not_found(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(NotFoundError):
            _tax_policy().build_driver_brief(conn, source_id="missing_source", tab="x", year=YEAR)


def test_build_driver_brief_requires_a_tab_name(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        with pytest.raises(ValidationError):
            _tax_policy().build_driver_brief(conn, source_id=source_id, tab="  ", year=YEAR)


def test_driver_brief_handler_is_read_only_and_returns_brief(db_path: Path) -> None:
    review_cmd = importlib.import_module("finance_cli.commands.tax_review_cmd")
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        before = _row_counts(conn)
        result = review_cmd.handle_driver_brief(Namespace(source=source_id, tab="chase_biz", year=YEAR), conn)
        after = _row_counts(conn)
    assert before == after
    assert sorted(_blocks(result["data"]["brief"])) == [1, 2, 3, 4, 5, 6, 7]
    assert result["data"]["source_id"] == source_id
    assert isinstance(result["summary"], dict)
