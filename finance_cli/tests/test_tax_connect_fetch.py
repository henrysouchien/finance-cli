"""X3 ``tax connect`` pre-flight board and X4 fetch recipes / ``tax fetch`` browser_task wrapper.

Data-file tests read ``fetch_recipes.yaml`` and ``IPHONE_MIRRORING_RECIPE.md`` directly. Behavior tests
call ``finance_cli.tax_policy`` and ``finance_cli.commands.tax_review_cmd`` through lazy imports.

Contracts these tests pin (the wiring must match):

* ``tax_policy.load_fetch_recipes() -> dict`` (validated ``fetch_recipes.yaml``; ``schema_version``,
  ``techniques``, ``recipes``)
* ``tax_policy.validate_fetch_recipes(data) -> None`` raising ``ValidationError``
* ``tax_policy.resolve_fetch_recipe(institution_name) -> tuple[str, dict] | None`` (slug via recipe ``aliases``)
* ``tax_policy.build_browser_task_payload(conn, *, source_id, year=None) -> dict`` (the
  ``browser_task.v1`` payload: ``institution_id`` = ``tax_sources.id``, ``tax_year``, ``deliverables``,
  ``browser_mode``, ``hard_rules``, ``stop_if``, ``login_probe``)
* ``tax_review_cmd.handle_fetch(args, conn, *, data_dir=None, registry=None)`` with ``args`` carrying
  ``source``, ``year``, ``commit``, ``reason``; envelope ``data`` has ``dry_run``, ``payload`` and, after
  ``--commit``, ``job_id`` of a parked ``browser_task`` job in the TaskRegistry journal under ``data_dir``
* ``tax_policy.build_connect_board(conn, *, year=None, data_dir=None, registry=None) -> dict`` with keys
  ``year``, ``queue`` (api/plaid_statements, managed, relay, phone_mirror order), ``manual_upload``,
  ``awaiting_human_jobs`` and ``pending_login_batch``; every row has ``source_id``, ``institution``,
  ``profile_label``, ``browser_mode``, ``idle_timeout_min``, ``login_probe``, ``login_state``, ``awaiting_login``
* ``tax_review_cmd.handle_connect(args, conn, *, data_dir=None, registry=None) -> {"data": board, "summary": {...}}``

Assumed encodings (flagged for the wiring): a ``login_state`` row in ``tax_gate_events`` carries
``reason`` = JSON ``{"source_id": ..., "state": ...}``; an awaiting-human job is a projected
``agent job`` row in state ``parked``/``awaiting_approval`` with non-empty ``open_human_gates`` whose journal
metadata ``payload.institution_id`` is the ``tax_sources.id`` it is waiting on.
"""

from __future__ import annotations

import importlib
import json
import re
from argparse import Namespace
from datetime import date
from pathlib import Path

import pytest
import yaml

from finance_cli import tax_sources
from finance_cli.commands import agent_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError
from finance_cli.tax_constants import ACCESS_MODES

ROOT = Path(__file__).resolve().parents[2]
RECIPES_PATH = ROOT / "finance_cli" / "data" / "tax" / "fetch_recipes.yaml"
TEMPLATE_PATH = ROOT / "finance_cli" / "data" / "tax" / "driver_brief.md.tmpl"
IPHONE_DOC_REL = "docs/skills/references/IPHONE_MIRRORING_RECIPE.md"
IPHONE_DOC = ROOT / IPHONE_DOC_REL
SKILL_DOC = ROOT / "docs" / "skills" / "TAX_PREP_ASSIST_SKILL.md"
YEAR = 2025

TECHNIQUES = (
    "click_download",
    "inpage_fetch",
    "url_replay",
    "dom_scrape",
    "relay_csv_report_center",
    "iphone_mirroring_files_icloud",
)
REQUIRED_SLUGS = ("chase", "bofa", "amex", "citi", "barclays", "apple_card", "paypal", "venmo", "schwab", "stripe")
DELIVERABLE_KINDS = ("stmt", "activity", "1099", "annual")
RECIPE_KEYS = {
    "aliases", "mode", "technique", "fallback_techniques", "deliverables", "login_probe", "steps",
    "reference_doc", "verified_on",
}
_PLACEHOLDER_RE = re.compile(r"\{(institution_slug|last4|year|month)\}")
_SECRET_RES = (
    re.compile(r"(?i)\bpassword\s*[:=]\s*\S"),
    re.compile(r"\b(?:sk|rk|pk)_(?:live|test)_\w+"),
    re.compile(r"(?i)\bbearer\s+[a-z0-9._-]{12,}"),
)


def _recipes() -> dict:
    return yaml.safe_load(RECIPES_PATH.read_text(encoding="utf-8"))


def _tax_policy():
    return importlib.import_module("finance_cli.tax_policy")


def _review_cmd():
    return importlib.import_module("finance_cli.commands.tax_review_cmd")


def _assert_no_pii(text: str, *, where: str) -> None:
    # 4-digit tokens (account suffixes) are allowed only as the literal form-type 1099.
    suffixes = [m.group(0) for m in re.finditer(r"(?<!\w)\d{4}(?!\w)", text) if m.group(0) != "1099"]
    assert suffixes == [], f"{where}: 4-digit token(s) {suffixes}"
    assert not re.search(r"\$\s?\d", text), f"{where}: dollar amount"
    assert not re.search(r"\b\d{3}-\d{2}-\d{4}\b", text), f"{where}: SSN-shaped value"
    assert not re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", text), f"{where}: email address"
    assert not re.search(r"\d{9,}", text), f"{where}: long digit run"
    assert not re.search(r"(?i)\b(?:ending|ends)\s+in\s+\d", text), f"{where}: account suffix phrase"
    assert not re.search(r"(?i)(?:x{2,}|\*{2,}|•+)\s*\d{2,}", text), f"{where}: masked account number"


# ---------------------------------------------------------------------------
# X4: fetch_recipes.yaml
# ---------------------------------------------------------------------------


def test_recipes_schema_version_and_technique_enum() -> None:
    data = _recipes()
    assert set(data) == {"schema_version", "techniques", "recipes"}
    assert data["schema_version"] == 1
    assert tuple(data["techniques"]) == TECHNIQUES



def test_recipes_techniques_match_ingest_manifest_validator(tmp_path: Path, db_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from finance_cli import ingest_manifest

    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    data = _recipes()
    assert set(data["techniques"]) == set(ingest_manifest._TECHNIQUES)
    folder = tmp_path / "acquire"
    folder.mkdir()
    pdf_path = folder / "venmocard_1234_stmt_2025_03.pdf"
    pdf_path.write_bytes(b"%PDF-1.4\n" + b"0" * 6000)
    with connect(db_path) as conn:
        ingest_manifest.scan_manifest(folder, year=YEAR, method="phone_mirror", conn=conn)
        manifest_file = folder / "manifest.json"
        for tech in data["techniques"]:
            manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
            manifest["entries"][0]["technique"] = tech
            manifest_file.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            verified = ingest_manifest.verify_manifest(folder, conn=conn)
            assert verified["ok"] is True, (tech, verified)

def test_recipes_cover_required_institutions_with_generic_slugs() -> None:
    recipes = _recipes()["recipes"]
    assert set(REQUIRED_SLUGS) <= set(recipes)
    for slug in recipes:
        assert re.fullmatch(r"[a-z][a-z0-9_]*", slug), slug


def test_recipes_use_shared_access_mode_and_technique_enums() -> None:
    data = _recipes()
    for slug, recipe in data["recipes"].items():
        assert set(recipe) == RECIPE_KEYS, slug
        assert recipe["mode"] in ACCESS_MODES, slug
        assert recipe["technique"] in data["techniques"], slug
        assert isinstance(recipe["fallback_techniques"], list), slug
        assert set(recipe["fallback_techniques"]) <= set(data["techniques"]), slug
        assert recipe["technique"] not in recipe["fallback_techniques"], slug
        assert len(set(recipe["fallback_techniques"])) == len(recipe["fallback_techniques"]), slug


def test_recipes_cover_every_technique_and_the_access_modes_in_use() -> None:
    data = _recipes()
    used = {r["technique"] for r in data["recipes"].values()}
    for recipe in data["recipes"].values():
        used.update(recipe["fallback_techniques"])
    assert used == set(TECHNIQUES)
    modes = {r["mode"] for r in data["recipes"].values()}
    assert {"managed", "relay", "phone_mirror", "api"} <= modes


def test_recipes_deliverables_are_well_formed() -> None:
    for slug, recipe in _recipes()["recipes"].items():
        deliverables = recipe["deliverables"]
        assert deliverables, slug
        assert any(d["required"] is True for d in deliverables), slug
        for deliverable in deliverables:
            assert set(deliverable) == {"name_pattern", "required", "kind"}, slug
            assert isinstance(deliverable["required"], bool), slug
            assert deliverable["kind"] in DELIVERABLE_KINDS, slug
            pattern = deliverable["name_pattern"]
            assert pattern.startswith("{institution_slug}_{last4}_" + deliverable["kind"] + "_{year}"), (slug, pattern)
            assert re.fullmatch(r"[\w{}]+\.(?:pdf|csv|json)", pattern), (slug, pattern)
            assert set(_PLACEHOLDER_RE.findall(pattern)) >= {"institution_slug", "last4", "year"}, (slug, pattern)
            assert re.sub(_PLACEHOLDER_RE, "", pattern) == re.sub(r"\{[^}]+\}", "", pattern), (slug, pattern)


def test_recipes_login_probe_steps_and_reference_doc() -> None:
    for slug, recipe in _recipes()["recipes"].items():
        probe = recipe["login_probe"]
        assert set(probe) == {"url", "selector"}, slug
        assert probe["url"].startswith("https://") and probe["selector"].strip(), slug
        steps = recipe["steps"]
        assert isinstance(steps, list) and steps and all(isinstance(s, str) and s.strip() for s in steps), slug
        reference = recipe["reference_doc"]
        assert reference is None or (ROOT / reference).is_file(), (slug, reference)
        if recipe["mode"] == "phone_mirror" or recipe["technique"] == "iphone_mirroring_files_icloud":
            assert reference == IPHONE_DOC_REL, slug


def test_recipes_verified_on_is_a_real_iso_date() -> None:
    for slug, recipe in _recipes()["recipes"].items():
        value = recipe["verified_on"]
        assert isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value), slug
        assert date.fromisoformat(value) <= date(2026, 10, 22), slug


def test_recipes_aliases_are_normalized_and_unique() -> None:
    seen: dict[str, str] = {}
    for slug, recipe in _recipes()["recipes"].items():
        assert recipe["aliases"], slug
        for alias in recipe["aliases"]:
            assert re.fullmatch(r"[a-z0-9]+", alias), (slug, alias)
            assert alias not in seen, f"{alias} used by {seen.get(alias)} and {slug}"
            seen[alias] = slug


def test_recipes_contain_no_customer_identifiers_or_secrets() -> None:
    raw = RECIPES_PATH.read_text(encoding="utf-8")
    scrubbed = re.sub(r'^\s*verified_on:.*$', "", raw, flags=re.MULTILINE)
    scrubbed = re.sub(r'kind: "1099"', "kind: other", scrubbed)
    _assert_no_pii(scrubbed, where="fetch_recipes.yaml")
    for pattern in _SECRET_RES:
        assert not pattern.search(raw)


def test_recipes_never_grant_download_timeouts_above_the_cap() -> None:
    for value in re.findall(r"(?i)timeout\D{0,12}(\d+)", RECIPES_PATH.read_text(encoding="utf-8")):
        assert int(value) <= 25000


def test_recipes_phone_mirror_steps_forbid_airdrop() -> None:
    recipes = _recipes()["recipes"]
    phone = [r for r in recipes.values() if r["mode"] == "phone_mirror"]
    assert phone
    for recipe in phone:
        text = " ".join(recipe["steps"]).lower()
        assert "never use airdrop" in text and "stop and report" in text


# ---------------------------------------------------------------------------
# X4: IPHONE_MIRRORING_RECIPE.md
# ---------------------------------------------------------------------------


def _doc() -> str:
    return IPHONE_DOC.read_text(encoding="utf-8")


def test_iphone_doc_exists_and_documents_quartz_window_bounds() -> None:
    doc = _doc()
    assert "CGWindowListCopyWindowInfo" in doc
    assert '"iPhone Mirroring"' in doc
    assert "kCGWindowBounds" in doc


def test_iphone_doc_documents_screencapture_and_cliclick() -> None:
    doc = _doc()
    assert "screencapture" in doc and "-l <window_id>" in doc and "-R " in doc
    assert "cliclick" in doc and "c:<x>,<y>" in doc
    assert "inside the window" in doc.lower() or "inside the mirroring window" in doc.lower()


def test_iphone_doc_documents_share_save_to_files_icloud_poll_and_verification() -> None:
    doc = _doc()
    assert "Share" in doc and "`Save to Files`" in doc
    assert "~/Library/Mobile Documents/com~apple~CloudDocs/" in doc
    assert "%PDF-" in doc
    assert "5 KB" in doc and "5120" in doc
    assert "finance_cli agent artifact put" in doc
    assert "iphone_mirroring_files_icloud" in doc
    assert ".icloud" in doc


def test_iphone_doc_has_airdrop_and_unknown_device_refusal_and_stop_and_report() -> None:
    doc = _doc()
    assert "NEVER use AirDrop" in doc
    assert re.search(r"NEVER send a file to an unknown or unverified device", doc)
    assert "stop_and_report" in doc
    assert "passcode" in doc and "Apple ID" in doc


def test_iphone_doc_contains_no_customer_identifiers_or_amounts() -> None:
    doc = _doc()
    # 5120 is the documented size threshold and 400 a click wait; neither is an account suffix.
    _assert_no_pii(doc.replace("5120", "N"), where="IPHONE_MIRRORING_RECIPE.md")
    for pattern in _SECRET_RES:
        assert not pattern.search(doc)


def test_iphone_doc_is_linked_from_skill_and_driver_brief_template() -> None:
    assert IPHONE_DOC_REL in TEMPLATE_PATH.read_text(encoding="utf-8")
    assert SKILL_DOC.is_file(), "docs/skills/TAX_PREP_ASSIST_SKILL.md must exist"
    assert IPHONE_DOC_REL in SKILL_DOC.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# DB fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _add_source(conn, institution: str, *, access_mode: str | None, profile: str | None = None, kind: str = "bank") -> str:
    values = {
        "year": YEAR,
        "kind": kind,
        "institution": institution,
        "profile_label": profile,
        "role": None,
        "access_mode": access_mode,
        "expect": None,
        "opened_on": None,
        "closed_on": None,
        "notes": None,
        "dry_run": False,
    }
    return tax_sources.handle_sources_add(Namespace(**values), conn)["data"]["source_id"]


def _row_counts(conn) -> dict[str, int]:
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()]
    return {name: conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in tables}


# ---------------------------------------------------------------------------
# X4: recipe loading and `tax fetch`
# ---------------------------------------------------------------------------


def test_fetch_load_recipes_returns_the_validated_shipped_data() -> None:
    policy = _tax_policy()
    assert policy.load_fetch_recipes() == _recipes()
    policy.validate_fetch_recipes(_recipes())


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d["recipes"]["chase"].__setitem__("mode", "mirror"),
        lambda d: d["recipes"]["chase"].__setitem__("technique", "magic_download"),
        lambda d: d["recipes"]["chase"].__setitem__("fallback_techniques", ["nope"]),
        lambda d: d["recipes"]["chase"].pop("verified_on"),
        lambda d: d["recipes"]["chase"]["deliverables"][0].__setitem__("kind", "statement"),
        lambda d: d.__setitem__("schema_version", 2),
        lambda d: d["recipes"]["venmo_card"].__setitem__("reference_doc", None),
    ],
)
def test_fetch_validate_rejects_schema_violations(mutate) -> None:
    data = _recipes()
    mutate(data)
    with pytest.raises(ValidationError):
        _tax_policy().validate_fetch_recipes(data)


def test_fetch_resolve_recipe_uses_aliases_not_hardcoded_names() -> None:
    policy = _tax_policy()
    slug, recipe = policy.resolve_fetch_recipe("Chase")
    assert slug == "chase" and recipe["mode"] == "managed"
    assert policy.resolve_fetch_recipe("Bank of America")[0] == "bofa"
    assert policy.resolve_fetch_recipe("American Express")[0] == "amex"
    assert policy.resolve_fetch_recipe("Local Credit Union Of Nowhere") is None


def test_fetch_payload_follows_browser_task_contract(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, "Chase", access_mode="managed", profile="biz")
        payload = _tax_policy().build_browser_task_payload(conn, source_id=source_id, year=YEAR)

    assert {"institution_id", "tax_year", "deliverables", "browser_mode", "hard_rules", "stop_if", "login_probe"} <= set(payload)
    assert payload["institution_id"] == source_id
    assert payload["tax_year"] == YEAR
    assert payload["browser_mode"] in ACCESS_MODES
    assert payload["browser_mode"] == "managed"
    assert {"not_logged_in", "mfa", "attestation"} <= set(payload["stop_if"])
    assert set(payload["login_probe"]) >= {"url", "selector"}
    recipe = _recipes()["recipes"]["chase"]
    assert [(d["name_pattern"], d["required"]) for d in payload["deliverables"]] == [
        (d["name_pattern"], d["required"]) for d in recipe["deliverables"]
    ]
    rules = " ".join(payload["hard_rules"]).lower()
    assert "no money movement" in rules and "stop at auth" in rules
    assert "credential" in rules
    serialized = json.dumps(payload, sort_keys=True)
    for pattern in _SECRET_RES:
        assert not pattern.search(serialized)


def test_fetch_payload_unknown_source_is_not_found(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(NotFoundError):
            _tax_policy().build_browser_task_payload(conn, source_id="missing_source", year=YEAR)


def test_fetch_preview_writes_nothing(db_path: Path, tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with connect(db_path) as conn:
        source_id = _add_source(conn, "Chase", access_mode="managed", profile="biz")
        before = _row_counts(conn)
        result = _review_cmd().handle_fetch(
            Namespace(source=source_id, year=YEAR, commit=False, reason=None), conn, data_dir=data_dir
        )
        after = _row_counts(conn)
        expected_payload = _tax_policy().build_browser_task_payload(conn, source_id=source_id, year=YEAR)

    assert before == after
    assert not agent_cmd.journal_path_for(data_dir).exists()
    assert result["data"]["dry_run"] is True
    assert result["data"]["payload"] == expected_payload
    assert "--commit" in result["data"]["next"] and "tax fetch" in result["data"]["next"]
    assert "job_id" not in result["data"] or not result["data"]["job_id"]


def test_fetch_commit_requires_a_reason_and_writes_nothing(db_path: Path, tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with connect(db_path) as conn:
        source_id = _add_source(conn, "Chase", access_mode="managed", profile="biz")
        with pytest.raises(ValidationError):
            _review_cmd().handle_fetch(
                Namespace(source=source_id, year=YEAR, commit=True, reason="  "), conn, data_dir=data_dir
            )
    assert not agent_cmd.journal_path_for(data_dir).exists()


def test_fetch_commit_parks_a_browser_task_library_job(db_path: Path, tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with connect(db_path) as conn:
        source_id = _add_source(conn, "Chase", access_mode="managed", profile="biz")
        result = _review_cmd().handle_fetch(
            Namespace(source=source_id, year=YEAR, commit=True, reason="TY2025 statement acquisition"),
            conn,
            data_dir=data_dir,
        )
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()}

    job_id = result["data"]["job_id"]
    assert job_id
    assert result["data"]["dry_run"] is False
    assert "agent_jobs" not in tables

    shown = agent_cmd.handle_job_show(Namespace(job_id=job_id, user_id=None), data_dir=data_dir)["data"]
    assert shown["state"] == "parked"
    assert shown["task_type"] == "browser_task"

    journal = json.loads(agent_cmd.journal_path_for(data_dir).read_text(encoding="utf-8"))
    assert set(journal["jobs"]) == {job_id}
    payload = journal["jobs"][job_id]["payload"]
    assert payload["institution_id"] == source_id and payload["tax_year"] == YEAR
    serialized = json.dumps(journal, sort_keys=True)
    for pattern in _SECRET_RES:
        assert not pattern.search(serialized)


def test_fetch_unknown_source_is_not_found(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(NotFoundError):
            _review_cmd().handle_fetch(
                Namespace(source="missing_source", year=YEAR, commit=False, reason=None), conn, data_dir=tmp_path
            )


# ---------------------------------------------------------------------------
# X3: `tax connect`
# ---------------------------------------------------------------------------


def _seed_mixed_sources(conn) -> dict[str, str]:
    return {
        "upload": _add_source(conn, "Example Upload Co", access_mode="manual_upload"),
        "phone": _add_source(conn, "Example Phone Co", access_mode="phone_mirror"),
        "managed": _add_source(conn, "Example Managed Co", access_mode="managed"),
        "paypal": _add_source(conn, "PayPal", access_mode=None, kind="payment_processor"),
        "plaid": _add_source(conn, "Example Plaid Co", access_mode="plaid_statements"),
        "api": _add_source(conn, "Example Api Co", access_mode="api", kind="payment_processor"),
    }


def _board(conn, *, data_dir: Path | None = None) -> dict:
    return _tax_policy().build_connect_board(conn, year=YEAR, data_dir=data_dir)


def _record_login_state(conn, source_id: str, state: str, at_utc: str) -> None:
    conn.execute(
        """
        INSERT INTO tax_gate_events (id, year, event, at_utc, tz, local_time, reason)
        VALUES (?, ?, 'login_state', ?, 'UTC', ?, ?)
        """,
        (f"evt_{source_id}_{at_utc}", YEAR, at_utc, at_utc, json.dumps({"source_id": source_id, "state": state})),
    )
    conn.commit()


def _write_journal(data_dir: Path, jobs: dict) -> Path:
    path = agent_cmd.journal_path_for(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"schema_version": 1, "jobs": jobs}, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path


def test_connect_orders_queue_by_access_mode_and_groups_manual_upload(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_mixed_sources(conn)
        board = _board(conn, data_dir=tmp_path)

    modes = [row["browser_mode"] for row in board["queue"]]
    assert set(modes[:2]) == {"api", "plaid_statements"}
    assert modes[2:] == ["managed", "relay", "phone_mirror"]
    assert [row["institution"] for row in board["manual_upload"]] == ["Example Upload Co"]
    assert all(row["browser_mode"] in ACCESS_MODES for row in [*board["queue"], *board["manual_upload"]])
    assert board["year"] == YEAR


def test_connect_is_deterministic_and_read_only(db_path: Path, tmp_path: Path) -> None:
    journal = _write_journal(tmp_path, {})
    journal_before = journal.read_bytes()
    with connect(db_path) as conn:
        _seed_mixed_sources(conn)
        before = _row_counts(conn)
        first = _board(conn, data_dir=tmp_path)
        second = _board(conn, data_dir=tmp_path)
        after = _row_counts(conn)
    assert first == second
    assert before == after
    assert journal.read_bytes() == journal_before


def test_connect_without_a_journal_creates_none(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_mixed_sources(conn)
        board = _board(conn, data_dir=tmp_path)
    assert not agent_cmd.journal_path_for(tmp_path).exists()
    assert board["awaiting_human_jobs"] == []
    assert board["pending_login_batch"] is False


def test_connect_rows_join_register_and_surface_probe_and_idle_timeout(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        ids = _seed_mixed_sources(conn)
        board = _board(conn, data_dir=tmp_path)
    rows = {row["source_id"]: row for row in [*board["queue"], *board["manual_upload"]]}
    assert set(rows) == set(ids.values())
    for row in rows.values():
        assert {"source_id", "institution", "profile_label", "browser_mode", "idle_timeout_min", "login_probe",
                "login_state", "awaiting_login"} <= set(row)
    paypal = rows[ids["paypal"]]
    assert paypal["browser_mode"] == "relay"  # register mode applies where the source row has none
    assert paypal["idle_timeout_min"] is None or isinstance(paypal["idle_timeout_min"], int)
    assert set(paypal["login_probe"]) >= {"url", "selector"}
    assert rows[ids["managed"]]["browser_mode"] == "managed"


def test_connect_reports_latest_login_state_event_per_source(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        ids = _seed_mixed_sources(conn)
        _record_login_state(conn, ids["managed"], "not_logged_in", "2026-10-20T10:00:00Z")
        _record_login_state(conn, ids["managed"], "logged_in", "2026-10-20T10:05:00Z")
        _record_login_state(conn, ids["api"], "not_logged_in", "2026-10-20T10:01:00Z")
        board = _board(conn, data_dir=tmp_path)
    rows = {row["source_id"]: row for row in [*board["queue"], *board["manual_upload"]]}
    assert rows[ids["managed"]]["login_state"] == "logged_in"
    assert rows[ids["api"]]["login_state"] == "not_logged_in"
    assert rows[ids["phone"]]["login_state"] == "unknown"


def test_connect_surfaces_awaiting_human_jobs_and_pending_login_batch(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        ids = _seed_mixed_sources(conn)
        journal = _write_journal(
            tmp_path,
            {
                "job-login-batch": {
                    "task_type": "browser_task",
                    "state": "parked",
                    "open_human_gates": [{"gate_id": "gate:login", "job_id": "job-login-batch", "tool": None, "plan_hash": None}],
                    "payload": {"institution_id": ids["managed"], "tax_year": YEAR},
                },
                "job-unrelated": {
                    "task_type": "workflow",
                    "state": "completed",
                    "open_human_gates": [],
                },
            },
        )
        journal_before = journal.read_bytes()
        board = _board(conn, data_dir=tmp_path)

    assert [job["job_id"] for job in board["awaiting_human_jobs"]] == ["job-login-batch"]
    assert board["pending_login_batch"] is True
    rows = {row["source_id"]: row for row in [*board["queue"], *board["manual_upload"]]}
    assert rows[ids["managed"]]["awaiting_login"] is True
    assert [sid for sid, row in rows.items() if row["awaiting_login"]] == [ids["managed"]]
    assert journal.read_bytes() == journal_before


def test_connect_handler_returns_board_envelope_and_writes_nothing(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_mixed_sources(conn)
        before = _row_counts(conn)
        result = _review_cmd().handle_connect(Namespace(year=YEAR), conn, data_dir=tmp_path)
        after = _row_counts(conn)
    assert before == after
    assert [row["browser_mode"] for row in result["data"]["queue"]][2:] == ["managed", "relay", "phone_mirror"]
    assert isinstance(result["summary"], dict)
    json.dumps(result["data"])  # envelope is JSON-serializable


def test_connect_has_no_separate_connections_table(db_path: Path) -> None:
    with connect(db_path) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()}
    assert "tax_connections" not in tables and "agent_jobs" not in tables
