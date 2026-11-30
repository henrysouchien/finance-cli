from __future__ import annotations

import json
from pathlib import Path
import textwrap

import pytest

from finance_cli.__main__ import main
from finance_cli.db import initialize_database
from finance_cli.importers.csv_normalizers import list_registered_adapters, normalize_csv
from finance_cli.importers import normalizers
from scripts import gen_ingest_adapter_docs as adapter_docs


BUILDER_SOURCE = textwrap.dedent('''\
    import csv
    import io

    PRIMARY_KEY = "builder_demo"
    ALIASES = ["builder_demo_csv"]
    SOURCE_NAME = "Chase"

    def detect(lines):
        return any("Builder Demo" in line for line in lines)

    def normalize(lines, file_name):
        reader = csv.DictReader(io.StringIO("".join(lines[1:])))
        rows = []
        for row in reader:
            rows.append({
                "Date": row["Date"],
                "Description": row["Description"] + " (" + file_name + ")",
                "Amount": row["Amount"],
                "Account Type": "checking",
                "Source": SOURCE_NAME,
            })
        return {
            "source_name": SOURCE_NAME,
            "rows": rows,
            "warnings": [],
            "raw_row_count": len(rows),
            "skipped_row_count": 0,
        }
''')


@pytest.fixture(autouse=True)
def isolated_normalizers(tmp_path: Path, monkeypatch):
    # User normalizers live beside the ledger: tmp_path/normalizers.
    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)
    monkeypatch.delenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", raising=False)
    # Keep these tests on the actual local subprocess harness, independent of Docker.
    monkeypatch.setattr(normalizers, "_docker_ok", False)
    normalizers.reset_normalizer_loader_cache()
    yield tmp_path / "normalizers"
    normalizers.reset_normalizer_loader_cache()


@pytest.fixture()
def cli_workspace(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    csv_path = tmp_path / "demo.csv"
    csv_path.write_text(
        "Builder Demo\nDate,Description,Amount\n2026-03-01,Coffee,-4.50\n",
        encoding="utf-8-sig",
    )
    source_path = tmp_path / "builder_demo.py"
    source_path.write_text(BUILDER_SOURCE, encoding="utf-8")
    return csv_path, source_path


def _cli(args: list[str], capsys) -> tuple[int, dict]:
    code = main([*args, "--format", "json"])
    return code, json.loads(capsys.readouterr().out)


def test_builtin_metadata_reads_package_files_not_user_sidecars(monkeypatch) -> None:
    from finance_cli.importers import csv_normalizers

    def no_user_sidecar_reads(*args, **kwargs):
        pytest.fail("built-in metadata must not resolve a package path as a remote user sidecar")

    monkeypatch.setattr(csv_normalizers, "read_normalizer_text", no_user_sidecar_reads)
    adapters = list_registered_adapters()
    assert adapters
    assert all(adapter["tier"] == "built_in" for adapter in adapters)


def test_registry_lists_every_builtin_with_metadata() -> None:
    adapters = list_registered_adapters(conn=None)
    entries = normalizers.get_normalizer_loader().list_entries()
    assert [item["key"] for item in adapters] == sorted(entry.primary_key for entry in entries)
    assert {"chase_checking", "paypal_activity", "venmo_wallet", "stripe_balance"} <= {
        item["key"] for item in adapters
    }
    for adapter in adapters:
        entry = next(entry for entry in entries if entry.primary_key == adapter["key"])
        assert set(adapter) == {
            "key", "aliases", "tier", "source_name", "account_types", "detect_signature",
        }
        assert adapter["aliases"] == sorted(entry.aliases)
        assert adapter["source_name"] == entry.source_name
        assert adapter["tier"] == "built_in"
        assert adapter["account_types"] in (["checking"], ["credit_card"])
        assert isinstance(adapter["detect_signature"], str)
        assert adapter["detect_signature"]
    stripe = next(item for item in adapters if item["key"] == "stripe_balance")
    assert all(marker in stripe["detect_signature"] for marker in ("currency", "created", "net"))


def test_registry_includes_active_users_without_executing_them(isolated_normalizers, monkeypatch) -> None:
    isolated_normalizers.mkdir()
    (isolated_normalizers / "builder_demo.py").write_text(BUILDER_SOURCE, encoding="utf-8")
    (isolated_normalizers / "invalid.py").write_text("not valid Python!", encoding="utf-8")
    staging = isolated_normalizers / ".staging"
    staging.mkdir()
    (staging / "staged_only.py").write_text(
        BUILDER_SOURCE.replace("builder_demo", "staged_only"), encoding="utf-8",
    )

    def no_execution(*args, **kwargs):
        pytest.fail("listing must not execute user detect/normalize code")

    monkeypatch.setattr(normalizers, "_run_harness", no_execution)
    adapters = list_registered_adapters()
    user_adapters = [item for item in adapters if item["tier"] == "user"]
    assert user_adapters == [{
        "key": "builder_demo",
        "aliases": ["builder_demo_csv"],
        "tier": "user",
        "source_name": "Chase",
        "account_types": ["checking"],
        "detect_signature": "Builder Demo",
    }]
    assert not any(item["key"] in {"invalid", "staged_only"} for item in adapters)


def test_registry_lists_rebound_detect_without_executing_user_code(
    isolated_normalizers, monkeypatch,
) -> None:
    isolated_normalizers.mkdir()
    source = BUILDER_SOURCE + textwrap.dedent('''\

        def wrapper(detector):
            return detector

        detect = wrapper(detect)
    ''')
    (isolated_normalizers / "builder_demo.py").write_text(source, encoding="utf-8")

    def no_execution(*args, **kwargs):
        pytest.fail("listing must not execute rebound user detect/normalize code")

    monkeypatch.setattr(normalizers, "_run_harness", no_execution)
    adapter = next(item for item in list_registered_adapters() if item["key"] == "builder_demo")
    assert adapter["tier"] == "user"
    assert adapter["account_types"] == ["checking"]
    assert adapter["detect_signature"]


def test_adapter_block_matches_registry() -> None:
    document = adapter_docs.WORKFLOW_PATH.read_text(encoding="utf-8")
    assert adapter_docs.update_document(document) == document, (
        "Run python scripts/gen_ingest_adapter_docs.py to refresh the built-in registry block"
    )
    block = adapter_docs.render_adapter_block()
    builtins = [item for item in list_registered_adapters() if item["tier"] == "built_in"]
    rows = [line for line in block.splitlines() if line.startswith("| ")]
    assert len(rows) == len(builtins) + 1
    for adapter in builtins:
        assert f"| {adapter['key']} |" in block


def test_generator_is_deterministic_and_excludes_user_adapters(isolated_normalizers) -> None:
    original = adapter_docs.render_adapter_block()
    isolated_normalizers.mkdir()
    (isolated_normalizers / "builder_demo.py").write_text(BUILDER_SOURCE, encoding="utf-8")
    assert adapter_docs.render_adapter_block() == original
    assert "builder_demo" not in original


def test_generator_preserves_surrounding_institution_bullets_and_detects_drift(tmp_path: Path, capsys) -> None:
    before = "# Workflow\n\nInstitutions:\n- `chase_checking`\n- `paypal_activity`\n\n"
    after = "\n\n## Manual instructions\nKeep these unchanged.\n"
    stale = before + adapter_docs.BEGIN_MARKER + "\nstale\n" + adapter_docs.END_MARKER + after
    path = tmp_path / "workflow.md"
    path.write_text(stale, encoding="utf-8")
    assert adapter_docs.main(["--path", str(path), "--check"]) == 1
    assert "drifted" in capsys.readouterr().err
    assert path.read_text(encoding="utf-8") == stale
    assert adapter_docs.main(["--path", str(path)]) == 0
    expected = before + adapter_docs.render_adapter_block() + after
    assert path.read_text(encoding="utf-8") == expected
    assert adapter_docs.main(["--path", str(path), "--check"]) == 0
    assert adapter_docs.update_document(expected) == expected


@pytest.mark.parametrize("document", [
    "no markers",
    adapter_docs.BEGIN_MARKER,
    adapter_docs.END_MARKER + "\n" + adapter_docs.BEGIN_MARKER,
    adapter_docs.BEGIN_MARKER * 2 + adapter_docs.END_MARKER,
])
def test_generator_rejects_ambiguous_markers(document: str) -> None:
    with pytest.raises(ValueError):
        adapter_docs.update_document(document)


def test_cli_adapters_list_matches_registry(cli_workspace, isolated_normalizers, capsys) -> None:
    isolated_normalizers.mkdir()
    (isolated_normalizers / "builder_demo.py").write_text(BUILDER_SOURCE, encoding="utf-8")
    code, payload = _cli(["ingest", "adapters", "list"], capsys)
    assert code == 0
    assert payload["data"]["adapters"] == list_registered_adapters()
    assert payload["summary"]["count"] == len(payload["data"]["adapters"])
    assert any(item["key"] == "builder_demo" and item["tier"] == "user" for item in payload["data"]["adapters"])


def test_cli_builder_uses_real_shared_harness_and_activates(cli_workspace, monkeypatch, capsys) -> None:
    csv_path, source_path = cli_workspace
    calls: list[tuple[str, ...]] = []
    actual_harness = normalizers._run_harness

    def record_harness(*args, **kwargs):
        calls.append(args)
        return actual_harness(*args, **kwargs)

    monkeypatch.setattr(normalizers, "_run_harness", record_harness)
    code, sample = _cli([
        "ingest", "normalizer", "sample", "--file", str(csv_path), "--lines", "2",
    ], capsys)
    assert code == 0
    assert sample["data"]["line_count"] == 2
    assert "Builder Demo" in sample["data"]["text"]
    code, staged = _cli([
        "ingest", "normalizer", "stage", "--key", "builder_demo", "--source-file", str(source_path),
    ], capsys)
    assert code == 0 and staged["summary"]["staged"] is True
    assert not any(item["key"] == "builder_demo" for item in list_registered_adapters())
    code, tested = _cli([
        "ingest", "normalizer", "test", "--file", str(csv_path), "--institution", "builder_demo",
    ], capsys)
    assert code == 0
    assert tested["data"]["tier"] == "staged_user"
    assert tested["data"]["validation"]["valid"] is True
    assert tested["data"]["sample_rows"][0]["Description"] == "Coffee (demo.csv)"
    assert calls and calls[-1][0] == "--normalize"
    # A CLI test must leave exactly the pass state consumed by MCP activation.
    from finance_cli import mcp_server
    activated = mcp_server.statement_normalizer_activate(key="builder_demo", commit=True)
    assert activated["summary"]["activated"] is True
    assert activated["data"]["content_hash"] == tested["data"]["content_hash"]
    assert normalize_csv(csv_path, "builder_demo_csv").rows[0]["Amount"] == "-4.50"
    code, active_test = _cli([
        "ingest", "normalizer", "test", "--file", str(csv_path), "--institution", "builder_demo",
    ], capsys)
    assert code == 0 and active_test["data"]["tier"] == "user"


@pytest.mark.parametrize("changed_after_test", [False, True])
def test_cli_activation_requires_passing_unchanged_source(cli_workspace, capsys, changed_after_test) -> None:
    csv_path, source_path = cli_workspace
    code, staged = _cli([
        "ingest", "normalizer", "stage", "--key", "builder_demo", "--source-file", str(source_path),
    ], capsys)
    assert code == 0
    from finance_cli import mcp_server
    if changed_after_test:
        # The reverse direction must share pass-state too: MCP test, CLI activation.
        tested = mcp_server.statement_normalizer_test(file=str(csv_path), institution="builder_demo")
        assert tested["data"]["validation"]["valid"] is True
        Path(staged["data"]["staged_path"]).write_text(BUILDER_SOURCE + "\n# changed\n", encoding="utf-8")
    code, rejected = _cli([
        "ingest", "normalizer", "activate", "--key", "builder_demo", "--commit",
    ], capsys)
    assert code != 0
    assert "must pass statement_normalizer_test" in json.dumps(rejected)
    assert not any(item["key"] == "builder_demo" for item in list_registered_adapters())
    tested = mcp_server.statement_normalizer_test(file=str(csv_path), institution="builder_demo")
    assert tested["data"]["validation"]["valid"] is True
    # The preview shows the meaning lines and the plan the commit confirms, and activates nothing.
    code, preview = _cli(["ingest", "normalizer", "activate", "--key", "builder_demo"], capsys)
    assert code == 0 and preview["data"]["saved"] is False
    assert preview["data"]["reads_as"] == tested["data"]["reads_as"]["lines"]
    assert not any(item["key"] == "builder_demo" for item in list_registered_adapters())
    # A test since the preview (here, of a changed file) changes the plan: the commit bound to the old one is refused.
    changed_csv = csv_path.with_name("changed.csv")
    changed_csv.write_text(csv_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    assert mcp_server.statement_normalizer_test(file=str(changed_csv), institution="builder_demo")["summary"]["valid"]
    code, stale = _cli([
        "ingest", "normalizer", "activate", "--key", "builder_demo", "--commit",
        "--expect-plan", preview["data"]["plan_hash"],
    ], capsys)
    assert code != 0 and "Nothing was saved" in json.dumps(stale)
    assert not any(item["key"] == "builder_demo" for item in list_registered_adapters())
    code, preview = _cli(["ingest", "normalizer", "activate", "--key", "builder_demo"], capsys)
    code, activated = _cli([
        "ingest", "normalizer", "activate", "--key", "builder_demo", "--commit",
        "--expect-plan", preview["data"]["plan_hash"],
    ], capsys)
    assert code == 0 and activated["summary"]["activated"] is True
