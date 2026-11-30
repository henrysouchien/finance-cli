from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from finance_cli import db
from finance_cli.importers.normalizers import copy_legacy_user_formats
from finance_cli.local_runtime import supervisor
from finance_cli.local_runtime.env import PreflightResult
from finance_cli.user_context import UserContext, reset_user_context, set_user_context


@pytest.fixture(autouse=True)
def _no_registry_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", raising=False)


@pytest.fixture
def legacy_home(tmp_path: Path) -> Path:
    home = tmp_path / "legacy-home"
    (home / "normalizers" / ".staging").mkdir(parents=True)
    (home / "normalizers" / "acme_card.py").write_text("# acme card\n", encoding="utf-8")
    (home / "normalizers" / "zed_bank.py").write_text("# zed bank legacy\n", encoding="utf-8")
    (home / "normalizers" / ".staging" / "draft_bank.py").write_text("# draft\n", encoding="utf-8")
    (home / "normalizers" / ".staging" / ".test_passes.json").write_text('{"draft_bank": {}}\n', encoding="utf-8")
    (home / "institution_names.json").write_text(
        json.dumps({"canonical_names": {"acme": "Acme Legacy", "wells fargo": "Wells Fargo", "wf": "Wells Fargo"}}),
        encoding="utf-8",
    )
    return home


@pytest.fixture
def local_ledger(tmp_path: Path):
    ledger_dir = tmp_path / "ledger"
    ledger_dir.mkdir()
    token = set_user_context(UserContext.from_paths(db_path=ledger_dir / "finance.db", local_mode=True))
    try:
        yield ledger_dir
    finally:
        reset_user_context(token)


def _tree(root: Path) -> dict[str, tuple[bytes, int]]:
    return {
        str(path.relative_to(root)): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_first_run_copies_formats_and_merges_registry_then_second_run_changes_nothing(
    legacy_home: Path, local_ledger: Path
) -> None:
    (local_ledger / "institution_names.json").write_text(
        json.dumps({"canonical_names": {"acme": "Acme Bank"}}), encoding="utf-8"
    )
    legacy_before = _tree(legacy_home)

    first = copy_legacy_user_formats(legacy_home)

    assert first["status"] == "copied"
    assert first["copied"] == [".staging/.test_passes.json", ".staging/draft_bank.py", "acme_card.py", "zed_bank.py"]
    assert first["merged_keys"] == ["wells fargo", "wf"]
    normalizers = local_ledger / "normalizers"
    assert (normalizers / "acme_card.py").read_text(encoding="utf-8") == "# acme card\n"
    assert (normalizers / ".staging" / "draft_bank.py").read_text(encoding="utf-8") == "# draft\n"
    assert (normalizers / ".staging" / ".test_passes.json").is_file()
    registry = json.loads((local_ledger / "institution_names.json").read_text(encoding="utf-8"))
    assert registry["canonical_names"] == {"acme": "Acme Bank", "wells fargo": "Wells Fargo", "wf": "Wells Fargo"}
    assert _tree(legacy_home) == legacy_before

    ledger_after_first = _tree(local_ledger)
    second = copy_legacy_user_formats(legacy_home)

    assert second["status"] == "already_copied"
    assert _tree(local_ledger) == ledger_after_first


def test_a_format_deleted_after_the_copy_stays_deleted(legacy_home: Path, local_ledger: Path) -> None:
    copy_legacy_user_formats(legacy_home)
    (local_ledger / "normalizers" / "acme_card.py").unlink()

    copy_legacy_user_formats(legacy_home)

    assert not (local_ledger / "normalizers" / "acme_card.py").exists()


def test_newer_destination_file_is_not_overwritten(legacy_home: Path, local_ledger: Path) -> None:
    newer = local_ledger / "normalizers" / "zed_bank.py"
    newer.parent.mkdir()
    newer.write_text("# zed bank taught since\n", encoding="utf-8")
    later = (legacy_home / "normalizers" / "zed_bank.py").stat().st_mtime + 60
    os.utime(newer, (later, later))

    result = copy_legacy_user_formats(legacy_home)

    assert result["kept"] == ["zed_bank.py"]
    assert "zed_bank.py" not in result["copied"]
    assert newer.read_text(encoding="utf-8") == "# zed bank taught since\n"


def test_malformed_legacy_registry_is_reported_and_retried_without_a_marker(
    legacy_home: Path, local_ledger: Path
) -> None:
    (legacy_home / "institution_names.json").write_text("{not json", encoding="utf-8")
    marker = local_ledger / "normalizers" / ".legacy_home_copied.json"

    first = copy_legacy_user_formats(legacy_home)

    assert first["status"] == "incomplete"
    assert list(first["failed"]) == ["institution_names.json"]
    assert first["merged_keys"] == []
    assert (local_ledger / "normalizers" / "acme_card.py").is_file()
    assert not (local_ledger / "institution_names.json").exists()
    assert not marker.exists()

    (legacy_home / "institution_names.json").write_text(
        json.dumps({"canonical_names": {"wf": "Wells Fargo"}}), encoding="utf-8"
    )
    second = copy_legacy_user_formats(legacy_home)

    assert second["status"] == "copied"
    assert second["failed"] == {}
    assert second["merged_keys"] == ["wf"]
    assert "acme_card.py" in second["kept"]
    assert marker.is_file()


def test_hosted_context_does_nothing(legacy_home: Path, tmp_path: Path) -> None:
    hosted_dir = tmp_path / "users" / "alice"
    hosted_dir.mkdir(parents=True)
    token = set_user_context(
        UserContext.from_paths(db_path=hosted_dir / "finance.db", expected_user_id="alice", local_mode=False)
    )
    try:
        result = copy_legacy_user_formats(legacy_home)
    finally:
        reset_user_context(token)

    assert result == {"status": "hosted"}
    assert list(hosted_dir.iterdir()) == []


def test_local_program_start_copies_beside_its_ledger(
    legacy_home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key in ("CASHNERD_LOCAL_MODE", "CASHNERD_LOCAL_USER_ID", "FINANCE_CLI_DATA_DIR", "FINANCE_CLI_DB", "DATABASE_URL"):
        monkeypatch.setenv(key, "placeholder")  # undone after the test; _pin_local_env writes os.environ
    monkeypatch.setenv("FINANCE_CLI_HOME", str(legacy_home))
    monkeypatch.setattr(db, "initialize_database", lambda **_kw: None)
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    preflight = PreflightResult(
        env_file=tmp_path / ".env",
        env_values={},
        data_dir=data_dir,
        db_path=data_dir / "finance.db",
        env_source="test",
        tenant_id="1",
        applied_schema=db.SCHEMA_VERSION,
        txn_active=0,
        target={},
        header="",
    )

    assert supervisor.ensure_migrated_with_backup(preflight, tmp_path / "state") is None

    assert (data_dir / "normalizers" / "acme_card.py").is_file()
    assert (data_dir / "normalizers" / ".legacy_home_copied.json").is_file()
    assert json.loads((data_dir / "institution_names.json").read_text(encoding="utf-8"))["canonical_names"]["wf"] == "Wells Fargo"
