from __future__ import annotations

from pathlib import Path

import pytest

from finance_cli.advisory.tax_tables import SUPPORTED_TAX_YEARS
from finance_cli.db import SCHEDULE_C_SEED_ROWS, connect, initialize_database
from finance_cli.user_provisioning import (
    provision_user,
    user_db_path,
    user_dir,
    user_id_from_db_path,
    user_rules_path,
)
from finance_cli.user_rules import CANONICAL_CATEGORIES


def test_user_db_path_returns_expected_location(tmp_path: Path) -> None:
    data_root = tmp_path / "users"

    assert user_db_path(data_root, "alice") == data_root / "alice" / "finance.db"


def test_user_rules_path_returns_expected_location(tmp_path: Path) -> None:
    data_root = tmp_path / "users"

    assert user_rules_path(data_root, "alice") == data_root / "alice" / "rules.yaml"


def test_provision_user_creates_db_and_copies_rules_template(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    report = provision_user(
        data_root=data_root,
        user_id="alice",
        template_rules_path=template_rules,
    )

    db_path = Path(report["db_path"])
    rules_path = Path(report["rules_path"])

    assert db_path == data_root / "alice" / "finance.db"
    assert db_path.exists()
    assert rules_path.read_text(encoding="utf-8") == "keyword_rules: []\n"

    with connect(db_path=db_path) as conn:
        schema_version = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
        ).fetchone()

    assert schema_version is not None


def test_provision_user_is_idempotent(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    provision_user(
        data_root=data_root,
        user_id="alice",
        template_rules_path=template_rules,
    )

    rules_path = user_rules_path(data_root, "alice")
    rules_path.write_text("keyword_rules:\n  - keywords: [coffee]\n", encoding="utf-8")

    second = provision_user(
        data_root=data_root,
        user_id="alice",
        template_rules_path=template_rules,
    )

    assert Path(second["db_path"]).exists()
    assert rules_path.read_text(encoding="utf-8") == "keyword_rules:\n  - keywords: [coffee]\n"


def test_provision_user_seeds_canonical_categories_and_schedule_c_lines(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    report = provision_user(
        data_root=data_root,
        user_id="alice",
        template_rules_path=template_rules,
        ensure_canonical_categories=True,
    )

    with connect(Path(report["db_path"])) as conn:
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM categories WHERE is_system = 1"
        ).fetchone()["n"]
        lines = {
            row["tax_year"]: row["n"]
            for row in conn.execute("SELECT tax_year, COUNT(*) AS n FROM schedule_c_map GROUP BY tax_year")
        }

    assert count == len(CANONICAL_CATEGORIES)
    assert lines == {year: len(SCHEDULE_C_SEED_ROWS) for year in SUPPORTED_TAX_YEARS}


def test_provision_user_reconciles_missing_canonical_categories(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    provision_user(
        data_root=data_root,
        user_id="alice",
        template_rules_path=template_rules,
        ensure_canonical_categories=True,
    )
    db_path = user_db_path(data_root, "alice")

    with connect(db_path) as conn:
        conn.execute("DELETE FROM schedule_c_map WHERE category_id IN (SELECT id FROM categories WHERE name = 'Dining')")
        conn.execute("DELETE FROM categories WHERE name = 'Dining'")
        conn.commit()

    provision_user(
        data_root=data_root,
        user_id="alice",
        template_rules_path=template_rules,
        ensure_canonical_categories=True,
    )

    with connect(db_path) as conn:
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM categories WHERE is_system = 1"
        ).fetchone()["n"]
        dining = conn.execute("SELECT name FROM categories WHERE name = 'Dining'").fetchone()

    assert count == len(CANONICAL_CATEGORIES)
    assert dining is not None


def test_existing_user_db_picks_up_pending_migration(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    provision_user(
        data_root=data_root,
        user_id="u1",
        template_rules_path=template_rules,
    )

    db_path = data_root / "u1" / "finance.db"

    with connect(db_path) as conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
    assert "telegram_config" in tables

    with connect(db_path) as conn:
        conn.execute("DROP TABLE telegram_config")
        conn.execute("DELETE FROM schema_version WHERE version = 46")

    provision_user(
        data_root=data_root,
        user_id="u1",
        template_rules_path=template_rules,
    )

    with connect(db_path) as conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
    assert "telegram_config" in tables


@pytest.mark.parametrize(
    "bad_user_id",
    [
        "../../etc",
        "alice/../bob",
        "foo/bar",
        r"foo\bar",
        ".",
        "..",
    ],
)
def test_user_dir_rejects_invalid_user_ids(tmp_path: Path, bad_user_id: str) -> None:
    with pytest.raises(ValueError):
        user_dir(tmp_path / "users", bad_user_id)


@pytest.fixture
def local_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CASHNERD_LOCAL_MODE", "1")
    monkeypatch.setenv("CASHNERD_LOCAL_USER_ID", "1")
    monkeypatch.delenv("FINANCE_WEB_DATA_ROOT", raising=False)
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)


def test_local_mode_paths_are_flat(tmp_path: Path, local_mode: None) -> None:
    data_root = tmp_path / "data"
    data_root.mkdir()

    assert user_dir(data_root, "1") == data_root.resolve()
    assert user_db_path(data_root, "1") == data_root.resolve() / "finance.db"
    assert user_rules_path(data_root, 1) == data_root.resolve() / "rules.yaml"
    assert not (data_root / "1").exists()


@pytest.mark.parametrize("bad_user_id", ["../../etc", "alice/../bob", "foo/bar", r"foo\bar", ".", "..", ""])
def test_local_mode_user_dir_rejects_invalid_user_ids(tmp_path: Path, local_mode: None, bad_user_id: str) -> None:
    with pytest.raises(ValueError):
        user_dir(tmp_path / "data", bad_user_id)


def test_local_mode_user_dir_rejects_mismatched_user_id(tmp_path: Path, local_mode: None) -> None:
    with pytest.raises(ValueError, match="flat single-user local mode"):
        user_dir(tmp_path / "data", "2")


def test_local_mode_user_id_from_db_path_returns_local_user_id(tmp_path: Path, local_mode: None) -> None:
    data_root = tmp_path / "data"
    data_root.mkdir()

    assert user_id_from_db_path(data_root / "finance.db") == "1"


def test_local_mode_user_id_from_db_path_checks_configured_root(
    tmp_path: Path, local_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_root = tmp_path / "data"
    other_root = tmp_path / "other"
    data_root.mkdir()
    other_root.mkdir()
    monkeypatch.setenv("FINANCE_WEB_DATA_ROOT", str(data_root))

    assert user_id_from_db_path(data_root / "finance.db") == "1"
    with pytest.raises(ValueError, match="configured local data root"):
        user_id_from_db_path(other_root / "finance.db")


def test_local_mode_provision_user_requires_existing_ledger(tmp_path: Path, local_mode: None) -> None:
    data_root = tmp_path / "data"
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    with pytest.raises(FileNotFoundError):
        provision_user(data_root=data_root, user_id="1", template_rules_path=template_rules)
    assert not data_root.exists()

    data_root.mkdir()
    (data_root / "finance.db").write_bytes(b"")
    with pytest.raises(FileNotFoundError):
        provision_user(data_root=data_root, user_id="1", template_rules_path=template_rules)
    assert not (data_root / "1").exists()


def test_local_mode_provision_user_attaches_to_existing_flat_ledger(tmp_path: Path, local_mode: None) -> None:
    data_root = tmp_path / "data"
    data_root.mkdir()
    db_path = data_root / "finance.db"
    initialize_database(db_path=db_path)
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")

    report = provision_user(data_root=data_root, user_id="1", template_rules_path=template_rules)

    assert Path(report["db_path"]) == db_path.resolve()
    assert Path(report["rules_path"]) == data_root.resolve() / "rules.yaml"
    assert not (data_root / "1").exists()
