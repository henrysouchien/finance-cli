from __future__ import annotations

import time
from pathlib import Path
from textwrap import dedent

import pytest

from finance_cli.importers import (
    detect_csv_institution,
    normalize_csv,
    supported_institutions,
)
from finance_cli.importers.normalizers import (
    BUILT_IN_TIER,
    USER_TIER,
    get_normalizer_loader,
    reset_normalizer_loader_cache,
    resolve_user_normalizers_dir,
)
from finance_cli.institution_names import register_user_institution
from finance_cli.user_context import UserContext, reset_user_context, set_user_context


@pytest.fixture()
def isolated_normalizer_home(tmp_path: Path, monkeypatch):
    # User normalizers and the institution registry live beside the ledger.
    home = tmp_path / ".finance_cli"
    monkeypatch.setenv("FINANCE_CLI_DB", str(home / "finance.db"))
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)
    monkeypatch.delenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", raising=False)
    reset_normalizer_loader_cache()
    yield home
    reset_normalizer_loader_cache()


def _write_user_normalizer(
    path: Path,
    *,
    primary_key: str,
    aliases: list[str],
    source_name: str,
    detect_token: str,
    amount: str,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        dedent(
            f"""
            PRIMARY_KEY = "{primary_key}"
            ALIASES = {aliases!r}
            SOURCE_NAME = "{source_name}"

            import csv
            import io


            def detect(lines):
                return any("{detect_token}" in line for line in lines)


            def normalize(lines, file_name):
                reader = csv.DictReader(io.StringIO("".join(lines[1:])))
                rows = []
                for row in reader:
                    rows.append(
                        {{
                            "Date": row["Date"],
                            "Description": row["Description"],
                            "Amount": "{amount}",
                            "Account Type": "checking",
                            "Source": SOURCE_NAME,
                        }}
                    )
                return NormalizeResult(
                    rows=rows,
                    source_name=SOURCE_NAME,
                    warnings=[],
                    raw_row_count=len(rows),
                    skipped_row_count=0,
                )
            """
        ).strip()
        + "\n",
        encoding="utf-8",
    )
    return path


def _write_csv(path: Path, header_token: str) -> Path:
    path.write_text(
        f"{header_token}\nDate,Description,Amount\n2026-03-01,Coffee,-4.50\n",
        encoding="utf-8-sig",
    )
    return path


def test_loader_discovers_built_in_normalizers(isolated_normalizer_home: Path) -> None:
    loader = get_normalizer_loader()
    module_files = sorted(
        path
        for path in loader.built_in_dir.glob("*.py")
        if path.name != "__init__.py" and not path.name.startswith("_")
    )
    entries = loader.list_entries()

    # Every shipped module loads (a module the loader skips is lost from detection),
    # once, from its own file, as a built-in.
    assert module_files
    assert sorted(entry.file_path for entry in entries) == module_files
    assert {entry.tier for entry in entries} == {BUILT_IN_TIER}
    # The supported keys are exactly the entries' primary keys and aliases.
    assert supported_institutions() == sorted(key for entry in entries for key in entry.keys)
    for entry in entries:
        for key in entry.keys:
            assert loader.get_entry(key) is entry


def test_user_context_scopes_normalizer_dir_per_remote_user(
    isolated_normalizer_home: Path,
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "users" / "alice" / "finance.db"
    token = set_user_context(
        UserContext.from_paths(db_path=db_path, expected_user_id="alice")
    )
    try:
        assert (
            resolve_user_normalizers_dir() == db_path.parent.resolve() / "normalizers"
        )
    finally:
        reset_user_context(token)


def test_every_reader_and_writer_of_one_ledger_shares_its_normalizer_dir(
    isolated_normalizer_home: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The chat's tool call (a local-mode context, as the local program's MCP sets it)
    # writes where the web import (a user-scoped context) reads, for the same ledger.
    db_path = tmp_path / "ledger" / "finance.db"
    seen = []
    for context in (
        UserContext.from_paths(db_path=db_path, local_mode=True),
        UserContext.from_paths(db_path=db_path, expected_user_id="alice"),
    ):
        token = set_user_context(context)
        try:
            seen.append(resolve_user_normalizers_dir())
        finally:
            reset_user_context(token)
    assert seen == [db_path.parent.resolve() / "normalizers"] * 2

    # Without a context (the CLI) the configured ledger decides.
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    assert resolve_user_normalizers_dir() == db_path.parent.resolve() / "normalizers"


def test_loader_cache_switches_between_request_scoped_users(
    isolated_normalizer_home: Path,
    tmp_path: Path,
) -> None:
    alice_db = tmp_path / "users" / "alice" / "finance.db"
    bob_db = tmp_path / "users" / "bob" / "finance.db"

    token = set_user_context(
        UserContext.from_paths(db_path=alice_db, expected_user_id="alice")
    )
    try:
        register_user_institution("Demo Bank", ["demo"])
        _write_user_normalizer(
            resolve_user_normalizers_dir() / "demo_bank.py",
            primary_key="demo_bank",
            aliases=["demo"],
            source_name="Demo Bank",
            detect_token="Demo Header",
            amount="-1.00",
        )
        alice_loader = get_normalizer_loader()
        assert alice_loader.get_entry("demo_bank") is not None
    finally:
        reset_user_context(token)

    token = set_user_context(
        UserContext.from_paths(db_path=bob_db, expected_user_id="bob")
    )
    try:
        assert resolve_user_normalizers_dir() == bob_db.parent.resolve() / "normalizers"
        bob_loader = get_normalizer_loader()
        assert bob_loader.get_entry("demo_bank") is None
    finally:
        reset_user_context(token)

    token = set_user_context(
        UserContext.from_paths(db_path=alice_db, expected_user_id="alice")
    )
    try:
        assert get_normalizer_loader() is alice_loader
    finally:
        reset_user_context(token)

    token = set_user_context(
        UserContext.from_paths(db_path=bob_db, expected_user_id="bob")
    )
    try:
        assert get_normalizer_loader() is bob_loader
    finally:
        reset_user_context(token)


def test_loader_reloads_when_request_scoped_registry_appears(
    isolated_normalizer_home: Path,
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "users" / "alice" / "finance.db"
    token = set_user_context(
        UserContext.from_paths(db_path=db_path, expected_user_id="alice")
    )
    try:
        _write_user_normalizer(
            resolve_user_normalizers_dir() / "demo_bank.py",
            primary_key="demo_bank",
            aliases=["demo"],
            source_name="Demo Bank",
            detect_token="Demo Header",
            amount="-1.00",
        )
        loader = get_normalizer_loader()
        assert loader.get_entry("demo_bank") is None

        register_user_institution("Demo Bank", ["demo"])

        assert get_normalizer_loader() is loader
        assert loader.get_entry("demo_bank") is not None
    finally:
        reset_user_context(token)


def test_loader_discovers_user_generated_normalizers_and_skips_duplicates(
    isolated_normalizer_home: Path,
    tmp_path: Path,
) -> None:
    register_user_institution("Demo Bank", ["demo"])
    user_dir = resolve_user_normalizers_dir()
    _write_user_normalizer(
        user_dir / "demo_bank.py",
        primary_key="demo_bank",
        aliases=["demo"],
        source_name="Demo Bank",
        detect_token="Demo Header",
        amount="-1.00",
    )
    _write_user_normalizer(
        user_dir / "secondary_demo.py",
        primary_key="secondary_demo",
        aliases=["demo_bank"],
        source_name="Demo Bank",
        detect_token="Other Header",
        amount="-9.00",
    )
    _write_user_normalizer(
        user_dir / "apple_card.py",
        primary_key="apple_card",
        aliases=[],
        source_name="Demo Bank",
        detect_token="Conflicting Header",
        amount="-9.00",
    )

    csv_path = _write_csv(tmp_path / "demo.csv", "Demo Header")
    loader = get_normalizer_loader()

    assert loader.get_entry("demo_bank") is not None
    assert loader.get_entry("demo_bank").tier == USER_TIER
    assert loader.get_entry("secondary_demo") is None
    assert loader.get_entry("apple_card").tier == BUILT_IN_TIER
    assert detect_csv_institution(csv_path) == "demo_bank"
    assert normalize_csv(csv_path, "demo_bank").rows[0]["Amount"] == "-1.00"


def test_loader_isolates_bad_user_modules(isolated_normalizer_home: Path) -> None:
    register_user_institution("Good Bank", ["good"])
    user_dir = resolve_user_normalizers_dir()
    _write_user_normalizer(
        user_dir / "good_bank.py",
        primary_key="good_bank",
        aliases=["good"],
        source_name="Good Bank",
        detect_token="Good Header",
        amount="-1.00",
    )
    (user_dir / "broken_bank.py").write_text(
        "def this is not valid python\n", encoding="utf-8"
    )

    loader = get_normalizer_loader()

    assert loader.get_entry("good_bank") is not None
    assert loader.get_entry("broken_bank") is None


def test_loader_hot_reloads_user_module_on_mtime_change(
    isolated_normalizer_home: Path,
    tmp_path: Path,
) -> None:
    register_user_institution("Reload Bank", ["reload"])
    user_dir = resolve_user_normalizers_dir()
    module_path = _write_user_normalizer(
        user_dir / "reload_bank.py",
        primary_key="reload_bank",
        aliases=["reload"],
        source_name="Reload Bank",
        detect_token="Reload Header",
        amount="-1.00",
    )
    csv_path = _write_csv(tmp_path / "reload.csv", "Reload Header")

    first = normalize_csv(csv_path, "reload_bank")
    assert first.rows[0]["Amount"] == "-1.00"

    time.sleep(0.02)
    _write_user_normalizer(
        module_path,
        primary_key="reload_bank",
        aliases=["reload"],
        source_name="Reload Bank",
        detect_token="Reload Header",
        amount="-2.00",
    )

    second = normalize_csv(csv_path, "reload_bank")
    assert second.rows[0]["Amount"] == "-2.00"
