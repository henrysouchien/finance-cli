"""W11: one mutation idiom, canonical previews, and zero domain writes."""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import pytest

from finance_cli.__main__ import build_parser, main
from finance_cli.db import connect, initialize_database
from finance_cli.preview_guard import PREVIEW_ALLOWED_TABLES

CONTRACT_GROUPS = frozenset({
    "txn", "cat", "dedup", "rules", "rulings", "ledger", "ingest", "tax", "agent", "db",
})
# The tax-source single-row exceptions are shared with test_tax_cmd_contract.py.
DECLARED_DUAL_PATH_LEAVES = frozenset({
    ("txn", "categorize"),
    ("txn", "edit"),
    ("txn", "tag"),
    ("txn", "review"),
    ("txn", "deactivate"),
    ("txn", "transfers", "link"),
    ("txn", "transfers", "reject"),
    ("tax", "sources", "add"),
    ("tax", "sources", "link"),
    ("tax", "sources", "dismiss"),
})
PREVIEW_WRITE_ALLOWLIST = frozenset({"cost_ledger", "agent_command_outcomes"})
MUTATION_ENVELOPE = frozenset({
    "dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next",
})


def _walk(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()):
    """Walk argparse's private tree API, including deeply nested leaves."""
    subparsers = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not subparsers:
        yield path, parser
        return
    for action in subparsers:
        for name, child in action.choices.items():
            yield from _walk(child, (*path, name))


def _flags(parser: argparse.ArgumentParser) -> set[str]:
    return {flag for action in parser._actions for flag in action.option_strings}


@pytest.fixture(scope="module")
def leaves():
    return {path: leaf for path, leaf in _walk(build_parser()) if path[0] in CONTRACT_GROUPS}


def test_parser_walk_covers_every_contract_group(leaves):
    assert {path[0] for path in leaves} == CONTRACT_GROUPS
    assert DECLARED_DUAL_PATH_LEAVES <= leaves.keys()
    assert all(leaf.get_default("command_name") for leaf in leaves.values())


def test_only_declared_single_row_leaves_offer_both_mutation_flags(leaves):
    undeclared = [
        " ".join(path) for path, leaf in leaves.items()
        if {"--commit", "--dry-run"} <= _flags(leaf) and path not in DECLARED_DUAL_PATH_LEAVES
    ]
    assert not undeclared, f"R-M1/R-M2: undeclared dual-path leaves: {undeclared}"


def test_every_commit_gated_leaf_accepts_reason(leaves):
    missing = [
        " ".join(path) for path, leaf in leaves.items()
        if "--commit" in _flags(leaf) and "--reason" not in _flags(leaf)
    ]
    assert not missing, f"R-M1: --commit leaves missing --reason: {missing}"


@pytest.mark.parametrize("command", ["auto-categorize", "normalize"])
def test_category_bulk_commands_have_only_explicit_commit_flags(leaves, command):
    leaf = leaves[("cat", command)]
    assert {"--commit", "--reason"} <= _flags(leaf)
    assert "--dry-run" not in _flags(leaf)
    assert leaf.get_default("commit") is False


def test_multi_row_id_mutators_accept_ids_file(leaves):
    mutators = {
        path: leaf for path, leaf in leaves.items()
        if "--ids" in _flags(leaf) and {"--commit", "--dry-run"} & _flags(leaf)
    }
    assert mutators, "Parser walk found no multi-row ID mutators"
    missing = [
        " ".join(path) for path, leaf in mutators.items()
        if "--ids-file" not in _flags(leaf)
    ]
    assert not missing, f"Multi-row ID mutators missing --ids-file: {missing}"


@pytest.mark.parametrize("command", ["reset", "restore", "backup-prune"])
def test_irreversible_database_operations_require_yes(leaves, command):
    leaf = leaves[("db", command)]
    assert "--yes" in _flags(leaf)
    assert leaf.get_default("yes") is False


@pytest.fixture()
def seeded_db(tmp_path: Path, monkeypatch, capsys) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_USER_ID", "default")
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "off")
    initialize_database(path)
    (tmp_path / "rules.yaml").write_text(
        "category_aliases:\n  Contract legacy food: Groceries\n", encoding="utf-8",
    )
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
            "VALUES ('contract-account', 'Test Bank', 'Checking 1234', 'checking', '1234')"
        )
        conn.execute(
            "INSERT INTO categories (id, name) VALUES "
            "('contract-legacy', 'Contract legacy food'), "
            "('contract-grocery', 'Groceries'), ('contract-utilities', 'Utilities')"
        )
        grocery = "contract-grocery"
        for row_id, description, category in [
            ("contract-a", "CONTRACT MARKET", None),
            ("contract-b", "CONTRACT MARKET", None),
            ("contract-legacy-txn", "CONTRACT LEGACY", "contract-legacy"),
            ("contract-phone", "CONTRACT PHONE", None),
        ]:
            conn.execute(
                "INSERT INTO transactions "
                "(id, account_id, dedupe_key, date, description, amount_cents, source, category_id) "
                "VALUES (?, 'contract-account', ?, '2025-03-01', ?, -1000, 'csv_import', ?)",
                (row_id, f"key:{row_id}", description, category),
            )
        conn.execute(
            "INSERT INTO vendor_memory "
            "(id, description_pattern, category_id, is_confirmed, is_enabled) "
            "VALUES ('contract-memory', 'contract market', ?, 1, 1)", (grocery,),
        )
        conn.execute(
            "INSERT INTO contractors (id, name, data_origin) VALUES "
            "('contract-person', 'Jane Doe', 'user'), ('contract-seed', 'Sample contractor', 'seed')"
        )
        conn.commit()
    # Real active rule: the apply preview must plan an actual ledger edit.
    code = main([
        "rulings", "add", "--label", "Contract phone", "--description-contains", "contract phone",
        "--business-category", "Utilities", "--use-type", "Business", "--source", "user",
        "--evidence", '{"quote":"phone is business","origin":"chat","captured_at":"2026-10-22"}',
        "--commit", "--reason", "Seed mutation contract fixture",
    ])
    output = capsys.readouterr().out
    assert code == 0, output
    assert json.loads(output)["status"] == "success"
    (tmp_path / "routes.json").write_text(json.dumps([
        {"match": {"last4": "1234", "filename_glob": "contract*.pdf"}, "account_id": "contract-account"},
    ]), encoding="utf-8")
    (tmp_path / "pairs.json").write_text(json.dumps([
        {"keep_id": "contract-a", "remove_id": "contract-b", "decision": "keep_both", "reason": "Distinct purchases"},
    ]), encoding="utf-8")
    (tmp_path / "form.pdf").write_bytes(b"%PDF-1.7\ncontract fixture\n%%EOF\n")
    return path


def _snapshot(path: Path) -> dict[str, tuple]:
    """Compare values, not counts: updates and insert/delete pairs must be caught."""
    with connect(path) as conn:
        schema = tuple(tuple(row) for row in conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        ))
        state = {"__schema__": schema}
        tables = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").fetchall()
        for row in tables:
            name = row[0]
            if name in PREVIEW_WRITE_ALLOWLIST:
                continue
            quoted = '"' + name.replace('"', '""') + '"'
            state[name] = tuple(sorted((tuple(r) for r in conn.execute(f"SELECT * FROM {quoted}")), key=repr))
        return state


@pytest.mark.parametrize("contents", [
    '["contract-b", "contract-extra", "contract-b"]',
    "contract-b\ncontract-extra\ncontract-b\n",
], ids=["json", "newline"])
@pytest.mark.parametrize("inline_ids", [None, "contract-b,contract-b"], ids=["file-only", "combined"])
def test_same_source_ids_file_deactivates_selected_rows(
    seeded_db, monkeypatch, contents, inline_ids,
):
    from finance_cli.commands import dedup_cmd

    ids_path = seeded_db.parent / "selected-ids.txt"
    ids_path.write_text(contents, encoding="utf-8")
    args = build_parser().parse_args([
        "dedup", "same-source", "--ids-file", str(ids_path),
        "--commit", "--reason", "Reviewed same-source duplicates",
        *(["--ids", inline_ids] if inline_ids else []),
    ])
    requested = []
    apply = dedup_cmd.apply_same_source_dedup

    def capture_apply(conn, ids, candidate_ids, groups):
        requested.extend(ids)
        return apply(conn, ids, candidate_ids, groups)

    monkeypatch.setattr(dedup_cmd, "apply_same_source_dedup", capture_apply)
    monkeypatch.setattr(dedup_cmd, "backup_database", lambda **kwargs: seeded_db.parent / "backup.db")
    with connect(seeded_db) as conn:
        conn.execute(
            "INSERT INTO transactions "
            "(id, account_id, dedupe_key, date, description, amount_cents, source) "
            "VALUES ('contract-extra', 'contract-account', 'key:contract-extra', "
            "'2025-03-01', 'CONTRACT MARKET', -1000, 'csv_import')"
        )
        conn.commit()
        result = dedup_cmd.handle_same_source(args, conn)
        active = {
            row["id"]: row["is_active"] for row in conn.execute(
                "SELECT id, is_active FROM transactions "
                "WHERE id IN ('contract-a', 'contract-b', 'contract-extra')"
            )
        }
    assert requested == ["contract-b", "contract-extra"]
    assert result["data"]["deactivated"] == 2
    assert result["data"]["rejected"] == []
    assert active == {"contract-a": 1, "contract-b": 0, "contract-extra": 0}


@pytest.mark.parametrize(("contents", "commit", "message"), [
    (None, True, "Cannot read --ids-file"),
    ("[broken", True, "not valid JSON"),
    ("[1]", True, "JSON list of id strings"),
    (" \n", True, "contains no transaction ids"),
    ('["contract-b"]', False, "requires --commit"),
], ids=["missing", "invalid-json", "non-string-id", "empty", "without-commit"])
def test_same_source_ids_file_errors_do_not_write(
    seeded_db, monkeypatch, contents, commit, message,
):
    from finance_cli.commands import dedup_cmd

    ids_path = seeded_db.parent / "invalid-ids.txt"
    if contents is not None:
        ids_path.write_text(contents, encoding="utf-8")
    args = build_parser().parse_args([
        "dedup", "same-source", "--ids-file", str(ids_path),
        *(["--commit", "--reason", "Reviewed duplicates"] if commit else []),
    ])

    def unexpected_write(*args, **kwargs):
        pytest.fail("Invalid ID-file selection must not back up or mutate the database")

    monkeypatch.setattr(dedup_cmd, "backup_database", unexpected_write)
    monkeypatch.setattr(dedup_cmd, "apply_same_source_dedup", unexpected_write)
    before = _snapshot(seeded_db)
    with connect(seeded_db) as conn:
        with pytest.raises(ValueError, match=message):
            dedup_cmd.handle_same_source(args, conn)
    assert _snapshot(seeded_db) == before


PREVIEW_CASES = [
    pytest.param(["txn", "set-use-type", "--ids", "contract-a,contract-b", "--use-type", "Business"], id="txn-set-use-type"),
    pytest.param(["cat", "auto-categorize"], id="cat-auto-categorize-no-flags"),
    pytest.param(["cat", "normalize"], id="cat-normalize-no-flags"),
    pytest.param(["dedup", "config", "set", "--date-lag-days", "4"], id="dedup-config-set"),
    pytest.param(["dedup", "decide", "--pairs", "{root}/pairs.json"], id="dedup-decide"),
    pytest.param(["rulings", "add", "--label", "Market", "--description-contains", "market",
                  "--business-category", "Groceries", "--use-type", "Business", "--source", "agent"], id="rulings-add"),
    pytest.param(["rulings", "apply", "--year", "2025"], id="rulings-apply"),
    pytest.param(["ingest", "labels", "add", "--figure", "closing", "--label", "Contract Closing Balance"], id="ingest-labels-add"),
    pytest.param(["ingest", "routes", "add", "--account-map", "{root}/routes.json"], id="ingest-routes-add"),
    pytest.param(["db", "seed", "mark", "--ids", "contract-person", "--origin", "seed"], id="db-seed-mark"),
    pytest.param(["db", "seed", "purge"], id="db-seed-purge"),
    pytest.param(["tax", "profile", "set", "--year", "2025", "filing.status", "single"], id="tax-profile-set"),
    pytest.param(["agent", "artifact", "put", "--file", "{root}/form.pdf"], id="agent-artifact-put"),
]


@pytest.mark.parametrize("argv", PREVIEW_CASES)
def test_mutation_previews_return_canonical_envelope_without_domain_writes(seeded_db, capsys, argv):
    assert PREVIEW_ALLOWED_TABLES == PREVIEW_WRITE_ALLOWLIST
    argv = [token.replace("{root}", str(seeded_db.parent)) for token in argv]
    before = _snapshot(seeded_db)
    code = main(argv)
    output = capsys.readouterr().out
    assert code == 0, output
    payload = json.loads(output)
    assert payload["status"] == "success", payload
    data = payload["data"]
    assert MUTATION_ENVELOPE <= data.keys()
    assert data["dry_run"] is True
    assert isinstance(data["would_change"], int) and data["would_change"] > 0, data
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", data["plan_hash"]), data
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert isinstance(data["next"], str) and data["next"].startswith("finance_cli "), data
    if argv[:2] in (["cat", "auto-categorize"], ["cat", "normalize"]):
        assert "--commit" in data["next"], data
    after = _snapshot(seeded_db)
    changed = sorted(table for table in before.keys() | after.keys() if before.get(table) != after.get(table))
    assert not changed, f"Preview changed non-allowlisted tables: {changed}"


def test_readme_documents_the_agent_mutation_contract():
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    section = readme.split("## Agent contract\n", 1)[1].split("\n## ", 1)[0]
    for rule in ("R-M1", "R-M2", "R-M3", "R-M4"):
        assert rule in section
    for path in DECLARED_DUAL_PATH_LEAVES:
        assert f"`{' '.join(path)}`" in section
    for item in (*MUTATION_ENVELOPE, *PREVIEW_WRITE_ALLOWLIST, "--commit", "--reason", "--dry-run", "--yes"):
        assert item in section
