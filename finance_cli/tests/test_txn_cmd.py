"""CLI tests for W9: txn list/categorize/deactivate flags (--include-inactive, --fields, --ids-file, --reason)."""

from __future__ import annotations

import json
import shlex
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.categorizer import normalize_description
from finance_cli.db import connect, initialize_database

ENVELOPE_KEYS = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type) "
            "VALUES ('acct-1', 'Test Bank', 'Checking', 'checking')"
        )
        conn.commit()
    return path


def _category(conn, name: str) -> str:
    conn.execute(
        "INSERT OR IGNORE INTO categories (id, name, is_income, is_system) VALUES (?, ?, 0, 0)",
        (f"cat-{name.lower().replace(' ', '-')}", name),
    )
    return str(conn.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()["id"])


def _txn(
    conn,
    txn_id: str,
    *,
    description: str = "ACME SOFTWARE",
    amount_cents: int = -1200,
    use_type: str | None = None,
    category: str | None = None,
    is_active: int = 1,
    inactive_reason: str | None = None,
    is_reviewed: int = 0,
) -> None:
    category_id = _category(conn, category) if category else None
    conn.execute(
        """
        INSERT INTO transactions (
            id, date, description, amount_cents, category_id, use_type, account_id, source,
            is_reviewed, is_active, inactive_reason
        ) VALUES (?, '2025-03-01', ?, ?, ?, ?, 'acct-1', 'manual', ?, ?, ?)
        """,
        (txn_id, description, amount_cents, category_id, use_type, is_reviewed, is_active, inactive_reason),
    )


def _run(argv: list[str], capsys, *, expect_code: int = 0) -> dict:
    code = main(argv)
    out = capsys.readouterr().out
    assert code == expect_code, out
    return json.loads(out)


def _fail(argv: list[str], capsys) -> str:
    code = main(argv)
    assert code != 0
    return capsys.readouterr().out


def _ids_file(tmp_path: Path, ids: list[str], *, as_json: bool = False) -> Path:
    path = tmp_path / "ids.json" if as_json else tmp_path / "ids.txt"
    path.write_text(json.dumps(ids) if as_json else "\n".join(ids) + "\n", encoding="utf-8")
    return path


def _active_flags(db_path: Path) -> dict[str, int]:
    with connect(db_path) as conn:
        return {str(r["id"]): int(r["is_active"]) for r in conn.execute("SELECT id, is_active FROM transactions")}


def _batches(db_path: Path) -> list[dict]:
    with connect(db_path) as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM ledger_batches ORDER BY created_at, id")]


def _seed_active(db_path: Path, count: int = 4) -> list[str]:
    ids = [f"d{index}" for index in range(count)]
    with connect(db_path) as conn:
        for index, txn_id in enumerate(ids):
            _txn(conn, txn_id, description=f"DUP {index}", amount_cents=-(500 + index), category="Software")
        conn.commit()
    return ids


# --- txn list -------------------------------------------------------------------------------


def _seed_list(db_path: Path) -> None:
    with connect(db_path) as conn:
        _txn(conn, "a1", description="ACTIVE ONE", use_type="Business")
        _txn(conn, "a2", description="ACTIVE TWO")
        _txn(conn, "i1", description="GONE ONE", is_active=0, inactive_reason="user", use_type="Business")
        conn.commit()


def _listed(argv: list[str], capsys) -> list[dict]:
    return _run(["txn", "list", "--limit", "100", *argv], capsys)["data"]["transactions"]


def test_list_hides_inactive_by_default_and_include_inactive_shows_them(db_path: Path, capsys) -> None:
    _seed_list(db_path)
    assert {row["id"] for row in _listed([], capsys)} == {"a1", "a2"}
    assert {row["id"] for row in _listed(["--include-inactive"], capsys)} == {"a1", "a2", "i1"}
    business = _listed(["--use-type", "Business", "--account-id", "acct-1", "--include-inactive"], capsys)
    assert {row["id"] for row in business} == {"a1", "i1"}


def test_list_cli_prints_every_returned_row_and_how_to_see_the_rest(db_path: Path, capsys) -> None:
    # TaxPass7: `--limit 500 --format cli` returned 132 rows but printed 50.
    _seed_active(db_path, 60)
    assert main(["txn", "list", "--limit", "60", "--format", "cli"]) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert sum(1 for line in lines if " DUP " in line) == 60
    assert lines[-1] == "returned=60 total=60"

    assert main(["txn", "list", "--limit", "25", "--offset", "5", "--format", "cli"]) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert sum(1 for line in lines if " DUP " in line) == 25
    assert lines[-1] == "returned=25 total=60; the next rows: the same command with --offset 30 (or a higher --limit)"


def test_list_fields_projects_in_requested_order(db_path: Path, capsys) -> None:
    _seed_list(db_path)
    rows = _listed(["--include-inactive", "--fields", "id,date,amount_cents,inactive_reason"], capsys)
    assert len(rows) == 3
    assert all(list(row) == ["id", "date", "amount_cents", "inactive_reason"] for row in rows)
    by_id = {row["id"]: row for row in rows}
    assert by_id["i1"]["inactive_reason"] == "user"
    assert by_id["a1"]["inactive_reason"] is None

    derived = _listed(["--fields", "category_name,amount,description"], capsys)
    assert all(list(row) == ["category_name", "amount", "description"] for row in derived)
    assert {row["amount"] for row in derived} == {-12.0}


def test_list_fields_rejects_unknown_and_empty_fields(db_path: Path, capsys) -> None:
    _seed_list(db_path)
    out = _fail(["txn", "list", "--fields", "id,not_a_field"], capsys)
    assert "Unknown --fields: not_a_field" in out
    assert "--fields must name at least one field" in _fail(["txn", "list", "--fields", ","], capsys)


def test_list_fields_names_the_accepted_fields_in_its_help_and_error(db_path: Path, capsys) -> None:
    # TaxPass5 asked for `category`; the field is `category_name`, and both the help and the refusal name it.
    _seed_list(db_path)
    with pytest.raises(SystemExit):
        main(["txn", "list", "--help"])
    help_text = " ".join(capsys.readouterr().out.split())
    assert "--fields FIELDS Comma-separated fields to return, any of: id, date," in help_text
    assert "category_name" in help_text
    out = _fail(["txn", "list", "--fields", "id,category"], capsys)
    assert "Unknown --fields: category; valid fields:" in out and "category_name" in out


def test_list_ids_file_and_ids_select_exactly_those_rows(db_path: Path, tmp_path: Path, capsys) -> None:
    _seed_list(db_path)
    text_file = _ids_file(tmp_path, ["a2", "i1"])
    assert {row["id"] for row in _listed(["--ids-file", str(text_file)], capsys)} == {"a2"}
    both = _listed(["--ids-file", str(text_file), "--include-inactive", "--fields", "id"], capsys)
    assert {row["id"] for row in both} == {"a2", "i1"}

    json_file = _ids_file(tmp_path, ["a1", "i1"], as_json=True)
    assert {row["id"] for row in _listed(["--ids-file", str(json_file), "--include-inactive"], capsys)} == {"a1", "i1"}
    assert {row["id"] for row in _listed(["--ids", "a1,a2", "--ids-file", str(json_file)], capsys)} == {"a1", "a2"}


def test_list_include_inactive_fields_ids_file_together(db_path: Path, tmp_path: Path, capsys) -> None:
    _seed_list(db_path)
    path = _ids_file(tmp_path, ["a1", "i1"])
    payload = _run(
        [
            "txn", "list", "--include-inactive", "--ids-file", str(path),
            "--fields", "id,is_active,inactive_reason", "--limit", "5",
        ],
        capsys,
    )
    rows = {row["id"]: row for row in payload["data"]["transactions"]}
    assert rows == {
        "a1": {"id": "a1", "is_active": 1, "inactive_reason": None},
        "i1": {"id": "i1", "is_active": 0, "inactive_reason": "user"},
    }
    assert payload["data"]["pagination"]["total_count"] == 2


def test_list_ids_file_missing_or_empty_is_a_validation_error(db_path: Path, tmp_path: Path, capsys) -> None:
    _seed_list(db_path)
    assert "Cannot read --ids-file" in _fail(["txn", "list", "--ids-file", str(tmp_path / "nope.txt")], capsys)
    empty = tmp_path / "empty.txt"
    empty.write_text("\n", encoding="utf-8")
    assert "contains no transaction ids" in _fail(["txn", "list", "--ids-file", str(empty)], capsys)


# --- txn search -----------------------------------------------------------------------------


def test_search_limit_caps_matches(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        for index in range(3):
            _txn(conn, f"s{index}", description=f"STARBUCKS {index}")
        conn.commit()
    assert len(_run(["txn", "search", "--query", "STARBUCKS"], capsys)["data"]["transactions"]) == 3
    assert len(_run(["txn", "search", "--query", "STARBUCKS", "--limit", "2"], capsys)["data"]["transactions"]) == 2
    assert "--limit must be >= 1" in _fail(["txn", "search", "--query", "STARBUCKS", "--limit", "0"], capsys)


def test_search_matches_amounts_in_either_direction(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "bistro", description="SYNTHETIC BISTRO", amount_cents=-4500)
        _txn(conn, "refund", description="SYNTHETIC REFUND", amount_cents=4500)
        _txn(conn, "grocer", description="SYNTHETIC GROCER", amount_cents=-120000)
        conn.commit()
    for query in ("45", "45.00", "$45", "-45.00"):
        ids = {row["id"] for row in _run(["txn", "search", "--query", query], capsys)["data"]["transactions"]}
        assert ids == {"bistro", "refund"}, query
    assert [row["id"] for row in _run(["txn", "search", "--query", "$1,200"], capsys)["data"]["transactions"]] == ["grocer"]
    assert _run(["txn", "search", "--query", "46"], capsys)["data"]["transactions"] == []


# --- txn review --------------------------------------------------------------------------


def _reviewed(db_path: Path) -> dict[str, int]:
    with connect(db_path) as conn:
        return {row["id"]: row["is_reviewed"] for row in conn.execute("SELECT id, is_reviewed FROM transactions")}


def test_review_marks_a_set_of_ids_together(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        for txn_id in ("r1", "r2", "r3"):
            _txn(conn, txn_id)
        conn.commit()
    data = _run(["txn", "review", "r1,r2"], capsys)["data"]
    assert data["transaction_ids"] == ["r1", "r2"] and data["updated"] == 2 and data["is_reviewed"] is True
    assert _reviewed(db_path) == {"r1": 1, "r2": 1, "r3": 0}


def test_review_with_a_missing_or_inactive_id_writes_nothing(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "valid")
        _txn(conn, "gone", is_active=0, inactive_reason="dedup")
        conn.commit()
    assert "missing" in _fail(["txn", "review", "valid,missing"], capsys)
    assert "gone" in _fail(["txn", "review", "gone"], capsys)
    assert _reviewed(db_path) == {"valid": 0, "gone": 0}


# --- txn categorize --ids-file / --reason --------------------------------------------------


def test_categorize_ids_file_reason_previews_then_commit_records_reason(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 3)
    with connect(db_path) as conn:
        _category(conn, "Dining")
        conn.commit()
    path = _ids_file(tmp_path, ids[:2])
    base = ["txn", "categorize", "--ids-file", str(path), "--category", "Dining", "--reason", "user: these are meals"]

    preview = _run([*base, "--dry-run"], capsys)["data"]
    assert ENVELOPE_KEYS <= set(preview)
    assert preview["dry_run"] is True and preview["would_change"] == 2 and preview["batch_id"] is None
    assert f"--ids-file {path}" in preview["next"] and "--reason" in preview["next"]
    default_preview = _run(base, capsys)["data"]
    assert default_preview["dry_run"] is True and default_preview["plan_hash"] == preview["plan_hash"]
    with connect(db_path) as conn:
        names = {r["name"] for r in conn.execute("SELECT c.name FROM transactions t JOIN categories c ON c.id = t.category_id")}
    assert names == {"Software"}
    assert _batches(db_path) == []

    committed = _run([*base, "--commit", "--expect-plan", preview["plan_hash"]], capsys)["data"]
    assert committed["dry_run"] is False and committed["would_change"] == 2 and committed["batch_id"]
    (batch,) = _batches(db_path)
    assert (batch["op"], batch["reason"], batch["rows_changed"]) == ("txn.categorize", "user: these are meals", 2)
    with connect(db_path) as conn:
        dining = {r["id"] for r in conn.execute("SELECT t.id FROM transactions t JOIN categories c ON c.id = t.category_id WHERE c.name = 'Dining'")}
    assert dining == set(ids[:2])


def test_categorize_bulk_preview_next_runs_as_printed(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 2)
    with connect(db_path) as conn:
        _category(conn, "Dining")
        conn.commit()
    path = _ids_file(tmp_path, ids)
    preview = _run(
        ["txn", "categorize", "--bulk", "--ids-file", str(path), "--category", "Dining", "--reason", "user: meals"],
        capsys,
    )["data"]
    assert preview["next"].startswith(f"finance_cli txn categorize --bulk --ids-file {path} ")
    committed = _run(shlex.split(preview["next"])[1:], capsys)["data"]
    assert committed["dry_run"] is False and committed["would_change"] == 2


def test_categorize_ids_file_and_ids_are_combined(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 3)
    with connect(db_path) as conn:
        _category(conn, "Dining")
        conn.commit()
    path = _ids_file(tmp_path, [ids[0]])
    preview = _run(
        ["txn", "categorize", "--ids", ids[1], "--ids-file", str(path), "--category", "Dining"], capsys
    )["data"]
    assert preview["would_change"] == 2 and preview["matched"] == 2


def test_single_id_categorize_use_type_is_guarded_and_recorded(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "u1", description="ACME")
        _txn(conn, "u2", description="REVIEWED", is_reviewed=1)
        conn.commit()

    dry = _run(["txn", "categorize", "u1", "--use-type", "Business", "--dry-run"], capsys)["data"]
    assert dry["dry_run"] is True and dry["would_change"] == 1 and dry["transaction_id"] == "u1"
    assert _batches(db_path) == []

    done = _run(["txn", "categorize", "u1", "--use-type", "Business"], capsys)["data"]
    assert done["transaction_id"] == "u1" and done["batch_id"]
    assert done["previous"] == {"use_type": None} and done["updated"] == {"use_type": "Business"}
    (batch,) = _batches(db_path)
    assert batch["reason"] == "txn categorize u1"
    with connect(db_path) as conn:
        assert conn.execute("SELECT use_type FROM transactions WHERE id = 'u1'").fetchone()["use_type"] == "Business"

    # An explicit single id keeps working on reviewed rows (no --include-reviewed needed).
    _run(["txn", "categorize", "u2", "--use-type", "Personal"], capsys)
    with connect(db_path) as conn:
        assert conn.execute("SELECT use_type FROM transactions WHERE id = 'u2'").fetchone()["use_type"] == "Personal"


def test_single_id_categorize_use_type_skips_inactive_rows(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "gone", is_active=0, inactive_reason="user")
        conn.commit()
    data = _run(["txn", "categorize", "gone", "--use-type", "Business"], capsys)["data"]
    assert data["would_change"] == 0 and data["batch_id"] is None and data["updated"] == {}
    with connect(db_path) as conn:
        assert conn.execute("SELECT use_type FROM transactions WHERE id = 'gone'").fetchone()["use_type"] is None


def test_categorize_remember_writes_rules_only_when_the_batch_commits(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "r1", description="STARBUCKS 1")
        _category(conn, "Dining")
        conn.commit()
    base = ["txn", "categorize", "--ids", "r1", "--category", "Dining", "--remember", "--reason", "meals"]
    out = _fail([*base, "--commit", "--expect-plan", "sha256:stale"], capsys)
    assert "Nothing was saved" in out
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"] == 0
    assert _batches(db_path) == []

    data = _run([*base, "--commit"], capsys)["data"]
    assert data["batch_id"] and data["remembered_count"] == 1
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"] == 1


def test_commit_rejects_placeholder_reasons(db_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 1)
    for placeholder in ("...", "<reason>", '"..."', "<why>", "user said <why this change>"):
        assert "replace it with your own words" in _fail(
            ["txn", "deactivate", "--ids", ids[0], "--commit", "--reason", placeholder], capsys
        )
    assert "placeholder" in _fail(
        ["txn", "categorize", "--ids", ids[0], "--use-type", "Business", "--commit", "--reason", "<reason>"], capsys
    )
    assert _active_flags(db_path) == {ids[0]: 1}
    assert _batches(db_path) == []


# --- txn deactivate: multi-id (preview-by-default) -------------------------------------------


def test_deactivate_ids_file_without_commit_writes_nothing(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 4)
    path = _ids_file(tmp_path, ids)
    payload = _run(["txn", "deactivate", "--ids-file", str(path)], capsys)
    data = payload["data"]
    assert ENVELOPE_KEYS <= set(data)
    assert data["dry_run"] is True and data["op"] == "txn.deactivate"
    assert data["matched"] == len(ids) and data["would_change"] == len(ids) and data["unchanged"] == 0
    assert data["batch_id"] is None and data["backup_path"] is None
    assert data["plan_hash"].startswith("sha256:")
    assert f"txn deactivate --ids-file {path} --commit --expect-plan {data['plan_hash']}" in data["next"]
    assert payload["summary"]["total_transactions"] == len(ids)
    assert set(_active_flags(db_path).values()) == {1}
    assert _batches(db_path) == []


def test_deactivate_ids_file_dry_run_reports_would_change(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 4)
    path = _ids_file(tmp_path, ids, as_json=True)
    data = _run(["txn", "deactivate", "--ids-file", str(path), "--dry-run"], capsys)["data"]
    assert data["dry_run"] is True and data["would_change"] == len(ids)
    assert set(_active_flags(db_path).values()) == {1}
    assert _batches(db_path) == []
    assert "--dry-run and --commit are mutually exclusive" in _fail(
        ["txn", "deactivate", "--ids-file", str(path), "--dry-run", "--commit"], capsys
    )


def test_deactivate_commit_deactivates_exactly_the_file_ids_and_undo_restores(
    db_path: Path, tmp_path: Path, capsys
) -> None:
    ids = _seed_active(db_path, 4)
    path = _ids_file(tmp_path, ids[:3])
    preview = _run(["txn", "deactivate", "--ids-file", str(path), "--reason", "confirmed duplicates"], capsys)["data"]

    committed = _run(
        [
            "txn", "deactivate", "--ids-file", str(path), "--reason", "confirmed duplicates",
            "--commit", "--expect-plan", preview["plan_hash"], "--expect-rows", "3",
        ],
        capsys,
    )["data"]
    assert committed["dry_run"] is False and committed["would_change"] == 3
    assert committed["plan_hash"] == preview["plan_hash"]
    assert committed["batch_id"] and committed["backup_path"]
    assert committed["next"] == f'finance_cli ledger undo {committed["batch_id"]} --commit --reason "..."'
    assert _active_flags(db_path) == {"d0": 0, "d1": 0, "d2": 0, "d3": 1}

    with connect(db_path) as conn:
        rows = conn.execute(
            "SELECT id, inactive_reason, removed_at FROM transactions WHERE is_active = 0 ORDER BY id"
        ).fetchall()
    assert [(r["id"], r["inactive_reason"]) for r in rows] == [("d0", "user"), ("d1", "user"), ("d2", "user")]
    assert all(r["removed_at"] for r in rows)
    (batch,) = _batches(db_path)
    assert (batch["op"], batch["reason"], batch["rows_changed"]) == ("txn.deactivate", "confirmed duplicates", 3)
    assert json.loads(batch["selector_json"]) == {"ids": ids[:3]}

    undone = _run(["ledger", "undo", committed["batch_id"], "--commit", "--reason", "changed mind"], capsys)
    assert undone["data"]["would_change"] == 3
    assert set(_active_flags(db_path).values()) == {1}
    with connect(db_path) as conn:
        restored = conn.execute("SELECT inactive_reason, removed_at FROM transactions WHERE id = 'd0'").fetchone()
    assert (restored["inactive_reason"], restored["removed_at"]) == (None, None)


def test_deactivate_commit_without_reason_uses_default_reason(db_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 2)
    data = _run(["txn", "deactivate", "--ids", ",".join(ids), "--commit"], capsys)["data"]
    assert data["would_change"] == 2
    (batch,) = _batches(db_path)
    assert batch["reason"] == "txn deactivate"


def test_deactivate_expect_rows_mismatch_aborts_without_writing(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 4)
    path = _ids_file(tmp_path, ids)
    out = _fail(["txn", "deactivate", "--ids-file", str(path), "--commit", "--expect-rows", "3"], capsys)
    assert "expected 3 rows" in out
    assert set(_active_flags(db_path).values()) == {1}
    assert _batches(db_path) == []


def test_deactivate_stale_plan_hash_aborts_without_writing(db_path: Path, tmp_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 3)
    path = _ids_file(tmp_path, ids)
    preview = _run(["txn", "deactivate", "--ids-file", str(path)], capsys)["data"]
    with connect(db_path) as conn:
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'dedup' WHERE id = 'd0'")
        conn.commit()
    out = _fail(
        ["txn", "deactivate", "--ids-file", str(path), "--commit", "--expect-plan", preview["plan_hash"]], capsys
    )
    assert "Nothing was saved" in out
    assert _active_flags(db_path) == {"d0": 0, "d1": 1, "d2": 1}
    assert _batches(db_path) == []


def test_deactivate_already_inactive_ids_are_unchanged_and_unknown_ids_abort(
    db_path: Path, tmp_path: Path, capsys
) -> None:
    ids = _seed_active(db_path, 2)
    with connect(db_path) as conn:
        _txn(conn, "off", is_active=0, inactive_reason="dedup")
        conn.commit()
    data = _run(["txn", "deactivate", "--ids", f"{ids[0]},{ids[1]},off"], capsys)["data"]
    assert data["matched"] == 3 and data["would_change"] == 2 and data["unchanged"] == 1

    assert "not found: nope" in _fail(["txn", "deactivate", "--ids", f"{ids[0]},nope"], capsys)

    only_inactive = _run(["txn", "deactivate", "--ids", "off", "--commit"], capsys)["data"]
    assert only_inactive["would_change"] == 0 and only_inactive["batch_id"] is None
    assert _batches(db_path) == []


def test_deactivate_comma_positional_is_multi_id_and_preview_by_default(db_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 2)
    data = _run(["txn", "deactivate", ",".join(ids)], capsys)["data"]
    assert data["dry_run"] is True and data["would_change"] == 2
    assert set(_active_flags(db_path).values()) == {1}


def test_deactivate_requires_an_id(db_path: Path, capsys) -> None:
    assert "txn id is required" in _fail(["txn", "deactivate"], capsys)


# --- txn deactivate: single id stays a declared dual-path leaf -----------------------------------


def test_single_id_deactivate_commits_by_default_with_legacy_shape(db_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 2)
    data = _run(["txn", "deactivate", ids[0]], capsys)["data"]
    assert data["transaction_id"] == ids[0] and data["deactivated"] is True
    assert set(data["previous"]) == {"is_active", "removed_at", "date", "description", "amount"}
    assert "dry_run" not in data
    assert _active_flags(db_path) == {ids[0]: 0, ids[1]: 1}
    assert _batches(db_path) == []

    again = _run(["txn", "deactivate", ids[0], "--commit"], capsys)["data"]
    assert again["deactivated"] is False


def test_single_id_deactivate_dry_run_previews_without_writing(db_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 1)
    data = _run(["txn", "deactivate", ids[0], "--dry-run"], capsys)["data"]
    assert data["dry_run"] is True and data["would_deactivate"] is True and data["saved"] is False
    assert "deactivated" not in data
    assert _active_flags(db_path) == {ids[0]: 1}


def test_single_id_deactivate_rejects_multi_id_only_flags(db_path: Path, capsys) -> None:
    ids = _seed_active(db_path, 1)
    assert "multi-id" in _fail(["txn", "deactivate", ids[0], "--expect-rows", "1"], capsys)
    assert "mutually exclusive" in _fail(["txn", "deactivate", ids[0], "--dry-run", "--commit"], capsys)
    assert _active_flags(db_path) == {ids[0]: 1}


def test_deactivate_is_a_declared_dual_path_leaf() -> None:
    from finance_cli.__main__ import build_parser

    parser = build_parser()
    txn_parser = next(action for action in parser._actions if hasattr(action, "choices") and action.choices and "txn" in action.choices).choices["txn"]
    leaf = next(action for action in txn_parser._actions if hasattr(action, "choices") and action.choices and "deactivate" in action.choices).choices["deactivate"]
    assert leaf.get_default("_dual_path_leaf") is True
    flags = {opt for action in leaf._actions for opt in action.option_strings}
    assert {"--commit", "--dry-run", "--ids", "--ids-file", "--reason", "--expect-plan", "--expect-rows"} <= flags


def test_single_id_categorize_use_type_remember_links_rule_and_memory_undo_removes_it(
    db_path: Path, capsys
) -> None:
    with connect(db_path) as conn:
        _txn(conn, "t5", description="JOES DINER")
        _category(conn, "Dining")
        conn.commit()

    data = _run(
        ["txn", "categorize", "t5", "--category", "Dining", "--use-type", "Business", "--remember"], capsys
    )["data"]
    assert data["remembered_rule_id"]
    with connect(db_path) as conn:
        row = conn.execute(
            "SELECT category_rule_id FROM transactions WHERE id = 't5'"
        ).fetchone()
        assert row["category_rule_id"] == data["remembered_rule_id"]
        assert conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"] == 1
        rule = conn.execute("SELECT id FROM vendor_memory").fetchone()
        assert rule["id"] == data["remembered_rule_id"]

    undo = _run(["cat", "memory", "undo", "t5"], capsys)["data"]
    assert undo["removed_rule_id"] == data["remembered_rule_id"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"] == 0


@pytest.mark.parametrize("existing_rule", [False, True])
def test_single_id_categorize_remember_ledger_undo_restores_transaction_and_rule(
    db_path: Path, capsys, existing_rule: bool
) -> None:
    with connect(db_path) as conn:
        _txn(conn, "t5", description="JOES DINER", category="Groceries", use_type="Personal")
        _category(conn, "Dining")
        if existing_rule:
            conn.execute(
                "INSERT INTO vendor_memory (id, description_pattern, category_id, use_type, confidence, is_enabled, is_confirmed) VALUES ('vm-old', 'JOES DINER', ?, 'Business', 0.5, 0, 0)",
                (_category(conn, "Groceries"),),
            )
            conn.execute(
                "UPDATE transactions SET category_rule_id='vm-old', category_source='vendor_memory' WHERE id='t5'"
            )
        conn.commit()
        before = dict(conn.execute("SELECT * FROM transactions WHERE id='t5'").fetchone())
        rules_before = [dict(r) for r in conn.execute("SELECT * FROM vendor_memory")]

    data = _run(
        ["txn", "categorize", "t5", "--category", "Dining", "--use-type", "Business", "--remember"], capsys
    )["data"]
    assert data["batch_id"]
    undo = _run(
        ["ledger", "undo", data["batch_id"], "--commit", "--reason", "restore original category"], capsys
    )["data"]
    assert not undo["dry_run"]
    with connect(db_path) as conn:
        after = dict(conn.execute("SELECT * FROM transactions WHERE id='t5'").fetchone())
        for key in ("category_id", "category_source", "category_confidence", "category_rule_id", "use_type"):
            assert after[key] == before[key]
        assert [dict(r) for r in conn.execute("SELECT * FROM vendor_memory")] == rules_before


def test_categorize_remember_preview_commit_and_repeat_are_stable(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "t5", description="JOES DINER")
        _category(conn, "Dining")
        conn.commit()
    base = ["txn", "categorize", "--ids", "t5", "--category", "Dining", "--use-type", "Business", "--remember"]
    preview = _run(base, capsys)["data"]
    assert preview["dry_run"]
    _run([*base, "--commit", "--expect-plan", preview["plan_hash"]], capsys)
    repeat = _run(base, capsys)["data"]
    assert repeat["would_change"] == 0


@pytest.mark.parametrize("single_id", [False, True])
def test_categorize_remember_counts_only_transactions(db_path: Path, capsys, single_id: bool) -> None:
    with connect(db_path) as conn:
        _txn(conn, "counted", description="JOES DINER")
        _category(conn, "Dining")
        conn.commit()
    selector = ["counted"] if single_id else ["--ids", "counted"]
    base = ["txn", "categorize", *selector, "--category", "Dining", "--use-type", "Business", "--remember"]

    preview = _run([*base, "--dry-run"], capsys)
    assert preview["data"]["would_change"] == 1
    assert preview["summary"]["total_transactions"] == 1
    assert "1 would change" in preview["cli_report"]
    for expected_rows in ("0", "99"):
        error = _fail([*base, "--commit", "--expect-rows", expected_rows], capsys)
        assert f"expected {expected_rows} rows to change, got 1; re-run preview" in error
        with connect(db_path) as conn:
            assert conn.execute("SELECT COUNT(*) FROM vendor_memory").fetchone()[0] == 0
            assert conn.execute("SELECT category_id FROM transactions WHERE id='counted'").fetchone()[0] is None
        assert _batches(db_path) == []
    done = _run(
        [
            *base, "--commit", "--expect-plan", preview["data"]["plan_hash"],
            "--expect-rows", str(preview["data"]["would_change"]),
        ],
        capsys,
    )
    assert done["data"]["would_change"] == 1
    assert done["summary"]["total_transactions"] == 1
    assert "Committed 1 row(s)" in done["cli_report"]
    if not single_id:
        assert done["data"]["updated"] == 1
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM vendor_memory").fetchone()[0] == 1
    assert _batches(db_path)[0]["rows_changed"] == 2


@pytest.mark.parametrize("existing_metadata", [False, True])
def test_categorize_remember_can_stamp_reviewed_row_without_recategorizing(
    db_path: Path, capsys, existing_metadata: bool
) -> None:
    with connect(db_path) as conn:
        _txn(conn, "reviewed", description="JOES DINER", category="Dining", is_reviewed=1)
        conn.execute(
            "UPDATE transactions SET category_source='user', category_confidence=1.0 WHERE id='reviewed'"
        )
        if existing_metadata:
            conn.execute(
                "INSERT INTO vendor_memory (id, description_pattern, category_id, use_type) "
                "VALUES ('vm-old', ?, ?, 'Any')",
                (normalize_description("OLD DINER"), _category(conn, "Dining")),
            )
            conn.execute(
                "UPDATE transactions SET category_source='vendor_memory', category_confidence=0.9, "
                "category_rule_id='vm-old', is_payment=1 WHERE id='reviewed'"
            )
        conn.commit()
        before = dict(
            conn.execute(
                "SELECT category_id, category_source, category_confidence, category_rule_id, "
                "is_payment, use_type, is_reviewed FROM transactions WHERE id='reviewed'"
            ).fetchone()
        )
    base = ["txn", "categorize", "--ids", "reviewed", "--category", "Dining", "--remember", "--reason", "meals"]
    preview = _run(base, capsys)["data"]
    done = _run([*base, "--commit", "--expect-plan", preview["plan_hash"]], capsys)["data"]
    assert done["updated"] == 1
    assert done["remembered_count"] == 1
    with connect(db_path) as conn:
        row = dict(
            conn.execute(
                "SELECT category_id, category_source, category_confidence, category_rule_id, "
                "is_payment, use_type, is_reviewed FROM transactions WHERE id='reviewed'"
            ).fetchone()
        )
        rule_id = conn.execute(
            "SELECT id FROM vendor_memory WHERE description_pattern=?",
            (normalize_description("JOES DINER"),),
        ).fetchone()["id"]
        assert row == {**before, "category_rule_id": rule_id}
        assert row["category_rule_id"] != before["category_rule_id"]
    if not existing_metadata:
        repeat = _run(base, capsys)["data"]
        assert repeat["would_change"] == 0
        assert repeat["plan_hash"]


@pytest.mark.parametrize("remember", [False, True])
def test_categorize_preserves_reviewed_metadata_without_new_rule_stamp(
    db_path: Path, capsys, remember: bool
) -> None:
    with connect(db_path) as conn:
        _txn(conn, "reviewed", description="JOES DINER", category="Dining", is_reviewed=1)
        conn.execute(
            "INSERT INTO vendor_memory "
            "(id, description_pattern, category_id, use_type, confidence, is_enabled, is_confirmed) "
            "VALUES ('vm-existing', ?, ?, 'Any', 1.0, 1, 1)",
            (normalize_description("JOES DINER"), _category(conn, "Dining")),
        )
        conn.execute(
            "UPDATE transactions SET category_source='vendor_memory', category_confidence=0.9, "
            "category_rule_id='vm-existing', is_payment=1 WHERE id='reviewed'"
        )
        conn.commit()
        before = dict(conn.execute("SELECT * FROM transactions WHERE id='reviewed'").fetchone())
        rules_before = [dict(row) for row in conn.execute("SELECT * FROM vendor_memory")]
    base = ["txn", "categorize", "--ids", "reviewed", "--category", "Dining", "--reason", "meals"]
    if remember:
        base.append("--remember")
    for flags in ([], ["--commit"]):
        error = _fail([*base, *flags], capsys)
        assert "already reviewed" in error
        assert "--include-reviewed" in error
    with connect(db_path) as conn:
        assert dict(conn.execute("SELECT * FROM transactions WHERE id='reviewed'").fetchone()) == before
        assert [dict(row) for row in conn.execute("SELECT * FROM vendor_memory")] == rules_before
    assert _batches(db_path) == []


@pytest.mark.parametrize("change", ["category", "use_type"])
def test_categorize_remember_preserves_reviewed_guard(db_path: Path, capsys, change: str) -> None:
    with connect(db_path) as conn:
        _txn(conn, "reviewed", description="JOES DINER", category="Dining", use_type="Personal", is_reviewed=1)
        _category(conn, "Groceries")
        conn.execute(
            "UPDATE transactions SET category_source='user', category_confidence=1.0 WHERE id='reviewed'"
        )
        conn.commit()
        before = dict(conn.execute("SELECT * FROM transactions WHERE id='reviewed'").fetchone())
    target = ["--category", "Groceries"] if change == "category" else ["--category", "Dining", "--use-type", "Business"]
    error = _fail(["txn", "categorize", "--ids", "reviewed", *target, "--remember", "--commit"], capsys)
    assert "already reviewed" in error
    with connect(db_path) as conn:
        assert dict(conn.execute("SELECT * FROM transactions WHERE id='reviewed'").fetchone()) == before
        assert conn.execute("SELECT COUNT(*) FROM vendor_memory").fetchone()[0] == 0
    assert _batches(db_path) == []


def test_categorize_remember_ledger_undo_after_rule_matches_new_transaction(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "original", description="JOES DINER", category="Groceries", use_type="Personal")
        _category(conn, "Dining")
        conn.commit()
        before = dict(conn.execute("SELECT * FROM transactions WHERE id='original'").fetchone())
    done = _run(
        ["txn", "categorize", "--ids", "original", "--category", "Dining", "--remember", "--commit"], capsys
    )["data"]
    with connect(db_path) as conn:
        _txn(conn, "new-match", description="JOES DINER", use_type="Personal")
        conn.commit()
    _run(
        [
            "cat", "auto-categorize", "--commit",
            "--reason", "Apply remembered dining rule to new transaction",
        ],
        capsys,
    )
    with connect(db_path) as conn:
        rule = conn.execute("SELECT * FROM vendor_memory").fetchone()
        assert rule["match_count"] == 1
        assert rule["last_matched"]
        assert conn.execute("SELECT category_rule_id FROM transactions WHERE id='new-match'").fetchone()[0] == rule["id"]
    undone = _run(["ledger", "undo", done["batch_id"], "--commit", "--reason", "restore original"], capsys)["data"]
    assert not undone["dry_run"]
    with connect(db_path) as conn:
        restored = conn.execute("SELECT * FROM transactions WHERE id='original'").fetchone()
        for key in ("category_id", "category_source", "category_confidence", "category_rule_id", "use_type"):
            assert restored[key] == before[key]
        assert conn.execute("SELECT COUNT(*) FROM vendor_memory").fetchone()[0] == 0


def test_import_dry_run_names_what_it_would_insert(db_path: Path, tmp_path: Path, capsys) -> None:
    csv_path = tmp_path / "bank.csv"
    csv_path.write_text(
        "Date,Description,Amount,Card Ending,Account Type\n"
        "2026-11-02,SYNTHETIC GROCER,-40.00,7710,checking\n"
        "2026-11-03,SYNTHETIC BISTRO,-20.00,7710,checking\n",
        encoding="utf-8",
    )
    argv = ["txn", "import", "--file", str(csv_path), "--source", "Quillon Bank"]
    assert main([*argv, "--dry-run"]) == 0
    preview = json.loads(capsys.readouterr().out)["data"]
    assert preview["saved"] is False and preview["would_insert"] == 2 and "inserted" not in preview
    assert main([*argv, "--dry-run", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "would_insert=2" in text and "inserted=" not in text.replace("would_insert=", "")
    assert main(argv) == 0
    committed = json.loads(capsys.readouterr().out)["data"]
    assert committed["saved"] is True and committed["inserted"] == 2
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE description LIKE 'SYNTHETIC%'").fetchone()[0] == 2
