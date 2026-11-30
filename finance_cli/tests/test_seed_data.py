from __future__ import annotations

import json
import sqlite3
from argparse import Namespace
from datetime import date, datetime
from pathlib import Path

import pytest

from finance_cli import contractor_tax_prep
from finance_cli.__main__ import main
from finance_cli.commands import biz_cmd, db_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.interventions import tax as tax_interventions
from finance_cli.interventions.context import build_context


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_USER_ID", "default")
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type, is_business)
            VALUES ('seed-test-account', 'Test Bank', 'Business checking', 'checking', 1)
            """
        )
        conn.commit()
    return path


def _run_cli(args: list[str], capsys) -> tuple[int, dict]:
    code = main(args)
    return code, json.loads(capsys.readouterr().out)


def _success(args: list[str], capsys) -> dict:
    code, payload = _run_cli(args, capsys)
    assert code == 0, payload
    assert payload["status"] == "success"
    return payload


def _contractor(
    conn: sqlite3.Connection,
    row_id: str,
    name: str = "Jane Doe",
    *,
    origin: str = "user",
    active: int = 1,
) -> None:
    conn.execute(
        "INSERT INTO contractors (id, name, data_origin, is_active) VALUES (?, ?, ?, ?)",
        (row_id, name, origin, active),
    )


def _trip(
    conn: sqlite3.Connection,
    row_id: str,
    *,
    year: int = 2025,
    origin: str = "user",
    destination: str = "Sample client office",
    purpose: str = "Client meeting",
    miles: float = 10,
) -> None:
    conn.execute(
        """
        INSERT INTO mileage_log
            (id, trip_date, miles, destination, business_purpose, tax_year, data_origin)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (row_id, f"{year}-03-01", miles, destination, purpose, year, origin),
    )


def _transaction(
    conn: sqlite3.Connection,
    row_id: str,
    *,
    year: int = 2025,
    source: str = "manual",
    amount_cents: int = -70_000,
) -> None:
    conn.execute(
        """
        INSERT INTO transactions
            (id, account_id, date, description, amount_cents, source, use_type, dedupe_key)
        VALUES (?, 'seed-test-account', ?, ?, ?, ?, 'Business', ?)
        """,
        (row_id, f"{year}-02-01", f"Payment {row_id}", amount_cents, source, f"seed-test:{row_id}"),
    )


def _dump(db_path: Path) -> list[str]:
    with connect(db_path) as conn:
        return list(conn.iterdump())


def _domain_snapshot(db_path: Path) -> dict[str, list[tuple]]:
    # Rejected CLI commits may write error telemetry, but never ledger/domain data.
    tables = (
        "contractors", "mileage_log", "contractor_payments", "transactions",
        "ledger_batches", "ledger_batch_rows", "_sync_changelog",
    )
    with connect(db_path) as conn:
        return {
            table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1")]
            for table in tables
        }


def _preview(data: dict, count: int) -> None:
    assert {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"} <= data.keys()
    assert data["dry_run"] is True
    assert data["would_change"] == count
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert data["plan_hash"].startswith("sha256:")
    assert len(data["plan_hash"]) == len("sha256:") + 64
    assert "--commit" in data["next"]
    assert f"--expect-plan {data['plan_hash']}" in data["next"]


def _batch_rows(db_path: Path, data: dict, op: str, count: int) -> list[dict]:
    assert data["dry_run"] is False
    assert data["would_change"] == count
    assert data["batch_id"]
    assert data["backup_path"]
    with connect(db_path) as conn:
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (data["batch_id"],)).fetchone()
        assert batch["op"] == op
        assert batch["surface"] == "cli"
        assert batch["status"] == "committed"
        assert batch["rows_changed"] == count
        assert batch["plan_hash"] == data["plan_hash"]
        assert batch["reason"] == "Review seed data"
        rows = conn.execute(
            "SELECT * FROM ledger_batch_rows WHERE batch_id = ? ORDER BY seq", (data["batch_id"],)
        ).fetchall()
    assert len(rows) == count
    return [dict(row) for row in rows]


def test_scan_reports_candidates_without_marking_or_deleting(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "placeholder-person", "jAnE dOe")
        _contractor(conn, "placeholder-inactive", "Sample contractor", active=0)
        _contractor(conn, "real-person", "Priya Raman")
        _contractor(conn, "substring-person", "Demosthenes Testerman")
        _contractor(conn, "marked-seed-person", "Jane Doe", origin="seed")
        _contractor(conn, "marked-demo-person", "Jane Doe", origin="demo")
        _trip(conn, "placeholder-trip")
        _trip(conn, "purpose-placeholder", destination="Client office", purpose="DEMO meeting")
        _trip(conn, "real-trip", destination="Client office")
        _trip(conn, "substring-trip", destination="Demopolis office", purpose="Latest proposal")
        _trip(conn, "marked-seed-trip", origin="seed")
        _trip(conn, "marked-demo-trip", origin="demo")
        _transaction(conn, "manual-unbatched")
        _transaction(conn, "imported", source="csv_import")
        conn.commit()
    before = _dump(db_path)

    payload = _success(["db", "seed", "scan"], capsys)

    assert payload["command"] == "db.seed.scan"
    data = payload["data"]
    assert {row["id"] for row in data["contractors"]} == {"placeholder-person", "placeholder-inactive"}
    assert {row["id"] for row in data["mileage_log"]} == {"placeholder-trip", "purpose-placeholder"}
    assert {row["id"] for row in data["manual_unbatched_transactions"]} == {"manual-unbatched"}
    assert data["already_marked"] == {"contractors": 2, "mileage_log": 2}
    assert data["total_candidates"] == 4
    assert data["total_candidates"] == len(data["contractors"]) + len(data["mileage_log"])
    assert _dump(db_path) == before


@pytest.mark.parametrize("year", [2024, 2025])
def test_scan_year_filters_dated_rows_but_not_contractors(db_path: Path, capsys, year: int) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "undated-person")
        _contractor(conn, "marked-undated-person", origin="seed")
        for row_year in (2024, 2025):
            _trip(conn, f"trip-{row_year}", year=row_year)
            _trip(conn, f"marked-trip-{row_year}", year=row_year, origin="demo")
            _transaction(conn, f"manual-{row_year}", year=row_year)
        conn.commit()

    data = _success(["db", "seed", "scan", "--year", str(year)], capsys)["data"]

    assert {row["id"] for row in data["contractors"]} == {"undated-person"}
    assert {row["id"] for row in data["mileage_log"]} == {f"trip-{year}"}
    assert {row["id"] for row in data["manual_unbatched_transactions"]} == {f"manual-{year}"}
    assert data["already_marked"] == {"contractors": 1, "mileage_log": 1}
    assert data["total_candidates"] == 2


def test_scan_omits_manual_transactions_linked_to_import_batches(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        conn.execute("ALTER TABLE transactions ADD COLUMN import_batch_id TEXT REFERENCES import_batches(id)")
        _transaction(conn, "managed-manual")
        _transaction(conn, "unmanaged-manual")
        conn.execute(
            "INSERT INTO import_batches (id, source_type, file_path) VALUES ('existing-batch', 'csv', '/tmp/existing.csv')"
        )
        conn.execute(
            "UPDATE transactions SET import_batch_id='existing-batch' WHERE id='managed-manual'"
        )
        conn.commit()

    data = _success(["db", "seed", "scan"], capsys)["data"]

    assert {row["id"] for row in data["manual_unbatched_transactions"]} == {"unmanaged-manual"}
    assert data["total_candidates"] == 0


@pytest.mark.parametrize("origin", ["seed", "demo", "user"])
def test_mark_preview_commit_and_undo(db_path: Path, capsys, origin: str) -> None:
    initial_origin = "demo" if origin == "user" else "user"
    with connect(db_path) as conn:
        _contractor(conn, "person", "Priya Raman", origin=initial_origin)
        _trip(conn, "trip", origin=initial_origin, destination="Client office")
        conn.commit()
    before = _dump(db_path)
    args = ["db", "seed", "mark", "--ids", "person,trip", "--origin", origin, "--reason", "Review seed data"]

    preview = _success(args, capsys)
    assert preview["command"] == "db.seed.mark"
    _preview(preview["data"], 2)
    assert _dump(db_path) == before

    committed = _success(args + ["--commit", "--expect-plan", preview["data"]["plan_hash"]], capsys)["data"]
    rows = _batch_rows(db_path, committed, "db.seed.mark", 2)
    assert {(row["table_name"], row["row_pk"]) for row in rows} == {("contractors", "person"), ("mileage_log", "trip")}
    for row in rows:
        assert json.loads(row["old_json"])["data_origin"] == initial_origin
        assert json.loads(row["new_json"])["data_origin"] == origin
    with connect(db_path) as conn:
        assert conn.execute("SELECT data_origin FROM contractors WHERE id='person'").fetchone()[0] == origin
        assert conn.execute("SELECT data_origin FROM mileage_log WHERE id='trip'").fetchone()[0] == origin

    undone = _success(["ledger", "undo", committed["batch_id"], "--commit", "--reason", "Restore prior origins"], capsys)["data"]
    assert undone["batch_id"] != committed["batch_id"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT data_origin FROM contractors WHERE id='person'").fetchone()[0] == initial_origin
        assert conn.execute("SELECT data_origin FROM mileage_log WHERE id='trip'").fetchone()[0] == initial_origin
        batch = conn.execute("SELECT status, undone_by FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
        assert tuple(batch) == ("undone", undone["batch_id"])


@pytest.mark.parametrize("content", ['["person", "trip"]', "person,trip", "person\ntrip\n"])
def test_mark_reads_ids_files(db_path: Path, tmp_path: Path, capsys, content: str) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person")
        _trip(conn, "trip")
        conn.commit()
    ids_file = tmp_path / "ids.txt"
    ids_file.write_text(content, encoding="utf-8")
    before = _dump(db_path)

    data = _success(["db", "seed", "mark", "--ids-file", str(ids_file), "--origin", "seed"], capsys)["data"]

    _preview(data, 2)
    assert _dump(db_path) == before


def test_mark_requires_table_for_ambiguous_ids(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "shared")
        _trip(conn, "shared")
        conn.commit()
    before = _dump(db_path)
    args = ["db", "seed", "mark", "--ids", "shared", "--origin", "seed"]

    code, payload = _run_cli(args, capsys)

    assert code != 0
    assert "ambiguous" in payload["error"].lower()
    assert _dump(db_path) == before
    data = _success(args + ["--table", "mileage_log", "--commit", "--reason", "Review seed data"], capsys)["data"]
    _batch_rows(db_path, data, "db.seed.mark", 1)
    with connect(db_path) as conn:
        assert conn.execute("SELECT data_origin FROM contractors WHERE id='shared'").fetchone()[0] == "user"
        assert conn.execute("SELECT data_origin FROM mileage_log WHERE id='shared'").fetchone()[0] == "seed"


@pytest.mark.parametrize("row_id", ["missing", "manual-transaction"])
def test_mark_rejects_unknown_or_transaction_ids_atomically(db_path: Path, capsys, row_id: str) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person")
        _transaction(conn, "manual-transaction")
        conn.commit()
    before = _domain_snapshot(db_path)

    code, payload = _run_cli(["db", "seed", "mark", "--ids", f"person,{row_id}", "--origin", "seed", "--commit", "--reason", "Review seed data"], capsys)

    assert code != 0
    assert payload["status"] == "error"
    assert _domain_snapshot(db_path) == before


def test_purge_preview_commit_and_undo_preserve_real_rows_and_transactions(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        for origin in ("seed", "demo", "user"):
            _contractor(conn, f"person-{origin}", origin=origin)
            _trip(conn, f"trip-{origin}", origin=origin)
        _contractor(conn, "inactive-seed", origin="seed", active=0)
        _transaction(conn, "manual-report-only")
        conn.execute(
            "INSERT INTO contractor_payments (id, contractor_id, transaction_id, tax_year) VALUES ('payment', 'person-seed', 'manual-report-only', 2025)"
        )
        conn.commit()
        original_trips = [dict(row) for row in conn.execute("SELECT * FROM mileage_log ORDER BY id")]
    before = _dump(db_path)
    args = ["db", "seed", "purge", "--reason", "Review seed data"]

    preview = _success(args, capsys)
    assert preview["command"] == "db.seed.purge"
    _preview(preview["data"], 4)
    assert _dump(db_path) == before
    committed = _success(args + ["--commit", "--expect-plan", preview["data"]["plan_hash"]], capsys)["data"]
    rows = _batch_rows(db_path, committed, "db.seed.purge", 4)
    assert {row["row_pk"] for row in rows} == {"person-seed", "person-demo", "trip-seed", "trip-demo"}
    for row in rows:
        if row["table_name"] == "mileage_log":
            assert row["new_json"] is None
            assert json.loads(row["old_json"])["data_origin"] in {"seed", "demo"}
        else:
            assert json.loads(row["old_json"])["is_active"] == 1
            assert json.loads(row["new_json"])["is_active"] == 0
    with connect(db_path) as conn:
        assert {row[0] for row in conn.execute("SELECT id FROM mileage_log")} == {"trip-user"}
        assert {row[0] for row in conn.execute("SELECT id FROM contractors WHERE is_active=1")} == {"person-user"}
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE id='manual-report-only'").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM contractor_payments WHERE id='payment'").fetchone()[0] == 1

    undone = _success(["ledger", "undo", committed["batch_id"], "--commit", "--reason", "Restore purged examples"], capsys)["data"]
    assert undone["would_change"] == 4
    with connect(db_path) as conn:
        assert [dict(row) for row in conn.execute("SELECT * FROM mileage_log ORDER BY id")] == original_trips
        assert {row[0] for row in conn.execute("SELECT id FROM contractors WHERE is_active=1")} == {"person-seed", "person-demo", "person-user"}
        batch = conn.execute("SELECT status, undone_by FROM ledger_batches WHERE id=?", (committed["batch_id"],)).fetchone()
        assert tuple(batch) == ("undone", undone["batch_id"])


@pytest.mark.parametrize("table, expected_count", [(None, 2), ("contractors", 1), ("mileage_log", 1)])
def test_purge_year_and_table_scope(db_path: Path, capsys, table: str | None, expected_count: int) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person", origin="seed")
        _trip(conn, "trip-2024", year=2024, origin="seed")
        _trip(conn, "trip-2025", year=2025, origin="demo")
        conn.commit()
    args = ["db", "seed", "purge", "--year", "2025", "--reason", "Review seed data"]
    if table:
        args += ["--table", table]
    data = _success(args + ["--commit"], capsys)["data"]
    _batch_rows(db_path, data, "db.seed.purge", expected_count)
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM mileage_log WHERE id='trip-2024'").fetchone()[0] == 1
        assert conn.execute("SELECT is_active FROM contractors WHERE id='person'").fetchone()[0] == (1 if table == "mileage_log" else 0)
        assert conn.execute("SELECT COUNT(*) FROM mileage_log WHERE id='trip-2025'").fetchone()[0] == (1 if table == "contractors" else 0)


@pytest.mark.parametrize("action", ["mark", "purge"])
@pytest.mark.parametrize("reason", [None, "", "   "])
def test_seed_commits_require_nonblank_reason(db_path: Path, capsys, action: str, reason: str | None) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person", origin="seed" if action == "purge" else "user")
        conn.commit()
    before = _domain_snapshot(db_path)
    args = ["db", "seed", action, "--commit"]
    if action == "mark":
        args += ["--ids", "person", "--origin", "seed"]
    if reason is not None:
        args += ["--reason", reason]

    code, payload = _run_cli(args, capsys)

    assert code != 0
    assert "reason" in payload["error"].lower()
    assert _domain_snapshot(db_path) == before


@pytest.mark.parametrize("action", ["mark", "purge"])
def test_seed_commit_rejects_wrong_and_stale_plan_hashes(db_path: Path, capsys, action: str) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person", origin="seed" if action == "purge" else "user")
        conn.commit()
    args = ["db", "seed", action, "--reason", "Review seed data"]
    if action == "mark":
        args += ["--ids", "person", "--origin", "seed"]
    preview = _success(args, capsys)["data"]
    before = _domain_snapshot(db_path)

    code, payload = _run_cli(args + ["--commit", "--expect-plan", "sha256:" + "0" * 64], capsys)
    assert code != 0
    assert _domain_snapshot(db_path) == before
    with connect(db_path) as conn:
        if action == "mark":
            conn.execute("UPDATE contractors SET data_origin='demo' WHERE id='person'")
        else:
            _trip(conn, "newly-marked-trip", origin="demo")
        conn.commit()
    changed = _domain_snapshot(db_path)

    code, payload = _run_cli(args + ["--commit", "--expect-plan", preview["plan_hash"]], capsys)

    assert code != 0
    assert _domain_snapshot(db_path) == changed


@pytest.mark.parametrize("origin", ["seed", "demo"])
def test_business_mileage_and_1099_reports_exclude_marked_rows(db_path: Path, capsys, origin: str) -> None:
    with connect(db_path) as conn:
        _trip(conn, "real-trip", destination="Client office", miles=10)
        _trip(conn, "unmarked-placeholder", miles=15)
        _trip(conn, "marked-trip", origin=origin, miles=1000)
        _contractor(conn, "real-person", "Priya Raman", active=0)
        _contractor(conn, "marked-person", origin=origin)
        for person in ("real-person", "marked-person"):
            _transaction(conn, f"payment-{person}")
            conn.execute(
                "INSERT INTO contractor_payments (id, contractor_id, transaction_id, tax_year) VALUES (?, ?, ?, 2025)",
                (f"link-{person}", person, f"payment-{person}"),
            )
        conn.commit()

    mileage = _success(["biz", "mileage", "summary", "--year", "2025"], capsys)["data"]
    assert mileage["trip_count"] == 2
    assert mileage["total_miles"] == 25
    assert mileage["total_deduction_cents"] == 25 * mileage["rate_cents"]
    report = _success(["biz", "1099-report", "--year", "2025"], capsys)["data"]
    assert {row["id"] for row in report["contractors"]} == {"real-person"}
    assert report["totals"]["contractor_count"] == 1
    assert report["totals"]["payment_count"] == 1
    assert report["totals"]["total_paid_cents"] == 70_000
    package = _success(["biz", "tax-package", "--year", "2025"], capsys)["data"]
    assert package["mileage_summary"]["trip_count"] == 2
    assert package["mileage_summary"]["total_miles"] == 25
    assert package["mileage_summary"]["total_deduction_cents"] == mileage["total_deduction_cents"]
    with connect(db_path) as conn:
        snapshot = biz_cmd._schedule_c_snapshot(
            conn,
            start=date(2025, 1, 1),
            end=date(2025, 12, 31),
            tax_year=2025,
            config={"mileage_method": "standard"},
        )
    line_9 = next(row for row in snapshot["line_items"] if str(row["line_number"]) == "9")
    assert line_9["deductible_cents"] == mileage["total_deduction_cents"]
    assert snapshot["mileage_summary"]["trip_count"] == 2


@pytest.mark.parametrize("action", ["mark", "purge"])
def test_seed_previews_execute_no_database_writes(db_path: Path, action: str) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person", origin="seed" if action == "purge" else "user")
        _trip(conn, "trip", origin="seed" if action == "purge" else "user")
        conn.commit()
        changes = conn.total_changes
        before = list(conn.iterdump())
        args = Namespace(
            table=None, year=None, ids="person,trip", ids_file=None,
            origin="demo", commit=False, reason=None, expect_plan=None,
        )

        result = getattr(db_cmd, f"handle_seed_{action}")(args, conn)

        _preview(result["data"], 2)
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before


@pytest.mark.parametrize("content", ["", "[]", "[1]", '["person", null]'])
def test_mark_rejects_empty_or_invalid_ids_files_without_changes(
    db_path: Path, tmp_path: Path, capsys, content: str,
) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person")
        conn.commit()
    ids_file = tmp_path / "invalid-ids.txt"
    ids_file.write_text(content, encoding="utf-8")
    before = _domain_snapshot(db_path)

    code, payload = _run_cli(
        ["db", "seed", "mark", "--ids-file", str(ids_file), "--origin", "seed",
         "--commit", "--reason", "Review seed data"],
        capsys,
    )

    assert code != 0
    assert payload["status"] == "error"
    assert _domain_snapshot(db_path) == before


def test_mark_deduplicates_ids_and_omits_already_matching_origins(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person")
        _contractor(conn, "already-marked", origin="seed")
        conn.commit()
    args = [
        "db", "seed", "mark", "--table", "contractors", "--ids",
        " person,person, already-marked ", "--origin", "seed", "--reason", "Review seed data",
    ]
    before = _dump(db_path)

    preview = _success(args, capsys)["data"]

    _preview(preview, 1)
    assert _dump(db_path) == before
    data = _success(args + ["--commit", "--expect-plan", preview["plan_hash"]], capsys)["data"]
    rows = _batch_rows(db_path, data, "db.seed.mark", 1)
    assert rows[0]["row_pk"] == "person"


def test_purge_does_not_treat_unmarked_candidates_as_authorization(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "placeholder-person")
        _trip(conn, "placeholder-trip")
        _transaction(conn, "manual-transaction")
        conn.commit()
    before = _dump(db_path)

    data = _success(["db", "seed", "purge"], capsys)["data"]

    _preview(data, 0)
    assert _dump(db_path) == before


@pytest.mark.parametrize("source", ["manual", "MANUAL", " manual "])
def test_scan_reports_only_active_normalized_manual_transactions_without_batch_column(
    db_path: Path, capsys, source: str,
) -> None:
    with connect(db_path) as conn:
        assert "import_batch_id" not in {row["name"] for row in conn.execute("PRAGMA table_info(transactions)")}
        _transaction(conn, "active-manual")
        _transaction(conn, "inactive-manual")
        _transaction(conn, "imported", source="csv_import")
        # Legacy databases can contain source values predating today's CHECK constraint.
        conn.execute("PRAGMA ignore_check_constraints = 1")
        conn.execute("UPDATE transactions SET source=? WHERE id='active-manual'", (source,))
        conn.execute("UPDATE transactions SET source=?, is_active=0 WHERE id='inactive-manual'", (source,))
        conn.execute("PRAGMA ignore_check_constraints = 0")
        conn.commit()
    before = _dump(db_path)

    data = _success(["db", "seed", "scan"], capsys)["data"]

    assert {row["id"] for row in data["manual_unbatched_transactions"]} == {"active-manual"}
    assert data["total_candidates"] == 0
    assert _dump(db_path) == before


@pytest.mark.parametrize("origin", ["seed", "demo"])
def test_scan_clears_marked_contractor_count_after_mark_and_purge(
    db_path: Path, capsys, origin: str,
) -> None:
    with connect(db_path) as conn:
        _contractor(conn, "person")
        _trip(conn, "trip")
        _transaction(conn, "report-only")
        conn.commit()

    mark_args = ["db", "seed", "mark", "--ids", "person,trip", "--origin", origin, "--reason", "Review seed data"]
    mark = _success(mark_args, capsys)["data"]
    _success(mark_args + ["--commit", "--expect-plan", mark["plan_hash"]], capsys)
    marked = _success(["db", "seed", "scan"], capsys)["data"]
    assert marked["already_marked"] == {"contractors": 1, "mileage_log": 1}

    purge_args = ["db", "seed", "purge", "--reason", "Review seed data"]
    purge = _success(purge_args, capsys)["data"]
    _success(purge_args + ["--commit", "--expect-plan", purge["plan_hash"]], capsys)
    data = _success(["db", "seed", "scan"], capsys)["data"]
    assert data["already_marked"] == {"contractors": 0, "mileage_log": 0}
    assert data["total_candidates"] == 0
    assert {row["id"] for row in data["manual_unbatched_transactions"]} == {"report-only"}
    with connect(db_path) as conn:
        row = conn.execute("SELECT is_active, data_origin FROM contractors WHERE id='person'").fetchone()
        assert tuple(row) == (0, origin)


@pytest.mark.parametrize("origin", ["seed", "demo"])
def test_t5_nudge_excludes_marked_contractors_and_offers_actionable_user(
    db_path: Path, origin: str,
) -> None:
    with connect(db_path) as conn:
        for person, person_origin, amount in (
            ("marked-person", origin, -70_000),
            ("real-person", "user", -55_000),
        ):
            _contractor(conn, person, origin=person_origin)
            _transaction(conn, f"payment-{person}", amount_cents=amount)
            conn.execute(
                "INSERT INTO contractor_payments (id, contractor_id, transaction_id, tax_year) VALUES (?, ?, ?, 2025)",
                (f"link-{person}", person, f"payment-{person}"),
            )
        conn.commit()
        ctx = build_context(conn, now=datetime(2025, 6, 1, 12))
        intervention = tax_interventions.evaluate_t5_1099_contractor_threshold_warning(conn, ctx)
        assert intervention is not None
        assert intervention.action is not None
        assert intervention.action.params["contractor_id"] == "real-person"
        preview = contractor_tax_prep.flag_contractor_january_prep(
            conn, **{**intervention.action.params, "dry_run": True},
        )
        assert preview["data"]["contractor"]["id"] == "real-person"

        conn.execute("UPDATE contractors SET is_active=0 WHERE id='real-person'")
        assert tax_interventions.evaluate_t5_1099_contractor_threshold_warning(conn, ctx) is None


def test_mileage_intervention_totals_exclude_seed_and_demo_trips(db_path: Path) -> None:
    with connect(db_path) as conn:
        _trip(conn, "real-trip", miles=10)
        _trip(conn, "seed-trip", miles=1000, origin="seed")
        _trip(conn, "demo-trip", miles=2000, origin="demo")
        _trip(conn, "other-year", miles=100, year=2024)
        conn.execute("UPDATE mileage_log SET trip_date='2025-04-01' WHERE id='seed-trip'")
        assert tax_interventions._mileage_miles(
            conn, tax_year=2025, start=date(2025, 1, 1), end=date(2025, 12, 31),
        ) == 10
        assert tax_interventions._mileage_miles(
            conn, tax_year=2025, start=date(2025, 4, 1), end=date(2025, 6, 30),
        ) == 0


@pytest.mark.parametrize("has_origin_column", [False, True])
def test_mileage_intervention_supports_legacy_user_rows(has_origin_column: bool) -> None:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        origin_sql = ", data_origin TEXT" if has_origin_column else ""
        conn.execute(f"CREATE TABLE mileage_log (trip_date TEXT, tax_year INTEGER, miles REAL{origin_sql})")
        conn.execute("INSERT INTO mileage_log (trip_date, tax_year, miles) VALUES ('2025-03-01', 2025, 15)")
        if has_origin_column:
            conn.execute(
                "INSERT INTO mileage_log VALUES ('2025-03-01', 2025, 1000, 'seed')"
            )
        assert tax_interventions._mileage_miles(
            conn, tax_year=2025, start=date(2025, 1, 1), end=date(2025, 12, 31),
        ) == 15
    finally:
        conn.close()
