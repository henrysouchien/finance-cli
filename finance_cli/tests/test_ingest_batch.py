from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.ingest_manifest import scan_manifest
from finance_cli.preview_guard import PREVIEW_ALLOWED_TABLES
from finance_cli.tests.test_statement_sections import _fake_extractor_factory, _write_pdf


@pytest.fixture()
def db_path(tmp_path, monkeypatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _fake_extractor_factory())
    return path


def _run(args, capsys):
    code = main(args)
    payload = json.loads(capsys.readouterr().out)
    assert code == 0, payload
    return payload["data"]


def _account(conn, account_id, ending, institution="Test Bank", kind="checking"):
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) VALUES (?, ?, ?, ?, ?)",
        (account_id, institution, account_id, kind, ending),
    )


def _csv(path):
    path.write_text(
        "Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By\n"
        "01/18/2025,01/18/2025,COFFEE,COFFEE,Dining,Purchase,8.40,Test\n",
        encoding="utf-8",
    )
    return path


def _barclays_csv(path):
    path.write_text(
        "Barclays Bank Delaware\nAccount Number: XXXXXXXXXXXX8024\n\n"
        "Transaction Date,Description,Category,Amount\n"
        '02/13/2026,"Spotify","DEBIT",-11.99\n',
        encoding="utf-8",
    )
    return path


def _snapshot(path):
    with connect(path) as conn:
        tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
        return {
            table: sorted((tuple(row) for row in conn.execute('SELECT * FROM "' + table.replace('"', '""') + '"')), key=repr)
            for table in tables if table not in PREVIEW_ALLOWED_TABLES
        }


def test_account_map_and_recursive(tmp_path, db_path, capsys):
    folder = tmp_path / "uploads"
    (folder / "b").mkdir(parents=True)
    (folder / "a" / "processed" / "nested").mkdir(parents=True)
    (folder / "processed").mkdir()
    _csv(folder / "b" / "apple_2222.csv")
    _csv(folder / "processed" / "ignored.csv")
    _csv(folder / "a" / "processed" / "nested" / "ignored.csv")
    pdf = _write_pdf(folder / "a" / "combined.pdf", [
        "Checking Account ending 1234\n01/03/2025 COFFEE SHOP -10.00",
        "Savings Account ending 5678\n01/04/2025 INTEREST 5.00",
        "Checking Account ending 9999\n01/05/2025 UNROUTED -30.00",
    ])
    with connect(db_path) as conn:
        _account(conn, "checking", "0001")
        _account(conn, "savings", "0002", kind="savings")
        _account(conn, "apple", "2222", institution="Apple Card", kind="credit_card")
        conn.execute("INSERT INTO settings (key, value) VALUES ('ingest_routes', ?)", (json.dumps([
            {"match": {"last4": "5678"}, "account_id": "savings"},
        ]),))
        conn.commit()
    account_map = tmp_path / "routes.json"
    account_map.write_text(json.dumps([
        {"match": {"last4": "1234", "filename_glob": "combined.pdf"}, "account_id": "checking"},
        {"match": {"filename_glob": "apple*.csv", "institution": "Apple Card", "last4": "2222"}, "account_id": "apple"},
    ]))
    data = _run(["ingest", "batch", "--dir", str(folder), "--recursive", "--account-map", str(account_map), "--commit"], capsys)
    assert data["files"] == 2
    assert data["errors"] == 0
    assert data["status"] == "partial"
    assert data["inserted"] == 3
    record = json.loads((folder / "ingest_run.json").read_text())
    assert record["dry_run"] is False
    assert [item["path"] for item in record["files"]] == ["a/combined.pdf", "b/apple_2222.csv"]
    sections = record["files"][0]["sections"]
    assert [item["status"] for item in sections] == ["imported", "imported", "unrouted"]
    assert [item["account_id"] for item in sections] == ["checking", "savings", None]
    assert [item["pages"] for item in sections] == [[1], [2], [3]]
    assert pdf.exists()  # Partial PDFs must stay available for routing repair.
    assert record["files"][0]["moved_to"] is None
    assert record["files"][1]["moved_to"] == "processed/b/apple_2222.csv"
    assert (folder / "processed" / "b" / "apple_2222.csv").is_file()
    assert record["files"][1]["sections"][0]["status"] == "imported"
    with connect(db_path) as conn:
        assert {row[0] for row in conn.execute("SELECT account_id FROM transactions")} == {"checking", "savings", "apple"}
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE description LIKE '%UNROUTED%'").fetchone()[0] == 0


@pytest.mark.parametrize("account_source", ["flag", "manifest"])
def test_default_pdf_batch_preserves_account_in_preview_and_commit(
    tmp_path, db_path, capsys, account_source,
):
    folder = tmp_path / "uploads"
    folder.mkdir()
    pdf = _write_pdf(
        folder / "chase_1234_stmt_2025_01.pdf",
        ["Checking Account ending 1234\n01/03/2025 COFFEE -10.00"],
    )
    # A manifest holds only receipts its byte rule accepts: a statement PDF of at least 5120 bytes.
    pdf.write_bytes(pdf.read_bytes() + b"%" + b"0" * 5120 + b"\n")
    with connect(db_path) as conn:
        _account(conn, "checking", "1234", institution="Chase")
        conn.commit()
        if account_source == "manifest":
            scan_manifest(folder, year=2025, conn=conn)
    args = ["ingest", "batch", "--dir", str(folder)]
    if account_source == "flag":
        args.extend(["--account-id", "checking"])
    else:
        args.extend(["--manifest", str(folder / "manifest.json")])
    preview_out = tmp_path / "preview.json"
    preview = _run([*args, "--run-record-out", str(preview_out)], capsys)
    assert preview["errors"] == 0
    assert preview["reports"][0]["account_id"] == "checking"
    assert not preview["reports"][0].get("sections")
    preview_record = json.loads(preview_out.read_text())
    preview_section = preview_record["files"][0]["sections"][0]
    assert preview_section["account_id"] == "checking"
    assert preview_section["status"] == "routed"
    assert preview_section["section_key"] is None
    assert preview_section["pages"] == []
    assert pdf.exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0

    committed = _run([*args, "--commit"], capsys)
    assert committed["errors"] == 0
    assert committed["inserted"] == 1
    assert committed["reports"][0]["account_id"] == "checking"
    record = json.loads((folder / "ingest_run.json").read_text())
    section = record["files"][0]["sections"][0]
    assert section["account_id"] == "checking"
    assert section["status"] == "imported"
    assert section["inserted"] == 1
    with connect(db_path) as conn:
        assert [row[0] for row in conn.execute("SELECT account_id FROM transactions")] == ["checking"]


@pytest.mark.parametrize(
    "transaction_endings,statement_ending,expected_ending",
    [
        ([None], "1234", "1234"),
        (["1234", "1234", "5678"], "5678", "1234"),
        (["1234", "5678"], "5678", "5678"),
    ],
)
def test_default_pdf_batch_records_importer_resolved_account(
    tmp_path, db_path, monkeypatch, capsys,
    transaction_endings, statement_ending, expected_ending,
):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _write_pdf(folder / "statement.pdf", [
        "Checking Account ending 1234\n" + "\n".join(
            f"01/0{index}/2025 COFFEE {index} -10.00"
            for index in range(1, len(transaction_endings) + 1)
        ),
    ])
    extractor = _fake_extractor_factory()
    original_extract = extractor.extract

    def extract(pdf_path, options):
        output = original_extract(pdf_path, options)
        output.result.statement_card_ending = statement_ending
        output.result.statement_account_type = "checking"
        for txn, ending in zip(output.result.transactions, transaction_endings):
            txn["source"] = "Chase"
            if ending is not None:
                txn["card_ending"] = ending
        return output

    monkeypatch.setattr(extractor, "extract", extract)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: extractor)
    preview_out = tmp_path / "preview.json"
    args = ["ingest", "batch", "--dir", str(folder)]
    preview = _run([*args, "--run-record-out", str(preview_out)], capsys)
    assert preview["errors"] == 0
    preview_account = preview["reports"][0]["account_id"]
    assert preview_account
    preview_record = json.loads(preview_out.read_text())
    assert preview_record["files"][0]["sections"][0]["account_id"] == preview_account
    assert preview_record["files"][0]["sections"][0]["status"] == "routed"
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0

    committed = _run([*args, "--commit"], capsys)
    assert committed["errors"] == 0
    assert committed["inserted"] == len(transaction_endings)
    record = json.loads((folder / "ingest_run.json").read_text())
    section = record["files"][0]["sections"][0]
    assert section["status"] == "imported"
    with connect(db_path) as conn:
        account_ids = {row[0] for row in conn.execute("SELECT account_id FROM transactions")}
        assert account_ids == {preview_account}
        actual_account = next(iter(account_ids))
        assert committed["reports"][0]["account_id"] == actual_account
        assert section["account_id"] == actual_account
        assert conn.execute(
            "SELECT card_ending FROM accounts WHERE id = ?", (actual_account,),
        ).fetchone()[0] == expected_ending

    duplicate_folder = tmp_path / "duplicate"
    duplicate_folder.mkdir()
    (duplicate_folder / "statement.pdf").write_bytes(
        (folder / record["files"][0]["moved_to"]).read_bytes(),
    )
    duplicate_preview = _run([
        "ingest", "batch", "--dir", str(duplicate_folder),
        "--run-record-out", str(preview_out),
    ], capsys)
    assert duplicate_preview["errors"] == 0
    assert duplicate_preview["reports"][0]["already_imported"] is True
    assert duplicate_preview["reports"][0]["account_id"] == actual_account
    duplicate_record = json.loads(preview_out.read_text())
    assert duplicate_record["files"][0]["sections"][0]["account_id"] == actual_account
    assert duplicate_record["files"][0]["sections"][0]["status"] == "routed"


@pytest.mark.parametrize("required", [False, True])
def test_require_reconciled_flag(tmp_path, db_path, capsys, required):
    folder = tmp_path / "uploads"
    folder.mkdir()
    pdf = _write_pdf(folder / "checking.pdf", ["Checking Account ending 1234\n01/03/2025 COFFEE -10.00"])
    with connect(db_path) as conn:
        _account(conn, "checking", "1234")
        conn.commit()
    args = ["ingest", "batch", "--dir", str(folder), "--commit"]
    if required:
        args.append("--require-reconciled")
    data = _run(args, capsys)
    assert data["errors"] == int(required)
    assert data["inserted"] == (0 if required else 1)
    if required:
        assert "require_reconciled" in data["reports"][0]["error"]
        assert pdf.exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == (0 if required else 1)
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == (0 if required else 1)


def test_run_record_out_in_preview(tmp_path, db_path, capsys):
    folder = tmp_path / "uploads"
    folder.mkdir()
    csv = _csv(folder / "apple_2222.csv")
    sha256 = hashlib.sha256(csv.read_bytes()).hexdigest()
    with connect(db_path) as conn:
        _account(conn, "apple", "2222", institution="Apple Card", kind="credit_card")
        conn.execute("INSERT INTO settings (key, value) VALUES ('ingest_routes', ?)", (json.dumps([
            {"match": {"filename_glob": "apple_2222.csv"}, "account_id": "apple"},
        ]),))
        conn.execute("CREATE TABLE IF NOT EXISTS agent_artifacts (id TEXT PRIMARY KEY, sha256 TEXT, rel_path TEXT, name TEXT, size_bytes INTEGER, magic TEXT)")
        conn.execute(
            "INSERT INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic) VALUES (?, ?, ?, ?, ?, ?)",
            ("artifact-apple", sha256, csv.name, csv.name, csv.stat().st_size, "csv"),
        )
        conn.commit()
    before = _snapshot(db_path)
    default_preview = _run(["ingest", "batch", "--dir", str(folder)], capsys)
    assert default_preview["run_record_out"] is None
    assert not (folder / "ingest_run.json").exists()
    output = tmp_path / "preview" / "ingest_run.json"
    data = _run(["ingest", "batch", "--dir", str(folder), "--run-record-out", str(output)], capsys)
    assert data["dry_run"] is True
    assert data["would_insert"] == 1
    assert _snapshot(db_path) == before
    record = json.loads(output.read_text())
    assert record["run_id"] == data["run_id"]
    assert record["dry_run"] is True
    assert record["args"]["run_record_out"] == str(output)
    assert record["files"][0]["sha256"] == sha256
    assert record["files"][0]["artifact_id"] == "artifact-apple"
    assert record["files"][0]["kind"] == "csv"
    assert record["files"][0]["sections"][0]["account_id"] == "apple"
    assert record["files"][0]["sections"][0]["status"] == "routed"
    assert record["files"][0]["moved_to"] is None
    assert csv.exists()
    assert not (folder / "processed").exists()


def test_manifest_csv_preserves_existing_empty_card_ending(tmp_path, db_path, capsys):
    plain = tmp_path / "plain"
    plain.mkdir()
    _csv(plain / "apple.csv")
    first = _run(["ingest", "batch", "--dir", str(plain), "--commit"], capsys)
    assert first["inserted"] == 1
    with connect(db_path) as conn:
        before = [tuple(row) for row in conn.execute("SELECT id, card_ending FROM accounts")]
        assert len(before) == 1
        assert not before[0][1]
    acquired = tmp_path / "acquired"
    acquired.mkdir()
    _csv(acquired / "apple_1007_activity_2025_01.csv")
    with connect(db_path) as conn:
        scan_manifest(acquired, year=2025, conn=conn)
    second = _run(["ingest", "batch", "--dir", str(acquired), "--manifest", str(acquired / "manifest.json"), "--commit"], capsys)
    assert second["errors"] == 0
    assert second["inserted"] == 0
    with connect(db_path) as conn:
        assert [tuple(row) for row in conn.execute("SELECT id, card_ending FROM accounts")] == before
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE is_active = 1").fetchone()[0] == 1


def test_manifest_multi_account_pdf_uses_section_routes(tmp_path, db_path, capsys):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _write_pdf(folder / "chase_1234_stmt_2025_01.pdf", [
        "Checking Account ending 1234\n01/03/2025 COFFEE -10.00",
        "Savings Account ending 5678\n01/04/2025 INTEREST 5.00",
    ])
    with connect(db_path) as conn:
        _account(conn, "checking", "1234", institution="Chase")
        _account(conn, "savings", "5678", institution="Chase", kind="savings")
        conn.commit()
        scan_manifest(folder, year=2025, conn=conn)
    data = _run(["ingest", "batch", "--dir", str(folder), "--manifest", str(folder / "manifest.json"), "--commit"], capsys)
    assert data["errors"] == 0
    assert data["inserted"] == 2
    with connect(db_path) as conn:
        assert {row[0] for row in conn.execute("SELECT account_id FROM transactions")} == {"checking", "savings"}


@pytest.mark.parametrize("rules", [
    {}, [None], [{"match": {}, "account_id": "a"}],
    [{"match": {"last4": "123"}, "account_id": "a"}],
    [{"match": {"filename_glob": 1}, "account_id": "a"}],
    [{"match": {"institution": "Test Bank"}, "account_id": ""}],
])
def test_routes_reject_invalid_account_maps(tmp_path, db_path, capsys, rules):
    path = tmp_path / "bad-map.json"
    path.write_text(json.dumps(rules))
    assert main(["ingest", "routes", "add", "--account-map", str(path)]) != 0
    assert json.loads(capsys.readouterr().out)["error"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 0
        assert conn.execute("SELECT value FROM settings WHERE key = 'ingest_routes'").fetchone() is None


@pytest.mark.parametrize("batch_flags", [False, True], ids=["no-batch-flags", "batch-flags"])
@pytest.mark.parametrize("stored", [False, True], ids=["account-map", "settings"])
def test_csv_routes_last4_from_normalized_export(tmp_path, db_path, capsys, stored, batch_flags):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _barclays_csv(folder / "export_2024.csv")
    routes = [{"match": {"last4": "8024", "institution": "Barclays"}, "account_id": "canonical-barclays"}]
    with connect(db_path) as conn:
        _account(conn, "canonical-barclays", "0001", institution="Barclays", kind="credit_card")
        _account(conn, "normalized-barclays", "8024", institution="Barclays", kind="credit_card")
        _account(conn, "filename-barclays", "2024", institution="Barclays", kind="credit_card")
        _account(conn, "batch-account", "2222", institution="Apple Card", kind="credit_card")
        if stored:
            conn.execute("INSERT INTO settings (key, value) VALUES ('ingest_routes', ?)", (json.dumps(routes),))
        conn.commit()
    args = ["ingest", "batch", "--dir", str(folder), "--commit"]
    if batch_flags:
        args += ["--institution", "apple", "--card-ending", "2222", "--account-id", "batch-account"]
    if not stored:
        path = tmp_path / "routes.json"
        path.write_text(json.dumps(routes))
        args += ["--account-map", str(path)]
    data = _run(args, capsys)
    assert data["errors"] == 0
    assert data["inserted"] == 1
    assert data["reports"][0]["account_id"] == "canonical-barclays"
    record = json.loads((folder / "ingest_run.json").read_text())
    assert record["files"][0]["sections"][0]["account_id"] == "canonical-barclays"
    with connect(db_path) as conn:
        assert conn.execute("SELECT account_id FROM transactions").fetchone()[0] == "canonical-barclays"


@pytest.mark.parametrize("filename", ["export.csv", "export_2024.csv"])
@pytest.mark.parametrize("flags", [
    [],
    ["--institution", "apple"],
    ["--card-ending", "2024"],
    ["--account-id", "batch-account"],
    ["--institution", "apple", "--card-ending", "2024", "--account-id", "batch-account"],
], ids=["no-flags", "institution", "card-ending", "account-id", "all-flags"])
def test_unmatched_csv_uses_normalized_identity(tmp_path, db_path, capsys, filename, flags):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _barclays_csv(folder / filename)
    with connect(db_path) as conn:
        _account(conn, "normalized-barclays", "8024", institution="Barclays", kind="credit_card")
        _account(conn, "filename-barclays", "2024", institution="Barclays", kind="credit_card")
        _account(conn, "batch-account", "2222", institution="Apple Card", kind="credit_card")
        conn.commit()
    data = _run(["ingest", "batch", "--dir", str(folder), "--commit"] + flags, capsys)
    assert data["errors"] == 0
    assert data["inserted"] == 1
    assert data["status"] == "complete"
    assert data["reports"][0]["source_name"] == "Barclays"
    assert data["reports"][0]["account_id"] == "normalized-barclays"
    record = json.loads((folder / "ingest_run.json").read_text())
    assert record["files"][0]["path"] == filename
    assert record["files"][0]["sections"][0]["account_id"] == "normalized-barclays"
    assert record["files"][0]["sections"][0]["status"] == "imported"
    with connect(db_path) as conn:
        assert [tuple(row) for row in conn.execute(
            "SELECT t.account_id, a.institution_name, a.card_ending "
            "FROM transactions t JOIN accounts a ON a.id = t.account_id"
        )] == [("normalized-barclays", "Barclays", "8024")]
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 3


@pytest.mark.parametrize("flags", [
    [],
    ["--institution", "barclays", "--card-ending", "4444", "--account-id", "batch-account"],
], ids=["filename-only", "batch-flags"])
def test_unmatched_csv_without_last4_does_not_guess_identity(tmp_path, db_path, capsys, flags):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _csv(folder / "apple_2222.csv")
    with connect(db_path) as conn:
        _account(conn, "filename-account", "2222", institution="Apple Card", kind="credit_card")
        _account(conn, "batch-account", "4444", institution="Barclays", kind="credit_card")
        conn.commit()
    data = _run(["ingest", "batch", "--dir", str(folder), "--commit"] + flags, capsys)
    assert data["errors"] == 0
    assert data["inserted"] == 1
    assert data["reports"][0]["source_name"] == "Apple Card"
    with connect(db_path) as conn:
        rows = conn.execute(
            "SELECT t.account_id, a.institution_name, a.card_ending "
            "FROM transactions t JOIN accounts a ON a.id = t.account_id"
        ).fetchall()
        assert len(rows) == 1
        assert rows[0]["account_id"] not in {"filename-account", "batch-account"}
        assert rows[0]["institution_name"] == "Apple Card"
        assert not rows[0]["card_ending"]


@pytest.mark.parametrize("stored", [False, True], ids=["account-map", "settings"])
def test_csv_filename_route_without_normalized_last4(tmp_path, db_path, capsys, stored):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _csv(folder / "apple.csv")
    routes = [{"match": {"filename_glob": "apple.csv"}, "account_id": "routed-apple"}]
    with connect(db_path) as conn:
        _account(conn, "routed-apple", "2222", institution="Apple Card", kind="credit_card")
        _account(conn, "batch-account", "4444", institution="Barclays", kind="credit_card")
        if stored:
            conn.execute("INSERT INTO settings (key, value) VALUES ('ingest_routes', ?)", (json.dumps(routes),))
        conn.commit()
    args = [
        "ingest", "batch", "--dir", str(folder), "--commit",
        "--institution", "barclays", "--card-ending", "4444", "--account-id", "batch-account",
    ]
    if not stored:
        account_map = tmp_path / "routes.json"
        account_map.write_text(json.dumps(routes))
        args += ["--account-map", str(account_map)]
    data = _run(args, capsys)
    assert data["errors"] == 0
    assert data["inserted"] == 1
    assert data["reports"][0]["source_name"] == "Apple Card"
    assert data["reports"][0]["account_id"] == "routed-apple"
    record = json.loads((folder / "ingest_run.json").read_text())
    assert record["files"][0]["sections"][0]["account_id"] == "routed-apple"
    assert record["files"][0]["sections"][0]["status"] == "imported"
    with connect(db_path) as conn:
        assert conn.execute("SELECT account_id FROM transactions").fetchone()[0] == "routed-apple"


def test_manifest_flags_do_not_leak_to_unmatched_csv(tmp_path, db_path, capsys):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _csv(folder / "apple_2222_activity_2025_01.csv")
    with connect(db_path) as conn:
        _account(conn, "manifest-apple", "2222", institution="Apple Card", kind="credit_card")
        _account(conn, "normalized-barclays", "8024", institution="Barclays", kind="credit_card")
        _account(conn, "filename-barclays", "2024", institution="Barclays", kind="credit_card")
        conn.commit()
        scan_manifest(folder, year=2025, conn=conn)
    # This CSV was not acquired by the manifest, despite sharing its batch.
    _barclays_csv(folder / "unrelated_2024.csv")
    data = _run([
        "ingest", "batch", "--dir", str(folder), "--manifest", str(folder / "manifest.json"),
        "--institution", "apple", "--card-ending", "2222", "--account-id", "manifest-apple",
        "--commit",
    ], capsys)
    assert data["files"] == 2
    assert data["errors"] == 0
    assert data["inserted"] == 2
    reports = {Path(report["file"]).name: report for report in data["reports"]}
    assert reports["apple_2222_activity_2025_01.csv"]["account_id"] == "manifest-apple"
    assert reports["unrelated_2024.csv"]["account_id"] == "normalized-barclays"
    assert reports["unrelated_2024.csv"]["source_name"] == "Barclays"
    record = json.loads((folder / "ingest_run.json").read_text())
    records = {item["path"]: item for item in record["files"]}
    assert records["unrelated_2024.csv"]["sections"][0]["account_id"] == "normalized-barclays"
    assert records["unrelated_2024.csv"]["sections"][0]["status"] == "imported"
    with connect(db_path) as conn:
        assert {row[0] for row in conn.execute("SELECT account_id FROM transactions")} == {
            "manifest-apple", "normalized-barclays",
        }


@pytest.mark.parametrize("sections", ["1,", ",1", "1,,", ",,1,,", " , s1, , ", "1,,1"])
def test_sections_empty_comma_parts_preserve_commit_and_run_record(tmp_path, db_path, capsys, sections):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _write_pdf(folder / "combined.pdf", [
        "Checking Account ending 1234\n01/03/2025 COFFEE -10.00",
        "Savings Account ending 5678\n01/04/2025 INTEREST 5.00",
    ])
    with connect(db_path) as conn:
        _account(conn, "checking", "1234")
        _account(conn, "savings", "5678", kind="savings")
        conn.commit()
    data = _run([
        "ingest", "batch", "--dir", str(folder), "--sections", sections, "--commit",
    ], capsys)
    assert data["errors"] == 0
    assert data["inserted"] == 1
    assert data["status"] == "complete"
    assert [report["section_index"] for report in data["reports"][0]["section_reports"]] == [1]
    record = json.loads((folder / "ingest_run.json").read_text())
    assert record["run_id"] == data["run_id"]
    assert record["dry_run"] is False
    assert record["args"]["sections"] == sections
    assert len(record["files"]) == 1
    assert record["files"][0]["path"] == "combined.pdf"
    assert [section["status"] for section in record["files"][0]["sections"]] == ["imported", "skipped"]
    assert [section["inserted"] for section in record["files"][0]["sections"]] == [1, 0]
    with connect(db_path) as conn:
        assert [tuple(row) for row in conn.execute(
            "SELECT account_id, description FROM transactions"
        )] == [("checking", "COFFEE")]
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 1


@pytest.mark.parametrize("failure", ["existing-directory", "write-oserror"])
@pytest.mark.parametrize("output_format", ["json", "cli"])
def test_run_record_failure_preserves_committed_summary(
    tmp_path, db_path, monkeypatch, capsys, failure, output_format,
):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _barclays_csv(folder / "export.csv")
    with connect(db_path) as conn:
        _account(conn, "barclays", "8024", institution="Barclays", kind="credit_card")
        conn.commit()
    output = tmp_path / "run-record.json"
    if failure == "existing-directory":
        output.mkdir()
    else:
        write_text = Path.write_text

        def fail_run_record_write(path, *args, **kwargs):
            if path == output:
                raise OSError("simulated run-record write failure")
            return write_text(path, *args, **kwargs)

        monkeypatch.setattr(Path, "write_text", fail_run_record_write)
    code = main([
        "ingest", "batch", "--dir", str(folder), "--commit",
        "--run-record-out", str(output), "--format", output_format,
    ])
    captured = capsys.readouterr().out
    assert code == 0, captured
    if output_format == "json":
        data = json.loads(captured)["data"]
        assert data["inserted"] == 1
        assert data["errors"] == 0
        assert data["ingest_errors"] == 0
        assert data["move_errors"] == 0
        assert data["files"] == 1
        assert data["dry_run"] is False
        assert data["status"] == "complete"
        assert data["reports"][0]["inserted"] == 1
        assert data["run_record_out"] is None
        assert isinstance(data["run_record_error"], str)
        assert data["run_record_error"]
        if failure == "write-oserror":
            assert "simulated run-record write failure" in data["run_record_error"]
    else:
        assert "inserted=1 skipped_duplicates=0 errors=0 ingest_errors=0 move_errors=0 files=1 dry_run=False" in captured
        assert "export.csv: inserted=1" in captured
        assert "WARNING:" in captured
        if failure == "write-oserror":
            assert "simulated run-record write failure" in captured
    assert (folder / "processed" / "export.csv").is_file()
    if failure == "existing-directory":
        assert output.is_dir()
    else:
        assert not output.exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT account_id FROM transactions").fetchone()[0] == "barclays"
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 1


def test_default_pdf_batch_preview_and_commit_report_same_plaid_account(
    tmp_path, db_path, monkeypatch, capsys,
):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _write_pdf(folder / "chase_1234.pdf", ["Checking Account ending 1234\n01/05/2025 COFFEE -10.00"])
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, plaid_account_id, is_active) "
            "VALUES ('plaid_chk', 'Chase', 'Chase Checking', 'checking', '1234', 'plaid_acc_1', 1)"
        )
        conn.commit()
    extractor = _fake_extractor_factory()
    original_extract = extractor.extract

    def extract(pdf_path, options):
        output = original_extract(pdf_path, options)
        output.result.statement_card_ending = "1234"
        output.result.statement_account_type = "checking"
        for txn in output.result.transactions:
            txn["source"] = "Chase"
            txn["card_ending"] = "1234"
        return output

    monkeypatch.setattr(extractor, "extract", extract)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: extractor)
    preview_rec = tmp_path / "preview_run.json"
    prev_data = _run(["ingest", "batch", "--dir", str(folder), "--run-record-out", str(preview_rec)], capsys)
    assert prev_data["reports"][0]["account_id"] == "plaid_chk"
    prev_run = json.loads(preview_rec.read_text())
    assert prev_run["files"][0]["sections"][0]["account_id"] == "plaid_chk"
    assert prev_run["files"][0]["sections"][0]["status"] == "routed"

    commit_data = _run(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert commit_data["reports"][0]["account_id"] == "plaid_chk"
    commit_run = json.loads((folder / "ingest_run.json").read_text())
    assert commit_run["files"][0]["sections"][0]["account_id"] == "plaid_chk"
    assert commit_run["files"][0]["sections"][0]["status"] == "imported"


def test_batch_file_needing_an_answer_exits_nonzero_with_runnable_next_commands(tmp_path, db_path, monkeypatch, capsys):
    folder = tmp_path / "uploads"
    folder.mkdir()
    _write_pdf(folder / "chase_5502_stmt_2025_01.pdf", ["Statement ending 5502\n01/03/2025 COFFEE -10.00"])
    extractor = _fake_extractor_factory()
    original_extract = extractor.extract

    def extract(pdf_path, options):
        output = original_extract(pdf_path, options)
        output.result.statement_card_ending = "5502"
        # Real extractors carry the hint into the statement's account kind (bsc/azure: kind=account_type_hint).
        output.result.statement_account_type = options.account_type_hint
        for txn in output.result.transactions:
            txn["source"] = "Chase"
            txn["card_ending"] = "5502"
        return output

    monkeypatch.setattr(extractor, "extract", extract)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: extractor)

    assert main(["ingest", "batch", "--dir", str(folder)]) != 0
    payload = json.loads(capsys.readouterr().out)
    report = payload["data"]["reports"][0]
    assert payload["status"] == "partial_error"
    assert report["error_code"] == "account_type_unknown"
    expected = [
        f"finance_cli ingest batch --dir {folder} --account-type {choice}"
        for choice in ("checking", "savings", "credit_card")
    ]
    assert report["next_commands"] == expected

    assert main(["ingest", "batch", "--dir", str(folder), "--format", "cli"]) != 0
    cli = capsys.readouterr().out
    for step in report["next_steps"]:
        assert f"NEXT: {step}" in cli
    for command in expected:
        assert f"RUN:  {command}" in cli

    # The printed command runs as printed (here: the preview, since the first run was one).
    assert main(expected[0].split()[1:]) == 0
    answered = json.loads(capsys.readouterr().out)["data"]
    assert answered["errors"] == 0 and answered["would_insert"] == 1


def test_batch_file_with_undetermined_institution_asks_for_it(tmp_path, db_path, monkeypatch, capsys):
    from finance_cli.extractors import institution_unknown

    folder = tmp_path / "uploads"
    folder.mkdir()
    _write_pdf(folder / "statement_2025_01.pdf", ["Checking Account ending 7001\n01/03/2025 COFFEE -10.00"])
    extractor = _fake_extractor_factory()
    original_extract = extractor.extract

    def extract(pdf_path, options):
        # As bsc/azure do: with no institution in the statement or the hint, the answer is needed.
        if not options.institution_hint:
            raise institution_unknown()
        output = original_extract(pdf_path, options)
        output.result.statement_card_ending = "7001"
        output.result.statement_account_type = "checking"
        for txn in output.result.transactions:
            txn["source"] = options.institution_hint
            txn["card_ending"] = "7001"
        return output

    monkeypatch.setattr(extractor, "extract", extract)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: extractor)

    assert main(["ingest", "batch", "--dir", str(folder), "--format", "cli"]) == 1
    cli = capsys.readouterr().out
    assert "institution_unknown" in cli and "NEXT: Ask the user which bank" in cli
    run_line = next(line for line in cli.splitlines() if line.strip().startswith("RUN:"))
    assert run_line.strip() == f"RUN:  finance_cli ingest batch --dir {folder} --institution '<institution name>'"

    # The printed command, with the user's answer in place of the placeholder, runs.
    assert main(["ingest", "batch", "--dir", str(folder), "--institution", "Chase"]) == 0
    answered = json.loads(capsys.readouterr().out)["data"]
    assert answered["errors"] == 0 and answered["would_insert"] == 1
