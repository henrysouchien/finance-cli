from __future__ import annotations

import hashlib
import json
from argparse import Namespace
from pathlib import Path
from typing import Any

import pytest

from finance_cli import agent_artifacts, tax_sources
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.ingest_manifest import scan_manifest, sync_manifest_evidence, verify_manifest
from finance_cli.ledger_guard import undo_batch

YEAR = 2025
MONTHS = [f"{YEAR}-{month:02d}" for month in range(1, 13)]


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _pdf(folder: Path, name: str, marker: str = "statement") -> Path:
    path = folder / name
    path.write_bytes(b"%PDF-1.7\n" + marker.encode("ascii") + b"\n" + b" " * 6000 + b"\n%%EOF\n")
    return path


def _save_manifest(folder: Path, manifest: dict[str, Any]) -> Path:
    path = folder / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return path


def _status_entry(template: dict[str, Any], period: str, verdict: str, note: str) -> dict[str, Any]:
    return {
        **template,
        "path": None,
        "sha256": None,
        "size": None,
        "magic_ok": None,
        "period": period,
        "verdict": verdict,
        "note": note,
    }


def _add_linked_source(conn, *, account: str = "acct-citi", last4: str = "1234") -> str:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_type, card_ending) VALUES (?, ?, ?, ?)",
        (account, "Citi", "credit_card", last4),
    )
    conn.commit()
    result = tax_sources.handle_sources_add(
        Namespace(
            year=YEAR,
            kind="card",
            institution="Citi",
            profile_label=None,
            role=None,
            access_mode=None,
            expect=None,
            opened_on=None,
            closed_on=None,
            notes=None,
            dry_run=False,
        ),
        conn,
    )
    source = result["data"]["source_id"]
    tax_sources.handle_sources_link(Namespace(source=source, account=account, dry_run=False), conn)
    return source


def test_naming_and_magic_verify(tmp_path: Path, db_path: Path, capsys) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    january = _pdf(folder, "citi_1234_stmt_2025_01.pdf", "January")
    html = folder / "citi_1234_stmt_2025_02.pdf"
    html.write_bytes(b"<!doctype html><html>Sign in</html>" + b" " * 6000)
    small = folder / "citi_1234_stmt_2025_03.pdf"
    small.write_bytes(b"%PDF-1.7\n%%EOF\n")
    duplicate = folder / "citi_1234_stmt_2025_04.pdf"
    duplicate.write_bytes(january.read_bytes())
    bad_name = _pdf(folder, "citi_1234_stmt_2025_january.pdf", "month must be numeric")

    # Scan and verify apply one acceptance rule: a file it refuses is left out by both, with the same reason.
    manifest = scan_manifest(folder, year=YEAR)
    assert {entry["path"] for entry in manifest["entries"]} == {january.name, duplicate.name}
    reasons = {finding["file"]: finding["reason"] for finding in manifest["not_included"]}
    assert set(reasons) == {bad_name.name, html.name, small.name}
    assert "rename to {institution}_{last4|none}_" in reasons[bad_name.name]
    assert "not a PDF" in reasons[html.name]
    assert "under the 5120-byte minimum" in reasons[small.name]
    assert (folder / "manifest.json").is_file()
    january_entry = next(entry for entry in manifest["entries"] if entry["path"] == january.name)
    assert january_entry["institution_key"] == "Citi"
    assert january_entry["account_last4"] == "1234"
    assert january_entry["period"] == "2025-01"
    assert january_entry["sha256"] == hashlib.sha256(january.read_bytes()).hexdigest()
    assert january_entry["size"] == january.stat().st_size
    assert january_entry["magic_ok"] is True
    assert january_entry["method"] == "manual_upload"
    assert isinstance(january_entry["native"], bool)
    assert all(not Path(entry["path"]).is_absolute() for entry in manifest["entries"] if entry.get("path"))

    report = verify_manifest(folder, year=YEAR)
    assert report["not_included"] == manifest["not_included"]
    assert report["naming_errors"] == []
    assert report["magic_errors"] == []
    assert report["ok"] is False
    assert any(
        group["sha256"] == january_entry["sha256"]
        and {january.name, duplicate.name} <= set(group["paths"])
        for group in report["duplicate_shas"]
    )

    # A manifest written before the rule held (or by hand) lists a refused file: verify refuses it by the same rule.
    stale = {**january_entry, "path": small.name, "period": "2025-03", "magic_ok": False,
             "sha256": hashlib.sha256(small.read_bytes()).hexdigest(), "size": small.stat().st_size}
    stale.pop("sections", None)
    manifest["entries"].append(stale)
    _save_manifest(folder, manifest)
    refused = verify_manifest(folder, year=YEAR)
    assert refused["magic_errors"] == [small.name]
    assert f"{small.name}: {reasons[small.name]}" in refused["errors"]

    with pytest.raises(ValidationError):
        scan_manifest(folder, year=YEAR, method="not_an_acquisition_method", write_file=False)
    january_entry["method"] = "not_an_acquisition_method"
    _save_manifest(folder, manifest)
    with connect(db_path) as conn:
        invalid_method = verify_manifest(folder, year=YEAR, conn=conn)
    assert invalid_method["ok"] is False
    assert "method" in json.dumps(invalid_method["errors"]).lower()

    code = main(["ingest", "manifest", "verify", "--dir", str(folder), "--year", str(YEAR)])
    payload = json.loads(capsys.readouterr().out)
    assert code != 0
    assert payload["status"] == "error"
    context = payload["context"]
    for key in ("ok", "errors", "warnings", "missing_periods", "duplicate_shas", "naming_errors", "magic_errors", "not_included"):
        assert context[key] == invalid_method[key]
    rescan = f"finance_cli ingest manifest scan --dir {folder} --year {YEAR}"
    assert payload["next_steps"] == [rescan]

    # The CLI refusal names every failing file with its rule and fix, then the command that rebuilds the manifest.
    code = main(["ingest", "manifest", "verify", "--dir", str(folder), "--format", "cli"])
    out = capsys.readouterr().out
    assert code != 0
    assert f"- {small.name}: PDF is {small.stat().st_size} bytes, under the 5120-byte minimum" in out
    assert f"{january.name}: Invalid method" in out
    assert f"Next: {rescan}" in out


def test_missing_period_detection(tmp_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    manifest = scan_manifest(folder, year=YEAR)
    initial = verify_manifest(folder, year=YEAR)
    assert initial["missing_periods"] == {"Citi:1234": MONTHS[1:]}

    template = manifest["entries"][0]
    manifest["entries"].extend(
        [
            _status_entry(template, "2025-02", "none_issued", "Issuer confirmed no February statement was issued"),
            _status_entry(template, "2025-03", "portal_none", "Portal returned no documents; not issuer confirmation"),
        ]
    )
    _save_manifest(folder, manifest)
    updated = verify_manifest(folder, year=YEAR)
    assert updated["missing_periods"] == {"Citi:1234": MONTHS[2:]}
    assert "2025-02" not in updated["missing_periods"]["Citi:1234"]
    assert "2025-03" in updated["missing_periods"]["Citi:1234"]


def test_sync_evidence_preview_then_commit(tmp_path: Path, db_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    january = _pdf(folder, "citi_1234_stmt_2025_01.pdf", "January")
    _pdf(folder, "citi_1234_stmt_2025_06.pdf", "June already reconciled")
    manifest = scan_manifest(folder, year=YEAR)
    template = next(entry for entry in manifest["entries"] if entry["period"] == "2025-01")
    none_issued_note = "Issuer confirmed that no February statement was issued"
    manifest["entries"].extend(
        [
            _status_entry(template, "2025-02", "none_issued", none_issued_note),
            _status_entry(template, "2025-03", "unavailable", "Issuer cannot provide the statement"),
            _status_entry(template, "2025-04", "auth_blocked", "Issuer authentication failed"),
            _status_entry(template, "2025-05", "portal_none", "Empty portal search is not evidence of no issuance"),
        ]
    )
    manifest_path = _save_manifest(folder, manifest)

    with connect(db_path) as conn:
        source = _add_linked_source(conn)
        tax_sources.mark_source_evidence(
            conn,
            source_id=source,
            account_id="acct-citi",
            tax_year=YEAR,
            period="2025-06",
            state="reconciled",
            reconcile_method="balance_roll",
            detail={"opening_cents": 1000, "net_cents": -500, "closing_cents": 1500},
            commit=True,
            reason="Existing verified June balance roll",
        )
        reconciled = dict(conn.execute("SELECT * FROM tax_source_evidence WHERE period = '2025-06'").fetchone())
        before = list(conn.iterdump())
        changes = conn.total_changes
        batches_before = conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0]

        preview = sync_manifest_evidence(conn, manifest_path=manifest_path, year=YEAR)
        assert preview["dry_run"] is True
        assert preview["batch_id"] is None
        assert preview["plan_hash"].startswith("sha256:")
        assert preview["would_change"] == 5
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before

        with pytest.raises(ValidationError):
            sync_manifest_evidence(conn, manifest_path=manifest_path, year=YEAR, commit=True)
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before

        result = sync_manifest_evidence(
            conn,
            dir_path=folder,
            year=YEAR,
            commit=True,
            reason="Record issuer acquisition outcomes",
            expect_plan=preview["plan_hash"],
        )
        assert result["dry_run"] is False
        assert result["batch_id"]
        assert result["plan_hash"] == preview["plan_hash"]
        assert result["would_change"] == 5
        rows = [dict(row) for row in conn.execute("SELECT * FROM tax_source_evidence ORDER BY period")]
        by_period = {row["period"]: row for row in rows}
        assert len(rows) == 5
        assert set(by_period) == {"2025-01", "2025-02", "2025-03", "2025-04", "2025-06"}
        assert all(row["source_id"] == source for row in rows)
        assert all(row["account_id"] == "acct-citi" for row in rows)
        assert by_period["2025-01"]["state"] == "acquired"
        assert by_period["2025-01"]["artifact_sha256"] == hashlib.sha256(january.read_bytes()).hexdigest()
        assert by_period["2025-01"]["artifact_relpath"] == january.name
        assert by_period["2025-02"]["state"] == "attested"
        assert by_period["2025-02"]["attestation_text"] == none_issued_note
        assert json.loads(by_period["2025-02"]["detail_json"])["attestation_kind"] == "no_form_issued"
        assert by_period["2025-03"]["state"] == "blocked"
        assert by_period["2025-03"]["blocked_reason"] == "not_available"
        assert by_period["2025-04"]["state"] == "blocked"
        assert by_period["2025-04"]["blocked_reason"] == "auth_failed"
        assert "auth_blocked" in json.dumps(json.loads(by_period["2025-04"]["detail_json"]))
        assert by_period["2025-06"] == reconciled
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == batches_before + 1
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (result["batch_id"],)).fetchone()
        assert batch is not None
        assert batch["reason"] == "Record issuer acquisition outcomes"
        assert batch["rows_changed"] == 5
        assert conn.execute("SELECT COUNT(*) FROM ledger_batch_rows WHERE batch_id = ?", (batch["id"],)).fetchone()[0] == 5
        assert "portal_none" in json.dumps(result).lower()
        artifact = agent_artifacts.resolve_artifact(conn, by_period["2025-01"]["artifact_sha256"])
        assert artifact["size_bytes"] == january.stat().st_size
        assert artifact["producer"] == "ingest.manifest.sync-evidence"
        assert agent_artifacts.read_artifact_bytes(conn, artifact) == january.read_bytes()
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 1


@pytest.mark.parametrize("existing_artifact", [False, True])
def test_manifest_artifact_preview_resolution_and_undo(
    tmp_path: Path, db_path: Path, monkeypatch, existing_artifact: bool,
) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    receipt = _pdf(folder, "citi_1234_stmt_2025_01.pdf", "Replacement receipt")
    scan_manifest(folder, year=YEAR)
    previous = _pdf(tmp_path, "previous.pdf", "Previously registered receipt")

    def register(conn, file_path):
        data = file_path.read_bytes()
        sha256 = hashlib.sha256(data).hexdigest()
        rel_path = f"uploads/artifacts/{sha256}/{file_path.name}"
        agent_artifacts.write_artifact_bytes(conn, rel_path, data)
        return agent_artifacts.register_artifact(
            conn, sha256=sha256, rel_path=rel_path, name=file_path.name,
            size_bytes=len(data), magic="application/pdf",
        )

    sha256 = hashlib.sha256(receipt.read_bytes()).hexdigest()
    stored_path = tmp_path / "uploads" / "artifacts" / sha256 / receipt.name
    with connect(db_path) as conn:
        source = _add_linked_source(conn)
        old_artifact = register(conn, previous)
        tax_sources.mark_source_evidence(
            conn, source_id=source, account_id="acct-citi", tax_year=YEAR,
            period="2025-01", state="acquired",
            artifact_sha256=old_artifact["sha256"], artifact_relpath=previous.name,
            commit=True, reason="Existing acquired evidence",
        )
        original = dict(conn.execute("SELECT * FROM tax_source_evidence").fetchone())
        if existing_artifact:
            register(conn, receipt)
            conn.commit()
        before = list(conn.iterdump())
        changes = conn.total_changes
        validation_shas = []
        mark = tax_sources.mark_source_evidence

        def capture_validation(*args, **kwargs):
            validation_shas.append(kwargs["artifact_sha256"])
            return mark(*args, **kwargs)

        monkeypatch.setattr("finance_cli.ingest_manifest.mark_source_evidence", capture_validation)
        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        repeated_preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        assert preview["plan_hash"] == repeated_preview["plan_hash"]
        assert preview["would_change"] == (2 if existing_artifact else 3)
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before
        assert stored_path.exists() is existing_artifact
        with pytest.raises(ValidationError) as mismatch:
            sync_manifest_evidence(
                conn, dir_path=folder, year=YEAR, commit=True,
                reason="Reject changed plan", expect_plan="sha256:incorrect",
            )
        assert mismatch.value.error_code == "plan_mismatch"
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before
        assert stored_path.exists() is existing_artifact

        result = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True,
            reason="Replace acquired evidence", expect_plan=preview["plan_hash"],
        )
        assert validation_shas == [sha256 if existing_artifact else None] * 4
        assert result["plan_hash"] == preview["plan_hash"]
        assert result["would_change"] == preview["would_change"]
        artifact = agent_artifacts.resolve_artifact(conn, sha256)
        assert artifact["verified"] is True
        assert stored_path.read_bytes() == receipt.read_bytes()
        assert tax_sources.resolve_artifact_sha256(conn, sha256) == []
        live = conn.execute(
            "SELECT * FROM tax_source_evidence WHERE supersedes_id IS NULL",
        ).fetchone()
        assert live["artifact_sha256"] == sha256
        superseded = conn.execute(
            "SELECT * FROM tax_source_evidence WHERE id=?", (original["id"],),
        ).fetchone()
        assert superseded["artifact_sha256"] == old_artifact["sha256"]
        assert superseded["supersedes_id"] == live["id"]
        tables = [row[0] for row in conn.execute(
            "SELECT table_name FROM ledger_batch_rows WHERE batch_id=? ORDER BY seq",
            (result["batch_id"],),
        )]
        assert tables == (
            ["tax_source_evidence", "tax_source_evidence"] if existing_artifact
            else ["agent_artifacts", "tax_source_evidence", "tax_source_evidence"]
        )

        undo_preview = undo_batch(conn, result["batch_id"])
        assert undo_preview["would_change"] == result["would_change"]
        undo_batch(conn, result["batch_id"], commit=True, reason="Undo acquisition receipt")
        assert dict(conn.execute("SELECT * FROM tax_source_evidence").fetchone()) == original
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 1 + int(existing_artifact)
        assert agent_artifacts.resolve_artifact(conn, old_artifact["sha256"])["verified"] is True
        assert stored_path.read_bytes() == receipt.read_bytes()
        if not existing_artifact:
            with pytest.raises(ValueError, match="artifact not found"):
                agent_artifacts.resolve_artifact(conn, sha256)


def test_manifest_artifact_registration_rolls_back_with_evidence(tmp_path: Path, db_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    scan_manifest(folder, year=YEAR)
    with connect(db_path) as conn:
        _add_linked_source(conn)
        conn.execute(
            "CREATE TRIGGER reject_manifest_evidence BEFORE INSERT ON tax_source_evidence "
            "BEGIN SELECT RAISE(ABORT, 'reject evidence'); END"
        )
        conn.commit()
        before = list(conn.iterdump())
        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        assert preview["would_change"] == 2
        with pytest.raises(ValueError, match="Nothing was saved"):
            sync_manifest_evidence(
                conn, dir_path=folder, year=YEAR, commit=True,
                reason="Attempt atomic artifact registration", expect_plan=preview["plan_hash"],
            )
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0] == 0
        assert list(conn.iterdump()) == before


def test_manifest_validation_failure_does_not_copy_planned_artifacts(tmp_path: Path, db_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf", "First receipt")
    _pdf(folder, "citibank_1234_stmt_2025_01.pdf", "Second receipt for same source cell")
    scan_manifest(folder, year=YEAR)
    with connect(db_path) as conn:
        _add_linked_source(conn)
        before = list(conn.iterdump())
        changes = conn.total_changes
        with pytest.raises(ValidationError) as conflict:
            sync_manifest_evidence(
                conn, dir_path=folder, year=YEAR, commit=True,
                reason="Reject conflicting receipts",
            )
        assert conflict.value.error_code == "conflicting_manifest_verdicts"
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before
        assert not (tmp_path / "uploads" / "artifacts").exists()


def test_ingest_batch_uses_manifest_routing_hints(tmp_path: Path, db_path: Path, monkeypatch, capsys) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    pdf = _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    csv = folder / "citi_5678_stmt_2025_01.csv"
    csv.write_text("Date,Description,Amount\n2025-01-03,Coffee,-10.00\n", encoding="utf-8")
    with connect(db_path) as conn:
        conn.executemany(
            "INSERT INTO accounts (id, institution_name, account_type, card_ending) VALUES (?, 'Citi', 'credit_card', ?)",
            [("acct-pdf", "1234"), ("acct-csv", "5678")],
        )
        conn.commit()
        manifest = scan_manifest(folder, year=YEAR, conn=conn)
    manifest_path = _save_manifest(folder, manifest)
    calls: dict[str, dict[str, Any]] = {}

    def capture(_conn, **kwargs):
        file_path = Path(kwargs["file_path"])
        calls[file_path.name] = kwargs
        return {"data": {"file": str(file_path), "inserted": 1, "skipped_duplicates": 0, "errors": 0}}

    monkeypatch.setattr("finance_cli.commands.ingest._process_statement_file", capture)
    monkeypatch.setattr("finance_cli.commands.ingest._process_csv_file", capture)
    code = main(["ingest", "batch", "--dir", str(folder), "--manifest", str(manifest_path), "--backend", "bsc"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["data"]["errors"] == 0
    assert payload["data"]["files"] == 2
    assert set(calls) == {pdf.name, csv.name}
    assert calls[pdf.name]["institution_hint"] == "Citi"
    assert calls[pdf.name]["card_ending_hint"] == "1234"
    assert calls[pdf.name]["account_id"] == "acct-pdf"
    assert calls[csv.name]["institution_hint"] == "Citi"
    assert calls[csv.name]["account_id"] == "acct-csv"
    assert pdf.is_file() and csv.is_file()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0


def test_artifact_registration_requirement_is_opt_in(tmp_path: Path, db_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    pdf = _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    with connect(db_path) as conn:
        manifest = scan_manifest(folder, year=YEAR, conn=conn)
        optional = verify_manifest(folder, year=YEAR, conn=conn)
        assert optional["ok"] is True
        assert any("agent_artifacts" in warning for warning in optional["warnings"])

        manifest["require_artifacts"] = True
        _save_manifest(folder, manifest)
        required = verify_manifest(folder, year=YEAR, conn=conn)
        assert required["ok"] is False
        assert any("agent_artifacts" in error for error in required["errors"])

        sha256 = hashlib.sha256(pdf.read_bytes()).hexdigest()
        rel_path = f"uploads/artifacts/{sha256}/{pdf.name}"
        agent_artifacts.write_artifact_bytes(conn, rel_path, pdf.read_bytes())
        conn.execute(
            "INSERT INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic) "
            "VALUES (?, ?, ?, ?, ?, 'application/pdf')",
            ("artifact-required", sha256, rel_path, pdf.name, pdf.stat().st_size),
        )
        conn.commit()
        registered = verify_manifest(folder, year=YEAR, conn=conn)
        assert registered["ok"] is True
        assert not any("agent_artifacts" in warning for warning in registered["warnings"])


def test_scan_records_section_detection_hints(tmp_path: Path, db_path: Path, monkeypatch) -> None:
    from finance_cli.statement_sections import Section

    folder = tmp_path / "acquisition"
    folder.mkdir()
    pdf = _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    section = Section(
        index=1,
        pages=[1, 2],
        kind="ledger",
        last4="1234",
        ledger_rows_estimate=12,
        route={"account_id": "acct-citi"},
    )
    calls = []
    with connect(db_path) as conn:
        def detect(path, *, conn=None):
            calls.append((Path(path), conn))
            return [section]

        monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", detect)
        manifest = scan_manifest(folder, year=YEAR, conn=conn, write_file=False)
        assert calls == [(pdf, conn)]
    assert manifest["entries"][0]["sections"] == [section.to_dict()]
    assert not (folder / "manifest.json").exists()


def test_scan_preserves_explicit_acquisition_statuses(tmp_path: Path, monkeypatch) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    manifest = scan_manifest(folder, year=YEAR)
    acquired = manifest["entries"][0]
    acquired["note"] = "Original native issuer download"
    statuses = [
        _status_entry(acquired, "2025-02", "none_issued", "Issuer confirmed no document"),
        _status_entry(acquired, "2025-03", "unavailable", "Issuer cannot supply document"),
        _status_entry(acquired, "2025-04", "auth_blocked", "Authentication requires account owner"),
    ]
    manifest["entries"].extend(statuses)
    summary = [{"institution_key": "Citi", "account_last4": "1234", "verdict": "auth_blocked", "note": "Owner action needed"}]
    manifest["verdicts"] = summary
    _save_manifest(folder, manifest)

    rescanned = scan_manifest(folder, year=YEAR)
    assert len(rescanned["entries"]) == 4
    assert [entry for entry in rescanned["entries"] if entry["verdict"] != "acquired"] == statuses
    assert rescanned["verdicts"] == summary
    assert next(entry for entry in rescanned["entries"] if entry["verdict"] == "acquired")["note"] == acquired["note"]
    assert json.loads((folder / "manifest.json").read_text(encoding="utf-8")) == rescanned


@pytest.mark.parametrize(
    ("content", "valid"),
    [
        ("Date,Description,Amount\n2025-01-03,Café,-10.00\n".encode("utf-8"), True),
        (b"Date,Description,Amount\n2025-01-03,\xff,-10.00\n", False),
        (b" \t\n", False),
    ],
)
def test_csv_receipts_require_nonempty_utf8(tmp_path: Path, content: bytes, valid: bool) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    csv = folder / "citi_1234_stmt_2025_01.csv"
    csv.write_bytes(content)
    manifest = scan_manifest(folder, year=YEAR)
    report = verify_manifest(folder, year=YEAR)
    assert report["ok"] is True
    if valid:
        assert manifest["entries"][0]["magic_ok"] is True
        assert report["not_included"] == []
    else:
        assert manifest["entries"] == []
        assert [finding["file"] for finding in manifest["not_included"]] == [csv.name]
        assert "export it again" in manifest["not_included"][0]["reason"]
        assert report["not_included"] == manifest["not_included"]


@pytest.mark.parametrize("escape", ["parent", "absolute", "symlink"])
def test_manifest_rejects_paths_outside_acquisition_directory(tmp_path: Path, monkeypatch, escape: str) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    pdf = _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    outside = _pdf(tmp_path, pdf.name)
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    manifest = scan_manifest(folder, year=YEAR)
    if escape == "parent":
        manifest["entries"][0]["path"] = f"../{outside.name}"
    elif escape == "absolute":
        manifest["entries"][0]["path"] = str(outside)
    else:
        pdf.unlink()
        pdf.symlink_to(outside)
    _save_manifest(folder, manifest)

    report = verify_manifest(folder, year=YEAR)
    assert report["ok"] is False
    assert any("escapes" in error for error in report["errors"])
    if escape == "symlink":
        with pytest.raises(ValidationError, match="escapes"):
            scan_manifest(folder, year=YEAR)


def test_normalized_csv_import_routes_to_explicit_existing_account(tmp_path: Path, db_path: Path) -> None:
    from finance_cli.importers import import_normalized_rows

    file_path = tmp_path / "citi_1234_stmt_2025_01.csv"
    file_path.write_text("Date,Description,Amount\n2025-01-03,Coffee,-10.00\n", encoding="utf-8")
    target = "manually-created-account-with-arbitrary-id"
    decoy = "another-citi-account"
    rows = [
        {
            "Date": "2025-01-03",
            "Description": "Coffee",
            "Amount": "-10.00",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Citi",
            "Is Payment": "false",
        }
    ]
    with connect(db_path) as conn:
        conn.executemany(
            "INSERT INTO accounts (id, institution_name, account_type, card_ending) VALUES (?, 'Citi', 'credit_card', '1234')",
            [(target,), (decoy,)],
        )
        conn.commit()
        before = list(conn.iterdump())
        changes = conn.total_changes
        preview = import_normalized_rows(
            conn, rows, "Citi", account_id=target, file_path=file_path, dry_run=True,
        )
        assert preview.inserted == 1
        assert preview.errors == 0
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before

        committed = import_normalized_rows(
            conn, rows, "Citi", account_id=target, file_path=file_path,
        )
        assert committed.inserted == 1
        assert committed.errors == 0
        transactions = conn.execute("SELECT account_id, amount_cents FROM transactions").fetchall()
        assert [(row["account_id"], row["amount_cents"]) for row in transactions] == [(target, -1000)]
        assert {row["id"] for row in conn.execute("SELECT id FROM accounts")} == {target, decoy}
        batch = conn.execute("SELECT * FROM import_batches").fetchone()
        assert batch["account_id"] == target
        assert batch["source_type"] == "csv"
        assert batch["file_path"] == str(file_path)
        assert batch["file_hash_sha256"] == hashlib.sha256(file_path.read_bytes()).hexdigest()
        assert batch["extracted_count"] == batch["imported_count"] == 1

        repeated = import_normalized_rows(
            conn, rows, "Citi", account_id=target, file_path=file_path, dry_run=True,
        )
        assert repeated.inserted == 0
        assert repeated.skipped_duplicates == 1
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 1


@pytest.mark.parametrize("with_transaction_ids", [False, True])
def test_descending_paypal_gross_fee_groups_reconcile(db_path: Path, with_transaction_ids: bool) -> None:
    from finance_cli.importers import import_normalized_rows

    # Each exported transaction expands gross-first, then fee. Reversing the
    # source chronology must not reverse those adjacent legs within a group.
    rows = [
        {
            "Date": "2025-01-03", "Description": "Newer buyer", "Amount": "50.00",
            "Running Balance": "246.80", "Transaction ID": "NEW",
        },
        {
            "Date": "2025-01-03", "Description": "PayPal Fee - Newer buyer", "Amount": "-1.80",
            "Running Balance": "245.00", "Transaction ID": "NEW:fee",
        },
        {
            "Date": "2025-01-02", "Description": "Older buyer", "Amount": "100.00",
            "Running Balance": "200.00", "Transaction ID": "OLD",
        },
        {
            "Date": "2025-01-02", "Description": "PayPal Fee - Older buyer", "Amount": "-3.20",
            "Running Balance": "196.80", "Transaction ID": "OLD:fee",
        },
    ]
    for row in rows:
        row.update({"Source": "PayPal", "Account Type": "checking", "Is Payment": "false"})
        if not with_transaction_ids:
            row.pop("Transaction ID")
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, rows, "PayPal", dry_run=True)
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0
    assert report.inserted == 4
    assert report.errors == 0
    assert report.reconciled is True
    assert report.reconcile_status == "matched"
    assert report.tieout["opening_cents"] == 10000
    assert report.tieout["closing_cents"] == 24500
    assert report.tieout["net_cents"] == 14500
    assert report.tieout["delta_cents"] == 0
    assert report.tieout["breaks"] == []


@pytest.mark.parametrize("with_transaction_ids", [False, True])
def test_descending_paypal_export_normalizes_and_reconciles(
    tmp_path: Path, db_path: Path, with_transaction_ids: bool,
) -> None:
    from finance_cli.importers import import_normalized_rows, normalize_csv

    file_path = tmp_path / "paypal_activity.csv"
    newer_id = "NEW" if with_transaction_ids else ""
    older_id = "OLD" if with_transaction_ids else ""
    file_path.write_text(
        "Date,Time,TimeZone,Name,Type,Status,Currency,Gross,Fee,Net,Balance,Transaction ID\n"
        f"01/03/2025,12:00:00,PST,Newer buyer,Express Checkout Payment,Completed,USD,50.00,-1.80,48.20,245.00,{newer_id}\n"
        f"01/02/2025,12:00:00,PST,Older buyer,Express Checkout Payment,Completed,USD,100.00,-3.20,96.80,196.80,{older_id}\n",
        encoding="utf-8",
    )
    normalized = normalize_csv(file_path, "paypal_activity")
    assert normalized.source_name == "PayPal"
    assert normalized.raw_row_count == 2
    assert normalized.skipped_row_count == 0
    assert len(normalized.rows) == 4
    assert len([row for row in normalized.rows if row["Description"].startswith("PayPal Fee - ")]) == 2

    with connect(db_path) as conn:
        before = list(conn.iterdump())
        preview = import_normalized_rows(
            conn, normalized.rows, normalized.source_name, file_path=file_path, dry_run=True,
        )
        assert list(conn.iterdump()) == before
        assert preview.inserted == 4
        assert preview.reconciled is True
        assert preview.tieout["opening_cents"] == 10000
        assert preview.tieout["closing_cents"] == 24500
        assert preview.tieout["net_cents"] == 14500
        assert preview.tieout["breaks"] == []

        committed = import_normalized_rows(conn, normalized.rows, normalized.source_name, file_path=file_path)
        assert committed.inserted == 4
        assert committed.errors == 0
        assert committed.reconciled is True
        assert committed.tieout == preview.tieout
        batch = conn.execute("SELECT * FROM import_batches").fetchone()
        assert batch["bank_parser"] == "PayPal"
        assert batch["reconcile_status"] == "matched"
        assert batch["tieout_method"] == "csv_running_balance"
        assert batch["opening_balance_cents"] == 10000
        assert batch["new_balance_cents"] == 24500
        assert json.loads(batch["tieout_json"]) == committed.tieout
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 4


def test_scan_records_canonical_files_and_lists_the_rest_as_not_included(tmp_path: Path, monkeypatch) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    malformed = _pdf(folder, "citi_1234_stmt_2025_january.pdf")
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    # No canonical file: an empty manifest plus the Finding, not an error.
    empty = scan_manifest(folder, year=YEAR)
    assert empty["entries"] == []
    assert [finding["file"] for finding in empty["not_included"]] == [malformed.name]
    report = verify_manifest(folder, year=YEAR)
    assert report["ok"] is True
    assert [finding["file"] for finding in report["not_included"]] == [malformed.name]

    corrected = folder / "citi_1234_stmt_2025_01.pdf"
    malformed.rename(corrected)
    stray = _pdf(folder, "README.pdf")
    rescanned = scan_manifest(folder, year=YEAR)
    assert [entry["path"] for entry in rescanned["entries"]] == [corrected.name]
    assert rescanned["entries"][0]["period"] == "2025-01"
    assert [finding["file"] for finding in rescanned["not_included"]] == [stray.name]
    assert "not_included" not in json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    report = verify_manifest(folder, year=YEAR)
    assert report["ok"] is True
    assert report["naming_errors"] == []
    assert [finding["file"] for finding in report["not_included"]] == [stray.name]


def test_manifest_follows_a_committed_import_into_processed(tmp_path: Path, db_path: Path) -> None:
    from finance_cli.ingest_manifest import processed_path

    folder = tmp_path / "acquisition"
    folder.mkdir()
    statement = _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    with connect(db_path) as conn:
        _add_linked_source(conn)
        scan_manifest(folder, year=YEAR, conn=conn)
        # What `ingest statement|batch --commit` does to an imported file.
        moved = processed_path(folder, statement)
        moved.parent.mkdir()
        statement.rename(moved)
        assert verify_manifest(folder, year=YEAR, conn=conn)["ok"] is True
        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        assert [row["period"] for row in preview["results"]] == ["2025-01"]

        moved.write_bytes(moved.read_bytes() + b"tampered")
        report = verify_manifest(folder, year=YEAR, conn=conn)
    assert report["ok"] is False
    assert any("sha256 does not match file" in error for error in report["errors"])


def test_sync_evidence_repeats_files_the_manifest_does_not_hold(tmp_path: Path, db_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    stray = _pdf(folder, "Statement-Jan.pdf")
    with connect(db_path) as conn:
        _add_linked_source(conn)
        scan_manifest(folder, year=YEAR, conn=conn)
        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
    assert [row["period"] for row in preview["results"]] == ["2025-01"]
    assert [finding["file"] for finding in preview["not_included"]] == [stray.name]


def test_sync_evidence_matches_registered_names_and_lists_unmatched_files(
    tmp_path: Path, db_path: Path, capsys, monkeypatch,
) -> None:
    import shlex

    folder = tmp_path / "acquisition"
    folder.mkdir()
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    statement = _pdf(folder, "harborlight_cu_none_stmt_2025_01.pdf", "Harborlight")
    _pdf(folder, "pelican_card_none_stmt_2025_01.pdf", "Pelican")
    stray = _pdf(folder, "zephyr_bank_none_stmt_2025_01.pdf", "Zephyr")
    for kind, institution in (("bank", "Harborlight Credit Union"), ("card", "Pelican Card")):
        assert main(["tax", "sources", "add", "--year", str(YEAR), "--kind", kind, "--institution", institution]) == 0
    assert main(["ingest", "manifest", "scan", "--dir", str(folder), "--year", str(YEAR)]) == 0
    capsys.readouterr()

    preview_args = ["ingest", "manifest", "sync-evidence", "--dir", str(folder), "--year", str(YEAR)]
    assert main(preview_args) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    # Any spelling of the source's institution matches, whatever its case.
    assert [(row["file"], row["institution"]) for row in data["results"]] == [("pelican_card_none_stmt_2025_01.pdf", "Pelican Card")]
    unmatched = {finding["file"]: finding for finding in data["unmatched"]}
    assert set(unmatched) == {statement.name, stray.name}
    register = unmatched[statement.name]["next"]
    assert register == ["finance_cli ingest normalizer register --name 'Harborlight Credit Union' --alias 'harborlight cu' --commit"]
    assert "no TY2025 tax source is for institution 'zephyr bank'" in unmatched[stray.name]["reason"]
    assert not any("no matching tax source" in warning for warning in data["warnings"])

    assert main([*preview_args, "--format", "cli"]) == 0
    out = capsys.readouterr().out
    assert "NOT MATCHED: 2 manifest entries have no tax source/account" in out
    assert f"- {statement.name} (harborlight cu none, 2025-01): " in out
    assert f"  Run: {register[0]}" in out
    assert f"- {stray.name} (zephyr bank none, 2025-01): " in out

    # The printed step registers the file's name as the source institution's alias; the next preview matches it.
    assert main(shlex.split(register[0])[1:]) == 0
    capsys.readouterr()
    assert main(preview_args) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    assert {row["file"]: row["institution"] for row in data["results"]} == {
        statement.name: "Harborlight Credit Union", "pelican_card_none_stmt_2025_01.pdf": "Pelican Card",
    }
    assert [finding["file"] for finding in data["unmatched"]] == [stray.name]


@pytest.mark.parametrize("reconciled_account", [None, "acct-citi", "acct-other"])
def test_sync_activity_preserves_reconciled_month_across_evidence_kinds(
    tmp_path: Path, db_path: Path, reconciled_account: str | None,
) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    (folder / "citi_1234_activity_2025_03.csv").write_text(
        "Date,Description,Amount\n2025-03-01,Purchase,5.00\n", encoding="utf-8",
    )
    manifest = scan_manifest(folder, year=YEAR)
    assert manifest["entries"][0]["kind"] == "activity"
    assert manifest["entries"][0]["verdict"] == "acquired"

    with connect(db_path) as conn:
        source = _add_linked_source(conn)
        if reconciled_account == "acct-other":
            conn.execute(
                "INSERT INTO accounts (id, institution_name, account_type, card_ending) VALUES (?, ?, ?, ?)",
                ("acct-other", "Citi", "credit_card", "5678"),
            )
            conn.commit()
            tax_sources.handle_sources_link(
                Namespace(source=source, account="acct-other", dry_run=False), conn,
            )
        tax_sources.mark_source_evidence(
            conn,
            source_id=source,
            account_id=reconciled_account,
            tax_year=YEAR,
            evidence_kind="statement_month",
            period="2025-03",
            state="reconciled",
            reconcile_method="balance_roll",
            detail={"opening_cents": 1000, "net_cents": -500, "closing_cents": 1500},
            commit=True,
            reason="Statement month already reconciled",
        )
        original = dict(conn.execute("SELECT * FROM tax_source_evidence").fetchone())
        source_row = conn.execute("SELECT * FROM tax_sources WHERE id = ?", (source,)).fetchone()
        unrelated_account = reconciled_account == "acct-other"
        before_state = "unknown" if unrelated_account else "reconciled"
        assert tax_sources.source_matrix(conn, source_row, YEAR)[0]["2025-03"] == before_state
        before = list(conn.iterdump())
        changes = conn.total_changes

        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        assert preview["dry_run"] is True
        assert preview["would_change"] == 2 * int(unrelated_account)
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before
        assert tax_sources.source_matrix(conn, source_row, YEAR)[0]["2025-03"] == before_state

        result = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True,
            reason="Sync activity without downgrading reconciled coverage",
            expect_plan=preview["plan_hash"],
        )
        assert result["dry_run"] is False
        assert result["would_change"] == 2 * int(unrelated_account)
        assert dict(conn.execute(
            "SELECT * FROM tax_source_evidence WHERE id = ?", (original["id"],),
        ).fetchone()) == original
        expected_state = "acquired" if unrelated_account else "reconciled"
        assert tax_sources.source_matrix(conn, source_row, YEAR)[0]["2025-03"] == expected_state
        activity_rows = conn.execute(
            "SELECT account_id, state FROM tax_source_evidence WHERE evidence_kind = 'activity_export'",
        ).fetchall()
        assert [tuple(row) for row in activity_rows] == (
            [("acct-citi", "acquired")] if unrelated_account else []
        )
        if not unrelated_account:
            assert conn.total_changes == changes
            assert list(conn.iterdump()) == before
            assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 0
            assert not (tmp_path / "uploads" / "artifacts").exists()


@pytest.mark.parametrize(
    ("include_receipt", "stale_verdict"),
    [(True, None), (False, "unavailable"), (False, "auth_blocked"), (False, "none_issued"), (True, "auth_blocked")],
)
def test_source_level_reconciled_evidence_is_not_shadowed(
    tmp_path: Path, db_path: Path, include_receipt: bool, stale_verdict: str | None,
) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    pdf = _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    manifest = scan_manifest(folder, year=YEAR)
    template = manifest["entries"][0]
    if not include_receipt:
        pdf.unlink()
        manifest["entries"] = []
    if stale_verdict is not None:
        manifest["entries"].append(
            _status_entry(template, "2025-01", stale_verdict, "Older acquisition verdict")
        )
        _save_manifest(folder, manifest)

    with connect(db_path) as conn:
        source = _add_linked_source(conn)
        tax_sources.mark_source_evidence(
            conn,
            source_id=source,
            tax_year=YEAR,
            period="2025-01",
            state="reconciled",
            reconcile_method="balance_roll",
            detail={"opening_cents": 1000, "net_cents": -500, "closing_cents": 1500},
            commit=True,
            reason="Source-level statement already reconciled",
        )
        original = dict(conn.execute("SELECT * FROM tax_source_evidence").fetchone())
        assert original["account_id"] is None
        before = list(conn.iterdump())
        changes = conn.total_changes
        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        assert preview["would_change"] == 0
        assert conn.total_changes == changes
        result = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True,
            reason="Do not downgrade verified source evidence", expect_plan=preview["plan_hash"],
        )
        assert result["would_change"] == 0
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before
        assert dict(conn.execute("SELECT * FROM tax_source_evidence").fetchone()) == original
        assert conn.execute("SELECT COUNT(*) FROM tax_source_evidence WHERE account_id IS NOT NULL").fetchone()[0] == 0
    if stale_verdict is not None:
        if include_receipt:
            assert any("2025-01" in warning and "acquired" in warning for warning in result["warnings"])
        saved = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        assert any(entry["verdict"] == stale_verdict for entry in saved["entries"])


def test_acquired_receipt_wins_stale_status_without_discarding_manifest_status(
    tmp_path: Path, db_path: Path,
) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    manifest = scan_manifest(folder, year=YEAR)
    manifest["entries"].append(
        _status_entry(manifest["entries"][0], "2025-01", "auth_blocked", "Earlier login failure")
    )
    manifest_path = _save_manifest(folder, manifest)
    before_manifest = manifest_path.read_bytes()
    with connect(db_path) as conn:
        source = _add_linked_source(conn)
        result = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True, reason="Use successfully acquired receipt",
        )
        rows = conn.execute("SELECT source_id, account_id, period, state FROM tax_source_evidence").fetchall()
        assert [tuple(row) for row in rows] == [(source, "acct-citi", "2025-01", "acquired")]
    assert any("2025-01" in warning and "acquired" in warning for warning in result["warnings"])
    assert manifest_path.read_bytes() == before_manifest


def test_repeated_manifest_sync_commit_is_a_noop(tmp_path: Path, db_path: Path) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    scan_manifest(folder, year=YEAR)
    with connect(db_path) as conn:
        _add_linked_source(conn)
        first = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True, reason="Initial acquisition sync",
        )
        assert first["would_change"] == 2
        assert conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0] == 1
        before = list(conn.iterdump())
        changes = conn.total_changes
        preview = sync_manifest_evidence(conn, dir_path=folder, year=YEAR)
        assert preview["would_change"] == 0
        repeated = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True,
            reason="Repeat unchanged manifest", expect_plan=preview["plan_hash"],
        )
        assert repeated["would_change"] == 0
        assert repeated["batch_id"] is None
        assert conn.total_changes == changes
        assert list(conn.iterdump()) == before


def test_unlinked_single_source_receives_source_level_evidence(tmp_path: Path, db_path: Path, monkeypatch, capsys) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    _pdf(folder, "citi_1234_stmt_2025_01.pdf")
    _pdf(folder, "citi_1234_stmt_2026_01.pdf", "Next year January")
    scan_manifest(folder, year=YEAR)
    with connect(db_path) as conn:
        source = _add_linked_source(conn)
        conn.execute("DELETE FROM tax_source_accounts WHERE source_id = ?", (source,))
        conn.commit()
        result = sync_manifest_evidence(
            conn, dir_path=folder, year=YEAR, commit=True, reason="Record receipt for unlinked source",
        )
        assert result["would_change"] == 2
        row = conn.execute("SELECT * FROM tax_source_evidence").fetchone()
        assert row["source_id"] == source
        assert row["account_id"] is None
        assert row["period"] == "2025-01"
        assert row["state"] == "acquired"
        assert conn.execute("SELECT COUNT(*) FROM tax_source_accounts").fetchone()[0] == 0
        # Every manifest entry is accounted for: the next year's file is listed, not silently dropped.
        assert result["outside_year"] == [
            {"file": "citi_1234_stmt_2026_01.pdf", "institution_key": "Citi", "period": "2026-01", "verdict": "acquired"}
        ]

        # Linking the account later does not turn the recorded file into new account-scoped evidence.
        tax_sources.handle_sources_link(Namespace(source=source, account="acct-citi", dry_run=False), conn)
    assert main(["ingest", "manifest", "sync-evidence", "--dir", str(folder), "--year", str(YEAR), "--format", "cli"]) == 0
    lines = capsys.readouterr().out.splitlines()
    start = lines.index("- citi_1234_stmt_2025_01.pdf -> Citi 2025-01: acquired (already recorded)")
    assert lines[start - 1].endswith(": 0 new, 1 already recorded")
    assert lines[start + 1:start + 3] == [
        f"OUTSIDE TY{YEAR}: 1 manifest entry is for another tax year; nothing is recorded for it in TY{YEAR}",
        "- citi_1234_stmt_2026_01.pdf (Citi, 2026-01)",
    ]


def test_multi_year_manifest_validates_all_files_and_scopes_only_coverage(tmp_path: Path, monkeypatch) -> None:
    folder = tmp_path / "acquisition"
    folder.mkdir()
    _pdf(folder, "citi_1234_stmt_2024_01.pdf", "Previous year January")
    _pdf(folder, "citi_1234_stmt_2025_01.pdf", "Selected year January")
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    manifest = scan_manifest(folder, year=YEAR)
    assert {entry["period"] for entry in manifest["entries"]} == {"2024-01", "2025-01"}
    selected = verify_manifest(folder, year=YEAR)
    assert selected["ok"] is True
    assert selected["missing_periods"] == {"Citi:1234": MONTHS[1:]}
    previous = verify_manifest(folder, year=2024)
    assert previous["ok"] is True
    assert previous["missing_periods"] == {"Citi:1234": [f"2024-{month:02d}" for month in range(2, 13)]}

    # A listed file of another year that turns into a sign-in page still fails the selected year's verify.
    older = folder / "citi_1234_stmt_2024_01.pdf"
    older.write_bytes(b"<!doctype html><html>Sign in</html>" + b" " * 6000)
    invalid_previous_year = verify_manifest(folder, year=YEAR)
    assert invalid_previous_year["ok"] is False
    assert older.name in invalid_previous_year["magic_errors"]
    assert any(error.startswith(f"{older.name}: not a PDF") for error in invalid_previous_year["errors"])
    assert invalid_previous_year["missing_periods"] == {"Citi:1234": MONTHS[1:]}
    rescanned = scan_manifest(folder, year=YEAR)
    assert [entry["period"] for entry in rescanned["entries"]] == ["2025-01"]
    assert [finding["file"] for finding in rescanned["not_included"]] == [older.name]
    assert verify_manifest(folder, year=YEAR)["ok"] is True


def test_zero_density_section_heuristic_falls_back_to_whole_statement(
    tmp_path: Path, db_path: Path, monkeypatch,
) -> None:
    from finance_cli.commands.ingest import _process_statement_file
    from finance_cli.extractors import ExtractorMeta, ExtractorOutput
    from finance_cli.importers.pdf import ExtractResult
    from finance_cli.statement_sections import detect_sections

    pdf = _pdf(tmp_path, "citi_1234_stmt_2025_01.pdf")
    pages = ["Checking Account ending 1234\nJan 05 PAYROLL DEPOSIT 100.00 CR"]
    calls = []

    class WholeFileExtractor:
        def extract(self, path, options):
            calls.append(Path(path))
            return ExtractorOutput(
                result=ExtractResult(
                    transactions=[{
                        "date": "2025-01-05", "description": "PAYROLL DEPOSIT", "amount_cents": 10000,
                    }],
                    extracted_total_cents=10000,
                    reconciled=False,
                    warnings=[],
                ),
                meta=ExtractorMeta(
                    backend="bsc",
                    bank_parser_label="bsc:zero-density-regression",
                    provider="local",
                    model_version="test-extractor",
                    reconcile_status="no_totals",
                    content_text=pages[0],
                ),
            )

    monkeypatch.setattr("finance_cli.commands.ingest.extract_pdf_pages_text", lambda path: pages)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *args, **kwargs: WholeFileExtractor())
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type, card_ending) VALUES ('acct', 'Citi', 'checking', '1234')"
        )
        conn.commit()
        detected = detect_sections(pages, conn=conn)
        assert detected
        assert all(section.ledger_rows_estimate == 0 for section in detected)
        report = _process_statement_file(
            conn,
            file_path=pdf,
            backend="bsc",
            extractor_config={},
            commit=False,
            replace_existing_hash=False,
            allow_partial=False,
            require_reconciled=False,
            institution_hint="Citi",
            card_ending_hint="1234",
            account_id="acct",
            reconcile_policy="off",
        )
        assert calls == [pdf]
        assert report["data"]["transaction_count"] == 1
        assert report["data"]["saved"] is False
        assert report["data"]["would_insert"] == 1
        assert report["data"]["rows_previewed"] == 1
        assert "inserted" not in report["data"]
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0


def test_unmatched_tax_form_names_the_issuer_source_that_sends_it(tmp_path: Path, db_path: Path, capsys, monkeypatch) -> None:
    import shlex

    folder = tmp_path / "acquisition"
    folder.mkdir()
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    form = _pdf(folder, "brightwater_events_llc_none_tax_2025.pdf", "Brightwater")
    assert main(["ingest", "manifest", "scan", "--dir", str(folder), "--year", str(YEAR)]) == 0
    preview_args = ["ingest", "manifest", "sync-evidence", "--dir", str(folder), "--year", str(YEAR)]
    capsys.readouterr()

    assert main([*preview_args, "--format", "cli"]) == 0
    out = capsys.readouterr().out
    placeholder = (f"finance_cli tax sources add --year {YEAR} --kind '<kind>' --institution 'brightwater events llc' "
                   """--expect '{"statements": "none", "forms": ["<FORM_TYPE>"]}' --role '<business|personal|mixed>' """
                   "--reason '<why>'")
    assert f"  Run: {placeholder}" in out
    assert "<FORM_TYPE> is the form printed on the document (1099-NEC, 1099-K, 1099-INT, ...)" in out

    # Once the file is imported as a tax form, its type fills the source's expected form.
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO tax_documents (id, tax_year, doc_type, issuer_key, status, file_sha256) "
            "VALUES ('doc-nec', ?, '1099-NEC', 'brightwater-events-llc', 'verified', ?)",
            (YEAR, hashlib.sha256(form.read_bytes()).hexdigest()),
        )
        conn.commit()
    assert main(preview_args) == 0
    finding = json.loads(capsys.readouterr().out)["data"]["unmatched"][0]
    add = finding["next"][1]
    # A client that issues a 1099-NEC is a business source.
    assert add.endswith("""--expect '{"statements": "none", "forms": ["1099-NEC"]}' --role business --reason '<why>'""")
    assert "<FORM_TYPE>" not in finding["reason"] and "sends 1099-NEC and no statements" in finding["reason"]

    # The printed command runs as printed (with the kind chosen) and the next preview records the form.
    assert main(shlex.split(add.replace("'<kind>'", "other").replace("'<why>'", "client"))[1:]) == 0
    capsys.readouterr()
    assert main(preview_args) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    assert data["unmatched"] == []
    assert [(row["file"], row["state"]) for row in data["results"]] == [(form.name, "acquired")]
