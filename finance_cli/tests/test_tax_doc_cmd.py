from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from pathlib import Path

import pytest
from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from finance_cli import agent_artifacts, db, taxdocs
from finance_cli.commands import tax_doc_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.ledger_guard import undo_batch

YEAR = 2025
ISSUER = "test-broker"
ORDINARY = "Ordinary dividends 100.00"
QUALIFIED = "Qualified dividends 40.00"
TRADE = "Sale of TEST proceeds 80.00 basis 60.00 gain 20.00"
VISUAL_HASH = hashlib.sha256(b"reviewed synthetic crop").hexdigest()
TABLES = (
    "tax_documents", "tax_document_boxes", "tax_document_lines",
    "agent_artifacts", "ledger_batches", "ledger_batch_rows",
)


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _write_pdf(path: Path, pages: list[str] | None = None, *, padded: bool = True) -> Path:
    """Use actual text-layer PDFs, including a page-specific citation boundary."""
    with PdfWriter() as writer:
        font = DictionaryObject({
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        })
        for text in pages if pages is not None else [f"{ORDINARY}\n{QUALIFIED}", TRADE]:
            page = writer.add_blank_page(width=612, height=792)
            page[NameObject("/Resources")] = DictionaryObject({
                NameObject("/Font"): DictionaryObject({NameObject("/F1"): font}),
            })
            lines = [
                line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
                for line in text.splitlines()
            ]
            stream = DecodedStreamObject()
            stream.set_data((
                "BT /F1 10 Tf 50 750 Td "
                + " 0 -14 Td ".join(f"({line}) Tj" for line in lines)
                + " ET"
            ).encode("ascii"))
            page[NameObject("/Contents")] = writer._add_object(stream)
        if padded:
            writer.add_metadata({"/Subject": "Synthetic test document " + "x" * 6000})
        writer.write(path)
    assert path.read_bytes().startswith(b"%PDF-")
    assert (path.stat().st_size >= 5120) is padded
    return path


def _payload(**overrides) -> dict:
    payload = {
        "doc_type": "1099-DIV", "issuer_key": ISSUER, "tax_year": YEAR,
        "corrected": False, "recipient_account_last4": "1234",
        "boxes": [
            {"code": "1a", "label": "Ordinary dividends", "value_cents": 10000,
             "page": 1, "text": ORDINARY},
            {"code": "1b", "label": "Qualified dividends", "value_cents": 4000,
             "page": 1, "text": QUALIFIED},
        ],
        "lines": [],
    }
    payload.update(overrides)
    return payload


def _line(**overrides) -> dict:
    line = {
        "line_no": 1, "category": "A", "description": "TEST",
        "date_acquired": "2025-01-02", "date_sold": "2025-06-02",
        "proceeds_cents": 8000, "basis_cents": 6000, "adj_cents": 0,
        "gain_loss_cents": 2000, "term": "short", "page": 2, "text": TRADE,
    }
    line.update(overrides)
    return line


def _import(conn, pdf: Path, payload: dict | None = None, **overrides) -> dict:
    kwargs = {
        "file": pdf, "year": YEAR, "issuer_key": ISSUER,
        "payload": _payload() if payload is None else payload,
        "commit": True, "reason": "import synthetic tax form",
    }
    kwargs.update(overrides)
    return taxdocs.import_document(conn, **kwargs)


def _checks(document: dict, code: str) -> list[dict]:
    checks = [check for check in document["checks"] if check["code"] == code]
    assert checks, (code, document["checks"])
    return checks


def _rows(conn) -> dict:
    return {
        table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")]
        for table in TABLES
    }


def _files(root: Path) -> dict:
    database_files = {"finance.db", "finance.db-wal", "finance.db-shm", "finance.db-journal"}
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*") if path.is_file() and path.name not in database_files
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    format_parent = argparse.ArgumentParser(add_help=False)
    format_parent.add_argument("--format", choices=("json", "cli"), default="json")
    tax_doc_cmd.register(parser.add_subparsers(dest="tax_command", required=True), format_parent)
    return parser


def _run_command(conn, argv: list[str]) -> dict:
    args = _parser().parse_args(["doc", *argv])
    return args.func(args, conn)


def _assert_preview(data: dict) -> None:
    assert {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"} <= data.keys()
    assert data["dry_run"] is True
    assert data["would_change"] > 0
    assert isinstance(data["plan_hash"], str) and data["plan_hash"].startswith("sha256:")
    assert len(data["plan_hash"].removeprefix("sha256:")) == 64
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert "--commit" in data["next"] and "--reason" in data["next"]


def test_import_idempotent_by_sha(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "original.pdf")
    renamed = tmp_path / "renamed.pdf"
    renamed.write_bytes(pdf.read_bytes())
    digest = hashlib.sha256(pdf.read_bytes()).hexdigest()
    with connect(db_path) as conn:
        first = _import(conn, pdf)
        assert first["dry_run"] is False
        assert first["idempotent"] is False
        assert first["sha256"] == digest
        assert first["batch_id"] and first["backup_path"]
        assert first["document"]["status"] == "verified"
        before_rows, before_files = _rows(conn), _files(tmp_path)
        second = _import(conn, renamed)
        assert second["idempotent"] is True
        assert second["would_change"] == 0
        assert second["batch_id"] is None
        assert second["sha256"] == digest
        assert second["document"]["id"] == first["document"]["id"]
        assert second["file_relpath"] == first["file_relpath"]
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files
        assert len(taxdocs.list_documents(conn, year=YEAR)) == 1
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 1
    stored = tmp_path / first["file_relpath"]
    assert stored.parent == tmp_path / "taxdocs" / str(YEAR) / ISSUER
    assert stored.read_bytes() == pdf.read_bytes()


def test_corrected_creates_new_version(db_path: Path, tmp_path: Path) -> None:
    original_pdf = _write_pdf(tmp_path / "original.pdf")
    corrected_text = "Ordinary dividends 120.00"
    corrected_pdf = _write_pdf(tmp_path / "corrected.pdf", [f"{corrected_text}\n{QUALIFIED}", TRADE])
    corrected_payload = _payload(corrected=True)
    corrected_payload["boxes"][0].update(value_cents=12000, text=corrected_text)
    with connect(db_path) as conn:
        original = _import(conn, original_pdf)["document"]
        original_bytes = (tmp_path / original["file_relpath"]).read_bytes()
        corrected = _import(conn, corrected_pdf, corrected_payload)["document"]
        prior = taxdocs.get_document(conn, original["id"])
        assert corrected["id"] != original["id"]
        assert corrected["version"] == original["version"] + 1 == 2
        assert corrected["corrected"] == 1
        assert corrected["supersedes_id"] == original["id"]
        assert prior["status"] == "superseded"
        assert {k: v for k, v in prior.items() if k not in {"status", "updated_at"}} == {
            k: v for k, v in original.items() if k not in {"status", "updated_at"}
        }
        assert prior["boxes"][0]["value_cents"] == 10000
        assert corrected["boxes"][0]["value_cents"] == 12000
        assert (tmp_path / original["file_relpath"]).read_bytes() == original_bytes
        assert (tmp_path / corrected["file_relpath"]).read_bytes() == corrected_pdf.read_bytes()
        assert len(taxdocs.list_documents(conn, year=YEAR)) == 2
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 2


def test_import_after_attested_none_has_no_superseded_plan_or_audit_row(
    db_path: Path, tmp_path: Path, monkeypatch,
) -> None:
    text = "Gross payment amount 500.00"
    pdf = _write_pdf(tmp_path / "after-attestation.pdf", [text, TRADE])
    payload = _payload(
        doc_type="1099-K", recipient_account_last4=None,
        boxes=[{"code": "1a", "value_cents": 50000, "page": 1, "text": text}],
        lines=[_line()],
    )
    plans = []
    preview_plan = taxdocs.preview_plan

    def capture_plan(plan, **kwargs):
        plans.append(plan)
        return preview_plan(plan, **kwargs)

    with connect(db_path) as conn:
        attestation = _run_command(conn, [
            "attest-none", "--year", str(YEAR), "--issuer-key", ISSUER,
            "--type", "1099-K", "--commit", "--reason", "Dashboard reported no form",
        ])["data"]["document"]
        historical = taxdocs.get_document(conn, attestation["id"])
        before = _rows(conn)
        monkeypatch.setattr(taxdocs, "preview_plan", capture_plan)
        preview = _import(conn, pdf, payload, commit=False)
        expected_changes = 1 + len(payload["boxes"]) + len(payload["lines"])
        assert preview["would_change"] == expected_changes
        assert preview["document"]["supersedes_id"] == attestation["id"]
        assert preview["document"]["version"] == 2
        assert len(plans) == 1
        assert len(plans[0].rows) == expected_changes
        assert all(row["old"] is None for row in plans[0].rows)
        assert all(row["row_pk"] != attestation["id"] for row in plans[0].rows)
        assert all(row["new"].get("status") != "superseded" for row in plans[0].rows)
        assert _rows(conn) == before

        committed = _import(conn, pdf, payload)
        batch_rows = conn.execute(
            "SELECT * FROM ledger_batch_rows WHERE batch_id = ? ORDER BY seq",
            (committed["batch_id"],),
        ).fetchall()
        # Commit additionally audits the newly registered artifact, not the attestation.
        assert committed["would_change"] == len(batch_rows) == expected_changes + 1
        assert [row["table_name"] for row in batch_rows].count("agent_artifacts") == 1
        assert all(row["old_json"] is None for row in batch_rows)
        assert all(row["row_pk"] != attestation["id"] for row in batch_rows)
        assert all(json.loads(row["new_json"]).get("status") != "superseded" for row in batch_rows)
        assert committed["document"]["supersedes_id"] == attestation["id"]
        assert committed["document"]["version"] == 2
        assert taxdocs.get_document(conn, attestation["id"]) == historical
        assert historical["status"] == "attested_none"


@pytest.mark.parametrize("wrong_page", [False, True], ids=["absent-text", "text-on-other-page"])
def test_cite_must_appear_on_page(db_path: Path, tmp_path: Path, wrong_page: bool) -> None:
    pdf = _write_pdf(tmp_path / "citations.pdf")
    payload = _payload(lines=[_line()])
    payload["boxes"][0]["text"] = TRADE if wrong_page else "Unprinted ordinary dividend amount"
    with connect(db_path) as conn:
        result = _import(conn, pdf, payload)
        document = taxdocs.get_document(conn, result["document"]["id"])
        boxes = {box["box_code"]: box for box in document["boxes"]}
        assert document["status"] == "needs_review"
        assert boxes["1a"]["page"] == 1
        assert boxes["1a"]["verified_by"] == "unverified"
        assert boxes["1b"]["verified_by"] == "text_layer"
        assert document["lines"][0]["page"] == 2
        assert document["lines"][0]["proceeds_cents"] == 8000
        assert document["lines"][0]["basis_cents"] == 6000
        assert document["lines"][0]["gain_loss_cents"] == 2000
        assert _checks(document, "line_citation")[0] == {
            "code": "line_citation", "line_no": 1, "page": 2,
            "cite_text": TRADE, "verified_by": "text_layer", "passed": True,
        }
        assert any(not check["passed"] for check in _checks(document, "box_citation"))
        verified = taxdocs.verify_document(conn, document_id=document["id"], commit=True, reason="recheck cites")
        assert verified["document"]["status"] == "needs_review"
        assert taxdocs.get_document(conn, document["id"])["lines"][0]["page"] == 2


def test_mismatched_line_cite_holds_needs_review(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "line-citation.pdf")
    with connect(db_path) as conn:
        document = _import(conn, pdf, _payload(lines=[_line(page=1)]))["document"]
        assert document["status"] == "needs_review"
        check = _checks(document, "line_citation")[0]
        assert check["passed"] is False and check["verified_by"] == "unverified"
        assert taxdocs.get_document(conn, document["id"])["lines"][0]["page"] == 1
        result = taxdocs.verify_document(conn, document_id=document["id"], commit=True, reason="recheck line cite")
        assert result["document"]["status"] == "needs_review"
        assert _checks(result["document"], "line_citation")[0]["passed"] is False


@pytest.mark.parametrize("pii", ["123-45-6789", "12-3456789", "123456789"])
@pytest.mark.parametrize("location", ["box", "line"])
def test_pii_guard(db_path: Path, tmp_path: Path, pii: str, location: str) -> None:
    pdf = _write_pdf(tmp_path / "pii.pdf")
    payload = _payload(lines=[_line()])
    if location == "box":
        payload["boxes"][0]["text"] = f"Recipient TIN {pii}"
    else:
        payload["lines"][0]["text"] = f"Recipient TIN {pii}"
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        with pytest.raises(ValueError, match="TIN|SSN|EIN"):
            _import(conn, pdf, payload)
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


@pytest.mark.parametrize("qualified,expected", [(4000, "verified"), (10000, "verified"), (10001, "needs_review")])
def test_crossfoot_dividends(db_path: Path, tmp_path: Path, qualified: int, expected: str) -> None:
    qualified_text = f"Qualified dividends {qualified / 100:.2f}"
    pdf = _write_pdf(tmp_path / "dividends.pdf", [f"{ORDINARY}\n{qualified_text}", TRADE])
    payload = _payload()
    payload["boxes"][1].update(value_cents=qualified, text=qualified_text)
    with connect(db_path) as conn:
        document = _import(conn, pdf, payload)["document"]
        assert all(box["verified_by"] == "text_layer" for box in document["boxes"])
        assert document["status"] == expected
        check = _checks(document, "qualified_dividends")[0]
        assert check["passed"] is (qualified <= 10000)
        assert check["ordinary_cents"] == 10000 and check["qualified_cents"] == qualified
        result = taxdocs.verify_document(
            conn, document_id=document["id"], visual_ok_hash=VISUAL_HASH,
            commit=True, reason="visual review cannot change dividend arithmetic",
        )
        assert result["document"]["status"] == expected
        assert _checks(result["document"], "qualified_dividends")[0]["passed"] is (qualified <= 10000)


@pytest.mark.parametrize("encoding", ["code", "explicit"])
@pytest.mark.parametrize("gain", [2000, 2001], ids=["ties", "gain-mismatch"])
def test_category_printed_totals_crossfoot(db_path: Path, tmp_path: Path, encoding: str, gain: int) -> None:
    pdf = _write_pdf(tmp_path / "category.pdf")
    boxes = []
    for field, value in (("proceeds", 8000), ("basis", 6000), ("gain", gain)):
        box = {"code": f"category:A:{field}" if encoding == "code" else f"total-{field}",
               "value_cents": value, "page": 2, "text": TRADE}
        if encoding == "explicit":
            box.update(category="A", field=field)
        boxes.append(box)
    with connect(db_path) as conn:
        document = _import(conn, pdf, _payload(doc_type="1099-B", boxes=boxes, lines=[_line()]))["document"]
        checks = _checks(document, "category_totals")
        assert {check["field"] for check in checks} == {"proceeds_cents", "basis_cents", "gain_loss_cents"}
        assert len(checks) == 3
        assert all(check["passed"] for check in checks) is (gain == 2000)
        assert document["status"] == ("verified" if gain == 2000 else "needs_review")
        result = taxdocs.verify_document(conn, document_id=document["id"], commit=True, reason="recheck category totals")
        assert result["document"]["status"] == document["status"]
        assert _checks(result["document"], "category_totals") == checks


@pytest.mark.parametrize("composite_count", [38, 37])
def test_worksheet_composite_row_count(db_path: Path, tmp_path: Path, composite_count: int) -> None:
    text = f"Worksheet rows 38 Composite rows {composite_count}"
    pdf = _write_pdf(tmp_path / "row-count.pdf", [text])
    payload = _payload(doc_type="composite", boxes=[
        {"code": "worksheet_row_count", "value_text": "38", "page": 1, "text": text},
        {"code": "composite_row_count", "value_text": str(composite_count), "page": 1, "text": text},
    ])
    with connect(db_path) as conn:
        document = _import(conn, pdf, payload)["document"]
        check = _checks(document, "count_mismatch")[0]
        assert check["worksheet_rows"] == 38 and check["composite_rows"] == composite_count
        assert check["passed"] is (composite_count == 38)
        assert document["status"] == ("verified" if composite_count == 38 else "needs_review")








def test_file_sha256_resolves_to_agent_artifacts(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "indexed.pdf")
    with connect(db_path) as conn:
        document = _import(conn, pdf)["document"]
        artifact = agent_artifacts.resolve_artifact(conn, document["file_sha256"])
        assert artifact["verified"] is True
        assert artifact["sha256"] == hashlib.sha256(pdf.read_bytes()).hexdigest()
        assert artifact["rel_path"] == document["file_relpath"]
        assert artifact["size_bytes"] == pdf.stat().st_size
        assert artifact["magic"] == "application/pdf"
        assert agent_artifacts.read_artifact_bytes(conn, artifact) == pdf.read_bytes()
        verified = taxdocs.verify_document(conn, document_id=document["id"])
        assert _checks(verified["document"], "artifact_resolves")[0]["passed"] is True


@pytest.mark.parametrize("damage", ["missing-index", "missing-file", "corrupt-file"])
def test_verification_catches_missing_or_corrupt_artifact(db_path: Path, tmp_path: Path, damage: str) -> None:
    pdf = _write_pdf(tmp_path / "damaged.pdf")
    with connect(db_path) as conn:
        document = _import(conn, pdf)["document"]
        stored = tmp_path / document["file_relpath"]
        if damage == "missing-index":
            # Simulate a legacy/corrupted database, not a supported delete path.
            conn.execute("DROP TRIGGER agent_artifacts_restrict_referenced_delete")
            conn.execute("DELETE FROM agent_artifacts WHERE sha256 = ?", (document["file_sha256"],))
            conn.commit()
        elif damage == "missing-file":
            stored.unlink()
        else:
            content = stored.read_bytes()
            stored.write_bytes(content.replace(b"Ordinary", b"Altered!", 1))
            assert stored.stat().st_size == len(content)
        result = taxdocs.verify_document(
            conn, document_id=document["id"], visual_ok_hash=VISUAL_HASH,
            commit=True, reason="detect unavailable or changed document bytes",
        )
        check = _checks(result["document"], "artifact_resolves")[0]
        assert check["passed"] is False and check["detail"]
        assert result["document"]["status"] == "needs_review"
        assert taxdocs.get_document(conn, document["id"])["status"] == "needs_review"


@pytest.mark.parametrize("kind", ["bad-magic", "too-small"])
def test_rejects_invalid_pdf_before_writing(db_path: Path, tmp_path: Path, kind: str) -> None:
    pdf = tmp_path / "invalid.pdf"
    if kind == "bad-magic":
        pdf.write_bytes(b"<!DOCTYPE html>" + b"x" * 6000)
        message = "%PDF-"
    else:
        _write_pdf(pdf, [ORDINARY], padded=False)
        message = "5120|5 KB"
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        with pytest.raises(ValueError, match=message):
            _import(conn, pdf)
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


def test_visual_hash_commits_visual_citations(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "visual.pdf")
    payload = _payload(lines=[_line(text="Visually read trade on image")])
    payload["boxes"][0]["text"] = "Visually read ordinary dividend on image"
    with connect(db_path) as conn:
        document = _import(conn, pdf, payload)["document"]
        assert document["status"] == "needs_review"
        before = _rows(conn)
        preview = taxdocs.verify_document(conn, document_id=document["id"], visual_ok_hash=VISUAL_HASH)
        _assert_preview(preview)
        assert preview["document"]["status"] == "verified"
        assert _rows(conn) == before
        result = taxdocs.verify_document(
            conn, document_id=document["id"], visual_ok_hash=VISUAL_HASH,
            commit=True, reason="reviewed synthetic rendered crop",
        )
        assert result["dry_run"] is False and result["batch_id"]
        persisted = taxdocs.get_document(conn, document["id"])
        assert persisted["status"] == "verified"
        assert {box["box_code"]: box["verified_by"] for box in persisted["boxes"]} == {
            "1a": "visual", "1b": "text_layer",
        }
        visual_checks = [c for c in persisted["checks"] if c.get("verified_by") == "visual"]
        assert {c["code"] for c in visual_checks} == {"box_citation", "line_citation"}
        assert all(c["visual_ok_hash"] == VISUAL_HASH and c["passed"] for c in visual_checks)
        rechecked = taxdocs.verify_document(conn, document_id=document["id"], commit=True, reason="retain visual review")
        assert rechecked["document"]["status"] == "verified"


def test_visual_hash_cannot_override_missing_page(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "missing-page.pdf")
    with connect(db_path) as conn:
        document = _import(conn, pdf)["document"]
        conn.execute(
            "UPDATE tax_document_boxes SET page = 99 WHERE document_id = ? AND box_code = '1a'",
            (document["id"],),
        )
        conn.commit()
        result = taxdocs.verify_document(
            conn, document_id=document["id"], visual_ok_hash=VISUAL_HASH,
            commit=True, reason="crop hash cannot manufacture a cited page",
        )
        assert result["document"]["status"] == "needs_review"
        missing = next(c for c in _checks(result["document"], "box_citation") if c["box_code"] == "1a")
        assert missing["passed"] is False and missing["verified_by"] == "unverified"
        persisted = taxdocs.get_document(conn, document["id"])
        assert persisted["status"] == "needs_review"
        assert next(b for b in persisted["boxes"] if b["box_code"] == "1a")["verified_by"] == "unverified"


def test_writing_subcommands_preview_by_default(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "preview.pdf")
    payload = _payload()
    payload["boxes"][0]["text"] = "Image-only dividend citation"
    payload_file = tmp_path / "extracted.json"
    payload_file.write_text(json.dumps(payload), encoding="utf-8")
    import_args = ["import", "--file", str(pdf), "--year", str(YEAR),
                   "--issuer-key", ISSUER, "--payload", str(payload_file)]
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        preview = _run_command(conn, import_args)["data"]
        _assert_preview(preview)
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files
        committed = _run_command(conn, [*import_args, "--commit", "--reason", "import synthetic preview form"])["data"]
        assert committed["dry_run"] is False and committed["batch_id"]
        document_id = committed["document"]["id"]
        assert taxdocs.get_document(conn, document_id)["status"] == "needs_review"
        before_rows, before_files = _rows(conn), _files(tmp_path)
        verify_args = ["verify", "--id", document_id, "--visual-ok-hash", VISUAL_HASH]
        preview = _run_command(conn, verify_args)["data"]
        _assert_preview(preview)
        assert preview["document"]["status"] == "verified"
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files
        committed = _run_command(conn, [*verify_args, "--commit", "--reason", "reviewed synthetic visual crop"])["data"]
        assert committed["dry_run"] is False and committed["batch_id"]
        assert taxdocs.get_document(conn, document_id)["status"] == "verified"
    with pytest.raises(SystemExit):
        _parser().parse_args(["doc", *import_args, "--dry-run"])


@pytest.mark.parametrize("operation", ["import", "verify"])
def test_committing_requires_reason(db_path: Path, tmp_path: Path, operation: str) -> None:
    pdf = _write_pdf(tmp_path / "reason.pdf")
    with connect(db_path) as conn:
        if operation == "verify":
            document_id = _import(conn, pdf)["document"]["id"]
        before_rows, before_files = _rows(conn), _files(tmp_path)
        with pytest.raises(ValueError, match="reason"):
            if operation == "import":
                _import(conn, pdf, reason=None)
            else:
                taxdocs.verify_document(conn, document_id=document_id, commit=True)
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


def test_list_and_show_are_read_only(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "show.pdf")
    with connect(db_path) as conn:
        document = _import(conn, pdf, _payload(lines=[_line()]))["document"]
        before_rows, before_files = _rows(conn), _files(tmp_path)
        listed = _run_command(conn, ["list", "--year", str(YEAR)])["data"]["documents"]
        assert [row["id"] for row in listed] == [document["id"]]
        assert taxdocs.list_documents(conn, year=YEAR - 1) == []
        assert [row["id"] for row in taxdocs.list_documents(conn)] == [document["id"]]
        shown = _run_command(conn, ["show", "--id", document["id"]])["data"]
        assert shown["boxes"] == document["boxes"]
        assert shown["lines"] == document["lines"]
        assert shown["checks"] == json.loads(shown["checks_json"])
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


@pytest.mark.parametrize("location", ["box", "line"])
@pytest.mark.parametrize("problem", ["missing-page", "nonexistent-page", "missing-text"])
def test_extraction_requires_existing_page_and_text(
    db_path: Path, tmp_path: Path, location: str, problem: str,
) -> None:
    pdf = _write_pdf(tmp_path / "required-citation.pdf")
    payload = _payload(lines=[_line()])
    item = payload["boxes"][0] if location == "box" else payload["lines"][0]
    if problem == "missing-page":
        item.pop("page")
    elif problem == "nonexistent-page":
        item["page"] = 99
    else:
        item.pop("text")
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        with pytest.raises(ValueError, match="page|cite_text|text"):
            _import(conn, pdf, payload)
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


@pytest.mark.parametrize(
    "operation,missing",
    [("import", ["--file", "--year", "--issuer-key"]), ("verify", ["--id"])],
)
def test_bare_writing_commands_preview_without_side_effects(
    db_path: Path, tmp_path: Path, operation: str, missing: list[str],
) -> None:
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        data = _run_command(conn, [operation])["data"]
        assert data["dry_run"] is True
        assert data["would_change"] == 0
        assert data["batch_id"] is None and data["backup_path"] is None
        assert isinstance(data["plan_hash"], str) and data["plan_hash"].startswith("sha256:")
        assert len(data["plan_hash"].removeprefix("sha256:")) == 64
        assert data["missing_required"] == missing
        assert data["side_effects"] == []
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


@pytest.mark.parametrize("field", ["recipient_account_last4", "payer_tin_last4", "value_text"])
def test_numeric_text_values_can_be_undone(db_path: Path, tmp_path: Path, field: str) -> None:
    pdf = _write_pdf(tmp_path / "numeric.pdf")
    payload = _payload()
    if field == "value_text":
        payload["boxes"][0][field] = 38
    else:
        payload[field] = 1234
    with connect(db_path) as conn:
        preview = _import(conn, pdf, payload, commit=False)
        planned = preview["document"]["boxes"][0] if field == "value_text" else preview["document"]
        assert planned[field] == ("38" if field == "value_text" else "1234")
        result = _import(conn, pdf, payload)
        undo_batch(conn, result["batch_id"], commit=True, reason="undo numeric extraction")
        assert taxdocs.list_documents(conn) == []
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 0


def test_numeric_last4_matches_previous_version(db_path: Path, tmp_path: Path) -> None:
    original_pdf = _write_pdf(tmp_path / "original-numeric.pdf")
    corrected_pdf = _write_pdf(tmp_path / "corrected-numeric.pdf", [ORDINARY + "\nCorrected form"])
    with connect(db_path) as conn:
        original = _import(conn, original_pdf, _payload(recipient_account_last4=1234))["document"]
        payload = _payload(recipient_account_last4=1234, corrected=True, boxes=[_payload()["boxes"][0]])
        preview = _import(conn, corrected_pdf, payload, commit=False)["document"]
        assert preview["version"] == 2 and preview["supersedes_id"] == original["id"]
        corrected = _import(conn, corrected_pdf, payload)["document"]
        assert corrected["version"] == 2 and corrected["supersedes_id"] == original["id"]


@pytest.mark.parametrize("commit", [False, True], ids=["preview", "commit"])
@pytest.mark.parametrize(
    "defect,error_code",
    [
        ("doc-type", "invalid_doc_type"),
        ("extraction-method", "invalid_extraction_method"),
        ("duplicate-box", "duplicate_box"),
        ("duplicate-line", "duplicate_line_no"),
        ("list-value", "invalid_value_text"),
        ("dict-value", "invalid_value_text"),
        ("account", "account_not_found"),
    ],
)
def test_import_rejects_invalid_plan_without_writing(
    db_path: Path, tmp_path: Path, defect: str, error_code: str, commit: bool,
) -> None:
    pdf = _write_pdf(tmp_path / "invalid-plan.pdf")
    payload, extra = _payload(), []
    if defect == "doc-type":
        payload["doc_type"] = "1099-XYZ"
        extra = ["--type", "1099-XYZ"]
    elif defect == "extraction-method":
        payload["extraction_method"] = "ocr"
    elif defect == "duplicate-box":
        payload["boxes"].append(dict(payload["boxes"][0]))
    elif defect == "duplicate-line":
        payload["lines"] = [_line(), _line()]
    elif defect in ("list-value", "dict-value"):
        payload["boxes"][0]["value_text"] = [] if defect == "list-value" else {}
    else:
        extra = ["--account-id", "missing-account"]
    payload_file = tmp_path / "invalid-plan.json"
    payload_file.write_text(json.dumps(payload))
    argv = ["import", "--file", str(pdf), "--year", str(YEAR), "--issuer-key", ISSUER,
            "--payload", str(payload_file), *extra]
    if commit:
        argv += ["--commit", "--reason", "reject invalid plan"]
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        with pytest.raises(ValidationError) as exc:
            _run_command(conn, argv)
        assert exc.value.error_code == error_code
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


@pytest.mark.parametrize("stage", ["insert", "ledger", "commit"])
@pytest.mark.parametrize("preexisting", [False, True])
def test_failed_import_removes_only_new_pdf(
    db_path: Path, tmp_path: Path, monkeypatch, stage: str, preexisting: bool,
) -> None:
    pdf = _write_pdf(tmp_path / "failed-import.pdf")
    content = pdf.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    relpath = f"taxdocs/{YEAR}/{ISSUER}/{digest}.pdf"
    monkeypatch.setattr(taxdocs, "resolve_backup", lambda conn: "backups/test-import.db")

    def fail(*args, **kwargs):
        raise sqlite3.IntegrityError("injected database failure")

    class CommitFailure:
        def __init__(self, conn):
            self._conn = conn

        def __getattr__(self, name):
            return getattr(self._conn, name)

        commit = fail

    if stage == "insert":
        monkeypatch.setattr(taxdocs, "_insert", fail)
    elif stage == "ledger":
        monkeypatch.setattr(taxdocs, "record_batch", fail)
    with connect(db_path) as conn:
        if stage == "commit":
            conn = CommitFailure(conn)
        if preexisting:
            agent_artifacts.write_artifact_bytes(conn, relpath, content)
        before = _rows(conn)
        with pytest.raises(sqlite3.IntegrityError, match="injected database failure"):
            _import(conn, pdf)
        assert _rows(conn) == before
        if preexisting:
            assert (tmp_path / relpath).read_bytes() == content
        else:
            assert not (tmp_path / relpath).exists()


@pytest.mark.parametrize("reference_table", ["agent_artifacts", "tax_documents"])
def test_failed_import_preserves_pdf_referenced_after_rollback(
    db_path: Path, tmp_path: Path, monkeypatch, reference_table: str,
) -> None:
    pdf = _write_pdf(tmp_path / "referenced-after-rollback.pdf")
    content = pdf.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    relpath = f"taxdocs/{YEAR}/{ISSUER}/{digest}.pdf"
    stored = tmp_path / relpath
    injected = []
    monkeypatch.setattr(taxdocs, "resolve_backup", lambda conn: "backups/test-import.db")

    def fail_batch(*args, **kwargs):
        raise sqlite3.IntegrityError("injected ledger failure")

    monkeypatch.setattr(taxdocs, "record_batch", fail_batch)

    class ReferenceAfterRollback:
        def __init__(self, conn):
            self._conn = conn

        def __getattr__(self, name):
            return getattr(self._conn, name)

        def execute(self, sql, parameters=()):
            result = self._conn.execute(sql, parameters)
            if sql == "RELEASE taxdoc_import":
                # Simulate a surviving reference becoming visible after rollback.
                # Injecting earlier would roll it back along with the failed import.
                assert stored.read_bytes() == content
                if reference_table == "agent_artifacts":
                    agent_artifacts.register_artifact(
                        self._conn, sha256=digest, rel_path=relpath,
                        name="retained.pdf", size_bytes=len(content),
                        magic="application/pdf", producer="test.surviving-reference",
                    )
                else:
                    # A legacy unindexed document isolates this clause: no artifact
                    # or source-evidence row can independently retain these bytes.
                    self._conn.execute(
                        """INSERT INTO tax_documents
                           (id, tax_year, issuer_key, doc_type, status, file_sha256, file_relpath)
                           VALUES (?, ?, ?, '1099-DIV', 'needs_review', ?, ?)""",
                        ("surviving-document", YEAR, ISSUER, digest, relpath),
                    )
                self._conn.commit()
                injected.append(reference_table)
            return result

    with connect(db_path) as conn:
        assert not stored.exists()
        with pytest.raises(sqlite3.IntegrityError, match="injected ledger failure"):
            _import(ReferenceAfterRollback(conn), pdf)
        assert injected == [reference_table]
        rows = _rows(conn)
        assert len(rows[reference_table]) == 1
        assert all(not values for table, values in rows.items() if table != reference_table)
        assert conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0] == 0
        assert stored.read_bytes() == content

    # The sole retaining reference was committed outside the failed savepoint.
    with connect(db_path) as conn:
        assert conn.execute(f"SELECT COUNT(*) FROM {reference_table}").fetchone()[0] == 1


@pytest.mark.parametrize("invalid_count", [None, "38 rows", ""])
@pytest.mark.parametrize("invalid_side", ["worksheet", "composite", "both"])
def test_invalid_row_count_is_failed_check(
    db_path: Path, tmp_path: Path, invalid_count, invalid_side: str,
) -> None:
    text = "Worksheet rows 38 Composite rows 38"
    pdf = _write_pdf(tmp_path / "invalid-count.pdf", [text])
    boxes = [
        {"code": "worksheet_row_count", "value_text": "38", "page": 1, "text": text},
        {"code": "composite_row_count", "value_text": "38", "page": 1, "text": text},
    ]
    for box in boxes:
        if invalid_side == "both" or box["code"].startswith(invalid_side):
            box["value_text"] = invalid_count
    with connect(db_path) as conn:
        document = _import(conn, pdf, _payload(doc_type="composite", boxes=boxes))["document"]
        assert document["status"] == "needs_review"
        assert _checks(document, "count_mismatch")[0]["passed"] is False
        verified = taxdocs.verify_document(conn, document_id=document["id"])["document"]
        assert verified["status"] == "needs_review"
        assert _checks(verified, "count_mismatch")[0]["passed"] is False


@pytest.mark.parametrize("corrected,expected", [(True, 1), (False, 0), (1, 1), (0, 0), ("true", 1), ("false", 0)])
def test_corrected_uses_strict_boolean_values(db_path: Path, tmp_path: Path, corrected, expected: int) -> None:
    pdf = _write_pdf(tmp_path / "corrected-flag.pdf")
    with connect(db_path) as conn:
        payload = _payload(corrected=corrected)
        assert _import(conn, pdf, payload, commit=False)["document"]["corrected"] == expected
        assert _import(conn, pdf, payload)["document"]["corrected"] == expected


@pytest.mark.parametrize("corrected", [None, "yes", "False", "0", "1", 2, -1, 0.0, [], {}])
@pytest.mark.parametrize("commit", [False, True])
def test_corrected_rejects_other_values(db_path: Path, tmp_path: Path, corrected, commit: bool) -> None:
    pdf = _write_pdf(tmp_path / "invalid-corrected.pdf")
    with connect(db_path) as conn:
        before_rows, before_files = _rows(conn), _files(tmp_path)
        with pytest.raises(ValidationError) as exc:
            _import(conn, pdf, _payload(corrected=corrected), commit=commit)
        assert exc.value.error_code == "invalid_corrected"
        assert _rows(conn) == before_rows
        assert _files(tmp_path) == before_files


def test_extraction_method_values_are_named_in_the_refusal_and_in_help(db_path: Path, tmp_path: Path, capsys) -> None:
    payload = {**_payload(), "extraction_method": "manual_transcription"}
    payload_file = tmp_path / "payload.json"
    payload_file.write_text(json.dumps(payload))
    named = "extraction_method is one of agent (the default), manual or recipe"
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as exc:
            _run_command(conn, ["import", "--file", str(_write_pdf(tmp_path / "form.pdf")), "--year", str(YEAR),
                                "--issuer-key", ISSUER, "--payload", str(payload_file)])
    assert exc.value.error_code == "invalid_extraction_method"
    assert str(exc.value).endswith(f"Unsupported extraction_method: 'manual_transcription'; {named}; attestation is the "
                                   "value tax doc attest-none records for a form that was never issued")
    with pytest.raises(SystemExit):
        _parser().parse_args(["doc", "import", "--help"])
    assert named in " ".join(capsys.readouterr().out.split())


def test_a_box_cited_with_extra_words_states_how_to_fix_or_accept_it(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "form.pdf")
    payload = _payload()
    payload["boxes"][1]["text"] = QUALIFIED + " (box 2a: none)"
    payload_file = tmp_path / "payload.json"
    payload_file.write_text(json.dumps(payload), encoding="utf-8")
    command = ["import", "--file", str(pdf), "--year", str(YEAR), "--issuer-key", ISSUER, "--payload", str(payload_file)]
    with connect(db_path) as conn:
        preview = _run_command(conn, command)["cli_report"].splitlines()
        assert (f"Box 1b (page 1): this text is not on the page word for word, so the form is needs_review: "
                f"'{QUALIFIED} (box 2a: none)'; the page prints '{QUALIFIED}'") in preview
        assert any(line.startswith("Next: set the payload text of box 1b to the words exactly as the page prints them, "
                                   f"then preview again: finance_cli tax doc import --file {pdf} ")
                   and line.endswith(f"--payload {payload_file}") for line in preview)
        assert not any(line.startswith("Next: finance_cli") for line in preview)

        document_id = _run_command(conn, [*command, "--commit", "--reason", "import"])["data"]["document"]["id"]
        shown = _run_command(conn, ["show", "--id", document_id])["cli_report"]
        verify = (f"finance_cli tax doc verify --id {document_id} --visual-ok-hash '<sha256 of your image of the box>' "
                  "--commit --reason '<reason>'")
        assert f"Next, after reading box 1b on the form yourself: {verify}" in shown

        accepted = _run_command(conn, ["verify", "--id", document_id, "--visual-ok-hash", VISUAL_HASH,
                                       "--commit", "--reason", "read box 1b on the form"])
        assert accepted["data"]["document"]["status"] == "verified"
        assert "Next" not in _run_command(conn, ["show", "--id", document_id])["cli_report"]
