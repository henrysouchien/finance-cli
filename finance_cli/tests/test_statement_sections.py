from __future__ import annotations

import hashlib
import json
import re
import textwrap
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.extractors import ExtractorMeta, ExtractorOutput
from finance_cli.importers.pdf import (
    ExtractResult,
    extract_pdf_pages_text,
    extract_pdf_text,
    import_extracted_statement,
)
from finance_cli.statement_sections import detect_sections, route_sections


def _run_cli(args: list[str], capsys) -> tuple[int, dict[str, Any]]:
    code = main(args)
    payload = json.loads(capsys.readouterr().out)
    return code, payload


def _setup_db(tmp_path: Path, monkeypatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    rules = tmp_path / "rules.yaml"
    rules.write_text(
        textwrap.dedent(
            """
            ai_parser:
              provider: openai
              model: gpt-4o-mini
            ai_categorizer:
              provider: openai
            """
        ).strip()
        + "\n",
        encoding="utf-8",
    )
    return db_path


def _escape_pdf_text(text: str) -> str:
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _write_pdf(path: Path, pages: list[str]) -> Path:
    """Write a minimal text-layer PDF (no reportlab) with one stream per page."""
    # Reserve: 1 catalog, 2 pages, 3 font; page/content objects follow.
    font_obj = 3
    # Build content streams first with placeholder numbers, then assemble.
    # We know layout: objects 1..3 fixed, then per page: page obj, content obj.
    next_obj = 4
    page_obj_nums: list[int] = []
    content_obj_nums: list[int] = []
    for _ in pages:
        page_obj_nums.append(next_obj)
        content_obj_nums.append(next_obj + 1)
        next_obj += 2

    bodies: dict[int, bytes] = {}
    bodies[1] = b"<< /Type /Catalog /Pages 2 0 R >>"
    kids = " ".join(f"{n} 0 R" for n in page_obj_nums)
    bodies[2] = f"<< /Type /Pages /Kids [{kids}] /Count {len(pages)} >>".encode()
    bodies[3] = b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"
    for page_text, page_obj, content_obj in zip(pages, page_obj_nums, content_obj_nums):
        lines = page_text.splitlines() or [""]
        parts = ["BT /F1 10 Tf 50 750 Td"]
        for i, line in enumerate(lines):
            if i:
                parts.append("0 -14 Td")
            parts.append(f"({_escape_pdf_text(line)}) Tj")
        parts.append("ET")
        stream = "\n".join(parts).encode("utf-8")
        bodies[content_obj] = b"<< /Length " + str(len(stream)).encode() + b" >>\nstream\n" + stream + b"\nendstream"
        bodies[page_obj] = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            f"/Contents {content_obj} 0 R /Resources << /Font << /F1 {font_obj} 0 R >> >> >>"
        ).encode()

    out = bytearray(b"%PDF-1.4\n")
    offsets: dict[int, int] = {}
    for num in sorted(bodies):
        offsets[num] = len(out)
        out += f"{num} 0 obj\n".encode() + bodies[num] + b"\nendobj\n"
    xref_pos = len(out)
    max_obj = max(bodies)
    out += f"xref\n0 {max_obj + 1}\n".encode()
    out += b"0000000000 65535 f \n"
    for num in range(1, max_obj + 1):
        out += f"{offsets[num]:010d} 00000 n \n".encode()
    out += f"trailer\n<< /Size {max_obj + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode()
    path.write_bytes(bytes(out))
    return path


_PAGES = [
    "Account Summary\nChecking Account ending 1234\nSavings Account ending 5678\nBeginning Balance 1000.00",
    "Checking Account ending 1234\n01/03/2025 COFFEE SHOP -10.00\n01/05/2025 BOOK STORE -20.00",
    "01/07/2025 GROCERY MART -30.00\n01/09/2025 PAYCHECK 500.00",
    "Savings Account ending 5678\n01/10/2025 INTEREST CREDIT 5.00\n01/11/2025 TRANSFER IN 100.00",
    "Check Images\nFront and back of cleared checks",
    "Disclosures\nTerms and conditions apply",
]


def _combined_pdf(tmp_path: Path) -> Path:
    return _write_pdf(tmp_path / "combined.pdf", _PAGES)


def _insert_account(db_path: Path, account_id: str, account_type: str, card_ending: str, institution: str = "Test Bank") -> None:
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) VALUES (?, ?, ?, ?, ?)",
            (account_id, institution, f"{account_type} {card_ending}", account_type, card_ending),
        )
        conn.commit()


_LEDGER_LINE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})\s+(.+?)\s+(-?[\d,]+\.\d{2})$")


def _fake_extractor_factory():
    class _FakeExtractor:
        name = "ai"

        def extract(self, pdf_path, options):
            pages = extract_pdf_pages_text(Path(pdf_path))
            text = "\n".join(pages)
            transactions = []
            total = 0
            for line in text.splitlines():
                m = _LEDGER_LINE.match(line.strip())
                if not m:
                    continue
                cents = int(Decimal(m.group(5).replace(",", "")) * 100)
                total += cents
                transactions.append(
                    {
                        "date": f"{m.group(3)}-{m.group(1)}-{m.group(2)}",
                        "description": m.group(4),
                        "amount_cents": cents,
                    }
                )
            result = ExtractResult(
                transactions=transactions,
                extracted_total_cents=total,
                reconciled=False,
                warnings=[],
            )
            meta = ExtractorMeta(
                backend="ai",
                bank_parser_label="ai:fake-model",
                provider="openai",
                model_version="fake-model",
                reconcile_status="no_totals",
                content_text=text,
            )
            return ExtractorOutput(result=result, meta=meta)

    return _FakeExtractor()


@pytest.fixture()
def fake_extractor(monkeypatch):
    monkeypatch.setattr(
        "finance_cli.commands.ingest.get_extractor",
        lambda *_a, **_k: _fake_extractor_factory(),
    )


def test_combined_checking_savings_fixture(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")

    sections = detect_sections(pdf_path)
    kinds = [s.kind for s in sections]
    assert kinds == ["summary", "checking", "savings", "non_ledger", "non_ledger"]
    assert sections[1].pages == [2, 3]
    assert sections[1].last4 == "1234"
    assert sections[1].ledger_rows_estimate == 4
    assert sections[2].pages == [4]
    assert sections[2].last4 == "5678"
    assert sections[0].section_key == "p1"
    assert sections[1].section_key == "p2-3"

    # extract_pdf_text pages scoping
    scoped = extract_pdf_text(pdf_path, pages=[2])
    assert "COFFEE SHOP" in scoped
    assert "INTEREST CREDIT" not in scoped

    code, payload = _run_cli(["ingest", "sections", "--file", str(pdf_path)], capsys)
    assert code == 0
    data = payload["data"]
    assert data["pages"] == 6
    assert data["sha256"]
    assert "split_files" not in data
    by_index = {s["index"]: s for s in data["sections"]}
    assert by_index[2]["kind"] == "checking"
    assert by_index[2]["route"] == {"status": "routed", "account_id": "acct-chk", "via": "card_ending"}
    assert by_index[3]["route"] == {"status": "routed", "account_id": "acct-sav", "via": "card_ending"}


@pytest.mark.parametrize("existing_directory", [False, True])
def test_split_to_writes_section_pdfs(
    tmp_path: Path, monkeypatch, capsys, existing_directory: bool
) -> None:
    from pypdf import PdfReader

    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    source_bytes = pdf_path.read_bytes()
    split_dir = tmp_path / "diagnostics" / "sections"
    if existing_directory:
        split_dir.mkdir(parents=True)
    with connect(db_path) as conn:
        before_dump = tuple(conn.iterdump())

    code, payload = _run_cli(
        ["ingest", "sections", "--file", str(pdf_path), "--split-to", str(split_dir)],
        capsys,
    )

    assert code == 0
    data = payload["data"]
    sections = data["sections"]
    split_files = data["split_files"]
    assert len(split_files) == len(sections) == 5
    assert len(list(split_dir.iterdir())) == len(sections)
    for section, split_file in zip(sections, split_files):
        out_path = split_dir / f"{pdf_path.stem}_s{section['index']}_{section['kind']}.pdf"
        output_bytes = out_path.read_bytes()
        assert output_bytes.startswith(b"%PDF-")
        reader = PdfReader(out_path)
        assert len(reader.pages) == len(section["pages"])
        assert split_file == {
            "index": section["index"],
            "section_key": section["section_key"],
            "kind": section["kind"],
            "path": str(out_path),
            "pages": section["pages"],
            "page_count": len(section["pages"]),
            "sha256": hashlib.sha256(output_bytes).hexdigest(),
        }
        for page, source_page in zip(reader.pages, section["pages"]):
            assert page.extract_text().strip() == _PAGES[source_page - 1]

    assert pdf_path.read_bytes() == source_bytes
    with connect(db_path) as conn:
        assert tuple(conn.iterdump()) == before_dump


def test_summary_page_with_two_markers(tmp_path: Path) -> None:
    pages = [
        "Account Summary\nChecking Account ending 1234\nSavings Account ending 5678",
        "Checking Account ending 1234\n01/03/2025 COFFEE SHOP -10.00",
    ]
    sections = detect_sections(pages)
    assert sections[0].kind == "summary"
    assert sections[0].pages == [1]
    assert sections[1].kind == "checking"
    assert sections[1].last4 == "1234"


@pytest.mark.parametrize(
    ("header", "transaction", "expected_kind", "expected_last4"),
    [
        (
            "Checking Account ending 5678",
            "2025-01-10 ONLINE TRANSFER FROM CHK ****1234 -50.00",
            "checking", "5678",
        ),
        (
            "Checking Account ending 5678",
            "2025-01-10 PURCHASE Card 9999 -4.50",
            "checking", "5678",
        ),
        (
            "Checking Account ending 5678",
            "2025-01-10 TRANSFER TO Savings Account ending 1234 -50.00",
            "checking", "5678",
        ),
        (
            "Credit Card Account ending 5678",
            "2025-01-10 PAYMENT FROM CHK ****1234 50.00",
            "credit_card", "5678",
        ),
        (
            "Savings Account ending 5678",
            "2025-01-10 TRANSFER FROM Checking Account ending 1234 50.00",
            "savings", "5678",
        ),
        (
            "Checking transactions",
            "2025-01-10 PURCHASE Card 9999 -4.50",
            "checking", None,
        ),
    ],
)
def test_transaction_account_references_do_not_change_header_routing(
    header: str, transaction: str, expected_kind: str, expected_last4: str | None,
) -> None:
    sections = detect_sections([f"{header}\n{transaction}"])
    assert len(sections) == 1
    section = sections[0]
    assert section.kind == expected_kind
    assert section.last4 == expected_last4
    assert section.pages == [1]
    assert section.ledger_rows_estimate == 1


@pytest.mark.parametrize(
    "headers",
    [
        "Checking Account ending 5678\nSavings Account ending 1234",
        "Checking Account ending 5678\nChecking Account ending 1234",
        "Account Summary\nChecking Account ending 5678\nSavings Account ending 1234",
    ],
)
def test_multiple_header_accounts_with_ledger_rows_are_not_summary(headers: str) -> None:
    sections = detect_sections([
        f"{headers}\n2025-01-10 PURCHASE -50.00",
    ])
    assert len(sections) == 1
    assert sections[0].kind == "checking"
    assert sections[0].last4 == "5678"
    assert sections[0].ledger_rows_estimate == 1


def test_non_ledger_pages_skipped(tmp_path: Path, monkeypatch, capsys, fake_extractor) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")

    sections = detect_sections(pdf_path)
    non_ledger = [s for s in sections if s.kind == "non_ledger"]
    assert {s.reason for s in non_ledger} == {"check_images", "disclosures"}
    for s in non_ledger:
        assert s.route is None

    code, payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--route", "2=acct-chk", "--route", "3=skip", "--commit"],
        capsys,
    )
    assert code == 0, payload
    data = payload["data"]
    assert data["inserted"] == 4
    assert [r["section_key"] for r in data["section_reports"]] == ["p2-3"]
    with connect(db_path) as conn:
        batches = conn.execute("SELECT section_key, section_pages, account_id FROM import_batches").fetchall()
        assert len(batches) == 1
        assert batches[0]["section_key"] == "p2-3"
        assert json.loads(batches[0]["section_pages"]) == [2, 3]
        assert batches[0]["account_id"] == "acct-chk"
        keys = [r["dedupe_key"] for r in conn.execute("SELECT dedupe_key FROM transactions ORDER BY dedupe_key").fetchall()]
        assert keys
        assert all(":p2-3:" in (k or "") for k in keys)
        assert all(k.startswith("pdf:ai:") for k in keys)


def test_unrouted_not_imported(tmp_path: Path, monkeypatch, capsys, fake_extractor) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    # savings account intentionally absent -> savings section unrouted

    code, payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit"],
        capsys,
    )
    assert code == 0, payload
    data = payload["data"]
    assert data["routing_status"] == "partial"
    assert data["unrouted_sections"]
    assert data["unrouted_sections"][0]["kind"] == "savings"
    assert data["inserted"] == 4
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"] == 4
        batches = conn.execute("SELECT section_key FROM import_batches").fetchall()
        assert [b["section_key"] for b in batches] == ["p2-3"]


def test_account_id_with_multiple_ledger_sections_errors(tmp_path: Path, monkeypatch, capsys, fake_extractor) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")

    code, payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--account-id", "acct-chk", "--commit"],
        capsys,
    )
    assert code != 0
    assert "multiple ledger sections" in payload["error"]
    assert "section 2" in payload["error"]
    assert "section 3" in payload["error"]
    assert "--route" in payload["error"]


def test_labels_and_section_patterns_add_preview_then_commit(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)

    # labels: preview
    code, payload = _run_cli(
        ["ingest", "labels", "add", "--figure", "closing", "--label", "Ending Statement Balance"],
        capsys,
    )
    assert code == 0, payload
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["would_change"] == 1
    plan_hash = payload["data"]["plan_hash"]
    assert plan_hash
    with connect(db_path) as conn:
        assert conn.execute("SELECT value FROM settings WHERE key='statement_summary_labels'").fetchone() is None
        assert conn.execute("SELECT COUNT(*) AS n FROM ledger_batches").fetchone()["n"] == 0

    # labels: commit
    code, payload = _run_cli(
        [
            "ingest", "labels", "add", "--figure", "closing", "--label", "Ending Statement Balance",
            "--expect-plan", plan_hash, "--commit", "--reason", "add closing label for test bank",
        ],
        capsys,
    )
    assert code == 0, payload
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["batch_id"]
    with connect(db_path) as conn:
        row = conn.execute("SELECT value FROM settings WHERE key='statement_summary_labels'").fetchone()
        assert row is not None
        assert "Ending Statement Balance" in row["value"]
        batches = conn.execute("SELECT op FROM ledger_batches").fetchall()
        assert len(batches) == 1
        assert batches[0]["op"] == "ingest.labels.add"

    # section patterns: preview
    code, payload = _run_cli(
        ["ingest", "sections", "patterns", "add", "--kind", "savings", "--pattern", "Liquid Reserve"],
        capsys,
    )
    assert code == 0, payload
    assert payload["data"]["dry_run"] is True
    plan_hash2 = payload["data"]["plan_hash"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT value FROM settings WHERE key='statement_section_patterns'").fetchone() is None
        assert conn.execute("SELECT COUNT(*) AS n FROM ledger_batches").fetchone()["n"] == 1

    # section patterns: commit
    code, payload = _run_cli(
        [
            "ingest", "sections", "patterns", "add", "--kind", "savings", "--pattern", "Liquid Reserve",
            "--expect-plan", plan_hash2, "--commit", "--reason", "add savings pattern for test bank",
        ],
        capsys,
    )
    assert code == 0, payload
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["batch_id"]
    with connect(db_path) as conn:
        row = conn.execute("SELECT value FROM settings WHERE key='statement_section_patterns'").fetchone()
        assert row is not None
        assert "Liquid Reserve" in row["value"]
        ops = [r["op"] for r in conn.execute("SELECT op FROM ledger_batches ORDER BY created_at, op").fetchall()]
        assert "ingest.sections.patterns.add" in ops
        assert len(ops) == 2

    # committed pattern is honoured by the detector
    with connect(db_path) as conn:
        sections = detect_sections(["Liquid Reserve ending 9999\n01/03/2025 COFFEE SHOP -10.00"], conn=conn)
    assert sections[0].kind == "savings"


def test_section_identity_survives_pattern_index_drift_and_selected_replace(
    tmp_path: Path, monkeypatch, capsys, fake_extractor,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path / "multi-account.pdf", [
        "Statement cover",
        "Regulatory insert",
        _PAGES[1],
        _PAGES[3],
    ])
    source_bytes = pdf_path.read_bytes()
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")
    initial_sections = detect_sections(pdf_path)
    assert [(s.index, s.section_key) for s in initial_sections] == [
        (1, "p1-2"), (2, "p3"), (3, "p4"),
    ]

    command = ["ingest", "statement", "--file", str(pdf_path), "--commit"]
    code, payload = _run_cli(command, capsys)
    assert code == 0, payload
    assert payload["data"]["inserted"] == 4
    assert [report["section_key"] for report in payload["data"]["section_reports"]] == ["p3", "p4"]
    with connect(db_path) as conn:
        original_rows = [
            tuple(row) for row in conn.execute(
                "SELECT id, account_id, description, amount_cents, dedupe_key "
                "FROM transactions ORDER BY id",
            )
        ]
        savings_rows = [row for row in original_rows if row[1] == "acct-sav"]
        checking_descriptions = {
            row[2] for row in original_rows if row[1] == "acct-chk"
        }
        assert [
            tuple(row) for row in conn.execute(
                "SELECT section_key, section_pages FROM import_batches ORDER BY section_key",
            )
        ] == [("p3", "[3]"), ("p4", "[4]")]

    code, payload = _run_cli([
        "ingest", "sections", "patterns", "add",
        "--kind", "disclosures", "--pattern", "Regulatory insert",
        "--commit", "--reason", "recognize a previously unknown disclosure page",
    ], capsys)
    assert code == 0, payload
    # Committed ingestion files the source away; re-present the identical PDF.
    pdf_path.write_bytes(source_bytes)
    with connect(db_path) as conn:
        shifted_sections = detect_sections(pdf_path, conn=conn)
    assert [(s.index, s.section_key) for s in shifted_sections] == [
        (1, "p1"), (2, "p2"), (3, "p3"), (4, "p4"),
    ]
    assert shifted_sections[1].kind == "non_ledger"

    code, payload = _run_cli(command, capsys)
    assert code == 0, payload
    assert payload["data"]["inserted"] == 0
    assert all(report["already_imported"] for report in payload["data"]["section_reports"])
    with connect(db_path) as conn:
        assert [
            tuple(row) for row in conn.execute(
                "SELECT id, account_id, description, amount_cents, dedupe_key "
                "FROM transactions ORDER BY id",
            )
        ] == original_rows

    class _CorrectedExtractor:
        name = "ai"

        def extract(self, source, options):
            output = _fake_extractor_factory().extract(source, options)
            for transaction in output.result.transactions:
                transaction["description"] += " CORRECTED"
            return output

    monkeypatch.setattr(
        "finance_cli.commands.ingest.get_extractor",
        lambda *_a, **_k: _CorrectedExtractor(),
    )
    pdf_path.write_bytes(source_bytes)
    code, payload = _run_cli(command + ["--sections", "3", "--replace"], capsys)
    assert code == 0, payload
    assert payload["data"]["inserted"] == 2
    assert [report["section_key"] for report in payload["data"]["section_reports"]] == ["p3"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 4
        assert {
            row[0] for row in conn.execute(
                "SELECT description FROM transactions WHERE account_id = 'acct-chk'",
            )
        } == {description + " CORRECTED" for description in checking_descriptions}
        assert [
            tuple(row) for row in conn.execute(
                "SELECT id, account_id, description, amount_cents, dedupe_key "
                "FROM transactions WHERE account_id = 'acct-sav' ORDER BY id",
            )
        ] == savings_rows
        assert [
            tuple(row) for row in conn.execute(
                "SELECT section_key, section_pages FROM import_batches ORDER BY section_key",
            )
        ] == [("p3", "[3]"), ("p4", "[4]")]


def test_selective_replace_cannot_delete_whole_file_import(
    tmp_path: Path, monkeypatch, capsys, fake_extractor,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    source_bytes = pdf_path.read_bytes()
    source_hash = hashlib.sha256(source_bytes).hexdigest()
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")

    # Reproduce a pre-section import: both accounts' rows share one namespace.
    extracted = _fake_extractor_factory().extract(pdf_path, {})
    extracted.result.section_key = None
    with connect(db_path) as conn:
        report = import_extracted_statement(
            conn,
            extracted.result,
            pdf_path,
            bank_parser=extracted.meta.bank_parser_label,
            account_id="acct-chk",
            content_text=extracted.meta.content_text,
        )
        assert report["inserted"] == 6
        assert report["file_hash"] == source_hash
        assert [
            tuple(row) for row in conn.execute(
                "SELECT section_key, file_hash_sha256 FROM import_batches",
            )
        ] == [(None, source_hash)]
        conn.execute(
            "UPDATE transactions SET description = ?, is_payment = 1 "
            "WHERE description = 'INTEREST CREDIT'",
            ("USER EDIT: savings interest",),
        )
        conn.commit()
        before = {
            table: [
                tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")
            ]
            for table in ("transactions", "import_batches", "ledger_batches")
        }
        whole_file_keys = {
            row[0] for row in conn.execute("SELECT dedupe_key FROM transactions")
        }
        assert whole_file_keys == {f"pdf:ai:{source_hash}:{i}" for i in range(6)}
        assert conn.execute(
            "SELECT COUNT(*) FROM transactions "
            "WHERE description = 'USER EDIT: savings interest' AND is_payment = 1",
        ).fetchone()[0] == 1

    command = ["ingest", "statement", "--file", str(pdf_path), "--replace"]
    expected_error = (
        "Cannot --replace a single section of a statement that was previously imported "
        "as a whole file; re-run with --sections all --replace"
    )
    for commit_flags in ([], ["--commit"]):
        # Committed ingestion may archive its input; every command needs the same source.
        pdf_path.write_bytes(source_bytes)
        code, payload = _run_cli(
            command + ["--sections", "2", "--route", "2=acct-chk"] + commit_flags,
            capsys,
        )
        assert code != 0, payload
        assert expected_error in payload["error"]
        with connect(db_path) as conn:
            after = {
                table: [
                    tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")
                ]
                for table in before
            }
        assert after == before

    pdf_path.write_bytes(source_bytes)
    code, payload = _run_cli(
        command + [
            "--sections", "all", "--route", "2=acct-chk", "--route", "3=acct-sav",
            "--commit",
        ],
        capsys,
    )
    assert code == 0, payload
    assert payload["data"]["inserted"] == 6
    assert [
        report["section_key"] for report in payload["data"]["section_reports"]
    ] == ["p2-3", "p4"]
    with connect(db_path) as conn:
        assert [
            tuple(row) for row in conn.execute(
                "SELECT section_key, section_pages, account_id, file_hash_sha256 "
                "FROM import_batches ORDER BY section_key",
            )
        ] == [
            ("p2-3", "[2, 3]", "acct-chk", source_hash),
            ("p4", "[4]", "acct-sav", source_hash),
        ]
        assert {
            tuple(row) for row in conn.execute(
                "SELECT account_id, date, description, amount_cents FROM transactions",
            )
        } == {
            ("acct-chk", "2025-01-03", "COFFEE SHOP", -1000),
            ("acct-chk", "2025-01-05", "BOOK STORE", -2000),
            ("acct-chk", "2025-01-07", "GROCERY MART", -3000),
            ("acct-chk", "2025-01-09", "PAYCHECK", 50000),
            ("acct-sav", "2025-01-10", "INTEREST CREDIT", 500),
            ("acct-sav", "2025-01-11", "TRANSFER IN", 10000),
        }
        replacement_keys = {
            row[0] for row in conn.execute("SELECT dedupe_key FROM transactions")
        }
        assert replacement_keys == {
            *(f"pdf:ai:{source_hash}:p2-3:{i}" for i in range(4)),
            *(f"pdf:ai:{source_hash}:p4:{i}" for i in range(2)),
        }
        assert whole_file_keys.isdisjoint(replacement_keys)


def test_each_section_imports_once_and_replace_does_not_delete_sibling(
    tmp_path: Path, monkeypatch, capsys, fake_extractor,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")
    command = ["ingest", "statement", "--file", str(pdf_path), "--commit", "--replace"]
    code, payload = _run_cli(command, capsys)
    assert code == 0, payload
    assert payload["data"]["inserted"] == 6
    with connect(db_path) as conn:
        batches = conn.execute("SELECT section_key, account_id FROM import_batches ORDER BY section_key").fetchall()
        assert [tuple(row) for row in batches] == [("p2-3", "acct-chk"), ("p4", "acct-sav")]
        savings_keys = [
            row[0] for row in conn.execute("SELECT id FROM transactions WHERE account_id = 'acct-sav'")
        ]
    code, payload = _run_cli(command + ["--sections", "2"], capsys)
    assert code == 0, payload
    assert payload["data"]["inserted"] == 4
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 6
        assert savings_keys == [
            row[0] for row in conn.execute("SELECT id FROM transactions WHERE account_id = 'acct-sav'")
        ]
    code, payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--sections", "all"], capsys,
    )
    assert code == 0, payload
    assert payload["data"]["would_insert"] == 0
    assert all(report["already_imported"] for report in payload["data"]["section_reports"])


def test_routes_precedence_alias_and_ambiguity(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    _insert_account(db_path, "old-checking", "checking", "1234")
    _insert_account(db_path, "canonical-checking", "checking", "9999")
    _insert_account(db_path, "other-checking", "checking", "1234", institution="Other Bank")
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO account_aliases (hash_account_id, canonical_id) VALUES (?, ?)",
            ("old-checking", "canonical-checking"),
        )
        sections = detect_sections(_PAGES)
        route_sections(conn, sections, institution_hint="Test Bank")
        assert sections[1].route == {
            "status": "routed", "account_id": "canonical-checking", "via": "account_alias",
        }
        route_sections(conn, sections)
        assert sections[1].route["status"] == "unrouted"
        assert sections[1].route["candidates"] == ["canonical-checking", "other-checking"]
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('ingest_routes', ?)",
            (json.dumps([{"match": {"last4": "1234"}, "account_id": "other-checking"}]),),
        )
        route_sections(conn, sections)
        assert sections[1].route["via"] == "account_map"
        assert sections[1].route["account_id"] == "other-checking"
        route_sections(conn, sections, routes_override={2: "skip"})
        assert sections[1].route == {"status": "skipped", "via": "route_flag"}
        with pytest.raises(ValueError, match="not found"):
            route_sections(conn, sections, routes_override={2: "missing-account"})


def test_batch_account_map_and_page_scope(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "9999")
    account_map = tmp_path / "routes.json"
    account_map.write_text(json.dumps([
        {"match": {"last4": "1234", "filename_glob": "combined*.pdf"}, "account_id": "acct-chk"},
    ]), encoding="utf-8")
    texts: list[str] = []
    delegate = _fake_extractor_factory()

    class CapturingExtractor:
        def extract(self, path, options):
            texts.append(extract_pdf_text(path))
            return delegate.extract(path, options)

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: CapturingExtractor())
    code, payload = _run_cli([
        "ingest", "batch", "--dir", str(tmp_path),
        "--account-map", str(account_map), "--route", "3=skip",
    ], capsys)
    assert code == 0, payload
    assert payload["data"]["would_insert"] == 4
    assert len(texts) == 1
    assert "Account Summary" in texts[0]
    assert "GROCERY MART" in texts[0]
    assert "INTEREST CREDIT" not in texts[0]
    assert "Front and back" not in texts[0]
    assert pdf_path.exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0


def test_non_contiguous_pages_and_non_ledger_date_rows() -> None:
    sections = detect_sections([
        "Checking Account number 0012345678\n01/01/2025 PURCHASE -1.00",
        "Check Images\n01/02/2025 CHECK 12.00",
        "Checking Account ending 5678\n01/03/2025 DEPOSIT 5.00",
        "Checking transactions continued\n01/04/2025 PURCHASE -2.00",
    ])
    assert sections[0].last4 == "5678"
    assert sections[0].pages == [1, 3, 4]
    assert sections[0].section_key == "p1-3-4"
    assert sections[0].ledger_rows_estimate == 3
    assert sections[1].kind == "non_ledger"
    assert sections[1].reason == "check_images"


@pytest.mark.parametrize("command", [
    ["ingest", "labels", "add", "--figure", "opening", "--label", "Previous Book Balance"],
    ["ingest", "sections", "patterns", "add", "--kind", "savings", "--pattern", "Reserve Fund"],
])
def test_overlay_writers_require_reason_and_are_undoable(tmp_path: Path, monkeypatch, capsys, command) -> None:
    from finance_cli.ledger_guard import undo_batch

    db_path = _setup_db(tmp_path, monkeypatch)
    code, payload = _run_cli(command + ["--commit"], capsys)
    assert code != 0
    assert "--reason" in payload["error"]
    code, payload = _run_cli(command + ["--commit", "--reason", "Support printed statement labels"], capsys)
    assert code == 0, payload
    with connect(db_path) as conn:
        undo_batch(conn, payload["data"]["batch_id"], commit=True, reason="Undo test config")
        assert conn.execute("SELECT value FROM settings WHERE key = ?", (payload["data"]["settings_key"],)).fetchone() is None


def test_extraction_failure_never_partially_commits_sections(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    _insert_account(db_path, "acct-sav", "savings", "5678")
    delegate = _fake_extractor_factory()
    calls = []

    class FailingExtractor:
        def extract(self, path, options):
            calls.append(path)
            if len(calls) == 2:
                raise ValueError("Second section could not be extracted")
            return delegate.extract(path, options)

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: FailingExtractor())
    code, payload = _run_cli([
        "ingest", "statement", "--file", str(pdf_path), "--commit",
    ], capsys)
    assert code != 0
    assert "Second section" in payload["error"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0


def test_page_scoping_failure_never_falls_back_to_whole_pdf(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _combined_pdf(tmp_path)
    _insert_account(db_path, "acct-chk", "checking", "1234")
    calls = []

    def fail_scope(*args):
        raise ValueError("Could not scope PDF pages")

    class UnexpectedExtractor:
        def extract(self, path, options):
            calls.append(path)
            raise AssertionError("Unscoped PDF must never reach the extractor")

    monkeypatch.setattr("finance_cli.commands.ingest._write_section_pdf", fail_scope)
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: UnexpectedExtractor())
    code, payload = _run_cli([
        "ingest", "statement", "--file", str(pdf_path), "--commit",
    ], capsys)
    assert code != 0
    assert "Could not scope" in payload["error"]
    assert not calls
