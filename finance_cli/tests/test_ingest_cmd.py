from __future__ import annotations

import json
import textwrap
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.ai_client import default_model as _default_model
from finance_cli.ai_statement_parser import AIParseResult, PROMPT_VERSION
from finance_cli.db import connect, initialize_database
from finance_cli.extractors import ExtractorMeta, ExtractorOutput, apply_pdf_text_tieout
from finance_cli.importers.pdf import ExtractResult
from finance_cli.ingest_validation import validate_ai_parse


def _run_cli(args: list[str], capsys) -> tuple[int, dict[str, Any]]:
    code = main(args)
    payload = json.loads(capsys.readouterr().out)
    return code, payload


def _setup_db(tmp_path: Path, monkeypatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          model: gpt-4o-mini
        ai_categorizer:
          provider: openai
        """,
    )
    return db_path


def _write_pdf(path: Path, name: str = "stmt.pdf", content: bytes = b"dummy") -> Path:
    pdf_path = path / name
    pdf_path.write_bytes(content)
    return pdf_path


def _write_text_pdf(path: Path, pages: list[str]) -> Path:
    """Exercise real PDF discovery rather than the invalid-PDF fallback."""
    from pypdf import PdfWriter
    from pypdf.generic import (
        DecodedStreamObject, DictionaryObject, NameObject,
    )

    with PdfWriter() as writer:
        font = DictionaryObject({
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        })
        for text in pages:
            page = writer.add_blank_page(width=612, height=792)
            page[NameObject("/Resources")] = DictionaryObject({
                NameObject("/Font"): DictionaryObject({NameObject("/F1"): font}),
            })
            lines = [
                line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
                for line in text.splitlines()
            ]
            stream = DecodedStreamObject()
            stream.set_data(
                ("BT /F1 10 Tf 50 750 Td "
                 + " 0 -14 Td ".join(f"({line}) Tj" for line in lines)
                 + " ET").encode("utf-8")
            )
            page[NameObject("/Contents")] = writer._add_object(stream)
        writer.write(path)
    return path


def _write_rules(path: Path, body: str) -> Path:
    rules_path = path / "rules.yaml"
    rules_path.write_text(textwrap.dedent(body).strip() + "\n", encoding="utf-8")
    return rules_path


def _write_csv(path: Path, name: str, body: str) -> Path:
    csv_path = path / name
    csv_path.write_text(textwrap.dedent(body).strip() + "\n", encoding="utf-8")
    return csv_path


def _write_apple_csv(path: Path, name: str = "apple.csv") -> Path:
    return _write_csv(
        path,
        name,
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        02/17/2026,02/17/2026,ACH DEPOSIT,ACH DEPOSIT,Payment,Payment,-100.00,Jordan
        """,
    )


def _write_bofa_checking_csv(path: Path, name: str = "bofa.csv") -> Path:
    return _write_csv(
        path,
        name,
        """
        Description,,Summary Amt.
        Beginning balance as of 01/01/2026,,"5,000.00"
        Total credits,,"1,000.00"
        Total debits,,"-500.00"
        Ending balance as of 01/31/2026,,"5,500.00"

        Date,Description,Amount,Running Bal.
        01/15/2026,"PAYPAL DES:INST XFER","-32.00","4,968.00"
        """,
    )


# The rows ``_base_payload`` extracts, as the statement text prints them: a row the text does not print is
# not the statement's (``statement_totals.rows_not_in_statement``).
_BASE_ROWS_TEXT = "01/03 COFFEE SHOP -10.00\n01/05 BOOK STORE -20.00\n"


def _base_payload() -> dict[str, Any]:
    return {
        "statement": {
            "institution": "Citi",
            "account_type": "credit_card",
            "account_label": "Card",
            "statement_period_start": "2025-01-01",
            "statement_period_end": "2025-01-31",
            "new_balance": 130.00,
            "currency": "USD",
        },
        "transactions": [
            {
                "date": "2025-01-03",
                "description": "COFFEE SHOP",
                "amount": -10.00,
                "card_ending": "1234",
                "transaction_id": None,
                "confidence": 0.95,
                "evidence": None,
            },
            {
                "date": "2025-01-05",
                "description": "BOOK STORE",
                "amount": -20.00,
                "card_ending": "1234",
                "transaction_id": None,
                "confidence": 0.92,
                "evidence": None,
            },
        ],
        "extraction_meta": {
            "model": "fake-model",
            "prompt_version": "v1",
            "notes": None,
            "expected_transaction_count": 2,
        },
    }


@pytest.fixture(autouse=True)
def ai_stub(monkeypatch):
    state: dict[str, Any] = {
        "extractor": lambda _path: "statement text\n" + _BASE_ROWS_TEXT,
        "response": _base_payload(),
        "usage": {"input_tokens": 13, "output_tokens": 7},
        "calls": [],
    }

    def _fake_extract(pdf_path: Path) -> str:
        extractor = state["extractor"]
        return str(extractor(Path(pdf_path)))

    def _fake_send(
        provider: str,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        max_tokens: int | None = 16384,
        timeout: int = 120,
        api_key: str | None = None,
    ) -> tuple[str, dict[str, int]]:
        state["calls"].append(
            {
                "provider": provider,
                "model": model,
                "user_prompt": user_prompt,
                "system_prompt": system_prompt,
                "max_tokens": max_tokens,
                "timeout": timeout,
                "api_key": api_key,
            }
        )

        response = state["response"]
        value = response(provider, system_prompt, user_prompt, model) if callable(response) else response
        usage = dict(state.get("usage") or {})
        if isinstance(value, str):
            return value, usage
        return json.dumps(value), usage

    monkeypatch.setattr("finance_cli.ai_statement_parser.extract_pdf_text", _fake_extract)
    monkeypatch.setattr("finance_cli.ai_statement_parser._send_ai_request", _fake_send)
    return state


def test_ingest_statement_dry_run(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["would_insert"] > 0
    assert payload["data"]["input_tokens"] == 13
    assert payload["data"]["output_tokens"] == 7
    assert payload["data"]["elapsed_ms"] >= 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
    assert txn_count == 0


def test_ingest_statement_commit(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["inserted"] > 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
    assert txn_count == payload["data"]["inserted"]


def test_ingest_statement_records_ai_model_version_in_import_batch(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"

    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT ai_model
              FROM import_batches
             ORDER BY created_at DESC
             LIMIT 1
            """
        ).fetchone()

    assert row["ai_model"] == payload["data"]["model"]


def test_ingest_statement_persists_bumped_prompt_version_and_hash(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"

    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT ai_prompt_version, ai_prompt_hash
              FROM import_batches
             ORDER BY created_at DESC
             LIMIT 1
            """
        ).fetchone()

    assert row["ai_prompt_version"] == PROMPT_VERSION
    assert isinstance(row["ai_prompt_hash"], str)
    assert len(row["ai_prompt_hash"]) == 64


def test_ingest_statement_cli_report_includes_tokens(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code = main(["ingest", "statement", "--file", str(pdf_path), "--format", "cli"])
    output = capsys.readouterr().out
    assert code == 0
    assert "tokens in:13/out:7" in output
    assert "Statement stmt.pdf: preview, nothing saved" in output and "Next: finance_cli ingest statement" in output


def test_ingest_statement_commit_offers_ai_for_its_uncategorized_rows_only(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code = main(["ingest", "statement", "--file", str(pdf_path), "--commit", "--format", "cli"])
    output = capsys.readouterr().out
    assert code == 0
    with connect(db_path) as conn:
        ids = [row["id"] for row in conn.execute("SELECT id FROM transactions WHERE category_id IS NULL ORDER BY date, id")]
    assert ids
    hint = next(line for line in output.splitlines() if line.startswith("Categorize"))
    assert "sends the descriptions and amounts to your AI provider" in hint
    assert sorted(hint.split("--ids ")[1].split(",")) == sorted(ids)


def test_ingest_statement_replace(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    replacement = _base_payload()
    replacement["transactions"] = [
        {
            "date": "2025-01-06",
            "description": "GROCERY",
            "amount": -15.00,
            "card_ending": "1234",
            "transaction_id": None,
            "confidence": 0.97,
            "evidence": None,
        }
    ]
    responses = [_base_payload(), replacement]
    ai_stub["response"] = lambda *_args: responses.pop(0)
    ai_stub["extractor"] = lambda _path: "statement text\n" + _BASE_ROWS_TEXT + "01/06 GROCERY -15.00\n"

    first_code, first_payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert first_code == 0
    assert first_payload["status"] == "success"
    # First commit moves file to processed/; move it back for --replace test
    processed = pdf_path.parent / "processed" / pdf_path.name
    if processed.exists():
        processed.rename(pdf_path)

    second_code, second_payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--replace"],
        capsys,
    )
    assert second_code == 0
    assert second_payload["status"] == "success"
    assert second_payload["data"]["inserted"] == 1
    assert Path(second_payload["data"]["backup_path"]).exists()

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 1
    assert batch_count == 1


def test_ingest_statement_already_imported(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    first_code, first_payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert first_code == 0
    assert first_payload["status"] == "success"
    # First commit moves file to processed/; move it back for re-import test
    processed = pdf_path.parent / "processed" / pdf_path.name
    if processed.exists():
        processed.rename(pdf_path)

    second_code, second_payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert second_code == 0
    assert second_payload["status"] == "success"
    assert second_payload["data"]["already_imported"] is True
    assert second_payload["data"]["inserted"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
    assert txn_count == 2


def test_ingest_statement_commit_moves_to_processed(tmp_path: Path, monkeypatch, capsys) -> None:
    """Single-file ingest with --commit moves file to processed/ subdirectory."""
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert not pdf_path.exists(), "file should have been moved"
    assert (tmp_path / "processed" / pdf_path.name).exists()


def test_ingest_statement_dry_run_does_not_move(tmp_path: Path, monkeypatch, capsys) -> None:
    """Single-file ingest without --commit should NOT move the file."""
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert pdf_path.exists(), "file should remain in place for dry-run"
    assert not (tmp_path / "processed").exists()


def test_ingest_statement_allow_partial(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    payload = _base_payload()
    payload["transactions"][0]["confidence"] = 0.55
    ai_stub["response"] = payload

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--allow-partial", "--commit"],
        capsys,
    )
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["inserted"] == 1

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
    assert txn_count == 1


def test_ingest_statement_require_reconciled_rejects_no_totals_for_ai(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--require-reconciled"],
        capsys,
    )
    assert code == 1
    assert result["status"] == "error"
    assert "reconciliation status is 'no_totals'" in result["error"]
    assert "delta_cents=None" in result["error"]
    assert "next_step:" in result["error"]


def test_ingest_statement_provider_from_rules(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          model: gpt-from-rules
        """,
    )

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["provider"] == "openai"
    assert result["data"]["model"] == "gpt-from-rules"
    assert ai_stub["calls"][0]["provider"] == "openai"
    assert ai_stub["calls"][0]["model"] == "gpt-from-rules"


def test_ingest_statement_cli_flag_overrides_rules(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: claude
          model: claude-rules-model
        """,
    )

    code, result = _run_cli(
        [
            "ingest",
            "statement",
            "--file",
            str(pdf_path),
            "--provider",
            "openai",
            "--model",
            "gpt-4o",
        ],
        capsys,
    )
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["provider"] == "openai"
    assert result["data"]["model"] == "gpt-4o"
    assert ai_stub["calls"][0]["provider"] == "openai"
    assert ai_stub["calls"][0]["model"] == "gpt-4o"


def test_ingest_statement_config_knobs_forwarded(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: claude
          model: claude-special
          max_text_chars: 12345
          confidence_warn: 0.91
          confidence_block: 0.74
        """,
    )

    captured: dict[str, Any] = {}

    def _fake_ai_parse_statement(
        _pdf_path,
        *,
        provider: str,
        model: str,
        max_text_chars: int,
        max_tokens: int,
        api_key: str | None = None,
        ai_egress_mode: str | None = None,
        db_path=None,
        import_batch_id=None,
        file_hash=None,
        confidence_warn: float,
        confidence_block: float,
    ) -> AIParseResult:
        captured["provider"] = provider
        captured["model"] = model
        captured["max_text_chars"] = max_text_chars
        captured["max_tokens"] = max_tokens
        captured["api_key"] = api_key
        captured["ai_egress_mode"] = ai_egress_mode
        captured["db_path"] = db_path
        captured["import_batch_id"] = import_batch_id
        captured["file_hash"] = file_hash
        captured["confidence_warn"] = confidence_warn
        captured["confidence_block"] = confidence_block

        parsed = _base_payload()
        validation = validate_ai_parse(
            parsed,
            confidence_warn=confidence_warn,
            confidence_block=confidence_block,
        )
        return AIParseResult(
            raw_json=json.dumps(parsed),
            parsed=parsed,
            validation=validation,
            provider=provider,
            model=model,
            prompt_version="v1",
            prompt_hash="a" * 64,
        )

    monkeypatch.setattr("finance_cli.extractors.ai_extractor.ai_parse_statement", _fake_ai_parse_statement)

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert result["status"] == "success"
    assert captured == {
        "provider": "claude",
        "model": "claude-special",
        "max_text_chars": 12345,
        "max_tokens": 16384,
        "api_key": None,
        "ai_egress_mode": None,
        "db_path": tmp_path / "finance.db",
        "import_batch_id": None,
        "file_hash": None,
        "confidence_warn": 0.91,
        "confidence_block": 0.74,
    }


def test_ingest_statement_dir_batch(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "statements"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    _write_pdf(folder, "b.pdf", b"b")

    code, result = _run_cli(["ingest", "statement", "--dir", str(folder)], capsys)
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["saved"] is False
    assert result["data"]["would_insert"] == 4
    assert "inserted" not in result["data"]
    assert result["data"]["skipped_duplicates"] == 0
    assert result["data"]["errors"] == 0
    assert result["data"]["total_input_tokens"] == 26
    assert result["data"]["total_output_tokens"] == 14
    assert result["data"]["total_elapsed_ms"] >= 0
    assert len(result["data"]["reports"]) == 2
    assert all("input_tokens" in item for item in result["data"]["reports"])


def test_ingest_statement_dir_partial_failure(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "statements"
    folder.mkdir()
    _write_pdf(folder, "good.pdf", b"a")
    _write_pdf(folder, "bad.pdf", b"b")

    def _extractor(pdf_path: Path) -> str:
        if pdf_path.name == "bad.pdf":
            raise ValueError("broken PDF")
        return "statement text\n" + _BASE_ROWS_TEXT

    ai_stub["extractor"] = _extractor

    code, result = _run_cli(["ingest", "statement", "--dir", str(folder)], capsys)
    assert code == 1
    assert result["status"] == "partial_error"
    assert result["data"]["would_insert"] == 2
    assert result["data"]["errors"] == 1
    assert len(result["data"]["reports"]) == 2
    assert any("error" in item for item in result["data"]["reports"])


def test_ingest_statement_dir_cli_names_each_failed_file_and_its_answer(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    from finance_cli.commands import ingest as ingest_cmd
    from finance_cli.extractors import institution_unknown

    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "statements"
    folder.mkdir()
    _write_pdf(folder, "a_good.pdf", b"a")
    bad = _write_pdf(folder, "b_unknown.pdf", b"b")
    real_process = ingest_cmd._process_statement_file

    def _process(conn, *, file_path, **kwargs):
        if file_path.name == "b_unknown.pdf":
            raise institution_unknown()
        return real_process(conn, file_path=file_path, **kwargs)

    monkeypatch.setattr(ingest_cmd, "_process_statement_file", _process)

    code = main(["ingest", "statement", "--dir", str(folder), "--format", "cli"])
    out = capsys.readouterr().out
    assert code == 1
    assert "errors=1 files=2" in out
    assert "  a_good.pdf: would_insert=2 skipped_duplicates=0" in out
    assert "  b_unknown.pdf: ERROR: [institution_unknown] Could not determine institution." in out
    assert f"    RUN:  finance_cli ingest statement --file {bad} --backend " in out
    assert out.rstrip().endswith("--institution '<institution name>'")


def test_ingest_statement_dir_failure_rolls_back_partial_writes(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "statements"
    folder.mkdir()
    _write_pdf(folder, "a_good.pdf", b"a")
    _write_pdf(folder, "b_bad.pdf", b"b")

    from finance_cli.importers.pdf import import_extracted_statement as _real_import_extracted_statement

    def _import_with_failure(*args, **kwargs):
        file_path = Path(kwargs.get("file_path"))
        report = _real_import_extracted_statement(*args, **kwargs)
        if file_path.name == "b_bad.pdf":
            raise RuntimeError("forced failure after write")
        return report

    monkeypatch.setattr("finance_cli.commands.ingest.import_extracted_statement", _import_with_failure)

    code, result = _run_cli(
        ["ingest", "statement", "--dir", str(folder), "--commit"],
        capsys,
    )
    assert code == 1
    assert result["status"] == "partial_error"
    assert result["data"]["inserted"] == 2
    assert result["data"]["errors"] == 1

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 2
    assert batch_count == 1


def test_ingest_statement_dir_replace_failure_does_not_delete_existing_rows(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "statements"
    folder.mkdir()
    pdf_path = _write_pdf(folder, "a.pdf", b"a")

    first_code, first_payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit"],
        capsys,
    )
    assert first_code == 0
    assert first_payload["status"] == "success"
    # First commit moves file to processed/; move it back for dir-mode --replace test
    processed = folder / "processed" / pdf_path.name
    if processed.exists():
        processed.rename(pdf_path)

    from finance_cli.importers.pdf import import_extracted_statement as _real_import_extracted_statement

    def _import_fail_on_replace(*args, **kwargs):
        report = _real_import_extracted_statement(*args, **kwargs)
        if kwargs.get("replace_existing_hash"):
            raise RuntimeError("forced replace failure")
        return report

    monkeypatch.setattr("finance_cli.commands.ingest.import_extracted_statement", _import_fail_on_replace)

    second_code, second_payload = _run_cli(
        ["ingest", "statement", "--dir", str(folder), "--commit", "--replace"],
        capsys,
    )
    assert second_code == 1
    assert second_payload["status"] == "partial_error"
    assert second_payload["data"]["inserted"] == 0
    assert second_payload["data"]["errors"] == 1

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 2
    assert batch_count == 1


def test_savepoint_inner_commit_suppressed(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "statements"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2025-01-03",
                "description": "COFFEE SHOP",
                "amount_cents": -1000,
                "card_ending": "1234",
                "source": "Citi",
            }
        ],
        statement_total_cents=None,
        extracted_total_cents=-1000,
        reconciled=False,
        warnings=[],
        statement_account_type="credit_card",
    )

    class _FakeExtractor:
        name = "ai"

        def extract(self, _path: Path, _options):
            return ExtractorOutput(
                result=extracted,
                meta=ExtractorMeta(
                    backend="ai",
                    bank_parser_label="ai:gpt-test",
                    provider="openai",
                    model_version="gpt-test",
                    reconcile_status="no_totals",
                    input_tokens=0,
                    output_tokens=0,
                    elapsed_ms=0,
                ),
            )

    captured_auto_commit: list[bool] = []

    def _fake_import(*_args, **kwargs):
        captured_auto_commit.append(bool(kwargs.get("auto_commit", True)))
        return {"inserted": 0, "skipped_duplicates": 0, "warnings": []}

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _FakeExtractor())
    monkeypatch.setattr("finance_cli.commands.ingest.import_extracted_statement", _fake_import)

    code, result = _run_cli(
        ["ingest", "statement", "--dir", str(folder), "--commit", "--backend", "ai"],
        capsys,
    )
    assert code == 0
    assert result["status"] == "success"
    assert captured_auto_commit == [False]


def test_a_redropped_statement_is_answered_from_its_hash_without_extraction(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    extracted = ExtractResult(
        transactions=[
            {"date": "2025-01-03", "description": "COFFEE SHOP", "amount_cents": -1000, "card_ending": "1234",
             "source": "Citi"},
        ],
        statement_total_cents=None,
        extracted_total_cents=-1000,
        reconciled=False,
        warnings=[],
        statement_account_type="credit_card",
    )
    extractions: list[Path] = []

    class _CountingExtractor:
        name = "ai"

        def extract(self, path: Path, _options):
            extractions.append(path)
            return ExtractorOutput(
                result=extracted,
                meta=ExtractorMeta(
                    backend="ai",
                    bank_parser_label="ai:gpt-test",
                    provider="openai",
                    model_version="gpt-test",
                    reconcile_status="no_totals",
                ),
            )

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _CountingExtractor())

    pdf_path = _write_pdf(tmp_path, "statement.pdf", b"statement bytes")
    code, first = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit", "--backend", "ai"], capsys)
    assert code == 0 and first["data"]["inserted"] == 1
    assert len(extractions) == 1

    # The same file dropped again, previewed and then committed: answered from the import batches alone.
    pdf_path = _write_pdf(tmp_path, "statement.pdf", b"statement bytes")
    for extra in ([], ["--commit"]):
        code, again = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--backend", "ai", *extra], capsys)
        assert code == 0
        assert again["data"]["already_imported"] is True
        assert again["data"]["imported_at"]
        new_rows = again["data"]["inserted"] if extra else again["data"]["would_insert"]
        assert (new_rows, again["data"]["saved"], again["data"]["input_tokens"]) == (0, bool(extra), 0)
        assert again["data"]["account_id"] == first["data"]["account_id"]
        # The counts say the statement's row is already in the ledger, not that the statement is empty.
        assert (again["data"]["transaction_count"], again["data"]["skipped_duplicates"]) == (1, 1)
        assert again["data"]["message"].endswith("its 1 rows are in the ledger; nothing added.")
    assert len(extractions) == 1


def test_ingest_statement_no_file_or_dir_raises(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)

    code, result = _run_cli(["ingest", "statement"], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "Exactly one of --file or --dir" in result["error"]


def test_ingest_statement_both_file_and_dir_raises(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    folder = tmp_path / "statements"
    folder.mkdir()

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--dir", str(folder)], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "Exactly one of --file or --dir" in result["error"]


def test_ingest_statement_dir_not_found_raises(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)

    code, result = _run_cli(["ingest", "statement", "--dir", str(tmp_path / "missing")], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "Directory not found" in result["error"]


def test_ingest_statement_dir_no_pdfs_raises(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "empty"
    folder.mkdir()

    code, result = _run_cli(["ingest", "statement", "--dir", str(folder)], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "No PDF files found" in result["error"]


def test_ingest_statement_validation_failure(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    payload = _base_payload()
    payload["transactions"][0]["amount"] = "bad"
    ai_stub["response"] = payload

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "AI parse validation failed" in result["error"]


def test_ingest_statement_invalid_account_id_raises(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--account-id", "missing-account"],
        capsys,
    )
    assert code == 1
    assert result["status"] == "error"
    assert "Account 'missing-account' not found" in result["error"]
    assert ai_stub["calls"] == []


def test_ingest_statement_provider_override_resets_model(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: claude
          model: claude-config-model
        """,
    )

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--provider", "openai"],
        capsys,
    )
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["provider"] == "openai"
    assert result["data"]["model"] == _default_model("openai")
    assert result["data"]["model"] != "claude-config-model"
    assert ai_stub["calls"][0]["model"] == _default_model("openai")


def test_ingest_statement_mixed_case_provider(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--provider", "OpenAI"],
        capsys,
    )
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["provider"] == "openai"
    assert ai_stub["calls"][0]["provider"] == "openai"


def test_ingest_statement_missing_provider_in_rules_errors(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          model: gpt-4o-mini
        """,
    )

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "AI provider is required" in result["error"]


def test_ingest_statement_malformed_config_raises(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          confidence_warn: nope
        """,
    )

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 1
    assert result["status"] == "error"
    assert "Invalid ai_parser.confidence_warn" in result["error"]


def test_ingest_csv_dry_run(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "apple.csv",
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        02/17/2026,02/17/2026,ACH DEPOSIT,ACH DEPOSIT,Payment,Payment,-100.00,Jordan
        """,
    )

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card"],
        capsys,
    )
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["raw_row_count"] == 2
    assert payload["data"]["skipped_row_count"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 0
    assert batch_count == 0


def test_ingest_csv_commit(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "apple.csv",
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        02/17/2026,02/17/2026,ACH DEPOSIT,ACH DEPOSIT,Payment,Payment,-100.00,Jordan
        """,
    )

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card", "--commit"],
        capsys,
    )
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["inserted"] == 2
    assert payload["data"]["errors"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == payload["data"]["inserted"]
    assert batch_count == 1


def test_ingest_csv_already_imported(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "apple.csv",
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        02/17/2026,02/17/2026,ACH DEPOSIT,ACH DEPOSIT,Payment,Payment,-100.00,Jordan
        """,
    )

    first_code, first_payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card", "--commit"],
        capsys,
    )
    assert first_code == 0
    assert first_payload["status"] == "success"

    second_code, second_payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card", "--commit"],
        capsys,
    )
    assert second_code == 0
    assert second_payload["status"] == "success"
    assert second_payload["data"]["inserted"] == 0
    assert second_payload["data"]["skipped_duplicates"] == first_payload["data"]["inserted"]

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == first_payload["data"]["inserted"]
    assert batch_count == 1


def test_a_committed_csv_import_says_what_it_saved_and_how_to_categorize_the_rest(tmp_path: Path, monkeypatch, capsys) -> None:
    # Verifier G9: after the commit the reply said "imported from November 1-27" (the file's name) for rows dated
    # Nov 3-15: the result carried no dates. It now carries the card's figures for the saved rows, and the one call
    # that categorizes the rows left without a category with AI.
    _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "Chase1234_Activity20261101_20261127_20261128.CSV",
        """
        Transaction Date,Post Date,Description,Category,Type,Amount,Memo
        11/03/2026,11/04/2026,QZX UNMATCHED VENDOR ONE,Food & Drink,Sale,-6.50,
        11/09/2026,11/10/2026,QZX UNMATCHED VENDOR TWO,Travel,Sale,-2.75,
        11/15/2026,11/16/2026,PAYMENT THANK YOU,,Payment,100.00,
        """,
    )

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "chase_credit", "--commit"], capsys
    )

    assert code == 0
    data = payload["data"]
    assert data["inserted"] == 3
    assert "Nov 3" in data["dates"] and "Nov 15" in data["dates"]
    assert "100.00" in data["money_in"] and "9.25" in data["money_out"]
    assert data["uncategorized_ids"] and "cat_auto_categorize" in data["next"]


def test_ingest_csv_unsupported_institution(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "sample.csv",
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        """,
    )

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "wells_fargo"],
        capsys,
    )
    assert code == 1
    assert payload["status"] == "error"
    assert "unsupported institution" in payload["error"]
    assert "supported institutions" in payload["error"]


def test_ingest_csv_file_not_found(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(tmp_path / "missing.csv"), "--institution", "apple_card"],
        capsys,
    )
    assert code == 1
    assert payload["status"] == "error"
    assert "CSV not found" in payload["error"]


def test_ingest_csv_empty_csv(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "empty.csv",
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        """,
    )

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card", "--commit"],
        capsys,
    )
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["raw_row_count"] == 0
    assert payload["data"]["inserted"] == 0
    assert payload["data"]["errors"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
    assert txn_count == 0


def test_ingest_csv_warnings_reported(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    csv_path = _write_csv(
        tmp_path,
        "warn.csv",
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        02/17/2026,02/17/2026,BAD ROW,BAD,Other,Purchase,,Jordan
        """,
    )

    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card"],
        capsys,
    )
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["warnings"]
    assert payload["data"]["skipped_row_count"] == 1


def test_ingest_csv_cli_report_includes_warnings(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    csv_path = _write_bofa_checking_csv(tmp_path, "bofa.csv")

    code = main(
        [
            "ingest",
            "csv",
            "--file",
            str(csv_path),
            "--institution",
            "bofa_checking",
            "--format",
            "cli",
        ]
    )
    output = capsys.readouterr().out

    assert code == 0
    assert "Warnings (1):" in output
    assert "No card ending available for BofA Checking" in output


def test_ingest_batch_dry_run(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    _write_apple_csv(folder, "b.csv")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["saved"] is False
    assert payload["data"]["would_insert"] == 4
    assert "inserted" not in payload["data"]
    assert payload["data"]["skipped_duplicates"] == 0
    assert payload["data"]["errors"] == 0
    assert payload["data"]["files"] == 2
    assert payload["data"]["total_input_tokens"] == 13
    assert payload["data"]["total_output_tokens"] == 7
    assert payload["data"]["total_elapsed_ms"] >= 0
    assert len(payload["data"]["reports"]) == 2

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 0
    assert batch_count == 0


def test_ingest_batch_commit(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    _write_apple_csv(folder, "b.csv")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["inserted"] == 4
    assert payload["data"]["skipped_duplicates"] == 0
    assert payload["data"]["errors"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 4
    assert batch_count == 2


def test_ingest_batch_failure_rolls_back_partial_writes(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a_good.pdf", b"a")
    _write_pdf(folder, "b_bad.pdf", b"b")

    from finance_cli.importers.pdf import import_extracted_statement as _real_import_extracted_statement

    def _import_with_failure(*args, **kwargs):
        file_path = Path(kwargs.get("file_path"))
        report = _real_import_extracted_statement(*args, **kwargs)
        if file_path.name == "b_bad.pdf":
            raise RuntimeError("forced failure after write")
        return report

    monkeypatch.setattr("finance_cli.commands.ingest.import_extracted_statement", _import_with_failure)

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["inserted"] == 2
    assert payload["data"]["errors"] == 1
    assert payload["data"]["ingest_errors"] == 1

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 2
    assert batch_count == 1


def test_ingest_batch_rename_failure_reports_move_error_without_aborting(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")

    real_rename = Path.rename

    def _failing_rename(self: Path, target: Path):
        if self.name == "a.pdf":
            raise OSError("simulated rename failure")
        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", _failing_rename)

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["errors"] == 0
    assert payload["data"]["ingest_errors"] == 0
    assert payload["data"]["move_errors"] == 1
    assert len(payload["data"]["move_error_files"]) == 1
    assert "simulated rename failure" in payload["data"]["move_error_files"][0]["error"]
    assert (folder / "a.pdf").exists()


def test_ingest_batch_rename_failure_rerun_is_idempotent(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")

    real_rename = Path.rename
    state = {"failed_once": False}

    def _flaky_rename(self: Path, target: Path):
        if self.name == "a.pdf" and not state["failed_once"]:
            state["failed_once"] = True
            raise OSError("temporary rename failure")
        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", _flaky_rename)

    first_code, first_payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert first_code == 0
    assert first_payload["status"] == "success"
    assert first_payload["data"]["inserted"] == 2
    assert first_payload["data"]["move_errors"] == 1

    second_code, second_payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert second_code == 0
    assert second_payload["status"] == "success"
    assert second_payload["data"]["inserted"] == 0
    assert second_payload["data"]["errors"] == 0
    assert second_payload["data"]["move_errors"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
    assert txn_count == 2


def test_ingest_batch_rename_collision_reports_error(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    processed_dir = folder / "processed"
    processed_dir.mkdir()
    _write_pdf(processed_dir, "a.pdf", b"existing")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["errors"] == 0
    assert payload["data"]["move_errors"] == 1
    assert "destination already exists" in payload["data"]["move_error_files"][0]["error"]
    assert (folder / "a.pdf").exists()


def test_ingest_batch_mixed_ingest_and_move_errors(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a_good.pdf", b"a")
    _write_pdf(folder, "b_bad.pdf", b"b")
    processed_dir = folder / "processed"
    processed_dir.mkdir()
    _write_pdf(processed_dir, "a_good.pdf", b"existing")

    def _extractor(pdf_path: Path) -> str:
        if pdf_path.name == "b_bad.pdf":
            raise ValueError("broken PDF")
        return "statement text\n" + _BASE_ROWS_TEXT

    ai_stub["extractor"] = _extractor

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["errors"] == 1
    assert payload["data"]["ingest_errors"] == 1
    assert payload["data"]["move_errors"] == 1
    assert any("error" in report for report in payload["data"]["reports"])
    assert any("destination already exists" in item["error"] for item in payload["data"]["move_error_files"])


def test_ingest_batch_csv_only(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_apple_csv(folder, "only.csv")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["errors"] == 0
    assert payload["data"]["files"] == 1
    assert payload["data"]["reports"][0]["institution"] == "apple_card"
    assert ai_stub["calls"] == []


def test_ingest_batch_detects_uppercase_csv_extension(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_apple_csv(folder, "ONLY.CSV")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["errors"] == 0
    assert payload["data"]["files"] == 1
    assert payload["data"]["reports"][0]["institution"] == "apple_card"
    assert ai_stub["calls"] == []


def test_ingest_batch_pdf_only(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    _write_pdf(folder, "b.pdf", b"b")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 4
    assert payload["data"]["errors"] == 0
    assert payload["data"]["files"] == 2
    assert payload["data"]["total_input_tokens"] == 26
    assert payload["data"]["total_output_tokens"] == 14
    assert payload["data"]["total_elapsed_ms"] >= 0
    assert all("provider" in report for report in payload["data"]["reports"])


def test_ingest_batch_reports_the_account_type_ask_and_answers_it(tmp_path: Path, monkeypatch, capsys) -> None:
    from finance_cli.commands import ingest
    from finance_cli.importers import _account_type_unknown

    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    seen: list[str | None] = []

    def fake_process(conn, *, file_path, account_type=None, **kwargs):
        seen.append(account_type)
        if account_type is None:
            raise _account_type_unknown("Acme", None)
        return {"data": {"file": str(file_path), "inserted": 1}}

    monkeypatch.setattr(ingest, "_process_statement_file", fake_process)

    _, asked = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    report = asked["data"]["reports"][0]
    assert report["error_code"] == "account_type_unknown"
    assert "--account-type" in report["next_steps"][0]
    assert report["context"]["choices"] == ["checking", "savings", "credit_card"]

    _, answered = _run_cli(["ingest", "batch", "--dir", str(folder), "--account-type", "checking"], capsys)
    assert answered["data"]["errors"] == 0
    assert seen == [None, "checking"]


def test_ingest_batch_unknown_csv_isolated(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "good.pdf", b"a")
    _write_csv(
        folder,
        "unknown.csv",
        """
        date,description,amount
        2026-02-18,Unknown Merchant,-10.00
        """,
    )

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["errors"] == 1
    assert len(payload["data"]["reports"]) == 2
    assert any("error" in report for report in payload["data"]["reports"])
    assert any("provider" in report for report in payload["data"]["reports"])


def test_ingest_batch_cli_report_includes_warnings(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_bofa_checking_csv(folder, "stmt.csv")

    code = main(
        [
            "ingest",
            "batch",
            "--dir",
            str(folder),
            "--format",
            "cli",
        ]
    )
    output = capsys.readouterr().out

    assert code == 0
    assert "stmt.csv: would_insert=1" in output
    assert "WARNING: No card ending available for BofA Checking" in output


def test_ingest_batch_empty_dir(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "empty"
    folder.mkdir()

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 1
    assert payload["status"] == "error"
    assert "No PDF or CSV files found" in payload["error"]


def test_ingest_batch_dir_not_found(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)

    code, payload = _run_cli(["ingest", "batch", "--dir", str(tmp_path / "missing")], capsys)
    assert code == 1
    assert payload["status"] == "error"
    assert "Directory not found" in payload["error"]


def test_ingest_batch_csv_only_bad_ai_config(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          confidence_warn: nope
        """,
    )
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_apple_csv(folder, "only.csv")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["errors"] == 0
    assert ai_stub["calls"] == []


def test_ingest_batch_mixed_bad_ai_config(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          confidence_warn: nope
        """,
    )
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a.pdf", b"a")
    _write_apple_csv(folder, "b.csv")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["errors"] == 1
    assert any("Invalid ai_parser.confidence_warn" in str(report.get("error", "")) for report in payload["data"]["reports"])
    assert any(report.get("institution") == "apple_card" for report in payload["data"]["reports"])


def test_ingest_batch_commit_idempotent_csv_only(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_apple_csv(folder, "only.csv")

    first_code, first_payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert first_code == 0
    assert first_payload["status"] == "success"
    assert first_payload["data"]["inserted"] == 2
    assert first_payload["data"]["skipped_duplicates"] == 0

    # Files moved to processed/ after first commit; copy back for idempotency test
    import shutil
    for f in (folder / "processed").iterdir():
        shutil.copy2(f, folder / f.name)

    second_code, second_payload = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert second_code == 0
    assert second_payload["status"] == "success"
    assert second_payload["data"]["inserted"] == 0
    assert second_payload["data"]["skipped_duplicates"] == 2
    assert second_payload["data"]["errors"] == 0

    with connect(db_path) as conn:
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]
    assert txn_count == 2
    assert batch_count == 1


def test_ingest_batch_csv_only_bad_extractors_config(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        extractors:
          default_backend: not-real
        ai_parser:
          provider: openai
        """,
    )
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_apple_csv(folder, "only.csv")

    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["would_insert"] == 2
    assert payload["data"]["errors"] == 0
    assert ai_stub["calls"] == []


def test_ingest_statement_require_reconciled_rejects_no_totals_for_non_ai(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2025-01-03",
                "description": "COFFEE SHOP",
                "amount_cents": -1000,
                "card_ending": "1234",
                "source": "Citi",
            }
        ],
        statement_total_cents=None,
        extracted_total_cents=-1000,
        reconciled=False,
        warnings=[],
    )

    class _FakeExtractor:
        name = "bsc"

        def extract(self, _path: Path, _options):
            return ExtractorOutput(
                result=extracted,
                meta=ExtractorMeta(
                    backend="bsc",
                    bank_parser_label="bsc:api",
                    provider="bsc",
                    model_version="api-v1",
                    reconcile_status="no_totals",
                ),
            )

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _FakeExtractor())

    code, payload = _run_cli(
        [
            "ingest",
            "statement",
            "--file",
            str(pdf_path),
            "--backend",
            "bsc",
            "--institution",
            "Citi",
            "--require-reconciled",
        ],
        capsys,
    )
    assert code == 1
    assert payload["status"] == "error"
    assert "reconciliation status is 'no_totals'" in payload["error"]


def test_ingest_statement_backend_resolution_cli_overrides_rules(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        extractors:
          default_backend: bsc
        ai_parser:
          provider: openai
          model: gpt-from-rules
        """,
    )
    pdf_path = _write_pdf(tmp_path)

    code, payload = _run_cli(
        [
            "ingest",
            "statement",
            "--file",
            str(pdf_path),
            "--backend",
            "ai",
        ],
        capsys,
    )
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["backend"] == "ai"
    assert payload["data"]["provider"] == "openai"


# ── Statement tie-out wiring (I4) ─────────────────────────────────────────────


def _roll_text(ending: str = "970.00") -> str:
    return (
        "Account Summary\n"
        "Beginning Balance $1,000.00\n"
        f"Ending Balance ${ending}\n"
        "01/03 COFFEE SHOP -10.00\n"
        "01/05 BOOK STORE -20.00\n"
    )


def _roll_payload(*, new_balance: float = 970.00, period_end: str = "2025-01-31") -> dict[str, Any]:
    payload = _base_payload()
    # A bank statement (its balance rolls down with spending): the model states checking.
    payload["statement"]["account_type"] = "checking"
    payload["statement"]["new_balance"] = new_balance
    payload["statement"]["statement_period_end"] = period_end
    return payload


def test_ingest_statement_require_reconciled_passes_when_balance_roll_ties(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: _roll_text()
    ai_stub["response"] = _roll_payload()

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--require-reconciled"],
        capsys,
    )
    assert code == 0
    assert result["status"] == "success"
    assert result["data"]["reconcile_status"] == "matched"
    assert result["data"]["reconciled"] is True
    assert result["data"]["tieout"]["method"] == "printed_summary"
    assert result["data"]["tieout"]["delta_cents"] == 0
    assert result["data"]["opening_balance_cents"] == 100000


def test_ingest_statement_require_reconciled_fails_on_doctored_row_naming_delta_and_next_step(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    payload = _roll_payload()
    payload["transactions"][0]["amount"] = -20.00  # doctored: the statement prints -10.00, not this row
    ai_stub["extractor"] = lambda _path: _roll_text()
    ai_stub["response"] = payload

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--require-reconciled"],
        capsys,
    )
    assert code == 1
    assert result["status"] == "error"
    assert "reconciliation status is 'mismatch'" in result["error"]
    # The doctored row is not the statement's: the roll leaves it out, and the printed row it replaced is missing.
    assert "delta_cents=-1000" in result["error"]
    assert "next_step:" in result["error"]
    assert "Ending Balance" in result["error"]


def test_ingest_statement_require_reconciled_no_totals_names_delta_and_next_step(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--require-reconciled"],
        capsys,
    )
    assert code == 1
    assert "reconciliation status is 'no_totals'" in result["error"]
    assert "delta_cents=None" in result["error"]
    assert "next_step:" in result["error"]


def test_ingest_statement_default_policy_warns_in_preview_and_blocks_mismatch_at_commit(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: _roll_text(ending="960.00")
    ai_stub["response"] = _roll_payload(new_balance=960.00)

    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert preview["data"]["reconcile_status"] == "mismatch"
    totals = preview["data"]["totals"]
    assert totals["on_import"] == "needs_confirmation" and totals["can_import_unreconciled"] is True
    assert (totals["opening_cents"], totals["closing_cents"], totals["rows_net_cents"]) == (100000, 96000, -3000)
    assert totals["delta_cents"] == -1000
    assert "delta_cents=-1000" in totals["message"] and "next_step" in totals["message"]

    code, committed = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 1
    assert committed["status"] == "error"
    assert "reconciliation status is 'mismatch'" in committed["error"]
    assert "delta_cents=-1000" in committed["error"]
    assert pdf_path.exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"] == 0
        assert conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"] == 0


def test_ingest_statement_tool_surface_states_mismatch_without_cli_flags(
    tmp_path: Path, monkeypatch, ai_stub
) -> None:
    # Chat reaches the import through the MCP tool, which has no override flag: the
    # blocked commit must state the dollar gap and a remedy chat can act on.
    from finance_cli import mcp_server

    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: _roll_text(ending="960.00")
    ai_stub["response"] = _roll_payload(new_balance=960.00)
    monkeypatch.setattr(mcp_server, "_validate_upload_path", lambda file: Path(file))

    result = mcp_server.ingest_statement(file=str(pdf_path), commit=True)

    assert result["status"] == "error"
    message = result["error"]
    assert "off by $10.00" in message
    assert "--" not in message
    assert "rules.yaml" not in message and "reconcile_policy" not in message
    assert "re-run the import with a different model" in message
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"] == 0


def test_ingest_statement_allow_mismatch_requires_reason_and_records_it(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: _roll_text(ending="960.00")
    ai_stub["response"] = _roll_payload(new_balance=960.00)

    code, missing = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--allow-mismatch"], capsys
    )
    assert code == 1
    assert "--allow-mismatch requires a non-empty --reason" in missing["error"]

    code, placeholder = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--allow-mismatch", "--reason", "..."],
        capsys,
    )
    assert code == 1
    assert "--allow-mismatch requires a non-empty --reason" in placeholder["error"]

    code, committed = _run_cli(
        [
            "ingest", "statement", "--file", str(pdf_path), "--commit",
            "--allow-mismatch", "--reason", "statement lacks standard roll",
        ],
        capsys,
    )
    assert code == 0, committed
    assert committed["data"]["reconcile_status"] == "mismatch"
    assert committed["data"]["tieout"]["allow_mismatch_reason"] == "statement lacks standard roll"
    with connect(db_path) as conn:
        row = conn.execute("SELECT reconcile_status, tieout_json FROM import_batches").fetchone()
    assert row["reconcile_status"] == "mismatch"
    assert json.loads(row["tieout_json"])["allow_mismatch_reason"] == "statement lacks standard roll"

    # --require-reconciled still requires matched even with --allow-mismatch (another statement: the same
    # file would be answered as already imported before any extraction).
    pdf2 = _write_pdf(tmp_path, name="stmt2.pdf", content=b"another statement")
    code, rejected = _run_cli(
        [
            "ingest", "statement", "--file", str(pdf2), "--commit",
            "--require-reconciled", "--allow-mismatch", "--reason", "checked manually",
        ],
        capsys,
    )
    assert code == 1
    assert "reconciliation status is 'mismatch'" in rejected["error"]


def test_ingest_batch_and_folder_allow_mismatch_policy(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    _setup_db(tmp_path, monkeypatch)
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, name="a.pdf")
    ai_stub["extractor"] = lambda _path: _roll_text(ending="960.00")
    ai_stub["response"] = _roll_payload(new_balance=960.00)

    # Batch without the hatch: mismatch is recorded as a per-file failure.
    code, blocked = _run_cli(["ingest", "batch", "--dir", str(folder), "--commit"], capsys)
    assert code == 0
    assert blocked["data"]["errors"] == 1
    assert "--allow-mismatch" in blocked["data"]["reports"][0]["error"]
    assert "ingest tieout" not in blocked["data"]["reports"][0]["error"]
    assert "omit --require-reconciled" not in blocked["data"]["reports"][0]["error"]

    code, committed = _run_cli(
        [
            "ingest", "batch", "--dir", str(folder), "--commit",
            "--allow-mismatch", "--reason", "reviewed roll manually",
        ],
        capsys,
    )
    assert code == 0, committed
    assert committed["data"]["errors"] == 0
    assert committed["data"]["reports"][0]["tieout"]["allow_mismatch_reason"] == "reviewed roll manually"

    # Folder mode (--dir on ingest statement) follows the same policy.
    folder2 = tmp_path / "inbox2"
    folder2.mkdir()
    _write_pdf(folder2, name="b.pdf")
    code, folder_result = _run_cli(
        [
            "ingest", "statement", "--dir", str(folder2), "--commit",
            "--allow-mismatch", "--reason", "reviewed roll manually",
        ],
        capsys,
    )
    assert code == 0, folder_result
    assert folder_result["data"]["errors"] == 0

def test_ingest_statement_account_id_reties_out_credit_card(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type, is_active, created_at, updated_at, is_business) "
            "VALUES ('acct-card', 'Citi', 'credit_card', 1, '2025-01-01', '2025-01-01', 0)"
        )
        conn.commit()
    pdf_path = _write_pdf(tmp_path)
    card_text = (
        "Previous Balance $1,000.00\n"
        "Purchases $700.00\n"
        "New Balance $1,500.00\n"
        "01/03 PURCHASE 700.00\n"
        "01/05 PAYMENT -200.00\n"
    )
    extracted = ExtractResult(
        transactions=[
            {"date": "2025-01-03", "description": "PURCHASE", "amount_cents": -70_000, "card_ending": "1234", "source": "Citi"},
            {"date": "2025-01-05", "description": "PAYMENT", "amount_cents": 20_000, "card_ending": "1234", "source": "Citi"},
        ],
        statement_total_cents=None,
        extracted_total_cents=-50_000,
        reconciled=False,
        warnings=[],
        statement_account_type=None,
        tieout={"status": "mismatch", "kind": None, "delta_cents": 100000},
        reconcile_status="mismatch",
    )

    class _FakeExtractor:
        name = "bsc"

        def extract(self, _path: Path, options):
            apply_pdf_text_tieout(
                extracted,
                card_text,
                kind=options.account_type_hint or ("credit_card" if extracted.statement_card_ending else None),
                tolerance_cents=options.tieout_tolerance_cents or 0,
                labels=options.summary_labels,
            )
            return ExtractorOutput(
                result=extracted,
                meta=ExtractorMeta(
                    backend="bsc",
                    bank_parser_label="bsc:api",
                    provider="bsc",
                    model_version="api-v1",
                    reconcile_status=extracted.reconcile_status or "no_totals",
                    content_text=card_text,
                ),
            )

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _FakeExtractor())

    code, payload = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--backend", "bsc", "--account-id", "acct-card"],
        capsys,
    )
    assert code == 0, payload
    assert payload["data"]["reconcile_status"] == "matched"
    assert payload["data"]["tieout"]["kind"] == "credit_card"
    assert payload["data"]["tieout"]["delta_cents"] == 0

def _insert_account(db_path: Path, account_id: str, account_type: str) -> None:
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type, is_active, created_at, updated_at, is_business) "
            "VALUES (?, 'Citi', ?, 1, '2025-01-01', '2025-01-01', 0)",
            (account_id, account_type),
        )
        conn.commit()


def _hint_payload(*, closing: float) -> dict[str, Any]:
    payload = _base_payload()
    payload["statement"]["account_type"] = None
    payload["statement"]["opening_balance"] = 1000.00
    payload["statement"]["closing_balance"] = closing
    payload["statement"]["new_balance"] = closing
    payload["transactions"] = [
        {
            "date": "2025-01-03",
            "description": "PAYROLL",
            "amount": 500.00,
            "card_ending": "1234",
            "transaction_id": None,
            "confidence": 0.95,
            "evidence": None,
        },
        {
            "date": "2025-01-05",
            "description": "RENT",
            "amount": -200.00,
            "card_ending": "1234",
            "transaction_id": None,
            "confidence": 0.95,
            "evidence": None,
        },
    ]
    return payload


def test_ingest_statement_account_id_preserves_model_verified_match(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    _insert_account(db_path, "acct-chk", "checking")
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: (
        "Previous Balance\n$1,000.00\n"
        "Deposits and other additions\n$500.00\n"
        "New Balance\n$1,300.00\n"
        "01/03 PAYROLL 500.00\n"
        "01/05 RENT -200.00\n"
    )
    ai_stub["response"] = _hint_payload(closing=1300.00)
    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--account-id", "acct-chk", "--require-reconciled"],
        capsys,
    )
    assert code == 0, result
    assert result["data"]["reconcile_status"] == "matched"
    assert result["data"]["tieout"]["method"] == "model_verified"
    assert result["data"]["tieout"]["kind"] == "checking"


def test_ingest_statement_account_id_preserves_conflict_mismatch(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    _insert_account(db_path, "acct-chk", "checking")
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: (
        "Beginning Balance $1,000.00\n"
        "Ending Balance $1,300.00\n"
        "Reference amount $1,250.00\n"
        "01/03 PAYROLL 500.00\n"
        "01/05 RENT -200.00\n"
    )
    ai_stub["response"] = _hint_payload(closing=1250.00)
    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--account-id", "acct-chk", "--commit"],
        capsys,
    )
    assert code == 1, result
    assert result["status"] == "error"
    assert "mismatch" in result["error"]


def test_ingest_statement_default_policy_no_totals_warns_and_commits(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert preview["data"]["reconcile_status"] == "no_totals"
    assert preview["data"]["totals"]["on_import"] == "imports"
    message = preview["data"]["totals"]["message"]
    assert "'no_totals'" in message and "next_step" in message

    code, committed = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 0
    assert committed["data"]["reconcile_status"] == "no_totals"
    with connect(db_path) as conn:
        row = conn.execute("SELECT reconcile_status FROM import_batches").fetchone()
    assert row["reconcile_status"] == "no_totals"


def test_ingest_statement_reconcile_policy_off_allows_mismatch_commit(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          model: gpt-4o-mini
          reconcile_policy: off
        """,
    )
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: _roll_text(ending="960.00")
    ai_stub["response"] = _roll_payload(new_balance=960.00)

    code, committed = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 0, committed
    assert committed["data"]["reconcile_status"] == "mismatch"
    assert committed["data"]["totals"]["message"] is None
    with connect(db_path) as conn:
        row = conn.execute("SELECT reconcile_status FROM import_batches").fetchone()
    assert row["reconcile_status"] == "mismatch"


def test_ingest_statement_reconcile_policy_require_rejects_no_totals_in_preview(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          model: gpt-4o-mini
          reconcile_policy: require
        """,
    )
    pdf_path = _write_pdf(tmp_path)

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 1
    assert "reconciliation status is 'no_totals'" in result["error"]
    assert "ai_parser.reconcile_policy=require" in result["error"]


def test_ingest_statement_invalid_reconcile_policy_rejected(tmp_path: Path, monkeypatch, capsys) -> None:
    _setup_db(tmp_path, monkeypatch)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          reconcile_policy: sometimes
        """,
    )
    pdf_path = _write_pdf(tmp_path)

    code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 1
    assert "Invalid ai_parser.reconcile_policy" in result["error"]


def test_ingest_statement_commit_persists_tieout_on_import_batch(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    ai_stub["extractor"] = lambda _path: _roll_text()
    ai_stub["response"] = _roll_payload()

    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--require-reconciled"],
        capsys,
    )
    assert code == 0
    assert result["data"]["reconcile_status"] == "matched"

    with connect(db_path) as conn:
        batch = conn.execute(
            """
            SELECT reconcile_status, opening_balance_cents, new_balance_cents, tieout_method,
                   tieout_json, account_id, section_key
              FROM import_batches
            """
        ).fetchone()
        account_id = conn.execute("SELECT id FROM accounts").fetchone()["id"]

    assert batch["reconcile_status"] == "matched"
    assert batch["opening_balance_cents"] == 100000
    assert batch["new_balance_cents"] == 97000
    assert batch["tieout_method"] == "printed_summary"
    assert json.loads(batch["tieout_json"])["status"] == "matched"
    assert batch["account_id"] == account_id
    assert batch["section_key"] is None


def test_ingest_statement_older_statement_does_not_overwrite_current_balance(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)

    def _commit_statement(name: str, *, period_end: str, new_balance: float) -> None:
        pdf_path = _write_pdf(tmp_path, name, content=name.encode("utf-8"))
        ai_stub["extractor"] = lambda _path, _name=name: f"statement text {_name}\n" + _BASE_ROWS_TEXT
        ai_stub["response"] = _roll_payload(new_balance=new_balance, period_end=period_end)
        code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
        assert code == 0, result
        assert result["data"]["inserted"] > 0

    _commit_statement("feb.pdf", period_end="2025-02-28", new_balance=500.00)
    _commit_statement("jan.pdf", period_end="2025-01-31", new_balance=300.00)

    with connect(db_path) as conn:
        account = conn.execute("SELECT id, balance_current_cents FROM accounts").fetchone()
        snapshots = conn.execute(
            "SELECT snapshot_date, balance_current_cents FROM balance_snapshots WHERE account_id = ? "
            "ORDER BY snapshot_date",
            (account["id"],),
        ).fetchall()

    assert account["balance_current_cents"] == 50000
    assert [(row["snapshot_date"], row["balance_current_cents"]) for row in snapshots] == [
        ("2025-01-31", 30000),
        ("2025-02-28", 50000),
    ]


def test_ingest_statement_newer_statement_updates_current_balance(
    tmp_path: Path,
    monkeypatch,
    capsys,
    ai_stub,
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)

    def _commit_statement(name: str, *, period_end: str, new_balance: float) -> None:
        pdf_path = _write_pdf(tmp_path, name, content=name.encode("utf-8"))
        ai_stub["extractor"] = lambda _path, _name=name: f"statement text {_name}\n" + _BASE_ROWS_TEXT
        ai_stub["response"] = _roll_payload(new_balance=new_balance, period_end=period_end)
        code, result = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
        assert code == 0, result

    _commit_statement("jan.pdf", period_end="2025-01-31", new_balance=300.00)
    _commit_statement("feb.pdf", period_end="2025-02-28", new_balance=500.00)

    with connect(db_path) as conn:
        balance = conn.execute("SELECT balance_current_cents FROM accounts").fetchone()["balance_current_cents"]
    assert balance == 50000


def _runtime_args():
    from types import SimpleNamespace

    return SimpleNamespace(provider=None, model=None, api_key=None, max_tokens=None)


def test_provider_auto_picks_first_keyed(tmp_path: Path, monkeypatch) -> None:
    from finance_cli.commands.ingest import _resolve_ai_runtime_config_with_source
    from finance_cli.user_rules import invalidate_rules_cache, load_rules

    rules_path = _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: auto
          profile: transcription
        """,
    )
    monkeypatch.setenv("ANTHROPIC_API_KEY", "claude-key")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-key")
    invalidate_rules_cache()
    rules = load_rules(rules_path)
    provider, model, *_rest, config_source = _resolve_ai_runtime_config_with_source(_runtime_args(), rules)
    assert (provider, model) == ("openai", "gpt-6-luna")
    assert config_source == "auto"

    # Only Anthropic keyed: openai is skipped and claude-haiku-5-5 runner-up is chosen.
    monkeypatch.delenv("OPENAI_API_KEY")
    provider, model, *_rest, config_source = _resolve_ai_runtime_config_with_source(_runtime_args(), rules)
    assert (provider, model) == ("claude", "claude-haiku-5-5")
    assert config_source == "auto"

def test_provider_auto_skips_egress_disallowed(tmp_path: Path, monkeypatch) -> None:
    from finance_cli.commands.ingest import _resolve_ai_runtime_config_with_source
    from finance_cli.user_rules import invalidate_rules_cache, load_rules

    rules_path = _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: auto
          profile: transcription
        egress:
          allowed_providers: ["claude"]
        """,
    )
    monkeypatch.setenv("ANTHROPIC_API_KEY", "claude-key")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-key")
    invalidate_rules_cache()
    rules = load_rules(rules_path)
    assert rules.egress.get("allowed_providers") == ["claude"]
    provider, model, *_rest, config_source = _resolve_ai_runtime_config_with_source(_runtime_args(), rules)
    assert (provider, model) == ("claude", "claude-haiku-5-5")
    assert config_source == "auto"

def test_legacy_gpt_4_1_template_rules_upgrade_to_catalog_default(tmp_path: Path, monkeypatch) -> None:
    from finance_cli.commands.ingest import _resolve_ai_runtime_config_with_source
    from finance_cli.user_rules import invalidate_rules_cache, load_rules

    rules_path = _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          model: gpt-4.1
        """,
    )
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "openai-key")
    invalidate_rules_cache()
    rules = load_rules(rules_path)
    assert rules.ai_parser["provider"] == "auto"
    assert rules.ai_parser["profile"] == "transcription"
    assert "model" not in rules.ai_parser
    assert rules.ai_parser["_legacy_template_upgraded"] is True
    provider, model, *_rest, config_source = _resolve_ai_runtime_config_with_source(_runtime_args(), rules)
    assert (provider, model) == ("openai", "gpt-6-luna")
    assert config_source == "auto"

def test_ingest_statement_model_without_provider_uses_overlay_prefix(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    _setup_db(tmp_path, monkeypatch)
    code, preview = _run_cli(
        ["ingest", "models", "add", "--provider", "openai", "--prefix", "gpt-7"],
        capsys,
    )
    assert code == 0, preview
    plan_hash = preview["data"]["plan_hash"]
    code, committed = _run_cli(
        [
            "ingest", "models", "add", "--provider", "openai", "--prefix", "gpt-7",
            "--commit", "--reason", "add gpt-7 for test", "--expect-plan", plan_hash,
        ],
        capsys,
    )
    assert code == 0, committed
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: auto
          profile: transcription
        ai_categorizer:
          provider: openai
        """,
    )
    pdf_path = _write_pdf(tmp_path)
    code, result = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--model", "gpt-7-preview"],
        capsys,
    )
    assert code == 0, result
    assert result["data"]["provider"] == "openai"
    assert result["data"]["model"] == "gpt-7-preview"
    assert ai_stub["calls"][0]["provider"] == "openai"
    assert ai_stub["calls"][0]["model"] == "gpt-7-preview"


@pytest.mark.parametrize("cover,disclosure", [(True, False), (False, True), (True, True)])
def test_single_ledger_pdf_keeps_whole_file_dedupe_keys(
    tmp_path: Path, monkeypatch, capsys, cover: bool, disclosure: bool
) -> None:
    import hashlib

    db_path = _setup_db(tmp_path, monkeypatch)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
            "VALUES ('acct-checking', 'Test Bank', 'Checking', 'checking', '5678')"
        )
        conn.commit()
    pages = ["Account Summary\nStatement overview"] if cover else []
    pages.append("Checking Account ending 5678\n01/03/2025 COFFEE SHOP -10.00")
    if disclosure:
        pages.append("Disclosures\nTerms and conditions apply")
    pdf_path = _write_text_pdf(tmp_path / "single.pdf", pages)
    args = [
        "ingest", "statement", "--file", str(pdf_path),
        "--account-id", "acct-checking", "--commit",
    ]

    code, first = _run_cli(args, capsys)
    assert code == 0, first
    assert first["data"]["inserted"] == 2
    (pdf_path.parent / "processed" / pdf_path.name).rename(pdf_path)
    file_hash = hashlib.sha256(pdf_path.read_bytes()).hexdigest()
    with connect(db_path) as conn:
        batch = conn.execute("SELECT section_key, section_pages FROM import_batches").fetchone()
        assert batch["section_key"] is None
        assert batch["section_pages"] is None
        keys = {
            row["dedupe_key"] for row in conn.execute("SELECT dedupe_key FROM transactions")
        }
        assert keys == {f"pdf:ai:{file_hash}:0", f"pdf:ai:{file_hash}:1"}

    code, duplicate = _run_cli(args, capsys)
    assert code == 0, duplicate
    assert duplicate["data"]["already_imported"] is True
    assert duplicate["data"]["inserted"] == 0
    code, replaced = _run_cli([*args, "--replace"], capsys)
    assert code == 0, replaced
    assert replaced["data"]["inserted"] == 2
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 1
        assert {
            row["dedupe_key"] for row in conn.execute("SELECT dedupe_key FROM transactions")
        } == keys


@pytest.mark.parametrize("sections_spec", ["all", "2"])
def test_whole_file_then_explicit_section_reimport_and_replace(
    tmp_path: Path, monkeypatch, capsys, sections_spec: str
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
            "VALUES ('acct-checking', 'Test Bank', 'Checking', 'checking', '5678')"
        )
        conn.commit()
    pdf_path = _write_text_pdf(tmp_path / "single.pdf", [
        "Account Summary\nStatement overview",
        "Checking Account ending 5678\n01/03/2025 COFFEE SHOP -10.00",
        "Disclosures\nTerms and conditions apply",
    ])
    whole_args = [
        "ingest", "statement", "--file", str(pdf_path),
        "--account-id", "acct-checking", "--commit",
    ]
    code, first = _run_cli(whole_args, capsys)
    assert code == 0, first
    assert first["data"]["inserted"] == 2
    (pdf_path.parent / "processed" / pdf_path.name).rename(pdf_path)
    section_args = [
        "ingest", "statement", "--file", str(pdf_path), "--sections", sections_spec, "--commit",
    ]
    code, duplicate = _run_cli(section_args, capsys)
    assert code == 0, duplicate
    assert duplicate["data"]["inserted"] == 0
    assert duplicate["data"]["section_reports"][0]["already_imported"] is True

    code, replaced = _run_cli([*section_args, "--replace"], capsys)
    assert code == 0, replaced
    assert replaced["data"]["inserted"] == 2
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 2
        batches = conn.execute("SELECT section_key, section_pages FROM import_batches").fetchall()
        assert len(batches) == 1
        assert batches[0]["section_key"] == "p2"
        assert json.loads(batches[0]["section_pages"]) == [2]

    code, whole_duplicate = _run_cli(whole_args, capsys)
    assert code == 0, whole_duplicate
    assert whole_duplicate["data"]["inserted"] == 0
    assert whole_duplicate["data"]["already_imported"] is True
    code, whole_replaced = _run_cli([*whole_args, "--replace"], capsys)
    assert code == 0, whole_replaced
    assert whole_replaced["data"]["inserted"] == 2
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 1
        assert conn.execute("SELECT section_key FROM import_batches").fetchone()[0] is None


@pytest.mark.parametrize("batch", [False, True])
def test_real_pdf_without_numeric_ledger_dates_uses_whole_extractor(
    tmp_path: Path, monkeypatch, capsys, ai_stub, batch: bool
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    pdf_path = _write_text_pdf(inbox / "month-name.pdf", [
        "Credit Card Account ending 1234\nJan 05 COFFEE SHOP 10.00 CR",
    ])
    args = (
        ["ingest", "batch", "--dir", str(inbox), "--commit"]
        if batch else
        ["ingest", "statement", "--file", str(pdf_path), "--commit"]
    )
    code, result = _run_cli(args, capsys)
    assert code == 0, result
    assert result["data"]["inserted"] == 2
    assert len(ai_stub["calls"]) == 1
    if batch:
        assert (inbox / "processed" / pdf_path.name).exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 2
        assert conn.execute("SELECT section_key FROM import_batches").fetchone()[0] is None


def test_explicit_sectioning_without_ledger_rows_does_not_report_empty_success(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_text_pdf(tmp_path / "month-name.pdf", [
        "Credit Card Account ending 1234\nJan 05 COFFEE SHOP 10.00 CR",
    ])
    code, result = _run_cli([
        "ingest", "statement", "--file", str(pdf_path), "--sections", "all", "--commit",
    ], capsys)
    assert code == 1
    assert "No ledger sections detected" in result["error"]
    assert ai_stub["calls"] == []
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0


def test_legacy_ordinal_pdf_batches_match_source_pages_and_replace_only_that_section(
    tmp_path: Path, monkeypatch
) -> None:
    from finance_cli.importers.pdf import import_extracted_statement

    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_text_pdf(tmp_path / "combined.pdf", [
        "Account Summary",
        "Checking Account ending 1234\n01/03/2025 COFFEE SHOP -10.00",
        "Savings Account ending 5678\n01/05/2025 INTEREST CREDIT 5.00",
    ])
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type) "
            "VALUES ('acct-checking', 'Test Bank', 'checking'), "
            "('acct-savings', 'Test Bank', 'savings')"
        )
        conn.commit()
        for key, page, account_id in [
            ("s2", 2, "acct-checking"), ("s3", 3, "acct-savings"),
        ]:
            extracted = ExtractResult(
                transactions=[{
                    "date": "2025-01-03", "description": f"PAGE {page}", "amount_cents": -1000,
                }],
                extracted_total_cents=-1000, reconciled=False, warnings=[],
                section_key=key, section_pages=[page],
            )
            report = import_extracted_statement(
                conn, extracted, pdf_path, "ai:fake-model", account_id=account_id,
                content_text=f"ledger page {page}",
            )
            assert report["inserted"] == 1
            # Seed the pre-fix persisted format; new imports canonicalize keys.
            conn.execute(
                "UPDATE import_batches SET section_key = ? WHERE account_id = ?",
                (key, account_id),
            )
            conn.execute(
                "UPDATE transactions SET dedupe_key = REPLACE(dedupe_key, ?, ?) WHERE account_id = ?",
                (f":p{page}:", f":{key}:", account_id),
            )
            conn.commit()

        extracted.section_key = "p3"
        duplicate = import_extracted_statement(
            conn, extracted, pdf_path, "ai:fake-model", account_id="acct-savings",
            content_text="ledger page 3",
        )
        assert duplicate["already_imported"] is True
        assert duplicate["inserted"] == 0
        extracted.transactions[0]["amount_cents"] = -2000
        extracted.extracted_total_cents = -2000
        replaced = import_extracted_statement(
            conn, extracted, pdf_path, "ai:fake-model", account_id="acct-savings",
            content_text="ledger page 3", replace_existing_hash=True,
        )
        assert replaced["inserted"] == 1
        rows = conn.execute(
            "SELECT account_id, amount_cents, dedupe_key FROM transactions ORDER BY account_id"
        ).fetchall()
        assert len(rows) == 2
        assert rows[0]["account_id"] == "acct-checking"
        assert rows[0]["amount_cents"] == -1000
        assert ":s2:" in rows[0]["dedupe_key"]
        assert rows[1]["account_id"] == "acct-savings"
        assert rows[1]["amount_cents"] == -2000
        assert ":p3:" in rows[1]["dedupe_key"]
        assert {
            row["section_key"] for row in conn.execute("SELECT section_key FROM import_batches")
        } == {"s2", "p3"}


def test_statement_ending_from_text_layer_reaches_existing_account_when_model_omits_it(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    """A model reply without the card ending still lands in the account the statement names."""
    db_path = _setup_db(tmp_path, monkeypatch)
    registry = tmp_path / "institution_names.json"
    registry.write_text(json.dumps({"canonical_names": {"northwind bank": "Northwind Bank"}}), encoding="utf-8")
    monkeypatch.setenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", str(registry))
    page = textwrap.dedent(
        """
        Institution: Northwind Bank
        Account Ending: 4401
        Statement Period: 2025-01-01 to 2025-01-31
        Opening Balance: 4500.00
        Closing Balance: 4436.00
        2025-01-05 SYNTHETIC GROCER -64.00
        """
    ).strip()
    pdf_path = _write_text_pdf(tmp_path / "northwind.pdf", [page])
    ai_stub["extractor"] = lambda _path: page
    ai_stub["response"] = {
        "statement": {
            "institution": "Northwind Bank", "account_label": None, "card_ending": None,
            "account_type": "checking", "statement_period_start": "2025-01-01",
            "statement_period_end": "2025-01-31", "opening_balance": 4500.00,
            "closing_balance": 4436.00, "new_balance": 4436.00, "currency": "USD",
        },
        "transactions": [{
            "date": "2025-01-05", "description": "SYNTHETIC GROCER", "amount": -64.00,
            "card_ending": None, "transaction_id": None, "confidence": 0.95, "evidence": None,
        }],
        "extraction_meta": {"model": "fake-model", "prompt_version": "v1", "notes": None,
                            "expected_transaction_count": 1},
    }
    with connect(db_path) as conn:
        conn.execute(
            """INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, is_active)
               VALUES ('manual-northwind', 'Northwind Bank', 'Northwind Business Checking', 'checking', '4401', 1)"""
        )
        conn.commit()

    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)

    assert code == 0, payload
    assert payload["data"]["inserted"] == 1
    with connect(db_path) as conn:
        landed = [row[0] for row in conn.execute("SELECT DISTINCT account_id FROM transactions")]
        visible = [row[0] for row in conn.execute(
            "SELECT id FROM accounts WHERE id NOT IN (SELECT hash_account_id FROM account_aliases)"
        )]
    assert landed == ["manual-northwind"]
    assert visible == ["manual-northwind"]


def _control_payload(rows: int) -> dict[str, Any]:
    """What a model returns for ``broken_tieout_2025_01.pdf`` (opening 1000.00, closing 1200.00, one +100.00
    row printed in two layouts), listing that row ``rows`` times."""
    payload = _base_payload()
    payload["statement"].update(
        institution="Control Test Bank", account_type="checking", card_ending="0001",
        opening_balance=1000.00, closing_balance=1200.00, new_balance=1200.00,
    )
    payload["transactions"] = [
        {"date": "2025-01-10", "description": "SYNTHETIC CONTROL ENTRY", "amount": 100.00, "confidence": 0.95}
        for _ in range(rows)
    ]
    payload["extraction_meta"]["expected_transaction_count"] = rows
    return payload


_CONTROL_TEXT = (
    "Institution: Control Test Bank\nAccount Ending: 0001\nStatement Period: 2025-01-01 to 2025-01-31\n"
    "Opening Balance: 1000.00\nClosing Balance: 1200.00\nTransactions:\n"
    "TXN|2025-01-10|SYNTHETIC CONTROL ENTRY|+100.00\n2025-01-10  SYNTHETIC CONTROL ENTRY  +100.00"
)


def test_a_row_the_model_listed_twice_is_held_and_the_statement_does_not_tie(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    ai_stub["extractor"] = lambda _path: _CONTROL_TEXT
    ai_stub["response"] = _control_payload(rows=2)

    pdf_path = _write_pdf(tmp_path, "control.pdf", b"control")
    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0, preview
    data = preview["data"]
    assert data["reconcile_status"] == "mismatch"
    assert (data["would_insert"], data["rows_not_in_statement"]) == (1, 1)
    assert [row["status"] for row in data["preview_rows"]] == ["not_in_statement", "new"]
    totals = data["totals"]
    assert (totals["opening_cents"], totals["closing_cents"], totals["rows_net_cents"]) == (100000, 120000, 10000)
    assert totals["delta_cents"] == 10000 and totals["on_import"] == "needs_confirmation"
    assert [row["index"] for row in totals["not_in_statement"]] == [1]

    # Saving needs the user's word, and then only the printed row goes in, marked unreconciled.
    code, blocked = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--commit"], capsys)
    assert code == 1 and "reconciliation status is 'mismatch'" in blocked["error"]
    code, committed = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--allow-mismatch", "--reason", "checked it"],
        capsys,
    )
    assert code == 0, committed
    with connect(db_path) as conn:
        assert [row["amount_cents"] for row in conn.execute("SELECT amount_cents FROM transactions")] == [10000]
        assert conn.execute("SELECT reconcile_status FROM import_batches").fetchone()["reconcile_status"] == "mismatch"


def test_kept_rows_not_in_the_statement_import_unverified(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    ai_stub["extractor"] = lambda _path: _CONTROL_TEXT
    ai_stub["response"] = _control_payload(rows=2)
    pdf_path = _write_pdf(tmp_path, "control.pdf", b"control")

    # Kept, the extra row makes the arithmetic work, and the statement is still not verified.
    code, kept = _run_cli(["ingest", "statement", "--file", str(pdf_path), "--keep-unfound-rows"], capsys)
    assert code == 0, kept
    assert kept["data"]["reconcile_status"] == "mismatch"
    assert kept["data"]["tieout"]["method"] == "not_in_statement"
    assert kept["data"]["totals"]["not_in_statement_kept"] is True
    assert [row.get("not_in_statement", False) for row in kept["data"]["preview_rows"]] == [False, True]

    code, committed = _run_cli(
        [
            "ingest", "statement", "--file", str(pdf_path), "--commit", "--keep-unfound-rows",
            "--allow-mismatch", "--reason", "both were real",
        ],
        capsys,
    )
    assert code == 0, committed
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"] == 2


def test_two_identical_rows_the_statement_prints_twice_both_import(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    _setup_db(tmp_path, monkeypatch)
    ai_stub["extractor"] = lambda _path: (
        "Opening Balance: 1000.00\nClosing Balance: 1200.00\n"
        "2025-01-10  SYNTHETIC CONTROL ENTRY  +100.00\n2025-01-10  SYNTHETIC CONTROL ENTRY  +100.00"
    )
    ai_stub["response"] = _control_payload(rows=2)
    code, preview = _run_cli(["ingest", "statement", "--file", str(_write_pdf(tmp_path, "twice.pdf", b"t"))], capsys)
    assert code == 0, preview
    assert preview["data"]["reconcile_status"] == "matched"
    assert (preview["data"]["would_insert"], preview["data"]["rows_not_in_statement"]) == (2, 0)


def _answers_change_per_call(ai_stub, *payloads: dict[str, Any]) -> None:
    """A stand-in model that gives a different reading each time it is asked."""
    answers = iter(payloads)
    ai_stub["response"] = lambda *_args: next(answers)


def test_a_commit_saves_the_rows_of_the_preview_the_user_approved_without_reading_again(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    ai_stub["extractor"] = lambda _path: _CONTROL_TEXT
    # The preview reads the printed row plus one the statement does not print; a second reading would not.
    _answers_change_per_call(ai_stub, _control_payload(rows=2), _control_payload(rows=1))
    pdf_path = _write_pdf(tmp_path, "control.pdf", b"control")

    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0, preview
    plan = preview["data"]["plan_hash"]
    assert plan.startswith("sha256:") and preview["data"]["rows_not_in_statement"] == 1

    # The user ticks "Import it anyway" for the held row and imports anyway: both previewed rows are saved.
    code, committed = _run_cli(
        [
            "ingest", "statement", "--file", str(pdf_path), "--commit", "--expect-plan", plan,
            "--keep-unfound-rows", "--allow-mismatch", "--reason", "Import anyway on the import page",
        ],
        capsys,
    )
    assert code == 0, committed
    assert committed["data"]["dry_run"] is False and committed["data"]["plan_hash"] == plan
    assert len(ai_stub["calls"]) == 1
    with connect(db_path) as conn:
        assert [row["amount_cents"] for row in conn.execute("SELECT amount_cents FROM transactions")] == [10000, 10000]
        batch = conn.execute("SELECT reconcile_status, tieout_json FROM import_batches").fetchone()
    assert batch["reconcile_status"] == "mismatch"
    # The ledger explains itself: the reason is what the approved preview showed.
    assert json.loads(batch["tieout_json"])["allow_mismatch_reason"] == (
        "Import anyway on the import page. The preview the user approved said: the statement says the balance went "
        "from $1,000.00 to $1,200.00; the rows listed take it to $1,100.00, $100.00 away from the statement; "
        "1 row not found in the statement (2025-01-10 SYNTHETIC CONTROL ENTRY $100.00), kept by the user."
    )


def test_a_held_row_the_user_did_not_keep_stays_out_of_the_commit(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    ai_stub["extractor"] = lambda _path: _CONTROL_TEXT
    # A second reading would have three rows; the commit never asks for one.
    _answers_change_per_call(ai_stub, _control_payload(rows=2), _control_payload(rows=3))
    pdf_path = _write_pdf(tmp_path, "control.pdf", b"control")

    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0, preview
    code, committed = _run_cli(
        [
            "ingest", "statement", "--file", str(pdf_path), "--commit", "--expect-plan", preview["data"]["plan_hash"],
            "--allow-mismatch", "--reason", "checked it",
        ],
        capsys,
    )
    assert code == 0, committed
    assert len(ai_stub["calls"]) == 1
    with connect(db_path) as conn:
        assert [row["amount_cents"] for row in conn.execute("SELECT amount_cents FROM transactions")] == [10000]


def test_a_commit_whose_preview_is_gone_saves_nothing_and_previews_again(
    tmp_path: Path, monkeypatch, capsys, ai_stub
) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    _answers_change_per_call(ai_stub, _base_payload(), _base_payload())
    pdf_path = _write_pdf(tmp_path)

    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0, preview
    monkeypatch.setattr("finance_cli.statement_previews.PREVIEW_TTL_SECONDS", -1)
    code, again = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--expect-plan", preview["data"]["plan_hash"]],
        capsys,
    )
    assert code == 1 and again["status"] == "not_saved", again  # a commit that could not save fails
    assert again["data"]["dry_run"] is True and again["data"]["preview_expired"] is True
    assert again["data"]["plan_hash"].startswith("sha256:")
    assert len(ai_stub["calls"]) == 2
    assert pdf_path.exists()
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"] == 0


def test_a_commit_naming_another_preview_saves_nothing(tmp_path: Path, monkeypatch, capsys, ai_stub) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)
    code, preview = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0, preview
    code, again = _run_cli(
        ["ingest", "statement", "--file", str(pdf_path), "--commit", "--expect-plan", "sha256:not-the-preview"],
        capsys,
    )
    assert code == 1 and again["status"] == "not_saved", again
    assert again["data"]["preview_expired"] is True and again["data"]["dry_run"] is True
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"] == 0
