"""`import_extracted_statement` with a file on disk behaves as before the replay inputs were added.

The replay path (`ledger replay-delta`) passes keyword-only `file_hash`/`content_hash`/`batch_columns`;
file-based callers (`ingest statement`, `import_pdf_statement`) never do. These tests check that the two
entry forms produce the same dedupe keys and batch identity, and that a file caller still hashes the file
and refuses a missing one.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.importers.pdf import ExtractResult, import_extracted_statement

_ROWS = [
    {"date": "2025-01-01", "description": "A", "amount_cents": -1000},
    {"date": "2025-01-02", "description": "B", "amount_cents": -2000},
]


def _ledger(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type) VALUES ('acct-1', 'Bank', 'Card', 'credit_card')"
        )
        conn.commit()
    return db_path


def _extracted() -> ExtractResult:
    return ExtractResult(transactions=[dict(r) for r in _ROWS], extracted_total_cents=-3000, reconciled=True, warnings=[])


def test_file_caller_still_hashes_the_file_and_refuses_a_missing_one(tmp_path: Path) -> None:
    db_path = _ledger(tmp_path)
    pdf = tmp_path / "stmt.pdf"
    pdf.write_bytes(b"statement bytes")
    expected_hash = hashlib.sha256(b"statement bytes").hexdigest()
    with connect(db_path) as conn:
        report = import_extracted_statement(conn, _extracted(), pdf, "ai:gpt-4.1", account_id="acct-1", content_text="text")
        keys = [r["dedupe_key"] for r in conn.execute("SELECT dedupe_key FROM transactions ORDER BY dedupe_key")]
        batch = conn.execute("SELECT file_hash_sha256, content_hash_sha256, file_path FROM import_batches").fetchone()
        with pytest.raises(FileNotFoundError):
            import_extracted_statement(conn, _extracted(), tmp_path / "missing.pdf", "ai:gpt-4.1", account_id="acct-1")
    assert report["file_hash"] == expected_hash
    assert keys == [f"pdf:ai:{expected_hash}:0", f"pdf:ai:{expected_hash}:1"]
    assert batch["file_hash_sha256"] == expected_hash
    assert batch["content_hash_sha256"] == hashlib.sha256(b"text").hexdigest()
    assert batch["file_path"] == str(pdf)


def test_replay_form_reproduces_the_file_form_without_the_file(tmp_path: Path) -> None:
    """Same hashes passed explicitly → same keys, same batch identity, and the file form then sees it as imported."""
    db_file = _ledger(tmp_path / "file")
    db_replay = _ledger(tmp_path / "replay")
    pdf = tmp_path / "stmt.pdf"
    pdf.write_bytes(b"statement bytes")
    file_hash = hashlib.sha256(b"statement bytes").hexdigest()
    with connect(db_file) as conn:
        import_extracted_statement(conn, _extracted(), pdf, "ai:gpt-4.1", account_id="acct-1", content_text="text")
        file_keys = [r["dedupe_key"] for r in conn.execute("SELECT dedupe_key FROM transactions ORDER BY dedupe_key")]
        file_batch = dict(conn.execute("SELECT * FROM import_batches").fetchone())
    with connect(db_replay) as conn:
        report = import_extracted_statement(
            conn, _extracted(), tmp_path / "not-on-disk.pdf", "ai:gpt-4.1", account_id="acct-1",
            file_hash=file_hash, content_hash=hashlib.sha256(b"text").hexdigest(),
            batch_columns={"id": "replayed-batch", "created_at": "2026-10-16 02:00:00", "not_a_column": 1},
        )
        replay_keys = [r["dedupe_key"] for r in conn.execute("SELECT dedupe_key FROM transactions ORDER BY dedupe_key")]
        replay_batch = dict(conn.execute("SELECT * FROM import_batches").fetchone())
        # A later file-based import of the same statement is deduped by the replayed batch's hashes.
        again = import_extracted_statement(conn, _extracted(), pdf, "ai:gpt-4.1", account_id="acct-1", content_text="text")
    assert report["inserted"] == 2 and report["file_hash"] == file_hash
    assert replay_keys == file_keys
    assert replay_batch["id"] == "replayed-batch" and replay_batch["created_at"] == "2026-10-16 02:00:00"
    volatile = {"id", "created_at", "file_path"}
    assert {k: v for k, v in replay_batch.items() if k not in volatile} == {k: v for k, v in file_batch.items() if k not in volatile}
    assert again["already_imported"] is True
