from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES

TABLES = ("tax_documents", "tax_document_boxes", "tax_document_lines")

DOC_TYPES = {
    "1099-B", "1099-DIV", "1099-INT", "1099-OID", "1099-MISC", "1099-NEC",
    "1099-K", "1099-R", "1099-SA", "1099-G", "1098", "1098-E", "1098-T",
    "5498", "5498-SA", "W-2", "K-1", "8949-worksheet", "1256-worksheet",
    "fx-worksheet", "composite", "other",
}
STATUSES = {"draft", "verified", "needs_review", "superseded", "rejected", "attested_none"}
EXTRACTION_METHODS = {"recipe", "agent", "manual", "attestation"}
VERIFIED_BY = {"text_layer", "visual", "recipe", "unverified"}


def _insert_source(conn, source_id: str = "src1") -> None:
    conn.execute(
        "INSERT INTO tax_sources (id, tax_year, kind, institution_name) VALUES (?, 2025, 'brokerage', ?)",
        (source_id, f"Broker {source_id}"),
    )


def _insert_document(conn, doc_id: str, **overrides) -> None:
    values = {
        "id": doc_id,
        "tax_year": 2025,
        "doc_type": "1099-DIV",
        "issuer_key": "broker-x",
        "status": "draft",
        "file_sha256": "a" * 64,
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_documents ({cols}) VALUES ({marks})", tuple(values.values()))


def _insert_box(conn, box_id: str, document_id: str, **overrides) -> None:
    values = {"id": box_id, "document_id": document_id, "box_code": "1a", "page": 1}
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_document_boxes ({cols}) VALUES ({marks})", tuple(values.values()))


def _insert_line(conn, line_id: str, document_id: str, **overrides) -> None:
    values = {"id": line_id, "document_id": document_id, "line_no": 1}
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_document_lines ({cols}) VALUES ({marks})", tuple(values.values()))


def _triggers(conn) -> set[str]:
    return {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}


def _check_values(sql: str, column: str) -> set[str]:
    match = re.search(rf"{column} IN \(([^)]*)\)", sql)
    assert match is not None, column
    return set(re.findall(r"'([^']*)'", match.group(1)))


def test_fresh_db_creates_tax_document_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        triggers = _triggers(conn)
        doc_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_documents)").fetchall()}
        box_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_document_boxes)").fetchall()}
        line_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_document_lines)").fetchall()}
        doc_indexes = {r["name"] for r in conn.execute("PRAGMA index_list(tax_documents)").fetchall()}
        identity_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'idx_taxdoc_identity'"
        ).fetchone()["sql"]
        doc_sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = 'tax_documents'").fetchone()["sql"]
        box_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'tax_document_boxes'"
        ).fetchone()["sql"]
    assert 101 in versions
    assert set(TABLES) <= tables
    # No other tax_document* tables are created by this migration.
    assert {t for t in tables if t.startswith("tax_document")} == set(TABLES)
    assert doc_cols == {
        "id", "tax_year", "source_id", "account_id", "doc_type", "issuer_key",
        "issuer_name", "payer_tin_last4", "recipient_account_last4", "version",
        "corrected", "supersedes_id", "status", "extraction_method", "extracted_by",
        "recipe_id", "file_sha256", "file_relpath", "page_count",
        "content_text_sha256", "checks_json", "attested_by", "attested_at", "note",
        "fetched_at", "last_checked_at", "created_at", "updated_at",
    }
    assert box_cols == {
        "id", "document_id", "box_code", "label", "value_cents", "value_text",
        "page", "cite_text", "verified_by",
    }
    assert line_cols == {
        "id", "document_id", "line_no", "category", "description", "date_acquired",
        "date_sold", "proceeds_cents", "basis_cents", "adj_code", "adj_cents",
        "gain_loss_cents", "term", "page",
    }
    assert "idx_taxdoc_identity" in doc_indexes
    assert "IFNULL(recipient_account_last4, '')" in identity_sql
    assert _check_values(doc_sql, "doc_type") == DOC_TYPES
    assert _check_values(doc_sql, "status") == STATUSES
    assert _check_values(doc_sql, "extraction_method") == EXTRACTION_METHODS
    assert _check_values(box_sql, "verified_by") == VERIFIED_BY
    assert "status = 'attested_none' OR file_sha256 IS NOT NULL" in doc_sql
    assert "REFERENCES tax_sources(id) ON DELETE SET NULL" in doc_sql
    assert "REFERENCES accounts(id) ON DELETE SET NULL" in doc_sql
    assert "REFERENCES tax_documents(id)" in doc_sql  # supersedes_id
    for table in TABLES:
        for op in ("insert", "update", "delete"):
            assert f"_sync_log_{table}_{op}" in triggers
        assert table in REPLICATED_TABLES
        assert table in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[101][0] == "tax_documents"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[101] == "101_tax_documents.sql"
    assert db_module.validate_migration_ranges()["ok"] is True


def test_upgrade_without_101_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        for table in ("tax_document_lines", "tax_document_boxes", "tax_documents"):
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DELETE FROM schema_version WHERE version = 101")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        triggers = _triggers(conn)
    assert 101 in versions
    assert set(TABLES) <= tables
    for table in TABLES:
        assert all(f"_sync_log_{table}_{op}" in triggers for op in ("insert", "update", "delete"))


def test_repair_recreates_dropped_table_when_version_row_present(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_document_lines")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute(
            "SELECT name FROM sqlite_master WHERE name = 'tax_document_lines'"
        ).fetchone()
        assert "_sync_log_tax_document_lines_insert" in _triggers(conn)


def test_migration_is_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = [int(r["version"]) for r in conn.execute("SELECT version FROM schema_version WHERE version = 101")]
        assert versions == [101]
        _insert_document(conn, "d1")
        conn.commit()
        assert conn.execute("SELECT COUNT(*) FROM tax_documents").fetchone()[0] == 1


def test_document_check_constraints_enforced(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_document(conn, "ok")
        # Defaults.
        defaults = conn.execute(
            "SELECT version, corrected, checks_json FROM tax_documents WHERE id = 'ok'"
        ).fetchone()
        assert tuple(defaults) == (1, 0, "[]")
        for idx, bad in enumerate(
            (
                {"doc_type": "1099-X"},
                {"doc_type": "1099-div"},
                {"status": "pending"},
                {"corrected": 2},
                {"extraction_method": "ocr_guess"},
                {"issuer_key": None},
                {"tax_year": None},
                {"supersedes_id": "missing-doc"},
                {"source_id": "missing-source"},
                {"account_id": "missing-account"},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_document(conn, f"bad{idx}", **bad)
        # Every allowed enum value is accepted (distinct issuer avoids identity clash).
        for doc_type in sorted(DOC_TYPES):
            _insert_document(conn, f"type-{doc_type}", doc_type=doc_type, issuer_key=f"iss-{doc_type}")
        for status in sorted(STATUSES - {"attested_none"}):
            _insert_document(conn, f"status-{status}", status=status, issuer_key=f"iss-status-{status}")
        for method in sorted(EXTRACTION_METHODS):
            _insert_document(conn, f"method-{method}", extraction_method=method, issuer_key=f"iss-{method}")
        _insert_document(conn, "method-null", extraction_method=None, issuer_key="iss-method-null")
        conn.commit()


def test_file_sha256_required_unless_attested_none(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            _insert_document(conn, "draft-no-file", file_sha256=None)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_document(conn, "verified-no-file", status="verified", file_sha256=None)
        _insert_document(
            conn, "attested", status="attested_none", file_sha256=None,
            extraction_method="attestation", attested_by="user", attested_at="2026-01-01T00:00:00",
        )
        _insert_document(conn, "draft-with-file", issuer_key="other-issuer")
        conn.commit()


def test_identity_unique_index_includes_ifnull_last4_and_version(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_document(conn, "v1")
        # Same (year, issuer, doc_type, last4, version) rejected.
        with pytest.raises(sqlite3.IntegrityError):
            _insert_document(conn, "dup")
        # NULL last4 and '' last4 collide through IFNULL(..., '').
        with pytest.raises(sqlite3.IntegrityError):
            _insert_document(conn, "dup-empty", recipient_account_last4="")
        # New version and different last4 are distinct identities.
        _insert_document(conn, "v2", version=2, corrected=1, supersedes_id="v1")
        _insert_document(conn, "other-last4", recipient_account_last4="1234")
        _insert_document(conn, "other-year", tax_year=2024)
        conn.commit()


def test_corrected_version_supersedes_prior_row(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_document(conn, "v1")
        _insert_document(conn, "v2", version=2, corrected=1, supersedes_id="v1")
        conn.execute("UPDATE tax_documents SET status = 'superseded' WHERE id = 'v1'")
        conn.commit()
        rows = {r["id"]: (r["version"], r["corrected"], r["supersedes_id"], r["status"])
                for r in conn.execute("SELECT id, version, corrected, supersedes_id, status FROM tax_documents")}
    assert rows == {"v1": (1, 0, None, "superseded"), "v2": (2, 1, "v1", "draft")}


def test_boxes_and_lines_unique_and_verified_by_checks(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_document(conn, "d1")
        _insert_box(conn, "b1", "d1", value_cents=12345)
        assert conn.execute("SELECT verified_by FROM tax_document_boxes WHERE id = 'b1'").fetchone()[0] == "unverified"
        # UNIQUE(document_id, box_code, page)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_box(conn, "b-dup", "d1")
        _insert_box(conn, "b-page2", "d1", page=2)
        _insert_box(conn, "b-other-code", "d1", box_code="1b")
        for idx, bad in enumerate(({"verified_by": "eyeballed"}, {"page": None}, {"box_code": None})):
            overrides = {"box_code": f"x{idx}", "page": 9}
            overrides.update(bad)
            with pytest.raises(sqlite3.IntegrityError):
                _insert_box(conn, f"b-bad{idx}", "d1", **overrides)
        for verified_by in sorted(VERIFIED_BY):
            _insert_box(conn, f"b-{verified_by}", "d1", box_code=f"v-{verified_by}", verified_by=verified_by)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_box(conn, "b-missing-doc", "missing-doc")
        _insert_line(conn, "l1", "d1", proceeds_cents=10000, basis_cents=8000, gain_loss_cents=2000)
        # UNIQUE(document_id, line_no)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_line(conn, "l-dup", "d1")
        _insert_line(conn, "l2", "d1", line_no=2)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_line(conn, "l-missing-doc", "missing-doc", line_no=99)
        conn.commit()


def test_fk_cascade_and_source_set_null_and_foreign_key_check(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_source(conn, "src1")
        _insert_document(conn, "d1", source_id="src1")
        _insert_box(conn, "b1", "d1")
        _insert_line(conn, "l1", "d1")
        conn.commit()
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        # Deleting the source nulls source_id, keeping the document.
        conn.execute("DELETE FROM tax_sources WHERE id = 'src1'")
        conn.commit()
        assert conn.execute("SELECT source_id FROM tax_documents WHERE id = 'd1'").fetchone()[0] is None
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        # Deleting the document cascades to boxes and lines.
        conn.execute("DELETE FROM tax_documents WHERE id = 'd1'")
        conn.commit()
        assert conn.execute("SELECT COUNT(*) FROM tax_document_boxes").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM tax_document_lines").fetchone()[0] == 0
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_sync_changelog_rows_for_all_three_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        _insert_document(conn, "d1")
        _insert_box(conn, "b1", "d1", value_cents=500)
        _insert_line(conn, "l1", "d1")
        conn.commit()
        conn.execute("UPDATE tax_document_boxes SET value_cents = 600 WHERE id = 'b1'")
        conn.commit()
        conn.execute("DELETE FROM tax_document_lines WHERE id = 'l1'")
        conn.commit()
        rows = conn.execute(
            "SELECT table_name, op, pk_json, new_json FROM _sync_changelog "
            "WHERE table_name IN ('tax_documents', 'tax_document_boxes', 'tax_document_lines') ORDER BY id"
        ).fetchall()
    by_table: dict[str, list[str]] = {}
    for row in rows:
        by_table.setdefault(row["table_name"], []).append(row["op"])
    assert by_table["tax_documents"][0] == "INSERT"
    assert by_table["tax_document_boxes"][:2] == ["INSERT", "UPDATE"]
    assert by_table["tax_document_lines"] == ["INSERT", "DELETE"]
    box_update = [r for r in rows if r["table_name"] == "tax_document_boxes" and r["op"] == "UPDATE"][0]
    assert json.loads(box_update["pk_json"]) == {"id": "b1"}
    assert json.loads(box_update["new_json"])["value_cents"] == 600
