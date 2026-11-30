from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli import tax_constants
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES

TABLES = ("tax_sources", "tax_source_accounts", "tax_source_evidence", "tax_source_candidates")


def _insert_source(conn, source_id: str, **overrides) -> None:
    values = {
        "id": source_id,
        "tax_year": 2025,
        "kind": "bank",
        "institution_name": f"Bank {source_id}",
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_sources ({cols}) VALUES ({marks})", tuple(values.values()))


def _insert_evidence(conn, evidence_id: str, source_id: str, **overrides) -> None:
    values = {
        "id": evidence_id,
        "source_id": source_id,
        "evidence_kind": "statement_month",
        "period": "2025-01",
        "state": "acquired",
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_source_evidence ({cols}) VALUES ({marks})", tuple(values.values()))


def _triggers(conn) -> set[str]:
    return {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}


def test_fresh_db_creates_tax_source_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        triggers = _triggers(conn)
        source_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_sources)").fetchall()}
        evidence_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_source_evidence)").fetchall()}
        candidate_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_source_candidates)").fetchall()}
        link_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_source_accounts)").fetchall()}
    assert 92 in versions
    assert set(TABLES) <= tables
    assert source_cols == {
        "id",
        "tax_year",
        "kind",
        "institution_name",
        "profile_label",
        "role",
        "status",
        "opened_on",
        "closed_on",
        "expected_json",
        "access_mode",
        "discovered_via",
        "notes",
        "created_at",
        "updated_at",
    }
    assert link_cols == {"id", "source_id", "account_id", "created_at"}
    assert evidence_cols == {
        "id",
        "source_id",
        "account_id",
        "evidence_kind",
        "period",
        "state",
        "reconcile_method",
        "detail_json",
        "artifact_sha256",
        "artifact_relpath",
        "blocked_reason",
        "attestation_text",
        "actor",
        "reason",
        "supersedes_id",
        "created_at",
    }
    assert candidate_cols == {
        "id",
        "tax_year",
        "fingerprint",
        "kind",
        "institution_hint",
        "evidence_json",
        "status",
        "dismissed_reason",
        "created_at",
        "updated_at",
    }
    assert "tax_sources_touch_updated_at" in triggers
    assert "tax_source_candidates_touch_updated_at" in triggers
    for table in TABLES:
        for op in ("insert", "update", "delete"):
            assert f"_sync_log_{table}_{op}" in triggers
        assert table in REPLICATED_TABLES
        assert table in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[92][0] == "tax_sources"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[92] == "092_tax_sources.sql"
    assert db_module.validate_migration_ranges()["ok"] is True


def test_upgrade_without_092_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        for table in reversed(TABLES):
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DELETE FROM schema_version WHERE version = 92")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        triggers = _triggers(conn)
    assert 92 in versions
    assert set(TABLES) <= tables
    for table in TABLES:
        assert all(f"_sync_log_{table}_{op}" in triggers for op in ("insert", "update", "delete"))


def test_repair_recreates_dropped_table_when_version_row_present(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_source_candidates")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name = 'tax_source_candidates'").fetchone()
        assert "_sync_log_tax_source_candidates_insert" in _triggers(conn)


def test_access_mode_check_matches_shared_constants(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        for idx, mode in enumerate(tax_constants.ACCESS_MODES):
            _insert_source(conn, f"ok{idx}", access_mode=mode)
        _insert_source(conn, "null-mode", access_mode=None)
        for idx, bad in enumerate(("managed_browser", "relay_browser", "phone_app", "unavailable", "", "MANAGED")):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_source(conn, f"bad{idx}", access_mode=bad)
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = 'tax_sources'").fetchone()["sql"]
    # The SQL CHECK enumerates exactly the shared constant set.
    check = re.search(r"access_mode IN \(([^)]*)\)", sql)
    assert check is not None
    assert set(re.findall(r"'([a-z_]+)'", check.group(1))) == set(tax_constants.ACCESS_MODES)
    assert tax_constants.ACCESS_MODE_SET == frozenset(tax_constants.ACCESS_MODES)


def test_source_check_constraints_match_shared_constants(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        for idx, kind in enumerate(tax_constants.SOURCE_KINDS):
            _insert_source(conn, f"k{idx}", kind=kind)
        for idx, role in enumerate(tax_constants.SOURCE_ROLES):
            _insert_source(conn, f"r{idx}", role=role)
        for idx, status in enumerate(tax_constants.SOURCE_STATUSES):
            _insert_source(conn, f"s{idx}", status=status)
        for idx, via in enumerate(tax_constants.DISCOVERED_VIA_VALUES):
            _insert_source(conn, f"d{idx}", discovered_via=via)
        for idx, bad in enumerate(
            (
                {"kind": "savings"},
                {"role": "shared"},
                {"status": "open"},
                {"discovered_via": "agent"},
                {"expected_json": "not json"},
                {"institution_name": None},
                {"tax_year": None},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_source(conn, f"bad{idx}", **bad)


def test_source_unique_per_year_institution_profile(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_source(conn, "a", institution_name="Chase", profile_label="")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_source(conn, "b", institution_name="Chase", profile_label="")
        _insert_source(conn, "c", institution_name="Chase", profile_label="biz")
        _insert_source(conn, "d", institution_name="Chase", profile_label="", tax_year=2026)


def test_evidence_check_constraints_match_shared_constants(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_source(conn, "src")
        for idx, kind in enumerate(tax_constants.EVIDENCE_KINDS):
            _insert_evidence(conn, f"k{idx}", "src", evidence_kind=kind, period=f"2025-0{idx + 1}")
        for idx, state in enumerate(tax_constants.EVIDENCE_STATES):
            _insert_evidence(conn, f"s{idx}", "src", state=state, period=f"2024-0{idx + 1}")
        for idx, method in enumerate(tax_constants.RECONCILE_METHODS):
            _insert_evidence(conn, f"m{idx}", "src", reconcile_method=method, period=f"2023-0{idx + 1}")
        for idx, reason in enumerate(tax_constants.BLOCKED_REASONS):
            _insert_evidence(conn, f"b{idx}", "src", state="blocked", blocked_reason=reason, period=f"2022-0{idx + 1}")
        _insert_evidence(conn, "with-detail", "src", detail_json='{"a": 1}', period="2021-01")
        for idx, bad in enumerate(
            (
                {"evidence_kind": "receipt"},
                {"state": "unknown"},
                {"reconcile_method": "vibes"},
                {"blocked_reason": "tired"},
                {"detail_json": "not json"},
                {"supersedes_id": "missing"},
                {"period": None},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_evidence(conn, f"bad{idx}", "src", **bad)
        actor = conn.execute("SELECT actor FROM tax_source_evidence WHERE id = 'k0'").fetchone()["actor"]
    assert actor == "agent"
    assert "no_form_issued" not in tax_constants.RECONCILE_METHODS
    assert set(tax_constants.ATTESTATION_KINDS) == {"zero_activity", "no_form_issued"}


def test_evidence_and_links_are_fk_bound(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        _insert_source(conn, "src")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_evidence(conn, "orphan", "missing-source")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES ('l0', 'src', 'nope')")
        conn.execute("INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES ('l1', 'src', 'acct')")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES ('l2', 'src', 'acct')")
        _insert_evidence(conn, "ev", "src", account_id="acct")
        conn.execute("DELETE FROM accounts WHERE id = 'acct'")
        # Deleting the account removes the link and detaches (not deletes) evidence.
        assert conn.execute("SELECT COUNT(*) FROM tax_source_accounts").fetchone()[0] == 0
        assert conn.execute("SELECT account_id FROM tax_source_evidence WHERE id = 'ev'").fetchone()[0] is None
        conn.execute("DELETE FROM tax_sources WHERE id = 'src'")
        assert conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0] == 0


def test_candidate_fingerprint_unique_and_status_check(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        sql = (
            "INSERT INTO tax_source_candidates (id, tax_year, fingerprint, kind, institution_hint, status) "
            "VALUES (?, 2025, ?, 'card_issuer', 'Amex', ?)"
        )
        conn.execute(sql, ("c1", "fp1", "open"))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(sql, ("c2", "fp1", "open"))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(sql, ("c3", "fp3", "maybe"))
        for idx, status in enumerate(("added", "dismissed")):
            conn.execute(sql, (f"s{idx}", f"fps{idx}", status))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO tax_source_candidates (id, tax_year, fingerprint, kind, institution_hint, evidence_json) "
                "VALUES ('bad', 2025, 'fpbad', 'k', 'h', 'not json')"
            )


def test_sync_changelog_rows_for_sources_and_evidence(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        _insert_source(conn, "src")
        _insert_evidence(conn, "ev", "src")
        conn.commit()
        conn.execute("UPDATE tax_sources SET role = 'business' WHERE id = 'src'")
        conn.commit()
        conn.execute("DELETE FROM tax_source_evidence WHERE id = 'ev'")
        conn.commit()
        source_rows = conn.execute(
            "SELECT op, pk_json, new_json FROM _sync_changelog WHERE table_name = 'tax_sources' ORDER BY id"
        ).fetchall()
        evidence_ops = [
            r["op"]
            for r in conn.execute(
                "SELECT op FROM _sync_changelog WHERE table_name = 'tax_source_evidence' ORDER BY id"
            ).fetchall()
        ]
    assert {r["op"] for r in source_rows} >= {"INSERT", "UPDATE"}
    assert all(json.loads(r["pk_json"]) == {"id": "src"} for r in source_rows)
    assert any(r["op"] == "UPDATE" and json.loads(r["new_json"])["role"] == "business" for r in source_rows)
    assert evidence_ops[0] == "INSERT" and evidence_ops[-1] == "DELETE"


def test_updated_at_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_source(conn, "src")
        conn.execute("UPDATE tax_sources SET updated_at = '2000-01-01 00:00:00' WHERE id = 'src'")
        conn.execute("UPDATE tax_sources SET role = 'personal' WHERE id = 'src'")
        source_updated = conn.execute("SELECT updated_at FROM tax_sources WHERE id = 'src'").fetchone()[0]
        conn.execute(
            "INSERT INTO tax_source_candidates (id, tax_year, fingerprint, kind, institution_hint) "
            "VALUES ('c1', 2025, 'fp', 'card_issuer', 'Amex')"
        )
        conn.execute("UPDATE tax_source_candidates SET updated_at = '2000-01-01 00:00:00' WHERE id = 'c1'")
        conn.execute("UPDATE tax_source_candidates SET status = 'dismissed' WHERE id = 'c1'")
        candidate_updated = conn.execute("SELECT updated_at FROM tax_source_candidates WHERE id = 'c1'").fetchone()[0]
    assert source_updated != "2000-01-01 00:00:00"
    assert candidate_updated != "2000-01-01 00:00:00"
