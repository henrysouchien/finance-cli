from __future__ import annotations

import json
import sqlite3

import pytest

from finance_cli import db
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES

TABLES = ('tax_prior_returns', 'carryforwards')


def _prior(conn, row_id='prior', **overrides):
    values = dict(id=row_id, tax_year=2024, filing_status='single', agi_cents=5000000,
                  source_pdf_sha256='ab' * 32, extraction_json='{}')
    values.update(overrides)
    conn.execute(f"INSERT INTO tax_prior_returns ({', '.join(values)}) VALUES ({', '.join('?' for _ in values)})", tuple(values.values()))


def _carry(conn, row_id='carry', **overrides):
    values = dict(id=row_id, from_tax_year=2024, to_tax_year=2025, item='home_office_8829',
                  jurisdiction='US-FED', amount_cents=10000, evidence_class='SRC',
                  source_pdf_sha256='ab' * 32, page_cite='PDF p5 Form 8829 line 43')
    values.update(overrides)
    conn.execute(f"INSERT INTO carryforwards ({', '.join(values)}) VALUES ({', '.join('?' for _ in values)})", tuple(values.values()))


def test_fresh_database_registers_096_tables_and_sync(tmp_path):
    path = tmp_path / 'ledger.db'
    initialize_database(path)
    with connect(path) as conn:
        assert conn.execute('SELECT 1 FROM schema_version WHERE version = 96').fetchone()
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        triggers = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'")}
        assert set(TABLES) <= tables
        for table in TABLES:
            assert table in REPLICATED_TABLES
            assert table in db._SYNC_CHANGELOG_TRACKED_TABLES
            assert {f'_sync_log_{table}_{op}' for op in ('insert', 'update', 'delete')} <= triggers
        _prior(conn)
        assert conn.execute('SELECT sensitive, confirmed_by_user FROM tax_prior_returns').fetchone()[:] == (1, 0)
        assert 'WHERE supersedes_id IS NULL' in conn.execute("SELECT sql FROM sqlite_master WHERE name='idx_carryforwards_item_live'").fetchone()[0]
    assert db.RESERVED_MIGRATION_ASSIGNMENTS[96] == '096_tax_prior_year.sql'
    assert db._SPECIAL_MIGRATION_INVARIANTS[96][0] == 'tax_prior_returns'
    assert db.validate_migration_ranges()['ok'] is True


@pytest.mark.parametrize('repair_only', [False, True])
def test_upgrade_or_repair_missing_tables(tmp_path, repair_only):
    path = tmp_path / 'ledger.db'
    initialize_database(path)
    with connect(path) as conn:
        conn.execute('DROP TABLE carryforwards')
        if not repair_only:
            conn.execute('DROP TABLE tax_prior_returns')
            conn.execute('DELETE FROM schema_version WHERE version=96')
        conn.commit()
    initialize_database(path)
    with connect(path) as conn:
        for table in TABLES:
            assert conn.execute('SELECT 1 FROM sqlite_master WHERE type=\'table\' AND name=?', (table,)).fetchone()
            assert conn.execute('SELECT 1 FROM sqlite_master WHERE name=?', (f'_sync_log_{table}_insert',)).fetchone()


@pytest.mark.parametrize('overrides', [
    {'amount_cents': -1}, {'amount_cents': 1.25}, {'evidence_class': 'UNKNOWN'},
    {'item': 'invalid'}, {'page_cite': ''}, {'to_tax_year': 2024},
    {'source_pdf_sha256': 'bad'}, {'confirmed': 2},
    {'item': 'nol_federal', 'evidence_class': 'SRC'},
    {'item': 'nol_state', 'evidence_class': 'INF'},
])
def test_carryforward_constraints(tmp_path, overrides):
    path = tmp_path / 'ledger.db'
    initialize_database(path)
    with connect(path) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            _carry(conn, **overrides)


@pytest.mark.parametrize('overrides', [{'sensitive': 0}, {'agi_cents': 1.25}, {'filing_status': 'invalid'}, {'confirmed_by_user': 2}])
def test_prior_return_constraints(tmp_path, overrides):
    path = tmp_path / 'ledger.db'
    initialize_database(path)
    with connect(path) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            _prior(conn, **overrides)


def test_live_uniqueness_and_supersede_fk_sequence(tmp_path):
    path = tmp_path / 'ledger.db'
    initialize_database(path)
    with connect(path) as conn:
        conn.execute('PRAGMA foreign_keys=ON')
        _prior(conn)
        _carry(conn)
        with pytest.raises(sqlite3.IntegrityError):
            _prior(conn, 'duplicate')
        with pytest.raises(sqlite3.IntegrityError):
            _carry(conn, 'duplicate')
        _prior(conn, 'replacement', supersedes_id='prior')
        conn.execute("UPDATE tax_prior_returns SET supersedes_id='replacement' WHERE id='prior'")
        conn.execute("UPDATE tax_prior_returns SET supersedes_id=NULL WHERE id='replacement'")
        _carry(conn, 'replacement', supersedes_id='carry')
        conn.execute("UPDATE carryforwards SET supersedes_id='replacement' WHERE id='carry'")
        conn.execute("UPDATE carryforwards SET supersedes_id=NULL WHERE id='replacement'")
        assert conn.execute('SELECT id FROM tax_prior_returns WHERE supersedes_id IS NULL').fetchone()[0] == 'replacement'
        assert conn.execute('SELECT id FROM carryforwards WHERE supersedes_id IS NULL').fetchone()[0] == 'replacement'
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []


def test_sync_changelog_records_both_tables(tmp_path):
    path = tmp_path / 'ledger.db'
    initialize_database(path)
    with connect(path) as conn:
        _prior(conn)
        _carry(conn)
        conn.execute("UPDATE carryforwards SET confirmed=1 WHERE id='carry'")
        conn.execute("DELETE FROM carryforwards WHERE id='carry'")
        changes = conn.execute("SELECT table_name, op, new_json FROM _sync_changelog WHERE table_name IN ('tax_prior_returns','carryforwards')").fetchall()
        assert any(r['table_name'] == 'tax_prior_returns' and r['op'] == 'INSERT' for r in changes)
        assert any(r['op'] == 'DELETE' for r in changes)
        assert any(r['op'] == 'UPDATE' and json.loads(r['new_json'])['confirmed'] == 1 for r in changes)
