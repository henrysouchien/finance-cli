"""Migration 117: seeded TY2025/TY2026 other-expenses rows move from Schedule C line 27a to 27b.

From TY2025 the form reports other expenses on line 27b and line 27a is the energy efficient commercial buildings
deduction. A ledger migrated before 117 holds the seeded Software & Subscriptions row on 27a for both years.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from finance_cli import db, tax_bridge, tax_profile
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database

SOFTWARE = "Software & Subscriptions"


@pytest.fixture()
def ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        db.seed_schedule_c_map_for_year(conn, 2025)
        db.seed_schedule_c_map_for_year(conn, 2026)
        conn.commit()
    return path


def _category_id(conn, name: str) -> str:
    return str(conn.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()["id"])


def _line(conn, name: str, year: int) -> tuple[str, str]:
    row = conn.execute(
        "SELECT line_number, schedule_c_line FROM schedule_c_map WHERE tax_year = ? AND category_id = ?",
        (year, _category_id(conn, name)),
    ).fetchone()
    return str(row["line_number"]), str(row["schedule_c_line"])


def _as_before_117(path: Path, *, years: tuple[int, ...] = (2025, 2026)) -> None:
    """Put the ledger back where a pre-117 ledger is: the seeded row on 27a and 117 not yet applied."""
    with connect(path) as conn:
        software = _category_id(conn, SOFTWARE)
        for year in years:
            conn.execute(
                "UPDATE schedule_c_map SET line_number = '27a' WHERE tax_year = ? AND category_id = ?", (year, software)
            )
        conn.execute("DELETE FROM schema_version WHERE version = 117")
        conn.commit()


def _add_category(conn, category_id: str, name: str) -> None:
    conn.execute(
        "INSERT INTO categories (id, name, parent_id, level, is_income, is_system, sort_order) VALUES (?, ?, NULL, 0, 0, 0, 0)",
        (category_id, name),
    )


def _txn(conn, row_id: str, category_id: str, amount_cents: int, day: str = "2025-03-01") -> None:
    conn.execute(
        """INSERT INTO transactions (id, date, description, amount_cents, category_id, source, use_type, is_active, is_payment)
           VALUES (?, ?, ?, ?, ?, 'manual', 'Business', 1, 0)""",
        (row_id, day, row_id, amount_cents, category_id),
    )


def test_seeded_other_expenses_rows_move_to_27b_and_rerun_is_a_no_op(ledger: Path) -> None:
    _as_before_117(ledger)
    with connect(ledger) as conn:
        assert _line(conn, SOFTWARE, 2025) == ("27a", "Other expenses")
        conn.execute(
            """INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year)
               VALUES ('software-2024', ?, 'Other expenses', '27a', 1.0, 2024)""",
            (_category_id(conn, SOFTWARE),),
        )
        conn.commit()

    initialize_database(ledger)
    with connect(ledger) as conn:
        assert _line(conn, SOFTWARE, 2025) == ("27b", "Other expenses")
        assert _line(conn, SOFTWARE, 2026) == ("27b", "Other expenses")
        # TY2024's form really had other expenses on 27a.
        assert _line(conn, SOFTWARE, 2024) == ("27a", "Other expenses")
        before = [tuple(row) for row in conn.execute("SELECT * FROM schedule_c_map ORDER BY id").fetchall()]
        conn.executescript((db._migration_dir() / "117_schedule_c_other_expenses_27b.sql").read_text(encoding="utf-8"))
        after = [tuple(row) for row in conn.execute("SELECT * FROM schedule_c_map ORDER BY id").fetchall()]
    assert before == after


def test_user_remaps_are_left_alone(ledger: Path) -> None:
    _as_before_117(ledger)
    with connect(ledger) as conn:
        conn.execute(
            "UPDATE schedule_c_map SET line_number = '18', schedule_c_line = 'Office expense' "
            "WHERE tax_year = 2026 AND category_id = ?",
            (_category_id(conn, SOFTWARE),),
        )
        _add_category(conn, "cat-books", "Books")
        conn.execute(
            """INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year)
               VALUES ('books-2025', 'cat-books', 'Other expenses', '27a', 1.0, 2025)"""
        )
        conn.commit()

    initialize_database(ledger)
    with connect(ledger) as conn:
        assert _line(conn, SOFTWARE, 2025) == ("27b", "Other expenses")
        assert _line(conn, SOFTWARE, 2026) == ("18", "Office expense")
        assert _line(conn, "Books", 2025) == ("27a", "Other expenses")


def test_biz_tax_names_lines_from_the_year_table(ledger: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Software sits on 27b 'Other expenses'; a row still numbered the TY2024 way (27a) shows TY2025's 27a label."""
    with connect(ledger) as conn:
        _txn(conn, "t-software", _category_id(conn, SOFTWARE), -12_000)
        _add_category(conn, "cat-books", "Books")
        conn.execute(
            """INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year)
               VALUES ('books-2025', 'cat-books', 'Other expenses', '27a', 1.0, 2025)"""
        )
        _txn(conn, "t-books", "cat-books", -3_000)
        conn.commit()
        snapshot = tax_bridge.schedule_c_snapshot(
            conn, start=tax_bridge.date(2025, 1, 1), end=tax_bridge.date(2025, 12, 31), tax_year=2025
        )
    labels = {item["line_number"]: (item["line_label"], item["deductible_cents"]) for item in snapshot["line_items"]}
    assert labels == {
        "27a": ("Energy efficient commercial buildings deduction", 3_000),
        "27b": ("Other expenses", 12_000),
    }

    assert main(["biz", "tax", "--year", "2025", "--format", "cli"]) == 0
    report = capsys.readouterr().out
    assert "Line 27b  Other expenses" in report
    assert "Line 27a  Energy efficient commercial buildings deduction" in report
    assert "Line 1   Gross receipts or sales" in report


def _enable_prep(conn, year: int) -> None:
    tax_profile.set_fact(conn, year, "prep.mode", "self_prep", status="attested", source="user")
    tax_profile.set_fact(
        conn, year, "prep.ack",
        {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00",
         "statement_sha256": hashlib.sha256(tax_profile.prep_ack_text().encode()).hexdigest()},
        status="attested", source="user",
    )


def test_freeze_payload_keys_and_a_pre_117_snapshot_reads_stale(ledger: Path) -> None:
    _as_before_117(ledger)
    with connect(ledger) as conn:
        _txn(conn, "t-software", _category_id(conn, SOFTWARE), -12_000)
        _enable_prep(conn, 2025)
        conn.commit()
        frozen = tax_bridge.freeze_filing_export(conn, 2025, allow_blockers=True, reason="before 117")
        conn.commit()
    keys = {entry["entry_key"] for entry in frozen["entry_payload"]}
    assert "schedule_c.line_27a" in keys and "schedule_c.line_27b" not in keys
    snapshot_id = frozen["snapshot"]["id"]

    initialize_database(ledger)
    with connect(ledger) as conn:
        current = tax_bridge.build_filing_export(conn, 2025)
        verify = tax_bridge.verify_filing_snapshot(conn, snapshot_id)
        stored = json.loads(
            conn.execute("SELECT payload_json FROM tax_filing_snapshots WHERE id = ?", (snapshot_id,)).fetchone()[0]
        )
    current_keys = {entry["entry_key"] for entry in current["entry_payload"]}
    assert "schedule_c.line_27b" in current_keys and "schedule_c.line_27a" not in current_keys
    assert "line_27b" in current["schedule_c"]["expenses"]
    # The frozen snapshot is never rewritten; the existing verify reports it stale.
    assert verify["stale"] is True and verify["payload_changed"] is True and verify["ledger_changed"] is False
    assert {entry["entry_key"] for entry in stored["entry_payload"]} == keys
