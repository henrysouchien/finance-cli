from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from finance_cli import __main__ as cli_main
from finance_cli import db, ledger_guard
from finance_cli.advisory.tax_tables import load_year
from finance_cli.commands import tax_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError





@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        db.seed_schedule_c_map_for_year(conn, 2025)
        conn.commit()
    return path


def _run(capsys, argv: list[str]) -> tuple[int, dict[str, Any]]:
    code = cli_main.main(argv)
    return code, json.loads(capsys.readouterr().out)


def _map_count(year: int) -> int:
    with connect() as conn:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM schedule_c_map WHERE tax_year = ?", (year,)).fetchone()
    return int(row["cnt"])


def _add_category(category_id: str, name: str, *, is_income: int = 0) -> None:
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO categories (id, name, parent_id, level, is_income, is_system, sort_order)
            VALUES (?, ?, NULL, 0, ?, 0, 0)
            """,
            (category_id, name, is_income),
        )
        conn.commit()


def _add_map_row(category_id: str, *, line_number: str, year: int = 2025) -> None:
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year, notes)
            VALUES (?, ?, 'Test line', ?, 1.0, ?, NULL)
            """,
            (f"map-{category_id}-{year}", category_id, line_number, year),
        )
        conn.commit()


def test_preview_lists_seeded_rows_and_writes_nothing(db_path: Path, capsys) -> None:
    assert _map_count(2025) == 16
    assert _map_count(2026) == 0

    code, payload = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2026"])
    assert code == 0
    data = payload["data"]
    assert data["dry_run"] is True
    assert data["from_year"] == 2025
    assert data["to_year"] == 2026
    assert data["would_copy"] == 16
    assert data["would_change"] == 16
    assert data["copied"] == 0
    assert len(data["rows"]) == 16
    assert data["invalid_lines"] == []
    assert data["batch_id"] is None
    assert data["plan_hash"].startswith("sha256:")
    assert "--commit --reason <reason>" in data["commit_command"]
    assert _map_count(2026) == 0

    # Preview is deterministic.
    _code, again = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2026"])
    assert again["data"]["plan_hash"] == data["plan_hash"]


def test_commit_copies_rows_and_second_run_is_idempotent(db_path: Path, capsys) -> None:
    code, payload = _run(
        capsys,
        ["tax", "map", "rollover", "--from", "2025", "--to", "2026", "--commit", "--reason", "rollover to 2026"],
    )
    assert code == 0
    data = payload["data"]
    assert data["dry_run"] is False
    assert data["copied"] == 16
    assert data["would_copy"] == 16
    assert _map_count(2026) == 16

    with connect() as conn:
        source = {
            row["category_id"]: (row["line_number"], row["deduction_pct"], row["schedule_c_line"], row["notes"])
            for row in conn.execute("SELECT * FROM schedule_c_map WHERE tax_year = 2025").fetchall()
        }
        target = {
            row["category_id"]: (row["line_number"], row["deduction_pct"], row["schedule_c_line"], row["notes"])
            for row in conn.execute("SELECT * FROM schedule_c_map WHERE tax_year = 2026").fetchall()
        }
        batch_row = conn.execute(
            "SELECT reason, rows_changed FROM ledger_batches WHERE op = 'tax.map.rollover' ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
    assert source == target
    assert batch_row is not None
    assert batch_row["reason"] == "rollover to 2026"
    assert int(batch_row["rows_changed"]) == 16

    code, second = _run(
        capsys,
        ["tax", "map", "rollover", "--from", "2025", "--to", "2026", "--commit", "--reason", "second"],
    )
    assert code == 0
    assert second["data"]["copied"] == 0
    assert second["data"]["would_copy"] == 0
    assert len(second["data"]["already_mapped"]) == 16
    assert _map_count(2026) == 16



def test_map_rollover_batch_is_undoable(db_path: Path, capsys) -> None:
    code, payload = _run(
        capsys,
        ["tax", "map", "rollover", "--from", "2025", "--to", "2026", "--commit", "--reason", "rollover to 2026"],
    )
    assert code == 0, payload
    batch_id = payload["data"]["batch_id"]
    assert batch_id
    assert _map_count(2026) == 16
    with connect() as conn:
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (batch_id,)).fetchone()
        assert batch is not None
        row_count = conn.execute(
            "SELECT COUNT(*) FROM ledger_batch_rows WHERE batch_id = ?", (batch_id,)
        ).fetchone()[0]
        assert int(batch["rows_changed"]) == int(row_count) == 16
        ledger_guard.undo_batch(conn, batch_id, commit=True, reason="r")
    assert _map_count(2026) == 0

def test_commit_requires_reason(db_path: Path, capsys) -> None:
    code, payload = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2026", "--commit"])
    assert code != 0
    assert payload["status"] == "error"
    assert payload["error_code"] == "missing_reason"
    assert _map_count(2026) == 0


def test_same_year_is_rejected(db_path: Path, capsys) -> None:
    code, payload = _run(capsys, ["tax", "map", "rollover", "--from", "2026", "--to", "2026"])
    assert code != 0
    assert payload["error_code"] == "invalid_year_range"


def test_unsupported_target_year_is_rejected(db_path: Path, capsys) -> None:
    code, payload = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2031"])
    assert code != 0
    assert payload["error_code"] == "unsupported_tax_year"


def test_invalid_lines_are_reported_and_never_copied(db_path: Path, capsys) -> None:
    assert "99z" not in load_year(2026).schedule_c_lines
    _add_category("cat-bad-line", "Legacy Expense")
    _add_map_row("cat-bad-line", line_number="99z")

    code, preview = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2026"])
    assert code == 0
    data = preview["data"]
    assert data["would_copy"] == 16
    assert [item["category_id"] for item in data["invalid_lines"]] == ["cat-bad-line"]
    assert data["invalid_lines"][0]["line_number"] == "99z"
    assert "TY2026" in data["invalid_lines"][0]["reason"]
    assert "cat-bad-line" not in {row["category_id"] for row in data["rows"]}

    code, committed = _run(
        capsys,
        ["tax", "map", "rollover", "--from", "2025", "--to", "2026", "--commit", "--reason", "rollover to 2026"],
    )
    assert code == 0
    assert committed["data"]["copied"] == 16
    assert [item["category_id"] for item in committed["data"]["invalid_lines"]] == ["cat-bad-line"]
    with connect() as conn:
        copied = conn.execute(
            "SELECT COUNT(*) AS cnt FROM schedule_c_map WHERE tax_year = 2026 AND category_id = 'cat-bad-line'"
        ).fetchone()
    assert int(copied["cnt"]) == 0


def test_unmapped_categories_with_business_rows_are_warned(db_path: Path, capsys) -> None:
    _add_category("cat-unmapped", "Pet Therapy")
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, source, is_active, use_type, category_id)
            VALUES ('txn-unmapped', '2026-03-01', 'Unmapped spend', -12345, 'manual', 1, 'Business', 'cat-unmapped')
            """
        )
        conn.commit()

    code, payload = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2026"])
    assert code == 0
    data = payload["data"]
    assert data["unmapped_categories_with_rows"] == [
        {"category_id": "cat-unmapped", "category_name": "Pet Therapy", "txn_count": 1, "total_cents": -12345}
    ]
    assert any("Pet Therapy" in warning for warning in data["warnings"])


def test_mapped_categories_are_not_warned(db_path: Path, capsys) -> None:
    with connect() as conn:
        category = conn.execute("SELECT category_id FROM schedule_c_map WHERE tax_year = 2025 LIMIT 1").fetchone()
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, source, is_active, use_type, category_id)
            VALUES ('txn-mapped', '2026-03-01', 'Mapped spend', -500, 'manual', 1, 'Business', ?)
            """,
            (category["category_id"],),
        )
        conn.commit()

    _code, payload = _run(capsys, ["tax", "map", "rollover", "--from", "2025", "--to", "2026"])
    # Mapped after the copy, so no warning even though 2026 has no rows yet.
    assert payload["data"]["unmapped_categories_with_rows"] == []


def test_biz_tax_without_year_uses_default_year_not_max_map_year(db_path: Path, capsys) -> None:
    _add_category("cat-future", "Future Expense")
    _add_map_row("cat-future", line_number="8", year=2027)

    code, payload = _run(capsys, ["biz", "tax"])
    assert code == 0
    assert payload["data"]["tax_year"] == 2026
    assert payload["summary"]["tax_year"] == 2026





def test_handler_defaults_to_prior_year_and_default_year(db_path: Path) -> None:
    with connect() as conn:
        result = tax_cmd.handle_map_rollover(SimpleNamespace(commit=False), conn)
    assert result["data"]["from_year"] == 2025
    assert result["data"]["to_year"] == 2026
    assert result["data"]["dry_run"] is True


def test_handler_rejects_same_year(db_path: Path) -> None:
    with connect() as conn, pytest.raises(ValidationError) as excinfo:
        tax_cmd.handle_map_rollover(SimpleNamespace(from_year=2026, to_year=2026, commit=False), conn)
    assert excinfo.value.error_code == "invalid_year_range"


def test_schedule_c_seed_validates_against_2026_lines(db_path: Path) -> None:
    assert len(db.SCHEDULE_C_SEED_ROWS) == 16
    assert db.validate_schedule_c_seed_for_year(2026) == []
    valid_lines = load_year(2026).schedule_c_lines
    for _name, label, line_number, _pct, _notes in db.SCHEDULE_C_SEED_ROWS:
        assert valid_lines[line_number] == label

    with connect() as conn:
        assert db.seed_schedule_c_map_for_year(conn, 2026) == 16
        conn.commit()
        assert db.seed_schedule_c_map_for_year(conn, 2026) == 0
    assert _map_count(2026) == 16

    # The 2026 seed mirrors the migration-seeded 2025 rows in 020_business_accounting.sql.
    raw_020 = (db._migration_dir() / "020_business_accounting.sql").read_text(encoding="utf-8")
    migration_020_seed_sql = raw_020[raw_020.index("WITH schedule_seed") :]
    with connect() as conn:
        conn.execute("DELETE FROM schedule_c_map WHERE tax_year = 2025")
        conn.executescript(migration_020_seed_sql)
        rows_2025 = {
            (row["category_id"], row["line_number"], row["deduction_pct"], row["schedule_c_line"], row["notes"])
            for row in conn.execute("SELECT * FROM schedule_c_map WHERE tax_year = 2025").fetchall()
        }
        rows_2026 = {
            (row["category_id"], row["line_number"], row["deduction_pct"], row["schedule_c_line"], row["notes"])
            for row in conn.execute("SELECT * FROM schedule_c_map WHERE tax_year = 2026").fetchall()
        }
    assert len(rows_2025) == 16
    assert rows_2025 == rows_2026


def test_schedule_c_seed_validation_reports_unknown_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        db,
        "SCHEDULE_C_SEED_ROWS",
        (("Bogus", "Bogus line", "99z", 1.0, None), ("Advertising", "Wrong label", "8", 1.0, None)),
    )
    violations = db.validate_schedule_c_seed_for_year(2026)
    assert [item["line_number"] for item in violations] == ["99z", "8"]
