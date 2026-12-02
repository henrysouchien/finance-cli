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


def test_schedule_c_seed_takes_each_line_from_the_year_table(db_path: Path) -> None:
    assert len(db.SCHEDULE_C_SEED_ROWS) == 16
    assert db.validate_schedule_c_seed_for_year(2026) == []
    tables = load_year(2026)

    with connect() as conn:
        assert db.seed_schedule_c_map_for_year(conn, 2026) == 16
        conn.commit()
        assert db.seed_schedule_c_map_for_year(conn, 2026) == 0
        seeded = {
            row["schedule_c_line"]: row["line_number"]
            for row in conn.execute("SELECT * FROM schedule_c_map WHERE tax_year = 2026").fetchall()
        }
    assert _map_count(2026) == 16
    assert seeded == {label: tables.schedule_c_line_for(label) for _name, label, _pct, _notes in db.SCHEDULE_C_SEED_ROWS}
    assert seeded["Other expenses"] == "27b"

    # The 2026 seed equals the 2025 rows migration 020 seeded once 117 has moved other expenses to 27b.
    raw_020 = (db._migration_dir() / "020_business_accounting.sql").read_text(encoding="utf-8")
    migration_020_seed_sql = raw_020[raw_020.index("WITH schedule_seed") :]
    migration_117_sql = (db._migration_dir() / "117_schedule_c_other_expenses_27b.sql").read_text(encoding="utf-8")
    with connect() as conn:
        conn.execute("DELETE FROM schedule_c_map WHERE tax_year = 2025")
        conn.executescript(migration_020_seed_sql)
        conn.executescript(migration_117_sql)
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


def test_schedule_c_seed_validation_reports_labels_without_a_line(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        db,
        "SCHEDULE_C_SEED_ROWS",
        (("Bogus", "Bogus line", 1.0, None), ("Advertising", "Advertising", 1.0, None)),
    )
    violations = db.validate_schedule_c_seed_for_year(2026)
    assert [item["schedule_c_line"] for item in violations] == ["Bogus line"]


def test_rollover_places_a_pre_2025_other_expenses_row_on_27b(db_path: Path, capsys) -> None:
    """TY2024 forms put other expenses on 27a; the TY2025 copy lands on the TY2025 line for that label."""
    _add_category("cat-books", "Books")
    with connect() as conn:
        conn.execute(
            """INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year)
               VALUES ('map-books-2024', 'cat-books', 'Other expenses', '27a', 1.0, 2024)"""
        )
        conn.commit()
    code, payload = _run(
        capsys, ["tax", "map", "rollover", "--from", "2024", "--to", "2025", "--commit", "--reason", "roll"]
    )
    assert code == 0, payload
    with connect() as conn:
        row = conn.execute(
            "SELECT line_number, schedule_c_line FROM schedule_c_map WHERE tax_year = 2025 AND category_id = 'cat-books'"
        ).fetchone()
    assert (row["line_number"], row["schedule_c_line"]) == ("27b", "Other expenses")


def _add_2025_row(category_id: str, name: str, label: str, line_number: str) -> None:
    _add_category(category_id, name)
    with connect() as conn:
        conn.execute(
            """INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year)
               VALUES (?, ?, ?, ?, 1.0, 2025)""",
            (f"map-{category_id}", category_id, label, line_number),
        )
        conn.commit()


def _map_row(category_id: str) -> tuple[str, str]:
    with connect() as conn:
        row = conn.execute(
            "SELECT line_number, schedule_c_line FROM schedule_c_map WHERE tax_year = 2025 AND category_id = ?",
            (category_id,),
        ).fetchone()
    return row["line_number"], row["schedule_c_line"]


def _cli(capsys, argv: list[str]) -> tuple[int, str]:
    code = cli_main.main([*argv, "--format", "cli"])
    return code, capsys.readouterr().out


def test_a_row_whose_label_and_line_disagree_blocks_readiness_until_set_line_moves_it(db_path: Path, capsys) -> None:
    """'Other expenses' on 27a in TY2025 would file as the energy efficient deduction (27a in 2025)."""
    from finance_cli import tax_bridge, tax_readiness
    from finance_cli.commands import ledger_cmd

    _add_2025_row("cat-dues", "Dues & Memberships", "Other expenses", "27a")
    fix = "finance_cli tax map set-line --year 2025 --category 'Dues & Memberships' --line 27b"
    with connect() as conn:
        health = ledger_cmd.compute_ledger_health(conn, 2025)
        readiness = tax_readiness.aggregate_readiness(conn, 2025)
        exported = tax_bridge.build_filing_export(conn, 2025)
    export_blocker = next(line for line in tax_bridge.render_filing_text(exported) if line.startswith("[blocker]"))
    assert "Category 'Dues & Memberships' is mapped to 'Other expenses' on line 27a" in export_blocker
    assert export_blocker.endswith(f"Next: {fix}")
    blocker = next(item for item in health["blockers"] if item["id"] == "schedule_c_map_disagrees")
    assert blocker["sample_ids"] == ["map-cat-dues"]
    assert blocker["next"] == fix
    assert blocker["detail"][0]["line_label"] == "Energy efficient commercial buildings deduction"
    assert blocker["detail"][0]["label_line"] == "27b"
    found = next(item for item in readiness["blockers"] if item["id"] == "ledger:schedule_c_map_disagrees")
    assert found["next_command"] == fix
    for words in ("'Dues & Memberships'", "'Other expenses' on line 27a",
                  "line 27a is 'Energy efficient commercial buildings deduction'", "'Other expenses' is line 27b"):
        assert words in found["detail"]

    code, preview = _cli(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Dues & Memberships",
                                  "--line", "27b"])
    assert code == 0, preview
    assert "line 27a 'Other expenses' -> line 27b 'Other expenses'" in preview
    assert f"Next: {fix} --commit --reason '<reason>'" in preview
    assert _map_row("cat-dues") == ("27a", "Other expenses")

    code, committed = _cli(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Dues & Memberships",
                                    "--line", "27b", "--commit", "--reason", "other expenses are 27b in 2025"])
    assert code == 0, committed
    assert _map_row("cat-dues") == ("27b", "Other expenses")
    with connect() as conn:
        assert ledger_cmd.compute_ledger_health(conn, 2025)["checks"]["schedule_c_map_disagrees"]["count"] == 0
        readiness = tax_readiness.aggregate_readiness(conn, 2025)
    assert all(item["id"] != "ledger:schedule_c_map_disagrees" for item in readiness["blockers"])


def test_set_line_without_a_category_moves_every_row_whose_label_names_a_line(db_path: Path, capsys) -> None:
    _add_2025_row("cat-dues", "Dues", "Other expenses", "27a")
    _add_2025_row("cat-props", "Props", "Other expenses - props", "27a")
    code, preview = _run(capsys, ["tax", "map", "set-line", "--year", "2025"])
    assert code == 0, preview
    data = preview["data"]
    assert data["would_change"] == 1
    assert [row["category_name"] for row in data["rows"]] == ["Dues"]
    assert [item["category_name"] for item in data["needs_line"]] == ["Props"]
    assert data["needs_line"][0]["next"] == "finance_cli tax map set-line --year 2025 --category Props --line '<line>'"

    code, refused = _run(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Props"])
    assert code != 0
    assert refused["error_code"] == "schedule_c_line_required"

    code, committed = _run(capsys, ["tax", "map", "set-line", "--year", "2025", "--commit", "--reason", "form lines"])
    assert code == 0, committed
    assert _map_row("cat-dues") == ("27b", "Other expenses")
    assert _map_row("cat-props") == ("27a", "Other expenses - props")

    code, committed = _run(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Props", "--line", "27b",
                                    "--commit", "--reason", "props are other expenses"])
    assert code == 0, committed
    assert _map_row("cat-props") == ("27b", "Other expenses")
    batch_id = committed["data"]["batch_id"]
    code, _undone = _run(capsys, ["ledger", "undo", batch_id, "--commit"])
    assert code == 0
    assert _map_row("cat-props") == ("27a", "Other expenses - props")


def test_set_line_refuses_a_line_the_year_does_not_have(db_path: Path, capsys) -> None:
    _add_2025_row("cat-dues", "Dues", "Other expenses", "27a")
    code, refused = _run(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Dues", "--line", "16c"])
    assert code != 0
    assert refused["error_code"] == "invalid_schedule_c_line"
    assert _map_row("cat-dues") == ("27a", "Other expenses")


def test_set_line_adds_a_map_row_for_an_unmapped_category(db_path: Path, capsys) -> None:
    """A category with no map row (a new 'Education & Training') is mapped to other expenses, 100% deductible."""
    code, refused = _run(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Education & Training",
                                  "--line", "27b"])
    assert code != 0 and refused["error_code"] == "category_not_found"
    assert refused["next_steps"] == ["finance_cli cat add 'Education & Training'"]
    assert _run(capsys, ["cat", "add", "Education & Training", "--parent", "Professional"])[0] == 0

    code, refused = _run(capsys, ["tax", "map", "set-line", "--year", "2025", "--category", "Education & Training"])
    assert code != 0 and refused["error_code"] == "schedule_c_line_required"
    assert refused["next_steps"] == [
        "finance_cli tax map set-line --year 2025 --category 'Education & Training' --line '<line>'"]

    argv = ["tax", "map", "set-line", "--year", "2025", "--category", "Education & Training", "--line", "27b"]
    code, preview = _cli(capsys, argv)
    assert code == 0, preview
    assert "'Education & Training': no map row -> line 27b 'Other expenses', 100% deductible (new row)" in preview
    assert _map_count(2025) == 16
    code, committed = _run(capsys, [*argv, "--commit", "--reason", "work training is an other expense"])
    assert code == 0, committed
    with connect() as conn:
        row = conn.execute(
            """SELECT m.line_number, m.schedule_c_line, m.deduction_pct FROM schedule_c_map m
                 JOIN categories c ON c.id = m.category_id WHERE m.tax_year = 2025 AND c.name = 'Education & Training'"""
        ).fetchone()
    assert (row["line_number"], row["schedule_c_line"], row["deduction_pct"]) == ("27b", "Other expenses", 1.0)
    assert _run(capsys, ["ledger", "undo", committed["data"]["batch_id"], "--commit"])[0] == 0
    assert _map_count(2025) == 16


def test_a_ruling_line_holds_only_through_the_rows_category_map(db_path: Path, capsys) -> None:
    """`rulings add --schedule-c-line` on rows whose category has no map row is refused with the map command."""
    _add_category("cat-workshops", "Workshops")
    with connect() as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        conn.execute(
            """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, category_id,
                                         use_type, is_active, is_payment, source)
               VALUES ('t-course', 'acct', 'k:t-course', '2025-11-06', 'LIGHTCRAFT WORKSHOP', -27500, 'cat-workshops',
                       'Business', 1, 0, 'manual')"""
        )
        conn.commit()
    add = ["rulings", "add", "--label", "Lightcraft workshop: other expense", "--match-scope", "txn_ids",
           "--txn-ids", "t-course", "--use-type", "Business", "--business-pct", "100", "--schedule-c-line", "27b",
           "--source", "user", "--evidence", '{"quote": "a course I took for work", "origin": "chat", "captured_at": "2026-12-01T19:45:00Z"}', "--year", "2025"]
    code, refused = _run(capsys, add)
    assert code != 0 and refused["error_code"] == "schedule_c_line_mismatch"
    assert refused["next_steps"] == ["finance_cli tax map set-line --year 2025 --category Workshops --line 27b"]
    fix = refused["next_steps"][0].split()[1:]
    assert _run(capsys, [*fix, "--commit", "--reason", "workshops are other expenses"])[0] == 0
    code, accepted = _run(capsys, add)
    assert code == 0, accepted


def test_map_list_shows_each_category_line_percentage_and_part_v_description(db_path: Path, capsys) -> None:
    _add_2025_row("cat-training", "Education & Training", "Other expenses", "27b")
    _add_2025_row("cat-dues", "Dues", "Other expenses", "27a")
    code, text = _cli(capsys, ["tax", "map", "list", "--year", "2025"])
    assert code == 0, text
    lines = text.splitlines()
    assert lines[0] == "Schedule C map TY2025: 18 categories (category -> line, deductible %)"
    row = next(line for line in lines if line.lstrip().startswith("Dining"))
    assert "-> Line 24b Deductible meals" in row and row.rstrip().endswith("50%")
    row = next(line for line in lines if line.lstrip().startswith("Education & Training"))
    assert "-> Line 27b Other expenses" in row and "100%  Part V: Education & Training" in row
    row = next(line for line in lines if line.lstrip().startswith("Dues "))
    assert "-> Line 27a Energy efficient commercial buildings deduction" in row
    assert "fix: finance_cli tax map set-line --year 2025 --category Dues --line 27b" in row
    assert lines[-1] == "Change a row: finance_cli tax map set-line --year 2025 --category '<category>' --line '<line>'"
    code, payload = _run(capsys, ["tax", "map", "list", "--year", "2025"])
    by_name = {row["category_name"]: row for row in payload["data"]["rows"]}
    assert by_name["Education & Training"]["part_v_description"] == "Education & Training"
    assert by_name["Advertising"]["part_v_description"] is None
    assert _map_count(2025) == 18
