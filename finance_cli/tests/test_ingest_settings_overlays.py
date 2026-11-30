from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database


def _run_cli(args: list[str], capsys) -> tuple[int, dict[str, Any]]:
    code = main(args)
    return code, json.loads(capsys.readouterr().out)


def _setting(db_path: Path, key: str) -> str | None:
    with connect(db_path) as conn:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    return row["value"] if row is not None else None


@pytest.mark.parametrize("preexisting", [False, True], ids=["new-setting", "existing-setting"])
@pytest.mark.parametrize("overlay", ["labels", "patterns", "routes"])
def test_labels_patterns_routes_add_preview_then_commit(
    tmp_path: Path, monkeypatch, capsys, overlay: str, preexisting: bool
) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    if overlay == "labels":
        command = [
            "ingest", "labels", "add", "--figure", "closing",
            "--label", "Ending Statement Balance",
        ]
        settings_key = "statement_summary_labels"
        op = "ingest.labels.add"
        prior = {"opening": ["Previous Book Balance"], "closing": ["Prior Closing Balance"]}
        expected = {
            **(prior if preexisting else {}),
            "closing": (["Prior Closing Balance"] if preexisting else []) + ["Ending Statement Balance"],
        }
    elif overlay == "patterns":
        command = [
            "ingest", "sections", "patterns", "add", "--kind", "savings",
            "--pattern", "Liquid Reserve",
        ]
        settings_key = "statement_section_patterns"
        op = "ingest.sections.patterns.add"
        prior = [{"kind": "checking", "pattern": "Everyday Checking"}]
        expected = (prior if preexisting else []) + [{"kind": "savings", "pattern": "Liquid Reserve"}]
    else:
        route = {
            "match": {"last4": "1234", "filename_glob": "combined*.pdf"},
            "account_id": "acct-checking",
        }
        account_map = tmp_path / "routes.json"
        account_map.write_text(json.dumps([route]), encoding="utf-8")
        command = ["ingest", "routes", "add", "--account-map", str(account_map)]
        settings_key = "ingest_routes"
        op = "ingest.routes.add"
        prior = [{"match": {"last4": "5678"}, "account_id": "acct-checking"}]
        expected = (prior if preexisting else []) + [route]
        with connect(db_path) as conn:
            conn.execute(
                "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
                "VALUES (?, ?, ?, ?, ?)",
                ("acct-checking", "Test Bank", "Checking 1234", "checking", "1234"),
            )
            conn.commit()

    # Preserve the exact stored representation, not just its decoded contents.
    prior_value = json.dumps(prior, indent=2) if preexisting else None
    if preexisting:
        with connect(db_path) as conn:
            conn.execute("INSERT INTO settings (key, value) VALUES (?, ?)", (settings_key, prior_value))
            conn.commit()

    code, payload = _run_cli(command, capsys)
    assert code == 0, payload
    preview = payload["data"]
    envelope_fields = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}
    assert envelope_fields <= preview.keys()
    assert preview["dry_run"] is True
    assert preview["would_change"] == 1
    assert preview["batch_id"] is None
    assert preview["backup_path"] is None
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", preview["plan_hash"])
    assert "--commit" in preview["next"]
    assert "--reason" in preview["next"]
    assert f"--expect-plan {preview['plan_hash']}" in preview["next"]
    assert _setting(db_path, settings_key) == prior_value
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM ledger_batch_rows").fetchone()[0] == 0

    code, payload = _run_cli(command + ["--commit"], capsys)
    assert code != 0
    assert "--reason" in payload["error"]
    assert _setting(db_path, settings_key) == prior_value
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM ledger_batch_rows").fetchone()[0] == 0

    reason = f"Support printed statement {overlay}"
    code, payload = _run_cli(
        command + ["--commit", "--reason", reason, "--expect-plan", preview["plan_hash"]], capsys
    )
    assert code == 0, payload
    committed = payload["data"]
    assert envelope_fields <= committed.keys()
    assert committed["dry_run"] is False
    assert committed["would_change"] == 1
    assert committed["plan_hash"] == preview["plan_hash"]
    assert committed["batch_id"]
    assert committed["backup_path"]
    assert f"ledger undo {committed['batch_id']}" in committed["next"]
    stored_value = _setting(db_path, settings_key)
    assert json.loads(stored_value) == expected
    with connect(db_path) as conn:
        batches = conn.execute(
            "SELECT id, op, reason, plan_hash, rows_changed, status FROM ledger_batches"
        ).fetchall()
        assert len(batches) == 1
        assert dict(batches[0]) == {
            "id": committed["batch_id"],
            "op": op,
            "reason": reason,
            "plan_hash": preview["plan_hash"],
            "rows_changed": 1,
            "status": "committed",
        }
        rows = conn.execute(
            "SELECT table_name, row_pk, old_json, new_json FROM ledger_batch_rows WHERE batch_id = ?",
            (committed["batch_id"],),
        ).fetchall()
        assert len(rows) == 1
        row = rows[0]
        assert (row["table_name"], row["row_pk"]) == ("settings", settings_key)
        old_row = json.loads(row["old_json"]) if row["old_json"] is not None else None
        assert old_row == ({"key": settings_key, "value": prior_value} if preexisting else None)
        assert json.loads(row["new_json"]) == {"key": settings_key, "value": stored_value}

    undo_command = ["ledger", "undo", committed["batch_id"]]
    code, payload = _run_cli(undo_command, capsys)
    assert code == 0, payload
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["would_change"] == 1
    assert _setting(db_path, settings_key) == stored_value

    code, payload = _run_cli(
        undo_command + ["--commit", "--reason", "Restore prior statement settings"], capsys
    )
    assert code == 0, payload
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["would_change"] == 1
    assert payload["data"]["batch_id"] != committed["batch_id"]
    assert _setting(db_path, settings_key) == prior_value
