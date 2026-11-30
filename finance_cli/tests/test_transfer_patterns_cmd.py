from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli.commands import ledger_cmd, txn as txn_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.transfer_pairs import SETTINGS_KEY_PATTERNS, load_transfer_patterns


@pytest.fixture()
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    return path


def _args(**overrides) -> Namespace:
    base = dict(kind="wallet_funding", contains="Acme Wallet Load", commit=False, reason=None, expect_plan=None)
    base.update(overrides)
    return Namespace(**base)


def _setting(conn) -> str | None:
    row = conn.execute("SELECT value FROM settings WHERE key = ?", (SETTINGS_KEY_PATTERNS,)).fetchone()
    return row["value"] if row else None


def _counts(conn) -> tuple[int, int, int]:
    return (
        conn.execute("SELECT COUNT(*) FROM settings").fetchone()[0],
        conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0],
        conn.execute("SELECT COUNT(*) FROM ledger_batch_rows").fetchone()[0],
    )


def test_pattern_add_previews_by_default(db_path: Path) -> None:
    with connect(db_path) as conn:
        before = _counts(conn)
        result = txn_cmd.handle_transfers_pattern_add(_args(), conn)
        data = result["data"]
        assert data["dry_run"] is True
        assert data["would_change"] == 1
        assert data["batch_id"] is None and data["backup_path"] is None
        assert data["plan_hash"].startswith("sha256:")
        assert "--commit" in data["next"] and "--expect-plan" in data["next"]
        assert _counts(conn) == before
        assert _setting(conn) is None
        assert "acme wallet load" not in load_transfer_patterns(conn)["wallet_funding"]


def test_pattern_add_commit_requires_reason(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValidationError, match="--reason"):
            txn_cmd.handle_transfers_pattern_add(_args(commit=True), conn)
        assert _setting(conn) is None


def test_pattern_add_validates_kind_and_contains(db_path: Path) -> None:
    from finance_cli.transfer_pairs import add_transfer_pattern

    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="kind"):
            add_transfer_pattern(conn, kind="bogus", contains="x")
        with pytest.raises(ValueError, match="contains"):
            add_transfer_pattern(conn, kind="own_account", contains="   ")


def test_pattern_add_commit_records_batch_and_undo_restores(db_path: Path) -> None:
    with connect(db_path) as conn:
        preview = txn_cmd.handle_transfers_pattern_add(_args(), conn)["data"]
        committed = txn_cmd.handle_transfers_pattern_add(
            _args(commit=True, reason="new wallet", expect_plan=preview["plan_hash"]), conn
        )["data"]
        assert committed["dry_run"] is False and committed["batch_id"]
        assert json.loads(_setting(conn)) == [{"contains": "acme wallet load", "kind": "wallet_funding"}]
        assert "acme wallet load" in load_transfer_patterns(conn)["wallet_funding"]

        batch = conn.execute("SELECT op, reason, status, rows_changed FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
        assert (batch["op"], batch["reason"], batch["status"], batch["rows_changed"]) == (
            "transfers.pattern.add",
            "new wallet",
            "committed",
            1,
        )
        row = conn.execute(
            "SELECT table_name, row_pk FROM ledger_batch_rows WHERE batch_id = ?", (committed["batch_id"],)
        ).fetchone()
        assert (row["table_name"], row["row_pk"]) == ("settings", SETTINGS_KEY_PATTERNS)

        # Adding the same hint again is a no-op with no new batch.
        again = txn_cmd.handle_transfers_pattern_add(_args(commit=True, reason="dup"), conn)["data"]
        assert again["would_change"] == 0 and again["batch_id"] is None

        undo = ledger_cmd.handle_undo(
            Namespace(batch_id=committed["batch_id"], id_opt=None, commit=True, reason="revert hint", reuse_backup_minutes=10),
            conn,
        )
        assert undo["data"]["dry_run"] is False
        assert _setting(conn) is None
        assert "acme wallet load" not in load_transfer_patterns(conn)["wallet_funding"]


def test_second_pattern_updates_existing_setting_and_undo_restores_prior_value(db_path: Path) -> None:
    with connect(db_path) as conn:
        txn_cmd.handle_transfers_pattern_add(_args(commit=True, reason="first"), conn)
        first_value = _setting(conn)
        second = txn_cmd.handle_transfers_pattern_add(
            _args(kind="own_account", contains="Move Money", commit=True, reason="second"), conn
        )["data"]
        assert len(json.loads(_setting(conn))) == 2
        ledger_cmd.handle_undo(
            Namespace(batch_id=second["batch_id"], id_opt=None, commit=True, reason="revert", reuse_backup_minutes=10),
            conn,
        )
        assert _setting(conn) == first_value


def test_pattern_list_shows_packaged_and_user(db_path: Path) -> None:
    with connect(db_path) as conn:
        txn_cmd.handle_transfers_pattern_add(_args(commit=True, reason="first"), conn)
        data = txn_cmd.handle_transfers_pattern_list(Namespace(), conn)["data"]
    assert data["user"]["wallet_funding"] == ["acme wallet load"]
    assert data["packaged"]["processor_payout"]
    assert "acme wallet load" in data["effective"]["wallet_funding"]
    assert data["config"]["lag_days"] == 5
