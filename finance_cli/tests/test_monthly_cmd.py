"""Tests for the monthly pipeline runner command."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database


def _setup_db(tmp_path: Path, monkeypatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)
    return db_path


def _run_cli(args: list[str], capsys) -> tuple[int, dict]:
    code = main(args)
    payload = json.loads(capsys.readouterr().out)
    return code, payload


def _seed_transactions(db_path: Path, count: int = 5) -> list[str]:
    """Seed some uncategorized/unreviewed transactions and return their IDs."""
    ids = []
    with connect(db_path) as conn:
        for i in range(count):
            txn_id = uuid.uuid4().hex
            ids.append(txn_id)
            conn.execute(
                """
                INSERT INTO transactions (
                    id, date, description, amount_cents, source,
                    is_active, is_reviewed, category_id
                ) VALUES (?, '2026-02-01', ?, ?, 'csv_import', 1, 0, NULL)
                """,
                (txn_id, f"TEST MERCHANT {i}", -(1000 + i * 100)),
            )
        conn.commit()
    return ids


# ---------------------------------------------------------------------------
# Mock return values for each handler
# ---------------------------------------------------------------------------

_SYNC_RESULT = {
    "data": {
        "items_synced": 3, "items_skipped": 0, "items_failed": 0,
        "added": 47, "modified": 2, "removed": 0,
        "items_requested": 3, "total_elapsed_ms": 1200,
    },
    "summary": {"items_requested": 3, "items_synced": 3, "items_skipped": 0,
                "items_failed": 0, "added": 47, "modified": 2, "removed": 0},
    "cli_report": "synced",
}

_BALANCE_RESULT = {
    "data": {
        "items_refreshed": 3, "items_skipped": 0, "items_failed": 0,
        "accounts_updated": 5, "snapshots_updated": 5, "items_requested": 3,
    },
    "summary": {"items_requested": 3, "items_refreshed": 3, "items_skipped": 0,
                "items_failed": 0, "accounts_updated": 5, "snapshots_updated": 5},
    "cli_report": "refreshed",
}

_DEDUP_RESULT = {
    "data": {"total_matches": 2, "removed": 2, "dry_run": False,
             "account_id": None, "date_from": None, "date_to": None},
    "summary": {"total_matches": 2, "total_removed": 2, "key_only_count": 0},
    "cli_report": "2 duplicates removed",
}

_CAT_RESULT = {
    "data": {"updated": 34, "ambiguous": 0, "by_source": {"vendor_memory": 12, "keyword": 22}, "ai": None},
    "summary": {"total_transactions": 34, "total_amount": 0},
    "cli_report": "Auto-categorized 34 transactions",
}

_DETECT_RESULT = {
    "data": {"detected": 24, "inserted": 5, "updated": 3, "deactivated": 1, "would_change": 70,
             "recurring_flags_changed": 64, "recurring_patterns": 30, "recurring_txns": 120,
             "active_after": 26, "monthly_burn_after_cents": 147400},
    "summary": {"total_detected": 24},
    "cli_report": "detected=24",
}

# The apply path: monthly run previews unless it gets --commit (and a --reason for the ledger batches).
_COMMIT = ["--commit", "--reason", "monthly close"]

_EXPORT_RESULT = {
    "data": {"files": ["a.csv", "b.csv"], "rows": 100},
    "summary": {"total_transactions": 100, "total_files": 2},
    "cli_report": "Wrote 2 files",
}

_BURN_RESULT = {"active_subscriptions": 24, "monthly_burn_cents": 147400, "yearly_burn_cents": 1768800}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def db_env(tmp_path, monkeypatch):
    """Set up a test database and return the path."""
    db_path = _setup_db(tmp_path, monkeypatch)
    return db_path


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestFullPipeline:
    """Full pipeline — no sync, no AI."""

    def test_runs_dedup_categorize_detect(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"):
            with patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:
                mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
                code, payload = _run_cli(["monthly", "run", *_COMMIT, "--format", "json"], capsys)

        assert payload["status"] == "success"
        assert payload["command"] == "monthly run"
        steps = payload["data"]["steps"]
        assert steps["sync"]["status"] == "skipped"
        assert steps["balance"]["status"] == "skipped"
        assert steps["dedup"]["status"] == "success"
        assert steps["categorize"]["status"] == "success"
        assert steps["detect"]["status"] == "success"
        assert steps["export"]["status"] == "skipped"
        assert "health" in payload["data"]
        assert payload["summary"]["steps_skipped"] >= 2  # sync, balance, export

    @pytest.mark.parametrize("commit", [True, False])
    def test_dedup_reason_propagated(self, db_env, capsys, commit):
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.handle_cross_format", return_value=_DEDUP_RESULT) as mock_dedup, \
             patch("finance_cli.commands.cat.handle_auto_categorize", return_value=_CAT_RESULT), \
             patch("finance_cli.commands.subs.handle_detect", return_value=_DETECT_RESULT):
            args = ["monthly", "run", *(_COMMIT if commit else []), "--format", "json"]
            code, payload = _run_cli(args, capsys)

        assert code == 0
        assert payload["data"]["steps"]["dedup"]["status"] == "success"
        mock_dedup.assert_called_once()
        dedup_args = mock_dedup.call_args.args[0]
        assert dedup_args.reason == ("monthly close" if commit else None)
        assert dedup_args.commit is commit


class TestWithSync:
    """With --sync flag — mock Plaid handlers."""

    def test_sync_calls_plaid_handlers(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.monthly_cmd.config_status", create=True), \
             patch("finance_cli.commands.plaid_cmd.run_sync") as mock_sync, \
             patch("finance_cli.commands.plaid_cmd.refresh_balances") as mock_balance, \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:

            # Config says Plaid is ready
            mock_cfg_status = MagicMock(configured=True)
            # We need to patch the import inside handle_run
            with patch("finance_cli.plaid_client.config_status", return_value=mock_cfg_status):
                mock_sync.return_value = {
                    "items_synced": 3, "items_skipped": 0, "items_failed": 0,
                    "added": 47, "modified": 2, "removed": 0,
                    "items_requested": 3, "total_elapsed_ms": 1200,
                }
                mock_balance.return_value = {
                    "items_refreshed": 3, "items_skipped": 0, "items_failed": 0,
                    "accounts_updated": 5, "snapshots_updated": 5, "items_requested": 3,
                }
                mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})

                code, payload = _run_cli(
                    ["monthly", "run", "--sync", *_COMMIT, "--format", "json"], capsys
                )

        steps = payload["data"]["steps"]
        assert steps["sync"]["status"] == "success"
        assert steps["balance"]["status"] == "success"

    def test_dry_run_sync_skips_provider_writes(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch(
            "finance_cli.plaid_client.config_status",
            side_effect=AssertionError("dry-run monthly sync should not check Plaid"),
        ), patch(
            "finance_cli.commands.plaid_cmd.handle_sync",
            side_effect=AssertionError("dry-run monthly sync should not import"),
        ), patch(
            "finance_cli.commands.plaid_cmd.handle_balance_refresh",
            side_effect=AssertionError("dry-run monthly sync should not refresh balances"),
        ), patch(
            "finance_cli.commands.dedup_cmd.find_cross_format_duplicates"
        ) as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})

            code, payload = _run_cli(
                ["monthly", "run", "--sync", "--format", "json"],
                capsys,
            )

        assert code == 0
        steps = payload["data"]["steps"]
        assert steps["sync"] == {
            "status": "skipped",
            "result": None,
            "error": "dry-run preview skips provider sync",
        }
        assert steps["balance"] == {
            "status": "skipped",
            "result": None,
            "error": "dry-run preview skips balance refresh",
        }

    def test_sync_plaid_not_configured(self, db_env, capsys):
        """Plaid not configured -> skipped gracefully, not error."""
        _seed_transactions(db_env)
        mock_cfg = MagicMock(configured=False)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.plaid_client.config_status", return_value=mock_cfg), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", "--sync", *_COMMIT, "--format", "json"], capsys
            )

        steps = payload["data"]["steps"]
        assert steps["sync"]["status"] == "skipped"
        assert steps["balance"]["status"] == "skipped"
        assert "not configured" in (steps["sync"]["error"] or "").lower()


class TestWithAI:
    """With --ai flag."""

    def test_ai_flag_passed_to_categorize(self, db_env, capsys):
        _seed_transactions(db_env)
        captured_args = {}

        def fake_auto_categorize(ns, conn, rules_path=None):
            del rules_path
            captured_args["ai"] = ns.ai
            captured_args["commit"] = ns.commit
            return _CAT_RESULT

        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup, \
             patch("finance_cli.commands.cat.handle_auto_categorize", side_effect=fake_auto_categorize):
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", "--ai", *_COMMIT, "--format", "json"], capsys
            )

        assert captured_args["ai"] is True


class TestWithExportDir:
    """With --export-dir flag."""

    def test_export_called(self, db_env, capsys, tmp_path):
        _seed_transactions(db_env)
        export_dir = str(tmp_path / "wave_out")
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup, \
             patch("finance_cli.commands.export.export_wave") as mock_wave:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            mock_wave.return_value = {"files": ["a.csv"], "rows": 10}

            code, payload = _run_cli(
                ["monthly", "run", "--export-dir", export_dir, *_COMMIT, "--format", "json"],
                capsys,
            )

        steps = payload["data"]["steps"]
        assert steps["export"]["status"] == "success"
        mock_wave.assert_called_once()

    def test_dry_run_export_skips_file_writes(self, db_env, capsys, tmp_path):
        _seed_transactions(db_env)
        export_dir = str(tmp_path / "wave_out")
        with patch(
            "finance_cli.commands.export.handle_wave",
            side_effect=AssertionError("dry-run monthly export should not write files"),
        ), patch(
            "finance_cli.commands.dedup_cmd.find_cross_format_duplicates"
        ) as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})

            code, payload = _run_cli(
                [
                    "monthly",
                    "run",
                    "--export-dir",
                    export_dir,
                    "--format",
                    "json",
                ],
                capsys,
            )

        assert code == 0
        assert payload["data"]["steps"]["export"] == {
            "status": "skipped",
            "result": None,
            "error": "dry-run preview skips export",
        }


class TestPreview:
    """Default run: a preview."""

    def test_dry_run_no_commit(self, db_env, capsys):
        _seed_transactions(db_env)
        dedup_args_captured = {}

        def fake_cross_format(ns, conn):
            dedup_args_captured["commit"] = ns.commit
            return {**_DEDUP_RESULT, "data": {**_DEDUP_RESULT["data"], "removed": None, "would_remove": 2}}

        cat_args_captured = {}

        def fake_auto_categorize(ns, conn, rules_path=None):
            del rules_path
            cat_args_captured["commit"] = ns.commit
            return {**_CAT_RESULT, "data": {**_CAT_RESULT["data"], "updated": None, "would_update": 34}}

        with patch("finance_cli.commands.monthly_cmd.backup_database") as mock_backup, \
             patch("finance_cli.commands.dedup_cmd.handle_cross_format", side_effect=fake_cross_format), \
             patch("finance_cli.commands.cat.handle_auto_categorize", side_effect=fake_auto_categorize), \
             patch("finance_cli.commands.subs.handle_detect", return_value={
                 **_DETECT_RESULT,
                 "data": {**_DETECT_RESULT["data"], "would_insert": 5, "would_deactivate": 1},
             }):

            code, payload = _run_cli(
                ["monthly", "run", "--format", "json"], capsys
            )

        # backup_database should NOT be called in dry-run mode
        mock_backup.assert_not_called()
        assert code == 0
        assert payload["data"]["dry_run"] is True
        assert payload["cli_report"].splitlines()[0].startswith("[PREVIEW] Monthly Run:")
        assert "2 duplicates would be removed" in payload["cli_report"]
        assert "34 would be categorized" in payload["cli_report"]
        assert "26 active at $1,474/mo after commit (5 new, 1 to deactivate, 70 rows)" in payload["cli_report"]
        assert dedup_args_captured["commit"] is False
        assert cat_args_captured["commit"] is False

    def test_commit_without_reason_is_refused_before_any_write(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database") as mock_backup, \
             patch("finance_cli.commands.monthly_cmd.prune_analytics") as mock_prune:
            code, payload = _run_cli(["monthly", "run", "--commit", "--format", "json"], capsys)

        assert code != 0
        assert "reason is required to commit monthly run" in payload["error"]
        assert payload["next_steps"][0].startswith("finance_cli monthly run --month ")
        mock_backup.assert_not_called()
        mock_prune.assert_not_called()

    def test_tool_arguments_map_to_the_handler_in_one_place(self):
        from finance_cli.commands.monthly_cmd import run_arguments

        assert run_arguments({})["commit"] is False
        assert run_arguments({"dry_run": True})["commit"] is False
        applied = run_arguments({"month": "2026-06", "dry_run": False, "reason": "close", "skip": ["dedup"]})
        assert applied == {
            "month": "2026-06", "sync": False, "ai": False, "commit": True,
            "reason": "close", "skip": ["dedup"], "export_dir": None,
        }

    def test_preview_writes_nothing(self, db_env, capsys):
        """The default run is a preview: detection and the rest leave every ledger table as it was."""
        with connect(db_env) as conn:
            for days_ago in (90, 60, 30):
                conn.execute(
                    "INSERT INTO transactions (id, date, description, amount_cents, source)"
                    " VALUES (?, date('now', ?), 'Netflix', -1599, 'manual')",
                    (uuid.uuid4().hex, f"-{days_ago} days"),
                )
            conn.commit()

        def state() -> tuple:
            with connect(db_env) as conn:
                return tuple(
                    tuple(row) for row in conn.execute(
                        "SELECT (SELECT COUNT(*) FROM _sync_changelog), (SELECT SUM(is_recurring) FROM transactions),"
                        " (SELECT COUNT(*) FROM subscriptions), (SELECT COUNT(*) FROM ledger_batches)"
                    )
                )

        before = state()
        with patch("finance_cli.commands.monthly_cmd.backup_database") as mock_backup:
            code, payload = _run_cli(["monthly", "run", "--format", "json"], capsys)

        mock_backup.assert_not_called()
        assert code == 0 and payload["status"] == "success"
        detect = payload["data"]["steps"]["detect"]
        assert detect["status"] == "success"
        assert detect["result"]["data"]["would_change"] == 4  # 1 subscription + 3 recurring flags, all unwritten
        assert state() == before


class TestSkipFlags:
    """With --skip flags."""

    def test_skip_dedup_and_detect(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"):
            code, payload = _run_cli(
                ["monthly", "run", "--skip", "dedup", "--skip", "detect", "--format", "json"],
                capsys,
            )

        steps = payload["data"]["steps"]
        assert steps["dedup"]["status"] == "skipped"
        assert steps["detect"]["status"] == "skipped"
        assert steps["categorize"]["status"] == "success"

    def test_skip_all_steps(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"):
            code, payload = _run_cli(
                ["monthly", "run",
                 "--skip", "dedup", "--skip", "categorize", "--skip", "detect",
                 "--format", "json"],
                capsys,
            )

        steps = payload["data"]["steps"]
        assert steps["dedup"]["status"] == "skipped"
        assert steps["categorize"]["status"] == "skipped"
        assert steps["detect"]["status"] == "skipped"
        assert payload["summary"]["steps_skipped"] >= 5  # sync, balance, dedup, categorize, detect, export


class TestStepFailure:
    """One step errors, others still run."""

    def test_dedup_fails_others_continue(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates",
                   side_effect=RuntimeError("dedup boom")):
            code, payload = _run_cli(
                ["monthly", "run", *_COMMIT, "--format", "json"], capsys
            )

        steps = payload["data"]["steps"]
        assert steps["dedup"]["status"] == "error"
        assert "dedup boom" in steps["dedup"]["error"]
        # Other steps still ran
        assert steps["categorize"]["status"] == "success"
        assert steps["detect"]["status"] == "success"
        assert payload["summary"]["steps_failed"] >= 1

    def test_categorize_fails_others_continue(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup, \
             patch("finance_cli.commands.cat.handle_auto_categorize",
                   side_effect=RuntimeError("cat boom")):
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", *_COMMIT, "--format", "json"], capsys
            )

        steps = payload["data"]["steps"]
        assert steps["categorize"]["status"] == "error"
        assert "cat boom" in steps["categorize"]["error"]
        assert steps["dedup"]["status"] == "success"
        assert steps["detect"]["status"] == "success"


class TestHealthChecks:
    """Health check queries."""

    def test_health_counts(self, db_env, capsys):
        _seed_transactions(db_env, count=7)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", "--format", "json"], capsys
            )

        health = payload["data"]["health"]
        # We seeded 7 unreviewed + uncategorized transactions
        # categorize may have changed some, but at minimum they should be counted
        assert "unreviewed_count" in health
        assert "uncategorized_count" in health
        assert "null_use_type_count" in health
        assert isinstance(health["unreviewed_count"], int)
        assert isinstance(health["uncategorized_count"], int)
        assert isinstance(health["null_use_type_count"], int)

    def test_null_use_type_count_skips_payments_and_linked_transfer_legs(self, db_env, capsys):
        plain = _seed_transactions(db_env, count=2)
        payment, out_leg, in_leg = _seed_transactions(db_env, count=3)
        with connect(db_env) as conn:
            conn.execute("UPDATE transactions SET is_payment = 1 WHERE id = ?", (payment,))
            conn.execute("UPDATE transactions SET amount_cents = 2500 WHERE id = ?", (in_leg,))
            conn.execute("UPDATE transactions SET amount_cents = -2500 WHERE id = ?", (out_leg,))
            conn.execute(
                "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents) "
                "VALUES ('tl_monthly', 'own_account', 'matched', ?, ?, 2500)",
                (out_leg, in_leg),
            )
            conn.commit()
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(["monthly", "run", "--format", "json"], capsys)

        # Ledger health asks a use type of the plain rows only; a card payment and a linked transfer are neither.
        assert payload["data"]["health"]["null_use_type_count"] == len(plain)

    def test_budget_health_counts_and_cli_line(self, db_env, capsys):
        _seed_transactions(db_env, count=3)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup, \
             patch(
                 "finance_cli.budget_engine.budget_alerts",
                 return_value={
                     "month": "2026-02",
                     "days_elapsed": 10,
                     "days_remaining": 18,
                     "days_in_month": 28,
                     "alerts": [],
                     "ok_count": 0,
                     "over_count": 1,
                     "alert_count": 2,
                     "warn_count": 3,
                 },
             ):
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", "--format", "json"], capsys
            )

        health = payload["data"]["health"]
        assert health["budget_over_count"] == 1
        assert health["budget_alert_count"] == 2
        assert health["budget_warn_count"] == 3
        assert "Budget check: 1 over budget, 2 at risk, 3 warnings" in payload["cli_report"]


class TestPruningSafetyNet:
    def test_monthly_run_calls_observability_prune_hooks(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup, \
             patch("finance_cli.commands.monthly_cmd.prune_analytics") as mock_prune_analytics, \
             patch("finance_cli.commands.monthly_cmd.prune_perf_samples") as mock_prune_perf, \
             patch("finance_cli.commands.monthly_cmd.prune_frontend_logs") as mock_prune_frontend_logs, \
             patch("finance_cli.commands.monthly_cmd.prune_errors") as mock_prune_errors, \
             patch("finance_cli.commands.monthly_cmd.prune_cost_ledger") as mock_prune_cost:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})

            code, payload = _run_cli(["monthly", "run", *_COMMIT, "--format", "json"], capsys)

        assert payload["status"] == "success"
        mock_prune_analytics.assert_called_once()
        mock_prune_perf.assert_called_once()
        mock_prune_frontend_logs.assert_called_once()
        mock_prune_errors.assert_called_once()
        mock_prune_cost.assert_called_once()


class TestJSONOutput:
    """JSON output structure."""

    def test_data_steps_structure(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", "--format", "json"], capsys
            )

        assert "data" in payload
        data = payload["data"]
        assert "month" in data
        assert "elapsed_ms" in data
        assert isinstance(data["elapsed_ms"], int)
        assert "steps" in data
        assert "health" in data

        # Each step has status/result/error
        for step_name in ("sync", "balance", "dedup", "categorize", "detect", "export"):
            assert step_name in data["steps"], f"Missing step: {step_name}"
            step = data["steps"][step_name]
            assert "status" in step
            assert step["status"] in ("success", "error", "skipped")
            assert "result" in step
            assert "error" in step

        # Summary structure
        summary = payload["summary"]
        assert "steps_run" in summary
        assert "steps_succeeded" in summary
        assert "steps_failed" in summary
        assert "steps_skipped" in summary

    def test_cli_report_present(self, db_env, capsys):
        _seed_transactions(db_env)
        with patch("finance_cli.commands.monthly_cmd.backup_database"), \
             patch("finance_cli.commands.dedup_cmd.find_cross_format_duplicates") as mock_dedup:
            mock_dedup.return_value = MagicMock(matches=[], as_dict=lambda: {"matches": []})
            code, payload = _run_cli(
                ["monthly", "run", "--format", "json"], capsys
            )

        assert "cli_report" in payload
        report = payload["cli_report"]
        assert "Monthly Run:" in report
        assert "Unreviewed:" in report
        assert "Uncategorized:" in report
        assert "Unclassified:" in report
