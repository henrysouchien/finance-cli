from __future__ import annotations

import json
import sqlite3
from types import SimpleNamespace
import uuid
from pathlib import Path

import pytest

from finance_cli import analytics, cost_tracking
from finance_cli.__main__ import main
from finance_cli.category_seed import CATEGORY_HIERARCHY, INCOME_NAMES, seed_canonical_categories
from finance_cli.commands import setup_cmd
from finance_cli.db import connect, initialize_database, set_cli_context
from finance_cli.plaid_client import PlaidConfigStatus
from finance_cli.user_rules import CANONICAL_CATEGORIES


def _run_cli(args: list[str], capsys) -> tuple[int, dict]:
    code = main(args)
    payload = json.loads(capsys.readouterr().out)
    return code, payload


def _check_exit(payload: dict) -> int:
    """The exit code of ``setup check``: nonzero exactly when a check FAILs."""
    return 1 if any(check["status"] == "FAIL" for check in payload["data"]["checks"]) else 0


def _configure_paths(tmp_path: Path, monkeypatch, *, disable_dotenv: bool = True) -> tuple[Path, Path, Path]:
    db_path = tmp_path / "finance.db"
    env_path = tmp_path / ".env"
    rules_path = tmp_path / "rules.yaml"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_ENV_FILE", str(env_path))
    if disable_dotenv:
        monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    else:
        monkeypatch.delenv("FINANCE_CLI_DISABLE_DOTENV", raising=False)
    return db_path, env_path, rules_path


def _check_by_id(payload: dict, check_id: str) -> dict:
    for check in payload["data"]["checks"]:
        if check["id"] == check_id:
            return check
    raise AssertionError(f"check not found: {check_id}")


def test_setup_init_seeds_all_categories_with_hierarchy(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path, env_path, rules_path = _configure_paths(tmp_path, monkeypatch)

    code, payload = _run_cli(["setup", "init"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "setup.init"
    assert payload["data"]["categories"]["expected_total"] == len(CANONICAL_CATEGORIES)
    assert env_path.exists()
    assert rules_path.exists()

    with connect(db_path) as conn:
        rows = conn.execute(
            "SELECT id, name, parent_id, level, is_income, is_system FROM categories ORDER BY name ASC"
        ).fetchall()

    assert len(rows) == len(CANONICAL_CATEGORIES)
    by_name = {str(row["name"]): row for row in rows}

    for parent_name, children in CATEGORY_HIERARCHY.items():
        parent_row = by_name[parent_name]
        assert parent_row["parent_id"] is None
        assert int(parent_row["level"]) == 0
        assert int(parent_row["is_system"]) == 1
        expected_is_income = int(parent_name in INCOME_NAMES)
        assert int(parent_row["is_income"]) == expected_is_income

        for child_name in children:
            child_row = by_name[child_name]
            assert str(child_row["parent_id"]) == str(parent_row["id"])
            assert int(child_row["level"]) == 1
            assert int(child_row["is_system"]) == 1
            expected_child_income = int(child_name in INCOME_NAMES)
            assert int(child_row["is_income"]) == expected_child_income


def test_setup_init_is_idempotent(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)

    first_code, _ = _run_cli(["setup", "init"], capsys)
    assert first_code == 0

    second_code, second_payload = _run_cli(["setup", "init"], capsys)
    assert second_code == 0
    assert second_payload["data"]["categories"]["created"] == 0
    assert second_payload["data"]["categories"]["updated"] == 0
    assert set(second_payload["data"]["schedule_c_map"].values()) == {0}


def test_setup_init_maps_business_categories_to_schedule_c_lines(tmp_path: Path, monkeypatch, capsys) -> None:
    """A new ledger's business rows reach the return without a prior year's map to roll forward."""
    from finance_cli.commands import ledger_cmd

    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    code, payload = _run_cli(["setup", "init"], capsys)
    assert code == 0
    assert all(count > 0 for count in payload["data"]["schedule_c_map"].values())
    with connect(db_path) as conn:
        category = conn.execute("SELECT id FROM categories WHERE name = 'Software & Subscriptions'").fetchone()["id"]
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        conn.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, use_type, "
            "category_id, source) VALUES ('t', 'acct', 'k', '2025-03-01', 'Hosting', -1200, 'Business', ?, 'manual')",
            (category,),
        )
        conn.commit()
        health = ledger_cmd.compute_ledger_health(conn, 2025)
    assert health["checks"]["schedule_c_unmapped"]["ok"], health["checks"]["schedule_c_unmapped"]


def test_setup_init_reconciles_existing_wrong_category_state(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    initialize_database(db_path)

    with connect(db_path) as conn:
        other_id = uuid.uuid4().hex
        income_id = uuid.uuid4().hex
        salary_id = uuid.uuid4().hex
        conn.execute(
            "INSERT INTO categories (id, name, parent_id, level, is_income, is_system) VALUES (?, 'Other', NULL, 0, 0, 0)",
            (other_id,),
        )
        conn.execute(
            "INSERT INTO categories (id, name, parent_id, level, is_income, is_system) VALUES (?, 'Income', ?, 1, 0, 0)",
            (income_id, other_id),
        )
        conn.execute(
            "INSERT INTO categories (id, name, parent_id, level, is_income, is_system) VALUES (?, 'Income: Salary', ?, 0, 0, 0)",
            (salary_id, other_id),
        )
        conn.commit()

    code, payload = _run_cli(["setup", "init"], capsys)
    assert code == 0
    assert payload["data"]["categories"]["updated"] >= 2

    with connect(db_path) as conn:
        income = conn.execute(
            "SELECT id, parent_id, level, is_income, is_system FROM categories WHERE name = 'Income'"
        ).fetchone()
        salary = conn.execute(
            "SELECT parent_id, level, is_income, is_system FROM categories WHERE name = 'Income: Salary'"
        ).fetchone()

    assert income is not None
    assert salary is not None
    assert income["parent_id"] is None
    assert int(income["level"]) == 0
    assert int(income["is_income"]) == 1
    assert int(income["is_system"]) == 1
    assert str(salary["parent_id"]) == str(income["id"])
    assert int(salary["level"]) == 1
    assert int(salary["is_income"]) == 1
    assert int(salary["is_system"]) == 1


def test_setup_init_dry_run_makes_no_changes(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path, env_path, rules_path = _configure_paths(tmp_path, monkeypatch)

    code, payload = _run_cli(["setup", "init", "--dry-run"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["categories"]["would_create"] == len(CANONICAL_CATEGORIES)
    assert env_path.exists() is False
    assert rules_path.exists() is False

    with connect(db_path) as conn:
        count = conn.execute("SELECT COUNT(*) AS n FROM categories").fetchone()["n"]
    assert count == 0
    assert all(count > 0 for count in payload["data"]["schedule_c_map"].values())
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM schedule_c_map").fetchone()["n"] == 0


def test_setup_init_does_not_overwrite_existing_env(tmp_path: Path, monkeypatch, capsys) -> None:
    _, env_path, _ = _configure_paths(tmp_path, monkeypatch)
    original = "EXISTING=1\n"
    env_path.write_text(original, encoding="utf-8")

    code, payload = _run_cli(["setup", "init"], capsys)
    assert code == 0
    assert payload["data"]["env_template"]["created"] is False
    assert env_path.read_text(encoding="utf-8") == original


def test_handle_init_gateway_skips_env_and_rules(tmp_path: Path, monkeypatch) -> None:
    db_path, env_path, rules_path = _configure_paths(tmp_path, monkeypatch)
    initialize_database(db_path)

    with connect(db_path) as conn:
        result = setup_cmd.handle_init(SimpleNamespace(dry_run=False, gateway=True), conn)

    assert result["data"]["env_template"]["skipped"] is True
    assert result["data"]["rules_file"]["skipped"] is True
    assert result["data"]["env_template"]["path"] is None
    assert result["data"]["rules_file"]["path"] is None
    assert env_path.exists() is False
    assert rules_path.exists() is False

    with connect(db_path) as conn:
        count = conn.execute("SELECT COUNT(*) AS n FROM categories").fetchone()["n"]

    assert count == len(CANONICAL_CATEGORIES)


def test_handle_init_gateway_preserves_response_schema(tmp_path: Path, monkeypatch) -> None:
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    initialize_database(db_path)

    with connect(db_path) as conn:
        result = setup_cmd.handle_init(SimpleNamespace(dry_run=True, gateway=True), conn)

    assert set(result["data"]["env_template"]) == {"path", "created", "would_create", "dry_run", "skipped"}
    assert set(result["data"]["rules_file"]) == {
        "path",
        "created",
        "source_path",
        "would_create",
        "dry_run",
        "skipped",
    }
    assert result["data"]["env_template"]["path"] is None
    assert result["data"]["env_template"]["created"] is False
    assert result["data"]["env_template"]["would_create"] is False
    assert result["data"]["env_template"]["dry_run"] is True
    assert result["data"]["rules_file"]["path"] is None
    assert result["data"]["rules_file"]["created"] is False
    assert result["data"]["rules_file"]["source_path"] is None
    assert result["data"]["rules_file"]["would_create"] is False
    assert result["data"]["rules_file"]["dry_run"] is True


def test_handle_init_cli_unchanged(tmp_path: Path, monkeypatch) -> None:
    db_path, env_path, rules_path = _configure_paths(tmp_path, monkeypatch)
    initialize_database(db_path)

    with connect(db_path) as conn:
        result = setup_cmd.handle_init(SimpleNamespace(dry_run=False), conn)

    assert result["data"]["env_template"]["created"] is True
    assert result["data"]["env_template"]["path"] == str(env_path.resolve())
    assert "skipped" not in result["data"]["env_template"]
    assert result["data"]["rules_file"]["created"] is True
    assert result["data"]["rules_file"]["path"] == str(rules_path.resolve())
    assert "skipped" not in result["data"]["rules_file"]
    assert env_path.exists() is True
    assert rules_path.exists() is True


def test_setup_check_reports_missing_plaid_as_fail(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=False, has_sdk=False, missing_env=["PLAID_CLIENT_ID"], env=None),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )

    code, payload = _run_cli(["setup", "check"], capsys)
    assert (code, payload["status"]) == (1, "not_ready")
    plaid_check = _check_by_id(payload, "plaid")
    assert plaid_check["status"] == "FAIL"

    # The CLI form still prints the whole report, and exits nonzero.
    assert main(["setup", "check", "--format", "cli"]) == 1
    report = capsys.readouterr().out
    assert "[FAIL] Plaid:" in report
    assert f"fail={payload['data']['counts']['fail']}" in report


def test_setup_check_warns_when_aws_missing(tmp_path: Path, monkeypatch, capsys) -> None:
    _, env_path, _ = _configure_paths(tmp_path, monkeypatch)
    env_path.write_text("PLAID_CLIENT_ID=a\n", encoding="utf-8")
    _run_cli(["setup", "init"], capsys)

    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": False, "region": None, "region_source": None, "error": "AWS region missing"},
    )

    code, payload = _run_cli(["setup", "check"], capsys)
    assert code == _check_exit(payload)
    aws_check = _check_by_id(payload, "aws")
    assert aws_check["status"] == "WARN"


def test_setup_check_reports_env_path_when_dotenv_disabled(tmp_path: Path, monkeypatch, capsys) -> None:
    _, env_path, _ = _configure_paths(tmp_path, monkeypatch, disable_dotenv=True)
    env_path.write_text("PLAID_CLIENT_ID=a\n", encoding="utf-8")

    code, payload = _run_cli(["setup", "check"], capsys)
    assert code == _check_exit(payload)
    dotenv_check = _check_by_id(payload, "dotenv")
    assert str(env_path.resolve()) in dotenv_check["detail"]


@pytest.mark.parametrize(
    ("candidate_table", "marked_table", "expected_status"),
    [
        (None, None, "OK"),
        ("contractors", None, "WARN"),
        ("mileage_log", None, "WARN"),
        ("manual_unbatched_transactions", None, "OK"),
        (None, "contractors", "WARN"),
        (None, "mileage_log", "WARN"),
    ],
)
def test_seed_data_check_reports_candidates_and_marked_rows(
    monkeypatch, candidate_table, marked_table, expected_status
) -> None:
    report = {
        "contractors": [],
        "mileage_log": [],
        "manual_unbatched_transactions": [],
        "already_marked": {"contractors": 0, "mileage_log": 0},
        "total_candidates": 0,
    }
    if candidate_table is not None:
        report[candidate_table] = [{"id": "review-me", "is_active": 1}]
        report["total_candidates"] = int(candidate_table != "manual_unbatched_transactions")
    if marked_table is not None:
        report["already_marked"][marked_table] = 2
    conn = object()
    calls = []

    def _scan(actual_conn, year=None):
        calls.append((actual_conn, year))
        return report

    monkeypatch.setattr(setup_cmd.db_cmd, "scan_seed_data", _scan)
    check = setup_cmd._check_seed_data(conn=conn, db_path=None, year=2025, probe=False)

    assert calls == [(conn, 2025)]
    assert check["id"] == "seed_data"
    assert check["status"] == expected_status
    for field, value in report.items():
        assert check[field] == value
    assert "manual unbatched transactions=" in check["detail"]
    assert "(report-only)" in check["detail"]
    assert f"already marked seed/demo contractors={report['already_marked']['contractors']}" in check["detail"]
    assert f"trips={report['already_marked']['mileage_log']}" in check["detail"]
    if expected_status == "WARN":
        assert check["next_step"] == "finance_cli db seed scan"
    else:
        assert "next_step" not in check


@pytest.mark.parametrize("profile", [None, "tax"])
@pytest.mark.parametrize("has_seed_data", [False, True])
def test_setup_check_includes_seed_data_once(
    tmp_path: Path, monkeypatch, capsys, profile, has_seed_data
) -> None:
    _configure_paths(tmp_path, monkeypatch)
    if profile == "tax":
        _tax_profile_env(tmp_path, monkeypatch)
    calls = []
    report = {
        "contractors": [],
        "mileage_log": [],
        "manual_unbatched_transactions": [],
        "already_marked": {"contractors": int(has_seed_data), "mileage_log": 0},
        "total_candidates": 0,
    }

    def _scan(conn, year=None):
        assert conn.execute("SELECT 1").fetchone()[0] == 1
        calls.append(year)
        return report

    monkeypatch.setattr(setup_cmd.db_cmd, "scan_seed_data", _scan)
    args = ["setup", "check"]
    if profile == "tax":
        args.extend(["--profile", "tax", "--year", "2025"])
    code, payload = _run_cli(args, capsys)

    assert code == _check_exit(payload)
    assert calls == ([2025, 2025] if profile == "tax" else [None])
    assert [check["id"] for check in payload["data"]["checks"]].count("seed_data") == 1
    check = _check_by_id(payload, "seed_data")
    assert check["status"] == ("WARN" if has_seed_data else "OK")
    assert check["already_marked"] == report["already_marked"]
    if profile == "tax":
        assert check["scope"] == "server"
        assert [row["id"] for row in payload["data"]["checks"]].count("ledger_health") == 1
        assert _check_by_id(payload, "ledger_health")["year"] == 2025
    if has_seed_data:
        assert check["next_step"] == "finance_cli db seed scan"
        assert payload["data"]["next_steps"].count("finance_cli db seed scan") == 1
    else:
        assert "next_step" not in check
        assert "finance_cli db seed scan" not in payload["data"]["next_steps"]


def test_setup_connect_preflight_failure_does_not_open_browser(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    opened: list[str] = []
    monkeypatch.setattr("finance_cli.commands.setup_cmd.webbrowser.open", lambda url: opened.append(url))
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=False, has_sdk=False, missing_env=["PLAID_CLIENT_ID"], env=None),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.create_hosted_link_session",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("should not create session")),
    )

    code, payload = _run_cli(["setup", "connect", "--open-browser"], capsys)
    assert code == 1
    assert payload["status"] == "error"
    assert opened == []


def test_setup_connect_preflight_failure_does_not_send_alerts(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    alert_calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        "finance_cli.error_capture.alerts",
        SimpleNamespace(send=lambda body, channel: alert_calls.append((body, channel))),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=False, has_sdk=False, missing_env=["PLAID_CLIENT_ID"], env=None),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )

    code, payload = _run_cli(["setup", "connect", "--open-browser"], capsys)

    assert code == 1
    assert payload["status"] == "error"
    assert alert_calls == []


def test_setup_connect_aws_preflight_failure_does_not_open_browser(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    opened: list[str] = []
    monkeypatch.setattr("finance_cli.commands.setup_cmd.webbrowser.open", lambda url: opened.append(url))
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": False, "region": None, "region_source": None, "error": "AWS region missing"},
    )

    code, payload = _run_cli(["setup", "connect", "--open-browser"], capsys)
    assert code == 1
    assert payload["status"] == "error"
    assert opened == []


def test_setup_connect_success_scopes_sync_and_balance_to_new_item(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    opened: list[str] = []
    captured: dict[str, str] = {}
    monkeypatch.setattr("finance_cli.commands.setup_cmd.webbrowser.open", lambda url: opened.append(url))
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.create_hosted_link_session",
        lambda conn, user_id, include_balance=True, include_liabilities=False: {
            "link_token": "link-token",
            "hosted_link_url": "https://plaid.test/link",
            "requested_products": ["transactions"],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.complete_link_session",
        lambda conn, user_id, link_token, timeout_seconds, requested_products=None: {
            "plaid_item_id": "item_new_123",
            "institution_name": "Test Bank",
        },
    )

    def _fake_sync(conn, days=None, item_id=None, force_refresh=False, region_name=None):
        captured["sync_item_id"] = str(item_id)
        return {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "added": 5,
            "modified": 0,
            "removed": 0,
            "total_elapsed_ms": 10,
            "errors": [],
            "items": [],
        }

    def _fake_refresh(conn, item_id=None, force_refresh=False, region_name=None):
        captured["refresh_item_id"] = str(item_id)
        return {
            "items_requested": 1,
            "items_refreshed": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "accounts_updated": 2,
            "snapshots_updated": 2,
            "errors": [],
            "items": [],
        }

    monkeypatch.setattr("finance_cli.commands.setup_cmd.run_sync", _fake_sync)
    monkeypatch.setattr("finance_cli.commands.setup_cmd.refresh_balances", _fake_refresh)

    code, payload = _run_cli(["setup", "connect"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["session"]["hosted_link_url"] == "https://plaid.test/link"
    assert captured["sync_item_id"] == "item_new_123"
    assert captured["refresh_item_id"] == "item_new_123"
    assert opened == []


def test_setup_connect_skip_sync_skips_sync_and_balance(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.create_hosted_link_session",
        lambda conn, user_id, include_balance=True, include_liabilities=False: {
            "link_token": "link-token",
            "hosted_link_url": "https://plaid.test/link",
            "requested_products": ["transactions"],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.complete_link_session",
        lambda conn, user_id, link_token, timeout_seconds, requested_products=None: {
            "plaid_item_id": "item_new_123",
            "institution_name": "Test Bank",
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.run_sync",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("sync should be skipped")),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.refresh_balances",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("refresh should be skipped")),
    )

    code, payload = _run_cli(["setup", "connect", "--skip-sync"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["post_link"]["skipped"] is True


def test_setup_connect_open_browser_flag_opens_browser(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    opened: list[str] = []
    monkeypatch.setattr("finance_cli.commands.setup_cmd.webbrowser.open", lambda url: opened.append(url))
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.create_hosted_link_session",
        lambda conn, user_id, include_balance=True, include_liabilities=False: {
            "link_token": "link-token",
            "hosted_link_url": "https://plaid.test/link",
            "requested_products": ["transactions"],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.complete_link_session",
        lambda conn, user_id, link_token, timeout_seconds, requested_products=None: {
            "plaid_item_id": "item_new_123",
            "institution_name": "Test Bank",
        },
    )

    code, payload = _run_cli(["setup", "connect", "--skip-sync", "--open-browser"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert opened == ["https://plaid.test/link"]


def test_setup_connect_reports_partial_success_when_sync_fails(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.create_hosted_link_session",
        lambda conn, user_id, include_balance=True, include_liabilities=False: {
            "link_token": "link-token",
            "hosted_link_url": "https://plaid.test/link",
            "requested_products": ["transactions"],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.complete_link_session",
        lambda conn, user_id, link_token, timeout_seconds, requested_products=None: {
            "plaid_item_id": "item_new_123",
            "institution_name": "Test Bank",
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.run_sync",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("sync exploded")),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.refresh_balances",
        lambda conn, item_id=None, force_refresh=False, region_name=None: {
            "items_requested": 1,
            "items_refreshed": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "accounts_updated": 1,
            "snapshots_updated": 1,
            "errors": [],
            "items": [],
        },
    )

    code, payload = _run_cli(["setup", "connect"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["partial_success"] is True
    assert "sync failed" in payload["data"]["partial_errors"][0]


def test_setup_connect_timeout_returns_error(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.create_hosted_link_session",
        lambda conn, user_id, include_balance=True, include_liabilities=False: {
            "link_token": "link-token",
            "hosted_link_url": "https://plaid.test/link",
            "requested_products": ["transactions"],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.complete_link_session",
        lambda conn, user_id, link_token, timeout_seconds, requested_products=None: (_ for _ in ()).throw(
            RuntimeError("Timed out waiting for Plaid Link completion")
        ),
    )

    code, payload = _run_cli(["setup", "connect"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["hosted_link_url"] == "https://plaid.test/link"
    assert "Timed out" in payload["data"]["error"]
    assert payload["summary"]["linked"] is False


def test_setup_status_delegates_to_db_and_plaid_handlers(tmp_path: Path, monkeypatch, capsys) -> None:
    _configure_paths(tmp_path, monkeypatch)
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._run_env_checks",
        lambda conn, db_path=None, rules_path=None: {
            "ready": True,
            "checks": [],
            "counts": {"ok": 1, "warn": 0, "fail": 0},
            "next_steps": [],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.db_cmd.handle_status",
        lambda args, conn: {"data": {"transaction_counts": {"active": 7}}},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.plaid_cmd.handle_status",
        lambda args, conn: {
            "data": {
                "items": [
                    {
                        "plaid_item_id": "item_1",
                        "access_token_ref": "secret/item_1",
                        "sync_cursor": "cursor-secret",
                        "has_token_ref": True,
                    }
                ],
                "active_count": 1,
            }
        },
    )

    code, payload = _run_cli(["setup", "status"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["db"] == {"transaction_counts": {"active": 7}}
    assert payload["data"]["plaid"] == {
        "items": [{"plaid_item_id": "item_1", "has_token_ref": True}],
        "active_count": 1,
        "token_missing_count": 0,
    }
    assert "access_token_ref" not in payload["data"]["plaid"]["items"][0]
    assert "sync_cursor" not in payload["data"]["plaid"]["items"][0]


def test_setup_status_env_check_uses_explicit_rules_path(tmp_path: Path, monkeypatch) -> None:
    db_path, env_path, default_rules_path = _configure_paths(tmp_path, monkeypatch)
    ai_checks = []

    def check_ai_keys(**kwargs):
        ai_checks.append(kwargs)
        return []

    monkeypatch.setattr(setup_cmd, "_check_ai_keys", check_ai_keys)
    env_path.write_text("PLAID_CLIENT_ID=test\n", encoding="utf-8")
    explicit_rules_path = tmp_path / "user" / "rules.yaml"
    explicit_rules_path.parent.mkdir()
    explicit_rules_path.write_text("{}\n", encoding="utf-8")
    assert default_rules_path.exists() is False
    initialize_database(db_path)

    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._aws_readiness",
        lambda: {"ok": True, "region": "us-east-1", "region_source": "AWS_DEFAULT_REGION", "error": None},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.db_cmd.handle_status",
        lambda args, conn: {"data": {"transaction_counts": {"active": 1}}},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.plaid_cmd.handle_status",
        lambda args, conn: {"data": {"items": [{"status": "active"}], "active_count": 1}},
    )

    with connect(db_path) as conn:
        seed_canonical_categories(conn, dry_run=False)
        conn.commit()

        result = setup_cmd.handle_status(
            SimpleNamespace(),
            conn,
            db_path=db_path,
            rules_path=explicit_rules_path,
        )

    rules_check = next(check for check in result["data"]["env"]["checks"] if check["id"] == "rules")
    assert len(ai_checks) == 1
    assert ai_checks[0]["rules_path"] == explicit_rules_path
    assert result["summary"]["ready"] is True
    assert rules_check["status"] == "OK"
    assert str(explicit_rules_path.resolve()) in rules_check["detail"]
    assert result["data"]["rules"] == {
        "path": str(explicit_rules_path.resolve()),
        "exists": True,
    }
    assert "rules.yaml missing" not in "\n".join(result["data"]["next_steps"])


def test_setup_status_warns_when_active_plaid_item_missing_token_ref(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    _, _, rules_path = _configure_paths(tmp_path, monkeypatch)
    rules_path.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._run_env_checks",
        lambda conn, db_path=None, rules_path=None: {
            "ready": True,
            "checks": [],
            "counts": {"ok": 1, "warn": 0, "fail": 0},
            "next_steps": [],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.db_cmd.handle_status",
        lambda args, conn: {"data": {"transaction_counts": {"active": 7}}},
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd._category_coverage",
        lambda conn: {
            "expected_total": 2,
            "present_count": 2,
            "missing_count": 0,
            "missing": [],
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.plaid_cmd.handle_status",
        lambda args, conn: {
            "data": {
                "items": [
                    {
                        "plaid_item_id": "item_missing_token",
                        "institution_name": "Missing Token Bank",
                        "status": "active",
                        "access_token_ref": None,
                        "sync_cursor": "cursor-secret",
                        "has_token_ref": False,
                        "token_missing": True,
                    }
                ],
                "active_count": 1,
                "token_missing_count": 1,
            }
        },
    )

    code, payload = _run_cli(["setup", "status"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["plaid"]["token_missing_count"] == 1
    assert payload["data"]["plaid"]["items"] == [
        {
            "plaid_item_id": "item_missing_token",
            "institution_name": "Missing Token Bank",
            "status": "active",
            "has_token_ref": False,
            "token_missing": True,
        }
    ]
    assert payload["summary"]["plaid_token_missing_count"] == 1
    assert payload["data"]["next_steps"] == [
        "One Plaid item is active but missing its token reference; "
        "run `finance_cli plaid unlink --item item_missing_token` and reconnect."
    ]
    assert "Plaid Items:   1 total, 1 active, 1 token missing" in payload["cli_report"]


def _seed_txn(db_path: Path, txn_id: str = "txn_seed_1") -> None:
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source) VALUES (?, '2025-01-15', 'Seed', 100, 'manual')",
            (txn_id,),
        )
        conn.commit()


def _patch_platform_default(tmp_path: Path, monkeypatch, *, default_dir: Path, candidate_dir: Path) -> tuple[Path, Path]:
    default_dir.mkdir(parents=True, exist_ok=True)
    candidate_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("finance_cli.config._platform_data_dir", lambda: default_dir)
    monkeypatch.setattr("finance_cli.db._platform_data_dir", lambda: default_dir, raising=False)
    monkeypatch.delenv("FINANCE_CLI_DB", raising=False)
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)
    monkeypatch.setenv("FINANCE_CLI_CANDIDATE_DATA_DIRS", str(candidate_dir))
    monkeypatch.setenv("FINANCE_CLI_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    set_cli_context(False, None)
    default_db = default_dir / "finance.db"
    candidate_db = candidate_dir / "finance.db"
    initialize_database(default_db)
    _seed_txn(candidate_db)
    return default_db, candidate_db


def test_setup_check_ledger_target_fails_on_empty_default_db_with_candidate_dir(tmp_path, monkeypatch, capsys) -> None:
    candidate_dir = tmp_path / "candidate_data"
    default_dir = tmp_path / "default_data"
    default_db, _ = _patch_platform_default(tmp_path, monkeypatch, default_dir=default_dir, candidate_dir=candidate_dir)
    code, payload = _run_cli(["setup", "check"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "ledger_target")
    assert check["status"] == "FAIL"
    assert check["next_step"] == f"export FINANCE_CLI_DATA_DIR={candidate_dir}"
    assert check["db_path"] == str(default_db.resolve())
    assert check["txn_total"] == 0
    assert check["env_source"]
    assert check["candidate_data_dir"] == str(candidate_dir.resolve())


def test_setup_check_ledger_target_passes_on_populated_ledger(tmp_path, monkeypatch, capsys) -> None:
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path, "txn_populated_1")
    code, payload = _run_cli(["setup", "check"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "ledger_target")
    assert check["status"] == "OK"
    assert check["txn_total"] >= 1
    assert check["db_path"] == str(db_path.resolve())


def test_wrong_db_guard_warns_in_cli_and_raises_in_direct_connect(tmp_path, monkeypatch, capsys) -> None:
    candidate_dir = tmp_path / "candidate_data"
    default_dir = tmp_path / "default_data"
    default_db, _ = _patch_platform_default(tmp_path, monkeypatch, default_dir=default_dir, candidate_dir=candidate_dir)
    with pytest.raises(RuntimeError, match=r"export FINANCE_CLI_DATA_DIR="):
        connect()
    capsys.readouterr()
    code = main(["txn", "list", "--limit", "1"])
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert code == 0
    assert str(default_db.resolve()) in captured.err
    assert "txn_total=0" in captured.err
    assert "env_source=" in captured.err
    assert f"export FINANCE_CLI_DATA_DIR={candidate_dir.resolve()}" in captured.err
    db_target = payload["summary"]["db_target"]
    assert db_target["db_path"] == str(default_db.resolve())
    assert db_target["txn_total"] == 0
    assert db_target["env_source"]
    assert db_target["next_step"] == f"export FINANCE_CLI_DATA_DIR={candidate_dir.resolve()}"
    assert f"export FINANCE_CLI_DATA_DIR={candidate_dir.resolve()}" in payload["cli_report"]




def test_log_event_and_cost_tracking_route_through_db_connect_double(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    calls: list[str] = []
    real_connect = connect

    def _double_connect(*args, **kwargs):
        calls.append(str(kwargs.get("db_path") or (args[0] if args else "")))
        return real_connect(db_path=db_path, check_same_thread=True)

    def _forbid_sqlite_connect(*args, **kwargs):
        raise AssertionError("direct sqlite3.connect bypass")

    monkeypatch.setattr(analytics, "connect", _double_connect)
    monkeypatch.setattr(cost_tracking, "connect", _double_connect)
    monkeypatch.setattr(analytics, "sqlite3", SimpleNamespace(connect=_forbid_sqlite_connect))
    monkeypatch.setattr(
        cost_tracking,
        "sqlite3",
        SimpleNamespace(
            connect=_forbid_sqlite_connect,
            IntegrityError=sqlite3.IntegrityError,
            Row=sqlite3.Row,
            Connection=sqlite3.Connection,
        ),
    )
    analytics.log_event(db_path, "feature.budget_set")
    cost_tracking.record_cost(db_path, "openai", "test.record", 100)
    result = cost_tracking.record_and_settle_cost(db_path, "openai", "test.settle", 200, "settle-key-1")
    assert result.status == "settled"
    assert len(calls) >= 3
    with real_connect(db_path) as conn:
        analytics_count = conn.execute("SELECT COUNT(*) FROM analytics_events WHERE event = 'feature.budget_set'").fetchone()[0]
        cost_count = conn.execute("SELECT COUNT(*) FROM cost_ledger WHERE operation IN ('test.record', 'test.settle')").fetchone()[0]
    assert int(analytics_count) == 1
    assert int(cost_count) == 2


def test_cli_resolve_target_uses_open_connection_not_unencrypted_file_probe(tmp_path, monkeypatch, capsys) -> None:
    candidate_dir = tmp_path / "candidate_data"
    default_dir = tmp_path / "default_data"
    default_db, _ = _patch_platform_default(tmp_path, monkeypatch, default_dir=default_dir, candidate_dir=candidate_dir)
    _seed_txn(default_db, "txn_encrypted_sim_1")
    import finance_cli.db as db_module
    orig_probe = db_module._probe_file_stats
    def _encrypted_like_probe(db_file: Path, year: int | None = None):
        if Path(db_file).resolve() == default_db.resolve():
            return {"txn_total": 0, "txn_year": 0, "accounts": 0, "source_mix": {}}
        return orig_probe(db_file, year)

    monkeypatch.setattr(db_module, "_probe_file_stats", _encrypted_like_probe)
    capsys.readouterr()
    code = main(["txn", "list", "--limit", "5"])
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert code == 0
    assert len(payload["data"]["transactions"]) == 1
    assert "txn_total=1" in captured.err
    assert "WARNING: empty default DB" not in captured.err
    assert "db_target" not in payload["summary"]


def test_env_source_attributes_shell_env_over_unrelated_dotenv(tmp_path, monkeypatch, capsys) -> None:
    data_dir = tmp_path / "shell_data"
    data_dir.mkdir(parents=True, exist_ok=True)
    env_file = tmp_path / ".env"
    env_file.write_text("SOME_UNRELATED_KEY=1\n", encoding="utf-8")
    monkeypatch.delenv("FINANCE_CLI_DB", raising=False)
    monkeypatch.delenv("FINANCE_CLI_DISABLE_DOTENV", raising=False)
    monkeypatch.setenv("FINANCE_CLI_ENV_FILE", str(env_file))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(data_dir))
    code, payload = _run_cli(["db", "status"], capsys)
    assert code == 0
    assert payload["data"]["ledger_target"]["env_source"] == "env:FINANCE_CLI_DATA_DIR"

    dotenv_data_dir = tmp_path / "dotenv_data"
    dotenv_data_dir.mkdir(parents=True, exist_ok=True)
    env_file.write_text(f"FINANCE_CLI_DATA_DIR={dotenv_data_dir}\n", encoding="utf-8")
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)
    code2, payload2 = _run_cli(["db", "status"], capsys)
    assert code2 == 0
    assert payload2["data"]["ledger_target"]["env_source"] == f"dotenv:{env_file.resolve()}"


# --- setup check --profile tax (TAXPREP W2) ---------------------------------

_SKILL_ID = "tax-return-preparation-and-advice-generic"


def _install_fake_skill(home: Path, *, version: str | None = None) -> Path:
    skill_path = home / ".claude" / "skills" / _SKILL_ID / "SKILL.md"
    skill_path.parent.mkdir(parents=True, exist_ok=True)
    version_line = f"version: {version}\n" if version is not None else ""
    skill_path.write_text(f"---\nname: {_SKILL_ID}\n{version_line}description: test\n---\nbody\n", encoding="utf-8")
    return skill_path


def _tax_profile_env(tmp_path: Path, monkeypatch, *, with_skill: bool = True) -> Path:
    """Isolate home dir (skill probes, candidate dirs) and AI keys for tax-profile checks."""
    home = tmp_path / "home"
    home.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: home))
    monkeypatch.delenv("FINANCE_CLI_EXTERNAL_SKILLS_YAML", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    if with_skill:
        _install_fake_skill(home)
    return home


def test_setup_check_profile_tax_empty_default_db_fails_with_candidate_dir(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    candidate_dir = tmp_path / "candidate_data"
    default_dir = tmp_path / "default_data"
    default_db, _ = _patch_platform_default(tmp_path, monkeypatch, default_dir=default_dir, candidate_dir=candidate_dir)
    code, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "ledger_target")
    assert check["status"] == "FAIL"
    assert check["scope"] == "server"
    assert check["next_step"] == f"export FINANCE_CLI_DATA_DIR={candidate_dir.resolve()}"
    assert check["db_path"] == str(default_db.resolve())
    assert check["txn_year"] == 0
    assert check["candidate_data_dir"] == str(candidate_dir.resolve())
    assert [c["id"] for c in payload["data"]["checks"]].count("ledger_target") == 1
    assert payload["data"]["ready"] is False


def test_setup_check_profile_tax_populated_ledger_ok_with_txn_year(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path, "txn_tax_year_1")
    code, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "ledger_target")
    assert check["status"] == "OK"
    assert check["scope"] == "server"
    assert check["txn_year"] > 0
    assert f"txn_year={check['txn_year']}" in check["detail"]
    assert check["db_path"] == str(db_path.resolve())
    assert payload["data"]["profile"] == "tax"
    assert payload["data"]["year"] == 2025
    assert payload["data"]["probe"] is False
    for check_id in (
        "backup_fresh",
        "seed_data",
        "provider_credits",
        "stripe_cli",
        "plaid_health",
        "external_skills",
        "browser_mode",
        "tax_state",
        "human_gates_valid",
    ):
        assert _check_by_id(payload, check_id)["scope"] in {"client", "server"}
    assert _check_by_id(payload, "external_skills")["status"] == "OK"
    assert _check_by_id(payload, "backup_fresh")["status"] == "WARN"
    assert "finance_cli db backup" in _check_by_id(payload, "backup_fresh")["next_step"]
    assert _check_by_id(payload, "tax_state")["status"] == "WARN"
    assert _check_by_id(payload, "tax_state")["next_step"] == "finance_cli tax intake next --year 2025"


def test_setup_check_profile_tax_provider_credits_follow_ai_keys(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    monkeypatch.delenv("BSC_API_KEY", raising=False)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    credits = _check_by_id(payload, "provider_credits")
    assert credits["status"] == "WARN"
    assert credits["next_step"] == (
        "Set BSC_API_KEY (bank statement converter), or ANTHROPIC_API_KEY or OPENAI_API_KEY, in .env"
    )
    _, probe_payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025", "--probe"], capsys)
    assert _check_by_id(probe_payload, "provider_credits")["status"] == "FAIL"
    assert probe_payload["data"]["probe"] is True
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    _, keyed_payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert _check_by_id(keyed_payload, "provider_credits")["status"] == "OK"


def test_setup_check_profile_tax_statement_only_user_needs_no_plaid_or_ai(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    for key in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "PLAID_CLIENT_ID", "PLAID_SECRET", "PLAID_ENV"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("BSC_API_KEY", "bsc-test")
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025", "--probe"], capsys)
    assert _check_by_id(payload, "provider_credits")["status"] == "OK"
    assert _check_by_id(payload, "ai_keys")["status"] == "WARN"
    assert _check_by_id(payload, "plaid")["detail"].startswith("Not needed")
    assert _check_by_id(payload, "plaid")["status"] == "WARN"


def test_setup_check_profile_tax_offline_makes_zero_network_calls(tmp_path, monkeypatch, capsys) -> None:
    import socket

    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    calls: list[str] = []

    def _forbidden(*args, **kwargs):
        calls.append("network")
        raise AssertionError("network call forbidden")

    monkeypatch.setattr(socket, "socket", _forbidden)
    monkeypatch.setattr(socket, "create_connection", _forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", _forbidden)
    code, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert code == _check_exit(payload)
    assert calls == []
    assert _check_by_id(payload, "ledger_target")["status"] == "OK"


def test_setup_check_profile_tax_missing_external_skill_fails(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch, with_skill=False)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    code, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "external_skills")
    assert check["status"] == "FAIL"
    assert check["scope"] == "client"
    assert f"jsm install {_SKILL_ID}" in check["next_step"]
    assert payload["data"]["ready"] is False


def test_setup_check_profile_tax_skill_without_version_is_installed_and_old_version_fails(
    tmp_path, monkeypatch, capsys
) -> None:
    home = _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    check = _check_by_id(payload, "external_skills")
    assert check["status"] == "OK"
    assert check["skills"][0]["version"] == "installed"
    _install_fake_skill(home, version="0.0.9")
    _, old_payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    old_check = _check_by_id(old_payload, "external_skills")
    assert old_check["status"] == "FAIL"
    assert f"jsm install {_SKILL_ID}" in old_check["next_step"]
    _install_fake_skill(home, version="0.1.0")
    _, ok_payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert _check_by_id(ok_payload, "external_skills")["status"] == "OK"


def test_setup_check_profile_tax_skills_yaml_env_override(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch, with_skill=False)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    present = tmp_path / "elsewhere" / "SKILL.md"
    present.parent.mkdir(parents=True)
    present.write_text("---\nname: custom\n---\n", encoding="utf-8")
    skills_yaml = tmp_path / "skills.yaml"
    skills_yaml.write_text(
        "skills:\n"
        "  - id: custom\n    name: custom\n    min_version: '1.0.0'\n    required: true\n"
        f"    probe_paths:\n      - '{present}'\n    install_cmd: 'jsm install custom'\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("FINANCE_CLI_EXTERNAL_SKILLS_YAML", str(skills_yaml))
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert _check_by_id(payload, "external_skills")["status"] == "OK"


def test_setup_check_profile_tax_includes_agent_probe_entries(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    check = _check_by_id(payload, "browser_mode")
    assert check["kind"] == "agent_probe"
    assert check["scope"] == "client"
    assert "browser.targets" in check["agent_probe"]["how"]
    assert "gate-event record --type browser_mode" in check["agent_probe"]["record_command"]
    probes = payload["data"]["agent_probes"]
    assert [probe["id"] for probe in probes] == ["browser_mode"]
    assert "browser.targets" in probes[0]["how"]


def test_setup_check_profile_tax_external_provider_registration(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    seen: dict = {}

    def _custom(*, conn, db_path, year, probe, **_kwargs):
        seen.update(year=year, probe=probe)
        return setup_cmd._build_check("custom_plan_check", "Custom Plan", "WARN", "custom detail", "do the thing")

    setup_cmd.register_tax_check_provider("custom_plan_check", _custom, scope="client", label="Custom Plan", order=500)
    try:
        assert "custom_plan_check" in [p.check_id for p in setup_cmd.get_tax_check_providers()]
        _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
        check = _check_by_id(payload, "custom_plan_check")
        assert check["scope"] == "client"
        assert check["status"] == "WARN"
        assert "do the thing" in payload["data"]["next_steps"]
        assert seen == {"year": 2025, "probe": False}
        _, plain_payload = _run_cli(["setup", "check"], capsys)
        assert "custom_plan_check" not in [c["id"] for c in plain_payload["data"]["checks"]]
    finally:
        setup_cmd.unregister_tax_check_provider("custom_plan_check")
    assert "custom_plan_check" not in [p.check_id for p in setup_cmd.get_tax_check_providers()]


def test_tax_check_registry_validation_rejects_bad_providers() -> None:
    try:
        setup_cmd.register_tax_check_provider("bad_scope", lambda **_: {}, scope="elsewhere")
        with pytest.raises(ValueError, match="invalid scope"):
            setup_cmd.validate_tax_check_registry()
    finally:
        setup_cmd.unregister_tax_check_provider("bad_scope")
    try:
        setup_cmd.register_tax_check_provider("not_callable", "nope")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="non-callable"):
            setup_cmd.validate_tax_check_registry()
    finally:
        setup_cmd.unregister_tax_check_provider("not_callable")
    try:
        setup_cmd.register_tax_check_provider("", lambda **_: {})
        with pytest.raises(ValueError, match="empty check_id"):
            setup_cmd.validate_tax_check_registry()
    finally:
        setup_cmd.unregister_tax_check_provider("")
    setup_cmd.validate_tax_check_registry()


def test_setup_check_without_profile_has_no_tax_checks(tmp_path, monkeypatch, capsys) -> None:
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    _, payload = _run_cli(["setup", "check"], capsys)
    ids = {check["id"] for check in payload["data"]["checks"]}
    assert "external_skills" not in ids
    assert "profile" not in payload["data"]
    assert "scope" not in _check_by_id(payload, "ledger_target")


def test_db_status_header_matches_setup_check_ledger_target(tmp_path, monkeypatch, capsys) -> None:
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    _, check_payload = _run_cli(["setup", "check"], capsys)
    _, status_payload = _run_cli(["db", "status"], capsys)
    check = _check_by_id(check_payload, "ledger_target")
    target = status_payload["data"]["ledger_target"]
    for field in ("db_path", "storage_mode", "txn_total", "env_source"):
        assert target[field] == check[field]
    assert (
        f"Active DB: {target['db_path']} ({target['storage_mode']}), txn_total={target['txn_total']}"
        in status_payload["cli_report"]
    )


def test_mcp_setup_check_forwards_profile_year_and_probe(tmp_path, monkeypatch) -> None:
    from finance_cli import mcp_server

    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path, "txn_mcp_2025")
    result = mcp_server.setup_check(profile="tax", year=2025, probe=False)
    assert result["data"]["profile"] == "tax"
    assert result["data"]["year"] == 2025
    assert result["data"]["probe"] is False
    ledger_check = next(c for c in result["data"]["checks"] if c["id"] == "ledger_target")
    assert ledger_check["status"] == "OK"
    assert ledger_check["txn_year"] == 1
    assert ledger_check["scope"] == "server"


def test_setup_check_year_without_profile_does_not_trigger_false_txn_total_zero_trap(tmp_path, monkeypatch, capsys) -> None:
    candidate_dir = tmp_path / "candidate_data"
    default_dir = tmp_path / "default_data"
    default_db, _ = _patch_platform_default(tmp_path, monkeypatch, default_dir=default_dir, candidate_dir=candidate_dir)
    _seed_txn(default_db, "txn_2025_only")
    code, payload = _run_cli(["setup", "check", "--year", "2024"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "ledger_target")
    assert check["status"] == "OK"
    assert check["txn_total"] == 1


def test_setup_check_profile_tax_plaid_health_warns_on_needs_reauth(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path, "txn_plaid_reauth")
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO plaid_items (id, plaid_item_id, institution_name, status, needs_reauth)
            VALUES ('pi_1', 'item_reauth_1', 'Test Bank', 'active', 1)
            """
        )
        conn.commit()
    code, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert code == _check_exit(payload)
    plaid_check = _check_by_id(payload, "plaid_health")
    assert plaid_check["status"] == "WARN"
    assert plaid_check["next_step"] == "finance_cli plaid status"


def test_setup_check_profile_tax_backup_fresh_requires_verified_bundle(tmp_path, monkeypatch, capsys) -> None:
    from datetime import datetime, timezone

    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path, "txn_backup_ver")
    now_iso = datetime.now(timezone.utc).isoformat()
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO backup_log (backup_type, status, created_at, signature_verified_at)
            VALUES ('local', 'completed', ?, NULL)
            """,
            (now_iso,),
        )
        conn.commit()
    _, unverified_payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert _check_by_id(unverified_payload, "backup_fresh")["status"] == "WARN"
    assert "verify-backup" in _check_by_id(unverified_payload, "backup_fresh")["next_step"]
    with connect(db_path) as conn:
        conn.execute("UPDATE backup_log SET signature_verified_at = ?", (now_iso,))
        conn.commit()
    _, verified_payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert _check_by_id(verified_payload, "backup_fresh")["status"] == "OK"


def _stripe_probe_env(tmp_path: Path, monkeypatch) -> tuple[Path, list[list[str]]]:
    """Fake `stripe` on PATH; record every subprocess.run that targets it."""
    import subprocess

    home = _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path, "txn_probe_1")
    monkeypatch.delenv("STRIPE_API_KEY", raising=False)
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setattr(
        "finance_cli.commands.setup_cmd.shutil.which",
        lambda name: "/usr/local/bin/stripe" if name == "stripe" else None,
    )
    stripe_calls: list[list[str]] = []
    real_run = subprocess.run

    def _fake_run(cmd, *args, **kwargs):
        if cmd and str(cmd[0]).endswith("stripe"):
            stripe_calls.append(list(cmd))
            if "--version" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout="stripe version 1.21.0\n", stderr="")
            if "--live" in cmd:
                return subprocess.CompletedProcess(
                    cmd,
                    1,
                    stdout="",
                    stderr="API key expired; visit https://dashboard.stripe.com/test/auth to pair\n",
                )
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr("finance_cli.commands.setup_cmd.subprocess.run", _fake_run)
    return home, stripe_calls


def test_setup_check_profile_tax_probe_stripe_cli_and_ingest_doctor(tmp_path, monkeypatch, capsys) -> None:
    from finance_cli import ai_client

    _, stripe_calls = _stripe_probe_env(tmp_path, monkeypatch)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-expired")

    def _failing_send_json_request(url: str, *, payload, headers, timeout, provider_label, provider="", model=""):
        raise RuntimeError(f"{provider_label} ({model}) credit balance is too low")

    monkeypatch.setattr(ai_client, "_send_json_request", _failing_send_json_request)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025", "--probe"], capsys)
    assert stripe_calls == []  # --probe alone never executes `stripe`
    assert payload["data"]["probe_stripe_live"] is False
    stripe_check = _check_by_id(payload, "stripe_cli")
    assert stripe_check["status"] == "FAIL"  # no key/profile reference under the isolated home
    assert stripe_check["live_probe_executed"] is False
    assert "stripe login" in stripe_check["next_step"]
    credits_check = _check_by_id(payload, "provider_credits")
    assert credits_check["status"] == "FAIL"
    assert "credit balance is too low" in credits_check["detail"]


def test_setup_check_probe_without_live_flag_never_invokes_stripe(tmp_path, monkeypatch, capsys) -> None:
    home, stripe_calls = _stripe_probe_env(tmp_path, monkeypatch)
    config = home / ".config" / "stripe" / "config.toml"
    config.parent.mkdir(parents=True)
    config.write_text('[default]\ndevice_name = "laptop"\ntest_mode_api_key = "rk_test_redacted"\n', encoding="utf-8")

    for argv in (
        ["setup", "check", "--profile", "tax", "--year", "2025"],
        ["setup", "check", "--profile", "tax", "--year", "2025", "--probe"],
    ):
        _, payload = _run_cli(argv, capsys)
        stripe_check = _check_by_id(payload, "stripe_cli")
        assert stripe_check["status"] == "OK"
        assert stripe_check["live_probe_executed"] is False
        assert payload["data"]["probe_stripe_live"] is False
    assert "--probe-stripe-live" in stripe_check["detail"]
    assert "rk_test_redacted" not in json.dumps(payload)
    assert stripe_calls == []


def test_setup_check_probe_stripe_env_key_counts_as_reference(tmp_path, monkeypatch, capsys) -> None:
    _, stripe_calls = _stripe_probe_env(tmp_path, monkeypatch)
    monkeypatch.setenv("STRIPE_API_KEY", "rk_test_redacted")
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025", "--probe"], capsys)
    assert _check_by_id(payload, "stripe_cli")["status"] == "OK"
    assert stripe_calls == []


def test_setup_check_probe_stripe_live_is_the_only_path_running_balance_retrieve(tmp_path, monkeypatch, capsys) -> None:
    _, stripe_calls = _stripe_probe_env(tmp_path, monkeypatch)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025", "--probe-stripe-live"], capsys)
    assert payload["data"]["probe_stripe_live"] is True
    assert ["/usr/local/bin/stripe", "balance", "retrieve", "--live"] in stripe_calls
    stripe_check = _check_by_id(payload, "stripe_cli")
    assert stripe_check["status"] == "FAIL"
    assert stripe_check["live_probe_executed"] is True
    assert "https://" not in stripe_check["detail"]
    assert "stripe login" in stripe_check["next_step"]


def test_setup_check_probe_stripe_missing_binary_warns_without_subprocess(tmp_path, monkeypatch, capsys) -> None:
    _, stripe_calls = _stripe_probe_env(tmp_path, monkeypatch)
    monkeypatch.setattr("finance_cli.commands.setup_cmd.shutil.which", lambda name: None)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025", "--probe"], capsys)
    stripe_check = _check_by_id(payload, "stripe_cli")
    assert stripe_check["status"] == "WARN"
    assert stripe_check["live_probe_executed"] is False
    assert stripe_calls == []


# --- tax_tables provider (TAXPREP T2) ---------------------------------------


def test_setup_check_profile_tax_tax_tables_warns_for_provisional_year(tmp_path, monkeypatch, capsys) -> None:
    from datetime import date
    from finance_cli.commands import tax_cmd

    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    monkeypatch.setattr(tax_cmd, "_today", lambda: date(2026, 10, 22))
    assert "tax_tables" in [p.check_id for p in setup_cmd.get_tax_check_providers()]
    code, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "tax_tables")
    assert check["label"] == "Tax tables"
    assert check["scope"] == "server"
    # TY2025 is fully verified; the current year (TY2026) still carries provisional entries.
    assert check["status"] == "WARN"
    assert "TY2025 verified (ratio=1.0)" in check["detail"]
    assert "TY2026 has" in check["detail"] and "unverified_status" in check["detail"]
    assert check["next_step"] == "finance_cli tax tables verify --year 2026"
    assert "[WARN] Tax tables:" in payload["cli_report"]
    assert "finance_cli tax tables verify --year 2026" in payload["data"]["next_steps"]


def test_setup_check_profile_tax_tax_tables_requested_year_next_step_wins(tmp_path, monkeypatch, capsys) -> None:
    from datetime import date

    from finance_cli.commands import tax_cmd

    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    monkeypatch.setattr(tax_cmd, "_today", lambda: date(2027, 1, 29))  # 120 days after the 2026-10-01 as_of
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    check = _check_by_id(payload, "tax_tables")
    assert check["status"] == "WARN"
    assert "stale_as_of" in check["detail"]
    assert check["next_step"] == "finance_cli tax tables verify --year 2025"
    assert [row["year"] for row in check["tax_years"]] == [2025, 2026]
    assert not any(row["ok"] for row in check["tax_years"])


def test_setup_check_profile_tax_tax_tables_ok_when_checked_years_verified(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    checked: list[int] = []

    def _all_verified(year, **_kwargs):
        checked.append(int(year))
        return {"year": int(year), "ok": True, "issues": [], "verified_ratio": 1.0}

    monkeypatch.setattr(setup_cmd, "verify_tax_year", _all_verified)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2025"], capsys)
    check = _check_by_id(payload, "tax_tables")
    assert check["status"] == "OK"
    assert "next_step" not in check
    assert sorted(checked) == [2025, 2026]


def test_setup_check_profile_tax_tax_tables_warns_for_unshipped_requested_year(tmp_path, monkeypatch, capsys) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, _ = _configure_paths(tmp_path, monkeypatch)
    _seed_txn(db_path)
    _, payload = _run_cli(["setup", "check", "--profile", "tax", "--year", "2019"], capsys)
    check = _check_by_id(payload, "tax_tables")
    assert check["status"] == "WARN"
    assert "unshipped_year" in check["detail"]
    assert check["next_step"] == "finance_cli tax tables verify --year 2019"


@pytest.mark.parametrize("profile", [None, "tax"])
def test_ai_keys_checks_configured_provider(tmp_path, monkeypatch, capsys, profile) -> None:
    from finance_cli.commands import ingest

    _tax_profile_env(tmp_path, monkeypatch)
    monkeypatch.delenv("BSC_API_KEY", raising=False)
    db_path, _, rules_path = _configure_paths(tmp_path, monkeypatch)
    rules_path.write_text(
        "ai_parser:\n  provider: openai\n  model: gpt-6-luna\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setattr(ingest, "_doctor_module_available", lambda *args: True)
    _seed_txn(db_path)
    args = ["setup", "check"]
    if profile:
        args.extend(["--profile", profile, "--year", "2025"])
    code, payload = _run_cli(args, capsys)
    assert code == _check_exit(payload)
    check = _check_by_id(payload, "ai_keys")
    assert check["status"] == "FAIL"
    assert check["provider"] == "openai"
    assert "OPENAI_API_KEY" in str(check)
    assert "test-anthropic-key" not in json.dumps(payload)
    assert [row["id"] for row in payload["data"]["checks"]].count("ai_keys") == 1
    assert _check_by_id(payload, "pdfplumber")["status"] == "OK"
    assert _check_by_id(payload, "pypdf")["status"] == "OK"
    assert payload["data"]["ready"] is False
    if profile:
        assert check["scope"] == "server"
    assert "ai_keys" in {row.check_id for row in setup_cmd.get_tax_check_providers()}


@pytest.mark.parametrize("via_tax_registry", [False, True])
def test_ai_keys_delegates_to_doctor_without_probe(tmp_path, monkeypatch, via_tax_registry) -> None:
    from finance_cli.commands import ingest

    calls = []
    conn = object()
    rules_path = tmp_path / "custom-rules.yaml"

    def doctor(connection, **kwargs):
        calls.append((connection, kwargs))
        return {
            "ready": True,
            "provider": "openai",
            "model": "gpt-6-luna",
            "config_source": "rules",
            "backends": [{
                "backend": "ai", "provider": "openai", "model": "gpt-6-luna",
                "checks": [{"id": "api_key", "status": "OK"}],
            }],
            "pdf_tools": [
                {"id": "pdfplumber", "status": "OK"},
                {"id": "pypdf", "status": "FAIL", "next_step": "pip install pypdf"},
            ],
        }

    monkeypatch.setattr(ingest, "run_ingest_doctor", doctor)
    if via_tax_registry:
        provider = next(row for row in setup_cmd.get_tax_check_providers() if row.check_id == "ai_keys")
        monkeypatch.setattr(setup_cmd, "get_tax_check_providers", lambda: [provider])
        rows = setup_cmd._run_tax_check_providers(conn, None, None, True, rules_path=rules_path)
    else:
        rows = setup_cmd._check_ai_keys(conn=conn, probe=True, rules_path=rules_path)
    assert calls == [(conn, {"no_probe": True, "rules_path": rules_path})]
    assert rows[0]["status"] == "OK"
    assert next(row for row in rows if row["id"] == "pypdf")["next_step"] == "pip install pypdf"


@pytest.mark.parametrize("command", ["check", "status"])
@pytest.mark.parametrize(
    "config,message",
    [
        ("egress: {allowed_providers: []}\n", "No AI provider allowed"),
        ("egress: {allowed_providers: [anthropic]}\n", "No AI provider allowed"),
        ("ai_parser: {model: unknown-model}\n", "AI provider is required"),
        ("ai_parser: {provider: openai, max_tokens: -1}\n", "max_tokens"),
        ("ai_parser: invalid\n", "ai_parser must be a mapping"),
    ],
)
def test_setup_invalid_ai_config_reports_failure(
    tmp_path, monkeypatch, capsys, command, config, message,
) -> None:
    _tax_profile_env(tmp_path, monkeypatch)
    db_path, _, rules_path = _configure_paths(tmp_path, monkeypatch)
    rules_path.write_text(config, encoding="utf-8")
    _seed_txn(db_path)
    code, payload = _run_cli(["setup", command], capsys)
    assert (code, payload["status"]) == ((1, "not_ready") if command == "check" else (0, "success"))
    env = payload["data"] if command == "check" else payload["data"]["env"]
    assert env["ready"] is False
    check = next(row for row in env["checks"] if row["id"] == "ai_keys")
    assert check["status"] == "FAIL"
    assert message in check["detail"]
    assert "rules.yaml" in check["next_step"]
    assert next(row for row in env["checks"] if row["id"] == "rules")["status"] == "OK"


def test_ai_keys_catches_doctor_config_value_error(monkeypatch) -> None:
    from finance_cli.commands import ingest

    def doctor(*args, **kwargs):
        raise ValueError("Invalid ai_parser.max_tokens")

    monkeypatch.setattr(ingest, "run_ingest_doctor", doctor)
    rows = setup_cmd._check_ai_keys(conn=object())
    assert rows[0]["status"] == "FAIL"
    assert "Invalid ai_parser.max_tokens" in rows[0]["detail"]
    assert "rules.yaml" in rows[0]["next_step"]
