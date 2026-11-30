from __future__ import annotations

import json
import uuid
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli import plaid_client
from finance_cli.__main__ import build_parser, main
from finance_cli.commands import plaid_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.plaid_client import PlaidConfigStatus





def _run_cli(args: list[str], capsys) -> tuple[int, dict]:
    code = main(args)
    out = capsys.readouterr().out
    payload = json.loads(out)
    return code, payload


def test_cli_parser_accepts_investments_product() -> None:
    parser = build_parser()
    args = parser.parse_args(["plaid", "link", "--product", "investments"])
    assert args.product == ["investments"]








@pytest.fixture
def coverage_db_path(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.executemany(
            """
            INSERT INTO plaid_items (
                id, plaid_item_id, institution_name, status, needs_reauth,
                error_code, consent_expiration_time, link_days_requested,
                access_token_ref, created_at, last_sync_at
            ) VALUES (?, ?, 'Coverage Bank', ?, ?, ?, ?, ?, 'coverage-token-ref', ?, ?)
            """,
            [
                ("local-healthy", "item-healthy", "active", 0, None, "2027-01-01T00:00:00Z",
                 730, "2026-01-01T12:00:00Z", "2026-02-01T08:00:00Z"),
                ("local-reauth", "item-reauth", "active", 1, None, None,
                 730, "2026-01-01T12:00:00Z", None),
                ("local-legacy", "item-legacy", "active", 0, None, None,
                 None, "2026-01-01T12:00:00Z", None),
                ("local-recent", "item-recent", "active", 0, None, None,
                 30, "2026-01-01T12:00:00Z", None),
            ],
        )
        conn.executemany(
            """
            INSERT INTO accounts (
                id, plaid_account_id, plaid_item_id, institution_name,
                account_name, account_type, card_ending, is_business, is_active
            ) VALUES (?, ?, ?, 'Coverage Bank', ?, 'checking', '1234', 1, ?)
            """,
            [
                ("account-healthy", "plaid-healthy", "item-healthy", "Healthy checking", 1),
                ("account-reauth", "plaid-reauth", "item-reauth", "Reauth checking", 1),
                ("account-orphan", "plaid-orphan", "item-missing", "Orphan checking", 1),
                ("account-legacy", "plaid-legacy", "item-legacy", "Legacy checking", 1),
                ("account-recent", "plaid-recent", "item-recent", "Recent checking", 1),
                ("account-unlinked", None, None, "Statement checking", 0),
                ("account-local-ref", "plaid-local-ref", "local-healthy", "Local ID checking", 1),
            ],
        )
        conn.executemany(
            """
            INSERT INTO transactions (
                id, account_id, date, description, amount_cents, source, is_active
            ) VALUES (?, ?, ?, 'Coverage transaction', -100, ?, ?)
            """,
            [
                ("csv-before", "account-healthy", "2024-12-31", "csv_import", 1),
                ("csv-start", "account-healthy", "2025-01-01", "csv_import", 1),
                ("csv-end", "account-healthy", "2025-12-31", "csv_import", 1),
                ("plaid-start", "account-healthy", "2025-03-01", "plaid", 1),
                ("plaid-end", "account-healthy", "2025-11-30", "plaid", 1),
                ("plaid-after", "account-healthy", "2026-01-01", "plaid", 1),
                ("pdf", "account-healthy", "2025-06-15", "pdf_import", 1),
                ("manual-before", "account-healthy", "2023-04-01", "manual", 1),
                ("manual", "account-healthy", "2025-08-01", "manual", 1),
                ("inactive-before", "account-healthy", "2020-01-01", "plaid", 0),
                ("inactive-after", "account-healthy", "2030-12-31", "csv_import", 0),
                ("inactive-in-year", "account-healthy", "2025-01-01", "plaid", 0),
                ("inactive-source", "account-healthy", "2025-07-01", "stripe", 0),
                ("unlinked-statement", "account-unlinked", "2025-02-01", "pdf_import", 1),
                ("other-account", "account-local-ref", "2022-01-01", "manual", 1),
            ],
        )
        conn.commit()
    return db_path


def test_coverage_report(coverage_db_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(coverage_db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.delenv("PLAID_CLIENT_ID", raising=False)
    monkeypatch.delenv("PLAID_SECRET", raising=False)
    monkeypatch.delenv("PLAID_ENV", raising=False)

    def unexpected_network(*args, **kwargs):
        raise AssertionError("Coverage must not construct a Plaid API client")

    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", unexpected_network)

    code, payload = _run_cli(["plaid", "coverage", "--year", "2025"], capsys)

    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.coverage"
    assert payload["data"]["year"] == 2025
    reports = {report["account_id"]: report for report in payload["data"]["accounts"]}
    assert set(reports) == {
        "account-healthy", "account-reauth", "account-orphan", "account-legacy",
        "account-recent", "account-unlinked", "account-local-ref",
    }
    healthy = reports["account-healthy"]
    assert healthy["id"] == healthy["account_id"] == "account-healthy"
    assert healthy["account_name"] == "Healthy checking"
    assert healthy["account_type"] == "checking"
    assert healthy["institution_name"] == "Coverage Bank"
    assert healthy["card_ending"] == "1234"
    assert healthy["plaid_account_id"] == "plaid-healthy"
    assert healthy["plaid_item_id"] == "item-healthy"
    assert healthy["is_business"] == 1
    assert healthy["is_closed"] is None
    assert healthy["reachable"] == "live"
    assert healthy["item_status"] == "active"
    assert healthy["needs_reauth"] is False
    assert healthy["error_code"] is None
    assert healthy["consent_expiration_time"] == "2027-01-01T00:00:00Z"
    assert healthy["link_days_requested"] == 730
    assert healthy["expected_earliest_date"] == "2024-01-02"
    assert healthy["can_backfill_year"] is True
    assert healthy["status_source"] == "local"
    assert healthy["next_step"] == "finance_cli plaid sync --backfill --account account-healthy"

    reauth = reports["account-reauth"]
    assert reauth["reachable"] == "reauth_required"
    assert reauth["needs_reauth"] is True
    assert reauth["can_backfill_year"] is False
    assert reauth["next_step"] == "finance_cli plaid link --update --item item-reauth"

    orphan = reports["account-orphan"]
    assert orphan["reachable"] == "item_missing"
    assert orphan["item_status"] is None
    assert orphan["needs_reauth"] is None
    assert orphan["error_code"] is None
    assert orphan["consent_expiration_time"] is None
    assert orphan["link_days_requested"] == "unknown"
    assert orphan["expected_earliest_date"] is None
    assert orphan["can_backfill_year"] is False
    assert orphan["next_step"] == "finance_cli ingest batch --dir <statements_dir>"
    assert orphan["first_txn_date"] is None
    assert orphan["last_txn_date"] is None
    assert orphan["by_source"] == {}
    assert orphan["year_coverage"] == {
        "year": 2025, "first_txn_date": None, "last_txn_date": None, "by_source": {},
    }

    legacy = reports["account-legacy"]
    assert legacy["reachable"] == "live"
    assert legacy["link_days_requested"] == "unknown"
    assert legacy["expected_earliest_date"] is None
    assert legacy["can_backfill_year"] is False
    assert legacy["next_step"] == "finance_cli ingest batch --dir <statements_dir>"


def test_coverage_aggregates_active_dates_by_source_and_year(coverage_db_path: Path) -> None:
    with connect(coverage_db_path) as conn:
        result = plaid_client.compute_plaid_coverage(conn, year=2025)

    reports = {report["account_id"]: report for report in result["accounts"]}
    healthy = reports["account-healthy"]
    assert healthy["first_txn_date"] == "2023-04-01"
    assert healthy["last_txn_date"] == "2026-01-01"
    assert healthy["by_source"] == {
        "csv_import": {"first_date": "2024-12-31", "last_date": "2025-12-31", "count": 3},
        "plaid": {"first_date": "2025-03-01", "last_date": "2026-01-01", "count": 3},
        "pdf_import": {"first_date": "2025-06-15", "last_date": "2025-06-15", "count": 1},
        "manual": {"first_date": "2023-04-01", "last_date": "2025-08-01", "count": 2},
    }
    assert healthy["year_coverage"] == {
        "year": 2025,
        "first_txn_date": "2025-01-01",
        "last_txn_date": "2025-12-31",
        "by_source": {
            "csv_import": {"first_date": "2025-01-01", "last_date": "2025-12-31", "count": 2},
            "plaid": {"first_date": "2025-03-01", "last_date": "2025-11-30", "count": 2},
            "pdf_import": {"first_date": "2025-06-15", "last_date": "2025-06-15", "count": 1},
            "manual": {"first_date": "2025-08-01", "last_date": "2025-08-01", "count": 1},
        },
    }
    assert reports["account-local-ref"]["first_txn_date"] == "2022-01-01"
    assert reports["account-local-ref"]["year_coverage"]["by_source"] == {}


def test_coverage_unlinked_and_too_recent_accounts_need_statements(coverage_db_path: Path) -> None:
    with connect(coverage_db_path) as conn:
        result = plaid_client.compute_plaid_coverage(conn, year=2025)

    reports = {report["account_id"]: report for report in result["accounts"]}
    unlinked = reports["account-unlinked"]
    assert unlinked["reachable"] == "unlinked"
    assert unlinked["item_status"] is None
    assert unlinked["needs_reauth"] is None
    assert unlinked["link_days_requested"] is None
    assert unlinked["expected_earliest_date"] is None
    assert unlinked["is_closed"] is None
    assert unlinked["can_backfill_year"] is False
    assert unlinked["next_step"] == "finance_cli ingest batch --dir <statements_dir>"
    assert unlinked["year_coverage"] == {
        "year": 2025,
        "first_txn_date": "2025-02-01",
        "last_txn_date": "2025-02-01",
        "by_source": {
            "pdf_import": {"first_date": "2025-02-01", "last_date": "2025-02-01", "count": 1},
        },
    }
    recent = reports["account-recent"]
    assert recent["reachable"] == "live"
    assert recent["link_days_requested"] == 30
    assert recent["expected_earliest_date"] == "2025-12-02"
    assert recent["can_backfill_year"] is False
    assert recent["next_step"] == "finance_cli ingest batch --dir <statements_dir>"

    local_ref = reports["account-local-ref"]
    assert local_ref["plaid_item_id"] == "local-healthy"
    assert local_ref["reachable"] == "item_missing"
    assert local_ref["link_days_requested"] == "unknown"
    assert local_ref["expected_earliest_date"] is None
    assert local_ref["can_backfill_year"] is False
    assert local_ref["next_step"] == "finance_cli ingest batch --dir <statements_dir>"


@pytest.mark.parametrize(
    ("status", "needs_reauth", "error_code"),
    [
        ("active", 1, None),
        ("active", 0, "ITEM_LOGIN_REQUIRED"),
        ("error", 0, None),
    ],
)
def test_coverage_reauth_status_and_error_code(
    coverage_db_path: Path, status: str, needs_reauth: int, error_code: str | None,
) -> None:
    with connect(coverage_db_path) as conn:
        conn.execute(
            "UPDATE plaid_items SET status = ?, needs_reauth = ?, error_code = ? WHERE id = 'local-reauth'",
            (status, needs_reauth, error_code),
        )
        result = plaid_client.compute_plaid_coverage(conn, year=2025)

    report = next(report for report in result["accounts"] if report["account_id"] == "account-reauth")
    assert report["reachable"] == "reauth_required"
    assert report["item_status"] == status
    assert report["needs_reauth"] is bool(needs_reauth)
    assert report["error_code"] == error_code
    assert report["can_backfill_year"] is False
    assert report["next_step"] == "finance_cli plaid link --update --item item-reauth"


@pytest.mark.parametrize("year", [None, 2025])
@pytest.mark.parametrize(
    ("status", "token_ref", "reachable"),
    [
        ("disconnected", "deleted-secret-ref", "unlinked"),
        ("disconnected", None, "unlinked"),
        ("disconnected", "", "unlinked"),
        ("active", None, "item_missing"),
        ("active", "", "item_missing"),
        ("pending", None, "item_missing"),
        ("pending", "", "item_missing"),
        ("error", None, "item_missing"),
        ("error", "", "item_missing"),
    ],
)
def test_coverage_unusable_items_need_fresh_link_or_statements(
    coverage_db_path: Path, year: int | None,
    status: str, token_ref: str | None, reachable: str,
) -> None:
    with connect(coverage_db_path) as conn:
        conn.execute(
            """UPDATE plaid_items
                  SET status = ?, access_token_ref = ?, needs_reauth = 1,
                      error_code = 'ITEM_LOGIN_REQUIRED'
                WHERE id = 'local-reauth'""",
            (status, token_ref),
        )
        result = plaid_client.compute_plaid_coverage(conn, year=year)

    report = next(report for report in result["accounts"] if report["account_id"] == "account-reauth")
    assert report["reachable"] == reachable
    assert report["can_backfill_year"] is (False if year is not None else None)
    if year is not None:
        assert report["next_step"] == "finance_cli ingest batch --dir <statements_dir>"
    elif status in ("active", "pending", "error"):
        assert report["next_step"] == "finance_cli plaid link --allow-duplicate"
    else:
        assert report["next_step"] == "finance_cli plaid link"


@pytest.mark.parametrize(
    ("days_requested", "first_txn_date", "can_backfill"),
    [
        (None, None, False),
        (None, "2025-09-01", False),
        (None, "2025-01-02", False),
        (None, "2025-01-01", False),
        (None, "2024-12-31", False),
        (730, None, True),
        (30, "2025-01-01", False),
    ],
)
def test_coverage_requires_evidence_of_year_start_history(
    coverage_db_path: Path, days_requested: int | None,
    first_txn_date: str | None, can_backfill: bool,
) -> None:
    with connect(coverage_db_path) as conn:
        conn.execute(
            "UPDATE plaid_items SET link_days_requested = ? WHERE id = 'local-legacy'",
            (days_requested,),
        )
        if first_txn_date is not None:
            conn.execute(
                """INSERT INTO transactions (
                       id, account_id, date, description, amount_cents, source, is_active
                   ) VALUES ('legacy-history', 'account-legacy', ?, 'Legacy history', -100, 'csv_import', 1)""",
                (first_txn_date,),
            )
        result = plaid_client.compute_plaid_coverage(conn, year=2025)

    report = next(report for report in result["accounts"] if report["account_id"] == "account-legacy")
    assert report["reachable"] == "live"
    assert report["first_txn_date"] == first_txn_date
    assert report["link_days_requested"] == (
        days_requested if days_requested is not None else "unknown"
    )
    assert report["can_backfill_year"] is can_backfill
    assert report["next_step"] == (
        "finance_cli plaid sync --backfill --account account-legacy"
        if can_backfill else "finance_cli ingest batch --dir <statements_dir>"
    )


@pytest.mark.parametrize(
    ("days_requested", "plaid_first_date", "can_backfill"),
    [
        (30, None, False),
        (None, None, False),
        (None, "2025-01-02", False),
        (None, "2025-01-01", True),
        (None, "2024-12-31", True),
        (30, "2024-12-31", False),
        (730, None, True),
    ],
)
def test_coverage_old_csv_history_cannot_establish_plaid_window(
    coverage_db_path: Path, days_requested: int | None,
    plaid_first_date: str | None, can_backfill: bool,
) -> None:
    with connect(coverage_db_path) as conn:
        conn.execute(
            """UPDATE plaid_items
                  SET link_days_requested = ?, created_at = '2025-06-01T00:00:00Z'
                WHERE id = 'local-legacy'""",
            (days_requested,),
        )
        conn.execute(
            """INSERT INTO transactions (
                   id, account_id, date, description, amount_cents, source, is_active
               ) VALUES ('legacy-csv', 'account-legacy', '2024-01-01', 'Old CSV history',
                         -100, 'csv_import', 1)"""
        )
        if plaid_first_date is not None:
            conn.execute(
                """INSERT INTO transactions (
                       id, account_id, date, description, amount_cents, source, is_active
                   ) VALUES ('legacy-plaid', 'account-legacy', ?, 'Plaid history', -100, 'plaid', 1)""",
                (plaid_first_date,),
            )
        result = plaid_client.compute_plaid_coverage(conn, year=2025)

    report = next(report for report in result["accounts"] if report["account_id"] == "account-legacy")
    assert report["reachable"] == "live"
    assert report["first_txn_date"] == "2024-01-01"
    assert report["by_source"]["csv_import"]["first_date"] == "2024-01-01"
    assert report["by_source"].get("plaid", {}).get("first_date") == plaid_first_date
    if days_requested == 30:
        assert report["expected_earliest_date"] == "2025-05-02"
    elif days_requested is None:
        assert report["expected_earliest_date"] is None
    assert report["can_backfill_year"] is can_backfill
    assert report["next_step"] == (
        "finance_cli plaid sync --backfill --account account-legacy"
        if can_backfill else "finance_cli ingest batch --dir <statements_dir>"
    )


@pytest.mark.parametrize("year", [-1, 0, 10000, True, 2025.5, "2025"])
def test_coverage_rejects_invalid_year(coverage_db_path: Path, year) -> None:
    with connect(coverage_db_path) as conn:
        with pytest.raises(ValueError, match="year must be an integer between 1 and 9999"):
            plaid_client.compute_plaid_coverage(conn, year=year)


@pytest.mark.parametrize("year", [1, 9999])
def test_coverage_accepts_boundary_years(coverage_db_path: Path, year: int) -> None:
    with connect(coverage_db_path) as conn:
        result = plaid_client.compute_plaid_coverage(conn, year=year)

    assert result["year"] == year
    assert all(report["year_coverage"]["year"] == year for report in result["accounts"])


@pytest.mark.parametrize("year", ["0", "10000"])
def test_coverage_cli_rejects_invalid_year(
    coverage_db_path: Path, monkeypatch, capsys, year: str,
) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(coverage_db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")

    code, payload = _run_cli(["plaid", "coverage", "--year", year], capsys)

    assert code != 0
    assert payload["status"] == "error"
    assert payload["error_code"] == "validation_error"
    assert "year must be an integer between 1 and 9999" in payload["error"]


def test_coverage_without_year(coverage_db_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(coverage_db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")

    code, payload = _run_cli(["plaid", "coverage"], capsys)

    assert code == 0
    assert payload["command"] == "plaid.coverage"
    assert payload["data"]["year"] is None
    reports = {report["account_id"]: report for report in payload["data"]["accounts"]}
    for report in reports.values():
        assert report["can_backfill_year"] is None
        assert "year_coverage" not in report
    assert reports["account-healthy"]["first_txn_date"] == "2023-04-01"
    assert reports["account-healthy"]["last_txn_date"] == "2026-01-01"
    assert reports["account-recent"]["next_step"] == (
        "finance_cli plaid sync --backfill --account account-recent"
    )
    assert reports["account-reauth"]["next_step"] == (
        "finance_cli plaid link --update --item item-reauth"
    )
    assert reports["account-unlinked"]["reachable"] == "unlinked"
    assert reports["account-unlinked"]["next_step"] == "finance_cli plaid link"
    assert reports["account-orphan"]["reachable"] == "item_missing"
    assert reports["account-orphan"]["next_step"] == "finance_cli plaid link"
    assert reports["account-local-ref"]["reachable"] == "item_missing"
    assert reports["account-local-ref"]["next_step"] == "finance_cli plaid link"


@pytest.mark.parametrize(
    ("proxy_items", "healthy_source", "orphan_source"),
    [
        ([{"plaid_item_id": "item-healthy", "status": "error"}], "proxy_mismatch", "local"),
        ([{"plaid_item_id": "item-healthy", "status": "active", "needs_reauth": False,
           "error_code": None, "consent_expiration_time": "2027-01-01T00:00:00Z",
           "link_days_requested": 730, "created_at": "2026-01-01T12:00:00Z",
           "last_sync_at": "2026-02-01T08:00:00Z"}], "local", "local"),
        ([{"item_id": "item-healthy", "status": "ACTIVE", "needs_reauth": 0,
           "last_synced_at": "2026-02-01T08:00:00Z"}], "local", "local"),
        ([{"plaid_item_id": "item-healthy", "needs_reauth": True}], "proxy_mismatch", "local"),
        ([{"plaid_item_id": "item-healthy", "link_days_requested": 30}], "proxy_mismatch", "local"),
        ([{"plaid_item_id": "item-healthy", "last_synced_at": None}], "proxy_mismatch", "local"),
        ([], "proxy_mismatch", "local"),
        ([{"plaid_item_id": "item-missing", "status": "active"}],
         "proxy_mismatch", "proxy_mismatch"),
    ],
)
def test_coverage_proxy_comparison_preserves_local_reachability(
    coverage_db_path: Path, proxy_items: list[dict], healthy_source: str, orphan_source: str,
) -> None:
    with connect(coverage_db_path) as conn:
        local_result = plaid_client.compute_plaid_coverage(conn, year=2025)
        compared_result = plaid_client.compute_plaid_coverage(conn, year=2025, proxy_items=proxy_items)

    local_reports = {report["account_id"]: report for report in local_result["accounts"]}
    compared_reports = {report["account_id"]: report for report in compared_result["accounts"]}
    assert compared_reports["account-healthy"]["status_source"] == healthy_source
    assert compared_reports["account-local-ref"]["status_source"] == "local"
    assert compared_reports["account-orphan"]["status_source"] == orphan_source
    assert compared_reports["account-unlinked"]["status_source"] == "local"
    assert compared_reports["account-healthy"]["reachable"] == "live"
    assert compared_reports["account-orphan"]["reachable"] == "item_missing"
    for account_id, report in compared_reports.items():
        assert report == {**local_reports[account_id], "status_source": report["status_source"]}


def test_plaid_status_reports_configuration(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.delenv("PLAID_CLIENT_ID", raising=False)
    monkeypatch.delenv("PLAID_SECRET", raising=False)
    monkeypatch.delenv("PLAID_ENV", raising=False)

    code, payload = _run_cli(["plaid", "status"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.status"
    assert payload["data"]["configured"] is False
    assert isinstance(payload["data"]["items"], list)


def test_plaid_status_highlights_error_items(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO plaid_items (
                id, plaid_item_id, institution_name, status, access_token_ref,
                sync_cursor, last_sync_at
            ) VALUES (?, 'item_amex', 'Amex', 'active', 'secret/item_amex',
                'cursor-secret', '2026-02-21T10:30:00')
            """,
            (uuid.uuid4().hex,),
        )
        conn.execute(
            """
            INSERT INTO plaid_items (
                id, plaid_item_id, institution_name, status, access_token_ref,
                error_code, last_sync_at
            ) VALUES (?, 'item_paypal', 'PayPal', 'error', 'secret/item_paypal',
                ?, NULL)
            """,
            (
                uuid.uuid4().hex,
                "ITEM_LOGIN_REQUIRED session expired and needs relink because credentials changed at institution",
            ),
        )
        conn.commit()

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )

    code, payload = _run_cli(["plaid", "status"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.status"
    assert payload["data"]["active_count"] == 1
    assert payload["data"]["error_count"] == 1
    assert payload["data"]["token_missing_count"] == 0
    assert payload["summary"]["error_count"] == 1
    assert payload["summary"]["token_missing_count"] == 0
    assert all("access_token_ref" not in item for item in payload["data"]["items"])
    assert all("sync_cursor" not in item for item in payload["data"]["items"])
    active_item = next(item for item in payload["data"]["items"] if item["plaid_item_id"] == "item_amex")
    assert active_item["has_token_ref"] is True
    assert payload["cli_report"] is not None
    assert "items=2 active=1 errors=1 configured=True sdk=True" in payload["cli_report"]
    assert "Amex: status=active last_sync=2026-02-21T10:30:00" in payload["cli_report"]
    assert "PayPal: status=error last_sync=never error=ITEM_LOGIN_REQUIRED" in payload["cli_report"]
    assert "-> Fix: finance plaid link --update --item item_paypal --wait --user-id default" in payload["cli_report"]


def test_plaid_status_reports_active_items_missing_token_refs(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO plaid_items (
                id, plaid_item_id, institution_name, status, access_token_ref,
                last_sync_at
            ) VALUES (?, 'item_missing_token', 'Missing Token Bank', 'active',
                NULL, '2026-02-21T10:30:00')
            """,
            (uuid.uuid4().hex,),
        )
        conn.commit()

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )

    code, payload = _run_cli(["plaid", "status"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["active_count"] == 1
    assert payload["data"]["error_count"] == 0
    assert payload["data"]["token_missing_count"] == 1
    assert payload["summary"]["token_missing_count"] == 1

    item = payload["data"]["items"][0]
    assert item["plaid_item_id"] == "item_missing_token"
    assert item["has_token_ref"] is False
    assert item["token_missing"] is True
    assert "access_token_ref" not in item
    assert "sync_cursor" not in item

    assert "token_missing=1" in payload["cli_report"]
    assert "Missing Token Bank: status=active last_sync=2026-02-21T10:30:00" in payload["cli_report"]
    assert "token=missing" in payload["cli_report"]
    assert "finance plaid unlink --item item_missing_token" in payload["cli_report"]


@pytest.mark.parametrize("account_args", [{}, {"account": None}, {"account": ""}])
def test_plaid_sync_threads_explicit_rules_path(
    tmp_path: Path, monkeypatch, account_args: dict[str, object]
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text("{}\n", encoding="utf-8")

    captured: dict[str, object] = {}

    def fake_run_sync(
        conn,
        days=None,
        item_id=None,
        force_refresh=False,
        backfill=False,
        region_name=None,
        rules_path=None,
    ):
        del conn, backfill, region_name
        captured["days"] = days
        captured["item_id"] = item_id
        captured["force_refresh"] = force_refresh
        captured["rules_path"] = rules_path
        return {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "added": 2,
            "modified": 0,
            "removed": 0,
            "total_elapsed_ms": 5,
            "errors": [],
            "items": [],
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.run_sync", fake_run_sync)

    with connect(db_path) as conn:
        result = plaid_cmd.handle_sync(
            SimpleNamespace(days=30, item="item_123", force=True, **account_args),
            conn,
            rules_path=rules_path,
        )

    assert captured == {
        "days": 30,
        "item_id": "item_123",
        "force_refresh": True,
        "rules_path": rules_path,
    }
    assert result["summary"]["items_synced"] == 1
    assert result["summary"]["added"] == 2


@pytest.mark.parametrize("account", ["local_account", "plaid_account"])
def test_plaid_sync_forwards_explicit_account(tmp_path: Path, monkeypatch, account: str) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    captured: dict[str, object] = {}

    def fake_run_sync(conn, days=None, item_id=None, **kwargs):
        del conn, days, item_id
        captured.update(kwargs)
        return {
            "items_requested": 1,
            "items_synced": 1,
            "items_failed": 0,
            "added": 0,
            "modified": 0,
            "removed": 0,
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.run_sync", fake_run_sync)

    with connect(db_path) as conn:
        plaid_cmd.handle_sync(
            SimpleNamespace(days=None, item=None, force=False, account=account),
            conn,
        )

    assert captured["account"] == account


def test_plaid_unlink_marks_item_disconnected(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    plaid_item_id = "item_test_123"
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO plaid_items (id, plaid_item_id, institution_name, status)
            VALUES (?, ?, 'Test Bank', 'active')
            """,
            (uuid.uuid4().hex, plaid_item_id),
        )
        conn.execute(
            """
            INSERT INTO accounts (id, plaid_item_id, institution_name, account_type, is_active)
            VALUES (?, ?, 'Test Bank', 'checking', 1)
            """,
            (uuid.uuid4().hex, plaid_item_id),
        )
        conn.commit()

    code, payload = _run_cli(["plaid", "unlink", "--item", plaid_item_id], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert Path(payload["data"]["backup_path"]).exists()

    with connect(db_path) as conn:
        item = conn.execute("SELECT status FROM plaid_items WHERE plaid_item_id = ?", (plaid_item_id,)).fetchone()
        account = conn.execute("SELECT is_active FROM accounts WHERE plaid_item_id = ?", (plaid_item_id,)).fetchone()

    # Items with no access_token_ref are deleted rather than marked disconnected
    assert item is None
    assert account["is_active"] == 0


def test_plaid_link_wait_success(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.create_hosted_link_session",
        lambda conn, user_id, update_item_id=None, include_balance=False, include_liabilities=False, requested_products=None: {
            "link_token": "link-token-123",
            "hosted_link_url": "https://plaid.test/link",
            "expiration": "2030-01-01T00:00:00Z",
            "requested_products": ["transactions"],
            "update_item_id": update_item_id,
        },
    )
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.complete_link_session",
        lambda conn, user_id, link_token, timeout_seconds, poll_seconds, requested_products=None, allow_duplicate_institution=False: {
            "id": "local-item-id",
            "plaid_item_id": "item_live_123",
            "institution_name": "Test Bank",
            "access_token_ref": "plaid_token_user_test-bank",
            "status": "active",
        },
    )

    code, payload = _run_cli(["plaid", "link", "--user-id", "user", "--wait"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["session"]["link_token"] == "link-token-123"
    assert payload["data"]["linked_item"]["plaid_item_id"] == "item_live_123"
    assert Path(payload["data"]["backup_path"]).exists()


def test_plaid_link_wait_failure_returns_error_envelope(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.create_hosted_link_session",
        lambda conn, user_id, update_item_id=None, include_balance=False, include_liabilities=False, requested_products=None: {
            "link_token": "link-token-123",
            "hosted_link_url": "https://plaid.test/link",
            "expiration": "2030-01-01T00:00:00Z",
            "requested_products": ["transactions"],
            "update_item_id": update_item_id,
        },
    )

    def _fail_complete(
        conn,
        user_id,
        link_token,
        timeout_seconds,
        poll_seconds,
        requested_products=None,
        allow_duplicate_institution=False,
    ):
        raise RuntimeError("public token exchange failed")

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.complete_link_session", _fail_complete)

    code = main(["plaid", "link", "--user-id", "user", "--wait"])
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "error"
    assert payload["command"] == "plaid.link"
    assert "public token exchange failed" in payload["error"]


def test_handle_plaid_exchange_completes_link_session(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    captured: dict[str, object] = {}

    def _fake_complete_link_session(
        conn,
        user_id,
        link_token,
        timeout_seconds,
        poll_seconds,
        requested_products=None,
        allow_duplicate_institution=False,
    ):
        captured["conn"] = conn
        captured["user_id"] = user_id
        captured["link_token"] = link_token
        captured["timeout_seconds"] = timeout_seconds
        captured["poll_seconds"] = poll_seconds
        captured["requested_products"] = requested_products
        captured["allow_duplicate_institution"] = allow_duplicate_institution
        return {
            "plaid_item_id": "item_live_123",
            "institution_name": "Test Bank",
            "status": "active",
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.complete_link_session", _fake_complete_link_session)

    with connect(db_path) as conn:
        result = plaid_cmd.handle_plaid_exchange(
            SimpleNamespace(link_token="link-token-123", requested_products=["transactions", "liabilities"]),
            conn,
        )

    assert captured["user_id"] == "finance-cli-user"
    assert captured["link_token"] == "link-token-123"
    assert captured["timeout_seconds"] == 300
    assert captured["poll_seconds"] == 10
    assert captured["requested_products"] == ["transactions", "liabilities"]
    assert captured["allow_duplicate_institution"] is False
    assert result["data"]["plaid_item_id"] == "item_live_123"
    assert result["summary"]["status"] == "active"


def test_plaid_products_backfill_success(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.backfill_item_products",
        lambda conn, item_id=None: {
            "items_requested": 1,
            "items_updated": 1,
            "items_failed": 0,
            "errors": [],
            "items": [{"plaid_item_id": "item_abc", "consented_products": ["transactions", "liabilities"]}],
        },
    )

    code, payload = _run_cli(["plaid", "products-backfill"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.products_backfill"
    assert payload["summary"]["items_updated"] == 1


def test_plaid_link_sanitizes_email_user_id_for_link_session(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    captured: dict[str, str] = {}
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )

    def _fake_create_hosted_link_session(
        conn,
        user_id,
        update_item_id=None,
        include_balance=False,
        include_liabilities=False,
        requested_products=None,
    ):
        captured["user_id"] = user_id
        return {
            "link_token": "link-token-123",
            "hosted_link_url": "https://plaid.test/link",
            "expiration": "2030-01-01T00:00:00Z",
            "requested_products": ["transactions"],
            "update_item_id": update_item_id,
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.create_hosted_link_session", _fake_create_hosted_link_session)

    code, payload = _run_cli(["plaid", "link", "--user-id", "user@example.com"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["user_id_sanitized"] is True
    assert payload["data"]["client_user_id"].startswith("user_")
    assert captured["user_id"] == payload["data"]["client_user_id"]


def test_plaid_link_wait_passes_allow_duplicate_flag(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    captured: dict[str, bool] = {}
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.create_hosted_link_session",
        lambda conn, user_id, update_item_id=None, include_balance=False, include_liabilities=False, requested_products=None: {
            "link_token": "link-token-123",
            "hosted_link_url": "https://plaid.test/link",
            "expiration": "2030-01-01T00:00:00Z",
            "requested_products": ["transactions"],
            "update_item_id": update_item_id,
        },
    )

    def _fake_complete_link_session(
        conn,
        user_id,
        link_token,
        timeout_seconds,
        poll_seconds,
        requested_products=None,
        allow_duplicate_institution=False,
    ):
        captured["allow_duplicate_institution"] = allow_duplicate_institution
        return {
            "id": "local-item-id",
            "plaid_item_id": "item_live_123",
            "institution_name": "Test Bank",
            "access_token_ref": "plaid_token_user_test-bank",
            "status": "active",
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.complete_link_session", _fake_complete_link_session)

    code, payload = _run_cli(["plaid", "link", "--user-id", "user", "--wait", "--allow-duplicate"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert captured["allow_duplicate_institution"] is True


def test_plaid_link_wait_passes_sanitized_user_id_to_completion(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    captured: dict[str, str] = {}
    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )

    def _fake_create_hosted_link_session(
        conn,
        user_id,
        update_item_id=None,
        include_balance=False,
        include_liabilities=False,
        requested_products=None,
    ):
        captured["create_user_id"] = user_id
        return {
            "link_token": "link-token-123",
            "hosted_link_url": "https://plaid.test/link",
            "expiration": "2030-01-01T00:00:00Z",
            "requested_products": ["transactions"],
            "update_item_id": update_item_id,
        }

    def _fake_complete_link_session(
        conn,
        user_id,
        link_token,
        timeout_seconds,
        poll_seconds,
        requested_products=None,
        allow_duplicate_institution=False,
    ):
        captured["complete_user_id"] = user_id
        return {
            "id": "local-item-id",
            "plaid_item_id": "item_live_123",
            "institution_name": "Test Bank",
            "access_token_ref": "plaid_token_user_test-bank",
            "status": "active",
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.create_hosted_link_session", _fake_create_hosted_link_session)
    monkeypatch.setattr("finance_cli.commands.plaid_cmd.complete_link_session", _fake_complete_link_session)

    code, payload = _run_cli(["plaid", "link", "--user-id", "john doe", "--wait"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["user_id_sanitized"] is True
    assert captured["create_user_id"] == "john-doe"
    assert captured["complete_user_id"] == "john-doe"


def test_plaid_balance_refresh_success(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.refresh_balances",
        lambda conn, item_id=None, **kwargs: {
            "items_requested": 1,
            "items_refreshed": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "accounts_updated": 2,
            "snapshots_updated": 2,
            "errors": [],
            "items": [],
        },
    )

    code, payload = _run_cli(["plaid", "balance-refresh"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.balance_refresh"
    assert payload["summary"]["accounts_updated"] == 2


def test_plaid_liabilities_sync_success(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.fetch_liabilities",
        lambda conn, item_id=None, **kwargs: {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "liabilities_upserted": 3,
            "liabilities_deactivated": 1,
            "errors": [],
            "items": [],
        },
    )

    code, payload = _run_cli(["plaid", "liabilities-sync"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.liabilities_sync"
    assert payload["summary"]["liabilities_upserted"] == 3


def test_plaid_liabilities_sync_serializes_date_and_datetime_payload(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.fetch_liabilities",
        lambda conn, item_id=None, **kwargs: {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "liabilities_upserted": 1,
            "liabilities_deactivated": 0,
            "errors": [],
            "items": [{"as_of": date(2026, 2, 18), "generated_at": datetime(2026, 2, 18, 10, 15, 0)}],
        },
    )

    code, payload = _run_cli(["plaid", "liabilities-sync"], capsys)
    assert code == 0
    assert payload["data"]["items"][0]["as_of"] == "2026-02-18"
    assert payload["data"]["items"][0]["generated_at"] == "2026-02-18 10:15:00"


def test_sync_force_flag_forwards_to_run_sync(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    captured: dict[str, bool] = {}

    def _fake_run_sync(conn, days=None, item_id=None, **kwargs):
        captured["force_refresh"] = bool(kwargs.get("force_refresh"))
        return {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "added": 0,
            "modified": 0,
            "removed": 0,
            "total_elapsed_ms": 0,
            "errors": [],
            "items": [],
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.run_sync", _fake_run_sync)

    code, payload = _run_cli(["plaid", "sync", "--force"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert captured["force_refresh"] is True


def test_sync_backfill_flag_forwards_to_run_sync(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    captured: dict[str, object] = {}

    def _fake_run_sync(conn, days=None, item_id=None, **kwargs):
        del conn
        captured["days"] = days
        captured["item_id"] = item_id
        captured["force_refresh"] = bool(kwargs.get("force_refresh"))
        captured["backfill"] = bool(kwargs.get("backfill"))
        return {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "added": 0,
            "modified": 0,
            "removed": 0,
            "total_elapsed_ms": 0,
            "errors": [],
            "items": [],
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.run_sync", _fake_run_sync)

    code, payload = _run_cli(
        ["plaid", "sync", "--days", "730", "--item", "item_123", "--backfill"],
        capsys,
    )
    assert code == 0
    assert payload["status"] == "success"
    assert captured == {
        "days": 730,
        "item_id": "item_123",
        "force_refresh": False,
        "backfill": True,
    }
    assert payload["summary"]["backfill"] is True


def test_plaid_sync_proxies_when_using_local_sync_db(tmp_path: Path, monkeypatch, capsys) -> None:
    local_root = tmp_path / ".cashnerd"
    local_data = local_root / "data"
    local_db = local_data / "finance.db"
    local_data.mkdir(parents=True)

    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(local_data))
    monkeypatch.delenv("FINANCE_CLI_DB", raising=False)

    import finance_cli.sync.cli_proxy as cli_proxy
    import finance_cli.sync.auth as sync_auth
    import finance_cli.sync.config as sync_config
    import finance_cli.sync.engine as sync_engine

    monkeypatch.setattr(sync_config, "CASHNERD_DIR", local_root)
    monkeypatch.setattr(sync_config, "CASHNERD_CONFIG_PATH", local_root / "config.json")
    monkeypatch.setattr(sync_config, "CASHNERD_AUTH_DIR", local_root / "auth")
    monkeypatch.setattr(sync_config, "CASHNERD_TOKEN_PATH", local_root / "auth" / "token.json")
    monkeypatch.setattr(sync_config, "CASHNERD_DATA_DIR", local_data)
    monkeypatch.setattr(sync_config, "CASHNERD_DB_PATH", local_db)
    monkeypatch.setattr(sync_config, "CASHNERD_RULES_PATH", local_data / "rules.yaml")
    monkeypatch.setattr(sync_config, "CASHNERD_UPLOADS_DIR", local_data / "uploads")
    monkeypatch.setattr(sync_config, "CASHNERD_SKILL_STATE_PATH", local_data / "skill_state.json")
    monkeypatch.setattr(sync_config, "CASHNERD_AGENT_MEMORY_PATH", local_data / "agent_memory.md")
    monkeypatch.setattr(sync_config, "CASHNERD_SYNC_DIR", local_root / "sync")
    monkeypatch.setattr(sync_config, "CASHNERD_PENDING_CHANGESET_PATH", local_root / "sync" / "pending_changeset.json")
    monkeypatch.setattr(sync_config, "CASHNERD_SYNC_LOG_PATH", local_root / "sync" / "sync_log.json")

    monkeypatch.setattr(sync_engine, "CASHNERD_DIR", sync_config.CASHNERD_DIR)
    monkeypatch.setattr(sync_engine, "CASHNERD_DATA_DIR", sync_config.CASHNERD_DATA_DIR)
    monkeypatch.setattr(sync_engine, "CASHNERD_DB_PATH", sync_config.CASHNERD_DB_PATH)
    monkeypatch.setattr(sync_engine, "CASHNERD_RULES_PATH", sync_config.CASHNERD_RULES_PATH)
    monkeypatch.setattr(sync_engine, "CASHNERD_SKILL_STATE_PATH", sync_config.CASHNERD_SKILL_STATE_PATH)
    monkeypatch.setattr(sync_engine, "CASHNERD_AGENT_MEMORY_PATH", sync_config.CASHNERD_AGENT_MEMORY_PATH)
    monkeypatch.setattr(sync_engine, "CASHNERD_PENDING_CHANGESET_PATH", sync_config.CASHNERD_PENDING_CHANGESET_PATH)
    monkeypatch.setattr(sync_engine, "CASHNERD_SYNC_LOG_PATH", sync_config.CASHNERD_SYNC_LOG_PATH)
    monkeypatch.setattr(cli_proxy, "CASHNERD_DB_PATH", local_db)
    monkeypatch.setattr(sync_auth, "CASHNERD_TOKEN_PATH", sync_config.CASHNERD_TOKEN_PATH)

    proxy_calls: list[tuple[str, dict[str, object], bool]] = []
    pulls = 0

    async def fake_proxy_tool(self, tool_name, arguments=None, *, wait_for_subscriber=True):
        del self
        proxy_calls.append((tool_name, dict(arguments or {}), wait_for_subscriber))
        return {
            "data": {
                "items_requested": 1,
                "items_synced": 1,
                "items_skipped": 0,
                "items_failed": 0,
                "added": 2,
                "modified": 0,
                "removed": 0,
                "total_elapsed_ms": 12,
                "errors": [],
                "items": [],
            },
            "summary": {"items_synced": 1, "added": 2},
        }

    async def fake_pull(self):
        nonlocal pulls
        del self
        pulls += 1
        return True

    monkeypatch.setattr(sync_engine.SyncEngine, "proxy_tool", fake_proxy_tool)
    monkeypatch.setattr(sync_engine.SyncEngine, "pull", fake_pull)

    def _unexpected_run_sync(*args, **kwargs):
        raise AssertionError("local synced Plaid sync should use the server proxy")

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.run_sync", _unexpected_run_sync)

    code, payload = _run_cli(["plaid", "sync", "--force", "--backfill"], capsys)

    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "plaid.sync"
    assert proxy_calls == [
        ("plaid_sync", {"days": None, "item": None, "force": True, "backfill": True}, False)
    ]
    assert pulls == 1
    assert payload["data"]["items_synced"] == 1
    assert "items_synced=1" in payload["cli_report"]


def test_plaid_sync_cli_includes_elapsed(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    monkeypatch.setattr(
        "finance_cli.commands.plaid_cmd.run_sync",
        lambda conn, days=None, item_id=None, **kwargs: {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "added": 2,
            "modified": 3,
            "removed": 1,
            "total_elapsed_ms": 321,
            "errors": [],
            "items": [],
        },
    )

    code = main(["plaid", "sync", "--format", "cli"])
    output = capsys.readouterr().out
    assert code == 0
    assert "elapsed=321ms" in output


def test_balance_force_flag_forwards(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    captured: dict[str, bool] = {}

    def _fake_refresh(conn, item_id=None, **kwargs):
        captured["force_refresh"] = bool(kwargs.get("force_refresh"))
        return {
            "items_requested": 1,
            "items_refreshed": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "accounts_updated": 0,
            "snapshots_updated": 0,
            "errors": [],
            "items": [],
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.refresh_balances", _fake_refresh)

    code, payload = _run_cli(["plaid", "balance-refresh", "--force"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert captured["force_refresh"] is True


def test_liabilities_force_flag_forwards(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    captured: dict[str, bool] = {}

    def _fake_liabilities(conn, item_id=None, **kwargs):
        captured["force_refresh"] = bool(kwargs.get("force_refresh"))
        return {
            "items_requested": 1,
            "items_synced": 1,
            "items_skipped": 0,
            "items_failed": 0,
            "liabilities_upserted": 0,
            "liabilities_deactivated": 0,
            "errors": [],
            "items": [],
        }

    monkeypatch.setattr("finance_cli.commands.plaid_cmd.fetch_liabilities", _fake_liabilities)

    code, payload = _run_cli(["plaid", "liabilities-sync", "--force"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert captured["force_refresh"] is True
