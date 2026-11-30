from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from argparse import ArgumentParser, Namespace
from pathlib import Path

import pytest

from finance_cli.commands import stripe_cmd
from finance_cli.stripe_client import StripeConfigStatus, StripeSyncError, StripeUnavailableError


class _FakeStripe:
    def __init__(self):
        self.api_key = None
        self.Account = type("_Account", (), {"retrieve": staticmethod(self._retrieve_account)})
        self.Balance = type("_Balance", (), {"retrieve": staticmethod(self._retrieve_balance)})
        self.BalanceTransaction = type("_BT", (), {"list": staticmethod(self._list)})

    @staticmethod
    def _retrieve_account():
        return {"id": "acct_cmd_123", "business_profile": {"name": "Cmd LLC"}}

    @staticmethod
    def _retrieve_balance():
        return {
            "available": [{"currency": "usd", "amount": 12345}],
            "pending": [{"currency": "usd", "amount": 500}],
        }

    @staticmethod
    def _list(**kwargs):
        del kwargs
        return {"data": [], "has_more": False}


def _migrated_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.create_function("current_session_id", 0, lambda: "", deterministic=True)
    migration_dir = Path(__file__).resolve().parents[1] / "migrations"
    for path in sorted(migration_dir.glob("*.sql")):
        conn.executescript(path.read_text(encoding="utf-8"))
    return conn


def _ns(**kwargs) -> Namespace:
    return Namespace(**kwargs)


def test_link_not_configured_returns_ready_false(monkeypatch) -> None:
    conn = _migrated_conn()
    try:
        monkeypatch.setattr(
            "finance_cli.commands.stripe_cmd.config_status",
            lambda conn: StripeConfigStatus(
                configured=False,
                has_sdk=True,
                missing_env=["STRIPE_API_KEY"],
                account_name=None,
                connection_count=0,
            ),
        )

        result = stripe_cmd.handle_link(_ns(), conn)
        assert result["data"]["ready"] is False
        assert "STRIPE_API_KEY" in result["data"]["missing_env"]
    finally:
        conn.close()


def test_link_success_creates_connection_and_account(monkeypatch) -> None:
    conn = _migrated_conn()
    try:
        fake = _FakeStripe()
        monkeypatch.setenv("STRIPE_API_KEY", "sk_test_cmd")
        monkeypatch.setattr("finance_cli.stripe_client._has_stripe_sdk", lambda: True)
        monkeypatch.setattr("finance_cli.stripe_client._import_stripe", lambda: fake)

        result = stripe_cmd.handle_link(_ns(), conn)
        assert result["summary"]["ready"] is True

        connection = conn.execute("SELECT * FROM stripe_connections WHERE id = 'default'").fetchone()
        assert connection is not None
        assert connection["account_id"] == "acct_cmd_123"

        account = conn.execute(
            """
            SELECT institution_name, account_name, source, is_business
              FROM accounts
             WHERE institution_name = 'Stripe' AND account_name = 'Stripe Balance'
            """
        ).fetchone()
        assert account is not None
        assert account["source"] == "stripe"
        assert int(account["is_business"] or 0) == 1
    finally:
        conn.close()


def test_sync_passes_days_and_force(monkeypatch) -> None:
    conn = _migrated_conn()
    try:
        captured: dict[str, object] = {}

        def _fake_run_sync(conn, days=None, force=False, backfill=False):
            captured["days"] = days
            captured["force"] = force
            captured["backfill"] = backfill
            return {
                "charges_added": 0,
                "fees_added": 0,
                "refunds_added": 0,
                "adjustments_added": 0,
                "payouts_matched": 0,
                "payouts_ambiguous": 0,
                "payouts_unmatched": 0,
                "unmatched_payouts": [{"id": "po_unmatched", "amount_cents": 1000, "arrival_date": "2025-01-12"}],
                "skipped_existing": 0,
                "skipped_non_usd": 0,
                "skipped_unknown_type": 0,
                "errors": [],
                "skipped_cooldown": False,
            }

        monkeypatch.setattr("finance_cli.commands.stripe_cmd.run_sync", _fake_run_sync)

        result = stripe_cmd.handle_sync(_ns(days=14, force=True, backfill=False), conn)
        assert result["data"]["unmatched_payouts"] == result["summary"]["unmatched_payouts"]
        assert result["summary"]["unmatched_payouts"][0]["id"] == "po_unmatched"
        assert captured == {"days": 14, "force": True, "backfill": False}
    finally:
        conn.close()


def test_sync_passes_backfill(monkeypatch) -> None:
    conn = _migrated_conn()
    try:
        captured: dict[str, object] = {}

        def _fake_run_sync(conn, days=None, force=False, backfill=False):
            captured["days"] = days
            captured["force"] = force
            captured["backfill"] = backfill
            return {
                "charges_added": 0,
                "fees_added": 0,
                "refunds_added": 0,
                "adjustments_added": 0,
                "payouts_matched": 0,
                "payouts_ambiguous": 0,
                "payouts_unmatched": 0,
                "skipped_existing": 0,
                "skipped_non_usd": 0,
                "skipped_unknown_type": 0,
                "errors": [],
                "skipped_cooldown": False,
            }

        monkeypatch.setattr("finance_cli.commands.stripe_cmd.run_sync", _fake_run_sync)

        stripe_cmd.handle_sync(_ns(days=None, force=False, backfill=True), conn)
        assert captured == {"days": None, "force": False, "backfill": True}
    finally:
        conn.close()


def test_status_returns_connection_info(monkeypatch) -> None:
    conn = _migrated_conn()
    try:
        conn.execute(
            """
            INSERT INTO stripe_connections (
                id, account_id, account_name, api_key_ref, sync_cursor, last_sync_at, status
            ) VALUES ('default', 'acct_status_123', 'Status LLC', 'STRIPE_API_KEY', '1700000000', '2026-01-01 00:00:00', 'active')
            """
        )
        conn.execute(
            """
            INSERT INTO transactions (
                id, dedupe_key, date, description, amount_cents, source, source_category, use_type
            ) VALUES (?, ?, '2026-01-10', 'Stripe charge', 1000, 'stripe', 'charge', 'Business')
            """,
            (uuid.uuid4().hex, f"stripe:{uuid.uuid4().hex}:charge"),
        )
        conn.commit()

        monkeypatch.setattr(
            "finance_cli.commands.stripe_cmd.config_status",
            lambda conn: StripeConfigStatus(
                configured=True,
                has_sdk=True,
                missing_env=[],
                account_name="Status LLC",
                connection_count=1,
            ),
        )
        monkeypatch.setattr(
            "finance_cli.commands.stripe_cmd.balance_status",
            lambda: {"available_cents": 12345, "pending_cents": 500},
        )
        monkeypatch.setattr(
            stripe_cmd,
            "key_read_status",
            lambda conn: {
                "key_kind": "restricted",
                "key_mode": "live",
                "read_permissions": {
                    "balance": {"status": "pass"},
                    "disputes": {"status": "fail", "error_type": "PermissionError"},
                },
            },
        )

        result = stripe_cmd.handle_status(_ns(), conn)
        assert result["data"]["configured"] is True
        assert result["data"]["connection"]["account_id"] == "acct_status_123"
        assert result["data"]["connection"]["has_api_key_ref"] is True
        assert "api_key_ref" not in result["data"]["connection"]
        assert "sync_cursor" not in result["data"]["connection"]
        assert result["data"]["transaction_count"] == 1
        assert result["data"]["balance"]["available_cents"] == 12345
        assert result["data"]["key_kind"] == "restricted"
        assert result["data"]["key_mode"] == "live"
        assert result["data"]["read_permissions"]["balance"]["status"] == "pass"
        assert result["data"]["read_permissions"]["disputes"] == {
            "status": "fail", "error_type": "PermissionError",
        }
        assert "key_kind=restricted" in result["cli_report"]
        assert "disputes:fail" in result["cli_report"]
    finally:
        conn.close()


def test_revenue_monthly_breakdown() -> None:
    conn = _migrated_conn()
    try:
        rows = [
            ("2026-01-10", 10_000, "charge"),
            ("2026-01-10", -300, "fee"),
            ("2026-01-15", -500, "refund"),
        ]
        for txn_date, amount_cents, source_category in rows:
            conn.execute(
                """
                INSERT INTO transactions (
                    id, dedupe_key, date, description, amount_cents, source, source_category, use_type
                ) VALUES (?, ?, ?, 'Stripe', ?, 'stripe', ?, 'Business')
                """,
                (uuid.uuid4().hex, f"stripe:{uuid.uuid4().hex}:{source_category}", txn_date, amount_cents, source_category),
            )
        conn.commit()

        result = stripe_cmd.handle_revenue(
            _ns(month="2026-01", quarter=None, year=None),
            conn,
        )
        assert result["summary"]["months"] == 1
        assert result["data"]["rows"][0]["gross_cents"] == 10_000
        assert result["data"]["rows"][0]["fees_cents"] == 300
        assert result["data"]["rows"][0]["refunds_cents"] == 500
        assert result["data"]["rows"][0]["net_cents"] == 9200
    finally:
        conn.close()


def test_revenue_empty_period() -> None:
    conn = _migrated_conn()
    try:
        result = stripe_cmd.handle_revenue(
            _ns(month="2026-02", quarter=None, year=None),
            conn,
        )
        assert result["summary"]["months"] == 0
        assert result["data"]["rows"] == []
        assert "No Stripe revenue data" in result["cli_report"]
    finally:
        conn.close()


def test_unlink_sets_disconnected() -> None:
    conn = _migrated_conn()
    try:
        conn.execute(
            """
            INSERT INTO stripe_connections (
                id, account_id, account_name, api_key_ref, sync_cursor, last_sync_at, status
            ) VALUES ('default', 'acct_unlink_123', 'Unlink LLC', 'STRIPE_API_KEY', NULL, NULL, 'active')
            """
        )
        conn.commit()

        result = stripe_cmd.handle_unlink(_ns(), conn)
        row = conn.execute("SELECT status FROM stripe_connections WHERE id = 'default'").fetchone()

        assert result["data"]["status"] == "disconnected"
        assert row["status"] == "disconnected"
    finally:
        conn.close()


def test_mcp_tools_registered(monkeypatch) -> None:
    import finance_cli.mcp_server as mcp_server
    from finance_cli.commands import stripe_cmd as stripe_cmd_module

    calls: list[tuple[str, dict]] = []

    def _fake_call(handler, ns_kwargs):
        calls.append((handler.__name__, dict(ns_kwargs)))
        return {"data": {}, "summary": {}}

    monkeypatch.setattr(mcp_server, "_call", _fake_call)

    mcp_server.stripe_link()
    mcp_server.stripe_sync(days=7, force=True, backfill=False)
    mcp_server.stripe_status()
    mcp_server.stripe_revenue(month="2026-01")
    mcp_server.stripe_unlink()

    assert hasattr(mcp_server, "stripe_link")
    assert hasattr(mcp_server, "stripe_sync")
    assert hasattr(mcp_server, "stripe_status")
    assert hasattr(mcp_server, "stripe_revenue")
    assert hasattr(mcp_server, "stripe_unlink")

    assert calls == [
        (stripe_cmd_module.handle_link.__name__, {}),
        (stripe_cmd_module.handle_sync.__name__, {"days": 7, "force": True, "backfill": False}),
        (stripe_cmd_module.handle_status.__name__, {}),
        (stripe_cmd_module.handle_revenue.__name__, {"month": "2026-01", "quarter": None, "year": None}),
        (stripe_cmd_module.handle_unlink.__name__, {}),
    ]


def _stripe_parser() -> ArgumentParser:
    parser = ArgumentParser()
    stripe_cmd.register(parser.add_subparsers(), ArgumentParser(add_help=False))
    return parser


def _tax_summary_data() -> dict:
    return {
        "year": 2025,
        "tz": "UTC",
        "basis": "created",
        "account": {"livemode": True},
        "monthly": [],
        "totals": {"gross_charges_cents": 10000, "refunds_cents": 500, "fees_cents": 300, "net_cents": 9200},
        "unmatched_payouts": [{"id": "po_unmatched", "amount_cents": 9200, "arrival_date": "2026-01-03"}],
        "checks": [{"id": "payouts_all_paired", "status": "fail"}],
    }


def test_tax_summary_parser_defaults_and_required_year() -> None:
    parser = _stripe_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["stripe", "tax-summary"])
    with pytest.raises(SystemExit):
        parser.parse_args(["stripe", "tax-summary", "--year", "not-a-year"])
    with pytest.raises(SystemExit):
        parser.parse_args(["stripe", "tax-summary", "--year", "2025", "--basis", "invalid"])
    args = parser.parse_args(["stripe", "tax-summary", "--year", "2025"])
    assert args.func is stripe_cmd.handle_tax_summary
    assert args.command_name == "stripe.tax-summary"
    assert args.year == 2025
    assert args.tz == "UTC"
    assert args.basis == "created"
    assert args.tail_days == 90
    assert args.allow_test is False
    assert args.link_payouts is False
    assert args.commit is False
    assert args.reason is None
    assert args.out is None


def test_tax_summary_forwards_engine_options_and_writes_hashed_artifact(monkeypatch, tmp_path) -> None:
    captured = {}
    conn = sqlite3.connect(":memory:")
    artifact = tmp_path / "stripe-summary.json"
    engine_data = _tax_summary_data()

    def fake_tax_summary(actual_conn, **kwargs):
        assert actual_conn is conn
        captured.update(kwargs)
        return engine_data

    monkeypatch.setattr(stripe_cmd, "tax_summary", fake_tax_summary)
    args = _stripe_parser().parse_args([
        "stripe", "tax-summary", "--year", "2025", "--tz", "America/New_York",
        "--basis", "available_on", "--tail-days", "60", "--allow-test",
        "--link-payouts", "--commit", "--reason", "pair bank deposits", "--out", str(artifact),
    ])
    try:
        result = stripe_cmd.handle_tax_summary(args, conn)
    finally:
        conn.close()
    assert captured == {
        "year": 2025, "tz": "America/New_York", "basis": "available_on", "tail_days": 60,
        "allow_test": True, "link_payouts": True, "commit": True, "reason": "pair bank deposits",
    }
    stored_bytes = artifact.read_bytes()
    stored_data = json.loads(stored_bytes)
    assert "artifact" not in stored_data
    assert stored_data == {key: value for key, value in engine_data.items() if key != "artifact"}
    assert result["data"]["artifact"] == {
        "path": str(artifact), "sha256": hashlib.sha256(stored_bytes).hexdigest(),
    }
    assert result["summary"]["totals"]["net_cents"] == 9200
    assert result["summary"]["unmatched_payouts"][0]["id"] == "po_unmatched"
    assert result["summary"]["failed_checks"] == ["payouts_all_paired"]
    assert "gross=$100.00" in result["cli_report"]
    assert "unmatched_payouts=1" in result["cli_report"]


def test_tax_summary_defaults_do_not_write_artifact(monkeypatch) -> None:
    captured = {}

    def fake_tax_summary(conn, **kwargs):
        captured.update(kwargs)
        return _tax_summary_data()

    def unexpected_write(*args, **kwargs):
        pytest.fail("Default tax-summary must not write an artifact")

    monkeypatch.setattr(stripe_cmd, "tax_summary", fake_tax_summary)
    monkeypatch.setattr(Path, "write_bytes", unexpected_write)
    result = stripe_cmd.handle_tax_summary(_ns(year=2025), None)
    assert "artifact" not in result["data"]
    assert captured == {
        "year": 2025, "tz": "UTC", "basis": "created", "tail_days": 90,
        "allow_test": False, "link_payouts": False, "commit": False, "reason": None,
    }


@pytest.mark.parametrize("error_type", [StripeUnavailableError, StripeSyncError, ValueError])
def test_tax_summary_surfaces_integration_errors(monkeypatch, error_type) -> None:
    def fake_tax_summary(*args, **kwargs):
        raise error_type("livemode check failed")

    monkeypatch.setattr(stripe_cmd, "tax_summary", fake_tax_summary)
    with pytest.raises(ValueError, match="livemode"):
        stripe_cmd.handle_tax_summary(_ns(year=2025), None)


def test_tax_summary_proxy_spec_forwards_read_only_options(monkeypatch) -> None:
    from finance_cli.sync import cli_proxy

    monkeypatch.setattr(cli_proxy, "_using_local_sync_db", lambda: True)
    args = _stripe_parser().parse_args([
        "stripe", "tax-summary", "--year", "2025", "--tz", "America/New_York",
        "--basis", "available_on", "--tail-days", "60", "--allow-test", "--out", "summary.json",
    ])
    spec = cli_proxy.local_sync_proxy_spec(args)
    assert spec is not None
    assert spec.tool_name == "stripe_tax_summary"
    assert spec.pull_after is False
    assert spec.build_arguments(args) == {
        "year": 2025, "tz": "America/New_York", "basis": "available_on", "tail_days": 60, "allow_test": True,
    }
    assert "unmatched_payouts=1" in spec.build_cli_report({"data": _tax_summary_data()})


@pytest.mark.parametrize("options", [
    ["--link-payouts"],
    ["--commit"],
    ["--reason", "preserve write intent"],
    ["--link-payouts", "--commit", "--reason", "pair bank deposits"],
])
def test_tax_summary_local_write_intent_bypasses_read_only_proxy(monkeypatch, options) -> None:
    from finance_cli.sync import cli_proxy

    monkeypatch.setattr(cli_proxy, "_using_local_sync_db", lambda: True)
    args = _stripe_parser().parse_args(["stripe", "tax-summary", "--year", "2025", *options])
    assert cli_proxy.local_sync_proxy_spec(args) is None


def test_tax_summary_proxy_writes_artifact_locally(monkeypatch, tmp_path) -> None:
    from finance_cli.sync import cli_proxy

    envelope = {"data": _tax_summary_data(), "summary": {"year": 2025}}

    async def fake_proxy(spec, args):
        assert spec.tool_name == "stripe_tax_summary"
        assert "out" not in spec.build_arguments(args)
        return envelope

    monkeypatch.setattr(cli_proxy, "_run_local_sync_proxy_async", fake_proxy)
    artifact = tmp_path / "proxied-summary.json"
    args = _stripe_parser().parse_args([
        "stripe", "tax-summary", "--year", "2025", "--out", str(artifact),
    ])
    result = cli_proxy.run_local_sync_proxy(cli_proxy._LOCAL_SYNC_PROXY_COMMANDS[args.command_name], args)
    assert result["data"]["artifact"]["sha256"] == hashlib.sha256(artifact.read_bytes()).hexdigest()
    assert "artifact" not in json.loads(artifact.read_bytes())
    assert f"artifact={artifact}" in result["cli_report"]


def test_status_probe_failure_does_not_expose_credentials(monkeypatch) -> None:
    conn = _migrated_conn()
    monkeypatch.setattr(stripe_cmd, "balance_status", lambda *args, **kwargs: {})

    def fail_probe(conn, **kwargs):
        assert kwargs == {"user_id": "status-user"}
        raise RuntimeError("sensitive credential must not escape")

    monkeypatch.setattr(stripe_cmd, "key_read_status", fail_probe)
    monkeypatch.setattr(stripe_cmd, "config_status", lambda conn, **kwargs: StripeConfigStatus(
        configured=True, has_sdk=True, missing_env=[], account_name=None, connection_count=0,
    ))
    try:
        result = stripe_cmd.handle_status(_ns(user_id="status-user"), conn)
    finally:
        conn.close()
    assert result["data"]["key_kind"] == "unknown"
    assert result["data"]["key_mode"] == "unknown"
    assert result["data"]["read_permissions"] == {}
    assert result["data"]["key_read_error_type"] == "RuntimeError"
    assert "sensitive credential" not in json.dumps(result)


@pytest.mark.parametrize("configured,has_sdk", [(False, True), (True, False)])
def test_status_skips_key_probe_without_configuration_or_sdk(monkeypatch, configured, has_sdk) -> None:
    conn = _migrated_conn()
    monkeypatch.setattr(stripe_cmd, "config_status", lambda conn: StripeConfigStatus(
        configured=configured, has_sdk=has_sdk, missing_env=[], account_name=None, connection_count=0,
    ))

    def unexpected_probe(*args, **kwargs):
        pytest.fail("Key read probes require configured credentials and SDK")

    monkeypatch.setattr(stripe_cmd, "key_read_status", unexpected_probe)
    try:
        result = stripe_cmd.handle_status(_ns(), conn)
    finally:
        conn.close()
    assert "key_kind" not in result["data"]
