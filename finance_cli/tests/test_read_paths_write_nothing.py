"""Read-only tools and previews leave the ledger as they found it.

One guard for every MCP tool the registry marks read-only (called with its defaults) and for
the CLI previews of the subscription and monthly pipelines: each runs against a seeded ledger
whose every table is compared, value by value, before and after.

Exempt tables, each a record of the call rather than a change to the user's data:
- ``cost_ledger``, ``agent_command_outcomes``: ``PREVIEW_ALLOWED_TABLES`` (metered model spend and
  the agent's command outcome, kept even for a preview).
- ``errors``, ``error_occurrences``, ``error_alerts``: ``error_capture`` records a tool that failed
  (several read tools fail without their optional context, e.g. ``plan_show`` with no plan).
- ``perf_samples`` (and the ``sqlite_sequence`` counter its AUTOINCREMENT ids bump) and
  ``analytics_events``: per-call timing and feature-usage telemetry (``debt_simulate`` and
  ``spending_trends`` log a usage event); an insert into any other AUTOINCREMENT table still shows up there.

One named exception, for two calls only (``test_bundle_checks_write_only_their_security_record``):
``db_backup_verify`` and a ``db_import_preferences`` preview open a bundle holding the user's whole
ledger or preference set, and that is audited even when nothing changes (``finance_cli/sensitive_audit.py``,
module docstring): each appends a ``sensitive_audit_events`` row, and a verify that passes also stamps
``backup_log.signature_verified_at``, the freshness ``setup`` reports (``finance_cli/commands/setup_cmd.py``).
Every other read-only tool and preview here is held to the full guard, those two tables included.
"""
from __future__ import annotations

import inspect
import json
import re
import uuid
from datetime import date, timedelta
from pathlib import Path

import pytest

from finance_cli import tool_registry
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.ledger_guard import _WRITE_VERBS
from finance_cli.preview_guard import PREVIEW_ALLOWED_TABLES

EXEMPT_TABLES = frozenset(PREVIEW_ALLOWED_TABLES) | {
    "errors",
    "error_occurrences",
    "error_alerts",
    "perf_samples",
    "analytics_events",
    "sqlite_sequence",
}
# What a bundle check writes, and nothing else may: see the module docstring.
BUNDLE_CHECK_RECORDS = frozenset({"sensitive_audit_events", "backup_log"})


def _snapshot(path: Path) -> dict[str, tuple]:
    with connect(path) as conn:
        names = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
        return {
            name: tuple(sorted((tuple(row) for row in conn.execute('SELECT * FROM "' + name.replace('"', '""') + '"')), key=repr))
            for name in names
            if name not in EXEMPT_TABLES
        }


def _changed(before: dict[str, tuple], after: dict[str, tuple]) -> list[str]:
    return sorted(table for table in before.keys() | after.keys() if before.get(table) != after.get(table))


@pytest.fixture()
def seeded_ledger(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    today = date.today()
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, balance_current_cents)"
            " VALUES ('acct-card', 'Test Bank', 'Card', 'credit_card', '4242', 50000)"
        )
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat-stream', 'Streaming'), ('cat-food', 'Groceries')")
        for days_ago in (120, 90, 60, 30):
            when = (today - timedelta(days=days_ago)).isoformat()
            for description, cents, category in (("Netflix", -1599, "cat-stream"), ("Grocer", -12000, "cat-food")):
                conn.execute(
                    "INSERT INTO transactions (id, account_id, date, description, amount_cents, category_id, source)"
                    " VALUES (?, 'acct-card', ?, ?, ?, ?, 'manual')",
                    (uuid.uuid4().hex, when, description, cents, category),
                )
        conn.execute(
            "INSERT INTO subscriptions (id, vendor_name, amount_cents, frequency, is_active, is_auto_detected)"
            " VALUES ('sub-old', 'Old Gym', 4000, 'monthly', 1, 1)"
        )
        conn.commit()
    return path


def _read_only_tools_without_required_args() -> list[str]:
    import finance_cli.mcp_server as mcp_server

    names = []
    for name, meta in sorted(tool_registry.iter_registry()):
        function = getattr(mcp_server, name, None)
        if not meta.read_only or function is None:
            continue
        required = [
            param for param in inspect.signature(function).parameters.values()
            if param.default is inspect.Parameter.empty
            and param.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        ]
        if not required:
            names.append(name)
    return names


def test_read_only_mcp_tools_write_nothing(seeded_ledger: Path) -> None:
    import finance_cli.mcp_server as mcp_server

    tools = _read_only_tools_without_required_args()
    assert "subs_recurring" in tools and "subs_list" in tools
    writers = {}
    for name in tools:
        before = _snapshot(seeded_ledger)
        try:
            getattr(mcp_server, name)()
        except Exception:  # noqa: BLE001 - a failing read is still a read; only its writes matter here
            pass
        changed = _changed(before, _snapshot(seeded_ledger))
        if changed:
            writers[name] = changed
    assert not writers, f"read-only tools changed ledger tables: {writers}"


# Past-tense keys that describe state a read found, not a write this call made; each with its reason.
_NOT_A_WRITE = {
    # tax_policy.handle_gates_show / tax_hostility: the stored gate overrides that are in effect.
    "overrides_applied": "overrides in effect, read from tax_policy_overrides",
}


def _write_claims(result: object, path: str = "") -> list[str]:
    """Where a preview claims a write: a non-zero past-tense write count or ``saved: true``, at any depth.

    The past-tense words are the ones ``ledger_guard.write_counts`` (the owner of result naming) renames.
    """
    claims: list[str] = []
    if isinstance(result, dict):
        for key, value in result.items():
            where = f"{path}.{key}" if path else str(key)
            if key == "saved" and value is True:
                claims.append(where)
            elif (
                isinstance(value, (int, float)) and not isinstance(value, bool) and value
                and key not in _NOT_A_WRITE
                and set(str(key).split("_")) & set(_WRITE_VERBS)
            ):
                claims.append(f"{where}={value}")
            claims.extend(_write_claims(value, where))
    elif isinstance(result, list):
        for index, item in enumerate(result):
            claims.extend(_write_claims(item, f"{path}[{index}]"))
    return claims


_CLI_WRITE_COUNT = re.compile(r"(?<![a-z_])(?:\w+_)?(" + "|".join(_WRITE_VERBS) + r")(?:_\w+)?=[1-9]")


@pytest.mark.parametrize(
    "argv",
    [
        ["subs", "detect"],
        ["subs", "recurring"],
        ["monthly", "run"],
        ["dedup", "cross-format"],
        ["cat", "auto-categorize"],
        ["cat", "normalize"],
    ],
    ids=["subs-detect-preview", "subs-recurring", "monthly-run-preview", "dedup-cross-format-preview",
         "cat-auto-categorize-preview", "cat-normalize-preview"],
)
def test_cli_previews_write_nothing(seeded_ledger: Path, capsys, argv) -> None:
    before = _snapshot(seeded_ledger)
    code = main(argv)
    payload = json.loads(capsys.readouterr().out)
    assert code == 0, payload
    assert _changed(before, _snapshot(seeded_ledger)) == []
    assert _write_claims(payload["data"]) == [] and _write_claims(payload["summary"]) == []
    code = main([*argv, "--format", "cli"])
    text = capsys.readouterr().out
    assert code == 0, text
    assert not _CLI_WRITE_COUNT.search(text), text


def test_mcp_write_tools_in_preview_write_nothing(seeded_ledger: Path) -> None:
    import finance_cli.mcp_server as mcp_server

    with connect(seeded_ledger) as conn:
        txn_id = conn.execute("SELECT id FROM transactions ORDER BY id LIMIT 1").fetchone()[0]
    before = _snapshot(seeded_ledger)
    previews = {
        "subs_detect": mcp_server.subs_detect(dry_run=True),
        "monthly_run": mcp_server.monthly_run(dry_run=True),
        "cat_normalize": mcp_server.cat_normalize(dry_run=True),
        "cat_auto_categorize": mcp_server.cat_auto_categorize(dry_run=True),
        "dedup_cross_format": mcp_server.dedup_cross_format(dry_run=True),
        "txn_review": mcp_server.txn_review(txn_id=txn_id, dry_run=True),
        "txn_edit": mcp_server.txn_edit(id=txn_id, notes="preview", dry_run=True),
        "txn_deactivate": mcp_server.txn_deactivate(id=txn_id, dry_run=True),
        "subs_update": mcp_server.subs_update(id="sub-old", amount=12.0, dry_run=True),
        "account_set_type": mcp_server.account_set_type(id="acct-card", account_type="checking", dry_run=True),
        "bank_account_deactivate": mcp_server.bank_account_deactivate(id="acct-card", dry_run=True),
        "balance_update": mcp_server.balance_update(account="acct-card", current=100.0, dry_run=True),
        "flag_card_for_paydown": mcp_server.flag_card_for_paydown(account_id="acct-card", dry_run=True),
        "db_backup_prune": mcp_server.db_backup_prune(dry_run=True),
    }
    assert previews["subs_detect"]["data"]["would_change"] > 0  # the seed has rows to flag and a stale subscription
    assert previews["subs_detect"]["data"]["would_insert"] == 1  # Netflix, with no subscription row yet
    assert _changed(before, _snapshot(seeded_ledger)) == []
    claims = {name: _write_claims(result) for name, result in previews.items()}
    assert {name: found for name, found in claims.items() if found} == {}


def test_bundle_checks_write_only_their_security_record(seeded_ledger: Path, monkeypatch) -> None:
    from moto import mock_aws

    import finance_cli.mcp_server as mcp_server
    from finance_cli import secrets_backend

    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("FINANCE_SECRETS_NAMESPACE", "finance-cli-test")
    monkeypatch.setenv("FINANCE_CLI_USER_ID", "default")
    secrets_backend._client = None
    try:
        with mock_aws():
            backup = mcp_server.db_backup()["data"]["bundle_path"]
            preferences = mcp_server.db_export_preferences()["data"]["bundle_path"]
            with connect(seeded_ledger) as conn:
                first_new_event = conn.execute("SELECT COALESCE(MAX(id), 0) FROM sensitive_audit_events").fetchone()[0]
            before = _snapshot(seeded_ledger)
            verified = mcp_server.db_backup_verify(backup)
            previewed = mcp_server.db_import_preferences(bundle_path=preferences, dry_run=True)
    finally:
        secrets_backend._client = None
    assert verified["data"]["valid"] is True and previewed["data"]["dry_run"] is True
    assert set(_changed(before, _snapshot(seeded_ledger))) == BUNDLE_CHECK_RECORDS
    with connect(seeded_ledger) as conn:
        events = [row[0] for row in conn.execute(
            "SELECT event_type FROM sensitive_audit_events WHERE id > ? ORDER BY id", (first_new_event,)
        )]
    assert events == ["db.backup.verified", "data_import.preferences"]
