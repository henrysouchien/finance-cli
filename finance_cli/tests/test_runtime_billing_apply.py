from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
import sqlite3

from finance_cli.runtime_billing_apply import project_billing_caps, project_billing_rows, read_sqlite_billing

CREDIT_SQL = "\n".join(
    (Path(__file__).resolve().parents[1] / "migrations" / "059_cost_management_phase2.sql")
    .read_text(encoding="utf-8")
    .splitlines()[:22]
)


def _row(source: str, delta: int, key: str, **extra: Any) -> dict[str, Any]:
    return {
        "source": source,
        "provider": None,
        "amount_usd6": abs(delta),
        "credit_delta_usd6": delta,
        "idempotency_key": key,
        "stripe_payment_intent_id": extra.pop("stripe_payment_intent_id", None),
        "stripe_event_id": None,
        "notes": extra.pop("notes", None),
        "created_at": extra.pop("created_at", "2026-10-23 12:00:00"),
        **extra,
    }


@pytest.fixture()
def conn(tmp_path):
    connection = sqlite3.connect(tmp_path / "ledger.sqlite3", check_same_thread=False)
    connection.executescript(CREDIT_SQL)
    connection.commit()
    yield connection
    connection.close()


def _balance(conn: sqlite3.Connection) -> int:
    return int(conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()[0])


def test_applies_each_row_once_with_markers_and_unique_columns(conn) -> None:
    rows = [
        _row("promo", 3_000_000, "k-promo", notes="launch credit"),
        _row("topup", 10_000_000, "k-topup", stripe_payment_intent_id="pi_1"),
        _row("refund", -2_000_000, "k-refund"),
        _row("adjustment", -500_000, "k-adjustment", created_at=datetime(2026, 10, 23, 13, 0, tzinfo=timezone.utc)),
    ]
    result = project_billing_rows(conn, rows)

    assert [item["idempotency_key"] for item in result["applied"]] == ["k-promo", "k-topup", "k-refund", "k-adjustment"]
    assert result["already_applied"] == [] and result["clamped_usd6"] == 0
    assert conn.in_transaction is False
    assert _balance(conn) == 10_500_000
    stored = conn.execute(
        "SELECT source, amount_usd6, stripe_payment_intent_id, refund_idempotency_key, cost_ledger_idempotency_key, "
        "created_at, notes FROM credit_ledger ORDER BY id"
    ).fetchall()
    assert stored[0] == ("promo", 3_000_000, None, None, None, "2026-10-23 12:00:00", "launch credit [pg-ledger:k-promo]")
    assert stored[1][2] == "pi_1" and stored[2][3] == "k-refund"
    assert stored[3][:5] == ("adjustment", -500_000, None, None, None)
    assert stored[3][5] == "2026-10-23 13:00:00"


def test_duplicates_are_reported_not_reapplied(conn) -> None:
    rows = [_row("promo", 1_000_000, "k-1"), _row("topup", 2_000_000, "k-2", stripe_payment_intent_id="pi_2")]
    assert len(project_billing_rows(conn, rows)["applied"]) == 2

    again = project_billing_rows(conn, [*rows, _row("promo", 500_000, "k-3")])
    assert again["already_applied"] == ["k-1", "k-2"]
    assert [item["idempotency_key"] for item in again["applied"]] == ["k-3"]
    assert _balance(conn) == 3_500_000

    # A topup replayed under a different PG key is still caught by the unique payment-intent column.
    third = project_billing_rows(conn, [_row("topup", 2_000_000, "k-other", stripe_payment_intent_id="pi_2")])
    assert third["applied"] == [] and third["already_applied"] == ["k-other"]
    assert _balance(conn) == 3_500_000


def test_pg_egress_consume_does_not_repeat_a_local_debit_under_a_different_key(conn) -> None:
    project_billing_rows(conn, [_row("topup", 10_000_000, "k-topup", stripe_payment_intent_id="pi_local")])
    # Runtime settlement and PG egress bill the same call in independent ledgers with different keys.
    conn.execute(
        "INSERT INTO credit_ledger (source, amount_usd6, cost_ledger_idempotency_key) VALUES ('consume', ?, ?)",
        (-1_000_000, "web_chat_request_t1"),
    )
    conn.execute("UPDATE credit_balance SET balance_usd6 = balance_usd6 - 1000000 WHERE id = 1")
    conn.commit()
    rows = [_row("consume", -1_000_000, "egress:session:request"), _row("backfill", 9_000_000, "backfill:snapshot")]

    for _ in range(2):
        result = project_billing_rows(conn, rows)
        assert result == {"applied": [], "already_applied": [], "clamped_usd6": 0, "balance_usd6": 9_000_000}
        assert _balance(conn) == 9_000_000
        assert conn.execute("SELECT COUNT(*) FROM credit_ledger").fetchone()[0] == 2
    assert conn.execute(
        "SELECT cost_ledger_idempotency_key FROM credit_ledger WHERE source = 'consume'"
    ).fetchall() == [("web_chat_request_t1",)]


@pytest.mark.parametrize("source", ["backfill", "consume"])
def test_ignored_sources_are_not_reported_as_duplicates_even_with_an_existing_marker(conn, source) -> None:
    project_billing_rows(conn, [_row("promo", 1_000_000, "shared-key")])

    result = project_billing_rows(conn, [_row(source, -1_000_000, "shared-key")])

    assert result == {"applied": [], "already_applied": [], "clamped_usd6": 0, "balance_usd6": 1_000_000}
    assert conn.execute("SELECT COUNT(*) FROM credit_ledger").fetchone()[0] == 1


def test_zero_delta_invoice_paid_does_not_write_a_credit_movement(conn) -> None:
    result = project_billing_rows(conn, [_row("invoice_paid", 0, "invoice:paid")])

    assert result == {"applied": [], "already_applied": [], "clamped_usd6": 0, "balance_usd6": 0}
    assert conn.execute("SELECT COUNT(*) FROM credit_ledger").fetchone()[0] == 0


@pytest.mark.parametrize("delta", [500_000, -500_000])
def test_nonzero_invoice_paid_is_stored_as_an_idempotent_adjustment(conn, delta) -> None:
    project_billing_rows(conn, [_row("promo", 1_000_000, "initial-credit")])
    row = _row("invoice_paid", delta, "invoice:credit", notes="invoice credit movement", id=42)

    result = project_billing_rows(conn, [row])

    assert result["applied"] == [
        {"pg_ledger_id": 42, "source": "invoice_paid", "credit_delta_usd6": delta, "idempotency_key": "invoice:credit"}
    ]
    assert result["already_applied"] == [] and result["clamped_usd6"] == 0
    assert _balance(conn) == 1_000_000 + delta
    assert conn.execute(
        "SELECT source, amount_usd6, notes FROM credit_ledger ORDER BY id DESC LIMIT 1"
    ).fetchone() == ("adjustment", delta, "invoice credit movement [pg-ledger:invoice:credit]")
    again = project_billing_rows(conn, [row])
    assert again["applied"] == [] and again["already_applied"] == ["invoice:credit"]
    assert _balance(conn) == 1_000_000 + delta
    assert conn.execute("SELECT COUNT(*) FROM credit_ledger").fetchone()[0] == 2


def test_balance_floors_at_zero_and_reports_the_clamp(conn) -> None:
    result = project_billing_rows(conn, [_row("promo", 1_000_000, "k-up"), _row("refund", -4_000_000, "k-down")])
    assert result["clamped_usd6"] == 3_000_000
    assert _balance(conn) == 0
    assert conn.execute("SELECT COUNT(*) FROM credit_ledger").fetchone()[0] == 2


def test_unsupported_source_rolls_back_the_whole_batch(conn) -> None:
    with pytest.raises(ValueError, match="unknown_source"):
        project_billing_rows(conn, [_row("promo", 1_000_000, "k-ok"), _row("unknown_source", 5, "k-bad")])
    assert conn.in_transaction is False
    assert _balance(conn) == 0
    assert conn.execute("SELECT COUNT(*) FROM credit_ledger").fetchone()[0] == 0


# -- the route ---------------------------------------------------------------------------------


def _client(conn: sqlite3.Connection, *, host: str) -> TestClient:
    from server.dependencies import get_settings
    from server.routers import runtime_internal_router as router_module

    app = FastAPI()
    app.include_router(router_module.router)

    def ledger():
        yield conn

    app.dependency_overrides[router_module._local_ledger_conn] = ledger
    app.dependency_overrides[get_settings] = lambda: SimpleNamespace(
        data_root=conn_data_root(conn), local_user_id="9001"
    )
    return TestClient(app, client=(host, 50000))


def conn_data_root(conn: sqlite3.Connection) -> Path:
    return Path(conn.execute("PRAGMA database_list").fetchone()[2]).parent


def test_route_applies_once_and_reports_duplicates_on_repost(conn, monkeypatch) -> None:
    monkeypatch.delenv("CASHNERD_RUNTIME_FLUSH_URL", raising=False)
    client = _client(conn, host="127.0.0.1")
    body = {"rows": [_row("promo", 3_000_000, "r-promo"), _row("topup", 1_000_000, "r-topup", stripe_payment_intent_id="pi_r")]}

    first = client.post("/api/internal/billing-apply", json=body)
    assert first.status_code == 200, first.text
    assert [item["idempotency_key"] for item in first.json()["applied"]] == ["r-promo", "r-topup"]
    assert _balance(conn) == 4_000_000

    second = client.post("/api/internal/billing-apply", json=body)
    assert second.status_code == 200
    assert second.json()["applied"] == [] and second.json()["already_applied"] == ["r-promo", "r-topup"]
    assert _balance(conn) == 4_000_000

    bad = client.post("/api/internal/billing-apply", json={"rows": [{"source": "promo"}]})
    assert bad.status_code == 422


COST_LIMITS_SQL = """
CREATE TABLE cost_limits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider TEXT NOT NULL CHECK (provider IN ('claude', 'openai', 'plaid', 'all')),
    period TEXT NOT NULL CHECK (period IN ('daily', 'monthly')),
    limit_usd6 INTEGER,
    system_limit_usd6 INTEGER,
    action TEXT NOT NULL DEFAULT 'warn' CHECK (action IN ('warn', 'block')),
    is_active INTEGER NOT NULL DEFAULT 1,
    UNIQUE(provider, period)
)
"""


def test_project_billing_caps_skips_unknown_providers_and_upserts_over_an_existing_row(conn) -> None:
    conn.execute(COST_LIMITS_SQL)
    conn.execute(
        "INSERT INTO cost_limits (provider, period, limit_usd6, system_limit_usd6, action, is_active) "
        "VALUES ('claude', 'monthly', 9, 9, 'block', 0)"
    )

    result = project_billing_caps(
        conn,
        [
            {"provider": "claude", "system_cap_usd6": 5_000_000, "user_cap_usd6": None, "cap_action": "warn"},
            {"provider": "schwab", "system_cap_usd6": 1, "user_cap_usd6": 1, "cap_action": "block"},
            {"provider": "openai", "system_cap_usd6": None, "user_cap_usd6": 2_000_000, "cap_action": "block"},
        ],
    )

    assert result == {"reprojected": True, "caps": ["claude", "openai"], "skipped_providers": ["schwab"]}
    assert conn.execute(
        "SELECT provider, limit_usd6, system_limit_usd6, action, is_active FROM cost_limits ORDER BY provider"
    ).fetchall() == [("claude", None, 5_000_000, "warn", 1), ("openai", 2_000_000, None, "block", 1)]


def test_every_existing_sqlite_monthly_cap_survives_the_cutover_backfill_and_r4_round_trip(conn, tmp_path) -> None:
    """A user's monthly caps (incl. `plaid` and the `all` aggregate) go SQLite -> PG at backfill and back at R4."""
    conn.execute(COST_LIMITS_SQL)
    source_caps = [("claude", 1_000_000, 2_000_000), ("openai", None, 3_000_000), ("plaid", 400_000, None), ("all", 9_000_000, 9_500_000)]
    conn.executemany(
        "INSERT INTO cost_limits (provider, period, limit_usd6, system_limit_usd6, action, is_active) "
        "VALUES (?, 'monthly', ?, ?, 'block', 1)",
        source_caps,
    )
    conn.row_factory = sqlite3.Row
    _balance_usd6, caps = read_sqlite_billing(conn)
    # `import_backfill` upserts these into PG `user_billing_caps`, whose `cap_action` defaults to 'block'.
    pg_caps = [{"provider": provider, **cap, "cap_action": "block"} for provider, cap in caps.items()]

    restored = sqlite3.connect(tmp_path / "restored.sqlite3")
    restored.execute(COST_LIMITS_SQL)
    result = project_billing_caps(restored, pg_caps)

    assert result["skipped_providers"] == []
    assert sorted(
        restored.execute("SELECT provider, limit_usd6, system_limit_usd6 FROM cost_limits WHERE is_active = 1").fetchall()
    ) == sorted(source_caps)
