from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
from types import SimpleNamespace

from hank_model_transport.multi_user.billing import SessionUsageSummary
import pytest

import finance_cli.cost_tracking as cost_tracking
from finance_cli.cost_tracking import (
    _record_cost_strict,
    _period_bucket,
    check_cost_limit,
    estimate_ai_cost_usd6,
    prune_cost_ledger,
    record_and_settle_cost,
    record_cost,
    record_session_usage_summary,
    resolve_effective_role_budget_usd,
    cost_report_by_role,
    cost_report_by_provider,
    record_api_call,
    session_idempotency_key,
    known_cost_providers,
    normalize_cost_provider,
)
from finance_cli.commands import agent_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError


def _init_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def test_record_cost_writes_to_cost_ledger(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(
        db_path,
        "claude",
        "chat",
        123_456,
        input_tokens=11,
        output_tokens=7,
        cache_creation_tokens=3,
        cache_read_tokens=2,
        model="claude-sonnet-4-5-20250929",
        request_id="req_1",
        idempotency_key="cost_1",
    )

    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT provider, operation, cost_usd6, input_tokens, output_tokens,
                   cache_creation_tokens, cache_read_tokens, model, request_id,
                   is_estimated, idempotency_key
            FROM cost_ledger
            """
        ).fetchone()

    assert row is not None
    assert row["provider"] == "claude"
    assert row["operation"] == "chat"
    assert row["cost_usd6"] == 123_456
    assert row["input_tokens"] == 11
    assert row["output_tokens"] == 7
    assert row["cache_creation_tokens"] == 3
    assert row["cache_read_tokens"] == 2
    assert row["model"] == "claude-sonnet-4-5-20250929"
    assert row["request_id"] == "req_1"
    assert row["is_estimated"] == 0
    assert row["idempotency_key"] == "cost_1"


def test_record_cost_idempotency_key_prevents_duplicates(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(db_path, "openai", "categorize", 500, idempotency_key="dup_key")
    record_cost(db_path, "openai", "categorize", 900, idempotency_key="dup_key")

    with connect(db_path) as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS count, MIN(cost_usd6) AS cost_usd6 FROM cost_ledger"
        ).fetchone()

    assert row is not None
    assert row["count"] == 1
    assert row["cost_usd6"] == 500


def test_record_cost_never_raises_on_db_errors(tmp_path: Path, monkeypatch) -> None:
    broken_db_path = tmp_path / "missing" / "finance.db"
    warnings: list[tuple[str, tuple[object, ...]]] = []
    monkeypatch.setattr(
        cost_tracking.log,
        "warning",
        lambda message, *args: warnings.append((str(message), args)),
    )

    assert record_cost(broken_db_path, "claude", "chat", 100) is None
    assert warnings
    assert warnings[0][0] == "Failed to record cost: %s"


def test_record_cost_strict_raises_on_db_errors() -> None:
    with sqlite3.connect(":memory:") as conn:
        with pytest.raises(sqlite3.OperationalError):
            _record_cost_strict(
                conn,
                "claude",
                "chat",
                100,
                idempotency_key="strict_missing_table",
            )


def test_haiku_45_pricing_matches_anthropic_table() -> None:
    assert estimate_ai_cost_usd6(
        "claude",
        model="claude-haiku-4-5-20251001",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 7_350_000


def test_new_model_pricing_rows_prefix_order() -> None:
    # gpt-6.1-sol must keep its own row (2M/10M) and not fall through to
    # gpt-6-luna's cheaper row (100k/500k/125k/10k).
    openai_prefixes = [prefix for prefix, _pricing in cost_tracking._OPENAI_MODEL_PRICING]
    assert openai_prefixes.index("gpt-6.1-sol") < openai_prefixes.index("gpt-6-luna")
    assert cost_tracking._pricing_for_model("openai", "gpt-6.1-sol") == cost_tracking.TokenPricing(
        2_000_000, 10_000_000
    )
    assert cost_tracking._pricing_for_model("openai", "gpt-6-luna") == cost_tracking.TokenPricing(
        100_000, 500_000, 125_000, 10_000
    )
    # Suffixed model ids resolve via the same prefix rows.
    assert cost_tracking._pricing_for_model(
        "openai", "gpt-6.1-sol-2026-01"
    ) == cost_tracking.TokenPricing(2_000_000, 10_000_000)
    assert cost_tracking._pricing_for_model(
        "openai", "gpt-6-luna-2026-01"
    ) == cost_tracking.TokenPricing(100_000, 500_000, 125_000, 10_000)
    assert estimate_ai_cost_usd6(
        "openai",
        model="gpt-6.1-sol-2026-01",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 12_000_000
    assert estimate_ai_cost_usd6(
        "openai",
        model="gpt-6-luna-2026-01",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 735_000

    # claude-haiku-5-5 is a distinct, cheaper row than claude-haiku-4-5.
    assert cost_tracking._pricing_for_model("claude", "claude-haiku-5-5") == cost_tracking.TokenPricing(
        100_000, 500_000, 125_000, 10_000
    )
    assert cost_tracking._pricing_for_model("claude", "claude-haiku-4-5") == cost_tracking.TokenPricing(
        1_000_000, 5_000_000, 1_250_000, 100_000
    )
    assert cost_tracking._pricing_for_model(
        "claude", "claude-haiku-5-5-20251015"
    ) == cost_tracking.TokenPricing(100_000, 500_000, 125_000, 10_000)
    assert cost_tracking._pricing_for_model("claude", "claude-opus-5-5") == cost_tracking.TokenPricing(
        4_000_000, 20_000_000, 5_000_000, 200_000
    )
    assert cost_tracking._pricing_for_model("claude", "claude-sonnet-5-5") == cost_tracking.TokenPricing(
        2_000_000, 10_000_000, 2_500_000, 100_000
    )
    assert estimate_ai_cost_usd6(
        "claude",
        model="claude-haiku-5-5",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 735_000
    assert estimate_ai_cost_usd6(
        "claude",
        model="claude-haiku-4-5",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 7_350_000
    assert estimate_ai_cost_usd6(
        "claude",
        model="claude-opus-5-5",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 29_200_000
    assert estimate_ai_cost_usd6(
        "claude",
        model="claude-sonnet-5-5",
        input_tokens=1_000_000,
        output_tokens=1_000_000,
        cache_creation_tokens=1_000_000,
        cache_read_tokens=1_000_000,
    ) == 14_600_000


def test_check_cost_limit_returns_true_when_under_limit(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    monkeypatch.setattr(cost_tracking, "_fire_cost_alert", lambda *_args, **_kwargs: None)

    allowed, reason = check_cost_limit(db_path, "claude")

    assert allowed is True
    assert reason is None


def test_check_cost_limit_returns_false_when_block_limit_exceeded(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    monkeypatch.setattr(cost_tracking, "_fire_cost_alert", lambda *_args, **_kwargs: None)

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 1000000,
                   action = 'block'
             WHERE provider = 'claude'
               AND period = 'daily'
            """
        )
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, created_at)
            VALUES ('claude', 'chat', 1500000, datetime('now'))
            """
        )
        conn.commit()

    allowed, reason = check_cost_limit(db_path, "claude")

    assert allowed is False
    assert reason is not None
    assert "claude daily limit reached" in reason


def test_check_cost_limit_evaluates_all_limits(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    fired: list[tuple[str, str, int, int, str]] = []

    monkeypatch.setattr(
        cost_tracking,
        "_fire_cost_alert",
        lambda db_path, provider, period, spent_usd6, limit_usd6, source="api": fired.append(
            (provider, period, spent_usd6, limit_usd6, source)
        ),
    )

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 1000000,
                   action = 'block'
             WHERE provider = 'claude'
               AND period = 'daily'
            """
        )
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 1000000,
                   action = 'warn'
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 1000000,
                   action = 'block'
             WHERE provider = 'all'
               AND period = 'monthly'
            """
        )
        conn.execute(
            """
            INSERT INTO cost_limits (provider, period, limit_usd6, action)
            VALUES ('all', 'daily', 1000000, 'warn')
            """
        )
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, created_at)
            VALUES ('claude', 'chat', 1500000, datetime('now'))
            """
        )
        conn.commit()

    allowed, reason = check_cost_limit(db_path, "claude", source="telegram")

    assert allowed is False
    assert reason == "claude daily limit reached ($1.50 / $1.00)"
    assert fired == [
        ("claude", "daily", 1500000, 1000000, "telegram"),
        ("claude", "monthly", 1500000, 1000000, "telegram"),
        ("all", "daily", 1500000, 1000000, "telegram"),
        ("all", "monthly", 1500000, 1000000, "telegram"),
    ]


def test_check_cost_limit_uses_nullable_user_and_system_limits(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    monkeypatch.setattr(cost_tracking, "_fire_cost_alert", lambda *_args, **_kwargs: None)

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = NULL,
                   system_limit_usd6 = 5000000,
                   action = 'block'
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()
    allowed, reason = check_cost_limit(db_path, "claude", projected_cost_usd6=5_000_000)
    assert allowed is False
    assert reason == "claude monthly limit reached ($5.00 / $5.00)"

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 3000000,
                   system_limit_usd6 = NULL,
                   action = 'block'
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()
    allowed, reason = check_cost_limit(db_path, "claude", projected_cost_usd6=3_000_000)
    assert allowed is False
    assert reason == "claude monthly limit reached ($3.00 / $3.00)"

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = NULL,
                   system_limit_usd6 = NULL,
                   action = 'block'
             WHERE provider = 'claude'
               AND period = 'monthly'
            """
        )
        conn.commit()
    allowed, reason = check_cost_limit(db_path, "claude", projected_cost_usd6=100_000_000)
    assert allowed is True
    assert reason is None


def test_check_cost_limit_fires_alert_on_warn_limit(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    sent: list[tuple[str, str]] = []

    monkeypatch.setattr(cost_tracking, "get_db_path", lambda: db_path)
    monkeypatch.setattr(cost_tracking, "_HAS_ALERTS", True)
    monkeypatch.setattr(
        cost_tracking,
        "alerts",
        SimpleNamespace(send=lambda body, channel="telegram", **kw: sent.append((body, channel))),
    )

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 1000000,
                   action = 'warn'
             WHERE provider = 'claude'
               AND period = 'daily'
            """
        )
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, created_at)
            VALUES ('claude', 'chat', 1000000, datetime('now'))
            """
        )
        conn.commit()

    allowed, reason = check_cost_limit(db_path, "claude", source="telegram")

    assert allowed is True
    assert reason is None
    assert len(sent) == 1
    assert sent[0][1] == "telegram"

    with connect(db_path) as conn:
        alert_row = conn.execute(
            "SELECT provider, period, threshold FROM cost_alert_log"
        ).fetchone()
        analytics_row = conn.execute(
            "SELECT event, source, properties FROM analytics_events WHERE event = 'cost.limit_warning'"
        ).fetchone()

    assert alert_row is not None
    assert alert_row["provider"] == "claude"
    assert alert_row["period"] == "daily"
    assert alert_row["threshold"] == "100pct"
    assert analytics_row is not None
    assert analytics_row["event"] == "cost.limit_warning"
    assert analytics_row["source"] == "telegram"


def test_period_bucket_returns_correct_format(monkeypatch) -> None:
    class _FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 3, 13, 14, 30, 0, tzinfo=tz or timezone.utc)

    monkeypatch.setattr(cost_tracking, "datetime", _FixedDateTime)

    assert _period_bucket("daily") == "2026-03-13"
    assert _period_bucket("monthly") == "2026-03"


def test_cost_alert_idempotency_same_period_bucket_only_sends_once(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    sent: list[str] = []

    monkeypatch.setattr(cost_tracking, "get_db_path", lambda: db_path)
    monkeypatch.setattr(cost_tracking, "_HAS_ALERTS", True)
    monkeypatch.setattr(
        cost_tracking,
        "alerts",
        SimpleNamespace(send=lambda body, channel="telegram", **kw: sent.append(body)),
    )

    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = 1000000,
                   action = 'warn'
             WHERE provider = 'claude'
               AND period = 'daily'
            """
        )
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, created_at)
            VALUES ('claude', 'chat', 1000000, datetime('now'))
            """
        )
        conn.commit()

    assert check_cost_limit(db_path, "claude")[0] is True
    assert check_cost_limit(db_path, "claude")[0] is True

    with connect(db_path) as conn:
        row = conn.execute("SELECT COUNT(*) AS count FROM cost_alert_log").fetchone()

    assert sent and len(sent) == 1
    assert row is not None
    assert row["count"] == 1


def test_prune_cost_ledger_deletes_old_records(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, created_at)
            VALUES ('claude', 'chat', 100, datetime('now', '-400 days'))
            """
        )
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, created_at)
            VALUES ('openai', 'categorize', 200, datetime('now'))
            """
        )
        prune_cost_ledger(conn, retention_days=365)
        rows = conn.execute(
            "SELECT provider FROM cost_ledger ORDER BY provider"
        ).fetchall()

    assert [row["provider"] for row in rows] == ["openai"]


def _set_monthly_cap_and_balance(
    db_path: Path,
    *,
    system_limit_usd6: int | None,
    credit_balance_usd6: int = 0,
) -> None:
    with connect(db_path) as conn:
        conn.execute(
            """
            UPDATE cost_limits
               SET limit_usd6 = NULL,
                   system_limit_usd6 = ?,
                   action = 'warn'
             WHERE provider = 'claude'
               AND period = 'monthly'
            """,
            (system_limit_usd6,),
        )
        conn.execute(
            """
            UPDATE credit_balance
               SET balance_usd6 = ?,
                   updated_at = datetime('now')
             WHERE id = 1
            """,
            (credit_balance_usd6,),
        )
        conn.commit()


def test_record_and_settle_cost_attribution_invariant(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _set_monthly_cap_and_balance(db_path, system_limit_usd6=1_000, credit_balance_usd6=500)

    result = record_and_settle_cost(db_path, "claude", "chat", 2_000, "settle_1")

    assert result.status == "settled"
    assert result.allowance_debited + result.credits_debited + result.overflow_unattributed == 2_000
    assert result.allowance_debited == 1_000
    assert result.credits_debited == 500
    assert result.overflow_unattributed == 500

    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT allowance_debit_usd6, credits_debit_usd6, overflow_unattributed_usd6
            FROM cost_ledger
            WHERE id = ?
            """,
            (result.ledger_id,),
        ).fetchone()
    assert row["allowance_debit_usd6"] + row["credits_debit_usd6"] + row["overflow_unattributed_usd6"] == 2_000


def test_record_and_settle_cost_replay_no_op(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    first = record_and_settle_cost(db_path, "claude", "chat", 123, "settle_replay")
    second = record_and_settle_cost(db_path, "claude", "chat", 456, "settle_replay")

    assert first.status == "settled"
    assert second.status == "replay_no_op"
    assert second.ledger_id is None
    with connect(db_path) as conn:
        row = conn.execute("SELECT COUNT(*) AS count, SUM(cost_usd6) AS cost FROM cost_ledger").fetchone()
    assert row["count"] == 1
    assert row["cost"] == 123


def test_record_and_settle_cost_byok_short_circuit(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _set_monthly_cap_and_balance(db_path, system_limit_usd6=0, credit_balance_usd6=1_000)

    result = record_and_settle_cost(
        db_path,
        "claude",
        "chat",
        800,
        "settle_byok",
        is_byok=True,
    )

    assert result == cost_tracking.SettlementResult("settled", result.ledger_id, 0, 0, 0)
    with connect(db_path) as conn:
        ledger = conn.execute(
            """
            SELECT is_byok, allowance_debit_usd6, credits_debit_usd6, overflow_unattributed_usd6
            FROM cost_ledger
            WHERE id = ?
            """,
            (result.ledger_id,),
        ).fetchone()
        credits = conn.execute("SELECT COUNT(*) AS count FROM credit_ledger").fetchone()
        balance = conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()

    assert ledger["is_byok"] == 1
    assert ledger["allowance_debit_usd6"] == 0
    assert ledger["credits_debit_usd6"] == 0
    assert ledger["overflow_unattributed_usd6"] == 0
    assert credits["count"] == 0
    assert balance["balance_usd6"] == 1_000


def test_record_and_settle_cost_concurrent_writers_do_not_overdraw_credits(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _set_monthly_cap_and_balance(db_path, system_limit_usd6=0, credit_balance_usd6=1_000)
    results: list[cost_tracking.SettlementResult] = []
    errors: list[Exception] = []
    lock = threading.Lock()

    def _worker(index: int) -> None:
        try:
            result = record_and_settle_cost(
                db_path,
                "claude",
                "chat",
                800,
                f"settle_thread_{index}",
            )
            with lock:
                results.append(result)
        except Exception as exc:  # pragma: no cover - failure path reported by assertion
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(index,)) for index in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert len(results) == 2
    with connect(db_path) as conn:
        balance = conn.execute("SELECT balance_usd6 FROM credit_balance WHERE id = 1").fetchone()
        credits = conn.execute(
            "SELECT COALESCE(SUM(credits_debit_usd6), 0) AS total FROM cost_ledger"
        ).fetchone()

    assert balance["balance_usd6"] == 0
    assert credits["total"] == 1_000
    assert all(result.credits_debited >= 0 for result in results)


def test_default_limits_are_seeded_by_migration(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT provider, period, limit_usd6, action
            FROM cost_limits
            ORDER BY provider, period
            """
        ).fetchall()

    assert [(row["provider"], row["period"], row["limit_usd6"], row["action"]) for row in rows] == [
        ("all", "monthly", 100_000_000, "warn"),
        ("claude", "daily", 5_000_000, "warn"),
        ("claude", "monthly", 50_000_000, "warn"),
        ("openai", "monthly", 20_000_000, "warn"),
        ("plaid", "daily", 1_000_000, "warn"),
        ("plaid", "monthly", 10_000_000, "warn"),
    ]


def test_cost_management_phase2_trigger_recreation_matches_change_feed_shape(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT name, sql
            FROM sqlite_master
            WHERE type = 'trigger'
              AND name LIKE '_sync_log_cost_limits_%'
            ORDER BY name
            """
        ).fetchall()

    trigger_sql = {row["name"]: row["sql"] for row in rows}
    assert set(trigger_sql) == {
        "_sync_log_cost_limits_delete",
        "_sync_log_cost_limits_insert",
        "_sync_log_cost_limits_update",
    }
    for sql in trigger_sql.values():
        assert "WHEN current_session_id() != '__STREAM__'" in sql
        assert "INSERT INTO _sync_changelog (table_name, op, pk_json, old_json, new_json, origin_session_id)" in sql
        assert "json(json_object" in sql
        assert "system_limit_usd6" in sql
    assert "'INSERT'" in trigger_sql["_sync_log_cost_limits_insert"]
    assert "NULL" in trigger_sql["_sync_log_cost_limits_insert"]
    assert "'DELETE'" in trigger_sql["_sync_log_cost_limits_delete"]
    assert "NULL" in trigger_sql["_sync_log_cost_limits_delete"]


# ---------------------------------------------------------------------------
# H5: migration 112 attribution columns, per-child summaries, role budgets, reports
# ---------------------------------------------------------------------------

_ATTRIBUTION_SELECT = (
    "SELECT provider, operation, cost_usd6, cost_known, role, job_id, route, credential_ref_hash, "
    "unit_kind, unit_id, model, request_id, idempotency_key, input_tokens, output_tokens, "
    "cache_read_tokens, cache_creation_tokens, allowance_debit_usd6 FROM cost_ledger ORDER BY id"
)


def _summary(**overrides) -> SessionUsageSummary:
    from model_authority.binding import CapabilityBind

    fields: dict[str, object] = dict(
        user_id="user-1",
        session_id="child-session-1",
        request_id="req-child-1",
        input_tokens=100,
        output_tokens=40,
        cache_read_tokens=10,
        cache_creation_tokens=5,
        cost=0.25,
        turns=2,
        channel=None,
        started_at=1.0,
        ended_at=2.0,
        model="claude-haiku-5-5",
        provider="anthropic",
        usage_event_count=2,
        unit_kind="job",
        unit_id="unit-1",
        cost_known=True,
    )
    fields.update(overrides)
    if "capability_bind" not in fields:
        provider_val = str(fields.get("provider") or "anthropic")
        model_val = str(fields.get("model") or "claude-haiku-5-5")
        fields["capability_bind"] = CapabilityBind(
            schema_version="1.0",
            capability_id="session.driver",
            model_key=f"{provider_val}.{model_val}",
            provider=provider_val,
            upstream_model=model_val,
            adapter="anthropic.messages",
            protocol_profile="messages.adaptive",
            route="anthropic.public",
            effort="high",
            credential_principal="service",
            credential_ref="gateway-default",
            run_mode="interactive",
            registry_revision="2026-10-14.1",
            policy_revision="2026-10-14.1",
            selection_source="capability_default",
        ).to_json()
    return SessionUsageSummary(**fields)  # type: ignore[arg-type]


def _ledger_rows(db_path: Path) -> list[sqlite3.Row]:
    with connect(db_path) as conn:
        return conn.execute(_ATTRIBUTION_SELECT).fetchall()


def test_record_cost_persists_attribution_and_hashes_credential_ref(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(
        db_path,
        "claude",
        "agent_advisor",
        500,
        idempotency_key="attr-1",
        role="advisor",
        job_id="job-1",
        route="anthropic/claude-haiku-5-5",
        credential_ref="cred-secret-ref",
        unit_kind="job",
        unit_id="unit-1",
    )

    (row,) = _ledger_rows(db_path)
    assert row["role"] == "advisor"
    assert row["job_id"] == "job-1"
    assert row["route"] == "anthropic/claude-haiku-5-5"
    assert row["credential_ref_hash"] == hashlib.sha256(b"cred-secret-ref").hexdigest()[:16]
    assert row["unit_kind"] == "job"
    assert row["unit_id"] == "unit-1"
    assert row["cost_known"] == 1
    assert "cred-secret-ref" not in {str(value) for value in tuple(row)}


def test_record_cost_without_attribution_leaves_columns_null_and_priced(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(db_path, "openai", "categorize", 77, idempotency_key="plain-1")

    (row,) = _ledger_rows(db_path)
    assert (row["role"], row["job_id"], row["route"], row["credential_ref_hash"]) == (None, None, None, None)
    assert (row["unit_kind"], row["unit_id"]) == (None, None)
    assert row["cost_known"] == 1
    assert row["cost_usd6"] == 77


def test_unpriced_row_keeps_zero_cost_with_cost_known_zero(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(db_path, "claude", "agent_driver", 0, idempotency_key="unpriced-1", role="driver", cost_known=False)

    (row,) = _ledger_rows(db_path)
    assert row["cost_usd6"] == 0
    assert row["cost_known"] == 0


def test_record_cost_strict_rejects_priced_unknown_cost(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="cost_known=False"):
            _record_cost_strict(conn, "claude", "chat", 5, idempotency_key="bad-1", cost_known=False)


def test_record_and_settle_cost_persists_attribution(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _set_monthly_cap_and_balance(db_path, system_limit_usd6=1_000, credit_balance_usd6=500)

    result = record_and_settle_cost(
        db_path,
        "claude",
        "agent_reviewer",
        1_200,
        "settle-attr-1",
        role="reviewer",
        job_id="job-7",
        route="anthropic/claude-opus-5-5",
        credential_ref="cred-7",
        unit_kind="job",
        unit_id="unit-7",
    )

    assert result.status == "settled"
    assert result.allowance_debited + result.credits_debited + result.overflow_unattributed == 1_200
    (row,) = _ledger_rows(db_path)
    assert (row["role"], row["job_id"], row["route"], row["unit_kind"], row["unit_id"]) == (
        "reviewer",
        "job-7",
        "anthropic/claude-opus-5-5",
        "job",
        "unit-7",
    )
    assert row["credential_ref_hash"] == hashlib.sha256(b"cred-7").hexdigest()[:16]
    assert row["cost_known"] == 1


def test_record_and_settle_cost_opens_connection_through_db_connect(tmp_path: Path, monkeypatch) -> None:
    db_path = _init_db(tmp_path)
    calls: list[str] = []
    real_connect = connect

    class _ConnectionDouble:
        """Delegating stand-in for a storage-client connection."""

        def __init__(self, inner) -> None:
            self._inner = inner

        def __getattr__(self, name):
            return getattr(self._inner, name)

    def _double_connect(*args, **kwargs):
        calls.append(str(kwargs.get("db_path") or (args[0] if args else "")))
        return _ConnectionDouble(real_connect(db_path=db_path, check_same_thread=True))

    def _forbid_sqlite_connect(*args, **kwargs):
        raise AssertionError("direct sqlite3.connect bypass")

    monkeypatch.setattr(cost_tracking, "connect", _double_connect)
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

    result = record_and_settle_cost(
        db_path,
        "claude",
        "agent_advisor",
        300,
        "settle-double-1",
        role="advisor",
        job_id="job-double",
    )

    assert result.status == "settled"
    assert len(calls) == 1
    monkeypatch.undo()
    (row,) = _ledger_rows(db_path)
    assert (row["role"], row["job_id"], row["cost_usd6"]) == ("advisor", "job-double", 300)


def test_record_session_usage_summary_writes_own_attributed_row(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    result = record_session_usage_summary(
        db_path,
        _summary(),
        role="advisor",
        job_id="job-1",
        route="anthropic/claude-haiku-5-5",
        credential_ref="cred-1",
    )

    assert result.status == "settled"
    (row,) = _ledger_rows(db_path)
    assert row["provider"] == "claude"
    assert row["operation"] == "agent_advisor"
    assert row["cost_usd6"] == 250_000
    assert row["cost_known"] == 1
    assert row["role"] == "advisor"
    assert row["job_id"] == "job-1"
    assert row["route"] == "anthropic/claude-haiku-5-5"
    assert row["credential_ref_hash"] == hashlib.sha256(b"cred-1").hexdigest()[:16]
    assert row["unit_kind"] == "job"
    assert row["unit_id"] == "unit-1"
    assert row["model"] == "claude-haiku-5-5"
    assert row["request_id"] == "req-child-1"
    assert row["idempotency_key"] == session_idempotency_key("job-1", "child-session-1", "req-child-1")
    assert (row["input_tokens"], row["output_tokens"]) == (100, 40)
    assert (row["cache_read_tokens"], row["cache_creation_tokens"]) == (10, 5)
    assert row["allowance_debit_usd6"] == 250_000


def test_record_session_usage_summary_unpriced_is_cost_known_zero_not_free(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    result = record_session_usage_summary(
        db_path,
        _summary(cost=0.37, cost_known=False),
        role="driver",
        job_id="job-2",
        route="anthropic/claude-haiku-5-5",
    )

    assert result.status == "settled"
    assert result.allowance_debited == 0
    (row,) = _ledger_rows(db_path)
    assert row["cost_usd6"] == 0
    assert row["cost_known"] == 0
    assert row["unit_kind"] == "job"
    with connect(db_path) as conn:
        report = cost_report_by_role(conn, job_id="job-2")
    assert report["unpriced_rows"] == 1
    assert report["known_cost_rows"] == 0


def test_record_session_usage_summary_dedupes_on_job_session_request(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    kwargs = dict(role="advisor", route="anthropic/claude-haiku-5-5")

    first = record_session_usage_summary(db_path, _summary(), job_id="job-1", **kwargs)
    replay = record_session_usage_summary(db_path, _summary(cost=9.99), job_id="job-1", **kwargs)
    other_job = record_session_usage_summary(db_path, _summary(), job_id="job-2", **kwargs)
    other_request = record_session_usage_summary(db_path, _summary(request_id="req-child-2"), job_id="job-1", **kwargs)
    other_session = record_session_usage_summary(db_path, _summary(session_id="child-session-2"), job_id="job-1", **kwargs)

    assert first.status == "settled"
    assert replay.status == "replay_no_op"
    assert replay.ledger_id is None
    assert {other_job.status, other_request.status, other_session.status} == {"settled"}
    rows = _ledger_rows(db_path)
    assert len(rows) == 4
    assert sum(row["cost_usd6"] for row in rows) == 4 * 250_000


def test_record_session_usage_summary_accepts_open_connection(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        first = record_session_usage_summary(conn, _summary(), role="advisor", job_id="job-1")
        replay = record_session_usage_summary(conn, _summary(), role="advisor", job_id="job-1")
        assert not conn.in_transaction
        count = conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0]

    assert first.status == "settled"
    assert replay.status == "replay_no_op"
    assert count == 1


def test_record_session_usage_summary_admits_unmapped_provider_as_unknown_unpriced(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    result = record_session_usage_summary(db_path, _summary(provider="google"), role="advisor", job_id="job-1")

    assert result.status == "settled"
    (row,) = _ledger_rows(db_path)
    assert row["provider"] == "unknown:google"
    assert row["cost_known"] == 0
    assert row["cost_usd6"] == 250_000


def test_record_session_usage_summary_rejects_empty_provider(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with pytest.raises(ValueError):
        record_session_usage_summary(
            db_path,
            SimpleNamespace(session_id="child-session-1", request_id="req-child-1", provider=""),
            role="advisor",
            job_id="job-1",
            route="",
        )

    assert _ledger_rows(db_path) == []


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("claude", ("claude", True)),
        ("openai", ("openai", True)),
        ("plaid", ("plaid", True)),
        ("anthropic", ("claude", True)),
        ("  Anthropic  ", ("claude", True)),
        ("OPENAI", ("openai", True)),
        ("google", ("unknown:google", False)),
        ("Google", ("unknown:google", False)),
        ("unknown:ollama", ("unknown:ollama", False)),
        ("UNKNOWN:  Ollama ", ("unknown:ollama", False)),
        ("unknown:", ("", False)),
        ("unknown:   ", ("", False)),
        ("", ("", False)),
        ("   ", ("", False)),
        (None, ("", False)),
    ],
)
def test_normalize_cost_provider(raw: object, expected: tuple[str, bool]) -> None:
    assert normalize_cost_provider(raw) == expected


def test_known_cost_providers_derives_canonical_set_from_catalog_routes_and_api_calls() -> None:
    providers = known_cost_providers()

    assert isinstance(providers, frozenset)
    assert {"claude", "openai", "plaid", "stripe", "schwab"} <= providers
    assert "anthropic" not in providers
    assert all(provider == provider.strip().lower() and provider for provider in providers)
    assert not any(provider.startswith("unknown:") for provider in providers)


def test_record_api_call_writes_zero_cost_known_rows_for_stripe_and_schwab(tmp_path: Path) -> None:
    from finance_cli import perf

    db_path = _init_db(tmp_path)

    token = perf.set_request_id("req-ambient")
    try:
        record_api_call(db_path, "stripe", "balance_retrieve")
    finally:
        perf._request_id_var.reset(token)
    record_api_call(db_path, "schwab", "get_account", request_id="req-explicit")

    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT provider, operation, cost_usd6, cost_known, is_estimated, request_id
            FROM cost_ledger
            ORDER BY id
            """
        ).fetchall()

    assert [tuple(row) for row in rows] == [
        ("stripe", "balance_retrieve", 0, 1, 0, "req-ambient"),
        ("schwab", "get_account", 0, 1, 0, "req-explicit"),
    ]


def test_record_api_call_writes_on_open_caller_transaction_without_second_connection(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('probe', '1')")
        assert conn.in_transaction

        record_api_call(conn, "stripe", "account_retrieve")

        inside = conn.execute("SELECT provider, operation, cost_usd6, cost_known FROM cost_ledger").fetchall()
        conn.commit()

    with connect(db_path) as conn:
        committed = conn.execute("SELECT provider, operation, cost_usd6, cost_known FROM cost_ledger").fetchall()

    assert [tuple(row) for row in inside] == [("stripe", "account_retrieve", 0, 1)]
    assert [tuple(row) for row in committed] == [("stripe", "account_retrieve", 0, 1)]


def test_record_api_call_records_via_idle_sqlite_connection(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        assert not conn.in_transaction
        record_api_call(conn, "schwab", "get_account_numbers")

    with connect(db_path) as conn:
        rows = conn.execute("SELECT provider, operation, cost_usd6, cost_known FROM cost_ledger").fetchall()
    assert [tuple(row) for row in rows] == [("schwab", "get_account_numbers", 0, 1)]


def test_record_api_call_never_raises_on_unusable_targets(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    closed = sqlite3.connect(str(db_path))
    closed.close()

    record_api_call(closed, "stripe", "balance_retrieve")
    record_api_call(None, "stripe", "balance_retrieve")
    record_api_call(tmp_path / "missing_dir" / "finance.db", "schwab", "get_account")

    with connect(db_path) as conn:
        count = conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0]
    assert count == 0


def test_record_api_call_unknown_provider_is_stored_unpriced_and_never_raises(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_api_call(db_path, "foo", "probe")

    with connect(db_path) as conn:
        row = conn.execute("SELECT provider, operation, cost_usd6, cost_known FROM cost_ledger").fetchone()
    assert tuple(row) == ("unknown:foo", "probe", 0, 0)


def test_record_cost_unknown_provider_is_stored_unpriced(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(db_path, "google", "probe", 5)

    with connect(db_path) as conn:
        row = conn.execute("SELECT provider, cost_known, cost_usd6 FROM cost_ledger").fetchone()
    assert tuple(row) == ("unknown:google", 0, 5)


def test_record_cost_alias_provider_is_canonicalized_and_priced(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    record_cost(db_path, "anthropic", "probe", 5)

    with connect(db_path) as conn:
        row = conn.execute("SELECT provider, cost_known, cost_usd6 FROM cost_ledger").fetchone()
    assert tuple(row) == ("claude", 1, 5)


def test_record_cost_strict_allows_priced_unknown_provider_but_forces_cost_known_zero(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _record_cost_strict(conn, "google", "chat", 5, idempotency_key="unk-1", cost_known=True)
        _record_cost_strict(conn, "google", "chat", 7, idempotency_key="unk-2", cost_known=False)
        conn.commit()
        rows = conn.execute(
            "SELECT provider, cost_known, cost_usd6 FROM cost_ledger ORDER BY idempotency_key"
        ).fetchall()

    assert [tuple(row) for row in rows] == [("unknown:google", 0, 5), ("unknown:google", 0, 7)]


def _put_setting(db_path: Path, key: str, value: str) -> None:
    with connect(db_path) as conn:
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))
        conn.commit()


def test_role_budget_defaults_come_from_gateway_routes_yaml() -> None:
    assert resolve_effective_role_budget_usd("author") == 5.0
    assert resolve_effective_role_budget_usd("reviewer") == 2.0
    assert resolve_effective_role_budget_usd("advisor") == 2.0
    assert resolve_effective_role_budget_usd("driver") == 1.5


def test_role_budget_is_min_of_role_cap_and_skill_cap() -> None:
    assert resolve_effective_role_budget_usd("author", skill_max_budget_usd=3.0) == 3.0
    assert resolve_effective_role_budget_usd("advisor", skill_max_budget_usd=10.0) == 2.0
    assert resolve_effective_role_budget_usd("unknown-role", skill_max_budget_usd=0.5) == 0.5
    assert resolve_effective_role_budget_usd("unknown-role") is None


def test_role_budget_db_override_replaces_default_and_still_min_with_skill(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _put_setting(db_path, "agent.role.advisor.max_budget_usd", "0.75")

    with connect(db_path) as conn:
        assert resolve_effective_role_budget_usd("advisor", conn=conn) == 0.75
        assert resolve_effective_role_budget_usd("advisor", conn=conn, skill_max_budget_usd=0.5) == 0.5
        assert resolve_effective_role_budget_usd("advisor", conn=conn, skill_max_budget_usd=4.0) == 0.75
        assert resolve_effective_role_budget_usd("driver", conn=conn) == 1.5


def test_role_budget_json_roles_setting_and_per_key_precedence(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _put_setting(db_path, "agent.roles", json.dumps({"driver": {"max_budget_usd": 4}, "advisor": {"max_budget_usd": 3}}))

    with connect(db_path) as conn:
        assert resolve_effective_role_budget_usd("driver", conn=conn) == 4.0
        assert resolve_effective_role_budget_usd("advisor", conn=conn) == 3.0

    _put_setting(db_path, "agent.role.advisor.max_budget_usd", "1.25")
    with connect(db_path) as conn:
        assert resolve_effective_role_budget_usd("advisor", conn=conn) == 1.25
        assert resolve_effective_role_budget_usd("driver", conn=conn) == 4.0


@pytest.mark.parametrize("bad_value", ["not-a-number", "-1", "nan"])
def test_role_budget_invalid_db_override_fails_closed(tmp_path: Path, bad_value: str) -> None:
    db_path = _init_db(tmp_path)
    _put_setting(db_path, "agent.role.advisor.max_budget_usd", bad_value)

    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="max_budget_usd"):
            resolve_effective_role_budget_usd("advisor", conn=conn)


def _seed_report_rows(db_path: Path) -> None:
    record_cost(db_path, "claude", "agent_advisor", 300, idempotency_key="r1", role="advisor", job_id="j1")
    record_cost(db_path, "claude", "agent_advisor", 0, idempotency_key="r2", role="advisor", job_id="j1", cost_known=False)
    record_cost(db_path, "claude", "agent_driver", 200, idempotency_key="r3", role="driver", job_id="j2")
    record_cost(db_path, "openai", "categorize", 100, idempotency_key="r4")


def test_cost_report_by_role_totals_sum_to_ledger_total_and_separate_unpriced(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_report_rows(db_path)

    with connect(db_path) as conn:
        report = cost_report_by_role(conn)
        ledger_total = conn.execute("SELECT SUM(cost_usd6) FROM cost_ledger").fetchone()[0]

    assert report["by"] == "role"
    assert report["job_id"] is None
    assert report["total_cost_usd6"] == ledger_total == 600
    assert sum(entry["cost_usd6"] for entry in report["roles"].values()) == 600
    assert set(report["roles"]) == {"advisor", "driver", "unattributed"}
    assert report["roles"]["advisor"]["cost_usd6"] == 300
    assert report["roles"]["advisor"]["rows"] == 2
    assert report["roles"]["advisor"]["unpriced_rows"] == 1
    assert report["roles"]["advisor"]["known_cost_rows"] == 1
    assert report["roles"]["driver"]["unpriced_rows"] == 0
    assert report["rows"] == 4
    assert report["known_cost_rows"] == 3
    assert report["unpriced_rows"] == 1


def test_cost_report_by_role_filters_by_job(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_report_rows(db_path)

    with connect(db_path) as conn:
        report = cost_report_by_role(conn, job_id="j1")

    assert report["job_id"] == "j1"
    assert set(report["roles"]) == {"advisor"}
    assert report["total_cost_usd6"] == 300
    assert report["unpriced_rows"] == 1


def test_cost_report_by_role_counts_unknown_provider_rows_as_unpriced(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_report_rows(db_path)
    record_cost(db_path, "google", "agent_driver", 5, idempotency_key="r5", role="driver", job_id="j3")

    with connect(db_path) as conn:
        report = cost_report_by_role(conn)
        job_report = cost_report_by_role(conn, job_id="j3")
        ledger_total = conn.execute("SELECT SUM(cost_usd6) FROM cost_ledger").fetchone()[0]
        google = conn.execute(
            "SELECT provider, cost_known, cost_usd6 FROM cost_ledger WHERE idempotency_key = 'r5'"
        ).fetchone()

    assert tuple(google) == ("unknown:google", 0, 5)
    assert report["total_cost_usd6"] == ledger_total == 605
    assert report["rows"] == 5
    assert report["known_cost_rows"] == 3
    assert report["unpriced_rows"] == 2
    assert report["roles"]["driver"]["cost_usd6"] == 205
    assert report["roles"]["driver"]["unpriced_rows"] == 1
    assert job_report["total_cost_usd6"] == 5
    assert job_report["rows"] == 1
    assert job_report["unpriced_rows"] == 1
    assert job_report["known_cost_rows"] == 0


def _seed_provider_report_rows(db_path: Path) -> None:
    record_api_call(db_path, "stripe", "balance_retrieve")
    record_api_call(db_path, "stripe", "balance_retrieve")
    record_api_call(db_path, "stripe", "payouts_list")
    record_api_call(db_path, "schwab", "get_account")
    record_api_call(db_path, "plaid", "transactions_sync", is_estimated=True)
    record_api_call(db_path, "plaid", "accounts_balance_get", cost_usd6=100_000, is_estimated=True)
    record_cost(
        db_path,
        "claude",
        "agent_advisor",
        300,
        idempotency_key="p1",
        input_tokens=10,
        output_tokens=5,
        role="advisor",
        job_id="j1",
    )
    record_cost(db_path, "claude", "agent_advisor", 0, idempotency_key="p2", role="advisor", job_id="j1", cost_known=False)


def test_cost_report_by_provider_default_omits_zero_cost_priced_rows(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_provider_report_rows(db_path)

    with connect(db_path) as conn:
        report = cost_report_by_provider(conn)

    assert report["by"] == "provider"
    assert report["calls"] is False
    assert report["job_id"] is None
    assert set(report["providers"]) == {"plaid", "claude"}
    assert report["total_cost_usd6"] == 100_300
    assert report["total_cost_usd"] == pytest.approx(0.1003)
    assert report["rows"] == 3
    assert report["known_cost_rows"] == 2
    assert report["unpriced_rows"] == 1

    plaid = report["providers"]["plaid"]
    assert plaid["rows"] == 1 and plaid["cost_usd6"] == 100_000
    assert plaid["known_cost_rows"] == 1 and plaid["unpriced_rows"] == 0
    assert set(plaid["operations"]) == {"accounts_balance_get"}
    assert plaid["operations"]["accounts_balance_get"]["cost_usd6"] == 100_000

    claude = report["providers"]["claude"]
    assert claude["rows"] == 2 and claude["cost_usd6"] == 300
    assert claude["known_cost_rows"] == 1 and claude["unpriced_rows"] == 1
    assert claude["input_tokens"] == 10 and claude["output_tokens"] == 5
    assert claude["operations"]["agent_advisor"]["rows"] == 2
    assert claude["operations"]["agent_advisor"]["unpriced_rows"] == 1


def test_cost_report_by_provider_calls_includes_zero_cost_api_call_rows(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_provider_report_rows(db_path)

    with connect(db_path) as conn:
        report = cost_report_by_provider(conn, calls=True)
        ledger_total = conn.execute("SELECT SUM(cost_usd6) FROM cost_ledger").fetchone()[0]

    assert report["by"] == "provider"
    assert report["calls"] is True
    assert set(report["providers"]) == {"stripe", "schwab", "plaid", "claude"}
    assert report["total_cost_usd6"] == ledger_total == 100_300
    assert report["rows"] == 8
    assert report["total_calls"] == 8
    assert report["known_cost_rows"] == 7
    assert report["unpriced_rows"] == 1

    stripe = report["providers"]["stripe"]
    assert stripe["rows"] == 3 and stripe["calls"] == 3 and stripe["cost_usd6"] == 0
    assert stripe["operations"]["balance_retrieve"]["calls"] == 2
    assert stripe["operations"]["balance_retrieve"]["cost_usd6"] == 0
    assert stripe["operations"]["payouts_list"]["calls"] == 1

    schwab = report["providers"]["schwab"]
    assert schwab["calls"] == 1 and schwab["cost_usd6"] == 0
    assert schwab["operations"]["get_account"]["calls"] == 1

    plaid = report["providers"]["plaid"]
    assert plaid["calls"] == 2 and plaid["cost_usd6"] == 100_000
    assert plaid["operations"]["transactions_sync"]["calls"] == 1
    assert plaid["operations"]["transactions_sync"]["cost_usd6"] == 0
    assert plaid["operations"]["accounts_balance_get"]["calls"] == 1
    assert plaid["operations"]["accounts_balance_get"]["cost_usd6"] == 100_000


def test_cost_report_by_provider_filters_by_job(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_provider_report_rows(db_path)
    record_cost(db_path, "stripe", "account_retrieve", 0, job_id="j9")

    with connect(db_path) as conn:
        default_view = cost_report_by_provider(conn, job_id="j9")
        calls_view = cost_report_by_provider(conn, job_id="j9", calls=True)
        advisor_view = cost_report_by_provider(conn, job_id="j1")

    assert default_view["job_id"] == "j9"
    assert default_view["providers"] == {}
    assert default_view["rows"] == 0
    assert calls_view["job_id"] == "j9"
    assert set(calls_view["providers"]) == {"stripe"}
    assert calls_view["rows"] == 1
    assert set(calls_view["providers"]["stripe"]["operations"]) == {"account_retrieve"}
    assert set(advisor_view["providers"]) == {"claude"}
    assert advisor_view["total_cost_usd6"] == 300


def _role_args(**overrides) -> SimpleNamespace:
    values = dict(role="advisor", max_usd=None, provider=None, model=None, commit=False, reason=None, expect_plan=None)
    values.update(overrides)
    return SimpleNamespace(**values)


def test_agent_role_show_projects_defaults_and_db_overrides(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _put_setting(db_path, "agent.role.advisor.max_budget_usd", "0.5")

    with connect(db_path) as conn:
        everything = agent_cmd.handle_role_show(SimpleNamespace(role=None), conn)["data"]
        one = agent_cmd.handle_role_show(SimpleNamespace(role="advisor"), conn)["data"]
        with pytest.raises(ValidationError):
            agent_cmd.handle_role_show(SimpleNamespace(role="nobody"), conn)

    assert set(everything["roles"]) == {"author", "reviewer", "advisor", "driver"}
    assert everything["egress"]["allowed_providers"] == ["anthropic"]
    assert everything["roles"]["driver"]["effective"]["max_budget_usd"] == 1.5
    assert one["roles"]["advisor"]["default"]["max_budget_usd"] == 2.0
    assert one["roles"]["advisor"]["override"] == {"max_budget_usd": "0.5"}
    assert one["roles"]["advisor"]["effective"]["max_budget_usd"] == 0.5
    assert one["roles"]["advisor"]["effective"]["provider"] == "anthropic"


def test_agent_role_set_previews_by_default_without_writing(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        data = agent_cmd.handle_role_set(_role_args(max_usd=3.0), conn)["data"]
        settings_rows = conn.execute("SELECT COUNT(*) FROM settings WHERE key LIKE 'agent.role.%'").fetchone()[0]
        batches = conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0]

    assert data["dry_run"] is True
    assert data["would_change"] == 1
    assert str(data["plan_hash"]).startswith("sha256:")
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert "--commit" in data["next"] and "--reason" in data["next"]
    assert settings_rows == 0
    assert batches == 0


@pytest.mark.parametrize("commit", [False, True])
def test_agent_role_set_rejects_provider_outside_egress_allowed_providers(tmp_path: Path, commit: bool) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        with pytest.raises(PermissionError, match="egress.allowed_providers"):
            agent_cmd.handle_role_set(
                _role_args(provider="openai", model="gpt-5", commit=commit, reason="try openai"), conn
            )
        settings_rows = conn.execute("SELECT COUNT(*) FROM settings WHERE key LIKE 'agent.role.%'").fetchone()[0]
        batches = conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0]

    assert settings_rows == 0
    assert batches == 0


def test_agent_role_set_validates_inputs(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        with pytest.raises(ValidationError):
            agent_cmd.handle_role_set(_role_args(role="nobody", max_usd=1.0), conn)
        with pytest.raises(ValidationError):
            agent_cmd.handle_role_set(_role_args(), conn)
        with pytest.raises(ValidationError):
            agent_cmd.handle_role_set(_role_args(max_usd=0.0), conn)
        with pytest.raises(ValidationError):
            agent_cmd.handle_role_set(_role_args(max_usd=float("nan")), conn)
        with pytest.raises(ValidationError, match="--reason"):
            agent_cmd.handle_role_set(_role_args(max_usd=2.5, commit=True), conn)
        with pytest.raises(ValueError, match="Nothing was saved"):
            agent_cmd.handle_role_set(
                _role_args(max_usd=2.5, commit=True, reason="why", expect_plan="sha256:stale"), conn
            )


def test_agent_role_set_commit_writes_settings_and_ledger_batch_audit(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        preview = agent_cmd.handle_role_set(_role_args(max_usd=3.0, model="claude-haiku-5-5"), conn)["data"]
        committed = agent_cmd.handle_role_set(
            _role_args(
                max_usd=3.0,
                model="claude-haiku-5-5",
                commit=True,
                reason="advisor spend was half of all logged spend",
                expect_plan=preview["plan_hash"],
            ),
            conn,
        )["data"]
        settings = {
            row[0]: row[1]
            for row in conn.execute("SELECT key, value FROM settings WHERE key LIKE 'agent.role.advisor.%'").fetchall()
        }
        batch = conn.execute(
            "SELECT id, op, reason, rows_changed, plan_hash FROM ledger_batches WHERE id = ?",
            (committed["batch_id"],),
        ).fetchone()
        batch_rows = conn.execute(
            "SELECT table_name, row_pk FROM ledger_batch_rows WHERE batch_id = ? ORDER BY seq",
            (committed["batch_id"],),
        ).fetchall()
        effective = resolve_effective_role_budget_usd("advisor", conn=conn)
        repeat = agent_cmd.handle_role_set(
            _role_args(max_usd=3.0, model="claude-haiku-5-5", commit=True, reason="repeat"), conn
        )["data"]
        batch_count = conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0]

    assert committed["dry_run"] is False
    assert committed["would_change"] == 2
    assert committed["plan_hash"] == preview["plan_hash"]
    assert committed["batch_id"]
    assert committed["backup_path"]
    assert settings == {
        "agent.role.advisor.max_budget_usd": "3.0",
        "agent.role.advisor.model": "claude-haiku-5-5",
    }
    assert tuple(batch)[1:4] == ("agent.role.set", "advisor spend was half of all logged spend", 2)
    assert {(row[0], row[1]) for row in batch_rows} == {
        ("settings", "agent.role.advisor.max_budget_usd"),
        ("settings", "agent.role.advisor.model"),
    }
    assert effective == 3.0
    assert repeat["dry_run"] is False
    assert repeat["would_change"] == 0
    assert repeat["batch_id"] is None
    assert batch_count == 1


def test_agent_cost_report_handler_reports_by_role_and_job(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_report_rows(db_path)

    with connect(db_path) as conn:
        everything = agent_cmd.handle_cost_report(SimpleNamespace(by="role", job=None), conn)
        one_job = agent_cmd.handle_cost_report(SimpleNamespace(by="role", job="j2"), conn)
        with pytest.raises(ValidationError):
            agent_cmd.handle_cost_report(SimpleNamespace(by="model", job=None), conn)

    assert everything["data"]["total_cost_usd6"] == 600
    assert everything["summary"]["unpriced_rows"] == 1
    assert "advisor" in everything["cli_report"]
    assert one_job["data"]["total_cost_usd6"] == 200
    assert set(one_job["data"]["roles"]) == {"driver"}


def test_agent_cost_report_handler_reports_by_provider_with_and_without_calls(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)
    _seed_provider_report_rows(db_path)

    with connect(db_path) as conn:
        default_view = agent_cmd.handle_cost_report(SimpleNamespace(by="provider", job=None), conn)
        explicit_default = agent_cmd.handle_cost_report(SimpleNamespace(by="provider", job=None, calls=False), conn)
        calls_view = agent_cmd.handle_cost_report(SimpleNamespace(by="provider", job=None, calls=True), conn)
        job_view = agent_cmd.handle_cost_report(SimpleNamespace(by="provider", job="j1", calls=True), conn)

    assert default_view["data"]["by"] == "provider"
    assert default_view["data"]["calls"] is False
    assert set(default_view["data"]["providers"]) == {"plaid", "claude"}
    assert default_view["data"] == explicit_default["data"]
    assert "stripe" not in default_view["cli_report"]

    assert calls_view["data"]["calls"] is True
    assert set(calls_view["data"]["providers"]) == {"stripe", "schwab", "plaid", "claude"}
    assert calls_view["data"]["total_calls"] == 8
    assert "stripe" in calls_view["cli_report"] and "schwab" in calls_view["cli_report"]
    assert calls_view["summary"]["by"] == "provider"
    assert calls_view["summary"]["total_cost_usd6"] == 100_300

    assert job_view["data"]["job_id"] == "j1"
    assert set(job_view["data"]["providers"]) == {"claude"}


def test_agent_role_and_cost_report_subcommands_are_registered() -> None:
    parser = argparse.ArgumentParser()
    format_parent = argparse.ArgumentParser(add_help=False)
    format_parent.add_argument("--format", default="json")
    agent_cmd.register(parser.add_subparsers(dest="command", required=True), format_parent)

    show = parser.parse_args(["agent", "role", "show", "--role", "advisor"])
    set_preview = parser.parse_args(["agent", "role", "set", "--role", "advisor", "--max-usd", "3"])
    set_commit = parser.parse_args(
        ["agent", "role", "set", "--role", "advisor", "--provider", "anthropic", "--commit", "--reason", "why"]
    )
    report = parser.parse_args(["agent", "cost-report", "--by", "role", "--job", "J"])
    provider_report = parser.parse_args(["agent", "cost-report", "--by", "provider", "--calls"])
    provider_report_nested = parser.parse_args(["agent", "cost", "report", "--by", "provider", "--calls"])
    provider_report_default = parser.parse_args(["agent", "cost", "report", "--by", "provider"])

    assert show.func is agent_cmd.handle_role_show and show.command_name == "agent.role.show"
    assert set_preview.func is agent_cmd.handle_role_set and set_preview.command_name == "agent.role.set"
    assert set_preview.commit is False and set_preview.max_usd == 3.0
    assert set_commit.commit is True and set_commit.reason == "why" and set_commit.provider == "anthropic"
    assert report.func is agent_cmd.handle_cost_report and report.command_name == "agent.cost-report"
    assert (report.by, report.job) == ("role", "J")
    assert report.calls is False
    assert provider_report.func is agent_cmd.handle_cost_report
    assert provider_report.command_name == "agent.cost-report"
    assert (provider_report.by, provider_report.calls, provider_report.job) == ("provider", True, None)
    assert provider_report_nested.func is agent_cmd.handle_cost_report
    assert provider_report_nested.command_name == "agent.cost.report"
    assert (provider_report_nested.by, provider_report_nested.calls, provider_report_nested.job) == ("provider", True, None)
    assert provider_report_default.calls is False
