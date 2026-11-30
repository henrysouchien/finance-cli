from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.ai_egress import AIEgressBlockedError
from finance_cli.ai_categorizer import (
    _available_categories,
    _build_prompt,
    _get_or_create_category_id,
    categorize_batch,
    categorize_uncategorized,
)
from finance_cli.user_context import UserContext, reset_user_context, set_user_context
from finance_cli.db import connect, initialize_database
from finance_cli.ledger_guard import LedgerRowChange
from finance_cli.user_rules import UserRules


def _seed_category(conn, name: str) -> str:
    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)",
        (category_id, name),
    )
    conn.commit()
    return category_id


def _seed_transaction(conn, txn_id: str, description: str) -> None:
    conn.execute(
        """
        INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
        VALUES (?, '2025-01-05', ?, -1200, 'manual', 1)
        """,
        (txn_id, description),
    )
    conn.commit()


def _set_claude_monthly_cap(conn, *, limit_usd6: int, system_limit_usd6: int | None = None) -> None:
    conn.execute(
        """
        UPDATE cost_limits
           SET limit_usd6 = ?,
               system_limit_usd6 = ?
         WHERE provider = 'claude'
           AND period = 'monthly'
        """,
        (limit_usd6, system_limit_usd6),
    )
    conn.commit()


def _claude_rules(model: str = "claude-sonnet-4-6") -> UserRules:
    return UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources={},
        ai_categorizer={
            "provider": "claude",
            "model": model,
            "batch_size": 10,
            "available_categories": ["Dining"],
        },
        raw={},
    )


@pytest.fixture
def prompt_context_conn(tmp_path: Path):
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_type)
            VALUES ('account_1', 'Test Bank', 'credit_card')
            """
        )
        conn.executemany(
            """
            INSERT INTO rulings (id, label, status, match_scope, match_spec, source)
            VALUES (?, ?, ?, 'vendor', '{"pattern": "Lunch"}', 'user')
            """,
            [
                ("active_b", "Work meals are business", "active"),
                ("active_a", "Lunch with clients", "active"),
                ("proposed", "Unconfirmed meal treatment", "proposed"),
                ("retired", "Obsolete meal treatment", "retired"),
            ],
        )
        conn.commit()
        yield conn


@pytest.mark.parametrize("amount_cents", [-1200, 0, 1200])
def test_build_prompt_includes_transaction_amount_and_account_type(amount_cents: int) -> None:
    _, user_prompt, _ = _build_prompt(
        [{
            "id": "txn_1",
            "description": "Lunch",
            "amount_cents": amount_cents,
            "account_type": "checking",
        }],
        ["Dining"],
    )

    transactions = json.loads(user_prompt.split("Transactions:\n", 1)[1])
    assert transactions == [{
        "id": "txn_1",
        "description": "Lunch",
        "amount_cents": amount_cents,
        "account_type": "checking",
    }]
    assert "signed integer cents" in user_prompt


def test_build_prompt_preserves_description_only_call_compatibility() -> None:
    _, user_prompt, _ = _build_prompt([{"id": "txn_1", "description": "Lunch"}], ["Dining"])

    transactions = json.loads(user_prompt.split("Transactions:\n", 1)[1])
    assert transactions[0]["id"] == "txn_1"
    assert transactions[0]["description"] == "Lunch"
    assert transactions[0]["amount_cents"] is None
    assert transactions[0]["account_type"] is None


def test_build_prompt_resolves_associated_account_type(prompt_context_conn) -> None:
    _, user_prompt, _ = _build_prompt(
        [
            {"id": "associated", "account_id": "account_1"},
            {"id": "explicit", "account_id": "account_1", "account_type": "checking"},
            {"id": "empty", "account_id": "account_1", "account_type": None},
            {"id": "unavailable", "account_id": "missing"},
            {"id": "unassociated"},
        ],
        ["Dining"],
        conn=prompt_context_conn,
    )

    transactions = json.loads(user_prompt.split("Transactions:\n", 1)[1])
    assert [txn["account_type"] for txn in transactions] == [
        "credit_card", "checking", "credit_card", None, None,
    ]


def test_build_prompt_includes_only_active_ruling_labels(prompt_context_conn) -> None:
    transactions = [{"id": "txn_1", "description": "Lunch"}]
    system_prompt, user_prompt, prompt_hash = _build_prompt(
        transactions, ["Dining"], conn=prompt_context_conn,
    )

    labels = json.loads(user_prompt.split("Active ruling labels:\n", 1)[1].split("\n", 1)[0])
    assert labels == ["Lunch with clients", "Work meals are business"]
    assert "Unconfirmed meal treatment" not in user_prompt
    assert "Obsolete meal treatment" not in user_prompt
    assert "Lunch with clients" not in system_prompt
    prompt_context_conn.execute("UPDATE rulings SET status = 'retired' WHERE id = 'active_a'")
    _, updated_prompt, updated_hash = _build_prompt(
        transactions, ["Dining"], conn=prompt_context_conn,
    )
    assert "Lunch with clients" not in updated_prompt
    assert updated_hash != prompt_hash


def test_categorize_batch_passes_connection_to_prompt(prompt_context_conn, monkeypatch) -> None:
    captured: dict[str, Any] = {}

    def _fake_request(*_args, **kwargs):
        captured.update(kwargs)
        return '[{"id":"txn_1","category":"Dining","use_type":"Business","reasoning":"Meal"}]'

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)
    batch = categorize_batch(
        [{"id": "txn_1", "description": "Lunch", "amount_cents": -1200, "account_id": "account_1"}],
        ["Dining"],
        "openai",
        "gpt-test",
        "test-key",
        conn=prompt_context_conn,
    )

    transactions = json.loads(captured["user_prompt"].split("Transactions:\n", 1)[1])
    assert transactions[0]["amount_cents"] == -1200
    assert transactions[0]["account_type"] == "credit_card"
    assert "Work meals are business" in captured["user_prompt"]
    assert captured["api_key"] == "test-key"
    assert batch.results[0].category_name == "Dining"


def test_categorize_uncategorized_passes_amount_account_and_rulings(
    prompt_context_conn, monkeypatch,
) -> None:
    captured: dict[str, Any] = {}

    def _fake_request(*_args, **kwargs):
        captured.update(kwargs)
        return '[{"id":"txn_1","category":"Dining","use_type":"Business","reasoning":"Meal"}]'

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", _claude_rules)
    monkeypatch.setattr("finance_cli.ai_categorizer._categorizer_user_id_for_billing", lambda: None)
    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)
    _seed_category(prompt_context_conn, "Dining")
    _seed_transaction(prompt_context_conn, "txn_1", "Lunch")
    prompt_context_conn.execute(
        "UPDATE transactions SET account_id = 'account_1' WHERE id = 'txn_1'"
    )
    prompt_context_conn.commit()

    report = categorize_uncategorized(prompt_context_conn, dry_run=True)

    transactions = json.loads(captured["user_prompt"].split("Transactions:\n", 1)[1])
    assert transactions == [{
        "id": "txn_1",
        "description": "Lunch",
        "amount_cents": -1200,
        "account_type": "credit_card",
    }]
    assert "Work meals are business" in captured["user_prompt"]
    assert "Unconfirmed meal treatment" not in captured["user_prompt"]
    assert report["categorized"] == 1



def test_categorize_batch_uses_transaction_id_for_duplicate_descriptions(monkeypatch) -> None:
    response = json.dumps(
        [
            {"id": "txn_b", "category": "Groceries", "use_type": "Personal", "reasoning": "Food"},
            {"id": "txn_a", "category": "Dining", "use_type": "Business", "reasoning": "Meal"},
        ]
    )
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *_args, **_kwargs: (response, {"input_tokens": 10, "output_tokens": 4}),
    )

    batch = categorize_batch(
        transactions=[
            {"id": "txn_a", "description": "UBER TRIP"},
            {"id": "txn_b", "description": "UBER TRIP"},
        ],
        categories=["Dining", "Groceries"],
        provider="openai",
        model="gpt-test",
    )

    assert [item.transaction_id for item in batch.results] == ["txn_a", "txn_b"]
    assert batch.results[0].category_name == "Dining"
    assert batch.results[1].category_name == "Groceries"
    assert batch.input_tokens == 10
    assert batch.output_tokens == 4


def test_categorize_batch_retries_malformed_json_and_handles_partial_results(monkeypatch) -> None:
    calls = {"count": 0}

    def _fake_request(*_args, **_kwargs):
        calls["count"] += 1
        if calls["count"] == 1:
            return ('[{"id":"txn_a","category":"Dining"', {"input_tokens": 11, "output_tokens": 2})
        return (
            json.dumps(
                [
                    {
                        "id": "txn_a",
                        "category": "Dining",
                        "use_type": "Personal",
                        "reasoning": "Meal",
                    }
                ]
            ),
            {"input_tokens": 13, "output_tokens": 3},
        )

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)

    batch = categorize_batch(
        transactions=[
            {"id": "txn_a", "description": "Lunch"},
            {"id": "txn_b", "description": "Lunch"},
        ],
        categories=["Dining"],
        provider="claude",
        model="claude-test",
    )

    assert calls["count"] == 2
    assert batch.results[0].transaction_id == "txn_a"
    assert batch.results[0].category_name == "Dining"
    assert batch.results[0].error is None
    assert batch.results[1].transaction_id == "txn_b"
    assert batch.results[1].category_name is None
    assert batch.results[1].error == "missing_result_for_id"
    assert batch.input_tokens == 24
    assert batch.output_tokens == 5


def test_categorize_batch_logs_info(monkeypatch) -> None:
    response = json.dumps(
        [{"id": "txn_a", "category": "Dining", "use_type": "Personal", "reasoning": "Meal"}]
    )
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *_args, **_kwargs: (response, {"input_tokens": 9, "output_tokens": 4}),
    )

    messages: list[str] = []

    class _FakeLogger:
        def info(self, message, *args):
            rendered = str(message) % args if args else str(message)
            messages.append(rendered)

        def warning(self, message, *args):
            rendered = str(message) % args if args else str(message)
            messages.append(rendered)

    monkeypatch.setattr("finance_cli.ai_categorizer.logger", _FakeLogger())
    batch = categorize_batch(
        transactions=[{"id": "txn_a", "description": "Lunch"}],
        categories=["Dining"],
        provider="openai",
        model="gpt-test",
    )

    assert batch.input_tokens == 9
    assert batch.output_tokens == 4
    assert "AI categorize batch starting batch_size=1 provider=openai model=gpt-test" in messages
    assert "AI categorize batch complete batch_size=1 categorized=1 failed=0 input_tokens=9 output_tokens=4" in messages


def test_categorize_batch_retry_accumulates_tokens(monkeypatch) -> None:
    responses = [
        ('[{"id":"txn_a","category":"Dining"', {"input_tokens": 12, "output_tokens": 2}),
        (
            json.dumps([{"id": "txn_a", "category": "Dining", "use_type": "Personal"}]),
            {"input_tokens": 7, "output_tokens": 3},
        ),
    ]

    def _fake_request(*_args, **_kwargs):
        return responses.pop(0)

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)
    batch = categorize_batch(
        transactions=[{"id": "txn_a", "description": "Lunch"}],
        categories=["Dining"],
        provider="openai",
        model="gpt-test",
    )

    assert batch.input_tokens == 19
    assert batch.output_tokens == 5
    assert batch.results[0].error is None


def test_categorize_batch_failure_reports_tokens(monkeypatch) -> None:
    responses = [
        ('{"not":"an array"}', {"input_tokens": 20, "output_tokens": 4}),
        ('{"still":"bad"}', {"input_tokens": 21, "output_tokens": 5}),
    ]

    def _fake_request(*_args, **_kwargs):
        return responses.pop(0)

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)
    batch = categorize_batch(
        transactions=[{"id": "txn_a", "description": "Lunch"}],
        categories=["Dining"],
        provider="claude",
        model="claude-test",
    )

    assert batch.input_tokens == 41
    assert batch.output_tokens == 9
    assert len(batch.results) == 1
    assert str(batch.results[0].error).startswith("parse_failed:")


def test_categorize_uncategorized_auto_remember_and_alias_resolution(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={"Food": "Dining"},
        income_sources={},
        ai_categorizer={
            "provider": "openai",
            "model": "gpt-test",
            "batch_size": 10,
            "auto_remember": True,
            "auto_remember_confirmed": False,
            "confidence": 0.7,
            "available_categories": ["Dining"],
        },
        raw={},
    )

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *_args, **_kwargs: (
            json.dumps(
                [{"id": "txn_1", "category": "Food", "use_type": "Personal", "reasoning": "Restaurant"}]
            ),
            {"input_tokens": 25, "output_tokens": 6},
        ),
    )

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        _seed_transaction(conn, "txn_1", "JOE'S PIZZA")

        report = categorize_uncategorized(conn, limit=10, dry_run=False, provider="openai", batch_size=5)

        txn = conn.execute(
            "SELECT category_id, category_source, category_confidence FROM transactions WHERE id = 'txn_1'"
        ).fetchone()
        memory = conn.execute(
            "SELECT category_id, is_confirmed FROM vendor_memory ORDER BY rowid ASC LIMIT 1"
        ).fetchone()
        ai_log = conn.execute(
            "SELECT provider, model, prompt_hash, category_name, input_tokens, output_tokens, elapsed_ms FROM ai_categorization_log WHERE transaction_id = 'txn_1'"
        ).fetchone()

    assert report["categorized"] == 1
    assert report["failed"] == 0
    assert report["input_tokens"] == 25
    assert report["output_tokens"] == 6
    assert report["elapsed_ms"] >= 0

    assert txn["category_id"] == dining_id
    assert txn["category_source"] == "ai"
    assert txn["category_confidence"] == 0.7

    assert memory is not None
    assert memory["category_id"] == dining_id
    assert memory["is_confirmed"] == 0

    assert ai_log is not None
    assert ai_log["provider"] == "openai"
    assert ai_log["model"] == "gpt-test"
    assert ai_log["category_name"] == "Dining"
    assert len(str(ai_log["prompt_hash"])) == 64
    assert ai_log["input_tokens"] == 25
    assert ai_log["output_tokens"] == 6
    assert ai_log["elapsed_ms"] >= 0


def test_categorize_uncategorized_no_user_context_bypasses_cap_check(
    tmp_path: Path,
    monkeypatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    captured: dict[str, str] = {}

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: _claude_rules())
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._load_user_billing_snapshot",
        lambda user_id: (_ for _ in ()).throw(AssertionError("billing should not load")),
    )

    def _fake_request(*args, **kwargs):
        captured["provider"] = args[0]
        captured["model"] = kwargs["model"]
        return (
            json.dumps(
                [{"id": "txn_no_ctx", "category": "Dining", "use_type": "Personal"}]
            ),
            {"input_tokens": 25, "output_tokens": 6},
        )

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)

    with connect(db_path) as conn:
        _set_claude_monthly_cap(conn, limit_usd6=0, system_limit_usd6=0)
        _seed_category(conn, "Dining")
        _seed_transaction(conn, "txn_no_ctx", "JOE'S PIZZA")

        report = categorize_uncategorized(conn, limit=10, dry_run=False, provider="claude")
        cost_row = conn.execute(
            """
            SELECT cost_usd6,
                   allowance_debit_usd6,
                   credits_debit_usd6,
                   overflow_unattributed_usd6
              FROM cost_ledger
             ORDER BY created_at DESC
             LIMIT 1
            """
        ).fetchone()

    assert report["blocked"] is False
    assert report["categorized"] == 1
    assert captured == {"provider": "claude", "model": "claude-sonnet-4-6"}
    assert (
        cost_row["allowance_debit_usd6"]
        + cost_row["credits_debit_usd6"]
        + cost_row["overflow_unattributed_usd6"]
        == cost_row["cost_usd6"]
    )


def test_categorize_uncategorized_user_context_standard_cap_downgrades_to_haiku(
    tmp_path: Path,
    monkeypatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    captured: dict[str, str] = {}

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: _claude_rules())
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._load_user_billing_snapshot",
        lambda user_id: {"id": user_id, "tier": "paid"},
    )

    def _fake_request(*args, **kwargs):
        captured["provider"] = args[0]
        captured["model"] = kwargs["model"]
        return (
            json.dumps(
                [{"id": "txn_ctx", "category": "Dining", "use_type": "Personal"}]
            ),
            {"input_tokens": 25, "output_tokens": 6},
        )

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)

    token = set_user_context(UserContext.from_paths(db_path, expected_user_id="user-ai"))
    try:
        with connect(db_path) as conn:
            _set_claude_monthly_cap(conn, limit_usd6=0, system_limit_usd6=0)
            _seed_category(conn, "Dining")
            _seed_transaction(conn, "txn_ctx", "JOE'S PIZZA")

            report = categorize_uncategorized(conn, limit=10, dry_run=False, provider="claude")
    finally:
        reset_user_context(token)

    assert report["blocked"] is False
    assert report["categorized"] == 1
    assert captured == {"provider": "claude", "model": "claude-haiku-4-5"}
    assert report["model"] == "claude-haiku-4-5"


def test_the_local_program_categorizes_with_ai_in_a_users_context_without_a_billing_database(
    tmp_path: Path,
    monkeypatch,
) -> None:
    # The operator's own program runs chat's tools in its user's context but pays its provider directly: no plan, no
    # PostgreSQL. Before, the tool failed with "DATABASE_URL required for AI categorizer billing resolution".
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    monkeypatch.setenv("CASHNERD_LOCAL_MODE", "1")
    monkeypatch.delenv("CASHNERD_RUNTIME_INTERNAL", raising=False)
    monkeypatch.setenv("DATABASE_URL", "")
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: _claude_rules())
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *args, **kwargs: (
            json.dumps([{"id": "txn_local", "category": "Dining", "use_type": "Personal"}]),
            {"input_tokens": 25, "output_tokens": 6},
        ),
    )

    token = set_user_context(UserContext.from_paths(db_path, expected_user_id="7"))
    try:
        with connect(db_path) as conn:
            _seed_category(conn, "Dining")
            _seed_transaction(conn, "txn_local", "JOE'S PIZZA")
            report = categorize_uncategorized(conn, limit=10, dry_run=False, provider="claude")
    finally:
        reset_user_context(token)

    assert report["categorized"] == 1
    assert report["blocked"] is False


def test_categorize_uncategorized_user_context_openai_cap_routes_to_haiku(
    tmp_path: Path,
    monkeypatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    captured: dict[str, Any] = {}
    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources={},
        ai_categorizer={
            "provider": "openai",
            "model": "gpt-4o-mini",
            "batch_size": 10,
            "available_categories": ["Dining"],
        },
        raw={},
    )

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._load_user_billing_snapshot",
        lambda user_id: {"id": user_id, "tier": "paid"},
    )

    def _fake_request(*args, **kwargs):
        captured["provider"] = args[0]
        captured["model"] = kwargs["model"]
        captured["api_key"] = kwargs["api_key"]
        return (
            json.dumps(
                [{"id": "txn_openai_ctx", "category": "Dining", "use_type": "Personal"}]
            ),
            {"input_tokens": 25, "output_tokens": 6},
        )

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", _fake_request)

    token = set_user_context(UserContext.from_paths(db_path, expected_user_id="user-ai"))
    try:
        with connect(db_path) as conn:
            _set_claude_monthly_cap(conn, limit_usd6=0, system_limit_usd6=0)
            _seed_category(conn, "Dining")
            _seed_transaction(conn, "txn_openai_ctx", "JOE'S PIZZA")

            report = categorize_uncategorized(
                conn,
                limit=10,
                dry_run=False,
                provider="openai",
                api_key="openai-key",
            )
    finally:
        reset_user_context(token)

    assert report["blocked"] is False
    assert captured == {
        "provider": "claude",
        "model": "claude-haiku-4-5",
        "api_key": None,
    }


def test_categorize_uncategorized_user_context_lite_cap_blocks_with_credit_cta(
    tmp_path: Path,
    monkeypatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    monkeypatch.setenv("CASHNERD_PUBLIC_BASE_URL", "https://test.cashnerd.local")
    monkeypatch.setenv("STRIPE_PRICE_LITE", "price_lite")
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: _claude_rules())
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._load_user_billing_snapshot",
        lambda user_id: {
            "id": user_id,
            "tier": "paid",
            "stripe_price_id": "price_lite",
        },
    )
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("AI call blocked")),
    )

    token = set_user_context(UserContext.from_paths(db_path, expected_user_id="user-ai"))
    try:
        with connect(db_path) as conn:
            _set_claude_monthly_cap(conn, limit_usd6=0, system_limit_usd6=0)
            _seed_category(conn, "Dining")
            _seed_transaction(conn, "txn_block", "JOE'S PIZZA")

            report = categorize_uncategorized(conn, limit=10, dry_run=False, provider="claude")
    finally:
        reset_user_context(token)

    assert report["blocked"] is True
    assert report["categorized"] == 0
    assert "Buy credits in Billing settings: https://test.cashnerd.local/settings/billing" in report["error"]


def test_categorize_uncategorized_user_context_redacted_blocks_before_ai_call(
    tmp_path: Path,
    monkeypatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: _claude_rules())
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._load_user_billing_snapshot",
        lambda user_id: {
            "id": user_id,
            "tier": "paid",
            "ai_egress_mode": "redacted",
        },
    )
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("AI request should be blocked")),
    )

    token = set_user_context(UserContext.from_paths(db_path, expected_user_id="user-ai"))
    try:
        with connect(db_path) as conn:
            _seed_category(conn, "Dining")
            _seed_transaction(conn, "txn_private", "JOE'S PIZZA")

            with pytest.raises(AIEgressBlockedError, match="redacted"):
                categorize_uncategorized(conn, limit=10, dry_run=False, provider="claude")
    finally:
        reset_user_context(token)


def test_categorize_uncategorized_user_context_byok_records_byok_cost_row(
    tmp_path: Path,
    monkeypatch,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: _claude_rules())
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._load_user_billing_snapshot",
        lambda user_id: {
            "id": user_id,
            "tier": "paid",
            "anthropic_api_key_secret_ref": "secret-ref",
        },
    )
    monkeypatch.setattr(
        "finance_cli.ai_categorizer._send_ai_request",
        lambda *_args, **_kwargs: (
            json.dumps(
                [{"id": "txn_byok", "category": "Dining", "use_type": "Personal"}]
            ),
            {"input_tokens": 25, "output_tokens": 6},
        ),
    )

    token = set_user_context(UserContext.from_paths(db_path, expected_user_id="user-ai"))
    try:
        with connect(db_path) as conn:
            _set_claude_monthly_cap(conn, limit_usd6=0, system_limit_usd6=0)
            _seed_category(conn, "Dining")
            _seed_transaction(conn, "txn_byok", "JOE'S PIZZA")

            report = categorize_uncategorized(conn, limit=10, dry_run=False, provider="claude")
            row = conn.execute(
                """
                SELECT is_byok,
                       allowance_debit_usd6,
                       credits_debit_usd6,
                       overflow_unattributed_usd6
                  FROM cost_ledger
                 ORDER BY created_at DESC
                 LIMIT 1
                """
            ).fetchone()
    finally:
        reset_user_context(token)

    assert report["blocked"] is False
    assert row["is_byok"] == 1
    assert row["allowance_debit_usd6"] == 0
    assert row["credits_debit_usd6"] == 0
    assert row["overflow_unattributed_usd6"] == 0


def test_categorize_uncategorized_requires_provider_when_missing(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources={},
        ai_categorizer={},
        raw={},
    )
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)

    with connect(db_path) as conn:
        _seed_category(conn, "Dining")
        _seed_transaction(conn, "txn_missing_provider", "UNKNOWN MERCHANT")

        with pytest.raises(ValueError, match="AI provider is required"):
            categorize_uncategorized(conn, limit=10, dry_run=True)


def test_categorize_uncategorized_empty_input(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources={},
        ai_categorizer={"provider": "openai"},
        raw={},
    )
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)

    with connect(db_path) as conn:
        report = categorize_uncategorized(conn, limit=10, dry_run=True)

    assert report["categorized"] == 0
    assert report["failed"] == 0
    assert report["batches"] == 0
    assert report["input_tokens"] == 0
    assert report["output_tokens"] == 0
    assert report["elapsed_ms"] == 0


def test_cat_memory_confirm_command(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        conn.execute(
            """
            INSERT INTO vendor_memory (
                id, description_pattern, category_id, use_type, confidence,
                priority, is_enabled, is_confirmed, match_count
            ) VALUES ('rule1', 'coffee', ?, 'Any', 0.7, 0, 1, 0, 0)
            """,
            (category_id,),
        )
        conn.commit()

    code = main(["cat", "memory", "confirm", "rule1"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "success"

    with connect(db_path) as conn:
        row = conn.execute("SELECT is_confirmed FROM vendor_memory WHERE id = 'rule1'").fetchone()
    assert row["is_confirmed"] == 1


def test_cat_auto_categorize_with_ai_flags(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        _seed_transaction(conn, "txn_ai", "UNKNOWN MERCHANT")
        old = dict(conn.execute(
            "SELECT category_id, category_source, category_confidence FROM transactions WHERE id = 'txn_ai'"
        ).fetchone())
    proposal = LedgerRowChange(
        "transactions", "txn_ai", old,
        {"category_id": category_id, "category_source": "ai", "category_confidence": 0.7},
    )

    calls: list[dict] = []

    def _plan(*_args, **kwargs):
        calls.append(kwargs)
        return {
            "categorized": 1,
            "failed": 0,
            "batches": 1,
            "provider": "openai",
            "model": "gpt-test",
            "input_tokens": 10,
            "output_tokens": 3,
            "elapsed_ms": 12,
            "ledger_changes": [proposal],
        }

    monkeypatch.setattr("finance_cli.commands.cat.categorize_uncategorized", _plan)

    code = main(["cat", "auto-categorize", "--ai", "--provider", "openai", "--batch-size", "5"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)

    # The preview lists the row it would send and calls no provider.
    assert payload["status"] == "success"
    assert payload["data"]["saved"] is False and payload["data"]["dry_run"] is True
    assert payload["data"]["ai"]["would_send"] == 1
    assert [row["id"] for row in payload["data"]["ai"]["sent_rows"]] == ["txn_ai"]
    assert calls == []

    code = main(
        ["cat", "auto-categorize", "--ai", "--provider", "openai", "--batch-size", "5", "--commit", "--reason", "asked"]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["updated"] == 1 and payload["data"]["saved"] is True
    assert payload["data"]["by_source"]["ai"] == 1
    assert calls[0]["provider"] == "openai" and calls[0]["batch_size"] == 5


def test_cat_auto_categorize_cli_includes_tokens(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        _seed_transaction(conn, "txn_ai_cli", "UNKNOWN MERCHANT")
        old = dict(conn.execute(
            "SELECT category_id, category_source, category_confidence FROM transactions WHERE id = 'txn_ai_cli'"
        ).fetchone())
    proposal = LedgerRowChange(
        "transactions", "txn_ai_cli", old,
        {"category_id": category_id, "category_source": "ai", "category_confidence": 0.7},
    )

    monkeypatch.setattr(
        "finance_cli.commands.cat.categorize_uncategorized",
        lambda *_args, **_kwargs: {
            "categorized": 1,
            "failed": 2,
            "batches": 3,
            "provider": "openai",
            "model": "gpt-test",
            "input_tokens": 11,
            "output_tokens": 7,
            "elapsed_ms": 45,
            "ledger_changes": [proposal],
        },
    )

    code = main(["cat", "auto-categorize", "--ai", "--provider", "openai", "--format", "cli", "--commit", "--reason", "asked"])
    output = capsys.readouterr().out
    assert code == 0
    assert "ai: categorized=1 failed=2 batches=3 tokens=in:11/out:7 elapsed=45ms" in output


def test_cat_auto_categorize_ai_requires_provider_when_not_configured(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    with connect(db_path) as conn:
        _seed_transaction(conn, "txn_ai_missing_provider", "UNKNOWN MERCHANT")

    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources={},
        ai_categorizer={},
        raw={},
    )
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)

    code = main(["cat", "auto-categorize", "--ai"])
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "error"
    assert "AI provider is required" in payload["error"]


def test_available_categories_returns_only_canonical(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _seed_category(conn, "Dining")
        _seed_category(conn, "Custom Category")
        categories = _available_categories(conn, configured=["Custom Category"])

    assert "Dining" in categories
    assert "Custom Category" not in categories


def test_get_or_create_category_id_rejects_non_canonical(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources={},
        ai_categorizer={},
        raw={},
    )
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)

    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="Non-canonical category"):
            _get_or_create_category_id(conn, "Not Canonical")


def test_get_or_create_category_id_resolves_alias_before_lookup(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rules = UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={"Food": "Dining"},
        income_sources={},
        ai_categorizer={},
        raw={},
    )
    monkeypatch.setattr("finance_cli.ai_categorizer.load_rules", lambda: rules)

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        category_id = _get_or_create_category_id(conn, "Food")

    assert category_id == dining_id
