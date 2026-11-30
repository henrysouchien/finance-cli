"""The starter split through the gateway: preview, the person's vote on the card, the approved commit.

Drives the real `UserScopedDispatcher` with the real in-process finance client on a seeded ledger, so the plan the card
was built from, the approval the vote carries and the commit the tool runs are the ones the chat uses.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli.category_seed import seed_canonical_categories
from finance_cli.db import connect, initialize_database
from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.server import UserScopedDispatcher, _finance_run_context

_SPLIT = {
    "label": "Cloud Hosting 50/50 business-personal split",
    "description_contains": ["CLOUD HOSTING GRID SERVICES"],
    "business_pct": 50,
    "business_category": "Software & Subscriptions",
    "personal_category": "Software & Subscriptions",
}


def _ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)
    with connect(db_path) as conn:
        seed_canonical_categories(conn, dry_run=False)
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type, is_business) VALUES ('acct','Northwind','checking',1)"
        )
        for txn_id, day, desc, cents in (
            ("grid", "2025-01-14", "CLOUD HOSTING GRID SERVICES", -45000),
            ("fiber", "2025-01-24", "OFFICE FIBER INTERNET", -12500),
        ):
            conn.execute(
                """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, use_type,
                   is_payment, is_reviewed, is_active, source)
                   VALUES (?, 'acct', ?, ?, ?, ?, 'Business', 0, 0, 1, 'manual')""",
                (txn_id, f"dk:{txn_id}", day, desc, cents),
            )
        conn.commit()
    return db_path


def _dispatcher(tmp_path: Path, votes: list[bool]) -> UserScopedDispatcher:
    """Commits ask the person; each vote answers the next card."""
    client = gateway_server._InProcessFinanceMcpClient(tmp_path, [{"name": "rulings_add", "description": "rulings"}])

    async def ask(request):
        return SimpleNamespace(approved=votes.pop(0), reason=None)

    return UserScopedDispatcher(
        mcp_client=client,
        needs_approval=lambda name, tool_input, *rest: bool(tool_input.get("commit")),
        request_approval=ask,
        run_context=_finance_run_context(user_id="u1", request_id="r1", session_id="s1", channel="web", role="owner"),
    )


def _call(dispatcher: UserScopedDispatcher, call_id: str, tool_input: dict):
    return asyncio.run(dispatcher.dispatch(call_id, "rulings_add", tool_input))


def test_preview_then_the_approved_commit_saves_and_splits(tmp_path, monkeypatch) -> None:
    db_path = _ledger(tmp_path, monkeypatch)
    dispatcher = _dispatcher(tmp_path, [True])

    preview, error = _call(dispatcher, "call-preview", dict(_SPLIT))
    assert error is None
    assert "ruling_id" not in preview["data"]
    committed, error = _call(
        dispatcher, "call-commit", {**_SPLIT, "commit": True, "expect_plan": preview["data"]["plan_hash"]}
    )

    assert error is None, error
    assert committed["summary"]["took_effect"] is True
    with connect(db_path) as conn:
        ruling = conn.execute("SELECT status, json_extract(evidence, '$.origin') AS origin FROM rulings").fetchone()
        assert (ruling["status"], ruling["origin"]) == ("active", "web_card")
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 1
        halves = conn.execute(
            "SELECT use_type, amount_cents FROM transactions WHERE parent_transaction_id = 'grid' ORDER BY use_type"
        ).fetchall()
        assert [(h["use_type"], h["amount_cents"]) for h in halves] == [("Business", -22500), ("Personal", -22500)]


def test_a_denied_card_changes_nothing(tmp_path, monkeypatch) -> None:
    db_path = _ledger(tmp_path, monkeypatch)
    dispatcher = _dispatcher(tmp_path, [False])

    _result, error = _call(dispatcher, "call-commit", {**_SPLIT, "commit": True})

    assert error["code"] == "user_denied"
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0


def test_a_category_the_ledger_lacks_is_named_at_preview_before_any_card(tmp_path, monkeypatch) -> None:
    """The live failure: categories the model invented were planned as names and the approved write refused."""
    db_path = _ledger(tmp_path, monkeypatch)
    dispatcher = _dispatcher(tmp_path, [])

    result, error = _call(
        dispatcher, "call-preview", {**_SPLIT, "business_category": "Software & Tech", "personal_category": "Technology"}
    )

    message = (error or {}).get("message") or (result or {}).get("message") or ""
    assert "'Software & Tech' not found" in message
    assert "Software & Subscriptions" in message
    # The message fits every surface: the CLI/MCP next step rides on the error's next_steps, no tool name in prose.
    assert "cat_list" not in message
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0


def test_a_ledger_changed_while_the_card_waits_is_refused_and_says_to_preview_again(tmp_path, monkeypatch) -> None:
    """The card is the call's own preview, bound by its plan hash: a ledger that changes before the vote is refused."""
    db_path = _ledger(tmp_path, monkeypatch)

    async def ask(request):
        with connect(db_path) as conn:  # the same rule lands from elsewhere while the card waits
            conn.execute(
                """INSERT INTO rulings (id, label, status, match_scope, match_spec, source)
                   VALUES ('other', 'Elsewhere', 'proposed', 'vendor', '{"description_contains": ["CLOUD HOSTING GRID SERVICES"]}', 'agent')"""
            )
            software = "(SELECT id FROM categories WHERE name='Software & Subscriptions')"
            conn.execute(f"UPDATE rulings SET category_id = {software}, personal_category_id = {software}, business_pct_bp = 5000")
            conn.commit()
        return SimpleNamespace(approved=True, reason=None)

    dispatcher = UserScopedDispatcher(
        mcp_client=gateway_server._InProcessFinanceMcpClient(tmp_path, [{"name": "rulings_add", "description": "rulings"}]),
        needs_approval=lambda name, tool_input, *rest: bool(tool_input.get("commit")),
        request_approval=ask,
        run_context=_finance_run_context(user_id="u1", request_id="r1", session_id="s1", channel="web", role="owner"),
    )
    result, error = _call(dispatcher, "call-commit", {**_SPLIT, "commit": True})

    message = (error or {}).get("message") or (result or {}).get("message") or ""
    assert message.startswith("[validation_error] Not saved: the ledger changed while the approval card waited")
    assert "Offer the card again" in message
    with connect(db_path) as conn:
        assert [r["id"] for r in conn.execute("SELECT id FROM rulings")] == ["other"]


def test_a_transaction_added_while_the_card_waits_is_refused_and_nothing_is_split(tmp_path, monkeypatch) -> None:
    """The card says how many transactions change now; a matching row that arrives before the vote changes that, so the
    approved call saves nothing (live: 20261129T1946Z-rules-everywhere-2, b-runs, the card said 1 and 2 were split)."""
    db_path = _ledger(tmp_path, monkeypatch)

    async def ask(request):
        with connect(db_path) as conn:
            conn.execute(
                """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, use_type,
                   is_payment, is_reviewed, is_active, source)
                   VALUES ('grid2', 'acct', 'dk:grid2', '2025-02-14', 'CLOUD HOSTING GRID SERVICES', -45000,
                   'Business', 0, 0, 1, 'manual')"""
            )
            conn.commit()
        return SimpleNamespace(approved=True, reason=None)

    dispatcher = UserScopedDispatcher(
        mcp_client=gateway_server._InProcessFinanceMcpClient(tmp_path, [{"name": "rulings_add", "description": "rulings"}]),
        needs_approval=lambda name, tool_input, *rest: bool(tool_input.get("commit")),
        request_approval=ask,
        run_context=_finance_run_context(user_id="u1", request_id="r1", session_id="s1", channel="web", role="owner"),
    )
    result, error = _call(dispatcher, "call-commit", {**_SPLIT, "commit": True})

    message = (error or {}).get("message") or (result or {}).get("message") or ""
    assert "Not saved" in message and "now matches 2 transaction(s)" in message
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id IS NOT NULL").fetchone()[0] == 0


def test_a_card_is_offered_only_for_a_rule_its_preview_can_plan(tmp_path, monkeypatch) -> None:
    """The live fault (20261129T1712Z-jc-sixth-fb04785d): the model sent `rulings_add(commit=True)` with a category the
    ledger lacks, the card showed it, and the approved write failed `Category 'Cloud Hosting' not found`. The call is
    previewed before the card: the unknown category comes back to the model and the person is never asked."""
    db_path = _ledger(tmp_path, monkeypatch)
    asked: list = []

    async def ask(request):
        asked.append(request)
        return SimpleNamespace(approved=True, reason=None)

    dispatcher = UserScopedDispatcher(
        mcp_client=gateway_server._InProcessFinanceMcpClient(tmp_path, [{"name": "rulings_add", "description": "rulings"}]),
        needs_approval=lambda name, tool_input, *rest: bool(tool_input.get("commit")),
        request_approval=ask,
        run_context=_finance_run_context(user_id="u1", request_id="r1", session_id="s1", channel="web", role="owner"),
    )

    result, error = _call(dispatcher, "call-bad", {**_SPLIT, "business_category": "Cloud Hosting", "commit": True})
    message = (error or {}).get("message") or (result or {}).get("message") or ""
    assert "'Cloud Hosting' not found" in message
    assert asked == []  # no card for a rule that cannot be saved

    committed, error = _call(dispatcher, "call-good", {**_SPLIT, "commit": True})
    assert error is None, error
    assert len(asked) == 1 and asked[0].tool_input["changes_now"] == "1 transaction already in your ledger"
    assert committed["summary"]["took_effect"] is True
    with connect(db_path) as conn:
        assert conn.execute("SELECT status FROM rulings").fetchone()["status"] == "active"
