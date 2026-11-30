"""`rulings_add` confirms and applies a ruling only when a person approved the call on an approval surface."""

from __future__ import annotations

import asyncio
import importlib.util
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest
from fastmcp import Client

from finance_cli import approval_context
from finance_cli.rulings import _LATER_ROWS
from finance_cli.db import connect, initialize_database


def _setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct','Bank','checking')")
        for cid, name in (("cat-soft", "Software & Subscriptions"), ("cat-pers", "Personal Cat")):
            conn.execute("INSERT INTO categories (id, name) VALUES (?,?)", (cid, name))
        for txn_id, day, desc, cents in (
            ("t1", "2025-01-14", "CLOUD HOSTING GRID SERVICES", -45000),
            ("t2", "2025-01-24", "OFFICE FIBER INTERNET", -12500),
        ):
            conn.execute(
                """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents,
                   category_id, is_payment, is_reviewed, is_active, source)
                   VALUES (?, 'acct', ?, ?, ?, ?, 'cat-soft', 0, 0, 1, 'manual')""",
                (txn_id, f"dk:{txn_id}", day, desc, cents),
            )
        conn.commit()
    return db_path


_SPLIT = {
    "label": "Grid Services - 50% Business",
    "description_contains": ["GRID SERVICES"],
    "business_pct": 50,
    "business_category": "Software & Subscriptions",
    "personal_category": "Personal Cat",
}

_WEB_APPROVAL = {
    "surface": "web_card",
    "approved_at": "2026-11-29T09:00:00+00:00",
    "approval_id": "appr-1",
    "approved_by": "user-1",
}


@contextmanager
def _approved(approval: dict = _WEB_APPROVAL):
    """The gateway boundary's word that a person approved the running call."""
    token = approval_context.bind({approval_context.APPROVAL_ARG: approval}, trusted=True)
    try:
        yield
    finally:
        approval_context.reset(token)


def _split_children(conn) -> list[tuple[str, int]]:
    rows = conn.execute(
        "SELECT use_type, amount_cents FROM transactions WHERE parent_transaction_id = 't1' ORDER BY use_type"
    ).fetchall()
    return [(row["use_type"], row["amount_cents"]) for row in rows]


def test_preview_writes_nothing_and_says_what_approval_would_change(tmp_path, monkeypatch) -> None:
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    result = rulings_add(**_SPLIT)

    assert result["summary"]["took_effect"] is False
    assert result["summary"]["matching_transactions"] == 1
    assert result["summary"]["would_change_transactions"] == 1 and "transactions_changed" not in result["summary"]
    assert result["data"]["saved"] is False and "transactions_changed" not in result["data"]
    assert result["summary"]["rule"] == "Count payments containing \u201cGRID SERVICES\u201d as 50% business"
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0


def test_a_commit_nobody_approved_is_a_proposal_and_changes_nothing(tmp_path, monkeypatch) -> None:
    """stdio or remote MCP, the CLI, any in-process caller: no approval surface, so no approval."""
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    result = rulings_add(**_SPLIT, commit=True)

    summary = result["summary"]
    assert summary["took_effect"] is False
    assert summary["transactions_changed"] == 0
    assert "nothing has taken effect" in summary["effect"]
    with connect(db_path) as conn:
        ruling = conn.execute("SELECT status, source, confirmed_at, evidence FROM rulings").fetchone()
        assert (ruling["status"], ruling["source"], ruling["confirmed_at"], ruling["evidence"]) == (
            "proposed", "agent", None, None,
        )
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 0
        assert _split_children(conn) == []


@pytest.mark.parametrize("surface", ["web_card", "telegram"])
def test_a_commit_a_person_approved_is_confirmed_and_applied_in_one_call(tmp_path, monkeypatch, surface) -> None:
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    # No reason and no evidence from the model: the approval is the evidence, the rule in words the reason.
    with _approved({**_WEB_APPROVAL, "surface": surface}):
        result = rulings_add(**_SPLIT, commit=True)

    summary = result["summary"]
    assert summary["took_effect"] is True
    assert summary["transactions_changed"] == 1
    assert "changed 1 of the transactions already here" in summary["effect"]
    # What happens to rows that come later is the rulings owner's one sentence, not this test's wording.
    assert summary["effect"].endswith(_LATER_ROWS)
    with connect(db_path) as conn:
        ruling = conn.execute(
            "SELECT status, confirmed_at, json_extract(evidence, '$.origin') AS origin, "
            "json_extract(evidence, '$.approval_id') AS approval_id FROM rulings"
        ).fetchone()
        assert (ruling["status"], ruling["origin"], ruling["approval_id"]) == ("active", surface, "appr-1")
        assert ruling["confirmed_at"] is not None
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 1
        assert _split_children(conn) == [("Business", -22500), ("Personal", -22500)]
        # The other payment is untouched.
        assert conn.execute("SELECT is_active FROM transactions WHERE id = 't2'").fetchone()[0] == 1


def test_approving_one_rule_leaves_rows_waiting_for_another_rule_alone(tmp_path, monkeypatch) -> None:
    """The card for rule B shows B's rows: a row waiting for the older rule A in the same year is not B's to change."""
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(**_SPLIT, commit=True)  # rule A: splits t1
    with connect(db_path) as conn:
        # A later row matching rule A arrives; nothing applies a rule to it until the user asks.
        conn.execute(
            """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, category_id,
               is_payment, is_reviewed, is_active, source)
               VALUES ('t3', 'acct', 'dk:t3', '2025-02-14', 'CLOUD HOSTING GRID SERVICES', -45000, 'cat-soft',
                       0, 0, 1, 'manual')"""
        )
        conn.commit()

    with _approved({**_WEB_APPROVAL, "approval_id": "appr-2"}):
        result = rulings_add(label="fiber personal", description_contains=["FIBER"], use_type="Personal", commit=True)

    summary, data = result["summary"], result["data"]
    assert summary["transactions_changed"] == 1 and [a["txn_id"] for a in data["applied"]] == ["t2"]
    assert data["not_applied"]["count"] == 1 and "still waiting" in summary["effect"]
    with connect(db_path) as conn:
        # Rule B's row changed; rule A's waiting row is exactly as it arrived.
        assert conn.execute("SELECT use_type FROM transactions WHERE id = 't2'").fetchone()[0] == "Personal"
        waiting = conn.execute("SELECT is_active, split_group_id FROM transactions WHERE id = 't3'").fetchone()
        assert (waiting["is_active"], waiting["split_group_id"]) == (1, None)
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id = 't3'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications WHERE txn_id = 't3'").fetchone()[0] == 0


def test_a_split_that_names_no_categories_keeps_the_parents_on_both_halves(tmp_path, monkeypatch) -> None:
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="grid split", description_contains=["GRID SERVICES"], business_pct=50, commit=True)

    with connect(db_path) as conn:
        halves = conn.execute(
            "SELECT use_type, category_id FROM transactions WHERE parent_transaction_id = 't1' ORDER BY use_type"
        ).fetchall()
    assert [(h["use_type"], h["category_id"]) for h in halves] == [("Business", "cat-soft"), ("Personal", "cat-soft")]


def test_a_split_card_says_what_it_means_for_taxes_and_spending_keeps_both_halves(tmp_path, monkeypatch) -> None:
    """Live (20261130T0743Z-v8-V8Rules, R1): the approved split's result said nothing about spending and the reply
    told the user the personal half was excluded from it. The card and the result state the rule's meaning, and the
    Spending figure is the same before and after the split."""
    db_path = _setup(tmp_path, monkeypatch)
    from datetime import date

    from finance_cli.commands import spending_cmd
    from finance_cli.mcp_server import _call, rulings_add

    today = date.today()
    months = (today.year - 2025) * 12 + today.month

    def spent() -> int:
        totals = _call(spending_cmd.handle_trends, {"months": months, "view": "all"})["data"]["totals_cents"]
        return sum(cents or 0 for cents in totals.values())

    before = spent()
    preview = rulings_add(**_SPLIT)
    meaning = preview["data"]["approval_card"]["for_taxes"]
    assert "50%" in meaning and "Software & Subscriptions" in meaning and "Personal Cat" in meaning

    with _approved():
        result = rulings_add(**_SPLIT, commit=True)

    assert meaning in result["summary"]["effect"]
    with connect(db_path) as conn:
        assert _split_children(conn) == [("Business", -22500), ("Personal", -22500)]
    assert spent() == before == 45000 + 12500


def test_an_approval_the_caller_writes_into_the_arguments_counts_for_nothing(tmp_path, monkeypatch) -> None:
    """Over MCP outside the gateway (stdio, remote), an `_user_approval` argument is not the approval surface."""
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli import mcp_server

    monkeypatch.setattr(approval_context, "_gateway_boundary", False)

    async def run():
        async with Client(mcp_server.mcp) as client:
            return await client.call_tool_mcp(
                "rulings_add", {**_SPLIT, "commit": True, approval_context.APPROVAL_ARG: _WEB_APPROVAL}
            )

    result = asyncio.run(run())

    assert result.structured_content["summary"]["took_effect"] is False
    with connect(db_path) as conn:
        assert conn.execute("SELECT status FROM rulings").fetchone()[0] == "proposed"
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 0


def test_the_gateway_mcp_child_reads_the_approval_its_dispatcher_attached(tmp_path, monkeypatch) -> None:
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli import mcp_server

    monkeypatch.setattr(approval_context, "_gateway_boundary", True)

    async def run():
        async with Client(mcp_server.mcp) as client:
            return await client.call_tool_mcp(
                "rulings_add", {**_SPLIT, "commit": True, approval_context.APPROVAL_ARG: _WEB_APPROVAL}
            )

    result = asyncio.run(run())

    assert result.structured_content["summary"]["took_effect"] is True
    with connect(db_path) as conn:
        assert conn.execute("SELECT status FROM rulings").fetchone()[0] == "active"


def test_proposing_the_same_rule_again_is_the_same_ruling(tmp_path, monkeypatch) -> None:
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(**_SPLIT, commit=True)
        again = rulings_add(**{**_SPLIT, "label": "Cloud hosting split"}, commit=True)

    assert again["summary"]["took_effect"] is True
    assert again["summary"]["transactions_changed"] == 0
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 1


def test_an_agent_proposal_is_confirmed_by_the_approved_add(tmp_path, monkeypatch) -> None:
    """A ruling already proposed (by intake or an older flow) becomes active when the user approves the same rule."""
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.commands import rulings_cmd
    from finance_cli.mcp_server import _call, rulings_add

    proposed = _call(rulings_cmd.handle_add, {
        **_SPLIT, "label": "Older wording", "commit": True, "reason": "proposal", "surface": "cli",
    })
    assert proposed["data"]["status"] == "proposed"

    with _approved():
        result = rulings_add(**_SPLIT, commit=True)

    assert result["summary"]["transactions_changed"] == 1
    with connect(db_path) as conn:
        rows = conn.execute("SELECT id, status FROM rulings").fetchall()
        assert [(row["id"], row["status"]) for row in rows] == [(proposed["data"]["ruling_id"], "active")]


def test_a_user_statement_with_its_own_evidence_is_still_recorded_on_the_cli(tmp_path, monkeypatch) -> None:
    db_path = _setup(tmp_path, monkeypatch)
    from finance_cli.commands import rulings_cmd
    from finance_cli.mcp_server import _call

    result = _call(rulings_cmd.handle_add, {
        **_SPLIT, "source": "user", "commit": True, "reason": "user said so", "surface": "cli",
        "evidence": '{"quote": "grid is half business", "origin": "chat", "captured_at": "2026-11-29"}',
    })

    assert result["data"]["status"] == "active"
    with connect(db_path) as conn:
        row = conn.execute("SELECT source, json_extract(evidence, '$.quote') AS quote FROM rulings").fetchone()
        assert (row["source"], row["quote"]) == ("user", "grid is half business")


# --- Ledgers written by the code before rulings were found by what they match (629b5f39) -----------------------


def _previous_rulings_module(tmp_path: Path):
    source = subprocess.run(
        ["git", "show", "629b5f39:finance_cli/rulings.py"],
        cwd=Path(__file__).resolve().parents[2], check=True, capture_output=True, text=True,
    ).stdout
    path = tmp_path / "rulings_629b5f39.py"
    path.write_text(source)
    name = "finance_cli._rulings_629b5f39"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(name, None)
    return module


def _previous_ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, str, str]:
    """A user's GRID split confirmed and applied, and an agent's FIBER proposal, as the previous code stored them."""
    db_path = _setup(tmp_path, monkeypatch)
    old = _previous_rulings_module(tmp_path)
    with connect(db_path) as conn:
        grid = old.create_ruling(
            conn,
            {"label": "Grid split", "match_scope": "vendor",
             "match_spec": {"description_contains": ["GRID SERVICES"]}, "category_id": "cat-soft",
             "personal_category_id": "cat-pers", "business_pct_bp": 5000, "source": "user",
             "evidence": {"quote": "grid is half business", "origin": "chat", "captured_at": "2026-10-01"}},
            commit=True, reason="user statement",
        )
        fiber = old.create_ruling(
            conn,
            {"label": "Fiber split", "match_scope": "vendor",
             "match_spec": {"description_contains": ["FIBER"]}, "category_id": "cat-soft",
             "personal_category_id": "cat-pers", "business_pct_bp": 5000},
            commit=True, reason="agent proposal",
        )
        old.apply_rulings(conn, 2025, commit=True, reason="apply")
    return db_path, str(grid["ruling_id"]), str(fiber["ruling_id"])


def test_previous_rulings_keep_their_ids_and_applications(tmp_path, monkeypatch) -> None:
    db_path, grid_id, fiber_id = _previous_ledger(tmp_path, monkeypatch)
    from finance_cli.commands import rulings_cmd
    from finance_cli.mcp_server import _call, rulings_list

    with connect(db_path) as conn:
        before = conn.execute("SELECT * FROM ruling_applications").fetchall()
    listed = {r["id"]: r["status"] for r in rulings_list()["data"]["rulings"]}
    assert listed == {grid_id: "active", fiber_id: "proposed"}
    assert _call(rulings_cmd.handle_show, {"ruling_id": grid_id})["data"]["ruling"]["id"] == grid_id
    with connect(db_path) as conn:
        assert [dict(r) for r in conn.execute("SELECT * FROM ruling_applications").fetchall()] == [
            dict(r) for r in before
        ]
        assert [r["ruling_id"] for r in before] == [grid_id]


def test_adding_a_rule_stored_under_a_previous_id_finds_it(tmp_path, monkeypatch) -> None:
    db_path, grid_id, fiber_id = _previous_ledger(tmp_path, monkeypatch)
    from finance_cli.mcp_server import rulings_add

    with _approved():
        grid = rulings_add(**{**_SPLIT, "label": "Cloud hosting split"}, commit=True)
        fiber = rulings_add(**{**_SPLIT, "label": "Office fiber", "description_contains": ["FIBER"]}, commit=True)

    assert (grid["data"]["ruling_id"], grid["summary"]["transactions_changed"]) == (grid_id, 0)
    assert (fiber["data"]["ruling_id"], fiber["summary"]["transactions_changed"]) == (fiber_id, 1)
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 2
        assert [tuple(r) for r in conn.execute(
            "SELECT ruling_id, COUNT(*) FROM ruling_applications GROUP BY ruling_id ORDER BY ruling_id"
        ).fetchall()] == sorted([(grid_id, 1), (fiber_id, 1)])
        assert _split_children(conn) == [("Business", -22500), ("Personal", -22500)]
        # The user's own statement stays theirs; the approval confirmed the agent's proposal.
        evidence = dict(conn.execute(
            "SELECT id, json_extract(evidence, '$.origin') FROM rulings"
        ).fetchall())
        assert evidence == {grid_id: "chat", fiber_id: "web_card"}


def test_previous_ids_still_confirm_retire_and_apply(tmp_path, monkeypatch) -> None:
    db_path, grid_id, fiber_id = _previous_ledger(tmp_path, monkeypatch)
    from finance_cli.commands import rulings_cmd
    from finance_cli.mcp_server import _call

    _call(rulings_cmd.handle_confirm, {"ruling_id": fiber_id, "commit": True, "reason": "user confirmed"})
    applied = _call(rulings_cmd.handle_apply, {"year": 2025, "commit": True, "reason": "apply"})
    _call(rulings_cmd.handle_retire, {"ruling_id": grid_id, "commit": True, "reason": "no longer"})

    assert {a["ruling_id"] for a in applied["data"]["applied"]} == {fiber_id}
    with connect(db_path) as conn:
        assert dict(conn.execute("SELECT id, status FROM rulings").fetchall()) == {
            grid_id: "retired", fiber_id: "active",
        }
