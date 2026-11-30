"""Automatic categorisation never changes a row a ruling or the user decided (`categorizer.AUTO_CATEGORIZABLE_SQL`)."""

from __future__ import annotations

import argparse
import uuid
from contextlib import contextmanager
from pathlib import Path

import pytest

from finance_cli import approval_context
from finance_cli.commands import cat
from finance_cli.db import connect, initialize_database

_APPROVAL = {"surface": "web_card", "approved_at": "2026-11-29T09:00:00+00:00", "approval_id": "a1", "approved_by": "u1"}


@contextmanager
def _approved():
    token = approval_context.bind({approval_context.APPROVAL_ARG: _APPROVAL}, trusted=True)
    try:
        yield
    finally:
        approval_context.reset(token)


def _setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type, is_business) VALUES ('acct','Bank','checking',1)"
        )
        for txn_id, day, desc, cents, use_type in (
            ("grid", "2025-01-14", "CLOUD HOSTING GRID SERVICES", -45000, "Business"),
            ("fiber", "2025-01-24", "OFFICE FIBER INTERNET", -12500, "Business"),
            ("hand", "2025-01-25", "CORNER CAFE", -800, "Personal"),
            ("open", "2025-01-26", "UNKNOWN SELLER", -900, None),
        ):
            conn.execute(
                """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, use_type,
                   is_payment, is_reviewed, is_active, source)
                   VALUES (?, 'acct', ?, ?, ?, ?, ?, 0, 0, 1, 'manual')""",
                (txn_id, f"dk:{txn_id}", day, desc, cents, use_type),
            )
        for cid, name in (("cat-dining", "Dining"), ("cat-soft", "Software & Subscriptions"), ("cat-util", "Utilities")):
            conn.execute("INSERT INTO categories (id, name) VALUES (?, ?)", (cid, name))
        # The user categorised this one by hand (not reviewed).
        conn.execute("UPDATE transactions SET category_id = 'cat-dining', category_source = 'user' WHERE id = 'hand'")
        software = "cat-soft"
        for pattern in ("CLOUD HOSTING GRID SERVICES", "OFFICE FIBER INTERNET", "CORNER CAFE"):
            conn.execute(
                """INSERT INTO vendor_memory (id, description_pattern, category_id, use_type, confidence, priority,
                   is_enabled, is_confirmed, match_count) VALUES (?, ?, ?, 'Business', 1.0, 0, 1, 1, 0)""",
                (uuid.uuid4().hex, pattern, software),
            )
        conn.commit()
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text("ai_categorizer:\n  provider: claude\n  auto_remember: false\n", encoding="utf-8")
    return db_path, rules_path


def _args(*options: str):
    parser = argparse.ArgumentParser()
    cat.register(parser.add_subparsers(dest="command", required=True), argparse.ArgumentParser(add_help=False))
    return parser.parse_args(["cat", "auto-categorize", *options])


def _auto_categorize(conn, rules_path: Path, *extra: str) -> dict:
    preview = cat.handle_auto_categorize(_args(*extra), conn, rules_path)
    return cat.handle_auto_categorize(
        _args(*extra, "--commit", "--reason", "categorise new rows", "--expect-plan", preview["data"]["plan_hash"]),
        conn, rules_path,
    )


def _ai_says_business(monkeypatch: pytest.MonkeyPatch) -> list:
    """The AI pass as the live run saw it: every row it is shown comes back Business."""
    from finance_cli import ai_categorizer

    shown: list = []

    def batch(transactions, categories, **kwargs):
        shown.extend(row["id"] for row in transactions)
        return ai_categorizer.BatchResult(
            results=[
                ai_categorizer.AICategorization(row["id"], "Software & Subscriptions", "Business", 0.9, "business")
                for row in transactions
            ],
            provider="claude", model="claude-sonnet-4-6", prompt_hash="deterministic",
        )

    monkeypatch.setattr(ai_categorizer, "categorize_batch", batch)
    monkeypatch.setattr(ai_categorizer, "_resolve_categorizer_request", lambda **kwargs: None)
    monkeypatch.setattr(ai_categorizer, "_categorizer_user_id_for_billing", lambda: None)
    return shown


def _rows(conn) -> dict[str, tuple]:
    return {
        row["id"]: (row["use_type"], row["category_id"], row["category_source"], row["is_active"])
        for row in conn.execute("SELECT * FROM transactions ORDER BY id")
    }


@pytest.mark.parametrize("ai", [False, True])
def test_an_approved_split_keeps_both_halves_through_auto_categorize(tmp_path, monkeypatch, ai) -> None:
    """The live sequence: approve the split (no categories given), then the onboarding categorise step."""
    db_path, rules_path = _setup(tmp_path, monkeypatch)
    shown = _ai_says_business(monkeypatch)
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="grid split", description_contains=["GRID SERVICES"], business_pct=50, commit=True)
        rulings_add(label="fiber personal", description_contains=["FIBER"], use_type="Personal", commit=True)
    with connect(db_path) as conn:
        decided = {k: v for k, v in _rows(conn).items() if k not in ("open",)}
        result = _auto_categorize(conn, rules_path, *(["--ai"] if ai else []))
        after = _rows(conn)
        children = conn.execute(
            "SELECT use_type, amount_cents FROM transactions WHERE parent_transaction_id = 'grid' ORDER BY use_type"
        ).fetchall()

    # Both halves of the split, the inactive parent, the re-classified row and the user's own row are as decided.
    assert {k: after[k] for k in decided} == decided
    assert [(r["use_type"], r["amount_cents"]) for r in children] == [("Business", -22500), ("Personal", -22500)]
    assert after["fiber"][0] == "Personal"
    # The pass ran: the AI saw (in preview and commit) only the undecided row; without AI no rule matches it.
    assert after["open"][2] == ("ai" if ai else None)
    assert result["data"]["categorized"] == (1 if ai else 0)
    assert set(shown) == ({"open"} if ai else set())
    # The result says per row what it set and what it left and why, so a summary needs no guess.
    assert [(r["id"], r["category"], r["by"]) for r in result["data"]["rows"]] == (
        [("open", "Software & Subscriptions", "ai")] if ai else []
    )
    left = result["data"]["left"]
    assert left["decided_by_ruling"]["count"] == 3  # both halves and the re-classified row
    assert sorted(r["description"] for r in left["decided_by_ruling"]["rows"]) == [
        "CLOUD HOSTING GRID SERVICES", "CLOUD HOSTING GRID SERVICES", "OFFICE FIBER INTERNET",
    ]
    assert "no_match" in left if not ai else "no_match" not in left


def test_a_row_whose_category_stays_is_listed_but_not_counted_as_categorized(tmp_path, monkeypatch) -> None:
    """A row its bank label already categorised gets a use type from a category override: listed with what changed."""
    db_path, rules_path = _setup(tmp_path, monkeypatch)
    rules_path.write_text(
        "category_overrides:\n- categories: [Dining]\n  force_use_type: Personal\n", encoding="utf-8"
    )
    with connect(db_path) as conn:
        for txn_id, category_id, source in (("kept", "cat-dining", "institution"), ("fresh", None, None)):
            conn.execute(
                """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, category_id,
                   category_source, source_category, is_payment, is_reviewed, is_active, source)
                   VALUES (?, 'acct', ?, '2025-01-27', 'STONE CAFE', -700, ?, ?, 'Dining', 0, 0, 1, 'manual')""",
                (txn_id, f"dk:{txn_id}", category_id, source),
            )
        conn.commit()
        result = _auto_categorize(conn, rules_path)
        after = _rows(conn)

    rows = {row["id"]: row for row in result["data"]["rows"]}
    assert after["kept"][:2] == after["fresh"][:2] == ("Personal", "cat-dining")
    assert rows["kept"]["changed"] == ["use_type", "source"] and rows["kept"]["category"] == "Dining"
    assert rows["fresh"]["changed"] == ["category", "use_type", "source"]
    # Counts are the deltas: both changed rows are listed; only the one given a category is 'categorized'.
    assert (result["data"]["rows_changed"], result["data"]["rows_count"], result["data"]["categorized"]) == (2, 2, 1)
    assert result["cli_report"].splitlines()[0] == (
        "Auto-categorized 1 transactions; changed use type or source on 1 more"
    )


def test_a_row_a_ruling_wrote_still_changes_by_the_users_own_edit(tmp_path, monkeypatch) -> None:
    """Rows a ruling wrote change by the user's own edit, not by auto-categorisation."""
    db_path, rules_path = _setup(tmp_path, monkeypatch)
    from finance_cli.commands import txn
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="fiber personal", description_contains=["FIBER"], use_type="Personal", commit=True)
    with connect(db_path) as conn:
        parser = argparse.ArgumentParser()
        txn.register(parser.add_subparsers(dest="command", required=True), argparse.ArgumentParser(add_help=False))
        args = parser.parse_args(["txn", "categorize", "fiber", "--category", "Utilities", "--use-type", "Business"])
        txn.handle_categorize(args, conn)
        row = conn.execute("SELECT use_type, category_source FROM transactions WHERE id = 'fiber'").fetchone()

    assert (row["use_type"], row["category_source"]) == ("Business", "user")


@pytest.mark.parametrize("ai", [False, True])
def test_a_denied_split_leaves_the_row_personal_or_unset_through_auto_categorize(tmp_path, monkeypatch, ai) -> None:
    """The run: the user said the internet is half personal and denied its split card; the categorise step then must
    not make the whole charge Business. The AI pass chooses categories only (01-ledger-classification.md D1)."""
    db_path, rules_path = _setup(tmp_path, monkeypatch)
    _ai_says_business(monkeypatch)
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="grid split", description_contains=["GRID SERVICES"], business_pct=50, commit=True)
    with connect(db_path) as conn:  # the internet split was denied: no ruling; the row has no use type yet
        conn.execute("UPDATE transactions SET use_type = NULL WHERE id = 'fiber'")
        conn.execute("DELETE FROM vendor_memory WHERE description_pattern = 'OFFICE FIBER INTERNET'")
        conn.commit()
        result = _auto_categorize(conn, rules_path, *(["--ai"] if ai else []))
        fiber = conn.execute("SELECT use_type, category_source FROM transactions WHERE id = 'fiber'").fetchone()
        memory = conn.execute("SELECT DISTINCT use_type FROM vendor_memory WHERE description_pattern LIKE '%FIBER%'").fetchall()

    assert fiber["use_type"] is None
    if ai:
        assert fiber["category_source"] == "ai"
        assert [r["use_type"] for r in result["data"]["rows"] if r["id"] == "fiber"] == [None]
    assert [r[0] for r in memory] in ([], ["Any"])
