"""Every insert path applies the user's active rules to the rows it adds (RULES-APPLY-AT-IMPORT): a CSV or statement
import, `txn add` and a bank sync. The preview shows what the rules will do and writes nothing; the commit applies them
once, in the insert's own ledger batch, so `ledger undo` removes the rows with their halves and applications.
"""

from __future__ import annotations

import hashlib
import json
import textwrap
from argparse import Namespace
from contextlib import contextmanager
from pathlib import Path

import pytest

from finance_cli import approval_context, rulings
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.extractors import ExtractorMeta, ExtractorOutput
from finance_cli.importers import import_normalized_rows
from finance_cli.importers.pdf import ExtractResult, import_extracted_statement
from finance_cli.ledger_guard import undo_batch
from finance_cli.statement_totals import compute_statement_tieout

_APPROVAL = {"surface": "web_card", "approved_at": "2026-11-29T09:00:00+00:00", "approval_id": "a1", "approved_by": "u1"}
_GRID = "Count payments containing \u201cGRID SERVICES\u201d as 50% business"
_FIBER = "Count payments containing \u201cFIBER\u201d as personal"


@contextmanager
def _approved():
    token = approval_context.bind({approval_context.APPROVAL_ARG: _APPROVAL}, trusted=True)
    try:
        yield
    finally:
        approval_context.reset(token)


def _rows(*items: tuple[str, str, str]) -> list[dict[str, str]]:
    return [
        {"Date": day, "Description": desc, "Amount": amount, "Card Ending": "7070", "Account Type": "credit_card",
         "Source": "Chase", "Is Payment": "false"}
        for day, desc, amount in items
    ]


_FEB = _rows(
    ("2025-02-14", "CLOUD HOSTING GRID SERVICES", "-450.00"),
    ("2025-02-20", "OFFICE FIBER INTERNET", "-125.00"),
    ("2025-02-18", "CORNER CAFE", "-8.50"),
)


@pytest.fixture
def ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)
    (tmp_path / "rules.yaml").write_text(
        textwrap.dedent("""
        ai_parser:
          provider: openai
          model: gpt-4o-mini
        """).strip() + "\n",
        encoding="utf-8",
    )
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="grid split", description_contains=["GRID SERVICES"], business_pct=50, commit=True)
        rulings_add(label="fiber personal", description_contains=["FIBER"], use_type="Personal", commit=True)
    return db_path


# What a failed command records about itself (`error_capture`, `analytics`, and their row counters), not ledger content.
_TELEMETRY = ("errors", "error_occurrences", "error_alerts", "analytics_events", "sqlite_sequence")


def _dump(db_path: Path, *, skip: tuple[str, ...] = ()) -> str:
    """The ledger's content as one hash (ledger batches included), without the ``skip`` tables."""
    with connect(db_path) as conn:
        lines = [
            line for line in conn.iterdump()
            if not any(line.startswith(f'INSERT INTO "{table}"') for table in skip)
        ]
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def _state(conn) -> dict[str, int]:
    one = lambda sql: int(conn.execute(sql).fetchone()[0])  # noqa: E731
    return {
        "rows": one("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id IS NULL"),
        "halves": one("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id IS NOT NULL"),
        "applications": one("SELECT COUNT(*) FROM ruling_applications"),
        "split_parents": one("SELECT COUNT(*) FROM transactions WHERE inactive_reason = 'split_parent'"),
    }


def _split_of(conn, description: str) -> tuple[dict, list[dict]]:
    parent = dict(conn.execute("SELECT * FROM transactions WHERE description = ? AND parent_transaction_id IS NULL",
                               (description,)).fetchone())
    halves = [dict(r) for r in conn.execute(
        "SELECT * FROM transactions WHERE parent_transaction_id = ? ORDER BY use_type", (parent["id"],))]
    return parent, halves


_FEB_EFFECTS = {
    "count": 2,
    "rules": [
        {"rule": _FIBER, "effect": "counted as personal", "rows": 1},
        {"rule": _GRID, "effect": "split 50% business / 50% personal", "rows": 1},
    ],
    "transactions": [
        {"date": "2025-02-14", "description": "CLOUD HOSTING GRID SERVICES", "amount": -450.0, "rule": _GRID,
         "effect": "split 50% business / 50% personal"},
        {"date": "2025-02-20", "description": "OFFICE FIBER INTERNET", "amount": -125.0, "rule": _FIBER,
         "effect": "counted as personal"},
    ],
    "conflicts": [],
}


def test_a_csv_preview_shows_what_the_rules_will_do_and_writes_nothing(ledger) -> None:
    before = _dump(ledger)
    with connect(ledger) as conn:
        preview = import_normalized_rows(conn, _FEB, source_name="Chase", dry_run=True)
    assert _dump(ledger) == before
    assert preview.rule_effects == _FEB_EFFECTS
    assert {row["description"]: row.get("rule_effect") for row in preview.preview_rows} == {
        "CLOUD HOSTING GRID SERVICES": "split 50% business / 50% personal",
        "OFFICE FIBER INTERNET": "counted as personal",
        "CORNER CAFE": None,
    }
    assert all("_txn_id" not in row for row in preview.preview_rows)
    assert rulings.rule_effects_in_words(preview.rule_effects, saved=False) == (
        f"1 of these transactions will be counted as personal by your rule \u201c{_FIBER}\u201d. "
        f"1 of these transactions will be split 50% business / 50% personal by your rule \u201c{_GRID}\u201d."
    )


def test_a_csv_import_applies_the_rules_once_in_its_batch_and_a_reimport_adds_nothing(ledger) -> None:
    with connect(ledger) as conn:
        before = _state(conn)
        saved = import_normalized_rows(conn, _FEB, source_name="Chase")
        after = _state(conn)
        parent, halves = _split_of(conn, "CLOUD HOSTING GRID SERVICES")
        fiber = conn.execute("SELECT use_type, category_source FROM transactions WHERE description LIKE '%FIBER%'").fetchone()
        batch = conn.execute("SELECT op, rows_changed FROM ledger_batches WHERE id = ?", (saved.batch_ids[0],)).fetchone()
        again = import_normalized_rows(conn, _FEB, source_name="Chase")
        final = _state(conn)

    assert saved.rule_effects == _FEB_EFFECTS
    assert (parent["is_active"], parent["inactive_reason"]) == (0, "split_parent")
    assert [(h["use_type"], h["amount_cents"], h["is_active"]) for h in halves] == [
        ("Business", -22500, 1), ("Personal", -22500, 1),
    ]
    assert tuple(fiber) == ("Personal", "ruling")
    assert after == {**before, "rows": before["rows"] + 3, "halves": before["halves"] + 2,
                     "applications": before["applications"] + 2, "split_parents": before["split_parents"] + 1}
    # One ledger batch: the three rows (the split one in its final state), its two halves and both applications.
    assert len(saved.batch_ids) == 1 and tuple(batch) == ("import.csv", 7)
    # The same rows again: duplicates (the split row dedupes though inactive), no second split.
    assert (again.inserted, again.skipped_duplicates, again.rule_effects, again.batch_ids) == (0, 3, None, [])
    assert final == after


def test_undoing_the_import_removes_its_rows_halves_and_applications_and_a_reimport_splits_once(ledger) -> None:
    with connect(ledger) as conn:
        before = _state(conn)
        saved = import_normalized_rows(conn, _FEB, source_name="Chase")
        undone = undo_batch(conn, saved.batch_ids[0], commit=True, reason="undo the import")
        restored = _state(conn)
        orphans = conn.execute(
            "SELECT COUNT(*) FROM transactions c LEFT JOIN transactions p ON p.id = c.parent_transaction_id "
            "WHERE c.parent_transaction_id IS NOT NULL AND p.id IS NULL"
        ).fetchone()[0]
        stray = conn.execute(
            "SELECT COUNT(*) FROM ruling_applications a LEFT JOIN transactions t ON t.id = a.txn_id WHERE t.id IS NULL"
        ).fetchone()[0]
        again = import_normalized_rows(conn, _FEB, source_name="Chase")
        reimported = _state(conn)

    assert undone["saved"] is True and restored == before
    assert (orphans, stray) == (0, 0)
    assert again.inserted == 3 and again.rule_effects["count"] == 2
    assert reimported == {**before, "rows": before["rows"] + 3, "halves": before["halves"] + 2,
                          "applications": before["applications"] + 2, "split_parents": before["split_parents"] + 1}


def test_rows_waiting_from_before_stay_waiting_and_apply_still_reports_them(ledger) -> None:
    with connect(ledger) as conn:
        # A row saved before imports applied the rules (no application), as an older import left it.
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source, is_active) "
            "VALUES ('legacy', '2025-01-20', 'CLOUD HOSTING GRID SERVICES', -9000, 'csv_import', 1)"
        )
        conn.commit()
        imported = import_normalized_rows(conn, _FEB, source_name="Chase")
        legacy = conn.execute("SELECT is_active, split_group_id FROM transactions WHERE id = 'legacy'").fetchone()
        other_year = rulings.preview_rulings(conn, 2026)
        preview = rulings.preview_rulings(conn, 2025)

    assert imported.rule_effects["count"] == 2  # the import's own rows only
    assert tuple(legacy) == (1, None)  # the import did not sweep it in
    # It still waits: a preview of another year names it, and its own year's apply takes it.
    assert other_year["not_applied"]["count"] == 1
    assert other_year["not_applied"]["transactions"] == [
        {"date": "2025-01-20", "description": "CLOUD HOSTING GRID SERVICES", "amount": -90.0},
    ]
    assert [a["txn_id"] for a in preview["would_apply"]] == ["legacy"]


def test_a_row_two_rules_disagree_on_is_saved_unchanged_and_named(ledger) -> None:
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="cafe business", description_contains=["CORNER CAFE"], use_type="Business", commit=True)
        rulings_add(label="cafe personal", description_contains=["CORNER CAFE"], use_type="Personal", commit=True)
    with connect(ledger) as conn:
        preview = import_normalized_rows(conn, _FEB, source_name="Chase", dry_run=True)
        saved = import_normalized_rows(conn, _FEB, source_name="Chase")
        cafe = conn.execute("SELECT is_active, use_type FROM transactions WHERE description = 'CORNER CAFE'").fetchone()

    conflict = {
        "date": "2025-02-18", "description": "CORNER CAFE", "amount": -8.5,
        "rules": ["Count payments containing \u201cCORNER CAFE\u201d as business",
                  "Count payments containing \u201cCORNER CAFE\u201d as personal"],
    }
    assert saved.inserted == 3 and tuple(cafe) == (1, None)
    assert preview.rule_effects["conflicts"] == saved.rule_effects["conflicts"]
    assert sorted(saved.rule_effects["conflicts"][0]["rules"]) == conflict["rules"]
    assert saved.rule_effects["count"] == 2
    words = rulings.rule_effects_in_words(saved.rule_effects, saved=True)
    assert "CORNER CAFE on 2025-02-18 (-$8.50) matches rules of yours that disagree" in words
    assert words.endswith("so it was saved as is.")


def test_a_rule_applies_by_the_row_date_inside_its_effective_window(ledger) -> None:
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="cafe from march", description_contains=["CORNER CAFE"], use_type="Business",
                    effective_from="2025-03-01", commit=True)
    with connect(ledger) as conn:
        report = import_normalized_rows(
            conn, _rows(("2025-02-28", "CORNER CAFE", "-3.00"), ("2025-03-01", "CORNER CAFE", "-4.00")),
            source_name="Chase",
        )
        used = dict(conn.execute("SELECT date, use_type FROM transactions WHERE description = 'CORNER CAFE'").fetchall())

    assert report.rule_effects["count"] == 1
    assert used == {"2025-02-28": None, "2025-03-01": "Business"}


def test_a_reviewed_user_edit_is_not_changed_by_a_rule(ledger) -> None:
    with connect(ledger) as conn:
        applied = rulings.RulesOnImport(conn)
        applied.add({"id": "r1", "date": "2025-02-14", "description": "CLOUD HOSTING GRID SERVICES",
                     "amount_cents": -100, "is_reviewed": 1, "category_source": "user"})
        assert applied.effects() is None


def test_a_hand_added_transaction_is_split_in_its_own_batch_and_undone_with_it(ledger) -> None:
    from finance_cli.commands.txn import handle_add

    def add(dry_run: bool = False) -> dict:
        args = Namespace(date="2025-03-14", description="CLOUD HOSTING GRID SERVICES", amount="-450.00",
                         category=None, idempotency_key=None, dry_run=dry_run, account_id=None)
        with connect(ledger) as conn:
            return handle_add(args, conn)

    before = _dump(ledger)
    preview = add(dry_run=True)
    assert _dump(ledger) == before
    added = add()
    with connect(ledger) as conn:
        parent, halves = _split_of(conn, "CLOUD HOSTING GRID SERVICES")
        undo_batch(conn, added["data"]["batch_ids"][0], commit=True, reason="undo the add")
        left = conn.execute("SELECT COUNT(*) FROM transactions WHERE date = '2025-03-14'").fetchone()[0]

    assert preview["data"]["would_apply_rules"] == 1 and preview["data"]["rule_effects"]["count"] == 1
    assert added["data"]["rules_applied"] == 1
    assert added["cli_report"].splitlines()[1] == (
        f"Your rules: 1 added transaction was split 50% business / 50% personal by your rule \u201c{_GRID}\u201d."
    )
    assert parent["inactive_reason"] == "split_parent" and [h["amount_cents"] for h in halves] == [-22500, -22500]
    assert left == 0


# --- Statements ------------------------------------------------------------------------------------------------------

def _statement() -> ExtractResult:
    return ExtractResult(
        transactions=[
            {"date": "2025-02-14", "description": "CLOUD HOSTING GRID SERVICES", "amount_cents": -45000,
             "card_ending": "7070", "source": "Chase"},
            {"date": "2025-02-18", "description": "CORNER CAFE", "amount_cents": -850, "card_ending": "7070",
             "source": "Chase"},
        ],
        statement_total_cents=-45850,
        extracted_total_cents=-45850,
        reconciled=True,
        warnings=[],
        statement_account_type="credit_card",
        opening_balance_cents=0,
        new_balance_cents=45850,
        total_charges_cents=45850,
        total_payments_cents=0,
    )


def test_a_statement_import_applies_the_rules_and_keeps_its_totals(ledger, tmp_path) -> None:
    pdf = tmp_path / "feb.pdf"
    pdf.write_bytes(b"february statement")
    with connect(ledger) as conn:
        preview = import_extracted_statement(conn, _statement(), pdf, "ai:test", dry_run=True, content_text="feb")
        saved = import_extracted_statement(conn, _statement(), pdf, "ai:test", content_text="feb")
        batch = dict(conn.execute(
            "SELECT extracted_total_cents, statement_total_cents, imported_count, reconcile_status FROM import_batches"
        ).fetchone())
        tieout = compute_statement_tieout(conn, year=2025)["data"]["statements"]
        again = import_extracted_statement(conn, _statement(), pdf, "ai:test", content_text="feb")
        state = _state(conn)
        undo_batch(conn, saved["batch_ids"][0], commit=True, reason="undo the statement")
        undone = _state(conn)
        imported_again = import_extracted_statement(conn, _statement(), pdf, "ai:test", content_text="feb")
        reimported = _state(conn)

    assert preview["rule_effects"] == saved["rule_effects"] and saved["rule_effects"]["count"] == 1
    assert preview["rules_signature"] == saved["rules_signature"]
    assert [row.get("rule_effect") for row in preview["preview_rows"]] == ["split 50% business / 50% personal", None]
    # The statement's own totals are what the statement printed: the split changes no import-batch figure.
    assert batch == {"extracted_total_cents": -45850, "statement_total_cents": -45850, "imported_count": 2,
                     "reconcile_status": "matched"}
    # The tie-out still sums the statement's own rows: the split row once, at its full amount, and no half.
    assert [(t["status"], t["net_cents"], t["debits_delta_cents"]) for t in tieout] == [("matched", -45850, 0)]
    assert again["already_imported"] is True
    assert undone["halves"] == state["halves"] - 2 and undone["rows"] == state["rows"] - 2
    assert imported_again["inserted"] == 2 and imported_again["rule_effects"]["count"] == 1
    assert reimported == state


def _fake_extractor(monkeypatch) -> None:
    class _Extractor:
        name = "ai"

        def extract(self, _path, _options):
            return ExtractorOutput(
                result=_statement(),
                meta=ExtractorMeta(backend="ai", bank_parser_label="ai:test", provider="openai", model_version="test",
                                   reconcile_status="matched"),
            )

    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _Extractor())


def _cli(args: list[str], capsys) -> tuple[int, dict]:
    code = main(args)
    return code, json.loads(capsys.readouterr().out)


def test_a_statement_commit_saves_nothing_when_the_rules_changed_since_its_preview(ledger, tmp_path, monkeypatch, capsys):
    _fake_extractor(monkeypatch)
    pdf = tmp_path / "feb.pdf"
    pdf.write_bytes(b"february statement")
    statement = ["ingest", "statement", "--file", str(pdf), "--backend", "ai"]
    code, preview = _cli(statement, capsys)
    assert code == 0 and preview["data"]["would_apply_rules"] == 1
    assert preview["data"]["approval_card"]["your_rules"] == (
        f"1 of these transactions will be split 50% business / 50% personal by your rule \u201c{_GRID}\u201d."
    )
    assert any("split 50% business" in row for row in preview["data"]["approval_card"]["rows_to_save"])

    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="cafe business", description_contains=["CORNER CAFE"], use_type="Business", commit=True)
    before = _dump(ledger, skip=_TELEMETRY)
    code, refused = _cli([*statement, "--commit", "--expect-plan", preview["data"]["plan_hash"], "--reason", "feb"],
                         capsys)
    assert code == 1 and "Not saved: your rules would now change this statement's" in refused["error"]
    with connect(ledger) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE date LIKE '2025-02%'").fetchone()[0] == 0
    assert _dump(ledger, skip=_TELEMETRY) == before  # nothing but the failed command's own error record

    code, fresh = _cli(statement, capsys)
    assert fresh["data"]["would_apply_rules"] == 2
    code, saved = _cli([*statement, "--commit", "--expect-plan", fresh["data"]["plan_hash"], "--reason", "feb"], capsys)
    assert code == 0 and saved["data"]["rules_applied"] == 2 and saved["data"]["rule_effects"] == fresh["data"]["rule_effects"]


# --- Bank sync ---------------------------------------------------------------------------------------------------------

def _sync_page(added=(), modified=(), removed=(), cursor="c1") -> dict:
    def tx(txn_id, name, amount, pending_id=None, day="2025-03-14"):
        return {"transaction_id": txn_id, "account_id": "plaid_acct_1", "date": day, "amount": amount,
                "name": name, "merchant_name": name, "pending": False, "pending_transaction_id": pending_id,
                "personal_finance_category": None}

    return {
        "added": [tx(*row) for row in added], "modified": [tx(*row) for row in modified],
        "removed": [{"transaction_id": txn_id} for txn_id in removed],
        "accounts": [{"account_id": "plaid_acct_1", "name": "Checking", "type": "depository", "subtype": "checking",
                      "mask": "1234"}],
        "next_cursor": cursor, "has_more": False,
    }


@pytest.fixture
def bank(ledger, monkeypatch):
    from finance_cli import plaid_client

    monkeypatch.setattr(plaid_client, "config_status", lambda: plaid_client.PlaidConfigStatus(
        configured=True, has_sdk=True, missing_env=[], env="sandbox"))
    monkeypatch.setattr(plaid_client, "_get_access_token_for_item", lambda item, region_name=None, **kw: "token")
    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", lambda: object())
    pages: list[dict] = []
    monkeypatch.setattr(plaid_client, "_fetch_sync_page",
                        lambda client, token, cursor, days, conn=None, item_id=None: pages.pop(0))
    with connect(ledger) as conn:
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, access_token_ref, status, consented_products)"
            " VALUES ('row-1', 'item_1', 'Test Bank', 'ref', 'active', '[\"transactions\"]')"
        )
        conn.commit()

    def sync(page: dict, *, dry_run: bool = False) -> dict:
        pages.append(page)
        with connect(ledger) as conn:
            return plaid_client.run_sync(conn, force_refresh=True, dry_run=dry_run)

    return sync


def test_a_bank_sync_previews_then_splits_each_new_row_once(ledger, bank) -> None:
    from finance_cli.commands.plaid_cmd import _sync_cli_report

    page = _sync_page(added=[("p1", "CLOUD HOSTING GRID SERVICES", 450.0), ("p2", "CORNER CAFE", 8.5)])
    before = _dump(ledger)
    preview = bank(dict(page), dry_run=True)
    assert _dump(ledger) == before
    synced = bank(dict(page))
    again = bank(_sync_page(cursor="c2"))
    with connect(ledger) as conn:
        parent, halves = _split_of(conn, "CLOUD HOSTING GRID SERVICES")
        undo_batch(conn, synced["batch_ids"][0], commit=True, reason="undo the rules on the sync")
        whole = conn.execute("SELECT is_active, inactive_reason FROM transactions WHERE id = ?", (parent["id"],)).fetchone()
        kept = conn.execute("SELECT COUNT(*) FROM transactions WHERE plaid_txn_id IN ('p1', 'p2')").fetchone()[0]

    assert preview["would_apply_rules"] == 1 and preview["rule_effects"]["count"] == 1
    assert synced["rules_applied"] == 1 and synced["rule_effects"] == preview["rule_effects"]
    assert parent["inactive_reason"] == "split_parent" and [h["amount_cents"] for h in halves] == [-22500, -22500]
    assert again["added"] == 0 and again["rule_effects"] is None
    assert "Your rules: 1 synced transaction was split 50% business / 50% personal" in _sync_cli_report(synced)
    # Undoing the sync's rule batch leaves the bank's rows, whole again.
    assert tuple(whole) == (1, None) and kept == 2


def _march(conn) -> tuple[list[tuple], int]:
    """The synced account's March as the user sees it: its counted rows (date, description, cents, business or
    personal) and their sum."""
    rows = [tuple(r) for r in conn.execute(
        """SELECT t.date, t.description, t.amount_cents, t.use_type FROM transactions t
             JOIN accounts a ON a.id = t.account_id
            WHERE a.plaid_account_id = 'plaid_acct_1' AND t.is_active = 1 AND t.date BETWEEN '2025-03-01' AND '2025-03-31'
            ORDER BY t.date, t.description, t.use_type""")]
    return rows, sum(row[2] for row in rows)


_HOSTING = "CLOUD HOSTING GRID SERVICES"


def test_a_split_row_the_bank_corrects_shows_the_corrected_halves(ledger, bank) -> None:
    bank(_sync_page(added=[("p1", _HOSTING, 450.0)]))
    bank(_sync_page(modified=[("p1", _HOSTING, 460.0, None, "2025-03-15")], cursor="c2"))
    with connect(ledger) as conn:
        assert _march(conn) == (
            [("2025-03-15", _HOSTING, -23000, "Business"), ("2025-03-15", _HOSTING, -23000, "Personal")], -46000)


def test_a_split_pending_row_posts_once_and_its_halves_follow_the_bank(ledger, bank) -> None:
    bank(_sync_page(added=[("pend1", _HOSTING, 450.0)]))
    # Pending -> posted under a new id and a new amount: one charge, split once, at the posted amount.
    posted = bank(_sync_page(added=[("post1", _HOSTING, 460.0, "pend1")], removed=["pend1"], cursor="c2"))
    assert posted["rule_effects"] is None  # nothing new was added
    halves = [("2025-03-14", _HOSTING, -23000, "Business"), ("2025-03-14", _HOSTING, -23000, "Personal")]
    with connect(ledger) as conn:
        assert _march(conn) == (halves, -46000)
    # The bank removes the charge: nothing of it counts. Sent again, it counts again, once.
    bank(_sync_page(removed=["post1"], cursor="c3"))
    with connect(ledger) as conn:
        assert _march(conn) == ([], 0)
    bank(_sync_page(modified=[("post1", _HOSTING, 460.0)], cursor="c4"))
    with connect(ledger) as conn:
        assert _march(conn) == (halves, -46000)


def test_a_split_pending_row_the_bank_replaces_without_a_link_counts_once(ledger, bank) -> None:
    bank(_sync_page(added=[("pend1", _HOSTING, 450.0)]))
    bank(_sync_page(added=[("post1", _HOSTING, 450.0)], removed=["pend1"], cursor="c2"))
    with connect(ledger) as conn:
        assert _march(conn) == (
            [("2025-03-14", _HOSTING, -22500, "Business"), ("2025-03-14", _HOSTING, -22500, "Personal")], -45000)


def test_a_rule_applies_to_synced_investment_rows_it_matches_and_never_to_payments(ledger, bank, monkeypatch) -> None:
    """The engine's candidates are every active non-payment row, investment accounts included: an advisory fee a
    rule names is counted as business at sync, a buy (a transfer) is left alone."""
    from finance_cli import plaid_client
    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="advisory fee", description_contains=["ADVISORY FEE"], use_type="Business", commit=True)
    with connect(ledger) as conn:
        conn.execute("UPDATE plaid_items SET consented_products = '[\"transactions\", \"investments\"]'")
        conn.commit()
    account = {"account_id": "inv_acct_1", "name": "Brokerage", "type": "investment", "subtype": "brokerage"}
    monkeypatch.setattr(plaid_client, "_fetch_investment_transactions", lambda *a, **k: {
        "accounts": {"inv_acct_1": account}, "securities": {},
        "investment_transactions": [
            {"investment_transaction_id": "inv_fee", "account_id": "inv_acct_1", "date": "2025-03-01",
             "amount": 25.0, "type": "fee", "subtype": "account fee", "name": "Advisory fee"},
            {"investment_transaction_id": "inv_buy", "account_id": "inv_acct_1", "date": "2025-03-01",
             "amount": 10.0, "type": "buy", "subtype": "buy", "name": "Advisory fee fund"},
        ],
        "total": 2,
    })
    synced = bank(_sync_page())
    with connect(ledger) as conn:
        used = dict(conn.execute(
            "SELECT plaid_txn_id, use_type FROM transactions WHERE plaid_txn_id IN ('inv_fee', 'inv_buy')").fetchall())
    assert synced["rules_applied"] == 1 and synced["rule_effects"]["rules"][0]["effect"] == "counted as business"
    assert used == {"inv_fee": "Business", "inv_buy": None}


# --- Stripe sync ---------------------------------------------------------------------------------------------------------

def test_a_stripe_sync_applies_the_rules_to_the_rows_it_adds_once_and_undoes_with_its_batch(ledger, monkeypatch) -> None:
    from types import SimpleNamespace

    from finance_cli import stripe_client
    from finance_cli.mcp_server import rulings_add

    with connect(ledger) as conn:
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat_bank_fees', 'Bank Fees')")
        conn.commit()
    with _approved():
        rulings_add(label="stripe fees", description_contains=["STRIPE FEE"], category="Bank Fees", use_type="Business",
                    commit=True)
    charge = {"id": "txn_charge_1", "created": 1_738_368_000, "currency": "usd", "reporting_category": "charge",
              "type": "charge", "amount": 10_000, "fee": 329, "description": "Course sale", "source": {"id": "ch_1"}}
    fake = SimpleNamespace(
        api_key=None,
        BalanceTransaction=SimpleNamespace(list=lambda **_k: {"data": [charge], "has_more": False}),
        Account=SimpleNamespace(retrieve=lambda: {"id": "acct_1", "business_profile": {"name": "Acme LLC"}}),
        Balance=SimpleNamespace(retrieve=lambda: {"available": [], "pending": []}),
    )
    monkeypatch.setenv("STRIPE_API_KEY", "sk_test_123")
    monkeypatch.setattr(stripe_client, "_has_stripe_sdk", lambda: True)
    monkeypatch.setattr(stripe_client, "_import_stripe", lambda: fake)

    def fee_category(conn) -> list[tuple]:
        return [tuple(r) for r in conn.execute(
            """SELECT t.description, t.amount_cents, c.name FROM transactions t JOIN categories c ON c.id = t.category_id
                WHERE t.source = 'stripe' AND t.is_active = 1 ORDER BY t.amount_cents""")]

    with connect(ledger) as conn:
        synced = stripe_client.run_sync(conn)
        after = fee_category(conn)
        again = stripe_client.run_sync(conn, force=True)
        undo_batch(conn, synced["batch_ids"][0], commit=True, reason="undo the rules on the sync")
        undone = fee_category(conn)

    assert synced["rules_applied"] == 1
    assert [(item["effect"], item["rows"]) for item in synced["rule_effects"]["rules"]] == [
        ("counted as business and put in Bank Fees", 1)]
    assert after == [("Course sale (Stripe fee)", -329, "Bank Fees"), ("Course sale", 10_000, "Income: Business")]
    assert again["rules_applied"] == 0 and again["rule_effects"] is None and again["batch_ids"] == []
    # Undoing the sync's rule batch gives the fee back the category the sync gave it.
    assert undone == [("Course sale (Stripe fee)", -329, "Cost of Goods Sold"), ("Course sale", 10_000, "Income: Business")]


# --- A chat CSV import saves exactly the card it showed -------------------------------------------------------------------

_CHASE_CSV = (
    "Details,Posting Date,Description,Amount,Type,Balance,Check or Slip #\n"
    "DEBIT,02/14/2025,CLOUD HOSTING GRID SERVICES,-450.00,DEBIT_CARD,1000.00,,\n"
    "DEBIT,02/18/2025,CORNER CAFE,-8.50,DEBIT_CARD,991.50,,\n"
)


def test_a_bound_csv_commit_saves_nothing_when_the_rules_changed_since_its_preview(ledger, tmp_path, capsys) -> None:
    csv_path = tmp_path / "Chase7070_Activity.CSV"
    csv_path.write_text(_CHASE_CSV, encoding="utf-8")
    command = ["ingest", "csv", "--file", str(csv_path), "--institution", "chase_checking"]
    code, preview = _cli(command, capsys)
    assert code == 0 and preview["data"]["approval_card"]["your_rules"] == (
        f"1 of these transactions will be split 50% business / 50% personal by your rule \u201c{_GRID}\u201d."
    )

    from finance_cli.mcp_server import rulings_add

    with _approved():
        rulings_add(label="cafe business", description_contains=["CORNER CAFE"], use_type="Business", commit=True)
    before = _dump(ledger, skip=_TELEMETRY)
    code, refused = _cli([*command, "--commit", "--expect-plan", preview["data"]["plan_hash"]], capsys)
    assert code == 1 and refused["error"].startswith(
        "[plan_mismatch] Not saved: your rules would now change this file's new transactions differently")
    assert _dump(ledger, skip=_TELEMETRY) == before

    code, fresh = _cli(command, capsys)
    code, saved = _cli([*command, "--commit", "--expect-plan", fresh["data"]["plan_hash"]], capsys)
    assert code == 0 and saved["data"]["rules_applied"] == 2
    assert saved["data"]["rule_effects"] == fresh["data"]["rule_effects"]
