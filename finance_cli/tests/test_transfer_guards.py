"""Transfer invariants (L8): a transfer-linked row never becomes income or Business by accident."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database

PAYMENTS = "Payments & Transfers"


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type) "
            "VALUES ('acct-1', 'Test Bank', 'Checking', 'checking')"
        )
        _category(conn, PAYMENTS)
        _category(conn, "Client Revenue", is_income=1)
        _category(conn, "Dining")
        conn.commit()
    return path


def _category(conn, name: str, *, is_income: int = 0) -> str:
    conn.execute(
        "INSERT OR IGNORE INTO categories (id, name, is_income, is_system) VALUES (?, ?, ?, 0)",
        (f"cat-{name.lower().replace(' ', '-').replace('&', 'and')}", name, is_income),
    )
    return str(conn.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()["id"])


def _txn(
    conn,
    txn_id: str,
    *,
    amount_cents: int,
    category: str | None = None,
    is_payment: int = 0,
    use_type: str | None = None,
    category_source: str | None = None,
) -> None:
    category_id = _category(conn, category) if category else None
    conn.execute(
        """
        INSERT INTO transactions (
            id, date, description, amount_cents, category_id, category_source, use_type,
            is_payment, account_id, source
        ) VALUES (?, '2025-03-01', 'XFER', ?, ?, ?, ?, ?, 'acct-1', 'manual')
        """,
        (txn_id, amount_cents, category_id, category_source, use_type, is_payment),
    )


def _link_pair(conn) -> None:
    """A matched own-account sweep: both legs are_payment=1 in Payments & Transfers."""
    _txn(conn, "leg-a", amount_cents=-500_00, category=PAYMENTS, is_payment=1, category_source="keyword_rule")
    _txn(conn, "leg-b", amount_cents=500_00, category=PAYMENTS, is_payment=1, category_source="keyword_rule")
    conn.execute(
        """
        INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents)
        VALUES ('link-1', 'own_account', 'matched', 'leg-a', 'leg-b', 50000)
        """
    )


@pytest.fixture()
def linked(db_path: Path) -> Path:
    with connect(db_path) as conn:
        _link_pair(conn)
        conn.commit()
    return db_path


def _state(db_path: Path, txn_id: str) -> dict:
    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT t.use_type, t.is_payment, t.category_source, c.name AS category
              FROM transactions t LEFT JOIN categories c ON c.id = t.category_id
             WHERE t.id = ?
            """,
            (txn_id,),
        ).fetchone()
    return dict(row)


def _batches(db_path: Path) -> list[dict]:
    with connect(db_path) as conn:
        return [dict(r) for r in conn.execute("SELECT op, reason, actor FROM ledger_batches ORDER BY created_at")]


def _refused(argv: list[str], capsys) -> str:
    code = main(argv)
    out = capsys.readouterr().out
    assert code != 0, out
    return out


def _ok(argv: list[str], capsys) -> dict:
    code = main(argv)
    out = capsys.readouterr().out
    assert code == 0, out
    return json.loads(out)


def _assert_fix_text(out: str) -> None:
    assert "txn transfers unlink link-1 --commit" in out
    assert "--allow-transfer --reason" in out


UNTOUCHED = {"use_type": None, "is_payment": 1, "category_source": "keyword_rule", "category": PAYMENTS}


# -- set-use-type ---------------------------------------------------------------------------------


def test_set_use_type_business_on_linked_leg_refused_then_allowed(linked: Path, capsys) -> None:
    argv = ["txn", "set-use-type", "--ids", "leg-a", "--use-type", "Business", "--reason", "r", "--commit"]
    _assert_fix_text(_refused(argv, capsys))
    assert _state(linked, "leg-a") == UNTOUCHED
    assert _batches(linked) == []

    allowed = [*argv, "--allow-transfer"]
    data = _ok(allowed, capsys)["data"]
    assert data["batch_id"]
    assert _state(linked, "leg-a")["use_type"] == "Business"
    assert _state(linked, "leg-a")["is_payment"] == 1
    assert [(b["op"], b["reason"]) for b in _batches(linked)] == [("txn.set-use-type", "r")]


def test_set_use_type_allow_transfer_requires_reason(linked: Path, capsys) -> None:
    out = _refused(["txn", "set-use-type", "--ids", "leg-a", "--use-type", "Business", "--allow-transfer"], capsys)
    assert "--reason" in out
    assert _state(linked, "leg-a") == UNTOUCHED


# -- bulk categorize ------------------------------------------------------------------------------


def test_bulk_categorize_income_on_linked_leg_refused_then_allowed(linked: Path, capsys) -> None:
    argv = ["txn", "categorize", "--ids", "leg-a,leg-b", "--category", "Client Revenue", "--commit"]
    _assert_fix_text(_refused(argv, capsys))
    assert _state(linked, "leg-a") == UNTOUCHED and _state(linked, "leg-b") == UNTOUCHED

    # --allow-transfer alone is not enough; the reason is mandatory.
    assert "--reason" in _refused([*argv, "--allow-transfer"], capsys)

    data = _ok([*argv, "--allow-transfer", "--reason", "client paid via sweep"], capsys)["data"]
    assert data["batch_id"]
    for txn_id in ("leg-a", "leg-b"):
        state = _state(linked, txn_id)
        assert state["category"] == "Client Revenue"
        assert state["is_payment"] == 1  # a linked leg never loses is_payment
    assert [(b["op"], b["reason"]) for b in _batches(linked)] == [("txn.categorize", "client paid via sweep")]


def test_bulk_categorize_business_use_type_on_linked_leg_refused(linked: Path, capsys) -> None:
    argv = ["txn", "categorize", "--ids", "leg-a", "--use-type", "Business", "--commit"]
    _assert_fix_text(_refused(argv, capsys))
    assert _state(linked, "leg-a") == UNTOUCHED


# -- single-id categorize -------------------------------------------------------------------------


def test_single_id_categorize_income_refused_then_allowed_and_recorded(linked: Path, capsys) -> None:
    argv = ["txn", "categorize", "leg-a", "--category", "Client Revenue"]
    _assert_fix_text(_refused(argv, capsys))
    assert _state(linked, "leg-a") == UNTOUCHED
    assert _batches(linked) == []

    _refused([*argv, "--allow-transfer"], capsys)  # reason required
    _ok([*argv, "--allow-transfer", "--reason", "sweep was a client payment"], capsys)

    state = _state(linked, "leg-a")
    assert (state["category"], state["is_payment"], state["category_source"]) == ("Client Revenue", 1, "user")
    assert [(b["op"], b["reason"]) for b in _batches(linked)] == [("txn.categorize", "sweep was a client payment")]


def test_single_id_categorize_business_refused_then_allowed(linked: Path, capsys) -> None:
    argv = ["txn", "categorize", "leg-a", "--use-type", "Business"]
    _assert_fix_text(_refused(argv, capsys))
    assert _state(linked, "leg-a") == UNTOUCHED

    _ok([*argv, "--allow-transfer", "--reason", "business sweep"], capsys)
    assert _state(linked, "leg-a")["use_type"] == "Business"
    assert [b["reason"] for b in _batches(linked)] == ["business sweep"]


def test_single_id_categorize_dry_run_on_linked_leg_writes_nothing(linked: Path, capsys) -> None:
    data = _ok(["txn", "categorize", "leg-a", "--category", "Dining", "--dry-run"], capsys)["data"]
    assert data["dry_run"] is True
    assert [s["why"] for s in data["skipped"]] == ["transfer_link"]
    assert _state(linked, "leg-a") == UNTOUCHED
    assert _batches(linked) == []


def test_single_id_categorize_unlinked_row_is_unchanged_behavior(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "plain", amount_cents=-12_00)
        conn.commit()
    _ok(["txn", "categorize", "plain", "--category", "Client Revenue"], capsys)
    assert _state(db_path, "plain")["category"] == "Client Revenue"
    assert _batches(db_path) == []


# -- recategorize away from Payments & Transfers --------------------------------------------------


@pytest.mark.parametrize("single", [True, False])
def test_recategorize_linked_leg_away_from_payments_refused(linked: Path, capsys, single: bool) -> None:
    if single:
        argv = ["txn", "categorize", "leg-a", "--category", "Dining"]
    else:
        argv = ["txn", "categorize", "--ids", "leg-a", "--category", "Dining", "--commit"]
    _assert_fix_text(_refused(argv, capsys))
    assert _state(linked, "leg-a") == UNTOUCHED


@pytest.mark.parametrize("single", [True, False])
def test_recategorize_linked_leg_with_allow_transfer_never_clears_is_payment(
    linked: Path, capsys, single: bool
) -> None:
    if single:
        argv = ["txn", "categorize", "leg-a", "--category", "Dining"]
    else:
        argv = ["txn", "categorize", "--ids", "leg-a", "--category", "Dining", "--commit"]
    _ok([*argv, "--allow-transfer", "--reason", "mis-detected sweep"], capsys)

    state = _state(linked, "leg-a")
    assert state["category"] == "Dining"
    assert state["is_payment"] == 1
    with connect(linked) as conn:
        assert conn.execute("SELECT status FROM transfer_links WHERE id = 'link-1'").fetchone()["status"] == "matched"


def test_recategorize_linked_leg_within_payments_is_allowed(linked: Path, capsys) -> None:
    _ok(["txn", "categorize", "leg-a", "--category", PAYMENTS], capsys)
    assert _state(linked, "leg-a")["is_payment"] == 1


def test_unlinked_payment_recategorize_still_clears_is_payment(db_path: Path, capsys) -> None:
    # Only a *matched link* pins is_payment; a bare is_payment row keeps today's behavior.
    with connect(db_path) as conn:
        _txn(conn, "bare", amount_cents=-9_00, category=PAYMENTS, is_payment=1)
        conn.commit()
    _ok(["txn", "categorize", "bare", "--category", "Dining"], capsys)
    assert _state(db_path, "bare")["is_payment"] == 0


def test_review_status_link_does_not_guard(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "a", amount_cents=-500_00)
        _txn(conn, "b", amount_cents=500_00)
        conn.execute(
            "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents) "
            "VALUES ('link-r', 'own_account', 'review', 'a', 'b', 50000)"
        )
        conn.commit()
    _ok(["txn", "set-use-type", "--ids", "a", "--use-type", "Business", "--reason", "r", "--commit"], capsys)
    assert _state(db_path, "a")["use_type"] == "Business"


# -- cat classify-use-type ------------------------------------------------------------------------


def test_classify_use_type_skips_payments_and_matched_links(db_path: Path, capsys) -> None:
    (db_path.parent / "rules.yaml").write_text(
        'category_overrides:\n  - categories: ["Client Revenue"]\n    force_use_type: Business\n    note: "test"\n',
        encoding="utf-8",
    )
    with connect(db_path) as conn:
        _txn(conn, "control", amount_cents=100_00, category="Client Revenue", category_source="plaid")
        _txn(conn, "payment", amount_cents=100_00, category="Client Revenue", category_source="plaid", is_payment=1)
        _txn(conn, "linked-a", amount_cents=-100_00, category="Client Revenue", category_source="plaid")
        _txn(conn, "linked-b", amount_cents=100_00, category="Client Revenue", category_source="plaid")
        conn.execute(
            "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents) "
            "VALUES ('link-1', 'own_account', 'matched', 'linked-a', 'linked-b', 10000)"
        )
        conn.commit()

    preview = _ok(["cat", "classify-use-type"], capsys)["data"]
    assert preview["candidate_updates"] == 1 and preview["scanned_null_use_type"] == 1

    data = _ok(["cat", "classify-use-type", "--commit"], capsys)["data"]
    assert data["updated"] == 1
    assert _state(db_path, "control")["use_type"] == "Business"
    for txn_id in ("payment", "linked-a", "linked-b"):
        assert _state(db_path, txn_id)["use_type"] is None


def test_classify_use_type_ignores_review_links(db_path: Path, capsys) -> None:
    (db_path.parent / "rules.yaml").write_text(
        'category_overrides:\n  - categories: ["Client Revenue"]\n    force_use_type: Business\n    note: "test"\n',
        encoding="utf-8",
    )
    with connect(db_path) as conn:
        _txn(conn, "a", amount_cents=-100_00, category="Client Revenue", category_source="plaid")
        _txn(conn, "b", amount_cents=100_00, category="Client Revenue", category_source="plaid")
        conn.execute(
            "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents) "
            "VALUES ('link-r', 'own_account', 'review', 'a', 'b', 10000)"
        )
        conn.commit()
    assert _ok(["cat", "classify-use-type", "--commit"], capsys)["data"]["updated"] == 2
