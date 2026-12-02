from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database

ROW_COUNT = 173
ENVELOPE_KEYS = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type)
            VALUES ('acct-1', 'Test Bank', 'Checking', 'checking')
            """
        )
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
    description: str = "ACME SOFTWARE",
    amount_cents: int = -12_00,
    use_type: str | None = None,
    category: str | None = None,
    account_id: str | None = "acct-1",
    date: str = "2025-03-01",
    source: str = "manual",
    is_reviewed: int = 0,
    split_group_id: str | None = None,
    parent_transaction_id: str | None = None,
    is_active: int = 1,
) -> None:
    category_id = _category(conn, category) if category else None
    conn.execute(
        """
        INSERT INTO transactions (
            id, date, description, amount_cents, category_id, use_type, account_id, source,
            is_reviewed, split_group_id, parent_transaction_id, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            txn_id,
            date,
            description,
            amount_cents,
            category_id,
            use_type,
            account_id,
            source,
            is_reviewed,
            split_group_id,
            parent_transaction_id,
            is_active,
        ),
    )


def _seed_bulk(db_path: Path, count: int = ROW_COUNT) -> None:
    with connect(db_path) as conn:
        for index in range(count):
            _txn(
                conn,
                f"t{index:04d}",
                description=f"VENDOR {index}",
                amount_cents=-(100 + index),
                category="Software & Subscriptions",
            )
        conn.commit()


def _run(argv: list[str], capsys, *, expect_code: int = 0) -> dict:
    code = main(argv)
    out = capsys.readouterr().out
    assert code == expect_code, out
    return json.loads(out)


def _use_types(db_path: Path) -> dict[str, str | None]:
    with connect(db_path) as conn:
        return {str(r["id"]): r["use_type"] for r in conn.execute("SELECT id, use_type FROM transactions")}


def _batch_count(db_path: Path) -> int:
    with connect(db_path) as conn:
        return int(conn.execute("SELECT COUNT(*) AS n FROM ledger_batches").fetchone()["n"])


def _preview_173(capsys) -> dict:
    return _run(
        ["txn", "set-use-type", "--current", "NULL", "--use-type", "Business", "--reason", "user: software is business"],
        capsys,
    )


def test_preview_173_rows_writes_nothing_and_returns_canonical_envelope(db_path: Path, capsys) -> None:
    _seed_bulk(db_path)
    payload = _preview_173(capsys)

    data = payload["data"]
    assert ENVELOPE_KEYS <= set(data)
    assert data["dry_run"] is True
    assert data["op"] == "txn.set-use-type"
    assert data["matched"] == ROW_COUNT
    assert data["would_change"] == ROW_COUNT
    assert data["unchanged"] == 0
    assert data["skipped"] == []
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert data["plan_hash"].startswith("sha256:")
    assert data["by_group"] == [
        {
            "category": "Software & Subscriptions",
            "account_id": "acct-1",
            "rows": ROW_COUNT,
            "sum_cents": -sum(100 + i for i in range(ROW_COUNT)),
        }
    ]
    assert "--commit --expect-plan " + data["plan_hash"] in data["next"]
    assert payload["summary"]["total_transactions"] == ROW_COUNT
    assert all(value is None for value in _use_types(db_path).values())
    assert _batch_count(db_path) == 0


def test_preview_plan_hash_is_stable(db_path: Path, capsys) -> None:
    _seed_bulk(db_path)
    assert _preview_173(capsys)["data"]["plan_hash"] == _preview_173(capsys)["data"]["plan_hash"]


def test_commit_by_hash_then_undo_restores_all_rows(db_path: Path, capsys) -> None:
    _seed_bulk(db_path)
    plan_hash = _preview_173(capsys)["data"]["plan_hash"]

    committed = _run(
        [
            "txn", "set-use-type", "--current", "NULL", "--use-type", "Business",
            "--reason", "user: software is business", "--commit", "--expect-plan", plan_hash,
        ],
        capsys,
    )["data"]
    assert committed["dry_run"] is False
    assert committed["would_change"] == ROW_COUNT
    assert committed["plan_hash"] == plan_hash
    assert committed["batch_id"]
    assert committed["backup_path"]
    assert committed["next"] == f'finance_cli ledger undo {committed["batch_id"]} --commit --reason "..."'
    assert set(_use_types(db_path).values()) == {"Business"}

    with connect(db_path) as conn:
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
    assert batch["op"] == "txn.set-use-type"
    assert batch["reason"] == "user: software is business"
    assert batch["rows_changed"] == ROW_COUNT

    undone = _run(["ledger", "undo", committed["batch_id"], "--commit", "--reason", "user: changed mind"], capsys)
    assert undone["data"]["would_change"] == ROW_COUNT
    assert set(_use_types(db_path).values()) == {None}


def test_expect_rows_mismatch_aborts_without_writing(db_path: Path, capsys) -> None:
    _seed_bulk(db_path)
    code = main(
        [
            "txn", "set-use-type", "--current", "NULL", "--use-type", "Business",
            "--reason", "r", "--commit", "--expect-rows", "172",
        ]
    )
    assert code != 0
    assert "expected 172 rows" in capsys.readouterr().out
    assert set(_use_types(db_path).values()) == {None}
    assert _batch_count(db_path) == 0


def test_stale_plan_hash_aborts_without_writing(db_path: Path, capsys) -> None:
    _seed_bulk(db_path)
    plan_hash = _preview_173(capsys)["data"]["plan_hash"]
    with connect(db_path) as conn:
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE id = 't0000'")
        conn.commit()
    code = main(
        [
            "txn", "set-use-type", "--current", "NULL", "--use-type", "Business",
            "--reason", "r", "--commit", "--expect-plan", plan_hash,
        ]
    )
    assert code != 0
    assert "Nothing was saved" in capsys.readouterr().out
    assert _use_types(db_path)["t0000"] == "Personal"
    assert _batch_count(db_path) == 0


def test_commit_requires_reason_and_null_requires_reason(db_path: Path, capsys) -> None:
    _seed_bulk(db_path, 3)
    code = main(["txn", "set-use-type", "--current", "NULL", "--use-type", "Business", "--commit"])
    assert code != 0
    assert "--reason" in capsys.readouterr().out

    code = main(["txn", "set-use-type", "--ids", "t0000", "--use-type", "NULL"])
    assert code != 0
    assert "--reason" in capsys.readouterr().out
    assert set(_use_types(db_path).values()) == {None}


def test_personal_and_income_rows_are_accepted(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "expense", amount_cents=-50_00)
        _txn(conn, "income", amount_cents=900_00, category="Client Revenue")
        conn.commit()

    personal = _run(
        ["txn", "set-use-type", "--ids", "expense,income", "--use-type", "personal", "--reason", "user says personal", "--commit"],
        capsys,
    )["data"]
    assert personal["would_change"] == 2
    assert _use_types(db_path) == {"expense": "Personal", "income": "Personal"}

    business = _run(
        ["txn", "set-use-type", "--ids", "income", "--use-type", "Business", "--reason", "it is revenue", "--commit"],
        capsys,
    )["data"]
    assert business["would_change"] == 1
    assert _use_types(db_path)["income"] == "Business"


def test_unchanged_rows_are_counted_not_planned(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "a", use_type="Business")
        _txn(conn, "b")
        conn.commit()
    data = _run(["txn", "set-use-type", "--ids", "a,b", "--use-type", "Business", "--reason", "r"], capsys)["data"]
    assert (data["matched"], data["would_change"], data["unchanged"]) == (2, 1, 1)


def test_reviewed_rows_refused_without_flag(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "rev", is_reviewed=1)
        conn.commit()
    code = main(["txn", "set-use-type", "--ids", "rev", "--use-type", "Business", "--reason", "r"])
    assert code != 0
    assert "--include-reviewed" in capsys.readouterr().out

    data = _run(
        ["txn", "set-use-type", "--ids", "rev", "--use-type", "Business", "--reason", "r", "--include-reviewed", "--commit"],
        capsys,
    )["data"]
    assert data["would_change"] == 1
    assert _use_types(db_path)["rev"] == "Business"


def test_split_family_refused_without_flag(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "parent", split_group_id="grp-1", is_active=0)
        _txn(conn, "child-a", split_group_id="grp-1", parent_transaction_id="parent", amount_cents=-6_00)
        _txn(conn, "child-b", split_group_id="grp-1", parent_transaction_id="parent", amount_cents=-6_00)
        conn.commit()

    for selector in (["--ids", "parent"], ["--ids", "child-a"], ["--query", "ACME*", "--current", "NULL"]):
        code = main(["txn", "set-use-type", *selector, "--use-type", "Personal", "--reason", "r"])
        assert code != 0
        assert "--include-splits" in capsys.readouterr().out

    data = _run(
        ["txn", "set-use-type", "--ids", "parent,child-a,child-b", "--use-type", "Personal", "--reason", "r", "--include-splits", "--commit"],
        capsys,
    )["data"]
    assert data["would_change"] == 3
    assert set(_use_types(db_path).values()) == {"Personal"}


def test_transfer_linked_rows_skip_in_preview_and_refuse_on_commit(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "leg-a", amount_cents=-500_00)
        _txn(conn, "leg-b", amount_cents=500_00)
        _txn(conn, "plain", amount_cents=-5_00)
        conn.execute(
            """
            INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents)
            VALUES ('link-1', 'own_account', 'matched', 'leg-a', 'leg-b', 50000)
            """
        )
        conn.commit()

    data = _run(
        ["txn", "set-use-type", "--ids", "leg-a,leg-b,plain", "--use-type", "Business", "--reason", "r"],
        capsys,
    )["data"]
    assert data["matched"] == 3
    assert data["would_change"] == 1
    assert [(s["id"], s["why"], s["link_id"]) for s in data["skipped"]] == [
        ("leg-a", "transfer_link", "link-1"),
        ("leg-b", "transfer_link", "link-1"),
    ]
    assert "txn transfers unlink link-1 --commit" in data["skipped"][0]["fix"]
    assert "--allow-transfer --reason" in data["skipped"][0]["fix"]

    code = main(["txn", "set-use-type", "--ids", "leg-a,leg-b,plain", "--use-type", "Business", "--reason", "r", "--commit"])
    assert code != 0
    out = capsys.readouterr().out
    assert "--allow-transfer" in out and "txn transfers unlink link-1" in out
    assert set(_use_types(db_path).values()) == {None}

    # Personal tagging of a transfer leg is not an income/Business tag.
    personal = _run(["txn", "set-use-type", "--ids", "leg-a", "--use-type", "Personal", "--reason", "r"], capsys)["data"]
    assert personal["skipped"] == [] and personal["would_change"] == 1


def test_allow_transfer_requires_reason_and_applies(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "leg-a", amount_cents=-500_00)
        _txn(conn, "leg-b", amount_cents=500_00)
        conn.execute(
            """
            INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents)
            VALUES ('link-1', 'own_account', 'matched', 'leg-a', 'leg-b', 50000)
            """
        )
        conn.commit()

    code = main(["txn", "set-use-type", "--ids", "leg-a", "--use-type", "Business", "--allow-transfer"])
    assert code != 0
    assert "--reason" in capsys.readouterr().out

    data = _run(
        ["txn", "set-use-type", "--ids", "leg-a,leg-b", "--use-type", "Business", "--allow-transfer", "--reason", "real revenue", "--commit"],
        capsys,
    )["data"]
    assert data["would_change"] == 2 and data["skipped"] == []
    assert set(_use_types(db_path).values()) == {"Business"}


def test_unlinked_status_rows_are_not_treated_as_transfers(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "leg-a")
        _txn(conn, "leg-b")
        conn.execute(
            """
            INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents)
            VALUES ('link-r', 'own_account', 'review', 'leg-a', 'leg-b', 1200)
            """
        )
        conn.commit()
    data = _run(["txn", "set-use-type", "--ids", "leg-a,leg-b", "--use-type", "Business", "--reason", "r"], capsys)["data"]
    assert data["would_change"] == 2 and data["skipped"] == []


def test_selectors_filter_rows(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type) VALUES ('acct-2', 'B', 'Other', 'checking')"
        )
        _txn(conn, "a1", description="Adobe Creative", category="Software & Subscriptions", date="2025-02-01")
        _txn(conn, "a2", description="Adobe Creative", category="Software & Subscriptions", date="2024-02-01")
        _txn(conn, "a3", description="Adobe Creative", category="Software & Subscriptions", account_id="acct-2")
        _txn(conn, "a4", description="Adobe Creative", category="Dining")
        _txn(conn, "a5", description="Adobe Creative", source="plaid")
        _txn(conn, "a6", description="Adobe Creative", use_type="Personal")
        _txn(conn, "a7", description="Other thing")
        conn.commit()

    def matched(*flags: str) -> int:
        return _run(["txn", "set-use-type", *flags, "--use-type", "Business", "--reason", "r"], capsys)["data"]["matched"]

    assert matched("--query", "Adobe*") == 6
    assert matched("--query", "Adobe*", "--from", "2025-01-01", "--to", "2025-12-31") == 5
    assert matched("--query", "Adobe*", "--account-id", "acct-2") == 1
    assert matched("--query", "Adobe*", "--category", "Dining") == 1
    assert matched("--query", "Adobe*", "--source", "plaid") == 1
    assert matched("--query", "Adobe*", "--current", "personal") == 1
    assert matched("--query", "Adobe*", "--current", "null") == 5

    ids_file = db_path.parent / "ids.txt"
    ids_file.write_text("a1\na2\n")
    assert matched("--ids-file", str(ids_file)) == 2
    json_ids = db_path.parent / "ids.json"
    json_ids.write_text(json.dumps(["a1", "a7"]))
    assert matched("--ids-file", str(json_ids), "--ids", "a3") == 3


def test_empty_selector_and_missing_ids_are_rejected(db_path: Path, capsys) -> None:
    _seed_bulk(db_path, 2)
    code = main(["txn", "set-use-type", "--use-type", "Business", "--reason", "r"])
    assert code != 0
    assert "selector is empty" in capsys.readouterr().out

    code = main(["txn", "set-use-type", "--ids", "t0000,nope", "--use-type", "Business", "--reason", "r"])
    assert code != 0
    assert "not found" in capsys.readouterr().out

    code = main(["txn", "set-use-type", "--ids", "t0000", "--use-type", "Maybe", "--reason", "r"])
    assert code != 0
    assert "Business, Personal, or NULL" in capsys.readouterr().out


def _write_decisions(tmp_path: Path, payload: dict) -> Path:
    path = tmp_path / "decisions.json"
    path.write_text(json.dumps(payload))
    return path


def test_from_file_applies_multi_decision_batch(db_path: Path, tmp_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _category(conn, "Office Supplies")
        _txn(conn, "s1", description="Adobe Creative", category="Dining")
        _txn(conn, "s2", description="Adobe Photoshop", category="Dining")
        _txn(conn, "p1", description="Netflix", use_type="Business")
        _txn(conn, "x1", description="Unrelated")
        conn.commit()
    path = _write_decisions(
        tmp_path,
        {
            "schema": "ledger-decisions/v1",
            "reason": "user: software is business, Netflix is personal",
            "decisions": [
                {
                    "selector": {"description_contains": "adobe", "category": "Dining"},
                    "set": {"use_type": "Business", "category": "Office Supplies"},
                    "note": "software",
                },
                {"selector": {"ids": ["p1"]}, "set": {"use_type": "Personal"}},
            ],
        },
    )

    preview = _run(["txn", "set-use-type", "--from-file", str(path)], capsys)["data"]
    assert preview["dry_run"] is True
    assert (preview["matched"], preview["would_change"]) == (3, 3)
    assert _use_types(db_path)["s1"] is None

    committed = _run(
        ["txn", "set-use-type", "--from-file", str(path), "--commit", "--expect-plan", preview["plan_hash"]],
        capsys,
    )["data"]
    assert committed["would_change"] == 3 and committed["batch_id"]
    with connect(db_path) as conn:
        rows = {
            r["id"]: (r["use_type"], r["category_name"], r["category_source"], r["is_payment"])
            for r in conn.execute(
                "SELECT t.id, t.use_type, c.name AS category_name, t.category_source, t.is_payment "
                "FROM transactions t LEFT JOIN categories c ON c.id = t.category_id"
            )
        }
        batch = conn.execute("SELECT reason FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
    assert rows["s1"] == ("Business", "Office Supplies", "user", 0)
    assert rows["s2"] == ("Business", "Office Supplies", "user", 0)
    assert rows["p1"][0] == "Personal"
    assert rows["x1"][0] is None
    assert batch["reason"] == "user: software is business, Netflix is personal"

    _run(["ledger", "undo", committed["batch_id"], "--commit", "--reason", "oops"], capsys)
    with connect(db_path) as conn:
        s1 = conn.execute(
            "SELECT t.use_type, c.name AS category_name FROM transactions t LEFT JOIN categories c ON c.id = t.category_id WHERE t.id = 's1'"
        ).fetchone()
    assert (s1["use_type"], s1["category_name"]) == (None, "Dining")
    assert _use_types(db_path)["p1"] == "Business"


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({"schema": "ledger-decisions/v2", "decisions": [{"selector": {"ids": ["a"]}, "set": {"use_type": "Business"}}]}, "ledger-decisions/v1"),
        ({"schema": "ledger-decisions/v1", "decisions": []}, "non-empty list"),
        ({"schema": "ledger-decisions/v1"}, "non-empty list"),
        ({"schema": "ledger-decisions/v1", "decisions": [{"selector": {}, "set": {"use_type": "Business"}}]}, "selector is empty"),
        ({"schema": "ledger-decisions/v1", "decisions": [{"set": {"use_type": "Business"}}]}, "selector must be an object"),
        ({"schema": "ledger-decisions/v1", "decisions": [{"selector": {"ids": ["a"]}, "set": {"use_type": "Both"}}]}, "Business, Personal, or NULL"),
        ({"schema": "ledger-decisions/v1", "decisions": [{"selector": {"ids": ["a"]}, "set": {}}]}, "set.use_type is required"),
        ({"schema": "ledger-decisions/v1", "decisions": [{"selector": {"nope": "x"}, "set": {"use_type": "Business"}}]}, "unknown selector keys"),
    ],
)
def test_from_file_schema_validation(db_path: Path, tmp_path: Path, capsys, payload: dict, message: str) -> None:
    with connect(db_path) as conn:
        _txn(conn, "a")
        conn.commit()
    path = _write_decisions(tmp_path, payload)
    code = main(["txn", "set-use-type", "--from-file", str(path), "--reason", "r"])
    assert code != 0
    assert message in capsys.readouterr().out
    assert _use_types(db_path) == {"a": None}


def test_from_file_rejects_overlapping_decisions_and_mixed_flags(db_path: Path, tmp_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "a")
        conn.commit()
    path = _write_decisions(
        tmp_path,
        {
            "schema": "ledger-decisions/v1",
            "reason": "r",
            "decisions": [
                {"selector": {"ids": ["a"]}, "set": {"use_type": "Business"}},
                {"selector": {"query": "ACME*"}, "set": {"use_type": "Personal"}},
            ],
        },
    )
    code = main(["txn", "set-use-type", "--from-file", str(path)])
    assert code != 0
    assert "matched by decisions 1 and 2" in capsys.readouterr().out

    code = main(["txn", "set-use-type", "--from-file", str(path), "--use-type", "Business"])
    assert code != 0
    assert "cannot be combined" in capsys.readouterr().out


def test_categorize_bulk_previews_by_default_and_commit_records_batch(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "c1", description="STARBUCKS 1", category="Groceries")
        _txn(conn, "c2", description="STARBUCKS 2")
        _category(conn, "Dining")
        conn.commit()

    preview = _run(["txn", "categorize", "--query", "STARBUCKS*", "--category", "Dining"], capsys)["data"]
    assert preview["dry_run"] is True
    assert preview["would_change"] == 2
    assert preview["batch_id"] is None and preview["backup_path"] is None
    assert preview["plan_hash"].startswith("sha256:")
    assert "--commit --expect-plan " + preview["plan_hash"] in preview["next"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions WHERE category_id IS NULL").fetchone()["n"] == 1
        assert conn.execute("SELECT COUNT(*) AS n FROM transactions WHERE category_source = 'user'").fetchone()["n"] == 0
    assert _batch_count(db_path) == 0

    committed = _run(
        ["txn", "categorize", "--query", "STARBUCKS*", "--category", "Dining", "--commit", "--expect-plan", preview["plan_hash"]],
        capsys,
    )["data"]
    assert committed["batch_id"] and committed["backup_path"]
    assert committed["updated"] == 2
    with connect(db_path) as conn:
        rows = conn.execute(
            "SELECT c.name, t.category_source FROM transactions t JOIN categories c ON c.id = t.category_id"
        ).fetchall()
        batch = conn.execute("SELECT op, reason FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
    assert {(r["name"], r["category_source"]) for r in rows} == {("Dining", "user")}
    assert (batch["op"], batch["reason"]) == ("txn.categorize", "txn categorize bulk")


def test_categorize_query_percent_without_commit_writes_nothing(db_path: Path, capsys) -> None:
    _seed_bulk(db_path, 5)
    with connect(db_path) as conn:
        _category(conn, "Dining")
        conn.commit()
    data = _run(["txn", "categorize", "--query", "%", "--category", "Dining"], capsys)["data"]
    assert data["dry_run"] is True and data["would_change"] == 5
    with connect(db_path) as conn:
        names = {r["name"] for r in conn.execute("SELECT c.name FROM transactions t JOIN categories c ON c.id = t.category_id")}
    assert names == {"Software & Subscriptions"}
    assert _batch_count(db_path) == 0


def test_categorize_use_type_sugar_sets_both_in_one_plan(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "c1", description="ACME 1")
        _txn(conn, "c2", description="ACME 2")
        _category(conn, "Software & Subscriptions")
        conn.commit()

    base = ["txn", "categorize", "--ids", "c1,c2", "--category", "Software & Subscriptions", "--use-type", "Business"]
    preview = _run(base, capsys)["data"]
    assert preview["would_change"] == 2 and preview["by_group"][0]["category"] == "Software & Subscriptions"
    assert set(_use_types(db_path).values()) == {None}

    _run([*base, "--commit"], capsys)
    with connect(db_path) as conn:
        rows = conn.execute(
            "SELECT t.use_type, c.name FROM transactions t JOIN categories c ON c.id = t.category_id"
        ).fetchall()
    assert {(r["use_type"], r["name"]) for r in rows} == {("Business", "Software & Subscriptions")}

    only_use_type = _run(["txn", "categorize", "--ids", "c1", "--use-type", "Personal", "--commit"], capsys)["data"]
    assert only_use_type["would_change"] == 1
    assert _use_types(db_path) == {"c1": "Personal", "c2": "Business"}


def test_categorize_requires_category_or_use_type_and_null_reason(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "c1", use_type="Business")
        conn.commit()
    code = main(["txn", "categorize", "--ids", "c1"])
    assert code != 0
    assert "--category or --use-type" in capsys.readouterr().out

    code = main(["txn", "categorize", "--ids", "c1", "--use-type", "NULL"])
    assert code != 0
    assert "--reason" in capsys.readouterr().out


def test_categorize_bulk_refuses_reviewed_rows_without_flag(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "rev", description="STARBUCKS", is_reviewed=1)
        _category(conn, "Dining")
        conn.commit()
    code = main(["txn", "categorize", "--query", "STARBUCKS*", "--category", "Dining"])
    assert code != 0
    assert "--include-reviewed" in capsys.readouterr().out
    data = _run(["txn", "categorize", "--query", "STARBUCKS*", "--category", "Dining", "--include-reviewed"], capsys)["data"]
    assert data["would_change"] == 1


def test_categorize_bulk_skips_transfer_linked_income_without_flag(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "leg-a", description="XFER")
        _txn(conn, "leg-b", description="XFER", amount_cents=12_00)
        _category(conn, "Client Revenue", is_income=1)
        conn.execute(
            """
            INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents)
            VALUES ('link-1', 'own_account', 'matched', 'leg-a', 'leg-b', 1200)
            """
        )
        conn.commit()
    data = _run(["txn", "categorize", "--query", "XFER", "--category", "Client Revenue"], capsys)["data"]
    assert data["would_change"] == 0
    assert {s["why"] for s in data["skipped"]} == {"transfer_link"}
    code = main(["txn", "categorize", "--query", "XFER", "--category", "Client Revenue", "--commit"])
    assert code != 0
    assert "--allow-transfer" in capsys.readouterr().out


def test_single_id_categorize_commits_by_default_and_dry_run_previews(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "one")
        _category(conn, "Dining")
        conn.commit()

    dry = _run(["txn", "categorize", "one", "--category", "Dining", "--use-type", "Personal", "--dry-run"], capsys)["data"]
    assert dry["dry_run"] is True
    assert _use_types(db_path) == {"one": None}
    with connect(db_path) as conn:
        assert conn.execute("SELECT category_id FROM transactions WHERE id = 'one'").fetchone()["category_id"] is None

    applied = _run(["txn", "categorize", "one", "--category", "Dining", "--use-type", "Personal"], capsys)["data"]
    assert "dry_run" not in applied
    assert applied["updated"]["use_type"] == "Personal"
    assert _use_types(db_path) == {"one": "Personal"}
    with connect(db_path) as conn:
        assert conn.execute("SELECT category_source FROM transactions WHERE id = 'one'").fetchone()["category_source"] == "user"


def test_categorize_dry_run_and_commit_are_mutually_exclusive(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "one")
        _category(conn, "Dining")
        conn.commit()
    code = main(["txn", "categorize", "one", "--category", "Dining", "--dry-run", "--commit"])
    assert code != 0
    assert "mutually exclusive" in capsys.readouterr().out


def test_edit_tag_review_dry_run_write_nothing(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "one", description="Original")
        conn.commit()

    edit = _run(["txn", "edit", "one", "--description", "Changed", "--dry-run"], capsys)["data"]
    tag = _run(["txn", "tag", "one", "--project", "Client X", "--dry-run"], capsys)["data"]
    review = _run(["txn", "review", "one", "--dry-run"], capsys)["data"]
    assert edit["dry_run"] is tag["dry_run"] is review["dry_run"] is True
    with connect(db_path) as conn:
        row = conn.execute("SELECT description, project_id, is_reviewed FROM transactions WHERE id = 'one'").fetchone()
        assert conn.execute("SELECT COUNT(*) AS n FROM projects").fetchone()["n"] == 0
    assert (row["description"], row["project_id"], row["is_reviewed"]) == ("Original", None, 0)

    _run(["txn", "edit", "one", "--description", "Changed"], capsys)
    _run(["txn", "tag", "one", "--project", "Client X"], capsys)
    _run(["txn", "review", "one"], capsys)
    with connect(db_path) as conn:
        row = conn.execute("SELECT description, project_id, is_reviewed FROM transactions WHERE id = 'one'").fetchone()
    assert row["description"] == "Changed" and row["project_id"] is not None and row["is_reviewed"] == 1


def test_dual_path_leaves_are_declared() -> None:
    from finance_cli.__main__ import build_parser

    parser = build_parser()
    for tokens in (
        ["txn", "categorize", "x", "--category", "c"],
        ["txn", "edit", "x"],
        ["txn", "tag", "x", "--project", "p"],
        ["txn", "review", "x"],
    ):
        assert getattr(parser.parse_args(tokens), "_dual_path_leaf", False) is True
    assert getattr(parser.parse_args(["txn", "set-use-type", "--use-type", "Business"]), "_dual_path_leaf", False) is False


def test_mcp_txn_set_use_type_previews_then_commits(db_path: Path) -> None:
    from finance_cli import mcp_server

    with connect(db_path) as conn:
        _txn(conn, "m1")
        _txn(conn, "m2")
        conn.commit()

    preview = mcp_server.txn_set_use_type(use_type="Personal", ids=["m1", "m2"])
    assert preview["data"]["dry_run"] is True and preview["data"]["would_change"] == 2
    assert _use_types(db_path) == {"m1": None, "m2": None}

    committed = mcp_server.txn_set_use_type(
        use_type="Personal",
        ids=["m1", "m2"],
        reason="user says personal",
        commit=True,
        expect_plan=preview["data"]["plan_hash"],
    )
    assert committed["data"]["batch_id"] and committed["data"]["dry_run"] is False
    assert _use_types(db_path) == {"m1": "Personal", "m2": "Personal"}
    with connect(db_path) as conn:
        surface = conn.execute(
            "SELECT surface FROM ledger_batches WHERE id = ?", (committed["data"]["batch_id"],)
        ).fetchone()["surface"]
    assert surface == "mcp"


def test_range_edit_changes_exactly_the_rows_txn_list_shows(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _txn(conn, "spend-1", date="2025-01-05")
        _txn(conn, "spend-2", date="2025-01-06", description="OFFICE FIBER")
        _txn(conn, "card-payment", date="2025-01-07", amount_cents=800_00, category="Payments & Transfers")
        conn.execute("UPDATE transactions SET is_payment = 1 WHERE id = 'card-payment'")
        conn.commit()
    window = ["--from", "2025-01-01", "--to", "2025-12-31"]

    listed = _run(["txn", "list", *window, "--use-type", "NULL"], capsys)["data"]["transactions"]
    preview = _run(
        ["txn", "set-use-type", *window, "--current", "NULL", "--use-type", "Business", "--reason", "all business"],
        capsys,
    )

    assert {row["id"] for row in listed} == {"spend-1", "spend-2"}
    assert preview["data"]["matched"] == preview["data"]["would_change"] == 2
    assert preview["cli_report"].startswith("[PREVIEW] use_type edit: 2 matched, 2 would change")
    _run(
        [
            "txn", "set-use-type", *window, "--current", "NULL", "--use-type", "Business", "--reason", "all business",
            "--commit", "--expect-plan", preview["data"]["plan_hash"],
        ],
        capsys,
    )
    assert _use_types(db_path) == {"spend-1": "Business", "spend-2": "Business", "card-payment": None}
