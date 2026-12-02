from __future__ import annotations

import json
import shlex
from pathlib import Path

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.tax_profile import set_fact


def _run_cli(args: list[str], capsys, expect_code: int = 0) -> dict:
    code = main(args)
    out = capsys.readouterr().out
    assert code == expect_code, out
    return json.loads(out)


def _setup(tmp_path: Path, monkeypatch, name: str = "finance.db") -> Path:
    db_path = tmp_path / name
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct','Bank','checking')")
        for cid, name_ in (("cat-util", "Utilities"), ("cat-pers", "Personal Cat"),
                           ("cat-inc", "Income: Business"), ("cat-other", "Other")):
            conn.execute("INSERT INTO categories (id, name) VALUES (?,?)", (cid, name_))
        conn.commit()
    return db_path


def _txn(db_path: Path, txn_id: str, description: str, amount: int = -5000, **over) -> None:
    vals = {"category_id": None, "use_type": None, "is_payment": 0, "is_reviewed": 0,
            "category_source": None, "date": "2025-03-01"}
    vals.update(over)
    with connect(db_path) as conn:
        conn.execute(
            """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents,
               category_id, use_type, is_payment, is_reviewed, category_source, is_active, source)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,1,'manual')""",
            (txn_id, "acct", f"dk:{txn_id}", vals["date"], description, amount,
             vals["category_id"], vals["use_type"], vals["is_payment"], vals["is_reviewed"],
             vals["category_source"]),
        )
        conn.commit()


def _status(db_path: Path, ruling_id: str):
    with connect(db_path) as conn:
        row = conn.execute("SELECT status FROM rulings WHERE id=?", (ruling_id,)).fetchone()
        return row[0] if row else None


def test_json_envelope_and_agent_proposed_until_confirm_single(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "t1", "Phone Co")

    added = _run_cli(
        ["rulings", "add", "--label", "Phone", "--description-contains", "phone",
         "--business-category", "Utilities", "--use-type", "Business", "--source", "agent",
         "--commit", "--reason", "agent proposal"],
        capsys,
    )
    assert added["status"] == "success"
    assert added["command"] == "rulings.add"
    assert set(added.keys()) >= {"status", "command", "data"}
    rid = added["data"]["ruling_id"]
    assert added["data"]["status"] == "proposed"
    assert _status(db_path, rid) == "proposed"

    listed = _run_cli(["rulings", "list", "--status", "proposed"], capsys)
    assert listed["command"] == "rulings.list"
    assert [r["id"] for r in listed["data"]["rulings"]] == [rid]

    shown = _run_cli(["rulings", "show", rid], capsys)
    assert shown["data"]["ruling"]["id"] == rid
    assert shown["data"]["ruling"]["match_spec"]["description_contains"] == ["phone"]

    preview = _run_cli(["rulings", "preview", "--year", "2025"], capsys)
    assert all(r["ruling_id"] != rid for r in preview["data"]["rulings"])

    with connect(db_path) as conn:
        proposed_row = dict(conn.execute(
            "SELECT id, status, confirmed_at FROM rulings WHERE id=?", (rid,)
        ).fetchone())
    assert proposed_row["confirmed_at"] is None

    confirmed = _run_cli(
        ["rulings", "confirm", rid, "--commit", "--reason", "looks right"], capsys
    )
    assert confirmed["data"]["status"] == "active"
    assert _status(db_path, rid) == "active"
    with connect(db_path) as conn:
        assert conn.execute("SELECT confirmed_at FROM rulings WHERE id=?", (rid,)).fetchone()[0] is not None

    undone = _run_cli(
        ["ledger", "undo", confirmed["data"]["batch_id"], "--commit", "--reason", "undo confirmation"],
        capsys,
    )
    assert undone["data"]["dry_run"] is False
    with connect(db_path) as conn:
        restored = dict(conn.execute(
            "SELECT id, status, confirmed_at FROM rulings WHERE id=?", (rid,)
        ).fetchone())
    assert restored == proposed_row
    assert restored["status"] == "proposed"
    assert restored["confirmed_at"] is None


def test_apply_reports_in_words_for_cli_and_commit_counts_what_it_changed(tmp_path, monkeypatch, capsys):
    _setup(tmp_path, monkeypatch)
    _txn(tmp_path / "finance.db", "t1", "Phone Co")
    _run_cli(
        ["rulings", "add", "--label", "Phone", "--description-contains", "phone", "--business-category",
         "Utilities", "--use-type", "Business", "--source", "user", "--status", "active",
         "--evidence", '{"quote": "phone is business", "origin": "cli user", "captured_at": "2025-03-02T10:00:00Z"}',
         "--commit", "--reason", "user rule"],
        capsys,
    )
    assert main(["rulings", "apply", "--year", "2025", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "[PREVIEW] rulings apply 2025: would change 1 transaction(s)" in text and not text.lstrip().startswith("{")
    preview = _run_cli(["rulings", "apply", "--year", "2025"], capsys)["data"]
    committed = _run_cli(
        ["rulings", "apply", "--year", "2025", "--commit", "--reason", "apply", "--expect-plan", preview["plan_hash"]],
        capsys,
    )["data"]
    assert committed["saved"] is True and committed["changed"] == preview["would_change"] > 0

    assert main(["rulings", "propose"]) == 1
    assert "--from-uncategorized" in capsys.readouterr().out


def test_add_and_list_read_as_text_and_name_the_next_step_by_source(tmp_path, monkeypatch, capsys):
    _setup(tmp_path, monkeypatch)
    user = ["rulings", "add", "--label", "Phone", "--description-contains", "phone", "--use-type", "Business",
            "--business-pct", "100", "--source", "user", "--year", "2025", "--evidence",
            '{"quote": "phone is business", "origin": "cli user", "captured_at": "2025-03-02T10:00:00Z"}']
    quoted = [arg.replace("phone is business", "<user quote>") for arg in user]
    assert main(quoted) == 1
    assert "--evidence quote '<user quote>' is the placeholder" in capsys.readouterr().out
    assert main([*user, "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "[PREVIEW] Would add ruling" in text and "as active" in text and not text.lstrip().startswith("{")
    assert "finance_cli rulings preview --year 2025" in text and "rulings confirm" not in text
    save = _run_cli(user, capsys)["data"]["next"]
    assert save.startswith("finance_cli rulings add ") and "--expect-plan sha256:" in save
    assert main(shlex.split(save)[1:]) == 1
    assert "replace it with your own words" in capsys.readouterr().out
    argv = [token.replace("<why>", "user rule") for token in shlex.split(save)[1:]]
    assert main([*argv, "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "Saved ruling" in text and "rulings apply --year 2025" in text and "Undo: " in text

    assert main(["rulings", "add", "--label", "Cloud", "--description-contains", "cloud", "--use-type", "Business",
                 "--source", "agent", "--commit", "--reason", "agent proposal", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "as proposed" in text and "finance_cli rulings confirm " in text

    assert main(["rulings", "list", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "2 ruling(s):" in text and "[active, added by the user]  Phone" in text
    assert "[proposed, proposed by the agent, not confirmed]  Cloud" in text
    assert "finance_cli rulings confirm --all-proposed" in text


def test_confirm_preview_shows_each_matcher_pattern_and_fields(tmp_path, monkeypatch, capsys):
    _setup(tmp_path, monkeypatch)
    assert main(["rulings", "add", "--label", "Income matcher 1", "--description-regex", "BRIGHTWATER EVENTS LLC ACH PMT",
                 "--match-spec", '{"amount_sign": "credit"}', "--category", "Income: Business", "--use-type", "Business",
                 "--business-pct", "100", "--source", "agent", "--commit", "--reason", "income matcher from intake"]) == 0
    capsys.readouterr()
    assert main(["rulings", "confirm", "--all-proposed", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert ("  Income matcher 1: Count deposits whose description matches the pattern \u201cBRIGHTWATER EVENTS LLC ACH PMT\u201d "
            "as 100% business; category Income: Business") in text


def test_confirm_all_proposed(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "t1", "Phone Co")
    ids = []
    for label, needle in (("Phone", "phone"), ("Other", "phone co")):
        added = _run_cli(
            ["rulings", "add", "--label", label, "--description-contains", needle,
             "--business-category", "Utilities", "--use-type", "Business", "--source", "agent",
             "--commit", "--reason", "agent proposal"],
            capsys,
        )
        ids.append(added["data"]["ruling_id"])
    assert all(_status(db_path, rid) == "proposed" for rid in ids)
    with connect(db_path) as conn:
        proposed_rows = [dict(row) for row in conn.execute(
            "SELECT id, status, confirmed_at FROM rulings ORDER BY id"
        )]
    assert all(row["confirmed_at"] is None for row in proposed_rows)

    result = _run_cli(
        ["rulings", "confirm", "--all-proposed", "--commit", "--reason", "confirm all"], capsys
    )
    assert result["data"]["count"] == 2
    assert sorted(result["data"]["confirmed_ids"]) == sorted(ids)
    assert all(_status(db_path, rid) == "active" for rid in ids)
    with connect(db_path) as conn:
        assert all(row[0] is not None for row in conn.execute("SELECT confirmed_at FROM rulings"))

    undone = _run_cli(
        ["ledger", "undo", result["data"]["batch_id"], "--commit", "--reason", "undo confirm all"],
        capsys,
    )
    assert undone["data"]["dry_run"] is False
    assert undone["data"]["would_change"] == 2
    with connect(db_path) as conn:
        restored_rows = [dict(row) for row in conn.execute(
            "SELECT id, status, confirmed_at FROM rulings ORDER BY id"
        )]
    assert restored_rows == proposed_rows
    assert all(row["status"] == "proposed" and row["confirmed_at"] is None for row in restored_rows)


def test_active_user_add_plan_hash_survives_time_and_batch_undo(tmp_path, monkeypatch, capsys):
    import finance_cli.rulings as rulings_mod

    db_path = _setup(tmp_path, monkeypatch)
    args = [
        "rulings", "add", "--label", "Phone", "--description-contains", "phone",
        "--business-category", "Utilities", "--use-type", "Business", "--source", "user",
        "--evidence", '{"quote":"phone is business","origin":"chat","captured_at":"2026-10-16"}',
        "--reason", "user statement",
    ]
    monkeypatch.setattr(rulings_mod, "_now", lambda: "2025-01-01 00:00:00")
    preview = _run_cli(args, capsys)
    monkeypatch.setattr(rulings_mod, "_now", lambda: "2030-06-06 06:06:06")
    later_preview = _run_cli(args, capsys)
    assert preview["data"]["dry_run"] is True
    assert preview["data"]["plan_hash"] == later_preview["data"]["plan_hash"]
    assert preview["data"]["ruling_id"] == later_preview["data"]["ruling_id"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0

    monkeypatch.setattr(rulings_mod, "_now", lambda: "2035-12-12 12:12:12")
    added = _run_cli(
        args + ["--commit", "--expect-plan", preview["data"]["plan_hash"]], capsys
    )
    assert added["data"]["dry_run"] is False
    assert added["data"]["plan_hash"] == preview["data"]["plan_hash"]
    rid = added["data"]["ruling_id"]
    with connect(db_path) as conn:
        row = conn.execute("SELECT status, confirmed_at FROM rulings WHERE id=?", (rid,)).fetchone()
        assert row["status"] == "active"
        assert row["confirmed_at"] is not None

    undo_args = ["ledger", "undo", added["data"]["batch_id"]]
    undo_preview = _run_cli(undo_args, capsys)
    assert undo_preview["data"]["dry_run"] is True
    assert undo_preview["data"]["would_change"] == 1
    assert _status(db_path, rid) == "active"

    undone = _run_cli(undo_args + ["--commit", "--reason", "undo user statement"], capsys)
    assert undone["data"]["dry_run"] is False
    assert undone["data"]["would_change"] == 1
    assert _status(db_path, rid) is None


def test_propose_from_intake_maps_policies_and_home_office(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    with connect(db_path) as conn:
        set_fact(conn, 2025, "home_office.method", "actual")
        set_fact(conn, 2025, "expense_policy.rent", {
            "match_kind": "vendor", "match_spec": "Landlord",
            "business_pct_bp": 5000, "category": "Utilities", "rationale": "rent is mixed",
        })
        set_fact(conn, 2025, "expense_policy.phone", {
            "business_pct_bp": 0, "description_contains": ["Phone"],
            "category": "Utilities", "personal_category": "Personal Cat",
            "rationale": "phone is personal",
        })
        set_fact(conn, 2025, "expense_policy.software", {
            "business_pct_bp": 10000, "description_contains": ["SaaS"],
            "category": "Utilities", "rationale": "fully business",
        })
        set_fact(conn, 2025, "business.income_matchers", [
            {"label": "Platform income", "description_contains": ["Platform Payout"]},
        ])
        conn.commit()

    preview = _run_cli(["rulings", "propose", "--from-intake", "--year", "2025"], capsys)
    assert preview["data"]["dry_run"] is True
    assert preview["data"]["count"] == 4
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0

    committed = _run_cli(
        ["rulings", "propose", "--from-intake", "--year", "2025",
         "--commit", "--reason", "from intake"],
        capsys,
    )
    assert committed["data"]["count"] == 4
    proposed = committed["data"]["proposed"]
    by_key = {r["intake_fact_key"]: r for r in proposed if r["intake_fact_key"] != "business.income_matchers"}
    rent = by_key["expense_policy.rent"]
    assert rent["status"] == "proposed"
    assert rent["source"] == "agent"
    assert rent["treatment"] == "filing_adjustment"  # home_office.method set
    assert rent["business_pct_bp"] == 5000
    assert rent["evidence"]["intake_fact_key"] == "expense_policy.rent"
    assert rent["evidence"]["snapshot_hash"]

    phone = by_key["expense_policy.phone"]
    assert phone["business_pct_bp"] == 0
    assert phone["use_type"] == "Personal"

    software = by_key["expense_policy.software"]
    assert software["business_pct_bp"] == 10000
    assert software["use_type"] == "Business"
    assert software["treatment"] == "ledger"

    income = [r for r in proposed if r["intake_fact_key"] == "business.income_matchers"]
    assert len(income) == 1
    assert income[0]["use_type"] == "Business"
    assert income[0]["business_pct_bp"] == 10000
    assert income[0]["category_id"] == "cat-inc"
    assert income[0]["match_spec"]["amount_sign"] == "credit"


def test_propose_from_intake_replaces_changed_retired_proposal(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    policy = {
        "description_contains": ["Phone"],
        "business_pct_bp": 5000,
        "category": "Utilities",
    }
    with connect(db_path) as conn:
        set_fact(conn, 2025, "expense_policy.phone", policy)
        conn.commit()
    args = ["rulings", "propose", "--from-intake", "--year", "2025"]
    created = _run_cli(args + ["--commit", "--reason", "initial intake"], capsys)
    assert created["data"]["count"] == 1
    original = created["data"]["proposed"][0]
    assert original["business_pct_bp"] == 5000
    retired_id = original["id"]
    _run_cli(
        ["rulings", "retire", retired_id, "--commit", "--reason", "reject proposal"],
        capsys,
    )

    unchanged = _run_cli(args + ["--commit", "--reason", "unchanged intake"], capsys)
    assert unchanged["data"]["count"] == 0
    assert unchanged["data"]["proposed"] == []
    assert _status(db_path, retired_id) == "retired"

    with connect(db_path) as conn:
        set_fact(conn, 2025, "expense_policy.phone", {**policy, "business_pct_bp": 7000})
        conn.commit()
    preview = _run_cli(args, capsys)
    assert preview["data"]["count"] == 1
    assert preview["data"]["proposed"][0]["business_pct_bp"] == 7000
    reproposed = _run_cli(args + ["--commit", "--reason", "updated intake"], capsys)
    assert reproposed["data"]["count"] == 1
    replacement = reproposed["data"]["proposed"][0]
    assert replacement["business_pct_bp"] == 7000
    assert replacement["id"] != retired_id
    assert replacement["intake_fact_key"] == original["intake_fact_key"]
    assert replacement["label"] == original["label"]
    assert _status(db_path, replacement["id"]) == "proposed"
    assert _status(db_path, retired_id) == "retired"

    with connect(db_path) as conn:
        set_fact(conn, 2025, "expense_policy.phone", {**policy, "business_pct_bp": 8000})
        conn.commit()
    assert _run_cli(args, capsys)["data"]["count"] == 0
    _run_cli(
        ["rulings", "confirm", replacement["id"], "--commit", "--reason", "accept proposal"],
        capsys,
    )
    assert _run_cli(args, capsys)["data"]["count"] == 0


def test_list_stale_vs_intake_detects_drift(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    with connect(db_path) as conn:
        set_fact(conn, 2025, "home_office.method", "actual")
        set_fact(conn, 2025, "expense_policy.rent", {
            "match_kind": "vendor", "match_spec": "Landlord",
            "business_pct_bp": 5000, "category": "Utilities", "rationale": "mixed rent",
        })
        conn.commit()
    _run_cli(
        ["rulings", "propose", "--from-intake", "--year", "2025",
         "--commit", "--reason", "from intake"],
        capsys,
    )
    fresh = _run_cli(["rulings", "list", "--year", "2025", "--stale-vs-intake"], capsys)
    assert fresh["data"]["rulings"] == []

    with connect(db_path) as conn:
        set_fact(conn, 2025, "expense_policy.rent", {
            "match_kind": "vendor", "match_spec": "Landlord",
            "business_pct_bp": 2500, "category": "Utilities", "rationale": "less business now",
        })
        conn.commit()
    stale = _run_cli(["rulings", "list", "--year", "2025", "--stale-vs-intake"], capsys)
    assert len(stale["data"]["rulings"]) == 1
    entry = stale["data"]["rulings"][0]
    assert entry["intake_fact_key"] == "expense_policy.rent"
    assert entry["stale"] is True
    assert entry["stale_reason"] == "fact_changed"


def test_propose_from_uncategorized_clusters(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "t1", "Coffee Shop #123", -1200)
    _txn(db_path, "t2", "Coffee Shop #456", -1300)
    _txn(db_path, "t3", "Book Store 99", -2000)
    _txn(db_path, "t4", "Categorized Thing", -900, category_id="cat-util", use_type="Business")

    result = _run_cli(["rulings", "propose", "--from-uncategorized", "--year", "2025"], capsys)
    clusters = result["data"]["clusters"]
    by_family = {c["vendor_family"]: c for c in clusters}
    assert by_family["coffee shop"]["count"] == 2
    assert by_family["coffee shop"]["sum_cents"] == -2500
    assert sorted(by_family["coffee shop"]["sample_ids"]) == ["t1", "t2"]
    assert by_family["book store"]["count"] == 1
    assert "categorized thing" not in by_family


def test_import_export_and_explain(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "t1", "Phone Co", -8000)
    added = _run_cli(
        ["rulings", "add", "--label", "Phone", "--description-contains", "phone",
         "--business-category", "Utilities", "--use-type", "Business", "--source", "user",
         "--evidence", '{"quote":"phone is business","origin":"chat","captured_at":"2026-10-16"}',
         "--commit", "--reason", "user statement"],
        capsys,
    )
    rid = added["data"]["ruling_id"]

    explained = _run_cli(["rulings", "explain", "--txn", "t1"], capsys)
    assert explained["data"]["winning_ruling_id"] == rid
    assert explained["data"]["matches"][0]["is_winner"] is True
    assert "wins by precedence" in explained["data"]["reason"]

    export_path = tmp_path / "rulings.json"
    exported = _run_cli(["rulings", "export", "--year", "2025", "--output", str(export_path)], capsys)
    assert exported["data"]["count"] == 1
    assert export_path.exists()

    # Import into a fresh DB.
    db2 = _setup(tmp_path, monkeypatch, name="second.db")
    _txn(db2, "t1", "Phone Co", -8000)
    imported = _run_cli(
        ["rulings", "import", "--from-file", str(export_path),
         "--commit", "--reason", "import"],
        capsys,
    )
    assert imported["data"]["count"] == 1
    assert imported["data"]["imported_ids"] == [rid]
    assert _status(db2, rid) == "active"

    listed = _run_cli(["rulings", "list"], capsys)
    assert [r["id"] for r in listed["data"]["rulings"]] == [rid]

    retired = _run_cli(
        ["rulings", "retire", rid, "--commit", "--reason", "no longer"], capsys
    )
    assert retired["data"]["status"] == "retired"
    assert _status(db2, rid) == "retired"


def test_import_active_agent_ruling_requires_confirmation(tmp_path, monkeypatch, capsys):
    _setup(tmp_path, monkeypatch)
    added = _run_cli(
        ["rulings", "add", "--label", "Phone", "--description-contains", "phone",
         "--business-category", "Utilities", "--use-type", "Business", "--source", "agent",
         "--commit", "--reason", "agent proposal"],
        capsys,
    )
    rid = added["data"]["ruling_id"]
    _run_cli(["rulings", "confirm", rid, "--commit", "--reason", "confirm original"], capsys)
    export_path = tmp_path / "agent-rulings.json"
    _run_cli(["rulings", "export", "--output", str(export_path)], capsys)
    exported = json.loads(export_path.read_text(encoding="utf-8"))["rulings"]
    assert exported[0]["source"] == "agent"
    assert exported[0]["status"] == "active"
    assert exported[0]["confirmed_at"] is not None

    db_path = _setup(tmp_path, monkeypatch, name="imported-agent.db")
    args = ["rulings", "import", "--from-file", str(export_path), "--reason", "import agent export"]
    preview = _run_cli(args, capsys)
    assert preview["data"]["dry_run"] is True
    assert preview["data"]["imported"][0]["status"] == "proposed"
    assert preview["data"]["imported"][0]["confirmed_at"] is None
    assert _status(db_path, rid) is None

    imported = _run_cli(
        args + ["--commit", "--expect-plan", preview["data"]["plan_hash"]], capsys
    )
    assert imported["data"]["imported_ids"] == [rid]
    with connect(db_path) as conn:
        row = conn.execute("SELECT source, status, confirmed_at FROM rulings WHERE id=?", (rid,)).fetchone()
        assert row["source"] == "agent"
        assert row["status"] == "proposed"
        assert row["confirmed_at"] is None

    _run_cli(
        ["ledger", "undo", imported["data"]["batch_id"], "--commit", "--reason", "undo import"],
        capsys,
    )
    assert _status(db_path, rid) is None


def test_explain_filing_only_winner_and_ledger_preference(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "t1", "Phone Co", -8000)
    filing = _run_cli(
        ["rulings", "add", "--label", "Filing phone", "--description-contains", "phone",
         "--business-category", "Utilities", "--use-type", "Business",
         "--treatment", "filing_adjustment", "--source", "agent",
         "--commit", "--reason", "filing proposal"],
        capsys,
    )
    filing_id = filing["data"]["ruling_id"]
    _run_cli(
        ["rulings", "confirm", filing_id, "--commit", "--reason", "confirm filing"],
        capsys,
    )

    explained = _run_cli(["rulings", "explain", "--txn", "t1"], capsys)["data"]
    filing_result = explained["treatments"]["filing_adjustment"]
    assert explained["treatments"]["ledger"]["winner"] is None
    assert filing_result["winning_ruling_id"] == filing_id
    assert explained["winner"] == filing_result["winner"]
    assert explained["winning_ruling_id"] == filing_id
    assert explained["reason"] == filing_result["reason"]
    assert "wins by precedence" in explained["reason"]

    ledger = _run_cli(
        ["rulings", "add", "--label", "Ledger phone", "--description-contains", "phone",
         "--business-category", "Utilities", "--use-type", "Business", "--source", "agent",
         "--commit", "--reason", "ledger proposal"],
        capsys,
    )
    ledger_id = ledger["data"]["ruling_id"]
    _run_cli(
        ["rulings", "confirm", ledger_id, "--commit", "--reason", "confirm ledger"],
        capsys,
    )
    explained = _run_cli(["rulings", "explain", "--txn", "t1"], capsys)["data"]
    ledger_result = explained["treatments"]["ledger"]
    assert explained["treatments"]["filing_adjustment"]["winning_ruling_id"] == filing_id
    assert explained["winner"] == ledger_result["winner"]
    assert explained["winning_ruling_id"] == ledger_id
    assert explained["reason"] == ledger_result["reason"]


def test_explain_reviewed_user_override(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "t1", "Phone Co", -8000, is_reviewed=1, category_source="user",
         category_id="cat-other", use_type="Personal")
    _run_cli(
        ["rulings", "add", "--label", "Phone", "--description-contains", "phone",
         "--business-category", "Utilities", "--use-type", "Business", "--source", "user",
         "--evidence", '{"quote":"q","origin":"chat","captured_at":"2026-10-16"}',
         "--commit", "--reason", "user statement"],
        capsys,
    )
    explained = _run_cli(["rulings", "explain", "t1"], capsys)
    assert explained["data"]["winning_ruling_id"] is None
    assert explained["data"]["reviewed_user_override"] is True
    assert explained["data"]["matches"]


def test_exact_business_amount_splits_one_payment_to_the_cent(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "chk1187", "CHECK 1187 D PRZYBYLA CPA", amount=-65000, date="2025-07-10")
    evidence = '{"quote": "$400 of the $650 was the business schedules", "origin": "chat", "captured_at": "2026-12-01T21:44:00Z"}'
    base = ["rulings", "add", "--label", "CPA check: $400 business", "--match-scope", "txn_ids", "--txn-ids", "chk1187",
            "--business-category", "Utilities", "--use-type", "Business", "--source", "user", "--evidence", evidence]
    # Bounds: one transaction, within its amount, and never with a percentage.
    for extra, code in ((["--business-amount-cents", "65000"], "business_amount_out_of_range"),
                        (["--business-amount-cents", "40000", "--business-pct", "60"], "business_share_conflict")):
        assert main([*base, *extra, "--commit", "--reason", "user split"]) == 1
        assert code in capsys.readouterr().out
    assert main(["rulings", "add", "--label", "vendor amount", "--description-contains", "CPA",
                 "--business-amount-cents", "40000", "--source", "user", "--evidence", evidence]) == 1
    assert "business_amount_needs_one_transaction" in capsys.readouterr().out

    assert main([*base, "--business-amount-cents", "40000", "--format", "cli"]) == 0
    assert "Count $400.00 of the 1 selected transaction as business, the rest personal" in capsys.readouterr().out
    _run_cli([*base, "--business-amount-cents", "40000", "--commit", "--reason", "user split"], capsys)
    preview = _run_cli(["rulings", "apply", "--year", "2025"], capsys)["data"]
    _run_cli(["rulings", "apply", "--year", "2025", "--commit", "--reason", "apply",
              "--expect-plan", preview["plan_hash"]], capsys)
    with connect(db_path) as conn:
        halves = sorted((r["use_type"], r["amount_cents"]) for r in conn.execute(
            "SELECT use_type, amount_cents FROM transactions WHERE parent_transaction_id = 'chk1187' AND is_active = 1"))
        assert "business_cents" in {r["name"] for r in conn.execute("PRAGMA table_info(rulings)")}
    assert halves == [("Business", -40000), ("Personal", -25000)]


def test_a_rows_later_recategorization_wins_and_the_rule_says_so(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path, monkeypatch)
    _txn(db_path, "laptop", "CIRCUIT HARBOR LAPTOP", amount=-190000, date="2025-07-12")
    evidence = '{"quote": "90% work", "origin": "chat", "captured_at": "2026-12-01T21:44:00Z"}'
    _run_cli(["rulings", "add", "--label", "Laptop 90% work", "--match-scope", "txn_ids", "--txn-ids", "laptop",
              "--business-category", "Utilities", "--use-type", "Business", "--business-pct", "90",
              "--source", "user", "--evidence", evidence, "--commit", "--reason", "user rule"], capsys)
    preview = _run_cli(["rulings", "apply", "--year", "2025"], capsys)["data"]
    _run_cli(["rulings", "apply", "--year", "2025", "--commit", "--reason", "apply",
              "--expect-plan", preview["plan_hash"]], capsys)
    with connect(db_path) as conn:
        child = conn.execute("SELECT id FROM transactions WHERE parent_transaction_id = 'laptop' AND use_type = 'Business'").fetchone()["id"]
    assert main(["txn", "categorize", child, "--category", "Other", "--use-type", "Business", "--reason", "equipment"]) == 0
    capsys.readouterr()
    assert main(["rulings", "preview", "--year", "2025", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert f"recategorized by the user: {child} is Other, not the rule's Utilities" in text
    with connect(db_path) as conn:
        assert conn.execute("SELECT c.name FROM transactions t JOIN categories c ON c.id = t.category_id WHERE t.id = ?",
                            (child,)).fetchone()[0] == "Other"
    assert main(["rulings", "list", "--format", "cli"]) == 0
    assert "the user's category stands and the rules do not change it back" in capsys.readouterr().out


def test_preview_names_split_targets_confirmer_and_rows_left_for_another_year(tmp_path, monkeypatch, capsys):
    import re

    _setup(tmp_path, monkeypatch)
    db_path = tmp_path / "finance.db"
    _txn(db_path, "p25", "Phone Co", amount=-10000, date="2025-03-01")
    _txn(db_path, "p26", "Phone Co", amount=-10000, date="2026-01-05")
    added = _run_cli(["rulings", "add", "--label", "Phone 60%", "--description-contains", "phone",
                      "--business-category", "Utilities", "--business-pct", "60", "--source", "agent",
                      "--commit", "--reason", "agent proposal"], capsys)["data"]
    preview = _run_cli(["rulings", "confirm", added["ruling_id"]], capsys)["data"]
    _run_cli(["rulings", "confirm", added["ruling_id"], "--commit", "--reason", "user confirms these rulings",
              "--expect-plan", preview["plan_hash"]], capsys)

    assert main(["rulings", "list", "--format", "cli"]) == 0
    assert re.search(r"\[active, proposed by the agent, confirmed by the user \d{4}-\d{2}-\d{2}\]  Phone 60%",
                     capsys.readouterr().out)

    assert main(["rulings", "preview", "--year", "2025", "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert "category none, use none -> split -60.00 business (Utilities) / -40.00 personal (uncategorized)" in text
    assert ("Not changed by this 2025 apply: 1 transaction(s) dated 2026 the active rules match; an apply changes "
            "only its own year's rows. Preview theirs: finance_cli rulings apply --year 2026") in text
