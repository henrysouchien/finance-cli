from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import tax_adjustments, tax_profile
from finance_cli.__main__ import main
from finance_cli.commands import tax_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError

YEAR = 2025


def _args(**overrides):
    values = {"year": YEAR, "commit": False, "reason": None}
    values.update(overrides)
    return Namespace(**values)


def _enable_prep(conn, year=YEAR):
    tax_profile.set_fact(conn, year, "prep.mode", "self_prep", status="attested", source="user")
    tax_profile.set_fact(
        conn, year, "prep.ack",
        {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00", "statement_sha256": "abc"},
        status="attested", source="user",
    )
    conn.commit()


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        _enable_prep(conn)
    return path


def _propose(conn, **overrides):
    values = {
        "form": "ScheduleC", "line": "18", "amount_cents": 10000,
        "kind": "manual", "reason": "human requested line adjustment", "commit": True,
    }
    values.update(overrides)
    return tax_adjustments.handle_adjustments_propose(_args(**values), conn)["data"]


def _count(conn, table="tax_adjustments"):
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_propose_preview_writes_nothing_and_returns_replayable_command(db_path):
    with connect(db_path) as conn:
        before = (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog"))
        result = _propose(conn, commit=False, evidence_json='{"cite":"workpaper p2"}')
        assert result["dry_run"] is True
        assert result["would_change"] == 1
        assert result["batch_id"] is None
        assert result["backup_path"] is None
        assert result["side_effects"] == []
        assert result["adjustment"]["status"] == "proposed"
        assert result["adjustment"]["included_in_filing"] is False
        assert "--amount-cents 10000" in result["next"]
        assert "--evidence-json" in result["next"]
        assert "--commit --reason" in result["commit_command"]
        assert (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog")) == before


def test_propose_commit_requires_reason_and_records_audited_proposal(db_path):
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as error:
            _propose(conn, reason=" ")
        assert error.value.error_code == "missing_reason"
        assert _count(conn) == 0
        result = _propose(conn, amount_cents=-12345, fact_key="health.premiums_paid", evidence_json='{"cite":"p2"}')
        row = dict(conn.execute("SELECT * FROM tax_adjustments").fetchone())
        assert row["amount_cents"] == -12345
        assert row["status"] == "proposed"
        assert row["reason"] == "human requested line adjustment"
        assert row["proposed_by"] == "agent"
        assert row["approved_by"] is None
        assert row["approved_at"] is None
        assert json.loads(row["evidence_json"]) == {"cite": "p2"}
        assert row["fact_key"] == "health.premiums_paid"
        assert result["batch_id"]
        assert result["backup_path"]
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (result["batch_id"],)).fetchone()
        assert batch["op"] == "tax.adjustments.propose"
        assert batch["actor"] == "agent"
        assert batch["reason"] == row["reason"]


def test_proposed_excluded_from_filing_read_surface_and_listed_in_warnings(db_path):
    with connect(db_path) as conn:
        proposed = _propose(conn)["adjustment"]
        assert tax_adjustments.list_approved_adjustments(conn, YEAR) == []
        warnings = tax_adjustments.adjustment_warnings(conn, YEAR)
        assert warnings[0]["kind"] == "proposed_adjustment"
        assert warnings[0]["adjustment_id"] == proposed["id"]
        assert "approve" in warnings[0]["next_command"]
        tax_adjustments.handle_adjustments_approve(_args(
            adjustment_id=proposed["id"], commit=True, reason="I approve the adjustment", actor="user",
        ), conn)
        approved = tax_adjustments.list_approved_adjustments(conn, YEAR)
        assert [row["id"] for row in approved] == [proposed["id"]]
        assert approved[0]["included_in_filing"] is True
        assert tax_adjustments.adjustment_warnings(conn, YEAR) == []
        assert tax_adjustments.list_approved_adjustments(conn, YEAR + 1) == []


def test_approval_previews_without_writes_then_records_human_actor(db_path):
    with connect(db_path) as conn:
        proposed = _propose(conn)["adjustment"]
        before = (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog"))
        preview = tax_adjustments.handle_adjustments_approve(_args(adjustment_id=proposed["id"]), conn)["data"]
        assert preview["dry_run"] is True
        assert preview["adjustment"]["approved_by"] == "user"
        assert preview["adjustment"]["included_in_filing"] is True
        assert (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog")) == before
        row = conn.execute("SELECT * FROM tax_adjustments WHERE id = ?", (proposed["id"],)).fetchone()
        assert row["status"] == "proposed"
        with pytest.raises(ValidationError, match="--reason"):
            tax_adjustments.handle_adjustments_approve(_args(adjustment_id=proposed["id"], commit=True), conn)
        for actor in ("agent", "system"):
            with pytest.raises(ValidationError) as error:
                tax_adjustments.handle_adjustments_approve(_args(
                    adjustment_id=proposed["id"], actor=actor, commit=True, reason="approve",
                ), conn)
            assert error.value.error_code == "human_approval_required"
        committed = tax_adjustments.handle_adjustments_approve(_args(
            adjustment_id=proposed["id"], actor="user", commit=True, reason="I reviewed this",
        ), conn)["data"]
        assert committed["batch_id"]
        row = conn.execute("SELECT * FROM tax_adjustments WHERE id = ?", (proposed["id"],)).fetchone()
        assert row["approved_by"] == "user"
        assert row["approved_at"]
        assert row["status"] == "approved"
        assert _count(conn) == 1
        batch = conn.execute("SELECT actor FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
        assert batch["actor"] == "user"


def test_propose_supersedes_live_row_preserving_approved_history(db_path):
    with connect(db_path) as conn:
        old = _propose(conn)["adjustment"]
        tax_adjustments.handle_adjustments_approve(_args(adjustment_id=old["id"], commit=True, reason="approve"), conn)
        preview = _propose(conn, commit=False, supersedes=old["id"], amount_cents=20000)
        assert preview["dry_run"] is True
        assert _count(conn) == 1
        assert [row["id"] for row in tax_adjustments.list_approved_adjustments(conn, YEAR)] == [old["id"]]
        new = _propose(conn, supersedes=old["id"], amount_cents=20000)["adjustment"]
        historical = conn.execute("SELECT * FROM tax_adjustments WHERE id = ?", (old["id"],)).fetchone()
        assert _count(conn) == 2
        assert historical["supersedes_id"] == new["id"]
        assert historical["status"] == "approved"
        assert historical["amount_cents"] == 10000
        assert historical["approved_by"] == "user"
        assert tax_adjustments.compute_included_in_filing(historical) is False
        assert tax_adjustments.list_approved_adjustments(conn, YEAR) == []
        assert [row["id"] for row in tax_adjustments.list_live_adjustments(conn, YEAR)] == [new["id"]]
        assert new["status"] == "proposed"
        assert new["approved_by"] is None
        with pytest.raises(NotFoundError):
            _propose(conn, supersedes=old["id"])
        assert _count(conn) == 2


def test_reject_preview_and_commit_exclude_without_deleting_history(db_path):
    with connect(db_path) as conn:
        proposed = _propose(conn)["adjustment"]
        preview = tax_adjustments.handle_adjustments_reject(_args(adjustment_id=proposed["id"]), conn)["data"]
        assert preview["dry_run"] is True
        assert preview["adjustment"]["status"] == "rejected"
        assert conn.execute("SELECT status FROM tax_adjustments").fetchone()[0] == "proposed"
        with pytest.raises(ValidationError, match="--reason"):
            tax_adjustments.handle_adjustments_reject(_args(adjustment_id=proposed["id"], commit=True), conn)
        result = tax_adjustments.handle_adjustments_reject(_args(
            adjustment_id=proposed["id"], commit=True, reason="Not deductible",
        ), conn)["data"]
        assert result["adjustment"]["status"] == "rejected"
        assert result["adjustment"]["included_in_filing"] is False
        assert _count(conn) == 1
        assert tax_adjustments.adjustment_warnings(conn, YEAR) == []
        with pytest.raises(ValidationError) as error:
            tax_adjustments.handle_adjustments_approve(_args(adjustment_id=proposed["id"]), conn)
        assert error.value.error_code == "adjustment_not_proposed"


def test_approval_gate_uses_selected_row_year_not_default(db_path):
    with connect(db_path) as conn:
        proposed = _propose(conn, year=2024)["adjustment"]
        for handler in (tax_adjustments.handle_adjustments_approve, tax_cmd.gated_leaf_handler("tax.adjustments.approve")):
            with pytest.raises(ValidationError):
                handler(_args(year=None, adjustment_id=proposed["id"], commit=True, reason="approve"), conn)
        assert conn.execute("SELECT status FROM tax_adjustments").fetchone()[0] == "proposed"
        _enable_prep(conn, 2024)
        result = tax_cmd.gated_leaf_handler("tax.adjustments.approve")(_args(
            year=None, adjustment_id=proposed["id"], commit=True, reason="approve",
        ), conn)["data"]
        assert result["tax_year"] == 2024
        assert result["adjustment"]["status"] == "approved"


def test_existing_mcp_year_scoped_approval_dispatches_real_handler(db_path):
    with connect(db_path) as conn:
        a = _propose(conn)["adjustment"]
        b = _propose(conn, line="25")["adjustment"]
        _propose(conn, year=2024)
        handler = tax_cmd.gated_leaf_handler("tax.adjustments.approve")
        preview = handler(_args(), conn)["data"]
        assert len(preview["adjustments"]) == 2
        assert all(row["status"] == "proposed" for row in tax_adjustments.list_live_adjustments(conn, YEAR))
        result = handler(_args(commit=True, reason="Human approved these proposals"), conn)["data"]
        assert result["batch_id"]
        assert {row["id"] for row in result["adjustments"]} == {a["id"], b["id"]}
        assert all(row["approved_by"] == "user" for row in result["adjustments"])
        assert tax_adjustments.list_live_adjustments(conn, 2024)[0]["status"] == "proposed"


def test_approve_without_id_previews_and_approves_only_years_live_proposals(db_path):
    with connect(db_path) as conn:
        approved = _propose(conn, line="1")["adjustment"]
        tax_adjustments.handle_adjustments_approve(_args(
            adjustment_id=approved["id"], commit=True, reason="Already reviewed",
        ), conn)
        rejected = _propose(conn, line="2")["adjustment"]
        tax_adjustments.handle_adjustments_reject(_args(
            adjustment_id=rejected["id"], commit=True, reason="Not deductible",
        ), conn)
        historical = _propose(conn, line="3")["adjustment"]
        replacement = _propose(conn, supersedes=historical["id"], line="3", amount_cents=20000)["adjustment"]
        proposal = _propose(conn, line="4")["adjustment"]
        other_year = _propose(conn, year=YEAR - 1)["adjustment"]
        selected_ids = {replacement["id"], proposal["id"]}
        untouched_ids = {approved["id"], rejected["id"], historical["id"], other_year["id"]}
        before_rows = {row["id"]: dict(row) for row in conn.execute("SELECT * FROM tax_adjustments")}
        before_counts = (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog"))

        preview = tax_adjustments.handle_adjustments_approve(_args(), conn)["data"]
        assert preview["dry_run"] is True
        assert preview["would_change"] == 2
        assert {row["id"] for row in preview["adjustments"]} == selected_ids
        assert all(row["approved_by"] == "user" and row["included_in_filing"] for row in preview["adjustments"])
        assert (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog")) == before_counts
        assert {row["id"]: dict(row) for row in conn.execute("SELECT * FROM tax_adjustments")} == before_rows

        result = tax_adjustments.handle_adjustments_approve(_args(
            commit=True, reason="Reviewed all current proposals",
        ), conn)["data"]
        assert result["would_change"] == 2
        assert {row["id"] for row in result["adjustments"]} == selected_ids
        assert all(row["approved_by"] == "user" and row["approved_at"] for row in result["adjustments"])
        after_rows = {row["id"]: dict(row) for row in conn.execute("SELECT * FROM tax_adjustments")}
        assert {key: after_rows[key] for key in untouched_ids} == {key: before_rows[key] for key in untouched_ids}
        assert {row["id"] for row in tax_adjustments.list_approved_adjustments(conn, YEAR)} == selected_ids | {approved["id"]}
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (result["batch_id"],)).fetchone()
        assert batch["actor"] == "user"
        assert batch["reason"] == "Reviewed all current proposals"
        assert _count(conn) == before_counts[0]
        assert _count(conn, "ledger_batches") == before_counts[1] + 1


@pytest.mark.parametrize("commit", [False, True], ids=["preview", "commit"])
def test_approve_without_id_requires_prep_for_selected_year(db_path, commit):
    with connect(db_path) as conn:
        _propose(conn, year=YEAR - 1)
        before = (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog"))
        with pytest.raises(ValidationError) as error:
            tax_adjustments.handle_adjustments_approve(_args(
                year=YEAR - 1, commit=commit, reason="Review prior year",
            ), conn)
        assert error.value.error_code == "prep_mode_required"
        assert conn.execute("SELECT status FROM tax_adjustments").fetchone()[0] == "proposed"
        assert (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog")) == before


@pytest.mark.parametrize(("overrides", "error_code"), [
    ({"reason": None}, "missing_reason"),
    ({"reason": " "}, "missing_reason"),
    ({"actor": "agent"}, "human_approval_required"),
    ({"actor": "system"}, "human_approval_required"),
    ({"actor": "robot"}, "invalid_actor"),
])
def test_approve_without_id_refusals_write_nothing(db_path, overrides, error_code):
    with connect(db_path) as conn:
        _propose(conn)
        _propose(conn, line="25")
        before_rows = [dict(row) for row in conn.execute("SELECT * FROM tax_adjustments ORDER BY id")]
        before = (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog"))
        values = {"commit": True, "reason": "Review all proposals", **overrides}
        with pytest.raises(ValidationError) as error:
            tax_adjustments.handle_adjustments_approve(_args(**values), conn)
        assert error.value.error_code == error_code
        assert [dict(row) for row in conn.execute("SELECT * FROM tax_adjustments ORDER BY id")] == before_rows
        assert (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog")) == before


def test_cli_approve_without_id_defaults_to_user_and_approves_year(db_path, capsys):
    with connect(db_path) as conn:
        proposals = {_propose(conn)["adjustment"]["id"], _propose(conn, line="25")["adjustment"]["id"]}
        other = _propose(conn, year=YEAR - 1)["adjustment"]
    command = ["tax", "adjustments", "approve", "--year", str(YEAR), "--reason", "Human batch review"]
    assert main(command) == 0
    preview = json.loads(capsys.readouterr().out)["data"]
    assert preview["dry_run"] is True
    assert {row["id"] for row in preview["adjustments"]} == proposals
    assert all(row["approved_by"] == "user" for row in preview["adjustments"])
    with connect(db_path) as conn:
        assert tax_adjustments.list_approved_adjustments(conn, YEAR) == []
    assert main([*command, "--commit"]) == 0
    result = json.loads(capsys.readouterr().out)["data"]
    assert result["dry_run"] is False
    assert {row["id"] for row in result["adjustments"]} == proposals
    assert all(row["approved_by"] == "user" and row["included_in_filing"] for row in result["adjustments"])
    with connect(db_path) as conn:
        assert conn.execute("SELECT status FROM tax_adjustments WHERE id = ?", (other["id"],)).fetchone()[0] == "proposed"


def test_list_reads_active_filing_rulings_without_copying_rows(db_path):
    with connect(db_path) as conn:
        _propose(conn)
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat', 'Utilities')")
        conn.execute("""INSERT INTO transactions
            (id, account_id, dedupe_key, date, description, amount_cents, source)
            VALUES ('rent', 'acct', 'rent', '2025-03-01', 'Landlord', -10000, 'manual')""")
        for ruling_id, status, treatment in (
            ("active-filing", "active", "filing_adjustment"),
            ("proposed-filing", "proposed", "filing_adjustment"),
            ("retired-filing", "retired", "filing_adjustment"),
            ("ledger", "active", "ledger"),
        ):
            conn.execute("""INSERT INTO rulings
                (id, label, status, match_scope, match_spec, category_id, business_pct_bp,
                 treatment, source, effective_from, effective_to)
                VALUES (?, ?, ?, 'vendor', ?, 'cat', 5000, ?, 'user', '2025-01-01', '2025-12-31')""",
                (ruling_id, ruling_id, status, '{"description_contains":["landlord"]}', treatment),
            )
        conn.commit()
        before = (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog"))
        result = tax_adjustments.handle_adjustments_list(_args(), conn)["data"]
        assert len(result["adjustments"]) == 1
        assert [row["ruling_id"] for row in result["ruling_adjustments"]] == ["active-filing"]
        assert result["ruling_adjustments"][0]["matched_txn_ids"] == ["rent"]
        assert result["ruling_adjustments"][0]["allocated_business_cents"] == -5000
        assert tax_adjustments.handle_adjustments_list(_args(year=2024), conn)["data"]["ruling_adjustments"] == []
        assert (_count(conn), _count(conn, "ledger_batches"), _count(conn, "_sync_changelog")) == before


@pytest.mark.parametrize("overrides", [
    {"form": None}, {"line": ""}, {"amount_cents": None}, {"amount_cents": 1.5},
    {"amount_cents": True}, {"kind": "ruling_pct"}, {"evidence_json": "[]"}, {"evidence_json": "no json"},
])
def test_propose_validation_writes_nothing(db_path, overrides):
    with connect(db_path) as conn:
        with pytest.raises(ValidationError):
            _propose(conn, **overrides)
        assert _count(conn) == 0


def test_pinned_cli_propose_preview_commit_and_list(db_path, capsys):
    flags = ["--year", "2025", "--form", "ScheduleC", "--line", "18", "--amount-cents", "10000", "--kind", "manual", "--reason", "case-file live check"]
    assert main(["tax", "adjustments", "propose", *flags]) == 0
    assert json.loads(capsys.readouterr().out)["data"]["dry_run"] is True
    with connect(db_path) as conn:
        assert _count(conn) == 0
    assert main(["tax", "adjustments", "propose", *flags, "--commit"]) == 0
    proposed = json.loads(capsys.readouterr().out)["data"]["adjustment"]
    assert proposed["status"] == "proposed"
    assert main(["tax", "adjustments", "list", "--year", "2025"]) == 0
    listed = json.loads(capsys.readouterr().out)["data"]
    assert listed["adjustments"][0]["id"] == proposed["id"]
    assert main(["tax", "adjustments", "approve", "--year", "2025", "--id", proposed["id"], "--actor", "user", "--commit", "--reason", "I approve"]) == 0
    approved = json.loads(capsys.readouterr().out)["data"]["adjustment"]
    assert approved["approved_by"] == "user"
    assert approved["included_in_filing"] is True


def test_bare_mutating_leaves_preview_without_writes(db_path, capsys):
    with connect(db_path) as conn:
        _enable_prep(conn, 2026)
    for leaf in ("propose", "approve", "reject"):
        assert main(["tax", "adjustments", leaf]) == 0
        result = json.loads(capsys.readouterr().out)["data"]
        assert result["dry_run"] is True
        assert result["would_change"] == 0
        assert result["side_effects"] == []
        assert result["next"] == f"finance_cli tax adjustments {leaf} --commit"
    with connect(db_path) as conn:
        assert _count(conn) == 0


def test_answered_health_premium_leads_to_a_labelled_approved_adjustment(db_path, capsys):
    import shlex

    from finance_cli import tax_bridge, tax_readiness

    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "health.premiums_paid",
                             {"annual_cents": 614_400, "tie": {"attested": True}}, source="user")
        conn.commit()
        finding = next(b for b in tax_readiness.aggregate_readiness(conn, YEAR)["blockers"]
                       if b["kind"] == "fact_without_adjustment")
    propose = finding["next_command"]
    assert propose == (f"finance_cli tax adjustments propose --year {YEAR} --form 'Schedule 1' --line 17 "
                       "--amount-cents 614400 --kind attested_item --fact-key health.premiums_paid")
    assert "Schedule 1 line 17 (self-employed health insurance)" in finding["detail"]

    # The preview names no id: the id is assigned when the proposal is saved.
    assert main([*shlex.split(propose)[1:], "--format", "json"]) == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["data"]["adjustment"]["id"] is None
    assert "the id is assigned when it is saved" in preview["cli_report"]
    assert main([*shlex.split(preview["data"]["commit_command"].replace("<reason>", "'premiums from my plan'"))[1:],
                 "--format", "json"]) == 0
    committed = json.loads(capsys.readouterr().out)
    adjustment_id = committed["data"]["adjustment"]["id"]
    assert committed["data"]["next"] == f"finance_cli tax adjustments approve --year {YEAR} --id {adjustment_id}"
    assert main([*shlex.split(committed["data"]["next"])[1:], "--format", "cli"]) == 0
    assert (f"Next: finance_cli tax adjustments approve --year {YEAR} --id {adjustment_id} --commit --reason <reason>"
            in capsys.readouterr().out)
    assert main([*shlex.split(committed["data"]["next"])[1:], "--commit", "--reason", "user approves",
                 "--format", "json"]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        assert not [b for b in tax_readiness.aggregate_readiness(conn, YEAR)["blockers"] if "adjustment" in b["kind"]]
        payload = tax_bridge.build_filing_export(conn, YEAR)
    [row] = [r for r in tax_bridge.filing_entry_rows(payload) if r["key"] == f"adjustment.{adjustment_id}"]
    assert row["label"] == "Schedule 1 line 17: self-employed health insurance"
