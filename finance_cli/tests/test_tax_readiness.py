from __future__ import annotations

import json
import shlex
from argparse import Namespace
from datetime import date
from pathlib import Path

import pytest

from finance_cli import (
    tax_adjustments,
    tax_bridge,
    tax_doc_reconcile,
    tax_intake,
    tax_payments,
    tax_prior_year,
    tax_profile,
    tax_readiness,
    tax_sources,
)
from finance_cli.__main__ import build_parser, main
from finance_cli.commands import common, ledger_cmd, tax_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.tests.test_tax_doc_cmd import ORDINARY, TRADE, _import, _payload, _write_pdf
from finance_cli.tests.test_tax_filing_export import _seed_ledger, _seed_ruling
from finance_cli.user_rules import invalidate_rules_cache
from finance_cli.tests._tax_review_fixtures import agency_record

YEAR = 2025
TODAY = date(2026, 10, 22)


@pytest.fixture
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "readiness.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    (tmp_path / "rules.yaml").write_text("{}\n", encoding="utf-8")
    invalidate_rules_cache()
    initialize_database(path)
    yield path
    invalidate_rules_cache()


def _args(**overrides) -> Namespace:
    return Namespace(**{"year": YEAR, "commit": True, "reason": "readiness fixture", **overrides})


def _txn(conn, row_id="ledger-row", *, day="2025-06-01", use_type="Personal", active=1):
    conn.execute(
        "INSERT OR IGNORE INTO accounts (id, institution_name, account_type) "
        "VALUES ('readiness-account', 'Readiness Bank', 'checking')"
    )
    conn.execute(
        "INSERT INTO transactions "
        "(id, account_id, dedupe_key, date, description, amount_cents, source, use_type, is_active) "
        "VALUES (?, 'readiness-account', ?, ?, ?, -1200, 'manual', ?, ?)",
        (row_id, f"readiness:{row_id}", day, row_id, use_type, active),
    )
    conn.commit()
    return row_id


def _source(conn, **overrides):
    args = Namespace(**{
        "year": YEAR, "kind": "card", "institution": "Readiness Card",
        "profile_label": None, "role": None, "access_mode": None, "expect": None,
        "opened_on": "2025-01-01", "closed_on": "2025-01-31", "notes": None,
        "dry_run": False, **overrides,
    })
    return tax_sources.handle_sources_add(args, conn)["data"]["source_id"]


def _mark(conn, source_id, state, **overrides):
    return tax_sources.handle_sources_mark(_args(
        source=source_id, account=None, kind="statement_month", period="2025-01",
        state=state, artifact_sha256=None, reconcile_method=None, detail_json=None,
        statement=None, **overrides,
    ), conn)


def _readiness(conn, **overrides):
    return tax_readiness.aggregate_readiness(conn, YEAR, today=TODAY, **overrides)


def _kinds(data):
    return {row["kind"] for row in data["blockers"]}


def _assert_contract(data):
    parser = build_parser()
    ids = []
    for blocker in data["blockers"]:
        assert {"id", "kind", "severity", "owner", "detail", "next_command"} <= blocker.keys()
        assert blocker["id"] and blocker["kind"] and blocker["detail"]
        assert blocker["severity"] == "block"
        assert blocker["owner"] in {"user", "agent", "system"}
        tokens = shlex.split(blocker["next_command"])
        assert tokens[0] == "finance_cli"
        assert not {"|", "||", "&&", ";"}.intersection(tokens)
        assert all("<" not in token and ">" not in token for token in tokens)
        parser.parse_args(tokens[1:])
        ids.append(blocker["id"])
    assert len(ids) == len(set(ids))
    assert set(data["context"]["inputs"].values()) <= {"evaluated", "not_evaluable"}


@pytest.mark.parametrize(
    ("year", "today", "kind"),
    [(2025, date(2027, 2, 1), "tables_stale_as_of"), (2026, TODAY, "tables_unverified_status")],
)
def test_real_table_freshness_and_provisional_status(db_path, year, today, kind):
    with connect(db_path) as conn:
        data = tax_readiness.aggregate_readiness(conn, year, today=today)
    assert kind in _kinds(data)
    _assert_contract(data)


@pytest.mark.parametrize("kind", [
    "schema_invalid", "unshipped_year", "non_monotonic_brackets",
    "mfj_double_single_violation", "unresolved_verify_live",
])
def test_each_owning_table_issue_maps_without_losing_kind(db_path, monkeypatch, kind):
    monkeypatch.setattr(tax_cmd, "verify_tax_year", lambda year, **kwargs: {
        "year": year, "ok": False, "issues": [{"key": "fixture", "kind": kind, "detail": kind}],
        "next_command": f"finance_cli tax tables verify --year {year} --live-checklist",
    })
    with connect(db_path) as conn:
        data = _readiness(conn)
    assert f"tables_{kind}" in _kinds(data)
    _assert_contract(data)


def test_profile_unanswered_and_reconfirmation_are_distinct(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "identity.state", "NY", status="needs_reconfirm", source="legacy_config")
        tax_profile.set_fact(conn, YEAR, "assets.digital_assets", False, status="needs_reconfirm", source="prior_year")
        data = _readiness(conn)
    assert {"profile_unanswered", "profile_needs_reconfirm"} <= _kinds(data)
    assert sum(row["kind"] == "profile_needs_reconfirm" for row in data["blockers"]) == 2
    _assert_contract(data)


def test_closeout_only_question_never_counts_toward_readiness(db_path):
    with connect(db_path) as conn:
        unanswered = _readiness(conn)
        assert not [row for row in unanswered["blockers"] if "payments.estimated_payments_made" in row["id"] + row["detail"]]
        tax_intake.answer_questions(
            conn, YEAR, [{"fact_key": "payments.estimated_payments_made", "value": False, "status": "attested"}],
            commit=True, reason="no estimated payments",
        )
        answered = _readiness(conn)
    # Answering it changes nothing readiness (D5) sees: same blockers, same "more facts" count.
    assert unanswered["blockers"] == answered["blockers"]
    _assert_contract(answered)


@pytest.mark.parametrize("state", ["unknown", "requested", "blocked"])
def test_real_source_cell_states(db_path, state):
    with connect(db_path) as conn:
        source_id = _source(conn)
        if state != "unknown":
            _mark(conn, source_id, state)
        data = _readiness(conn)
        conn.execute("UPDATE tax_sources SET status='not_applicable' WHERE id=?", (source_id,))
        ignored = _readiness(conn)
    assert f"source_cell_{state}" in _kinds(data)
    assert not any(kind.startswith("source_cell_") for kind in _kinds(ignored))
    _assert_contract(data)


def test_unknown_month_blocker_names_the_source_update_step(db_path):
    with connect(db_path) as conn:
        source_id = _source(conn, opened_on=None, closed_on=None)
        for period in ("2025-03", "2025-05"):
            tax_sources.mark_source_evidence(
                conn, source_id=source_id, period=period, state="acquired", reason="fixture", commit=True
            )
        data = _readiness(conn)
    blockers = {row["id"]: row for row in data["blockers"] if row["kind"] == "source_cell_unknown"}
    edge = blockers[f"source:{source_id}:month:2025-01"]
    assert edge["next_command"] == f"finance_cli tax sources update --year {YEAR} --source {source_id}"
    assert edge["detail"] == (
        "Readiness Card 2025-01: unknown (no statement recorded and no activity in the books that month; if the "
        "account was not open then, record the date it opened)."
    )
    gap = blockers[f"source:{source_id}:month:2025-04"]
    assert gap["next_command"] == f"finance_cli tax sources status --year {YEAR}"
    _assert_contract(data)


def test_real_open_candidates_and_dead_plaid_items(db_path):
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO tax_source_candidates (id, tax_year, fingerprint, kind, institution_hint, evidence_json) "
            "VALUES ('candidate', ?, 'readiness-candidate', 'card_issuer', 'Unknown Card', ?)",
            (YEAR, json.dumps({"txn_ids": ["evidence-row"], "count": 1})),
        )
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, status, error_code) "
            "VALUES ('dead', 'dead-item', 'Dead Bank', 'error', 'ITEM_LOGIN_REQUIRED')"
        )
        conn.execute(
            "INSERT INTO accounts (id, plaid_item_id, institution_name, account_type) "
            "VALUES ('orphan', 'dead-item', 'Dead Bank', 'checking')"
        )
        conn.commit()
        data = _readiness(conn)
        conn.execute("UPDATE tax_source_candidates SET status='dismissed', dismissed_reason='duplicate'")
        conn.execute("UPDATE plaid_items SET status='active', error_code=NULL")
        cleared = _readiness(conn)
    assert {"source_candidate", "dead_plaid_item"} <= _kinds(data)
    assert not {"source_candidate", "dead_plaid_item"}.intersection(_kinds(cleared))
    _assert_contract(data)


def test_real_ledger_blocker_uses_owning_health_result(db_path):
    with connect(db_path) as conn:
        _txn(conn, use_type=None)
        owning = ledger_cmd.compute_ledger_health(conn, YEAR)
        data = _readiness(conn)
        conn.execute("UPDATE transactions SET use_type='Personal' WHERE id='ledger-row'")
        cleared = _readiness(conn)
    assert any(row["id"] == "null_use_type_active" for row in owning["blockers"])
    assert "ledger_null_use_type_active" in _kinds(data)
    assert "ledger_null_use_type_active" not in _kinds(cleared)
    _assert_contract(data)


@pytest.mark.parametrize("kind", [
    "transfer_unpaired", "revenue_platform_unaccounted", "transfer_linked_counted", "dedup_unresolved",
    "rules_armed_unconfirmed",
    "rulings_proposed_pending", "ruling_conflicts", "seed_rows", "schedule_c_unmapped", "uncategorized_business",
])
def test_each_owning_ledger_blocker_maps_without_reimplementing_checks(db_path, monkeypatch, kind):
    monkeypatch.setattr(ledger_cmd, "compute_ledger_health", lambda conn, year, **kwargs: {
        "year": year, "ok": False, "checks": {}, "warnings": [], "blockers": [{
            "id": kind, "count": 1, "sample_ids": ["contributor"],
            "detail": {"count": 1}, "next": f"finance_cli ledger health --year {year}",
        }],
    })
    with connect(db_path) as conn:
        data = _readiness(conn)
    assert f"ledger_{kind}" in _kinds(data)
    _assert_contract(data)


@pytest.mark.parametrize(
    ("origin", "verification", "excluded", "expected_kind"),
    [
        ("user", "none", False, "unverified_payment"),
        ("software_prefill", "none", False, "unverified_software_prefill_payment"),
        ("software_prefill", "ledger_txn", False, "unverified_software_prefill_payment"),
        ("user", "agency_record", False, None),
        ("software_prefill", "agency_record", False, None),
        ("user", "none", True, None),
        ("software_prefill", "none", True, None),
    ],
)
def test_payment_owner_inclusion_and_exclusion_rules(db_path, origin, verification, excluded, expected_kind):
    with connect(db_path) as conn:
        txn_id = _txn(conn) if verification == "ledger_txn" else None
        payment = tax_payments.handle_payments_add(_args(
            amount_cents=250000, paid_on="2025-04-15", origin=origin,
            verification=verification, designated_year=YEAR, txn_id=txn_id,
            evidence_sha256=agency_record(conn) if verification == "agency_record" else None,
        ), conn)["data"]["payment"]
        if excluded:
            tax_payments.handle_payments_exclude(_args(payment_id=payment["id"]), conn)
        payments = tax_payments.list_live_payments(conn, YEAR)
        data = _readiness(conn)
    payment_kinds = {kind for kind in _kinds(data) if "payment" in kind}
    assert payment_kinds == ({expected_kind} if expected_kind else set())
    assert payments[0]["included_in_filing"] == (verification == "agency_record" and not excluded)
    _assert_contract(data)


def test_missing_expected_document_from_owning_api(db_path):
    with connect(db_path) as conn:
        tax_doc_reconcile.add_expectation(_args(
            issuer_key="fixture-broker", doc_type="1099-INT", account_id=None,
            fetch_recipe="fixture-download", corrected_check_after="2026-03-15",
        ), conn)
        expected = tax_doc_reconcile.expected(_args(), conn)["data"]["expectations"]
        data = _readiness(conn)
    assert any(row["issuer_key"] == "fixture-broker" and row["status"] == "missing" for row in expected)
    assert "missing_expected_document" in _kinds(data)
    _assert_contract(data)


@pytest.mark.parametrize(("evidence", "confirmed", "blocked"), [
    ("INF", False, True), ("INF", True, True), ("OPEN", False, True),
    ("OPEN", True, True), ("SRC", False, True), ("SRC", True, False),
])
def test_real_carryforward_evidence_and_confirmation(db_path, evidence, confirmed, blocked):
    with connect(db_path) as conn:
        row_id = tax_prior_year.handle_carryforwards_set(_args(
            from_year=2024, item="nol_federal" if evidence == "INF" else "other",
            amount_cents=50000, page_cite="PDF p7 loss worksheet", evidence_class=evidence,
            source_pdf_sha256="ab" * 32, derivation_json='{"worksheet":"loss workpaper"}',
        ), conn)["data"]["carryforward_id"]
        if confirmed:
            tax_prior_year.handle_carryforwards_confirm(_args(carryforward_id=row_id), conn)
        data = _readiness(conn)
    assert ("carryforward_not_ready" in _kinds(data)) is blocked
    _assert_contract(data)


def test_real_proposed_adjustment_clears_after_approval(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "prep.mode", "self_prep", status="attested", source="user")
        tax_profile.set_fact(
            conn, YEAR, "prep.ack",
            {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00", "statement_sha256": "abc"},
            status="attested", source="user",
        )
        conn.commit()
        proposed = tax_adjustments.handle_adjustments_propose(_args(
            form="ScheduleC", line="18", amount_cents=10000, kind="manual",
        ), conn)["data"]["adjustment"]
        data = _readiness(conn)
        tax_adjustments.handle_adjustments_approve(_args(adjustment_id=proposed["id"], actor="user"), conn)
        approved = _readiness(conn)
    assert "proposed_adjustment" in _kinds(data)
    assert "proposed_adjustment" not in _kinds(approved)
    _assert_contract(data)


def test_unresolved_artifact_reference_is_warning_not_blocker(db_path):
    with connect(db_path) as conn:
        conn.execute("DROP TABLE agent_artifacts")
        source_id = _source(conn)
        tax_sources.handle_sources_mark(_args(
            source=source_id, account=None, kind="statement_month", period="2025-01",
            state="acquired", artifact_sha256="a" * 64,
        ), conn)
        data = _readiness(conn)
    warning_kinds = {row if isinstance(row, str) else row["kind"] for row in data["warnings"]}
    assert "artifact_unresolved" in warning_kinds
    assert "artifact_unresolved" not in _kinds(data)
    _assert_contract(data)


@pytest.mark.parametrize(("table", "domain"), [
    ("tax_sources", "sources"),
    ("tax_source_evidence", "sources"),
    ("tax_source_candidates", "sources"),
    ("tax_payments", "payments"),
    ("carryforwards", "carryforwards"),
    ("tax_adjustments", "adjustments"),
    ("tax_documents", "documents"),
    ("tax_filing_snapshots", "snapshot"),
])
def test_absent_optional_table_is_explicitly_not_evaluable(db_path, table, domain):
    with connect(db_path) as conn:
        conn.execute(f"DROP TABLE {table}")
        data = _readiness(conn)
        summary = tax_readiness.handle_readiness(Namespace(year=YEAR), conn)["summary"]
    assert data["context"]["inputs"][domain] == "not_evaluable"
    if domain == "snapshot":
        assert data["snapshot"] is None
    else:
        assert data["context"]["inputs"]["filing_export"] == "not_evaluable"
    # An unevaluated input is never a clean bill of health.
    assert summary["ok"] is False and summary["not_evaluable"] >= 1
    _assert_contract(data)


@pytest.mark.parametrize(("module", "function", "domain"), [
    (tax_intake, "next_questions", "profile"),
    (tax_profile, "list_facts", "profile"),
    (tax_sources, "handle_sources_status", "sources"),
    (tax_payments, "list_live_payments", "payments"),
    (tax_payments, "compute_included_in_filing", "payments"),
    (tax_payments, "payment_readiness_blockers", "payments"),
    (tax_prior_year, "list_live_carryforwards", "carryforwards"),
    (tax_prior_year, "compute_included_in_filing", "carryforwards"),
    (tax_adjustments, "adjustment_warnings", "adjustments"),
    (tax_doc_reconcile, "expected", "documents"),
    (tax_bridge, "snapshot_staleness", "snapshot"),
    (ledger_cmd, "compute_ledger_health", "ledger"),
])
def test_absent_optional_function_is_explicitly_not_evaluable(db_path, monkeypatch, module, function, domain):
    with monkeypatch.context() as missing_api:
        missing_api.delattr(module, function)
        with connect(db_path) as conn:
            data = _readiness(conn)
            summary = tax_readiness.handle_readiness(Namespace(year=YEAR), conn)["summary"]
    assert data["context"]["inputs"][domain] == "not_evaluable"
    assert summary["ok"] is False and summary["not_evaluable"] >= 1
    _assert_contract(data)


def test_explain_uses_shared_attachment_and_default_omits_row_ids(db_path, monkeypatch):
    calls = []

    def attach(data, rows, key):
        calls.append((list(rows), key))
        return common.attach_explain(data, rows, key)

    monkeypatch.setattr(tax_readiness, "attach_explain", attach)
    with connect(db_path) as conn:
        txn_id = _txn(conn, use_type=None)
        profile = tax_profile.set_fact(
            conn, YEAR, "assets.digital_assets", False, status="needs_reconfirm", source="prior_year",
        )
        plain = _readiness(conn)
        assert calls == []
        explained = _readiness(conn, explain=True)
    assert all("row_ids" not in row for row in plain["blockers"])
    assert len(calls) == 1 and calls[0][1] == "blockers"
    assert all(row["row_ids"] == sorted(set(row["row_ids"])) for row in explained["blockers"])
    ledger = next(row for row in explained["blockers"] if row["kind"] == "ledger_null_use_type_active")
    assert txn_id in ledger["row_ids"]
    reconfirm = next(row for row in explained["blockers"] if row["kind"] == "profile_needs_reconfirm")
    assert profile["id"] in reconfirm["row_ids"]
    assert [{key: value for key, value in row.items() if key != "row_ids"} for row in explained["blockers"]] == plain["blockers"]


def test_frozen_snapshot_is_current_then_ledger_edit_makes_it_stale(db_path):
    with connect(db_path) as conn:
        txn_id = _txn(conn)
        frozen = tax_bridge.freeze_filing_export(conn, YEAR, allow_blockers=True, reason="readiness fixture freeze")
        owning_current = tax_bridge.snapshot_staleness(conn, YEAR)
        current = _readiness(conn)
        conn.execute("UPDATE transactions SET amount_cents=-2400 WHERE id=?", (txn_id,))
        conn.commit()
        owning_stale = tax_bridge.snapshot_staleness(conn, YEAR)
        stale = _readiness(conn)
    assert owning_current["stale"] is False
    assert current["snapshot"]["id"] == frozen["snapshot"]["id"]
    assert current["snapshot"]["sha256"] == owning_current["sha256"]
    assert current["snapshot"]["stale"] is False
    assert owning_stale["stale"] is True
    assert txn_id in owning_stale["changed_row_ids"]
    assert stale["snapshot"]["id"] == current["snapshot"]["id"]
    assert stale["snapshot"]["sha256"] == current["snapshot"]["sha256"]
    assert stale["snapshot"]["stale"] is True
    with connect(db_path) as conn:
        report = tax_readiness.handle_readiness(Namespace(year=YEAR), conn)
    assert report["summary"]["snapshot_stale"] is True and report["summary"]["ok"] is False
    assert report["data"]["snapshot"]["stale"] is True
    assert f"Snapshot {frozen['snapshot']['id']}: stale" in report["cli_report"]


def test_current_snapshot_is_not_reported_stale_by_handler(db_path):
    with connect(db_path) as conn:
        _txn(conn)
        frozen = tax_bridge.freeze_filing_export(conn, YEAR, allow_blockers=True, reason="readiness fixture freeze")
        report = tax_readiness.handle_readiness(Namespace(year=YEAR), conn)
    assert report["summary"]["snapshot_stale"] is False
    assert f"Snapshot {frozen['snapshot']['id']}: current" in report["cli_report"]


def test_readiness_surfaces_every_blocker_kind_freeze_enforces(db_path, tmp_path, monkeypatch):
    # Audit scenario: needs-review 1099-DIV plus a home-rent ruling under the simplified method.
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    qualified = "Qualified dividends 100.01"
    pdf = _write_pdf(tmp_path / "dividends.pdf", [f"{ORDINARY}\n{qualified}", TRADE])
    payload = _payload()
    payload["boxes"][1].update(value_cents=10001, text=qualified)
    with connect(db_path) as conn:
        _seed_ledger(conn)
        document = _import(conn, pdf, payload)["document"]
        assert document["status"] == "needs_review"
        _seed_ruling(conn, home=True)
        tax_profile.set_fact(conn, YEAR, "home_office.method", "simplified", status="attested", source="user")
        tax_profile.set_fact(conn, YEAR, "home_office.office_sqft", 150, status="attested", source="user")
        conn.commit()
        exported = tax_bridge.build_filing_export(conn, YEAR)["blockers"]
        readiness = tax_readiness.handle_readiness(Namespace(year=YEAR), conn)
        with pytest.raises(ValidationError) as frozen:
            tax_bridge.freeze_filing_export(conn, YEAR)
    export_kinds = {item["kind"] for item in exported}
    assert frozen.value.error_code == "filing_export_blocked"
    assert {f"document_unverified_{document['id']}", "home_office_double_count"} <= export_kinds
    assert any(kind.startswith("entry_not_ready_") for kind in export_kinds)
    data = readiness["data"]
    assert data["context"]["inputs"]["filing_export"] == "evaluated"
    kinds = _kinds(data)
    assert {f"document_unverified_{document['id']}", "home_office_double_count"} <= kinds
    assert any(kind.startswith("entry_not_ready_") for kind in kinds)
    for kind in export_kinds:
        assert kind in kinds or f"ledger_{kind}" in kinds or kind.startswith("document_missing_"), kind
    assert readiness["summary"]["ok"] is False
    ids = [item["id"] for item in data["blockers"]]
    assert len(ids) == len(set(ids))
    assert all(item["next_command"] and item["detail"] for item in data["blockers"])
    _assert_contract(data)


def test_unanswered_election_next_command_is_runnable(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "elections.qbi_aggregation", {"choice": ""}, status="attested", source="user")
        conn.commit()
        data = _readiness(conn)
    blocker = next(item for item in data["blockers"] if item["kind"].startswith("election_unanswered_"))
    assert "<" not in blocker["next_command"] and "--value" not in blocker["next_command"]
    _assert_contract(data)


def test_home_office_profile_blocker_commands_are_runnable_and_ids_distinct(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "home_office.method", "actual", status="attested", source="user")
        conn.commit()
        exported = [item["id"] for item in tax_bridge.build_filing_export(conn, YEAR)["blockers"]
                    if item["id"] == "home_office_actual_missing_sqft"]
        data = _readiness(conn)
    assert len(exported) == 2  # the export reuses one id for office_sqft and total_sqft
    missing = [item for item in data["blockers"] if item["kind"] == "home_office_actual_missing_sqft"]
    assert len(missing) == 2
    assert all(item["next_command"].startswith("finance_cli tax profile get --year") for item in missing)
    _assert_contract(data)


def test_unsupported_tax_year_degrades_instead_of_crashing(db_path):
    with connect(db_path) as conn:
        data = tax_readiness.aggregate_readiness(conn, 2019, today=TODAY)
        summary = tax_readiness.handle_readiness(Namespace(year=2019), conn)["summary"]
    assert any(item["kind"] == "tables_unshipped_year" for item in data["blockers"])
    assert data["context"]["inputs"]["filing_export"] == "not_evaluable"
    assert summary["ok"] is False and summary["not_evaluable"] >= 1
    _assert_contract(data)


def test_two_home_office_ruling_conflicts_have_distinct_blocker_ids(db_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        first = _seed_ruling(conn, home=True)
        row = dict(conn.execute("SELECT * FROM rulings WHERE id = ?", (first,)).fetchone())
        row.update(id="export-ruling-utilities", label="Home utilities",
                   intake_fact_key="expense_policy.home_utilities")
        conn.execute(
            f"INSERT INTO rulings ({','.join(row)}) VALUES ({','.join('?' for _ in row)})", tuple(row.values()),
        )
        tax_profile.set_fact(conn, YEAR, "home_office.method", "simplified", status="attested", source="user")
        tax_profile.set_fact(conn, YEAR, "home_office.office_sqft", 150, status="attested", source="user")
        conn.commit()
        exported = tax_bridge.build_filing_export(conn, YEAR)["blockers"]
        data = _readiness(conn)
    assert [item["id"] for item in exported].count("home_office_double_count") == 2
    doubled = [item for item in data["blockers"] if item["kind"] == "home_office_double_count"]
    assert len(doubled) == 2
    assert len({item["id"] for item in doubled}) == 2
    _assert_contract(data)


def test_election_problem_is_reported_once_by_the_profile_owner(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "elections.de_minimis_safe_harbor", "elect",
                             status="needs_reconfirm", source="prior_year")
        conn.commit()
        exported = {item["id"] for item in tax_bridge.build_filing_export(conn, YEAR)["blockers"]}
        data = _readiness(conn)
    assert "entry_not_ready_election.de_minimis_safe_harbor" in exported
    ids = {item["id"] for item in data["blockers"]}
    assert "profile:elections.de_minimis_safe_harbor" in ids
    assert not any("election.de_minimis_safe_harbor" in item and item.startswith("export:") for item in ids)
    _assert_contract(data)


def test_export_blockers_already_owned_by_readiness_are_not_duplicated(db_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        data = _readiness(conn)
        exported = tax_bridge.build_filing_export(conn, YEAR)["blockers"]
    ledger_kinds = {item["kind"] for item in exported if f"ledger_{item['kind']}" in _kinds(data)}
    assert ledger_kinds
    assert not ledger_kinds & _kinds(data)
    assert not any(item["id"].startswith(f"export:{kind}") for item in data["blockers"] for kind in ledger_kinds)


def test_filing_export_input_is_not_evaluable_without_its_builder(db_path, monkeypatch):
    with monkeypatch.context() as missing_api:
        missing_api.delattr(tax_bridge, "build_filing_export")
        with connect(db_path) as conn:
            data = _readiness(conn)
    assert data["context"]["inputs"]["filing_export"] == "not_evaluable"


def test_readiness_is_deterministic_and_read_only(db_path):
    with connect(db_path) as conn:
        _txn(conn, use_type=None)
        _source(conn)
        before = conn.total_changes
        first = _readiness(conn, explain=True)
        second = _readiness(conn, explain=True)
        assert conn.total_changes == before
    assert first == second
    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)
    _assert_contract(first)


def test_cli_registration_is_ungated_and_context_reports_resolved_path_and_year_rows(db_path, capsys):
    with connect(db_path) as conn:
        _txn(conn, "in-year-first")
        _txn(conn, "in-year-second", day="2025-12-31")
        _txn(conn, "out-of-year", day="2024-12-31")
        assert tax_profile.get_fact(conn, YEAR, "prep.mode") is None
        args = build_parser().parse_args(["tax", "readiness", "--year", str(YEAR), "--explain"])
        assert args.command_name == "tax.readiness"
        assert not getattr(args.func, "_prep_gated", False)
        result = args.func(args, conn)
        assert {"data", "summary", "cli_report"} <= result.keys()
        assert result["data"]["context"]["db_path"] == str(db_path.resolve())
        assert result["data"]["context"]["rows"] == 2
        assert result["data"]["context"]["txn_rows_in_year"] == 2
        assert str(db_path.resolve()) in result["cli_report"]
        assert "2" in result["cli_report"]
    assert main(["tax", "readiness", "--year", str(YEAR)]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "success"
    assert payload["command"] == "tax.readiness"
    assert payload["data"]["context"]["db_path"] == str(db_path.resolve())
    assert payload["data"]["context"]["txn_rows_in_year"] == 2
    assert all("row_ids" not in row for row in payload["data"]["blockers"])
    _assert_contract(payload["data"])
    assert main(["tax", "readiness", "--year", str(YEAR), "--format", "cli"]) == 0
    report = capsys.readouterr().out
    assert str(db_path.resolve()) in report
    assert "2" in report
