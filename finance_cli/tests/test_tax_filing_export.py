from __future__ import annotations

import hashlib
import json
from argparse import Namespace
from collections import Counter
from datetime import date
from pathlib import Path

import jsonschema
import pytest

from finance_cli import rulings, tax_bridge, tax_payments, tax_prior_year, tax_profile, taxdocs
from finance_cli.__main__ import build_parser, main
from finance_cli.commands import biz_cmd, tax_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.tests.test_tax_doc_cmd import _import, _payload, _write_pdf
from finance_cli.tests._tax_review_fixtures import agency_record


YEAR = 2025
SCHEMA_PATH = Path(__file__).parents[1] / "data" / "tax" / "entry_payload.v1.json"


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


@pytest.fixture()
def rules_path(tmp_path: Path) -> Path:
    path = tmp_path / "rules.yaml"
    path.write_text("keyword_rules: []\nsplit_rules: []\n", encoding="utf-8")
    return path


def _enable_prep(conn, year=YEAR) -> None:
    tax_profile.set_fact(conn, year, "prep.mode", "self_prep", status="attested", source="user")
    tax_profile.set_fact(
        conn, year, "prep.ack",
        {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00",
         "statement_sha256": hashlib.sha256(tax_profile.prep_ack_text().encode()).hexdigest()},
        status="attested", source="user",
    )
    conn.commit()


def _txn(conn, row_id, amount, category="export-advertising", **overrides) -> str:
    values = {
        "id": row_id, "date": "2025-03-01", "description": row_id,
        "amount_cents": amount, "category_id": category, "source": "manual",
        "use_type": "Business", "is_active": 1, "is_payment": 0,
    }
    values.update(overrides)
    columns = list(values)
    conn.execute(
        f"INSERT INTO transactions ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
        tuple(values[column] for column in columns),
    )
    return row_id


def _seed_ledger(conn) -> None:
    conn.executemany(
        "INSERT INTO categories (id, name, is_income) VALUES (?, ?, ?)",
        [("export-income", "Export Income", 1), ("export-advertising", "Export Advertising", 0),
         ("export-meals", "Export Meals", 0), ("export-cogs", "Export COGS", 0),
         ("export-unmapped", "Export Unmapped", 0)],
    )
    conn.executemany(
        "INSERT INTO schedule_c_map "
        "(id, category_id, schedule_c_line, line_number, deduction_pct, tax_year) VALUES (?, ?, ?, ?, ?, ?)",
        [("export-map-ad", "export-advertising", "Advertising", "8", 1.0, YEAR),
         ("export-map-meals", "export-meals", "Deductible meals", "24b", 0.5, YEAR),
         ("export-map-cogs", "export-cogs", "COGS (Part III)", "42", 1.0, YEAR)],
    )
    _txn(conn, "receipt", 200_000, "export-income")
    _txn(conn, "customer-refund", -3_001, "export-income")
    _txn(conn, "advertising", -10_001)
    _txn(conn, "advertising-refund", 1_001)
    _txn(conn, "meal-a", -5_001, "export-meals")
    _txn(conn, "meal-b", -2_002, "export-meals")
    _txn(conn, "cogs", -20_000, "export-cogs")
    _txn(conn, "personal", -999, use_type="Personal")
    _txn(conn, "transfer", 88_000, "export-income", is_payment=1)
    _txn(conn, "inactive-parent", -7_777, is_active=0)
    _txn(conn, "unmapped", -432, "export-unmapped")
    _txn(conn, "unclassified", -321, use_type=None)
    _txn(conn, "previous-year", 999_999, "export-income", date="2024-12-31")
    _txn(conn, "next-year", 999_999, "export-income", date="2026-01-01")
    conn.commit()


def _export_lines(payload) -> dict:
    schedule = payload["schedule_c"]
    return {
        **schedule["derived"], **schedule["expenses"],
        "line_1": schedule["income"]["line_1"],
        "line_2": schedule["income"]["line_2_returns"],
        "line_30": schedule["line_30_home_office"],
        "line_31": schedule["line_31"],
    }


def _freeze(conn, rules_path, year=YEAR) -> dict:
    return tax_bridge.freeze_filing_export(
        conn, year, rules_path=rules_path, allow_blockers=True,
        reason="Preserve unresolved inputs for review, not filing",
    )


def _entry_for(payload, kind, provenance_id) -> dict:
    matches = [entry for entry in payload["entry_payload"]
               if entry["kind"] == kind and provenance_id in entry["provenance_ids"]]
    assert len(matches) == 1, matches
    return matches[0]


def _seed_carryforward(conn, row_id, evidence="SRC", confirmed=1) -> None:
    conn.execute(
        "INSERT INTO carryforwards "
        "(id, from_tax_year, to_tax_year, item, jurisdiction, amount_cents, evidence_class, "
        "source_pdf_sha256, page_cite, confirmed) VALUES (?, 2024, 2025, 'capital_loss_lt', "
        "'US-FED', 12000, ?, ?, 'PDF p6 Schedule D worksheet', ?)",
        (row_id, evidence, "ab" * 32, confirmed),
    )


def _seed_payment(conn, row_id, *, verification="agency_record", designated=1, origin="user") -> None:
    conn.execute(
        "INSERT INTO tax_payments "
        "(id, tax_year, jurisdiction, kind, amount_cents, paid_on, designated_year, "
        "verification, designation_verified, origin, evidence_sha256) "
        "VALUES (?, 2025, 'US-FED', 'estimated', 25000, '2025-04-15', 2025, ?, ?, ?, ?)",
        (row_id, verification, designated, origin, agency_record(conn)),
    )


def _seed_ruling(conn, *, home=False) -> str:
    _txn(conn, "ruling-expense", -20_001, "export-advertising", use_type="Personal",
         description="Landlord LLC" if home else "Mixed phone service")
    conn.execute(
        "INSERT INTO rulings "
        "(id, label, status, match_scope, match_spec, category_id, business_pct_bp, treatment, "
        "schedule_c_line, effective_from, source, intake_fact_key) "
        "VALUES ('export-ruling', ?, 'active', 'vendor', ?, 'export-advertising', 5000, "
        "'filing_adjustment', ?, '2025-01-01', 'user', ?)",
        ("Home rent" if home else "Mixed phone",
         json.dumps({"description_contains": ["Landlord" if home else "Mixed phone"]}),
         "30" if home else "25", "expense_policy.home_rent" if home else "expense_policy.phone"),
    )
    conn.commit()
    return "export-ruling"


def test_every_year_row_is_partitioned_once_with_canonical_and_raw_cents(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        rows = {row["id"]: row["amount_cents"] for row in conn.execute(
            "SELECT id, amount_cents FROM transactions WHERE date >= '2025-01-01' AND date <= '2025-12-31'"
        )}

    assert {row["id"]: row["amount_cents"] for row in payload["ledger_rows"]} == rows
    partition_ids = [row_id for group in payload["row_partition"] for row_id in group["row_ids"]]
    assert Counter(partition_ids) == Counter({row_id: 1 for row_id in rows})
    for group in payload["row_partition"]:
        assert group["ledger_amount_cents"] == sum(rows[row_id] for row_id in group["row_ids"])
        assert group["ledger_cents"] == sum(row["deductible_cents"] for row in group["contributions"])
    excluded = set(payload["schedule_c"]["excluded"]["row_ids"])
    assert {"personal", "transfer", "inactive-parent", "unmapped", "unclassified"} <= excluded
    filing_ids = {row_id for line in _export_lines(payload).values() for row_id in line["row_ids"]}
    assert not filing_ids.intersection(excluded)
    assert "previous-year" not in partition_ids
    assert "next-year" not in partition_ids


def test_every_line_matches_schedule_c_snapshot_and_biz_tax_before_adjustments(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        config = tax_profile.get_tax_config(conn, YEAR)
        canonical = tax_bridge.schedule_c_snapshot(
            conn, start=date(YEAR, 1, 1), end=date(YEAR, 12, 31), tax_year=YEAR,
            config=config, rules_path=rules_path,
        )
        business = biz_cmd.handle_tax(Namespace(
            year=str(YEAR), month=None, quarter=None, explain=True,
            schedule_c_only=True, filing_status=None, format="json",
        ), conn)["data"]
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)

    lines = _export_lines(payload)
    biz_lines = {str(line["line_number"]): line for line in business["lines"]}
    for line in canonical["lines"]:
        exported = lines[f"line_{line['line_number']}"]
        assert exported["ledger_cents"] == line["deductible_cents"] == biz_lines[str(line["line_number"])]["deductible_cents"]
        assert exported["filing_cents"] == exported["ledger_cents"]
        assert exported["row_ids"] == line["row_ids"]
        assert sum(row["deductible_cents"] for row in exported["contributions"]) == exported["ledger_cents"]
        assert exported["rule"]
    assert lines["line_24b"]["ledger_cents"] == 3_502
    assert lines["line_8"]["ledger_cents"] == 9_000
    assert lines["line_31"]["ledger_cents"] == 164_497


def test_customer_refunds_are_line_2_never_netted_into_line_1(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    income = payload["schedule_c"]["income"]
    assert income["line_1"]["ledger_cents"] == 200_000
    assert income["line_1"]["row_ids"] == ["receipt"]
    assert income["line_2_returns"]["ledger_cents"] == 3_001
    assert income["line_2_returns"]["row_ids"] == ["customer-refund"]


def test_repeated_exports_are_hash_stable_and_read_only(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        changes = conn.total_changes
        first = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        second = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        assert conn.total_changes == changes
        assert conn.execute("SELECT COUNT(*) FROM tax_filing_snapshots").fetchone()[0] == 0
    assert first == second
    assert first["meta"]["sha256"] == first["snapshot"]["sha256"]
    assert first["snapshot"]["id"] is None
    assert first["meta"]["ledger_fingerprint"]
    assert first["meta"]["profile_fingerprint"]


def test_freeze_refuses_blockers_and_requires_persisted_override_reason(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        assert tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)["blockers"]
        for options in ({}, {"allow_blockers": True}, {"allow_blockers": True, "reason": "  "}):
            with pytest.raises(ValidationError):
                tax_bridge.freeze_filing_export(conn, YEAR, rules_path=rules_path, **options)
            assert conn.execute("SELECT COUNT(*) FROM tax_filing_snapshots").fetchone()[0] == 0
        frozen = tax_bridge.freeze_filing_export(
            conn, YEAR, rules_path=rules_path, allow_blockers=True,
            reason="CPA will resolve blockers before entry", note="Review copy",
        )
        stored = dict(conn.execute("SELECT * FROM tax_filing_snapshots").fetchone())
    assert stored["id"] == frozen["snapshot"]["id"]
    assert stored["blocker_override_reason"] == "CPA will resolve blockers before entry"
    assert stored["note"] == "Review copy"
    assert json.loads(stored["blockers_json"]) == frozen["blockers"]
    assert json.loads(stored["payload_json"])["snapshot"]["sha256"] == frozen["snapshot"]["sha256"]


def test_post_freeze_edit_is_named_by_verify_and_latest_staleness(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        frozen = _freeze(conn, rules_path)
        snapshot_id = frozen["snapshot"]["id"]
        assert tax_bridge.verify_filing_snapshot(conn, snapshot_id, rules_path=rules_path)["stale"] is False
        conn.execute("UPDATE transactions SET amount_cents = amount_cents - 100 WHERE id = 'meal-a'")
        conn.commit()
        verified = tax_bridge.verify_filing_snapshot(conn, snapshot_id, rules_path=rules_path)
        latest = tax_bridge.snapshot_staleness(conn, YEAR, rules_path=rules_path)
    for result in (verified, latest):
        assert result["stale"] is True
        assert result["changed_row_ids"] == ["meal-a"]
        assert result["profile_changed"] is False
        assert result["payload_changed"] is True


def test_post_freeze_profile_edit_is_distinguished_from_ledger_edit(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        frozen = _freeze(conn, rules_path)
        tax_profile.set_fact(conn, YEAR, "elections.de_minimis_safe_harbor", "elect",
                             status="attested", source="user")
        conn.commit()
        result = tax_bridge.verify_filing_snapshot(conn, frozen["snapshot"]["id"], rules_path=rules_path)
    assert result["stale"] is True
    assert result["changed_row_ids"] == []
    assert result["profile_changed"] is True
    assert result["payload_changed"] is True


def test_closeout_only_answer_after_a_freeze_leaves_the_snapshot_current(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        frozen = _freeze(conn, rules_path)
        tax_profile.set_fact(conn, YEAR, "payments.estimated_payments_made", False, status="attested", source="user")
        conn.commit()
        closeout_only = tax_bridge.verify_filing_snapshot(conn, frozen["snapshot"]["id"], rules_path=rules_path)
        # Schedule C line I is on the return, so its answer is part of what the snapshot hashes.
        tax_profile.set_fact(conn, YEAR, "business.payments_requiring_1099", False, status="attested", source="user")
        conn.commit()
        on_return = tax_bridge.verify_filing_snapshot(conn, frozen["snapshot"]["id"], rules_path=rules_path)
    assert (closeout_only["status"], closeout_only["profile_changed"]) == ("current", False)
    assert (on_return["status"], on_return["profile_changed"]) == ("stale", True)


def test_active_filing_ruling_is_emitted_directly_without_adjustment_copy(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        ruling_id = _seed_ruling(conn)
        active = rulings.list_filing_adjustments(conn, YEAR)
        assert active[0]["matched_txn_ids"] == ["ruling-expense"]
        assert active[0]["allocated_business_cents"] == -10_001
        before = conn.execute("SELECT COUNT(*) FROM tax_adjustments").fetchone()[0]
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        assert conn.execute("SELECT COUNT(*) FROM tax_adjustments").fetchone()[0] == before == 0
    line = payload["schedule_c"]["expenses"]["line_25"]
    assert line["ledger_cents"] == 0
    assert line["filing_cents"] == 10_001
    assert [adjustment["ruling_id"] for adjustment in line["adjustments"]] == [ruling_id]
    assert payload["schedule_c"]["line_31"]["filing_cents"] == 154_496
    assert any(ruling_id in entry["provenance_ids"] for entry in payload["entry_payload"])


def test_home_office_double_count_blocks_and_never_adds_conflicting_ruling(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        ruling_id = _seed_ruling(conn, home=True)
        tax_profile.set_fact(conn, YEAR, "home_office.method", "simplified", status="attested", source="user")
        tax_profile.set_fact(conn, YEAR, "home_office.office_sqft", 150, status="attested", source="user")
        conn.commit()
        canonical = tax_bridge.schedule_c_snapshot(
            conn, start=date(YEAR, 1, 1), end=date(YEAR, 12, 31), tax_year=YEAR,
            config=tax_profile.get_tax_config(conn, YEAR), rules_path=rules_path,
        )
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    assert "home_office_double_count" in {blocker["code"] for blocker in payload["blockers"]}
    double_count = next(blocker for blocker in payload["blockers"] if blocker["code"] == "home_office_double_count")
    assert " or " not in double_count["next_command"]
    assert double_count["next_command"].startswith("finance_cli rulings retire --id ")
    assert "tax profile set" in double_count["alternative_command"]
    home = payload["schedule_c"]["line_30_home_office"]
    assert home["ledger_cents"] == canonical["line_30_home_office_cents"] == 75_000
    assert home["filing_cents"] == 75_000
    assert payload["schedule_c"]["line_31"]["filing_cents"] == canonical["line_31_net_profit_cents"]
    assert any(adjustment.get("ruling_id") == ruling_id for adjustment in home["adjustments"])


def test_entry_schema_covers_real_document_boxes_carryforwards_payments_and_elections(db_path, rules_path, tmp_path):
    pdf = _write_pdf(tmp_path / "dividends.pdf")
    with connect(db_path) as conn:
        _seed_ledger(conn)
        document = _import(conn, pdf)["document"]
        assert document["status"] == "verified"
        _seed_carryforward(conn, "carry-ready")
        _seed_payment(conn, "payment-ready")
        _seed_payment(conn, "payment-unverified", verification="none", designated=0)
        _seed_payment(conn, "payment-prefill", verification="user_attested", origin="software_prefill")
        tax_profile.set_fact(conn, YEAR, "elections.de_minimis_safe_harbor", "elect",
                             status="attested", source="user")
        conn.commit()
        assert tax_prior_year.list_live_carryforwards(conn, YEAR)[0]["included_in_filing"] is True
        payments = {row["id"]: row for row in tax_payments.list_live_payments(conn, YEAR)}
        assert payments["payment-ready"]["included_in_filing"] is True
        assert payments["payment-unverified"]["included_in_filing"] is False
        assert payments["payment-prefill"]["included_in_filing"] is False
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        boxes = taxdocs.get_document(conn, document["id"])["boxes"]

    jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(payload)
    assert {"amount", "document_box", "carryforward", "payment", "election"} <= {
        entry["kind"] for entry in payload["entry_payload"]
    }
    for box in boxes:
        entry = _entry_for(payload, "document_box", box["id"])
        assert document["id"] in entry["provenance_ids"]
        assert entry["amount_cents"] == box["value_cents"]
        assert entry["entry_ready"] is True
    carry = _entry_for(payload, "carryforward", "carry-ready")
    assert (carry["amount_cents"], carry["evidence_class"], carry["entry_ready"]) == (12_000, "SRC", True)
    payment = _entry_for(payload, "payment", "payment-ready")
    assert payment["amount_cents"] == 25_000
    assert payment["included_in_filing"] is True
    assert len([entry for entry in payload["entry_payload"] if entry["kind"] == "payment"]) == 1
    election = _entry_for(payload, "election", "fact:elections.de_minimis_safe_harbor")
    assert election["choice"] == "elect"
    assert election["entry_ready"] is True
    assert election["entry_key"] in payload["elections"]
    keys = [entry["entry_key"] for entry in payload["entry_payload"]]
    assert len(keys) == len(set(keys))


@pytest.mark.parametrize("evidence,confirmed", [("INF", 1), ("OPEN", 1), ("SRC", 0)])
def test_nonready_carryforwards_and_elections_are_blocked_not_entry_ready(db_path, rules_path, evidence, confirmed):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _seed_carryforward(conn, "carry-not-ready", evidence=evidence, confirmed=confirmed)
        tax_profile.set_fact(conn, YEAR, "elections.unresolved", "elect", status="unknown", source="user")
        conn.commit()
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(payload)
    carry = _entry_for(payload, "carryforward", "carry-not-ready")
    election = _entry_for(payload, "election", "fact:elections.unresolved")
    for entry in (carry, election):
        assert entry["entry_ready"] is False
        assert entry["do_not_enter"] is True
        assert entry["entry_key"] in payload["do_not_enter"]
        assert any(entry["entry_key"] in json.dumps(blocker) for blocker in payload["blockers"])


def test_unverified_real_document_boxes_are_nonready_and_blocked(db_path, rules_path, tmp_path):
    text = "Qualified dividends 100.01"
    pdf = _write_pdf(tmp_path / "unresolved-dividends.pdf", [f"Ordinary dividends 100.00\n{text}"])
    extraction = _payload()
    extraction["boxes"][1].update(value_cents=10_001, text=text)
    with connect(db_path) as conn:
        _seed_ledger(conn)
        document = _import(conn, pdf, extraction)["document"]
        assert document["status"] == "needs_review"
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    for box in document["boxes"]:
        entry = _entry_for(payload, "document_box", box["id"])
        assert entry["entry_ready"] is False
        assert entry["do_not_enter"] is True
        assert entry["entry_key"] in payload["do_not_enter"]
    assert any(document["id"] in json.dumps(blocker) for blocker in payload["blockers"])
    jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(payload)


def test_cli_and_mcp_dispatch_are_prep_gated_before_export(db_path, monkeypatch, capsys):
    def unexpected_export(*args, **kwargs):
        pytest.fail("filing export must not execute before the prep-mode check")

    monkeypatch.setattr(tax_bridge, "build_filing_export", unexpected_export)
    with connect(db_path) as conn:
        handler = tax_cmd.gated_leaf_handler("tax.filing-export")
        with pytest.raises(ValidationError) as error:
            handler(Namespace(year=YEAR, commit=False, reason=None), conn)
        assert error.value.error_code == "prep_mode_required"
    code = main(["tax", "filing-export", "--year", str(YEAR), "--output-format", "both"])
    result = json.loads(capsys.readouterr().out)
    assert code != 0
    assert result["error_code"] == "prep_mode_required"


def test_cli_output_formats_produce_same_hash_and_markdown(db_path, rules_path, capsys):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _enable_prep(conn)
    hashes = []
    # An explicit --format json keeps the envelope for md, before or after --output-format.
    for argv in (["--output-format", "json"], ["--format", "json", "--output-format", "md"],
                 ["--output-format", "md", "--format", "json"], ["--output-format", "both"]):
        assert main(["tax", "filing-export", "--year", str(YEAR), *argv]) == 0
        result = json.loads(capsys.readouterr().out)
        assert result["status"] == "success"
        hashes.append(result["data"]["snapshot"]["sha256"])
        assert "Schedule C" in result["cli_report"]
    assert len(set(hashes)) == 1


@pytest.mark.parametrize("surface", ["parser", "mcp"])
def test_verify_gates_actual_snapshot_year_not_requested_or_default_year(db_path, rules_path, surface):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        frozen = _freeze(conn, rules_path)
        snapshot_id = frozen["snapshot"]["id"]
        _enable_prep(conn, YEAR + 1)
        if surface == "parser":
            args = build_parser().parse_args([
                "tax", "filing-export", "--year", str(YEAR + 1), "--verify", str(snapshot_id),
            ])
            handler = args.func
        else:
            args = Namespace(year=YEAR + 1, verify=str(snapshot_id), freeze=False,
                             output_format="json", commit=False, reason=None)
            handler = tax_cmd.gated_leaf_handler("tax.filing-export")
        with pytest.raises(ValidationError) as error:
            handler(args, conn)
        assert error.value.error_code == "prep_mode_required"
        _enable_prep(conn, YEAR)
        verified = handler(args, conn)["data"]
        assert verified["stale"] is False
        assert verified["changed_row_ids"] == []
        args.year = None
        assert handler(args, conn)["data"]["stale"] is False


def test_only_approved_manual_adjustments_change_filing_lines_and_proposals_warn(db_path, rules_path):
    from finance_cli import tax_adjustments

    with connect(db_path) as conn:
        _seed_ledger(conn)
        _enable_prep(conn)
        base = {
            "year": YEAR, "form": "ScheduleC", "line": "8", "kind": "manual",
            "commit": True, "reason": "Documented return-only advertising correction",
        }
        approved_id = tax_adjustments.handle_adjustments_propose(
            Namespace(**base, amount_cents=1_200), conn,
        )["data"]["adjustment"]["id"]
        tax_adjustments.handle_adjustments_approve(
            Namespace(year=YEAR, adjustment_id=approved_id, actor="user",
                      commit=True, reason="Reviewed and approved workpaper"), conn,
        )
        proposed_id = tax_adjustments.handle_adjustments_propose(
            Namespace(**base, amount_cents=9_999), conn,
        )["data"]["adjustment"]["id"]
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)

    advertising = payload["schedule_c"]["expenses"]["line_8"]
    assert advertising["ledger_cents"] == 9_000
    assert advertising["filing_cents"] == 10_200
    assert [adjustment["id"] for adjustment in advertising["adjustments"]] == [approved_id]
    assert advertising["adjustments"][0]["cents"] == 1_200
    assert payload["schedule_c"]["line_31"]["ledger_cents"] == 164_497
    assert payload["schedule_c"]["line_31"]["filing_cents"] == 163_297
    assert any(approved_id in entry["provenance_ids"] for entry in payload["entry_payload"])
    assert all(proposed_id not in entry["provenance_ids"] for entry in payload["entry_payload"])
    assert any(warning.get("kind") == "proposed_adjustment" and
               warning.get("adjustment_id") == proposed_id
               for warning in payload["warnings"] if isinstance(warning, dict))


def test_business_income_tax_payment_is_excluded_from_schedule_c_without_a_blocker(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE id IN ('unclassified', 'unmapped')")
        conn.execute("INSERT OR IGNORE INTO categories (id, name) VALUES ('export-taxes', 'Taxes')")
        taxes = conn.execute("SELECT id FROM categories WHERE name = 'Taxes'").fetchone()["id"]
        _txn(conn, "irs-estimated", -15_000, taxes, description="IRS USATAXPYMT")
        conn.commit()
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    assert payload["blockers"] == []
    assert "irs-estimated" in payload["schedule_c"]["excluded"]["row_ids"]
    assert all("irs-estimated" not in line["row_ids"] for line in _export_lines(payload).values())


def test_a_preview_names_the_frozen_snapshot_it_matches_and_show_prints_the_frozen_payload(db_path, capsys):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE id IN ('unclassified', 'unmapped')")
        conn.commit()
        _enable_prep(conn)
    preview = ["tax", "filing-export", "--year", str(YEAR)]
    assert main(preview) == 0
    before = json.loads(capsys.readouterr().out)["data"]
    assert before["snapshot"]["frozen"] is False and before["snapshot"]["id"] is None
    assert before["snapshot"]["matches_frozen"] is None and before["snapshot"]["frozen_payload_command"] is None
    assert before["next"] == f"finance_cli tax filing-export --year {YEAR} --freeze"

    assert main([*preview, "--freeze"]) == 0
    frozen = json.loads(capsys.readouterr().out)["data"]
    snapshot_id = frozen["snapshot"]["id"]
    assert frozen["snapshot"] == {"id": snapshot_id, "sha256": frozen["meta"]["sha256"], "version": 1, "frozen": True}

    show = f"finance_cli tax filing-export --show {snapshot_id}"
    assert main(preview) == 0
    after = json.loads(capsys.readouterr().out)["data"]
    assert after["snapshot"]["matches_frozen"] == {"id": snapshot_id, "version": 1}
    assert after["snapshot"]["frozen_payload_command"] == show and after["next"] == show
    assert main([*preview, "--format", "cli"]) == 0
    assert (f"preview, not frozen; identical to frozen snapshot {snapshot_id} (version 1); its frozen payload: {show}"
            in capsys.readouterr().out)

    assert main(show.split()[1:]) == 0
    shown = json.loads(capsys.readouterr().out)["data"]
    assert shown["snapshot"]["id"] == snapshot_id and shown["entry_payload"] == frozen["entry_payload"]
    assert shown["next"] == f"finance_cli tax filing-export --verify {snapshot_id}"
    assert main([*show.split()[1:], "--format", "cli"]) == 0
    text = capsys.readouterr().out
    assert text.startswith(f"Frozen snapshot {snapshot_id} (version 1) TY{YEAR}: {frozen['meta']['sha256']}")
    assert "Schedule C line 8: Advertising" in text and "$90.00" in text


def test_clean_freezes_need_no_override_and_append_versioned_snapshots(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        conn.execute(
            "UPDATE transactions SET use_type = 'Personal' WHERE id IN ('unclassified', 'unmapped')"
        )
        conn.commit()
        preview = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        assert preview["blockers"] == []
        first = tax_bridge.freeze_filing_export(conn, YEAR, rules_path=rules_path, note="First review")
        first_stored = dict(conn.execute(
            "SELECT * FROM tax_filing_snapshots WHERE id = ?", (first["snapshot"]["id"],),
        ).fetchone())
        second = tax_bridge.freeze_filing_export(conn, YEAR, rules_path=rules_path, note="Second review")
        snapshots = [dict(row) for row in conn.execute(
            "SELECT * FROM tax_filing_snapshots WHERE tax_year = ? ORDER BY version", (YEAR,),
        )]
        assert dict(conn.execute(
            "SELECT * FROM tax_filing_snapshots WHERE id = ?", (first["snapshot"]["id"],),
        ).fetchone()) == first_stored

    assert first["snapshot"]["id"] != second["snapshot"]["id"]
    assert first["snapshot"]["sha256"] == second["snapshot"]["sha256"] == preview["snapshot"]["sha256"]
    assert [row["version"] for row in snapshots] == [1, 2]
    assert [row["supersedes_id"] for row in snapshots] == [None, first["snapshot"]["id"]]
    assert [row["note"] for row in snapshots] == ["First review", "Second review"]
    assert all(row["frozen"] == 1 and row["blocker_override_reason"] is None for row in snapshots)
    assert all(json.loads(row["blockers_json"]) == [] for row in snapshots)
    assert [json.loads(row["payload_json"])["snapshot"]["id"] for row in snapshots] == [
        first["snapshot"]["id"], second["snapshot"]["id"],
    ]


def test_output_directory_both_writes_canonical_json_and_matching_markdown(db_path, tmp_path, capsys):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _enable_prep(conn)
    directory = tmp_path / "filing-output"
    assert main([
        "tax", "filing-export", "--year", str(YEAR), "--output-format", "both",
        "--output-dir", str(directory),
    ]) == 0
    envelope = json.loads(capsys.readouterr().out)
    json_file = directory / f"filing-export-{YEAR}.json"
    markdown_file = directory / f"filing-export-{YEAR}.md"
    serialized = json_file.read_text(encoding="utf-8")
    saved = json.loads(serialized)
    assert serialized == json.dumps(saved, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    assert saved["snapshot"]["sha256"] == envelope["data"]["snapshot"]["sha256"]
    assert saved["meta"]["sha256"] == envelope["data"]["meta"]["sha256"]
    assert saved["schedule_c"] == envelope["data"]["schedule_c"]
    assert saved["entry_payload"] == envelope["data"]["entry_payload"]
    assert markdown_file.read_text(encoding="utf-8") == saved["markdown"] == envelope["cli_report"]
    assert "Schedule C" in saved["markdown"]
    jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(saved)


def test_other_expenses_carry_their_part_v_rows_into_the_payload_and_the_cli(db_path, capsys):
    """Line 27b lists Part V: one description (the category name) and amount per category mapped to other expenses."""
    with connect(db_path) as conn:
        _seed_ledger(conn)
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE id IN ('unclassified', 'unmapped')")
        conn.executemany("INSERT INTO categories (id, name, is_income) VALUES (?, ?, 0)",
                         [("export-software", "Software & Tools"), ("export-training", "Education & Training")])
        conn.executemany(
            "INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, deduction_pct, tax_year) "
            "VALUES (?, ?, 'Other expenses', '27b', 1.0, ?)",
            [("export-map-software", "export-software", YEAR), ("export-map-training", "export-training", YEAR)])
        _txn(conn, "saas-a", -26_400, "export-software")
        _txn(conn, "saas-b", -31_200, "export-software")
        _txn(conn, "course", -27_500, "export-training")
        conn.commit()
        _enable_prep(conn)
        payload = tax_bridge.build_filing_export(conn, YEAR)
    entry = next(item for item in payload["entry_payload"] if item["entry_key"] == "schedule_c.line_27b")
    assert entry["amount_cents"] == 85_100
    assert [(row["label"], row["amount_cents"], row["source_ids"]) for row in entry["statement_rows"]] == [
        ("Software & Tools", 57_600, ["saas-a", "saas-b"]), ("Education & Training", 27_500, ["course"])]
    jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(payload)
    assert main(["tax", "filing-export", "--year", str(YEAR), "--format", "cli"]) == 0
    text = capsys.readouterr().out
    lines = text.splitlines()
    at = next(index for index, line in enumerate(lines) if line.lstrip().startswith("schedule_c.line_27b"))
    assert "Part V: Software & Tools" in lines[at + 1] and "$576.00" in lines[at + 1]
    assert "Part V: Education & Training" in lines[at + 2] and "$275.00" in lines[at + 2]


def test_markdown_and_cli_name_the_payer_of_each_form_box(db_path, tmp_path, capsys):
    """Two forms of one type read apart: each box line names the payer the form was imported from."""
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _enable_prep(conn)
        _import(conn, _write_pdf(tmp_path / "broker.pdf"), _payload(issuer_name="Test Broker LLC"))
        conn.commit()
    assert main(["tax", "filing-export", "--year", str(YEAR), "--output-format", "md"]) == 0
    markdown = capsys.readouterr().out
    assert "| 1099-DIV from Test Broker LLC box 1a (page 1) | $100.00 |" in markdown
    assert main(["tax", "filing-export", "--year", str(YEAR), "--format", "cli"]) == 0
    assert "1099-DIV from Test Broker LLC box 1b (page 1)" in capsys.readouterr().out


def test_freeze_cli_lists_each_entry_key_and_amount_and_markdown_reads_in_dollars(db_path, capsys):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE id IN ('unclassified', 'unmapped')")
        conn.commit()
        _enable_prep(conn)
    assert main(["tax", "filing-export", "--year", str(YEAR), "--freeze", "--format", "cli"]) == 0
    frozen = capsys.readouterr().out
    assert main(["tax", "filing-export", "--year", str(YEAR), "--output-format", "md"]) == 0
    markdown = capsys.readouterr().out
    assert markdown.startswith(f"# Filing export — TY{YEAR}\n"), markdown
    lines = (("schedule_c.line_1", "Schedule C line 1: Gross receipts or sales", "$2,000.00"),
             ("schedule_c.line_8", "Schedule C line 8: Advertising", "$90.00"),
             ("schedule_c.line_24b", "Schedule C line 24b: Deductible meals", "$35.02"))
    for key, label, amount in lines:
        frozen_line = next(row for row in frozen.splitlines() if label in row)
        assert frozen_line.split()[0] == key and amount in frozen_line, frozen_line
        assert amount in next(row for row in markdown.splitlines() if label in row)
    assert "schedule_c.line_" not in markdown and "200000" not in markdown + frozen
    assert "frozen snapshot tfs_" in frozen


def _filing_ruling(conn, ruling_id, *, contains, category="export-advertising", line=None, bp=10_000,
                   fact_key="expense_policy.test") -> str:
    conn.execute(
        "INSERT INTO rulings "
        "(id, label, status, match_scope, match_spec, category_id, business_pct_bp, treatment, "
        "schedule_c_line, effective_from, source, intake_fact_key) "
        "VALUES (?, ?, 'active', 'vendor', ?, ?, ?, 'filing_adjustment', ?, '2025-01-01', 'user', ?)",
        (ruling_id, ruling_id, json.dumps({"description_contains": [contains]}), category, bp, line, fact_key),
    )
    conn.commit()
    return ruling_id


def test_standard_mileage_trips_export_without_ledger_lookup(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        tax_profile.set_fact(conn, YEAR, "business.mileage_method", "standard", status="attested", source="user")
        conn.execute(
            "INSERT INTO mileage_log (id, trip_date, miles, destination, business_purpose, vehicle_name, tax_year) "
            "VALUES ('trip-1', '2025-03-05', 100, 'Client site', 'Client meeting', 'primary', 2025)"
        )
        conn.commit()
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        frozen = _freeze(conn, rules_path)
        verified = tax_bridge.verify_filing_snapshot(conn, frozen["snapshot"]["id"], rules_path=rules_path)
    line_9 = payload["schedule_c"]["expenses"]["line_9"]
    assert line_9["row_ids"] == ["trip-1"]
    assert line_9["ledger_cents"] == line_9["filing_cents"] > 0
    assert line_9["ledger_amount_cents"] == 0
    group = next(item for item in payload["row_partition"] if item["key"] == "schedule_c.line_9")
    assert group["row_ids"] == [] and group["non_ledger_row_ids"] == ["trip-1"]
    assert group["ledger_cents"] == line_9["ledger_cents"]
    assert "trip-1" not in {row_id for item in payload["row_partition"] for row_id in item["row_ids"]}
    assert verified["stale"] is False


def test_ruling_matching_rows_already_on_schedule_c_is_not_double_counted(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        baseline = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
        ruling_id = _filing_ruling(conn, "ad-ruling", contains="advertising", line="8")
        active = rulings.list_filing_adjustments(conn, YEAR, exclude_txn_ids={"advertising", "advertising-refund"})
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    assert active[0]["matched_txn_ids"] == [] and active[0]["allocated_business_cents"] == 0
    assert sorted(active[0]["excluded_txn_ids"]) == ["advertising", "advertising-refund"]
    line = payload["schedule_c"]["expenses"]["line_8"]
    assert line["ledger_cents"] == line["filing_cents"] == 9_000
    assert line["adjustments"][0]["cents"] == 0
    assert line["adjustments"][0]["excluded_row_ids"] == ["advertising", "advertising-refund"]
    assert payload["schedule_c"]["line_31"]["filing_cents"] == baseline["schedule_c"]["line_31"]["filing_cents"]
    assert any(item["kind"] == "filing_ruling_rows_already_on_schedule_c" and item["ruling_id"] == ruling_id
               for item in payload["warnings"])


def test_ruling_cents_use_the_mapped_line_deduction_pct(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _txn(conn, "client-dinner", -10_000, "export-meals", use_type="Personal", description="Client dinner")
        _filing_ruling(conn, "meals-ruling", contains="Client dinner", category="export-meals")
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    line = payload["schedule_c"]["expenses"]["line_24b"]
    assert line["ledger_cents"] == 3_502
    assert line["filing_cents"] == 8_502
    assert line["adjustments"][0]["cents"] == 5_000
    assert line["adjustments"][0]["deduction_pct"] == 0.5


def test_cogs_ruling_lands_inside_line_4_not_a_separate_line_42(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _txn(conn, "supplier-invoice", -10_000, "export-cogs", use_type="Personal", description="Supplier invoice")
        _filing_ruling(conn, "cogs-ruling", contains="Supplier invoice", category="export-cogs")
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    schedule = payload["schedule_c"]
    assert "line_42" not in schedule["expenses"]
    assert schedule["line_4"]["ledger_cents"] == 20_000
    assert schedule["line_4"]["filing_cents"] == 30_000
    derived = schedule["derived"]
    assert derived["line_28"]["filing_cents"] == 12_502
    assert derived["line_7"]["filing_cents"] == 166_999
    assert schedule["line_31"]["filing_cents"] == 154_497
    assert "schedule_c.line_42" not in {entry["entry_key"] for entry in payload["entry_payload"]}


def test_income_line_ruling_keeps_the_ledger_sign_on_line_6(db_path, rules_path):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _txn(conn, "side-credit", 5_000, "export-income", use_type="Personal", description="Side credit")
        _filing_ruling(conn, "income-ruling", contains="Side credit", category="export-income", line="6")
        payload = tax_bridge.build_filing_export(conn, YEAR, rules_path=rules_path)
    schedule = payload["schedule_c"]
    assert schedule["line_6"]["filing_cents"] == 5_000
    assert schedule["derived"]["line_7"]["filing_cents"] == 176_999 + 5_000
    assert schedule["line_31"]["filing_cents"] == 164_497 + 5_000


def test_freeze_with_unwritable_output_dir_persists_no_snapshot(db_path, tmp_path, capsys):
    with connect(db_path) as conn:
        _seed_ledger(conn)
        _enable_prep(conn)
    blocker_file = tmp_path / "not-a-directory"
    blocker_file.write_text("x", encoding="utf-8")
    code = main([
        "tax", "filing-export", "--year", str(YEAR), "--freeze", "--allow-blockers",
        "--reason", "review copy", "--output-dir", str(blocker_file),
    ])
    capsys.readouterr()
    assert code != 0
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM tax_filing_snapshots").fetchone()[0] == 0
    good = tmp_path / "out"
    assert main([
        "tax", "filing-export", "--year", str(YEAR), "--freeze", "--allow-blockers",
        "--reason", "review copy", "--output-dir", str(good),
    ]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        assert [row["version"] for row in conn.execute("SELECT version FROM tax_filing_snapshots")] == [1]
    assert (good / f"filing-export-{YEAR}.json").exists()
