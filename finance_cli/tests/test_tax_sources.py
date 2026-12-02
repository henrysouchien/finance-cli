from __future__ import annotations

import hashlib
import json
import threading
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import agent_artifacts, tax_sources
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ConflictError, NotFoundError, ValidationError

YEAR = 2025
MONTHS = [f"{YEAR}-{m:02d}" for m in range(1, 13)]


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _add_source(conn, **overrides) -> str:
    values = {
        "year": YEAR,
        "kind": "bank",
        "institution": "Test Bank",
        "profile_label": None,
        "role": None,
        "access_mode": None,
        "expect": None,
        "opened_on": None,
        "closed_on": None,
        "notes": None,
        "dry_run": False,
    }
    values.update(overrides)
    result = tax_sources.handle_sources_add(Namespace(**values), conn)
    return result["data"]["source_id"]


def _roll(opening: int = 1000, net: int = 500) -> str:
    return json.dumps({"opening_cents": opening, "net_cents": net, "closing_cents": opening + net})


def _mark(conn, source_id: str, period: str, state: str, **overrides) -> dict:
    values = {
        "year": YEAR,
        "source": source_id,
        "account": None,
        "kind": "statement_month",
        "period": period,
        "state": state,
        "artifact_sha256": None,
        "reconcile_method": None,
        "detail_json": None,
        "statement": None,
        "reason": "test",
        "commit": True,
    }
    if state == "reconciled":
        values["reconcile_method"] = "balance_roll"
        values["detail_json"] = _roll()
    values.update(overrides)
    return tax_sources.handle_sources_mark(Namespace(**values), conn)


def _status(conn, year: int = YEAR) -> dict:
    return tax_sources.handle_sources_status(Namespace(year=year), conn)["data"]


def _evidence_count(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0]


def _only_source(status: dict) -> dict:
    assert len(status["sources"]) == 1
    return status["sources"][0]


# ---------------------------------------------------------------------------
# Matrix / rollup
# ---------------------------------------------------------------------------


def test_status_matrix_unknown_is_derived_and_rollup_incomplete(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        for period in MONTHS[:10]:
            _mark(conn, source_id, period, "reconciled")
        _mark(conn, source_id, MONTHS[10], "acquired")
        status = _status(conn)
        stored_states = {r[0] for r in conn.execute("SELECT state FROM tax_source_evidence").fetchall()}

    source = _only_source(status)
    assert source["rollup"] == "incomplete"
    assert source["matrix"] == {
        **{period: "reconciled" for period in MONTHS[:10]},
        MONTHS[10]: "acquired",
        MONTHS[11]: "unknown",
    }
    assert "unknown" not in stored_states
    assert status["summary"]["cells_unknown"] == 1
    assert status["summary"]["complete_verified"] == 0
    assert status["summary"]["complete_with_attestations"] == 0
    assert status["summary"]["incomplete"] == 1
    assert status["summary"]["sources"] == 1
    assert {"db_path", "txn_rows_in_year", "accounts"} <= set(status["context"])
    assert status["context"]["db_path"].endswith("finance.db")
    assert {"id", "institution", "kind", "role", "status", "access_mode", "rollup", "matrix", "ledger_rows", "expected_forms"} <= set(source)


def test_status_with_no_evidence_is_all_unknown_and_never_complete(db_path: Path) -> None:
    with connect(db_path) as conn:
        _add_source(conn)
        status = _status(conn)
    source = _only_source(status)
    assert source["rollup"] == "incomplete"
    assert set(source["matrix"].values()) == {"unknown"}
    assert status["summary"]["cells_unknown"] == 12


def test_rollup_progression_attested_then_verified(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        for period in MONTHS[:10]:
            _mark(conn, source_id, period, "reconciled")
        _mark(conn, source_id, MONTHS[10], "acquired")

        with pytest.raises(ValidationError) as missing:
            _mark(conn, source_id, MONTHS[11], "attested")
        assert missing.value.error_code == "attestation_statement_required"
        assert _only_source(_status(conn))["matrix"][MONTHS[11]] == "unknown"

        _mark(conn, source_id, MONTHS[11], "attested", statement="Account had zero activity in 2025-12")
        source = _only_source(_status(conn))
        assert source["matrix"][MONTHS[11]] == "attested"
        assert source["rollup"] == "incomplete"  # month 11 is only acquired

        _mark(conn, source_id, MONTHS[10], "reconciled")
        status = _status(conn)
        assert _only_source(status)["rollup"] == "complete_with_attestations"
        assert status["summary"]["complete_with_attestations"] == 1
        assert status["summary"]["incomplete"] == 0
        assert status["summary"]["cells_unknown"] == 0

        _mark(conn, source_id, MONTHS[11], "reconciled")
        status = _status(conn)
        assert _only_source(status)["rollup"] == "complete_verified"
        assert status["summary"]["complete_verified"] == 1


def test_attestation_row_records_statement_actor_and_kind(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        _mark(conn, source_id, "2025-12", "attested", statement="Zero activity", actor="user")
        row = conn.execute("SELECT * FROM tax_source_evidence").fetchone()
    assert row["state"] == "attested"
    assert row["attestation_text"] == "Zero activity"
    assert row["actor"] == "user"
    assert json.loads(row["detail_json"])["attestation_kind"] == "zero_activity"
    assert row["reconcile_method"] is None


def test_complete_never_emitted_with_any_non_reconciled_cell() -> None:
    source = {"status": "active", "kind": "card"}
    months = {f"2025-{m:02d}": "reconciled" for m in range(1, 13)}
    assert tax_sources.compute_source_rollup(source, months, {}) == "complete_verified"
    for bad in ("unknown", "requested", "acquired", "blocked", "blocked:app_only"):
        cells = {**months, "2025-06": bad}
        assert tax_sources.compute_source_rollup(source, cells, {}) == "incomplete", bad
        assert tax_sources.compute_source_rollup(source, months, {"1099-INT": bad}) == "incomplete", bad
    attested = {**months, "2025-06": "attested"}
    assert tax_sources.compute_source_rollup(source, attested, {}) == "complete_with_attestations"
    assert tax_sources.compute_source_rollup(source, {}, {}) == "incomplete"
    assert tax_sources.compute_source_rollup({"status": "not_applicable"}, {}, {}) == "not_applicable"


def test_blocked_cell_label_and_summary(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        _mark(conn, source_id, "2025-05", "blocked", blocked_reason="app_only", reconcile_method=None)
        _mark(conn, source_id, "2025-06", "blocked")
        status = _status(conn)
        with pytest.raises(ValidationError):
            _mark(conn, source_id, "2025-07", "blocked", blocked_reason="tired")
        with pytest.raises(ValidationError):
            _mark(conn, source_id, "2025-07", "acquired", blocked_reason="app_only")
    source = _only_source(status)
    assert source["matrix"]["2025-05"] == "blocked:app_only"
    assert source["matrix"]["2025-06"] == "blocked"
    assert status["summary"]["blocked"] == 1


def test_not_applicable_source_is_not_counted_unknown(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        conn.execute("UPDATE tax_sources SET status = 'not_applicable' WHERE id = ?", (source_id,))
        conn.commit()
        status = _status(conn)
    assert _only_source(status)["rollup"] == "not_applicable"
    assert status["summary"]["not_applicable"] == 1
    assert status["summary"]["cells_unknown"] == 0
    assert status["summary"]["incomplete"] == 0


# ---------------------------------------------------------------------------
# Expected span
# ---------------------------------------------------------------------------


def test_closed_account_expects_only_open_months(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, kind="bank", opened_on="2025-03-10", closed_on="2025-08-20")
        source = _only_source(_status(conn))
        row = conn.execute("SELECT * FROM tax_sources WHERE id = ?", (source_id,)).fetchone()
        months, forms = tax_sources.expected_periods_for_source(row, YEAR)
    assert list(source["matrix"]) == [f"2025-{m:02d}" for m in range(3, 9)]
    assert months == [f"2025-{m:02d}" for m in range(3, 9)]
    assert forms == []


def test_expected_periods_defaults_and_expect_overrides() -> None:
    monthly_kinds = ("bank", "card", "brokerage", "wallet", "payment_processor", "platform", "store_card")
    for kind in monthly_kinds:
        months, forms = tax_sources.expected_periods_for_source({"kind": kind, "expected_json": "{}"}, 2025)
        assert months == MONTHS and forms == []
    for kind in ("crypto", "payroll", "government", "other"):
        months, _ = tax_sources.expected_periods_for_source({"kind": kind, "expected_json": "{}"}, 2025)
        assert months == []
    row = {"kind": "bank", "expected_json": json.dumps({"statements": "none", "forms": ["1099-INT"]})}
    assert tax_sources.expected_periods_for_source(row, 2025) == ([], ["1099-INT"])
    row = {"kind": "other", "expected_json": json.dumps({"statements": "monthly", "forms": ["1099-K", "1099-NEC"]})}
    assert tax_sources.expected_periods_for_source(row, 2025) == (MONTHS, ["1099-K", "1099-NEC"])
    # Opened before the year / closed after it do not trim.
    row = {"kind": "bank", "expected_json": "{}", "opened_on": "2019-01-01", "closed_on": "2026-02-01"}
    assert tax_sources.expected_periods_for_source(row, 2025)[0] == MONTHS


def test_parse_expect_shorthand_and_json() -> None:
    assert tax_sources.parse_expect(None) == {}
    assert tax_sources.parse_expect("statements=monthly,1099-INT") == {
        "statements": "monthly",
        "forms": ["1099-INT"],
    }
    assert tax_sources.parse_expect("statements=none,1099-INT,1099-DIV,1099-INT") == {
        "statements": "none",
        "forms": ["1099-INT", "1099-DIV"],
    }
    assert tax_sources.parse_expect('{"statements": "none", "forms": ["1099-K"]}') == {
        "statements": "none",
        "forms": ["1099-K"],
    }
    for bad in ("statements=weekly", "colour=red"):
        with pytest.raises(ValidationError):
            tax_sources.parse_expect(bad)


def test_expected_forms_matrix_and_form_evidence(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, kind="bank", expect="statements=none,1099-INT,1099-DIV")
        status = _status(conn)
        assert _only_source(status)["expected_forms"] == {"1099-INT": "unknown", "1099-DIV": "unknown"}
        assert _only_source(status)["matrix"] == {}
        assert status["summary"]["cells_unknown"] == 2

        with pytest.raises(ValidationError) as ambiguous:
            _mark(conn, source_id, "2025", "acquired", kind="tax_form")
        assert ambiguous.value.error_code == "form_required"

        _mark(
            conn,
            source_id,
            "2025",
            "reconciled",
            kind="tax_form",
            form="1099-INT",
            reconcile_method="form_crossfoot",
            detail_json=json.dumps({"form_total_cents": 4200, "ledger_cents": 4200}),
        )
        source = _only_source(_status(conn))
        assert source["expected_forms"] == {"1099-INT": "reconciled", "1099-DIV": "unknown"}
        assert source["rollup"] == "incomplete"

        # Marking the second form must not supersede the first (identity includes the form).
        _mark(conn, source_id, "2025", "attested", kind="tax_form", form="1099-DIV", statement="No 1099-DIV issued")
        source = _only_source(_status(conn))
        assert source["expected_forms"] == {"1099-INT": "reconciled", "1099-DIV": "attested"}
        assert source["rollup"] == "complete_with_attestations"
        row = conn.execute(
            "SELECT detail_json FROM tax_source_evidence WHERE state = 'attested'"
        ).fetchone()
        assert json.loads(row["detail_json"]) == {"attestation_kind": "no_form_issued", "form": "1099-DIV"}


def test_sole_expected_form_is_applied_automatically(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, kind="bank", expect="statements=none,1099-INT")
        _mark(conn, source_id, "2025", "attested", kind="tax_form", statement="No 1099-INT issued")
        source = _only_source(_status(conn))
    assert source["expected_forms"] == {"1099-INT": "attested"}
    assert source["rollup"] == "complete_with_attestations"


# ---------------------------------------------------------------------------
# Server-side validation
# ---------------------------------------------------------------------------


def test_reconciled_with_non_tying_detail_is_rejected_server_side(db_path: Path) -> None:
    bad = json.dumps({"opening_cents": 1000, "net_cents": 500, "closing_cents": 9999})
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        for commit in (False, True):
            with pytest.raises(ValidationError) as excinfo:
                _mark(conn, source_id, "2025-01", "reconciled", detail_json=bad, commit=commit)
            assert excinfo.value.error_code == "reconcile_tieout_failed"
            assert "bank: opening_cents and closing_cents are the account balance" in str(excinfo.value)
            assert "opening 1000 + net (500) = 1500, but closing_cents is 9999 (off by 8499)" in str(excinfo.value)
            assert any("tax sources status --year" in step for step in excinfo.value.next_steps)
        assert _evidence_count(conn) == 0
        assert _only_source(_status(conn))["matrix"]["2025-01"] == "unknown"


def test_reconciled_tying_detail_variants(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        # credits/debits instead of net
        _mark(
            conn,
            source_id,
            "2025-01",
            "reconciled",
            detail_json=json.dumps({"opening_cents": 1000, "credits_cents": 900, "debits_cents": 400, "closing_cents": 1500}),
        )
        # string integers are accepted
        _mark(
            conn,
            source_id,
            "2025-02",
            "reconciled",
            detail_json=json.dumps({"opening_cents": "1000", "net_cents": "-250", "closing_cents": "750"}),
        )
        # credit card balances: closing - opening == -net (purchases are negative ledger net)
        _mark(
            conn,
            source_id,
            "2025-03",
            "reconciled",
            detail_json=json.dumps(
                {"opening_cents": 10000, "net_cents": -2500, "closing_cents": 12500, "account_type": "credit_card"}
            ),
        )
        with pytest.raises(ValidationError):
            # same numbers without the credit marker do not tie
            _mark(
                conn,
                source_id,
                "2025-04",
                "reconciled",
                detail_json=json.dumps({"opening_cents": 10000, "net_cents": -2500, "closing_cents": 12500}),
            )
        matrix = _only_source(_status(conn))["matrix"]
    assert [matrix[f"2025-0{m}"] for m in (1, 2, 3)] == ["reconciled"] * 3
    assert matrix["2025-04"] == "unknown"


def test_credit_account_type_resolved_from_account_row(db_path: Path) -> None:
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type) VALUES ('cc', 'Card Bank', 'credit_card')"
        )
        conn.commit()
        source_id = _add_source(conn)
        detail = json.dumps({"opening_cents": 10000, "net_cents": -2500, "closing_cents": 12500})
        _mark(conn, source_id, "2025-01", "reconciled", detail_json=detail, account="cc")
        with pytest.raises(NotFoundError):
            _mark(conn, source_id, "2025-02", "reconciled", detail_json=detail, account="missing")
        assert _evidence_count(conn) == 1


def test_card_balance_roll_reads_balances_as_owed_and_names_the_corrected_command(db_path: Path, capsys) -> None:
    import shlex

    from finance_cli.__main__ import main

    # The statement: $612.45 owed -> $1,221.31 owed; charges are negative in the ledger.
    tied = {"opening_cents": 61245, "net_cents": -60886, "closing_cents": 122131}
    with connect(db_path) as conn:
        source_id = _add_source(conn, kind="card", institution="Quillfeather Card")
        _mark(conn, source_id, "2025-03", "reconciled", detail_json=json.dumps(tied))  # no --account: the kind decides
        with pytest.raises(ValidationError) as charges_positive:
            _mark(conn, source_id, "2025-04", "reconciled", commit=False, reason="statement ties",
                  detail_json=json.dumps({**tied, "net_cents": 60886}))
        with pytest.raises(ValidationError) as balances_negative:
            _mark(conn, source_id, "2025-05", "reconciled", commit=False, reason="statement ties",
                  detail_json=json.dumps({"opening_cents": -61245, "net_cents": -60886, "closing_cents": -122131}))

    message = str(charges_positive.value)
    assert "credit card: opening_cents and closing_cents are the balance owed (positive), net_cents is the ledger change" in message
    assert "opening 61245 - net (60886) = 359, but closing_cents is 122131 (off by 121772)" in message
    assert "Read with net_cents's sign flipped (charges negative), the same numbers tie" in message
    assert charges_positive.value.context["convention"] == "credit_card"
    fixed = json.dumps(tied, sort_keys=True)
    assert charges_positive.value.next_steps[0] == (
        f"finance_cli tax sources mark --year {YEAR} --source {source_id} --kind statement_month --period 2025-04 "
        f"--state reconciled --reconcile-method balance_roll --detail-json '{fixed}' --commit --reason 'statement ties'"
    )
    assert "Read with the balances as positive amounts owed, the same numbers tie" in str(balances_negative.value)
    assert f"--detail-json '{fixed}'" in balances_negative.value.next_steps[0]

    assert main([*shlex.split(charges_positive.value.next_steps[0])[1:], "--format", "cli"]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        assert _only_source(_status(conn))["matrix"]["2025-04"] == "reconciled"


@pytest.mark.parametrize(
    ("method", "detail", "ok"),
    [
        ("csv_total", {"expected_cents": 5000, "ledger_cents": 5000}, True),
        ("csv_total", {"statement_total_cents": 5000, "actual_cents": 5000}, True),
        ("processor_tieout", {"expected_cents": 5000, "ledger_cents": 4999}, False),
        ("form_crossfoot", {"form_total_cents": 100, "ledger_cents": 100}, True),
        ("form_crossfoot", {"form_total_cents": 100}, False),
        ("csv_total", {"ledger_cents": 100}, False),
        ("csv_total", {"expected_cents": "abc", "ledger_cents": 1}, False),
        ("zero_activity", {"txn_count": 0, "net_cents": 0}, True),
        ("zero_activity", {}, True),
        ("zero_activity", {"txn_count": 2, "net_cents": 0}, False),
        ("zero_activity", {"txn_count": 0, "net_cents": 5}, False),
        ("balance_roll", {"opening_cents": 1, "closing_cents": 2}, False),
        ("balance_roll", {"opening_cents": True, "net_cents": 0, "closing_cents": 1}, False),
    ],
)
def test_validate_reconcile_detail_methods(method: str, detail: dict, ok: bool) -> None:
    if ok:
        verdict = tax_sources.validate_reconcile_detail("reconciled", method, detail, tax_year=YEAR)
        assert verdict is not None and verdict["tied"] is True and verdict["method"] == method
    else:
        with pytest.raises(ValidationError) as excinfo:
            tax_sources.validate_reconcile_detail("reconciled", method, detail, tax_year=YEAR)
        assert excinfo.value.error_code == "reconcile_tieout_failed"


def test_validate_reconcile_requires_method_and_detail_object() -> None:
    with pytest.raises(ValidationError) as no_method:
        tax_sources.validate_reconcile_detail("reconciled", None, {"expected_cents": 1, "ledger_cents": 1})
    assert no_method.value.error_code == "reconcile_method_required"
    with pytest.raises(ValidationError) as no_method2:
        tax_sources.validate_reconcile_detail("reconciled", "vibes", {})
    assert no_method2.value.error_code == "reconcile_method_required"
    with pytest.raises(ValidationError) as no_detail:
        tax_sources.validate_reconcile_detail("reconciled", "csv_total", None)
    assert no_detail.value.error_code == "reconcile_detail_required"
    # Non-reconciled states carry no tie-out verdict.
    assert tax_sources.validate_reconcile_detail("acquired", None, None) is None


def test_attested_requires_statement_and_known_kind(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        for statement in (None, "", "   "):
            with pytest.raises(ValidationError) as excinfo:
                _mark(conn, source_id, "2025-12", "attested", statement=statement)
            assert excinfo.value.error_code == "attestation_statement_required"
            assert "--statement" in str(excinfo.value)
        with pytest.raises(ValidationError) as kind:
            _mark(
                conn,
                source_id,
                "2025-12",
                "attested",
                statement="trust me",
                detail_json=json.dumps({"attestation_kind": "looks_fine"}),
            )
        assert kind.value.error_code == "attestation_kind_invalid"
        # evidence_kind=attestation also requires a statement even when state differs
        with pytest.raises(ValidationError) as attestation_kind:
            _mark(conn, source_id, "2025-12", "acquired", kind="attestation")
        assert attestation_kind.value.error_code == "attestation_statement_required"
        assert _evidence_count(conn) == 0
        _mark(conn, source_id, "2025-12", "attested", statement="Account had zero activity in 2025-12")
        assert _evidence_count(conn) == 1


def test_validate_attestation_kind_resolution() -> None:
    assert tax_sources.validate_attestation("acquired", "statement_month", None, None, None) is None
    assert tax_sources.validate_attestation("attested", "statement_month", None, None, "x") == "zero_activity"
    assert tax_sources.validate_attestation("attested", "tax_form", None, None, "x") == "no_form_issued"
    assert tax_sources.validate_attestation("attested", "tax_form", "no_form_issued", None, "x") == "no_form_issued"
    assert tax_sources.validate_attestation("attested", "attestation", "zero_activity", None, "x") == "zero_activity"
    assert (
        tax_sources.validate_attestation("attested", "tax_form", None, {"attestation_kind": "zero_activity"}, "x")
        == "zero_activity"
    )
    with pytest.raises(ValidationError):
        tax_sources.validate_attestation("attested", "tax_form", None, {"attestation_kind": "csv_total"}, "x")


# ---------------------------------------------------------------------------
# Preview vs commit
# ---------------------------------------------------------------------------


def test_mark_without_commit_writes_nothing(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        for state in ("acquired", "reconciled", "requested"):
            result = _mark(conn, source_id, "2025-03", state, commit=False)
            data = result["data"]
            assert data["dry_run"] is True
            assert data["would_change"] == 1
            assert data["plan_hash"].startswith("sha256:")
            assert data["batch_id"] is None and data["backup_path"] is None
            assert "--commit" in data["next"] and "--reason" in data["next"]
            assert data["evidence"]["state"] == state
        assert _evidence_count(conn) == 0
        # Preview of a reconciled claim returns the server-side tie-out verdict.
        verdict = _mark(conn, source_id, "2025-03", "reconciled", commit=False)["data"]["verdict"]
        assert verdict["tieout"]["tied"] is True
        assert verdict["tieout"]["computed"] == {"opening_cents": 1000, "net_cents": 500, "closing_cents": 1500}
        assert _evidence_count(conn) == 0
        assert _only_source(_status(conn))["matrix"]["2025-03"] == "unknown"


def test_mark_preview_plan_hash_is_deterministic(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        first = _mark(conn, source_id, "2025-03", "acquired", commit=False)["data"]["plan_hash"]
        second = _mark(conn, source_id, "2025-03", "acquired", commit=False)["data"]["plan_hash"]
        other = _mark(conn, source_id, "2025-04", "acquired", commit=False)["data"]["plan_hash"]
    assert first == second
    assert first != other


def test_mark_commit_requires_reason(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        with pytest.raises(ValidationError) as excinfo:
            _mark(conn, source_id, "2025-03", "acquired", reason=None)
        assert excinfo.value.error_code == "reason_required"
        assert _evidence_count(conn) == 0
        result = _mark(conn, source_id, "2025-03", "acquired", reason="agent fetched statement")
        row = conn.execute("SELECT * FROM tax_source_evidence").fetchone()
    assert result["data"]["dry_run"] is False
    assert result["data"]["evidence_id"] == row["id"]
    assert row["reason"] == "agent fetched statement"
    assert row["supersedes_id"] is None


def test_mark_validates_inputs(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        cases = [
            {"period": "2025-13"},
            {"period": "2024-05"},
            {"period": "2025"},  # statement_month needs YYYY-MM
            {"period": None},
            {"state": "unknown"},
            {"state": None},
            {"kind": "receipt"},
            {"kind": "tax_form", "period": "2025-05"},
            {"reconcile_method": "vibes"},
            {"year": 2024},
            {"form": "1099-INT"},
        ]
        for overrides in cases:
            values = {"period": "2025-05", "state": "acquired", **overrides}
            period = values.pop("period")
            state = values.pop("state")
            with pytest.raises(ValidationError):
                _mark(conn, source_id, period, state, **values)
        with pytest.raises(NotFoundError) as missing:
            _mark(conn, "nope", "2025-05", "acquired")
        assert missing.value.error_code == "source_not_found"
        assert _evidence_count(conn) == 0


def test_evidence_is_append_only_with_supersedes(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        _mark(conn, source_id, "2025-03", "requested")
        _mark(conn, source_id, "2025-03", "acquired")
        _mark(conn, source_id, "2025-03", "reconciled")
        _mark(conn, source_id, "2025-04", "acquired")
        rows = conn.execute(
            "SELECT id, period, state, supersedes_id FROM tax_source_evidence ORDER BY created_at, rowid"
        ).fetchall()
        live = conn.execute("SELECT period, state FROM tax_source_evidence WHERE supersedes_id IS NULL ORDER BY period").fetchall()
    assert len(rows) == 4  # nothing deleted
    march = [r for r in rows if r["period"] == "2025-03"]
    assert [r["state"] for r in march] == ["requested", "acquired", "reconciled"]
    chain = {r["state"]: r["supersedes_id"] for r in march}
    ids = {r["state"]: r["id"] for r in march}
    assert chain["requested"] == ids["acquired"]
    assert chain["acquired"] == ids["reconciled"]
    assert chain["reconciled"] is None
    assert [(r["period"], r["state"]) for r in live] == [("2025-03", "reconciled"), ("2025-04", "acquired")]


def test_account_scoped_evidence_must_cover_every_linked_account(db_path: Path) -> None:
    with connect(db_path) as conn:
        for acct in ("a1", "a2"):
            conn.execute(
                "INSERT INTO accounts (id, institution_name, account_type) VALUES (?, 'Bank', 'checking')", (acct,)
            )
        conn.commit()
        source_id = _add_source(conn, kind="bank")
        for acct in ("a1", "a2"):
            tax_sources.handle_sources_link(Namespace(source=source_id, account=acct, dry_run=False), conn)
        _mark(conn, source_id, "2025-01", "reconciled", account="a1")
        assert _only_source(_status(conn))["matrix"]["2025-01"] == "unknown"  # a2 has no evidence
        _mark(conn, source_id, "2025-01", "acquired", account="a2")
        assert _only_source(_status(conn))["matrix"]["2025-01"] == "acquired"
        _mark(conn, source_id, "2025-01", "reconciled", account="a2")
        assert _only_source(_status(conn))["matrix"]["2025-01"] == "reconciled"
        # A source-level row covers accounts without their own row.
        _mark(conn, source_id, "2025-02", "reconciled")
        assert _only_source(_status(conn))["matrix"]["2025-02"] == "reconciled"
        # A later source-level reconciled mark counts for accounts whose own rows are only acquired (a manifest
        # sync after linking writes account rows; the month's reconcile mark is source-level).
        for acct in ("a1", "a2"):
            _mark(conn, source_id, "2025-03", "acquired", account=acct)
        _mark(conn, source_id, "2025-03", "reconciled")
        status = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)
    assert _only_source(status["data"])["matrix"]["2025-03"] == "reconciled"
    assert status["summary"]["complete_verified"] == 0  # other months still unknown


def test_a_source_that_sends_a_1099_nec_defaults_to_business(db_path: Path) -> None:
    expect = json.dumps({"statements": "none", "forms": ["1099-NEC"]})
    with connect(db_path) as conn:
        client = _add_source(conn, kind="other", institution="Corvid Analytics", expect=expect)
        chosen = _add_source(conn, kind="other", institution="Quill Media", expect=expect, role="mixed")
        bank = _add_source(conn, kind="bank", institution="Ironwood Bank")
        roles = dict(conn.execute("SELECT id, role FROM tax_sources").fetchall())
    assert roles == {client: "business", chosen: "mixed", bank: "unknown"}


# ---------------------------------------------------------------------------
# Artifact sha256 resolution
# ---------------------------------------------------------------------------


def test_artifact_sha_warns_before_agent_artifacts_exists(db_path: Path) -> None:
    sha = "a" * 64
    with connect(db_path) as conn:
        # Exercise a legacy database that predates the artifact index migration.
        conn.execute("DROP TABLE agent_artifacts")
        assert conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'agent_artifacts'").fetchone() is None
        source_id = _add_source(conn)
        preview = _mark(conn, source_id, "2025-01", "acquired", artifact_sha256=sha, commit=False)["data"]
        assert preview["warnings"] == ["artifact_unresolved"]
        committed = _mark(conn, source_id, "2025-01", "acquired", artifact_sha256=sha)["data"]
        assert committed["warnings"] == ["artifact_unresolved"]
        no_artifact = _mark(conn, source_id, "2025-02", "acquired")["data"]
        assert no_artifact["warnings"] == []
        stored = conn.execute("SELECT artifact_sha256 FROM tax_source_evidence WHERE period = '2025-01' AND supersedes_id IS NULL").fetchone()
        status = _status(conn)
    assert stored["artifact_sha256"] == sha
    assert status["warnings"] == ["artifact_unresolved"]
    assert status["unresolved_artifacts"] == [{"source_id": source_id, "period": "2025-01", "artifact_sha256": sha}]


def test_artifact_sha_rejected_when_agent_artifacts_lacks_it(db_path: Path, monkeypatch) -> None:
    content = b"%PDF-1.7\nsource evidence fixture\n%%EOF\n"
    known = hashlib.sha256(content).hexdigest()
    unknown = "c" * 64
    rel_path = "taxdocs/source-evidence.pdf"
    monkeypatch.setattr(agent_artifacts.config, "get_data_dir", lambda: db_path.parent)
    with connect(db_path) as conn:
        agent_artifacts.write_artifact_bytes(conn, rel_path, content)
        agent_artifacts.register_artifact(
            conn,
            sha256=known,
            rel_path=rel_path,
            name="source-evidence.pdf",
            size_bytes=len(content),
            magic="application/pdf",
        )
        conn.commit()
        source_id = _add_source(conn)
        for commit in (False, True):
            with pytest.raises(ValidationError) as excinfo:
                _mark(conn, source_id, "2025-01", "acquired", artifact_sha256=unknown, commit=commit)
            assert excinfo.value.error_code == "unresolved_artifact_sha256"
            assert excinfo.value.next_steps == ["Register the artifact first or pass a valid artifact sha256"]
        assert _evidence_count(conn) == 0
        ok = _mark(conn, source_id, "2025-01", "acquired", artifact_sha256=known)["data"]
        status = _status(conn)
    assert ok["warnings"] == []
    assert status["warnings"] == []


# ---------------------------------------------------------------------------
# add / list / link / dismiss
# ---------------------------------------------------------------------------


def test_add_dry_run_writes_nothing_and_commit_default_writes(db_path: Path) -> None:
    with connect(db_path) as conn:
        preview = tax_sources.handle_sources_add(
            Namespace(year=YEAR, kind="card", institution="Amex", dry_run=True, access_mode="relay", expect="1099-INT"),
            conn,
        )["data"]
        assert preview["dry_run"] is True and preview["would_change"] == 1
        assert preview["source"]["expected_json"] == json.dumps({"forms": ["1099-INT"]})
        assert conn.execute("SELECT COUNT(*) FROM tax_sources").fetchone()[0] == 0
        committed = tax_sources.handle_sources_add(
            Namespace(year=YEAR, kind="card", institution="Amex", access_mode="relay", expect="1099-INT"), conn
        )["data"]
        row = conn.execute("SELECT * FROM tax_sources").fetchone()
    assert committed["dry_run"] is False
    assert committed["source_id"] == row["id"]
    assert (row["kind"], row["role"], row["status"], row["access_mode"], row["discovered_via"]) == (
        "card",
        "unknown",
        "active",
        "relay",
        "user",
    )
    assert row["profile_label"] == ""


def test_add_validates_and_rejects_duplicates(db_path: Path) -> None:
    with connect(db_path) as conn:
        _add_source(conn, institution="Chase")
        with pytest.raises(ConflictError) as dup:
            _add_source(conn, institution="Chase")
        assert dup.value.error_code == "source_exists"
        _add_source(conn, institution="Chase", profile_label="biz")
        for overrides in (
            {"kind": "savings"},
            {"kind": None},
            {"role": "shared"},
            {"access_mode": "managed_browser"},
            {"opened_on": "March"},
            {"opened_on": "2025-05-01", "closed_on": "2025-01-01"},
            {"expect": "statements=weekly"},
        ):
            with pytest.raises(ValidationError):
                _add_source(conn, institution="Other", **overrides)
        assert conn.execute("SELECT COUNT(*) FROM tax_sources").fetchone()[0] == 2


def test_add_accepts_every_shared_access_mode(db_path: Path) -> None:
    from finance_cli.tax_constants import ACCESS_MODES

    with connect(db_path) as conn:
        for idx, mode in enumerate(ACCESS_MODES):
            _add_source(conn, institution=f"Inst {idx}", access_mode=mode)
        modes = {r[0] for r in conn.execute("SELECT access_mode FROM tax_sources").fetchall()}
    assert modes == set(ACCESS_MODES)


def test_list_and_link(db_path: Path) -> None:
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        conn.commit()
        source_id = _add_source(conn, kind="bank")
        _add_source(conn, institution="Other Year", year=2024)
        link_args = Namespace(source=source_id, account="acct", dry_run=True)
        preview = tax_sources.handle_sources_link(link_args, conn)["data"]
        assert preview["dry_run"] is True and preview["would_change"] == 1
        assert conn.execute("SELECT COUNT(*) FROM tax_source_accounts").fetchone()[0] == 0
        link_args.dry_run = False
        done = tax_sources.handle_sources_link(link_args, conn)["data"]
        assert done["dry_run"] is False and done["would_change"] == 1
        again = tax_sources.handle_sources_link(link_args, conn)["data"]
        assert again["already_linked"] is True and again["would_change"] == 0
        assert conn.execute("SELECT COUNT(*) FROM tax_source_accounts").fetchone()[0] == 1
        with pytest.raises(NotFoundError):
            tax_sources.handle_sources_link(Namespace(source=source_id, account="ghost", dry_run=False), conn)
        with pytest.raises(NotFoundError):
            tax_sources.handle_sources_link(Namespace(source="ghost", account="acct", dry_run=False), conn)
        listing = tax_sources.handle_sources_list(Namespace(year=YEAR), conn)["data"]
        everything = tax_sources.handle_sources_list(Namespace(year=None), conn)["data"]
    assert listing["year"] == YEAR
    assert [s["id"] for s in listing["sources"]] == [source_id]
    assert listing["sources"][0]["accounts"] == ["acct"]
    assert listing["sources"][0]["institution"] == "Test Bank"
    assert len(everything["sources"]) == 2


def test_status_ledger_rows_per_linked_account_month(db_path: Path) -> None:
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        for idx, day in enumerate(("2025-03-05", "2025-03-20", "2025-04-02", "2024-12-31")):
            conn.execute(
                """
                INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)
                VALUES (?, 'acct', ?, ?, 'x', -100, 'manual')
                """,
                (f"t{idx}", f"dk{idx}", day),
            )
        conn.commit()
        source_id = _add_source(conn, kind="bank")
        assert _only_source(_status(conn))["ledger_rows"] == {}  # no linked accounts
        tax_sources.handle_sources_link(Namespace(source=source_id, account="acct", dry_run=False), conn)
        status = _status(conn)
    ledger = _only_source(status)["ledger_rows"]
    assert set(ledger) == set(MONTHS)
    assert ledger["2025-03"] == 2 and ledger["2025-04"] == 1 and ledger["2025-01"] == 0
    assert status["context"]["txn_rows_in_year"] == 3
    assert status["context"]["accounts"] == 1


def test_status_surfaces_candidates_and_dismiss(db_path: Path) -> None:
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO tax_source_candidates (id, tax_year, fingerprint, kind, institution_hint, evidence_json) "
            "VALUES ('c7', ?, 'fp7', 'card_issuer', 'Mystery Card', ?)",
            (YEAR, json.dumps({"txn_ids": ["t1"], "count": 1})),
        )
        conn.commit()
        status = _status(conn)
        assert status["summary"]["open_candidates"] == 1
        candidate = status["forgotten_candidates"][0]
        assert candidate["id"] == "c7"
        assert candidate["evidence"] == {"txn_ids": ["t1"], "count": 1}
        assert "tax sources add" in candidate["next"] and "tax sources dismiss --candidate c7" in candidate["next"]

        with pytest.raises(ValidationError) as no_reason:
            tax_sources.handle_sources_dismiss(Namespace(candidate="c7", reason=None, dry_run=False), conn)
        assert no_reason.value.error_code == "reason_required"
        preview = tax_sources.handle_sources_dismiss(Namespace(candidate="c7", reason="duplicate", dry_run=True), conn)["data"]
        assert preview["dry_run"] is True and preview["would_change"] == 1
        assert _status(conn)["summary"]["open_candidates"] == 1
        done = tax_sources.handle_sources_dismiss(Namespace(candidate="c7", reason="duplicate", dry_run=False), conn)["data"]
        assert done["dry_run"] is False
        row = conn.execute("SELECT status, dismissed_reason FROM tax_source_candidates WHERE id = 'c7'").fetchone()
        assert (row["status"], row["dismissed_reason"]) == ("dismissed", "duplicate")
        status = _status(conn)
        with pytest.raises(NotFoundError):
            tax_sources.handle_sources_dismiss(Namespace(candidate="nope", reason="x", dry_run=False), conn)
    assert status["summary"]["open_candidates"] == 0
    assert status["forgotten_candidates"] == []


def test_status_connection_health_for_unhealthy_plaid_item(db_path: Path) -> None:
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, status, error_code) "
            "VALUES ('pi', 'item-1', 'Broken Bank', 'error', 'ITEM_LOGIN_REQUIRED')"
        )
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, status) "
            "VALUES ('pi2', 'item-2', 'Fine Bank', 'active')"
        )
        for idx in range(3):
            conn.execute(
                "INSERT INTO accounts (id, plaid_item_id, institution_name, account_type) "
                "VALUES (?, 'item-1', 'Broken Bank', 'checking')",
                (f"a{idx}",),
            )
        conn.commit()
        health = _status(conn)["connection_health"]
    assert len(health) == 1
    entry = health[0]
    assert entry["plaid_item"] == "item-1"
    assert entry["institution"] == "Broken Bank"
    assert entry["status"] == "error"
    assert entry["error_code"] == "ITEM_LOGIN_REQUIRED"
    assert entry["orphan_accounts"] == 3
    assert {"consent_expires", "last_sync_at"} <= set(entry)


# ---------------------------------------------------------------------------
# Bare (no-argument) preview contract
# ---------------------------------------------------------------------------


def _row_counts(conn) -> dict[str, int]:
    return {
        table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        for table in ("tax_sources", "tax_source_accounts", "tax_source_evidence", "tax_source_candidates")
    }


@pytest.mark.parametrize(
    ("handler", "next_command"),
    [
        ("handle_sources_add", "finance_cli tax sources add"),
        ("handle_sources_link", "finance_cli tax sources link"),
        ("handle_sources_dismiss", "finance_cli tax sources dismiss"),
        ("handle_sources_mark", "finance_cli tax sources mark --commit"),
        ("handle_sources_update", "finance_cli tax sources update --commit"),
    ],
)
def test_bare_leaf_returns_zero_row_preview_envelope(db_path: Path, handler: str, next_command: str) -> None:
    bare = Namespace(
        year=None,
        source=None,
        account=None,
        institution=None,
        candidate=None,
        kind=None,
        period=None,
        state=None,
        reason=None,
        commit=False,
        dry_run=False,
    )
    with connect(db_path) as conn:
        before = _row_counts(conn)
        for dry_run in (False, True):
            bare.dry_run = dry_run
            data = getattr(tax_sources, handler)(bare, conn)["data"]
            assert data["dry_run"] is True
            assert data["would_change"] == 0
            assert data["next"] == next_command
            assert {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"} <= set(data)
            assert data["missing_arguments"]
        assert _row_counts(conn) == before


def test_bare_namespace_without_attributes_is_a_preview_too(db_path: Path) -> None:
    with connect(db_path) as conn:
        for handler in (
            "handle_sources_add",
            "handle_sources_link",
            "handle_sources_dismiss",
            "handle_sources_mark",
            "handle_sources_update",
        ):
            data = getattr(tax_sources, handler)(Namespace(), conn)["data"]
            assert data["dry_run"] is True and data["would_change"] == 0
        assert _row_counts(conn) == {
            "tax_sources": 0,
            "tax_source_accounts": 0,
            "tax_source_evidence": 0,
            "tax_source_candidates": 0,
        }


def test_mark_commit_without_source_is_an_error(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_sources.handle_sources_mark(Namespace(commit=True, reason="x"), conn)
    assert excinfo.value.error_code == "source_required"


def test_status_for_empty_year_is_well_formed(db_path: Path) -> None:
    with connect(db_path) as conn:
        status = _status(conn, 2031)
    assert status["year"] == 2031
    assert status["sources"] == []
    assert status["forgotten_candidates"] == []
    assert status["connection_health"] == []
    assert status["warnings"] == []
    assert status["summary"] == {
        "sources": 0,
        "complete_verified": 0,
        "complete_with_attestations": 0,
        "incomplete": 0,
        "not_applicable": 0,
        "blocked": 0,
        "open_candidates": 0,
        "cells_unknown": 0,
    }


def test_two_connections_superseding_same_evidence_cell_one_conflicts(db_path: Path, monkeypatch) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn)
        _mark(conn, source_id, "2025-03", "acquired")

    barrier = threading.Barrier(2)
    real_plan = tax_sources.LedgerPlan

    def synced_plan(*args, **kwargs):
        plan = real_plan(*args, **kwargs)
        if kwargs.get("op") == "tax.sources.mark":
            barrier.wait(timeout=15)
        return plan

    monkeypatch.setattr(tax_sources, "LedgerPlan", synced_plan)
    outcomes: list[tuple[str, str | None]] = []

    def worker() -> None:
        try:
            with connect(db_path) as conn:
                _mark(conn, source_id, "2025-03", "reconciled")
            outcomes.append(("ok", None))
        except ValidationError as exc:
            outcomes.append(("error", exc.error_code))
        except Exception as exc:  # surfaced by the assertions below
            outcomes.append(("error", f"{type(exc).__name__}: {exc}"))

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads)
    assert sorted(outcomes) == [("error", "supersede_conflict"), ("ok", None)], outcomes
    with connect(db_path) as conn:
        live = conn.execute(
            "SELECT COUNT(*) FROM tax_source_evidence WHERE period = '2025-03' AND supersedes_id IS NULL"
        ).fetchone()[0]
        total = conn.execute("SELECT COUNT(*) FROM tax_source_evidence WHERE period = '2025-03'").fetchone()[0]
    assert live == 1
    assert total == 2


def test_list_when_empty_names_sources_add_and_lists_sources_otherwise(db_path: Path) -> None:
    with connect(db_path) as conn:
        empty = tax_sources.handle_sources_list(Namespace(year=YEAR), conn)
        assert empty["data"]["next"] == tax_sources.add_source_command(YEAR)
        assert f"Next: record each bank, card, wallet and other institution: {empty['data']['next']}" in empty["cli_report"]
        source_id = _add_source(conn, institution="Harborlight Credit Union", kind="bank", role="business")
        listing = tax_sources.handle_sources_list(Namespace(year=YEAR), conn)
    assert listing["data"]["next"] is None
    assert f"- {YEAR} Harborlight Credit Union (bank, business, active); id {source_id}" in listing["cli_report"]
    assert "Next:" not in listing["cli_report"]


def _update(conn, source_id: str, **overrides) -> dict:
    values = {"year": YEAR, "source": source_id, "opened_on": None, "closed_on": None, "commit": False, "reason": None}
    values.update(overrides)
    return tax_sources.handle_sources_update(Namespace(**values), conn)


def test_undated_source_lists_each_unknown_cell_with_the_step_that_clears_it(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, institution="Tidewater Bank", kind="bank", role="business")
        _mark(conn, source_id, "2025-03", "acquired")
        _mark(conn, source_id, "2025-05", "acquired")
        status = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)

    opened = (
        f"finance_cli tax sources update --year {YEAR} --source {source_id} "
        "--opened-on '<YYYY-MM-DD>' --commit --reason '<why>'"
    )
    closed = opened.replace("--opened-on", "--closed-on")
    acquire = (f"finance_cli ingest manifest sync-evidence --dir '<folder with the downloaded statements>' "
               f"--year {YEAR}")
    cells = {cell["period"]: (cell["dates"], cell["next"]) for cell in _only_source(status["data"])["unknown_cells"]}
    assert cells == {
        "2025-01": (["opened_on"], opened),
        "2025-02": (["opened_on"], opened),
        "2025-04": ([], acquire),
        **{period: (["closed_on"], closed) for period in MONTHS[5:]},
    }
    assert status["summary"]["cells_unknown"] == len(cells)
    report = status["cli_report"].splitlines()
    assert report[1] == (f"- Tidewater Bank ({source_id}): bank, business, incomplete; {len(cells)} unknown cell(s); "
                         "2 acquired cell(s) not yet reconciled")
    assert report[2:] == [
        "    2025-01, 2025-02: unknown (no statement recorded and no activity in the books that month; if the account "
        "was not open then, record the date it opened)",
        f"      Next: {opened}",
        "    2025-04: unknown (no statement recorded yet; acquire it and record it from the acquisition manifest)",
        f"      Next: {acquire}",
        f"    {', '.join(MONTHS[5:])}: unknown (no statement recorded and no activity in the books that month; if the "
        "account was not open then, record the date it closed)",
        f"      Next: {closed}",
        "    2025-03, 2025-05: acquired (statement on file, not imported yet; importing it ties the balance roll)",
        "      Next: finance_cli ingest statement --file '<the statement PDF>' --institution 'Tidewater Bank'",
    ]


def test_dates_are_asked_only_when_unknown_and_needed(db_path: Path) -> None:
    acquire = (f"finance_cli ingest manifest sync-evidence --dir '<folder with the downloaded statements>' "
               f"--year {YEAR}")
    with connect(db_path) as conn:
        # Nothing acquired yet: the statements are what is missing, not the account's dates.
        source_id = _add_source(conn, institution="Ironwood Bank", kind="bank", role="mixed")
        fresh = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)
        assert {cell["next"] for cell in _only_source(fresh["data"])["unknown_cells"]} == {acquire}
        assert "record the date" not in fresh["cli_report"]

        # Activity in the books shows the account was open that month; a recorded open date is not asked again.
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('chk', 'Ironwood Bank', 'checking')")
        conn.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source) "
            "VALUES ('t-dec', 'chk', 'dk-dec', '2025-12-03', 'coffee', -450, 'manual')"
        )
        conn.execute("UPDATE tax_sources SET opened_on = '2024-06-01' WHERE id = ?", (source_id,))
        conn.commit()
        tax_sources.handle_sources_link(Namespace(source=source_id, account="chk", dry_run=False), conn)
        _mark(conn, source_id, "2025-06", "acquired")
        status = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)
    cells = {cell["period"]: cell["dates"] for cell in _only_source(status["data"])["unknown_cells"]}
    assert cells == {**{period: [] for period in MONTHS[:5]}, **{period: ["closed_on"] for period in MONTHS[6:11]},
                     "2025-12": []}
    # The acquired month names the step that reconciles it: importing the statement ties its balance roll.
    assert _only_source(status["data"])["acquired_cells"] == [{
        "family": "month", "period": "2025-06", "state": "acquired",
        "detail": "statement on file, not imported yet; importing it ties the balance roll",
        "next": "finance_cli ingest statement --file '<the statement PDF>' --institution 'Ironwood Bank'",
    }]
    assert status["cli_report"].splitlines()[-2:] == [
        "    2025-06: acquired (statement on file, not imported yet; importing it ties the balance roll)",
        "      Next: finance_cli ingest statement --file '<the statement PDF>' --institution 'Ironwood Bank'",
    ]


def test_update_records_dates_and_clears_the_months_outside_them(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, institution="Tidewater Bank", kind="bank")
        _mark(conn, source_id, "2025-03", "acquired")

        bare = _update(conn, source_id)
        dated = (
            f"finance_cli tax sources update --year {YEAR} --source {source_id} "
            "--opened-on '<YYYY-MM-DD>' --closed-on '<YYYY-MM-DD>' --commit --reason '<why>'"
        )
        assert bare["data"]["dry_run"] is True and bare["data"]["would_change"] == 0
        assert bare["data"]["next"] == dated
        assert len(bare["data"]["unknown_cells"]) == 11
        assert bare["cli_report"].splitlines()[-1] == f"Next: {dated}"
        with pytest.raises(ValidationError) as no_dates:
            _update(conn, source_id, commit=True, reason="x")
        assert no_dates.value.error_code == "dates_required" and no_dates.value.next_steps == [dated]

        preview = _update(conn, source_id, opened_on="2025-03-01", closed_on="2025-03-31")
        commit_command = (
            f"finance_cli tax sources update --year {YEAR} --source {source_id} "
            "--opened-on 2025-03-01 --closed-on 2025-03-31 --commit --reason '<why>'"
        )
        assert preview["data"]["would_change"] == 1 and preview["data"]["unknown_cells"] == []
        assert preview["data"]["next"] == commit_command
        assert preview["cli_report"].splitlines() == [
            f"tax sources update: would record opened on 2025-03-01, closed on 2025-03-31 on Tidewater Bank "
            f"({source_id}); unknown cells 11 -> 0. Nothing written.",
            f"Next: {commit_command}",
        ]
        assert conn.execute("SELECT opened_on FROM tax_sources").fetchone()[0] is None
        with pytest.raises(ValidationError) as no_reason:
            _update(conn, source_id, opened_on="2025-03-01", commit=True)
        assert no_reason.value.error_code == "reason_required"
        with pytest.raises(ValidationError) as backwards:
            _update(conn, source_id, opened_on="2025-04-01", closed_on="2025-03-31")
        assert backwards.value.error_code == "invalid_date"

        done = _update(conn, source_id, opened_on="2025-03-01", closed_on="2025-03-31", commit=True, reason="opened and closed in March")
        assert done["data"]["dry_run"] is False and done["data"]["would_change"] == 1
        status = _status(conn)
        row = conn.execute("SELECT opened_on, closed_on FROM tax_sources").fetchone()
    assert (row["opened_on"], row["closed_on"]) == ("2025-03-01", "2025-03-31")
    assert _only_source(status)["matrix"] == {"2025-03": "acquired"}
    assert status["summary"]["cells_unknown"] == 0


def test_narrowing_dates_keeps_and_reports_evidence_outside_them(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, institution="Tidewater Bank", kind="bank")
        february = _mark(conn, source_id, "2025-02", "acquired")["data"]["evidence_id"]
        _mark(conn, source_id, "2025-03", "acquired")
        narrowed = {"opened_on": "2025-03-01", "closed_on": "2025-03-31"}

        preview = _update(conn, source_id, **narrowed)
        done = _update(conn, source_id, **narrowed, commit=True, reason="opened in March")
        evidence_rows = _evidence_count(conn)
        status = _status(conn)

    expected = [{
        "evidence_id": february, "period": "2025-02", "evidence_kind": "statement_month",
        "state": "acquired", "account_id": None,
    }]
    lines = [
        "1 evidence row(s) fall outside the source's dates: those months are not expected, so this evidence {} "
        "toward the source. The rows are kept (nothing is deleted); widen the dates to count them again:",
        f"  2025-02: statement_month acquired ({february})",
    ]
    assert preview["data"]["evidence_outside_dates"] == expected
    assert preview["cli_report"].splitlines()[1:3] == [lines[0].format("would no longer count"), lines[1]]
    assert done["data"]["evidence_outside_dates"] == expected
    assert done["cli_report"].splitlines()[1:3] == [lines[0].format("no longer counts"), lines[1]]
    assert evidence_rows == 2
    assert _only_source(status)["matrix"] == {"2025-03": "acquired"}


def test_re_adding_a_source_names_its_update_step(db_path: Path) -> None:
    with connect(db_path) as conn:
        source_id = _add_source(conn, institution="Chase")
        with pytest.raises(ConflictError) as plain:
            _add_source(conn, institution="Chase")
        with pytest.raises(ConflictError) as dated:
            _add_source(conn, institution="Chase", opened_on="2025-03-01", reason="opened in March")
    assert plain.value.error_code == "source_exists"
    assert plain.value.next_steps[1:] == [
        f"finance_cli tax sources update --year {YEAR} --source {source_id}",
        f"finance_cli tax sources list --year {YEAR}",
    ]
    assert dated.value.next_steps[1] == (
        f"finance_cli tax sources update --year {YEAR} --source {source_id} "
        "--opened-on 2025-03-01 --commit --reason 'opened in March'"
    )


def test_second_account_at_one_bank_is_added_under_its_profile_label(db_path: Path) -> None:
    import shlex

    from finance_cli.__main__ import build_parser

    def run(argv: list[str]):
        with connect(db_path) as conn:
            args = build_parser().parse_args(argv)
            return args.func(args, conn)

    first = run(["tax", "sources", "add", "--year", str(YEAR), "--kind", "bank", "--institution", "Larkmoor Bank",
                 "--role", "mixed", "--reason", "checking 6614"])["data"]["source_id"]
    with pytest.raises(ConflictError) as refused:
        run(["tax", "sources", "add", "--year", str(YEAR), "--kind", "bank", "--institution", "Larkmoor Bank",
             "--role", "personal", "--opened-on", "2025-05-01", "--reason", "savings 9920"])
    assert "--profile-label" in refused.value.user_message
    add_another, update = refused.value.next_steps[:2]
    assert update.startswith(f"finance_cli tax sources update --year {YEAR} --source {first} ")
    argv = shlex.split(add_another.replace("<label for this account, e.g. savings 1234>", "savings 9920"))
    assert argv[:3] == ["finance_cli", "tax", "sources"]
    second = run(argv[1:])["data"]["source_id"]
    with connect(db_path) as conn:
        rows = {row["id"]: dict(row) for row in conn.execute("SELECT id, profile_label, opened_on, role FROM tax_sources")}
    assert rows[first] == {"id": first, "profile_label": "", "opened_on": None, "role": "mixed"}
    assert rows[second] == {"id": second, "profile_label": "savings 9920", "opened_on": "2025-05-01", "role": "personal"}
