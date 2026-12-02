from __future__ import annotations

import json
from datetime import date, timedelta
import threading
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import tax_payments
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError
from finance_cli.tests._tax_review_fixtures import AGENCY_RECORD_SHA256, agency_record

YEAR = 2025


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        from finance_cli import tax_profile

        for year in (YEAR, YEAR + 1):
            tax_profile.set_fact(conn, year, "prep.mode", "self_prep", status="attested", source="user")
            tax_profile.set_fact(
                conn,
                year,
                "prep.ack",
                {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00", "statement_sha256": "abc"},
                status="attested",
                source="user",
            )
        conn.commit()
    return path


def _seed_txn(conn, txn_id: str, *, date: str, description: str, amount_cents: int) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')"
    )
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)
        VALUES (?, 'acct', ?, ?, ?, ?, 'manual')
        """,
        (txn_id, f"dk:{txn_id}", date, description, amount_cents),
    )
    conn.commit()


def _args(**kwargs) -> Namespace:
    base = {"year": YEAR, "commit": False, "reason": None}
    base.update(kwargs)
    return Namespace(**base)


def _count(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM tax_payments").fetchone()[0]


def _suggest_and_commit(conn) -> dict:
    result = tax_payments.handle_payments_suggest(_args(commit=True, reason="record ledger payments"), conn)
    assert result["data"]["dry_run"] is False
    assert len(result["data"]["suggestions"]) == 1
    return result["data"]["suggestions"][0]


def _prefill_row(conn, **overrides) -> str:
    args = _args(
        amount_cents=250_000,
        paid_on="2025-04-15",
        origin="software_prefill",
        verification="none",
        commit=True,
        reason="software prefill",
        **overrides,
    )
    return tax_payments.handle_payments_add(args, conn)["data"]["payment"]["id"]


# ---------------------------------------------------------------------------
# Pure inclusion rules
# ---------------------------------------------------------------------------


def _row(**overrides) -> dict:
    row = {
        "tax_year": YEAR,
        "designated_year": YEAR,
        "verification": "agency_record",
        "designation_verified": 1,
        "origin": "user",
        "excluded": 0,
        "txn_id": "txn-1",
        "evidence_sha256": AGENCY_RECORD_SHA256,
        "evidence_registered": True,
    }
    row.update(overrides)
    return row


def test_compute_included_in_filing_rules() -> None:
    compute = tax_payments.compute_included_in_filing
    assert compute(_row()) is True
    # A bank row proves the payment was made, not which year it was for.
    assert compute(_row(verification="ledger_txn")) is False
    assert compute(_row(verification="user_attested")) is True
    assert compute(_row(designation_verified=0)) is False
    assert compute(_row(verification="none")) is False
    assert compute(_row(excluded=1)) is False
    assert compute(_row(designated_year=YEAR + 1)) is False
    assert compute(_row(designated_year=None)) is True
    assert compute(_row(origin="ledger_suggestion", verification="ledger_txn", designation_verified=0)) is False
    # An agency record is a document: without one attached it does not count.
    assert compute(_row(evidence_sha256=None, evidence_registered=False)) is False
    assert compute(_row(evidence_registered=False)) is False
    assert compute(_row(verification="user_attested", evidence_sha256=None, evidence_registered=False)) is True


def test_software_prefill_included_only_with_agency_record_and_designation() -> None:
    compute = tax_payments.compute_included_in_filing
    assert compute(_row(origin="software_prefill", verification="ledger_txn")) is False
    assert compute(_row(origin="software_prefill", verification="user_attested")) is False
    assert compute(_row(origin="software_prefill", verification="agency_record", designation_verified=0)) is False
    assert compute(_row(origin="software_prefill", verification="agency_record", designation_verified=1)) is True
    assert compute(_row(origin="software_prefill", verification="agency_record", evidence_registered=False)) is False
    assert compute(_row(origin="software_prefill", excluded=1)) is False


# ---------------------------------------------------------------------------
# suggest: default-exclude and preview-by-default
# ---------------------------------------------------------------------------


def test_suggest_preview_matches_hinted_outflows_and_writes_nothing(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-06-16", description="IRS USATAXPYMT 270412345", amount_cents=-300_000)
        _seed_txn(conn, "ny1", date="2025-09-15", description="NYS DTF PAYMENT", amount_cents=-80_000)
        _seed_txn(conn, "refund", date="2025-03-01", description="IRS TREAS 310 TAX REF", amount_cents=120_000)
        _seed_txn(conn, "noise", date="2025-07-01", description="FIRST WATCH RESTAURANT", amount_cents=-2_500)
        _seed_txn(conn, "late-year", date="2027-01-10", description="IRS USATAXPYMT", amount_cents=-1_000)

        result = tax_payments.handle_payments_suggest(_args(), conn)

        data = result["data"]
        assert data["dry_run"] is True
        assert data["side_effects"] == []
        assert data["would_change"] == 2
        assert data["next"] == f"finance_cli tax payments suggest --year {YEAR} --commit"
        by_txn = {s["txn_id"]: s for s in data["suggestions"]}
        assert set(by_txn) == {"irs1", "ny1"}
        irs = by_txn["irs1"]
        assert irs["jurisdiction"] == "US-FED"
        assert irs["kind"] == "estimated"
        assert irs["amount_cents"] == 300_000
        assert irs["paid_on"] == "2025-06-16"
        assert irs["verification"] == "ledger_txn"
        assert irs["designation_verified"] == 0
        assert irs["included"] is False
        assert irs["included_in_filing"] is False
        assert irs["origin"] == "ledger_suggestion"
        assert by_txn["ny1"]["jurisdiction"] == "US-NY"
        assert _count(conn) == 0


def test_suggest_marks_april_extension_payments(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "ext", date="2026-04-14", description="IRS USATAXPYMT FORM 4868 EXTENSION", amount_cents=-500_000)
        suggestion = tax_payments.handle_payments_suggest(_args(), conn)["data"]["suggestions"][0]
    assert suggestion["kind"] == "extension"
    assert suggestion["paid_on"] == "2026-04-14"


def test_suggest_commit_requires_reason_and_persists_default_excluded_rows(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-06-16", description="IRS USATAXPYMT", amount_cents=-300_000)

        with pytest.raises(ValidationError) as excinfo:
            tax_payments.handle_payments_suggest(_args(commit=True), conn)
        assert excinfo.value.error_code == "missing_reason"
        assert _count(conn) == 0

        created = _suggest_and_commit(conn)
        assert created["id"]
        assert created["origin"] == "ledger_suggestion"
        assert created["verification"] == "ledger_txn"
        assert created["designation_verified"] == 0
        assert created["included"] is False
        assert created["included_in_filing"] is False
        assert _count(conn) == 1

        # Already-linked ledger rows are not suggested again.
        again = tax_payments.handle_payments_suggest(_args(), conn)["data"]
        assert again["suggestions"] == []
        assert again["would_change"] == 0


def test_suggest_without_commit_writes_zero_rows_via_cli(db_path: Path, capsys) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-06-16", description="IRS USATAXPYMT", amount_cents=-300_000)
    assert main(["tax", "payments", "suggest", "--year", str(YEAR)]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["would_change"] == 1
    with connect(db_path) as conn:
        assert _count(conn) == 0


# ---------------------------------------------------------------------------
# verify: designation gating
# ---------------------------------------------------------------------------


def test_verify_agency_record_with_designated_year_flips_included(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-06-16", description="IRS USATAXPYMT", amount_cents=-300_000)
        created = _suggest_and_commit(conn)
        payment_id = created["id"]
        agency_record(conn)

        verify = _args(
            payment_id=payment_id,
            verification="agency_record",
            designated_year=YEAR,
            evidence_sha256="ab" * 32,
            evidence_relpath="records/irs-account.pdf",
        )
        preview = tax_payments.handle_payments_verify(verify, conn)["data"]
        assert preview["dry_run"] is True
        assert preview["payment"]["included"] is True
        assert preview["payment"]["included_in_filing"] is True
        assert preview["previous"]["included_in_filing"] is False
        assert _count(conn) == 1
        assert conn.execute("SELECT excluded, verification FROM tax_payments").fetchone()["verification"] == "ledger_txn"

        verify.commit = True
        verify.reason = "IRS account transcript shows the payment"
        committed = tax_payments.handle_payments_verify(verify, conn)["data"]
        new_payment = committed["payment"]
        assert committed["dry_run"] is False
        assert committed["superseded_id"] == payment_id
        assert new_payment["id"] != payment_id
        assert new_payment["verification"] == "agency_record"
        assert new_payment["designation_verified"] == 1
        assert new_payment["designated_year"] == YEAR
        assert new_payment["included"] is True
        assert new_payment["included_in_filing"] is True
        assert new_payment["evidence_sha256"] == "ab" * 32
        assert new_payment["evidence_relpath"] == "records/irs-account.pdf"
        assert new_payment["txn_id"] == "irs1"

        old = conn.execute("SELECT supersedes_id FROM tax_payments WHERE id = ?", (payment_id,)).fetchone()
        assert old["supersedes_id"] == new_payment["id"]
        assert _count(conn) == 2

        listing = tax_payments.handle_payments_list(_args(), conn)["data"]
        assert [p["id"] for p in listing["payments"]] == [new_payment["id"]]
        assert listing["included_count"] == 1
        assert listing["included_total_cents"] == 300_000
        assert listing["blockers"] == []


def test_verify_without_designated_year_stays_excluded(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-06-16", description="IRS USATAXPYMT", amount_cents=-300_000)
        payment_id = _suggest_and_commit(conn)["id"]
        result = tax_payments.handle_payments_verify(
            _args(
                payment_id=payment_id,
                verification="agency_record",
                designated_year=None,
                commit=True,
                reason="agency record without designation",
            ),
            conn,
        )["data"]["payment"]
        assert result["designation_verified"] == 0
        assert result["included_in_filing"] is False

        wrong_year = tax_payments.handle_payments_verify(
            _args(
                payment_id=result["id"],
                verification="agency_record",
                designated_year=YEAR + 1,
                commit=True,
                reason="designated to another year",
            ),
            conn,
        )["data"]["payment"]
        assert wrong_year["designation_verified"] == 0
        assert wrong_year["included_in_filing"] is False


def test_verify_user_attested_requires_confirm(db_path: Path) -> None:
    with connect(db_path) as conn:
        payment_id = tax_payments.handle_payments_add(
            _args(amount_cents=10_000, paid_on="2025-06-16", commit=True, reason="paid by check"), conn
        )["data"]["payment"]["id"]
        verify = _args(payment_id=payment_id, verification="user_attested", designated_year=YEAR)
        with pytest.raises(ValidationError) as excinfo:
            tax_payments.handle_payments_verify(verify, conn)
        assert excinfo.value.error_code == "confirmation_required"

        verify.confirm = True
        verify.commit = True
        verify.reason = "user confirmed"
        payment = tax_payments.handle_payments_verify(verify, conn)["data"]["payment"]
        assert payment["verification"] == "user_attested"
        assert payment["included_in_filing"] is True


def test_agency_record_counts_only_with_an_attached_document(db_path: Path, capsys) -> None:
    from finance_cli import tax_readiness

    add = ["tax", "payments", "add", "--year", str(YEAR), "--kind", "estimated", "--period-label", "Q2",
           "--amount-cents", "7000", "--paid-on", "2025-06-16", "--designated-year", str(YEAR),
           "--verification", "agency_record", "--format", "cli"]
    assert main(add) == 0
    out = capsys.readouterr().out
    assert "included_in_filing=False" in out and "no agency record attached" in out
    assert "agent artifact put --file <TRANSCRIPT_OR_CONFIRMATION>" in out
    assert main([*add, "--commit", "--reason", "IRS account shows it"]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        payment_id = tax_payments.list_live_payments(conn, YEAR)[0]["id"]
        readiness = [b for b in tax_readiness.aggregate_readiness(conn, YEAR)["blockers"] if "payment" in b["kind"]]
        listing = tax_payments.handle_payments_list(_args(), conn)
        # One owner: the list's blocker count is readiness's payment blockers.
        assert listing["summary"]["blockers"] == len(readiness) == 1
        assert f"1 blocker(s)" in listing["cli_report"]
        assert "no agency record attached" in listing["cli_report"]
        sha = agency_record(conn)
        conn.commit()
        # A hash that names no registered artifact is recorded, but does not count.
        unregistered = tax_payments.handle_payments_verify(
            _args(payment_id=payment_id, verification="agency_record", designated_year=YEAR,
                  evidence_sha256="cd" * 32), conn)
        assert unregistered["data"]["payment"]["included_in_filing"] is False
        assert "the attached record cdcdcdcdcdcd is not a registered artifact" in unregistered["cli_report"]
        recorded = tax_payments.handle_payments_verify(
            _args(payment_id=payment_id, verification="agency_record", designated_year=YEAR,
                  evidence_sha256="cd" * 32, commit=True, reason="IRS record named"), conn)["data"]["payment"]
        assert recorded["included_in_filing"] is False
        status = tax_payments.inclusion_status(recorded)
        assert status["why"].startswith("the attached record cdcdcdcdcdcd is not a registered artifact")
        assert "agent artifact put --file" in status["why"]
        verified = tax_payments.handle_payments_verify(
            _args(payment_id=recorded["id"], verification="agency_record", designated_year=YEAR, evidence_sha256=sha,
                  commit=True, reason="IRS account transcript attached"), conn)["data"]["payment"]
        assert verified["included_in_filing"] is True
        assert tax_payments.payment_readiness_blockers(conn, YEAR) == []


def test_suggest_leaves_the_year_to_the_user_and_a_bank_match_counts_only_once_confirmed(db_path: Path, capsys) -> None:
    import shlex

    from finance_cli import tax_readiness

    with connect(db_path) as conn:
        # April 2025: the 2024 balance due (the April trap); June 2025: a 2025 estimate.
        _seed_txn(conn, "apr", date="2025-04-15", description="IRS USATAXPYMT 270400001", amount_cents=-120_000)
        _seed_txn(conn, "jun", date="2025-06-16", description="IRS USATAXPYMT 270412345", amount_cents=-70_000)
    assert main(["tax", "payments", "suggest", "--year", str(YEAR), "--format", "cli"]) == 0
    out = capsys.readouterr().out
    assert "2025-04-15  IRS USATAXPYMT 270400001  $1,200.00  Bank  txn apr  (US-FED)" in out
    assert "2025-06-16  IRS USATAXPYMT 270412345  $700.00  Bank  txn jun  (US-FED)" in out
    assert "Paid in April: this may be the 2024 balance due or extension payment, or the 2025 Q1 estimate." in out
    assert "use the date on the agency's confirmation if it differs" in out
    assert out.count("Ask the user which tax year and which installment this was for.") == 2
    june = ("finance_cli tax payments add --year <TAX_YEAR> --jurisdiction US-FED --kind <KIND> --period-label "
            "<PERIOD> --amount-cents 70000 --paid-on 2025-06-16 --designated-year <TAX_YEAR> --txn-id jun "
            "--verification user_attested --confirm")
    assert f"Record it: {june}" in out
    assert "--year 2025" not in out.split("Next:")[0] and "--designated-year 2025" not in out

    # Matched to its bank row but the year not confirmed: recorded, linked, not included.
    base = ["tax", "payments", "add", "--year", str(YEAR), "--kind", "estimated", "--period-label", "Q2",
            "--amount-cents", "70000", "--paid-on", "2025-06-16", "--designated-year", str(YEAR), "--txn-id", "jun",
            "--verification", "ledger_txn", "--commit", "--reason", "June IRS payment", "--format", "cli"]
    preview = [token for token in base if token not in {"--commit", "--reason", "June IRS payment"}]
    assert main(preview) == 0
    out = capsys.readouterr().out
    assert ("Not included: matched to bank row jun; which tax year the payment was applied to is not confirmed. The user "
            f"confirms the year (--confirm is their statement that it was for TY{YEAR}), or an agency record is attached; "
            f"it is recorded but does not count. To include it: this command with --verification user_attested "
            f"--designated-year {YEAR} --confirm.") in out
    assert main(base) == 0
    out = capsys.readouterr().out
    assert "included_in_filing=False" in out
    assert "matched to bank row jun; which tax year the payment was applied to is not confirmed" in out
    with connect(db_path) as conn:
        payment_id = tax_payments.list_live_payments(conn, YEAR)[0]["id"]
        blocker = next(b for b in tax_readiness.aggregate_readiness(conn, YEAR)["blockers"]
                       if b["id"] == f"payment:{payment_id}")
    confirm = (f"finance_cli tax payments verify --id {payment_id} --verification user_attested --designated-year "
               f"{YEAR} --confirm")
    assert blocker["next_command"] == confirm
    # The verify preview gives the same reason and step as the list and readiness.
    assert main(["tax", "payments", "verify", "--id", payment_id, "--verification", "ledger_txn", "--designated-year",
                 str(YEAR), "--format", "cli"]) == 0
    assert f"which tax year the payment was applied to is not confirmed" in (verify_out := capsys.readouterr().out)
    assert f"To include it: {confirm}." in verify_out
    assert main([*shlex.split(confirm)[1:], "--commit", "--reason", "user: the June payment was the 2025 Q2 estimate",
                 "--format", "cli"]) == 0
    assert "included_in_filing=True" in capsys.readouterr().out
    with connect(db_path) as conn:
        confirmed = tax_payments.list_live_payments(conn, YEAR)[0]
    assert (confirmed["verification"], confirmed["txn_id"], confirmed["included_in_filing"]) == ("user_attested", "jun", True)

    # Confirmed at add time (--confirm states the year), a bank-matched payment counts at once.
    assert main(["tax", "payments", "add", "--year", str(YEAR), "--kind", "estimated", "--period-label", "Q1",
                 "--amount-cents", "120000", "--paid-on", "2025-04-15", "--designated-year", str(YEAR),
                 "--txn-id", "apr", "--verification", "ledger_txn", "--confirm", "--format", "cli"]) == 0
    assert "included_in_filing=True" in capsys.readouterr().out

    # A payment whose amount differs from its bank row does not count.
    assert main(["tax", "payments", "add", "--year", str(YEAR), "--kind", "estimated", "--period-label", "Q1",
                 "--amount-cents", "100000", "--paid-on", "2025-04-15", "--designated-year", str(YEAR),
                 "--txn-id", "apr", "--verification", "user_attested", "--confirm", "--format", "cli"]) == 0
    assert "included_in_filing=False" in capsys.readouterr().out
    with connect(db_path) as conn:
        mismatch = tax_payments.read_payment_facts(conn, {
            "id": "p", "tax_year": YEAR, "designated_year": YEAR, "verification": "user_attested",
            "designation_verified": 1, "origin": "user", "excluded": 0, "txn_id": "apr", "evidence_sha256": None,
            "amount_cents": 100_000, "paid_on": "2025-04-15"})
    assert tax_payments.compute_included_in_filing(mismatch) is False
    assert tax_payments.inclusion_status(mismatch)["why"].startswith(
        "amount differs from the matched bank row apr: $1,000.00 recorded, $1,200.00 on the row")

    # The agency's date may differ from the bank row's posting date by up to the pairing window; the amount is exact.
    with connect(db_path) as conn:
        from finance_cli.transfer_pairs import load_transfer_config

        window = int(load_transfer_config(conn)["lag_days"])

        def facts(**overrides):
            return tax_payments.read_payment_facts(conn, {
                "id": "p", "tax_year": YEAR, "designated_year": YEAR, "verification": "user_attested",
                "designation_verified": 1, "origin": "user", "excluded": 0, "txn_id": "apr",
                "evidence_sha256": None, "amount_cents": 120_000, "paid_on": "2025-04-14", **overrides})

        assert tax_payments.compute_included_in_filing(facts()) is True  # posted one day after the agency's date
        late = date(2025, 4, 15) - timedelta(days=window + 1)
        outside = facts(paid_on=late.isoformat())
        assert tax_payments.compute_included_in_filing(outside) is False
        assert tax_payments.inclusion_status(outside)["why"].startswith(
            f"date differs from the matched bank row apr by {window + 1} days: {late.isoformat()} recorded, "
            "2025-04-15 on the row")
        both = tax_payments.inclusion_status(facts(paid_on=late.isoformat(), amount_cents=100_000))["why"]
        assert both.startswith("amount differs from the matched bank row apr: $1,000.00 recorded, $1,200.00 on the row; "
                               f"date differs from the matched bank row apr by {window + 1} days")


def test_add_preview_next_carries_every_flag_and_runs_as_printed(db_path: Path, capsys) -> None:
    import shlex

    assert main(["tax", "payments", "add", "--year", str(YEAR), "--jurisdiction", "US-FED", "--kind", "estimated",
                 "--period-label", "Q1", "--amount-cents", "170000", "--paid-on", "2025-04-15", "--designated-year",
                 str(YEAR), "--verification", "user_attested", "--confirm", "--format", "json"]) == 0
    next_command = json.loads(capsys.readouterr().out)["data"]["next"]
    assert "--jurisdiction US-FED --kind estimated" in next_command and "--verification user_attested" in next_command
    assert main([*shlex.split(next_command)[1:], "--reason", "Q1 federal estimate", "--format", "cli"]) == 0
    assert "recorded" in capsys.readouterr().out
    with connect(db_path) as conn:
        payment = tax_payments.list_live_payments(conn, YEAR)[0]
    assert (payment["jurisdiction"], payment["kind"], payment["included_in_filing"]) == ("US-FED", "estimated", True)


def test_attested_estimated_payment_path_is_stated_and_runs_as_printed(db_path: Path, capsys) -> None:
    import shlex

    from finance_cli import tax_readiness

    add = ["tax", "payments", "add", "--year", str(YEAR), "--kind", "estimated", "--period-label", "Q2",
           "--amount-cents", "10000", "--paid-on", "2025-06-15", "--designated-year", str(YEAR),
           "--verification", "user_attested", "--commit", "--reason", "estimated payment made in June",
           "--format", "cli"]
    assert main(add) == 0
    out = capsys.readouterr().out
    assert "included_in_filing=False" in out and "attested without --confirm" in out
    with connect(db_path) as conn:
        payment_id = tax_payments.list_live_payments(conn, YEAR)[0]["id"]
        blocker = next(b for b in tax_readiness.aggregate_readiness(conn, YEAR)["blockers"]
                       if b["id"] == f"payment:{payment_id}")
    expected = (f"finance_cli tax payments verify --id {payment_id} --verification user_attested "
                f"--designated-year {YEAR} --confirm")
    assert blocker["next_command"] == expected
    assert main(["tax", "payments", "list", "--year", str(YEAR), "--format", "cli"]) == 0
    listing = capsys.readouterr().out
    assert payment_id in listing and f"To include it (preview, then commit as it prints): {expected}" in listing
    assert main([*shlex.split(expected)[1:], "--format", "cli"]) == 0
    assert "--commit --reason" in capsys.readouterr().out

    # Attesting at add time with --confirm counts at once.
    q3 = [token.replace("2025-06-15", "2025-09-15").replace("Q2", "Q3") for token in add]
    assert main([*q3, "--confirm"]) == 0
    out = capsys.readouterr().out
    assert "included_in_filing=True" in out and "the user's confirmed attestation" in out


def test_verify_ledger_txn_requires_linked_transaction(db_path: Path) -> None:
    with connect(db_path) as conn:
        payment_id = tax_payments.handle_payments_add(
            _args(amount_cents=10_000, paid_on="2025-06-16", commit=True, reason="manual"), conn
        )["data"]["payment"]["id"]
        with pytest.raises(ValidationError) as excinfo:
            tax_payments.handle_payments_verify(
                _args(payment_id=payment_id, verification="ledger_txn", designated_year=YEAR), conn
            )
        assert excinfo.value.error_code == "missing_txn_id"


def test_verify_unknown_payment_is_not_found(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(NotFoundError):
            tax_payments.handle_payments_verify(_args(payment_id="nope", verification="agency_record"), conn)


# ---------------------------------------------------------------------------
# software_prefill
# ---------------------------------------------------------------------------


def test_software_prefill_never_included_and_raises_blocker(db_path: Path) -> None:
    with connect(db_path) as conn:
        payment_id = _prefill_row(conn, designated_year=YEAR)
        row = conn.execute("SELECT origin, verification, designation_verified FROM tax_payments").fetchone()
        assert tuple(row) == ("software_prefill", "none", 0)

        listing = tax_payments.handle_payments_list(_args(), conn)["data"]
        payment = listing["payments"][0]
        assert payment["included"] is False
        assert payment["included_in_filing"] is False
        assert [b["payment_id"] for b in listing["blockers"]] == [payment_id]
        blocker = listing["blockers"][0]
        assert blocker["id"] == f"payment:{payment_id}"
        assert blocker["kind"] == "unverified_software_prefill_payment"
        assert blocker["severity"] == "block"
        assert blocker["owner"] == "user"
        assert "2,500.00 on 2025-04-15" in blocker["detail"] and "no agency record attached" in blocker["detail"]
        assert f"tax payments exclude --id {payment_id}" in blocker["detail"]
        assert blocker["next_command"] == f"finance_cli tax payments list --year {YEAR}"
        assert tax_payments.payment_readiness_blockers(conn, YEAR) == listing["blockers"]
        assert tax_payments.payment_readiness_blockers(conn, YEAR + 1) == []


def test_software_prefill_ledger_verification_never_includes_but_keeps_blocker(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-04-15", description="IRS USATAXPYMT", amount_cents=-250_000)
        payment_id = _prefill_row(conn, designated_year=YEAR, txn_id="irs1")
        payment = tax_payments.handle_payments_verify(
            _args(payment_id=payment_id, verification="ledger_txn", commit=True, reason="matches ledger"), conn
        )["data"]["payment"]
        assert payment["designation_verified"] == 0
        assert payment["included_in_filing"] is False
        assert len(tax_payments.payment_readiness_blockers(conn, YEAR)) == 1


def test_software_prefill_verified_by_agency_record_clears_blocker(db_path: Path) -> None:
    with connect(db_path) as conn:
        payment_id = _prefill_row(conn)
        payment = tax_payments.handle_payments_verify(
            _args(
                payment_id=payment_id,
                verification="agency_record",
                designated_year=YEAR,
                evidence_sha256=agency_record(conn),
                commit=True,
                reason="IRS transcript",
            ),
            conn,
        )["data"]["payment"]
        assert payment["origin"] == "software_prefill"
        assert payment["included_in_filing"] is True
        assert tax_payments.payment_readiness_blockers(conn, YEAR) == []


def test_software_prefill_excluded_clears_blocker(db_path: Path) -> None:
    with connect(db_path) as conn:
        payment_id = _prefill_row(conn)
        assert len(tax_payments.payment_readiness_blockers(conn, YEAR)) == 1

        preview = tax_payments.handle_payments_exclude(_args(payment_id=payment_id), conn)["data"]
        assert preview["dry_run"] is True
        assert preview["payment"]["excluded"] == 1
        assert len(tax_payments.payment_readiness_blockers(conn, YEAR)) == 1

        committed = tax_payments.handle_payments_exclude(
            _args(payment_id=payment_id, commit=True, reason="books do not show it"), conn
        )["data"]
        assert committed["payment"]["excluded"] == 1
        assert committed["payment"]["included"] is False
        assert committed["payment"]["included_in_filing"] is False
        assert committed["superseded_id"] == payment_id
        assert tax_payments.payment_readiness_blockers(conn, YEAR) == []
        assert _count(conn) == 2

        with pytest.raises(NotFoundError):
            tax_payments.handle_payments_exclude(_args(payment_id=payment_id), conn)
        with pytest.raises(ValidationError) as excinfo:
            tax_payments.handle_payments_exclude(_args(payment_id=committed["payment"]["id"]), conn)
        assert excinfo.value.error_code == "payment_excluded"


# ---------------------------------------------------------------------------
# add: preview-by-default and validation
# ---------------------------------------------------------------------------


def test_add_without_commit_writes_nothing(db_path: Path) -> None:
    with connect(db_path) as conn:
        bare = tax_payments.handle_payments_add(_args(), conn)["data"]
        assert bare["dry_run"] is True
        assert bare["would_change"] == 0
        assert bare["side_effects"] == []
        assert bare["next"] == f"finance_cli tax payments add --year {YEAR} --commit"

        preview = tax_payments.handle_payments_add(
            _args(
                jurisdiction="us-ny",
                kind="estimated",
                amount_cents=125_000,
                paid_on="2025-09-15",
                designated_year=YEAR,
                verification="agency_record",
                evidence_sha256=agency_record(conn),
            ),
            conn,
        )["data"]
        assert preview["dry_run"] is True
        assert preview["would_change"] == 1
        assert preview["payment"]["jurisdiction"] == "US-NY"
        assert preview["payment"]["id"] is None
        assert preview["payment"]["included_in_filing"] is True
        assert _count(conn) == 0


def test_add_commit_requires_reason_and_inserts_default_excluded_row(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_payments.handle_payments_add(_args(amount_cents=10_000, paid_on="2025-06-16", commit=True), conn)
        assert excinfo.value.error_code == "missing_reason"
        assert _count(conn) == 0

        created = tax_payments.handle_payments_add(
            _args(amount_cents=10_000, paid_on="2025-06-16", period_label="Q2", commit=True, reason="check #101"),
            conn,
        )["data"]["payment"]
        assert created["origin"] == "user"
        assert created["verification"] == "none"
        assert created["designation_verified"] == 0
        assert created["included"] is False
        assert created["included_in_filing"] is False
        assert created["period_label"] == "Q2"
        assert _count(conn) == 1


def test_add_validates_fields(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_payments.handle_payments_add(_args(commit=True, reason="x"), conn)
        assert excinfo.value.error_code == "missing_payment_fields"
        for bad in (
            {"amount_cents": 0, "paid_on": "2025-06-16"},
            {"amount_cents": 100, "paid_on": "June 16"},
            {"amount_cents": 100, "paid_on": "2025-06-16", "kind": "quarterly"},
            {"amount_cents": 100, "paid_on": "2025-06-16", "verification": "trust_me"},
            {"amount_cents": 100, "paid_on": "2025-06-16", "origin": "robot"},
            {"amount_cents": 100, "paid_on": "2025-06-16", "verification": "ledger_txn"},
        ):
            with pytest.raises(ValidationError):
                tax_payments.handle_payments_add(_args(**bad), conn)
        with pytest.raises(NotFoundError):
            tax_payments.handle_payments_add(_args(amount_cents=100, paid_on="2025-06-16", txn_id="missing"), conn)
        assert _count(conn) == 0


def test_bare_payment_leaves_preview_via_cli_and_write_zero_rows(db_path: Path, capsys) -> None:
    from finance_cli import tax_profile

    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2026, "prep.mode", "self_prep", status="attested", source="user")
        conn.commit()
    for leaf in ("suggest", "add", "verify", "exclude"):
        assert main(["tax", "payments", leaf]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "success"
        assert payload["data"]["dry_run"] is True
        assert payload["data"]["would_change"] == 0
        assert payload["data"]["side_effects"] == []
        # The parser's defaults are what the call previewed with, so its commit form names them.
        assert payload["data"]["next"].startswith(f"finance_cli tax payments {leaf}")
        assert payload["data"]["next"].endswith("--commit")
    with connect(db_path) as conn:
        assert _count(conn) == 0


def test_list_is_scoped_to_year_and_hides_superseded_rows(db_path: Path) -> None:
    with connect(db_path) as conn:
        for year, paid_on in ((YEAR, "2025-06-16"), (YEAR + 1, "2026-01-15")):
            tax_payments.handle_payments_add(
                _args(year=year, amount_cents=1_000, paid_on=paid_on, commit=True, reason="seed"), conn
            )
        listing = tax_payments.handle_payments_list(_args(), conn)["data"]
        assert listing["tax_year"] == YEAR
        assert listing["count"] == 1
        assert listing["payments"][0]["tax_year"] == YEAR
        assert listing["included_total_cents"] == 0


def test_ledger_txn_with_missing_transaction_is_not_included() -> None:
    assert tax_payments.compute_included_in_filing(_row(verification="ledger_txn", txn_id=None)) is False
    assert tax_payments.verification_broken(_row(verification="ledger_txn", txn_id=None)) is True
    assert tax_payments.verification_broken(_row(verification="ledger_txn", txn_id="txn-1")) is False


def test_ledger_txn_payment_not_included_after_transaction_deleted(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "irs1", date="2025-06-16", description="IRS USATAXPYMT", amount_cents=-10_000)
        payment_id = tax_payments.handle_payments_add(
            _args(
                amount_cents=10_000,
                paid_on="2025-06-16",
                txn_id="irs1",
                verification="ledger_txn",
                designated_year=YEAR,
                commit=True,
                reason="ledger verified",
            ),
            conn,
        )["data"]["payment"]["id"]
        listing = tax_payments.handle_payments_list(_args(), conn)["data"]
        assert listing["payments"][0]["id"] == payment_id
        assert listing["payments"][0]["included_in_filing"] is False  # the year is not confirmed
        assert listing["payments"][0]["designation_verified"] == 0

        conn.execute("DELETE FROM transactions WHERE id = 'irs1'")
        conn.commit()
        assert conn.execute("SELECT txn_id FROM tax_payments WHERE id = ?", (payment_id,)).fetchone()[0] is None

        listing = tax_payments.handle_payments_list(_args(), conn)["data"]
        payment = listing["payments"][0]
        assert payment["included"] is False
        assert payment["included_in_filing"] is False
        assert payment["verification_broken"] is True
        assert payment["verification_broken_reason"]
        assert listing["included_count"] == 0
        assert listing["included_total_cents"] == 0


def test_two_connections_superseding_same_payment_one_conflicts(db_path: Path, monkeypatch) -> None:
    with connect(db_path) as conn:
        payment_id = tax_payments.handle_payments_add(
            _args(amount_cents=10_000, paid_on="2025-06-16", commit=True, reason="seed"), conn
        )["data"]["payment"]["id"]

    barrier = threading.Barrier(2)
    real_plan = tax_payments.LedgerPlan

    def synced_plan(*args, **kwargs):
        plan = real_plan(*args, **kwargs)
        if kwargs.get("op") == "tax.payments.verify":
            barrier.wait(timeout=15)
        return plan

    monkeypatch.setattr(tax_payments, "LedgerPlan", synced_plan)
    outcomes: list[tuple[str, str | None]] = []

    def worker() -> None:
        try:
            with connect(db_path) as conn:
                tax_payments.handle_payments_verify(
                    _args(
                        payment_id=payment_id,
                        verification="agency_record",
                        designated_year=YEAR,
                        commit=True,
                        reason="verify race",
                    ),
                    conn,
                )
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
        live = conn.execute("SELECT COUNT(*) FROM tax_payments WHERE supersedes_id IS NULL").fetchone()[0]
        total = conn.execute("SELECT COUNT(*) FROM tax_payments").fetchone()[0]
    assert live == 1
    assert total == 2
