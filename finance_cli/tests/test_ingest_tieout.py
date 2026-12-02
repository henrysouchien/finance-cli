from __future__ import annotations

import hashlib
import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import agent_artifacts, tax_sources
from finance_cli.db import connect, initialize_database
from finance_cli.statement_totals import compute_statement_tieout


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _account(conn, account_id: str = "a1", kind: str = "checking") -> None:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_type) VALUES (?, 'Test Bank', ?)",
        (account_id, kind),
    )


def _batch(
    conn,
    batch_id: str = "b1",
    *,
    account_id: str | None = "a1",
    period: str | None = "2025-03-01..2025-03-31",
    opening: int | None = 100_000,
    closing: int | None = 80_000,
    amounts: tuple[tuple[int, int], ...] = ((-20_000, 1),),
    section: str | None = None,
    file_hash: str | None = None,
    parser: str = "ai:test-model",
    method: str | None = "printed_summary",
    transaction_account: str = "a1",
    transaction_date: str | None = None,
) -> str:
    file_hash = file_hash or hashlib.sha256(batch_id.encode()).hexdigest()
    conn.execute(
        """
        INSERT INTO import_batches (
            id, source_type, file_path, file_hash_sha256, bank_parser,
            account_id, section_key, statement_period, opening_balance_cents,
            new_balance_cents, total_payments_cents, total_charges_cents,
            tieout_method, reconcile_status
        ) VALUES (?, 'pdf', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'matched')
        """,
        (
            batch_id, f"/statements/{batch_id}.pdf", file_hash, parser,
            account_id, section, period, opening, closing,
            sum(amount for amount, _ in amounts if amount > 0),
            -sum(amount for amount, _ in amounts if amount < 0), method,
        ),
    )
    backend = parser.strip().lower().split(":", 1)[0]
    prefix = f"pdf:{backend}:{file_hash}:" + (f"{section}:" if section else "")
    for index, (amount, active) in enumerate(amounts):
        conn.execute(
            """
            INSERT INTO transactions (
                id, account_id, dedupe_key, date, description, amount_cents, is_active, source
            ) VALUES (?, ?, ?, ?, 'Statement row', ?, ?, 'pdf_import')
            """,
            (
                f"{batch_id}-t{index}", transaction_account, f"{prefix}{index}",
                transaction_date or (period.split("..")[-1] if period else "2025-03-31"),
                amount, active,
            ),
        )
    return file_hash


def _args(**overrides) -> Namespace:
    values = {
        "year": 2025,
        "account_id": None,
        "batch_id": None,
        "record_evidence": False,
        "commit": False,
        "reason": None,
    }
    values.update(overrides)
    return Namespace(**values)


def test_tieout_counts_deactivated_rows(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, opening=100_000, closing=70_000, amounts=((-10_000, 1), (-20_000, 0)))
        # A surviving Plaid duplicate is not part of the printed namespace.
        conn.execute(
            """
            INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)
            VALUES ('plaid-row', 'a1', 'plaid:duplicate', '2025-03-31', 'Same purchase', -20000, 'plaid')
            """
        )
        before = conn.total_changes
        result = compute_statement_tieout(conn, year=2025)
        assert conn.total_changes == before

    assert result["data"]["statements"] == [{
        "batch_id": "b1", "file": "/statements/b1.pdf", "section": None,
        "account_id": "a1", "period": "2025-03-01..2025-03-31", "month": "2025-03", "kind": "checking",
        "opening_cents": 100_000, "net_cents": -30_000, "closing_cents": 70_000,
        "status": "matched", "method": "printed_summary",
        "credits_delta_cents": 0, "debits_delta_cents": 0,
    }]
    assert result["data"]["chain"] == {"breaks": [], "missing_periods": []}
    assert result["data"]["summary"] == result["summary"] == {
        "matched": 1, "mismatch": 0, "no_totals": 0, "ok": True,
    }


def test_chain_break_and_missing_period(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _account(conn, "a2")
        # Insert out of chronological order, and let a second account cover April:
        # that must not mask the first account's gap or join the accounts' balances.
        _batch(conn, "may", period="2025-05-01..2025-05-31", opening=81_000, closing=61_000)
        _batch(conn, "march")
        _batch(conn, "other", account_id="a2", transaction_account="a2", period="2025-04-01..2025-04-30")
        result = compute_statement_tieout(conn, year=2025)

    assert result["data"]["chain"] == {
        "breaks": [{
            "account_id": "a1", "after": "2025-03-31", "closing_cents": 80_000,
            "next_opening_cents": 81_000, "delta_cents": 1_000,
        }],
        "missing_periods": ["2025-04"],
    }
    assert result["summary"] == {"matched": 3, "mismatch": 0, "no_totals": 0, "ok": False}


@pytest.mark.parametrize("section", ["s2", "p3-4"])
def test_section_namespaces_are_disjoint(db_path: Path, section: str) -> None:
    with connect(db_path) as conn:
        _account(conn)
        shared_hash = hashlib.sha256(b"combined statement").hexdigest()
        _batch(conn, "section", section=section, file_hash=shared_hash)
        _batch(conn, "sibling", section="s20", file_hash=shared_hash, opening=500_000, closing=100_000, amounts=((-400_000, 0),))
        _batch(conn, "whole", file_hash=shared_hash, opening=50_000, closing=40_000, amounts=((-10_000, 1),))
        result = compute_statement_tieout(conn, year=2025, batch_id="section")
        whole = compute_statement_tieout(conn, year=2025, batch_id="whole")

    assert result["data"]["statements"][0]["net_cents"] == -20_000
    assert result["data"]["statements"][0]["section"] == section
    assert result["summary"]["ok"] is True
    assert whole["data"]["statements"][0]["net_cents"] == -10_000
    assert whole["summary"]["ok"] is True


def test_filters_use_statement_end_year_without_filtering_printed_dates(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _account(conn, "a2")
        _batch(conn, "cycle", period="2024-12-16..2025-01-15", transaction_date="2024-12-20")
        _batch(conn, "prior", period="2024-11-16..2024-12-15")
        _batch(conn, "other", account_id="a2", transaction_account="a2")
        result = compute_statement_tieout(conn, year=2025, account_id="a1", batch_id="cycle")
        excluded = compute_statement_tieout(conn, year=2025, account_id="a2", batch_id="cycle")

    assert [row["batch_id"] for row in result["data"]["statements"]] == ["cycle"]
    assert result["data"]["statements"][0]["net_cents"] == -20_000
    assert result["summary"]["ok"] is True
    assert excluded["data"]["statements"] == []
    assert excluded["summary"]["ok"] is True


def test_missing_months_and_no_totals_are_diagnostics_not_ok_gates(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, "march", opening=None)
        _batch(conn, "may", period="2025-05-01..2025-05-31", opening=80_000, closing=60_000)
        result = compute_statement_tieout(conn, year=2025)

    assert result["data"]["chain"] == {"breaks": [], "missing_periods": ["2025-04"]}
    assert result["data"]["summary"] == result["summary"] == {
        "matched": 1, "mismatch": 0, "no_totals": 1, "ok": True,
    }


def test_legacy_batch_infers_account_and_year_from_printed_rows(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, account_id=None, period=None)
        result = compute_statement_tieout(conn, year=2025, account_id="a1")

    assert result["data"]["statements"][0]["account_id"] == "a1"
    assert result["summary"]["matched"] == 1


def test_credit_card_roll_and_diagnostic_totals(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, kind="credit_card")
        _batch(conn, opening=100_000, closing=120_000)
        conn.execute("UPDATE import_batches SET total_charges_cents = 19000, total_payments_cents = 300")
        result = compute_statement_tieout(conn, year=2025)

    statement = result["data"]["statements"][0]
    assert statement["status"] == "matched"
    assert statement["credits_delta_cents"] == 300
    assert statement["debits_delta_cents"] == -1_000
    assert result["summary"]["ok"] is True


def test_recomputes_mismatch_and_no_totals_without_trusting_saved_status(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, "mismatch", closing=79_999)
        _batch(conn, "no-totals", opening=None)
        result = compute_statement_tieout(conn, year=2025)

    assert result["summary"] == {"matched": 0, "mismatch": 1, "no_totals": 1, "ok": False}
    assert {row["status"] for row in result["data"]["statements"]} == {"mismatch", "no_totals"}


def test_conflicting_printed_figures_remain_mismatch(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, method="conflict")
        result = compute_statement_tieout(conn, year=2025)

    assert result["data"]["statements"][0]["status"] == "mismatch"
    assert result["summary"]["ok"] is False


def test_backend_prefix_is_literal_not_like_pattern(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        file_hash = _batch(conn, parser="custom_backend:parser")
        _batch(conn, "different", parser="customXbackend:parser", file_hash=file_hash, amounts=((-99_000, 1),))
        result = compute_statement_tieout(conn, year=2025, batch_id="b1")

    assert result["data"]["statements"][0]["net_cents"] == -20_000
    assert result["summary"]["ok"] is True


def test_record_evidence_preview_then_commit(db_path: Path, monkeypatch) -> None:
    from finance_cli.commands.ingest import run_ingest_tieout

    content = b"%PDF-1.7\nstatement tieout evidence fixture\n%%EOF\n"
    file_hash = hashlib.sha256(content).hexdigest()
    artifact_path = "taxdocs/b1.pdf"
    monkeypatch.setattr(agent_artifacts.config, "get_data_dir", lambda: db_path.parent)
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, file_hash=file_hash)
        agent_artifacts.write_artifact_bytes(conn, artifact_path, content)
        agent_artifacts.register_artifact(
            conn, sha256=file_hash, rel_path=artifact_path, name="b1.pdf",
            size_bytes=len(content), magic="application/pdf",
        )
        conn.execute(
            "INSERT INTO tax_sources (id, tax_year, kind, institution_name) VALUES ('source', 2025, 'bank', 'Test Bank')"
        )
        conn.execute(
            "INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES ('link', 'source', 'a1')"
        )
        acquired = tax_sources.mark_source_evidence(
            conn, source_id="source", period="2025-03", state="acquired", account_id="a1",
            artifact_sha256=file_hash, artifact_relpath=artifact_path, commit=True,
            reason="Imported statement",
        )
        prior_id = acquired["evidence_id"]
        evidence_before = [dict(row) for row in conn.execute("SELECT * FROM tax_source_evidence ORDER BY id")]
        ledger_before = conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0]
        preview = run_ingest_tieout(_args(record_evidence=True), conn)
        assert preview["data"]["dry_run"] is True
        assert [dict(row) for row in conn.execute("SELECT * FROM tax_source_evidence ORDER BY id")] == evidence_before
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == ledger_before

        with pytest.raises(ValueError, match="--reason"):
            run_ingest_tieout(_args(record_evidence=True, commit=True), conn)
        assert [dict(row) for row in conn.execute("SELECT * FROM tax_source_evidence ORDER BY id")] == evidence_before

        committed = run_ingest_tieout(
            _args(record_evidence=True, commit=True, reason="Verified original statement balance roll"), conn,
        )
        live = conn.execute("SELECT * FROM tax_source_evidence WHERE supersedes_id IS NULL").fetchall()
        previous = conn.execute("SELECT supersedes_id FROM tax_source_evidence WHERE id = ?", (prior_id,)).fetchone()
        assert committed["data"]["dry_run"] is False
        assert len(live) == 1
        assert live[0]["state"] == "reconciled"
        assert live[0]["reconcile_method"] == "balance_roll"
        assert live[0]["artifact_sha256"] == file_hash
        assert live[0]["artifact_relpath"] == artifact_path
        assert previous[0] == live[0]["id"]
        detail = json.loads(live[0]["detail_json"])
        assert {key: detail[key] for key in ("opening_cents", "net_cents", "closing_cents")} == {
            "opening_cents": 100_000, "net_cents": -20_000, "closing_cents": 80_000,
        }
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] > ledger_before


def _acquired_source(conn, accounts: tuple[str, ...], account_id: str | None = None) -> str:
    conn.execute(
        "INSERT INTO tax_sources (id, tax_year, kind, institution_name) VALUES ('source', 2025, 'bank', 'Test Bank')"
    )
    for account in accounts:
        conn.execute(
            "INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES (?, 'source', ?)",
            (f"link-{account}", account),
        )
    result = tax_sources.mark_source_evidence(
        conn, source_id="source", period="2025-03", state="acquired", account_id=account_id,
        commit=True, reason="Imported statement",
    )
    return result["evidence_id"]


@pytest.mark.parametrize("kind", ["loan", "investment"])
@pytest.mark.parametrize("legacy", [False, True])
def test_non_statement_account_kinds_use_depository_roll(db_path: Path, kind: str, legacy: bool) -> None:
    with connect(db_path) as conn:
        _account(conn, kind=kind)
        _batch(conn, account_id=None if legacy else "a1")
        result = compute_statement_tieout(conn, year=2025)
        assert result["summary"]["matched"] == 1
        assert result["data"]["statements"][0]["kind"] == "depository"
        conn.execute("UPDATE import_batches SET tieout_json=?", (json.dumps({"kind": kind}),))
        assert compute_statement_tieout(conn, year=2025)["summary"]["matched"] == 1


@pytest.mark.parametrize("evidence_account", [None, "a1"])
@pytest.mark.parametrize(
    ("account_kind", "saved_kind", "effective_kind", "closing"),
    [
        ("checking", "credit_card", "credit_card", 120_000),
        ("checking", "card", "credit_card", 120_000),
        ("credit_card", "checking", "checking", 80_000),
        ("loan", None, "depository", 80_000),
    ],
)
def test_evidence_uses_effective_statement_kind(
    db_path: Path, evidence_account: str | None, account_kind: str,
    saved_kind: str | None, effective_kind: str, closing: int,
) -> None:
    from finance_cli.commands.ingest import run_ingest_tieout

    with connect(db_path) as conn:
        _account(conn, kind=account_kind)
        _batch(conn, closing=closing)
        conn.execute("UPDATE import_batches SET tieout_json=?", (json.dumps({"kind": saved_kind}),))
        prior_id = _acquired_source(conn, ("a1",), evidence_account)
        preview = run_ingest_tieout(_args(record_evidence=True), conn)
        assert preview["summary"]["matched"] == 1
        assert conn.execute("SELECT supersedes_id FROM tax_source_evidence WHERE id=?", (prior_id,)).fetchone()[0] is None
        run_ingest_tieout(_args(record_evidence=True, commit=True, reason="Verified signs"), conn)
        live = conn.execute("SELECT * FROM tax_source_evidence WHERE supersedes_id IS NULL").fetchall()
        assert len(live) == 1
        assert live[0]["account_id"] == evidence_account
        assert live[0]["state"] == "reconciled"
        assert json.loads(live[0]["detail_json"])["account_type"] == effective_kind


@pytest.mark.parametrize("other_status", ["matched", "mismatch", "no_totals", "missing"])
def test_shared_source_evidence_requires_every_linked_account(
    db_path: Path, other_status: str,
) -> None:
    from finance_cli.commands.ingest import run_ingest_tieout

    with connect(db_path) as conn:
        _account(conn)
        _account(conn, "a2", "savings")
        _batch(conn)
        if other_status != "missing":
            _batch(
                conn, "b2", account_id="a2", transaction_account="a2",
                opening=None if other_status == "no_totals" else 100_000,
                closing=79_999 if other_status == "mismatch" else 80_000,
            )
        prior_id = _acquired_source(conn, ("a1", "a2"))
        before = conn.total_changes
        preview = run_ingest_tieout(_args(record_evidence=True), conn)
        assert conn.total_changes == before
        assert preview["data"]["dry_run"] is True
        run_ingest_tieout(_args(record_evidence=True, commit=True, reason="Verified linked accounts"), conn)
        live = [dict(row) for row in conn.execute("SELECT * FROM tax_source_evidence WHERE supersedes_id IS NULL")]
        scoped = {row["account_id"]: row for row in live if row["account_id"] is not None}
        assert set(scoped) == ({"a1", "a2"} if other_status == "matched" else {"a1"})
        assert all(row["state"] == "reconciled" for row in scoped.values())
        assert json.loads(scoped["a1"]["detail_json"])["account_type"] == "checking"
        if other_status == "matched":
            assert json.loads(scoped["a2"]["detail_json"])["account_type"] == "savings"
        previous = conn.execute("SELECT supersedes_id FROM tax_source_evidence WHERE id=?", (prior_id,)).fetchone()[0]
        assert previous is None
        assert len(live) == len(scoped) + 1
        assert any(row["id"] == prior_id and row["state"] == "acquired" for row in live)
        months, _ = tax_sources.source_matrix(conn, tax_sources.get_source(conn, "source"), 2025)
        assert months["2025-03"] == ("reconciled" if other_status == "matched" else "acquired")
        count_before = conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0]
        run_ingest_tieout(_args(record_evidence=True, commit=True, reason="Repeat verified rolls"), conn)
        assert conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0] == count_before


@pytest.mark.parametrize("selection", [{"account_id": "a1"}, {"batch_id": "b1"}])
def test_filtered_tieout_keeps_shared_acquisition(db_path: Path, selection: dict) -> None:
    from finance_cli.commands.ingest import run_ingest_tieout

    with connect(db_path) as conn:
        _account(conn)
        _account(conn, "a2")
        _batch(conn)
        _batch(conn, "b2", account_id="a2", transaction_account="a2")
        prior_id = _acquired_source(conn, ("a1", "a2"))
        run_ingest_tieout(
            _args(record_evidence=True, commit=True, reason="Checked selected account", **selection), conn,
        )
        assert conn.execute("SELECT supersedes_id FROM tax_source_evidence WHERE id=?", (prior_id,)).fetchone()[0] is None
        reconciled = conn.execute("SELECT account_id FROM tax_source_evidence WHERE state='reconciled'").fetchall()
        assert [row["account_id"] for row in reconciled] == ["a1"]


@pytest.mark.parametrize("section", [None, "s2", "p3-4"])
def test_real_pdf_writer_namespaces_and_duplicate_endpoints(db_path: Path, section: str | None) -> None:
    from finance_cli.importers.pdf import ExtractResult, import_extracted_statement

    pdf_path = db_path.parent / "statement.pdf"
    pdf_path.write_bytes(b"%PDF-1.7\nreal importer namespace fixture\n%%EOF\n")
    with connect(db_path) as conn:
        _account(conn)
        for parser in ("ai:test-model", "custom_backend:test-model"):
            extracted = ExtractResult(
                transactions=[{"date": "2025-03-15", "description": "Purchase", "amount_cents": -20_000}],
                extracted_total_cents=-20_000, reconciled=True, warnings=[],
                statement_account_type="checking", statement_period_start="2025-03-01",
                statement_period_end="2025-03-31", opening_balance_cents=100_000,
                new_balance_cents=80_000, section_key=section,
                tieout={"kind": "checking", "method": "printed_summary", "status": "matched"},
            )
            imported = import_extracted_statement(
                conn, extracted, pdf_path, parser, account_id="a1", content_text="Printed statement ledger",
            )
            assert imported["inserted"] == 1
        _batch(conn, "april", period="2025-04-01..2025-04-30", opening=80_000, closing=60_000)
        result = compute_statement_tieout(conn, year=2025)
        assert result["summary"] == {"matched": 3, "mismatch": 0, "no_totals": 0, "ok": True}
        assert {row["net_cents"] for row in result["data"]["statements"]} == {-20_000}
        assert result["data"]["chain"] == {"breaks": [], "missing_periods": []}


def test_duplicate_endpoints_do_not_hide_disagreeing_boundary_balances(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn)
        _batch(conn, "first", opening=90_000, closing=70_000)
        _batch(conn, "last", opening=100_000, closing=80_000)
        _batch(conn, "april", period="2025-04-01..2025-04-30", opening=80_000, closing=60_000)
        result = compute_statement_tieout(conn, year=2025)
        assert result["data"]["chain"]["breaks"] == [{
            "account_id": "a1", "after": "2025-03-31", "closing_cents": 70_000,
            "next_opening_cents": 80_000, "delta_cents": 10_000,
        }]
        assert result["summary"]["ok"] is False


def test_an_imported_statement_that_ties_reconciles_its_source_month_without_a_mark(db_path: Path) -> None:
    from finance_cli.commands.ingest import run_ingest_tieout

    with connect(db_path) as conn:
        _account(conn)
        _account(conn, "a2", "savings")
        _batch(conn)
        # No printed period (the statement's month is its latest row) and rows that miss the closing by a cent.
        _batch(conn, "b2", account_id="a2", transaction_account="a2", period=None, closing=79_999,
               transaction_date="2025-03-20")
        for source, account in (("checking", "a1"), ("savings", "a2")):
            conn.execute("INSERT INTO tax_sources (id, tax_year, kind, institution_name, profile_label) "
                         "VALUES (?, 2025, 'bank', 'Test Bank', ?)", (source, source))
            conn.execute("INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES (?, ?, ?)",
                         (f"link-{account}", source, account))
        conn.commit()
        status = tax_sources.handle_sources_status(Namespace(year=2025), conn)
        sources = {source["id"]: source for source in status["data"]["sources"]}
        tieout = run_ingest_tieout(_args(account_id="a2"), conn)
        evidence = conn.execute("SELECT COUNT(*) FROM tax_source_evidence").fetchone()[0]
    # The import that ties is the month's balance roll: nothing is marked by hand, nothing is written.
    assert sources["checking"]["matrix"]["2025-03"] == "reconciled" and evidence == 0
    assert sources["savings"]["matrix"]["2025-03"] == "acquired"
    step = "finance_cli ingest tieout --year 2025 --account-id a2"
    assert sources["savings"]["acquired_cells"] == [{
        "family": "month", "period": "2025-03", "state": "acquired",
        "detail": ("statement imported, but its rows do not tie to its balances "
                   "(mismatch: opening $1,000.00, rows -$200.00, closing $799.99)"),
        "next": step,
    }]
    assert f"      Next: {step}" in status["cli_report"].splitlines()
    # The printed step shows the statement that does not tie, with its figures.
    assert tieout["cli_report"].splitlines()[1:] == [
        "- no period /statements/b2.pdf (account a2): mismatch; opening $1,000.00, rows -$200.00, closing $799.99 "
        "(savings roll)",
    ]
