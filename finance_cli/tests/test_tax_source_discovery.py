from __future__ import annotations

import json
import shlex
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from finance_cli import tax_intake, tax_profile, tax_sources
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
ENVELOPE_KEYS = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}
EVIDENCE_KEYS = {"txn_ids", "count", "rules", "account_ids", "expects", "prior_return_ids"}


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _source(conn, institution: str, *, year: int = YEAR, kind: str = "bank", expect=None) -> str:
    result = tax_sources.handle_sources_add(
        Namespace(
            year=year, kind=kind, institution=institution, profile_label=None, role=None,
            access_mode=None, expect=expect, opened_on=None, closed_on=None, notes=None, dry_run=False,
        ),
        conn,
    )
    return result["data"]["source_id"]


def _account(
    conn, account_id: str, institution: str, *, account_type: str = "checking",
    last4: str | None = None, active: bool = True, item: str | None = None,
) -> None:
    conn.execute(
        "INSERT INTO accounts "
        "(id, institution_name, account_type, card_ending, is_active, plaid_item_id) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (account_id, institution, account_type, last4, int(active), item),
    )
    conn.commit()


def _origin(conn) -> None:
    # Inventory discovery is independent of transaction heuristics: cover the paying account.
    _account(conn, "origin", "Origin Community Bank")
    _source(conn, "Origin Community Bank")


def _txn(
    conn, txn_id: str, description: str, *, amount: int = -10000, account: str = "origin",
    date: str = "2025-06-15", payment: bool = False, active: bool = True,
) -> None:
    conn.execute(
        "INSERT INTO transactions "
        "(id, account_id, date, description, amount_cents, source, is_payment, is_active) "
        "VALUES (?, ?, ?, ?, ?, 'manual', ?, ?)",
        (txn_id, account, date, description, amount, int(payment), int(active)),
    )
    conn.commit()


def _candidates(conn, *, year: int = YEAR, refresh: bool = True, commit: bool = True, reason="test") -> dict:
    return tax_sources.handle_sources_candidates(
        Namespace(year=year, refresh=refresh, commit=commit, reason=reason), conn
    )["data"]


def _only(data: dict, institution: str | None = None) -> dict:
    candidates = data["forgotten_candidates"]
    if institution is not None:
        candidates = [candidate for candidate in candidates if candidate["institution_hint"] == institution]
    assert len(candidates) == 1, candidates
    candidate = candidates[0]
    assert {"id", "fingerprint", "kind", "institution_hint", "evidence"} <= set(candidate)
    assert EVIDENCE_KEYS <= set(candidate["evidence"])
    return candidate


def _stored(conn) -> list[dict]:
    return [dict(row) for row in conn.execute("SELECT * FROM tax_source_candidates ORDER BY fingerprint").fetchall()]


def _prior_return(conn, return_id: str, year: int, documents: list[dict], *, supersedes_id=None) -> None:
    conn.execute(
        "INSERT INTO tax_prior_returns "
        "(id, tax_year, filing_status, agi_cents, source_pdf_sha256, extraction_json, "
        "income_documents_json, supersedes_id) VALUES (?, ?, 'single', 100000, ?, '{}', ?, ?)",
        (return_id, year, "a" * 64, json.dumps(documents), supersedes_id),
    )
    conn.commit()


@pytest.mark.parametrize(
    ("description", "institution"),
    [
        ("AMEX PAYMENT", "American Express"),
        ("CHASE CREDIT CARD AUTOPAY", "Chase"),
        ("CAPITAL ONE ONLINE PAYMENT", "Capital One"),
        ("DISCOVER CARD PAYMENT", "Discover"),
        ("CITICARDS AUTOPAY", "Citi"),
        ("BARCLAYS CARD PAYMENT", "Barclays"),
    ],
)
def test_card_payment_outflow_discovers_bundled_issuers(db_path: Path, description: str, institution: str) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "card-pay", description)
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == institution
    assert candidate["kind"] == "card"
    assert candidate["evidence"]["txn_ids"] == ["card-pay"]
    assert candidate["evidence"]["count"] == 1
    assert "card_payment" in candidate["evidence"]["rules"]


def test_payment_flag_is_sufficient_without_payment_words(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "flagged", "AMERICAN EXPRESS", payment=True)
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == "American Express"
    assert "card_payment" in candidate["evidence"]["rules"]


@pytest.mark.parametrize("description", ["TRANSFER TO ACCOUNT ENDING IN 4321", "TRANSFER LAST 4 4321", "TRANSFER TO XXXX4321"])
def test_transfer_unknown_last_four_discovers_bank(db_path: Path, description: str) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "transfer", description)
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == "Unknown account ending in 4321"
    assert candidate["kind"] == "bank"
    assert candidate["evidence"]["txn_ids"] == ["transfer"]
    assert "unknown_last4" in candidate["evidence"]["rules"]


@pytest.mark.parametrize(
    ("description", "institution", "kind", "forms"),
    [
        ("PAYPAL TRANSFER", "PayPal", "wallet", {"1099-K"}),
        ("VENMO FUNDING", "Venmo", "wallet", {"1099-K"}),
        ("CASH APP FUNDING TRANSFER", "Cash App", "wallet", {"1099-K"}),
        ("STRIPE FUNDING TRANSFER", "Stripe", "payment_processor", {"1099-K"}),
        ("FIDELITY TRANSFER", "Fidelity", "brokerage", {"1099-INT", "1099-DIV", "1099-B"}),
        ("CHARLES SCHWAB TRANSFER", "Schwab", "brokerage", {"1099-INT", "1099-DIV", "1099-B"}),
        ("ROBINHOOD TRANSFER", "Robinhood", "brokerage", {"1099-DIV", "1099-B"}),
    ],
)
def test_funding_outflows_discover_wallet_processor_and_brokerage(
    db_path: Path, description: str, institution: str, kind: str, forms: set[str],
) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "funding", description)
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == institution
    assert candidate["kind"] == kind
    assert "funding_leg" in candidate["evidence"]["rules"]
    assert candidate["evidence"]["txn_ids"] == ["funding"]
    assert set(candidate["evidence"]["expects"]) == forms


@pytest.mark.parametrize(
    ("description", "amount", "payment"),
    [
        ("AMEX PAYMENT REVERSAL", 10000, True),
        ("PAYPAL TRANSFER", 10000, False),
        ("AMEX COFFEE PURCHASE", -500, False),
        ("PAYPAL COFFEE PURCHASE", -500, False),
        ("ORDINARY GROCERY PURCHASE", -500, False),
    ],
)
def test_payment_and_funding_rules_do_not_match_ordinary_spend_or_inflows(
    db_path: Path, description: str, amount: int, payment: bool,
) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "not-a-candidate", description, amount=amount, payment=payment)
        assert _candidates(conn)["forgotten_candidates"] == []
        assert _stored(conn) == []


def test_interest_credit_requires_missing_form_expectation(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "interest", "INTEREST PAID", amount=123)
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == "Origin Community Bank"
    assert candidate["kind"] == "bank"
    assert "interest_credit" in candidate["evidence"]["rules"]
    assert candidate["evidence"]["account_ids"] == ["origin"]
    assert candidate["evidence"]["txn_ids"] == ["interest"]
    assert "1099-INT" in candidate["evidence"]["expects"]


def test_expected_interest_form_suppresses_interest_candidate(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "origin", "Origin Community Bank")
        _source(conn, "Origin Community Bank", expect=json.dumps({"forms": ["1099-INT"]}))
        _txn(conn, "interest", "INTEREST CREDIT", amount=123)
        assert _candidates(conn)["forgotten_candidates"] == []


def test_interest_debit_is_not_interest_income(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "interest-charge", "INTEREST CHARGED", amount=-123)
        assert _candidates(conn)["forgotten_candidates"] == []


def test_closed_account_with_active_year_activity_is_discovered(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _account(conn, "closed", "Closed Community Bank", active=False)
        _txn(conn, "closed-activity", "GROCERY PURCHASE", account="closed")
        _account(conn, "old-closed", "Old Closed Bank", active=False)
        _txn(conn, "old-activity", "GROCERY PURCHASE", account="old-closed", date="2024-12-31")
        _account(conn, "removed-closed", "Removed Closed Bank", active=False)
        _txn(conn, "removed-activity", "GROCERY PURCHASE", account="removed-closed", active=False)
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == "Closed Community Bank"
    assert "closed_account" in candidate["evidence"]["rules"]
    assert candidate["evidence"]["account_ids"] == ["closed"]
    assert candidate["evidence"]["txn_ids"] == ["closed-activity"]


def test_prior_year_live_income_document_issuers_are_discovered_and_merged(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _prior_return(conn, "live", 2024, [
            {"issuer": "American Express", "doc_type": "1099-INT", "kind": "bank"},
            {"issuer": "AMEX", "doc_type": "1099-DIV", "kind": "bank"},
            {"issuer": "Prior Payroll Inc", "doc_type": "W-2", "kind": "payroll"},
            {"issuer": "Origin Community Bank", "doc_type": "1099-INT"},
        ])
        _prior_return(conn, "old", 2024, [{"issuer": "Superseded Issuer", "doc_type": "1099-INT"}], supersedes_id="live")
        _prior_return(conn, "too-old", 2023, [{"issuer": "Too Old Issuer", "doc_type": "1099-INT"}])
        _prior_return(conn, "same-year", 2025, [{"issuer": "Same Year Issuer", "doc_type": "1099-INT"}])
        data = _candidates(conn)
        assert {candidate["institution_hint"] for candidate in data["forgotten_candidates"]} == {
            "American Express", "Prior Payroll Inc",
        }
        candidate = _only(data, "American Express")
        payroll = _only(data, "Prior Payroll Inc")
    assert "prior_year_issuer" in candidate["evidence"]["rules"]
    assert candidate["evidence"]["prior_return_ids"] == ["live"]
    assert set(candidate["evidence"]["expects"]) == {"1099-INT", "1099-DIV"}
    assert candidate["evidence"]["txn_ids"] == []
    assert payroll["kind"] == "payroll"
    assert payroll["evidence"]["expects"] == ["W-2"]


def test_aliases_and_multiple_rules_merge_stable_fingerprint_and_update_evidence(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "first", "AMEX PAYMENT")
        first = _only(_candidates(conn))
        repeated = _only(_candidates(conn))
        assert (repeated["id"], repeated["fingerprint"]) == (first["id"], first["fingerprint"])
        assert repeated["evidence"] == first["evidence"]
        assert len(_stored(conn)) == 1

        _txn(conn, "second", "american express payment transfer ending in 4321")
        merged = _only(_candidates(conn))
        rows = _stored(conn)
    assert len(rows) == 1
    assert (merged["id"], merged["fingerprint"]) == (first["id"], first["fingerprint"])
    assert merged["institution_hint"] == "American Express"
    assert set(merged["evidence"]["txn_ids"]) == {"first", "second"}
    assert merged["evidence"]["count"] == 2
    assert {"card_payment", "unknown_last4"} <= set(merged["evidence"]["rules"])
    assert len(merged["evidence"]["rules"]) == len(set(merged["evidence"]["rules"]))
    assert rows[0]["fingerprint"] == first["fingerprint"]
    assert json.loads(rows[0]["evidence_json"]) == merged["evidence"]


def test_fingerprint_depends_on_normalized_institution_and_tax_year_not_transaction_id(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "first", "AMEX PAYMENT")
        first = _only(_candidates(conn))
        _txn(conn, "prior", "American Express Payment", date="2024-06-15")
        _source(conn, "Origin Community Bank", year=2024)
        prior = _only(_candidates(conn, year=2024))
        assert first["fingerprint"] != prior["fingerprint"]
        _txn(conn, "alias", "AMERICAN EXPRESS PAYMENT")
        updated = _only(_candidates(conn))
    assert updated["fingerprint"] == first["fingerprint"]
    assert len({first["fingerprint"], prior["fingerprint"]}) == 2


def test_dismissed_candidate_stays_absent_after_refresh_and_new_evidence(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "first", "AMEX PAYMENT")
        candidate = _only(_candidates(conn))
        tax_sources.handle_sources_dismiss(
            Namespace(candidate=candidate["id"], reason="not my account", dry_run=False), conn
        )
        _txn(conn, "second", "AMERICAN EXPRESS AUTOPAY")
        assert _candidates(conn)["forgotten_candidates"] == []
        assert _candidates(conn, refresh=False, commit=False)["forgotten_candidates"] == []
        assert tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]["forgotten_candidates"] == []
        rows = _stored(conn)
    assert len(rows) == 1
    assert rows[0]["id"] == candidate["id"]
    assert rows[0]["status"] == "dismissed"
    assert rows[0]["dismissed_reason"] == "not my account"


@pytest.mark.parametrize(
    "patterns",
    [
        pytest.param([{"regex": "(", "canonical_name": "Acme", "kind": "bank", "expects": []}], id="bad-regex"),
        pytest.param([{"regex": "(?au)acme", "canonical_name": "Acme", "kind": "bank", "expects": []}], id="conflicting-regex-flags"),
        pytest.param([{"regex": "a{999999999999999999999}", "canonical_name": "Acme", "kind": "bank", "expects": []}], id="oversized-regex-repeat"),
        pytest.param([{"regex": "acme", "canonical_name": "Acme", "kind": "invalid", "expects": []}], id="bad-kind"),
        pytest.param({"regex": "acme"}, id="not-list"),
        pytest.param([None], id="bad-entry"),
        pytest.param([{"regex": "acme"}], id="missing-fields"),
        pytest.param([{"regex": "acme", "canonical_name": "Acme", "kind": "bank", "expects": "1099-INT"}], id="bad-expects"),
        pytest.param(None, id="null"),
    ],
)
@pytest.mark.parametrize("write_path", ["direct", "preview", "commit"])
def test_discovery_patterns_reject_invalid_writes_before_changes(db_path: Path, patterns, write_path: str) -> None:
    with connect(db_path) as conn:
        original = tax_profile.set_fact(conn, YEAR, "discovery.patterns", [])
        before_changes = conn.total_changes
        with pytest.raises(ValidationError) as invalid:
            if write_path == "direct":
                tax_profile.set_fact(conn, YEAR, "discovery.patterns", patterns)
            else:
                tax_intake.handle_profile_set(
                    Namespace(
                        year=YEAR, key="discovery.patterns", value=json.dumps(patterns),
                        reason="invalid pattern", commit=write_path == "commit",
                    ),
                    conn,
                )
        assert invalid.value.error_code == "invalid_discovery_patterns"
        assert conn.total_changes == before_changes
        assert tax_profile.get_fact(conn, YEAR, "discovery.patterns") == original
        assert tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]["forgotten_candidates"] == []
        assert _candidates(conn, refresh=False, commit=False)["forgotten_candidates"] == []


@pytest.mark.parametrize("field,value", [("regex", "("), ("kind", "invalid"), ("expects", "1099-INT")])
def test_discovery_patterns_legacy_invalid_values_share_validation_code(db_path: Path, field: str, value) -> None:
    patterns = [{"regex": "acme", "canonical_name": "Acme", "kind": "bank", "expects": []}]
    patterns[0][field] = value
    with connect(db_path) as conn:
        fact = tax_profile.set_fact(conn, YEAR, "discovery.patterns", [])
        conn.execute("UPDATE tax_profile SET value_json = ? WHERE id = ?", (json.dumps(patterns), fact["id"]))
        conn.commit()
        for args, handler in [
            (Namespace(year=YEAR), tax_sources.handle_sources_status),
            (Namespace(year=YEAR, refresh=False, commit=False), tax_sources.handle_sources_candidates),
            (Namespace(year=YEAR, refresh=True, commit=False), tax_sources.handle_sources_candidates),
        ]:
            with pytest.raises(ValidationError) as invalid:
                handler(args, conn)
            assert invalid.value.error_code == "invalid_discovery_patterns"


@pytest.mark.parametrize("status", ["unknown", "declined"])
def test_discovery_patterns_valueless_status_preserves_defaults(db_path: Path, status: str) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "bundled", "AMEX PAYMENT")
        tax_profile.set_fact(conn, YEAR, "discovery.patterns", None, status=status)
        assert _only(_candidates(conn))["institution_hint"] == "American Express"


def test_discovery_patterns_fact_adds_user_pattern_without_replacing_defaults(db_path: Path) -> None:
    patterns = [{"regex": r"\bacme\s+invest\b", "canonical_name": "Acme Investments", "kind": "brokerage", "expects": ["1099-B"]}]
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "custom", "ACME INVEST TRANSFER")
        _txn(conn, "bundled", "AMEX PAYMENT")
        assert {candidate["institution_hint"] for candidate in _candidates(conn)["forgotten_candidates"]} == {"American Express"}
        args = dict(year=YEAR, key="discovery.patterns", value=json.dumps(patterns), reason="user pattern")
        preview = tax_intake.handle_profile_set(Namespace(**args, commit=False), conn)["data"]
        assert preview["dry_run"] is True
        assert tax_profile.get_fact(conn, YEAR, "discovery.patterns") is None
        tax_intake.handle_profile_set(Namespace(**args, commit=True), conn)
        assert tax_profile.get_fact(conn, YEAR, "discovery.patterns")["value"] == patterns
        data = _candidates(conn)
        assert {candidate["institution_hint"] for candidate in data["forgotten_candidates"]} == {"American Express", "Acme Investments"}
        custom = _only(data, "Acme Investments")
        status = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]
        assert {candidate["institution_hint"] for candidate in status["forgotten_candidates"]} == {
            "American Express", "Acme Investments",
        }
        _source(conn, "Origin Community Bank", year=2024)
        _txn(conn, "prior-custom", "ACME INVEST TRANSFER", date="2024-06-15")
        assert _candidates(conn, year=2024)["forgotten_candidates"] == []
    assert custom["kind"] == "brokerage"
    assert custom["evidence"]["txn_ids"] == ["custom"]
    assert custom["evidence"]["expects"] == ["1099-B"]
    assert "funding_leg" in custom["evidence"]["rules"]


def test_refresh_preview_is_canonical_deterministic_and_writes_nothing(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "card", "AMEX PAYMENT")
        before_changes = conn.total_changes
        first = _candidates(conn, commit=False, reason=None)
        second = _candidates(conn, commit=False, reason=None)
        assert conn.total_changes == before_changes
        assert _stored(conn) == []
        assert ENVELOPE_KEYS <= set(first)
        assert first["dry_run"] is True
        assert first["would_change"] == 1
        assert first["plan_hash"].startswith("sha256:")
        assert first["plan_hash"] == second["plan_hash"]
        assert first["batch_id"] is None and first["backup_path"] is None
        assert "--commit" in first["next"] and "--refresh" in first["next"]
        assert _only(first)["institution_hint"] == "American Express"
        assert _only(second)["fingerprint"] == _only(first)["fingerprint"]


@pytest.mark.parametrize("reason", [None, "", "   "])
@pytest.mark.parametrize("refresh", [False, True])
def test_refresh_commit_requires_nonblank_reason_and_writes_nothing(
    db_path: Path, reason: str | None, refresh: bool,
) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "card", "AMEX PAYMENT")
        before_changes = conn.total_changes
        with pytest.raises(ValidationError) as missing:
            _candidates(conn, refresh=refresh, reason=reason)
        assert missing.value.error_code == "reason_required"
        assert conn.total_changes == before_changes
        assert _stored(conn) == []


def test_plain_list_and_status_never_discover_or_update_candidates(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "first", "AMEX PAYMENT")
        before_changes = conn.total_changes
        assert _candidates(conn, refresh=False, commit=False, reason=None)["forgotten_candidates"] == []
        assert tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]["forgotten_candidates"] == []
        assert conn.total_changes == before_changes
        candidate = _only(_candidates(conn))
        before_rows = _stored(conn)
        _txn(conn, "second", "AMERICAN EXPRESS PAYMENT")
        before_changes = conn.total_changes
        listed = _only(_candidates(conn, refresh=False, commit=False, reason=None))
        status = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]
        assert listed["evidence"] == candidate["evidence"]
        assert status["forgotten_candidates"][0]["evidence"] == candidate["evidence"]
        assert _stored(conn) == before_rows
        assert conn.total_changes == before_changes


def test_transactions_are_scoped_to_year_and_active_rows(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "before", "AMEX PAYMENT", date="2024-12-31")
        _txn(conn, "after", "CHASE PAYMENT", date="2026-01-01")
        _txn(conn, "removed", "CITI PAYMENT", active=False)
        _txn(conn, "start", "DISCOVER PAYMENT", date="2025-01-01")
        _txn(conn, "end", "DISCOVER AUTOPAY", date="2025-12-31")
        candidate = _only(_candidates(conn))
    assert candidate["institution_hint"] == "Discover"
    assert set(candidate["evidence"]["txn_ids"]) == {"start", "end"}
    assert candidate["evidence"]["count"] == 2


@pytest.mark.parametrize("covered_by", ["source", "account"])
def test_known_institution_suppresses_payment_and_funding_candidates(db_path: Path, covered_by: str) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        if covered_by == "account":
            _account(conn, "amex", "American Express", account_type="credit_card")
            _account(conn, "paypal", "PayPal")
        else:
            _source(conn, "American Express", kind="card")
            _source(conn, "PayPal", kind="wallet")
        _txn(conn, "card", "AMEX PAYMENT")
        _txn(conn, "wallet", "PAYPAL TRANSFER")
        data = _candidates(conn)
    if covered_by == "source":
        assert data["forgotten_candidates"] == []
    else:
        assert not any(
            "card_payment" in candidate["evidence"]["rules"]
            for candidate in data["forgotten_candidates"]
        )
        paypal = _only(data, "PayPal")
        assert {"account_inventory", "funding_leg"} <= set(paypal["evidence"]["rules"])


def test_known_last_four_suppresses_unknown_account_candidate(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _account(conn, "known", "Known Community Bank", last4="4321")
        _source(conn, "Known Community Bank")
        _txn(conn, "transfer", "TRANSFER TO ACCOUNT ENDING IN 4321")
        assert _candidates(conn)["forgotten_candidates"] == []


def test_other_year_source_does_not_suppress_current_year_candidate(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _source(conn, "American Express", year=2024, kind="card")
        _txn(conn, "payment", "AMEX PAYMENT")
        assert _only(_candidates(conn))["institution_hint"] == "American Express"


def test_account_and_plaid_inventory_merge_institution_and_suppress_covered_source(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, status) "
            "VALUES ('inventory', 'inventory-item', 'Inventory Bank', 'active')"
        )
        conn.commit()
        _account(conn, "inventory-one", "Inventory Bank", item="inventory-item")
        _account(conn, "inventory-two", "Inventory Bank", item="inventory-item")
        candidate = _only(_candidates(conn))
        assert candidate["institution_hint"] == "Inventory Bank"
        assert {"account_inventory", "plaid_inventory"} <= set(candidate["evidence"]["rules"])
        assert set(candidate["evidence"]["account_ids"]) == {"inventory-one", "inventory-two"}
        _source(conn, "Inventory Bank")
        assert _candidates(conn)["forgotten_candidates"] == []


@pytest.fixture()
def frozen_now(monkeypatch) -> datetime:
    now = datetime(2026, 10, 22, 12, tzinfo=timezone.utc)

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return now if tz is not None else now.replace(tzinfo=None)

    monkeypatch.setattr(tax_sources, "datetime", FrozenDateTime)
    return now


def _item(conn, item: str, institution: str, *, status="active", error=None, consent=None) -> None:
    conn.execute(
        "INSERT INTO plaid_items "
        "(id, plaid_item_id, institution_name, status, error_code, consent_expiration_time) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (f"row-{item}", item, institution, status, error, consent),
    )
    conn.commit()


def test_connection_health_aggregates_error_and_three_orphans(db_path: Path, frozen_now: datetime) -> None:
    with connect(db_path) as conn:
        _item(conn, "broken", "Broken Bank", status="error", error="ITEM_LOGIN_REQUIRED")
        for index in range(3):
            _account(conn, f"orphan-{index}", "Broken Bank", item="broken")
        health = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]["connection_health"]
    assert len(health) == 1
    entry = health[0]
    assert entry["plaid_item"] == "broken"
    assert entry["status"] == "error"
    assert entry["error_code"] == "ITEM_LOGIN_REQUIRED"
    assert entry["orphan_accounts"] == 3
    assert {"status_not_active", "no_recent_transactions"} <= set(entry["reasons"])
    assert set(entry["account_ids"]) == {"orphan-0", "orphan-1", "orphan-2"}


def test_connection_health_reports_missing_item_expiring_and_expired_consent(
    db_path: Path, frozen_now: datetime,
) -> None:
    with connect(db_path) as conn:
        _account(conn, "missing", "Missing Bank", item="not-in-inventory")
        _item(conn, "expiring", "Expiring Bank", consent=(frozen_now + timedelta(days=2)).isoformat())
        _item(conn, "expired", "Expired Bank", consent=(frozen_now - timedelta(days=1)).isoformat())
        _item(conn, "healthy", "Healthy Bank", consent=(frozen_now + timedelta(days=180)).isoformat())
        _account(conn, "fresh", "Healthy Bank", item="healthy")
        _txn(conn, "fresh-txn", "GROCERIES", account="fresh", date=frozen_now.date().isoformat())
        health = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]["connection_health"]
    by_item = {entry["plaid_item"]: entry for entry in health}
    assert set(by_item) == {"not-in-inventory", "expiring", "expired"}
    assert by_item["not-in-inventory"]["status"] == "missing"
    assert "plaid_item_missing" in by_item["not-in-inventory"]["reasons"]
    assert by_item["not-in-inventory"]["orphan_accounts"] == 1
    assert "consent_expiring" in by_item["expiring"]["reasons"]
    assert "consent_expired" in by_item["expired"]["reasons"]


def test_connection_health_flags_active_stale_accounts_not_fresh_or_inactive(
    db_path: Path, frozen_now: datetime,
) -> None:
    with connect(db_path) as conn:
        _account(conn, "stale", "Stale Bank")
        _account(conn, "never-synced", "Never Synced Bank")
        _account(conn, "fresh", "Fresh Bank")
        _account(conn, "inactive", "Inactive Bank", active=False)
        _txn(conn, "stale-txn", "GROCERIES", account="stale", date=(frozen_now - timedelta(days=91)).date().isoformat())
        _txn(conn, "removed-fresh", "GROCERIES", account="stale", date=frozen_now.date().isoformat(), active=False)
        _txn(conn, "fresh-txn", "GROCERIES", account="fresh", date=(frozen_now - timedelta(days=1)).date().isoformat())
        before_changes = conn.total_changes
        health = tax_sources.handle_sources_status(Namespace(year=YEAR), conn)["data"]["connection_health"]
        assert conn.total_changes == before_changes
    stale_ids = {
        account_id
        for entry in health if "no_recent_transactions" in entry["reasons"]
        for account_id in entry["account_ids"]
    }
    assert stale_ids == {"stale", "never-synced"}


def test_candidates_cli_leaf_dispatches_list_preview_and_commit(db_path: Path) -> None:
    from finance_cli import __main__ as cli_main

    parser = cli_main.build_parser()
    base = ["tax", "sources", "candidates", "--year", str(YEAR)]
    listed = parser.parse_args(base)
    preview = parser.parse_args([*base, "--refresh"])
    committed = parser.parse_args([*base, "--refresh", "--commit", "--reason", "discovery regression"])
    assert listed.command_name == "tax.sources.candidates"
    assert listed.func is tax_sources.handle_sources_candidates
    assert not listed.refresh and not listed.commit
    assert preview.refresh and not preview.commit
    assert committed.refresh and committed.commit
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "card", "AMEX PAYMENT")
        before_changes = conn.total_changes
        assert listed.func(listed, conn)["data"]["forgotten_candidates"] == []
        assert preview.func(preview, conn)["data"]["dry_run"] is True
        assert conn.total_changes == before_changes
        result = committed.func(committed, conn)["data"]
        assert result["dry_run"] is False
        assert _only(result)["institution_hint"] == "American Express"
        assert len(_stored(conn)) == 1


@pytest.mark.parametrize("reason", [None, "user's refresh; $(false)"])
@pytest.mark.parametrize("has_candidate", [False, True])
@pytest.mark.parametrize("refresh", [False, True])
@pytest.mark.parametrize("year", [None, YEAR])
def test_candidates_top_level_next_commands_run_with_required_reason(
    db_path: Path, monkeypatch, reason: str | None, has_candidate: bool, refresh: bool, year: int | None,
) -> None:
    from finance_cli import __main__ as cli_main

    monkeypatch.setattr(tax_sources, "default_prep_year", lambda: YEAR)
    parser = cli_main.build_parser()

    def command_args(command: str) -> Namespace:
        tokens = shlex.split(command)
        assert tokens[0] == "finance_cli"
        assert not any(token in {"|", ";", "<reason>"} for token in tokens)
        return parser.parse_args(tokens[1:])

    with connect(db_path) as conn:
        _origin(conn)
        if has_candidate:
            _txn(conn, "card", "AMEX PAYMENT")
        before_changes = conn.total_changes
        preview = _candidates(conn, year=year, refresh=refresh, commit=False, reason=reason)
        assert conn.total_changes == before_changes
        expected = ["finance_cli", "tax", "sources", "candidates"]
        if year is not None:
            expected.extend(["--year", str(year)])
        if refresh:
            expected.append("--refresh")
        expected.append("--commit")
        if reason is not None:
            expected.extend(["--reason", reason])
        assert preview["next"] == shlex.join(expected)
        if not refresh:
            assert preview["commit_command"] == preview["next"]
        commit_args = command_args(preview["next"])
        assert commit_args.year == year
        assert commit_args.refresh is refresh and commit_args.commit
        assert commit_args.reason == reason
        if reason is None:
            with pytest.raises(ValidationError) as missing:
                commit_args.func(commit_args, conn)
            assert missing.value.error_code == "reason_required"
            assert conn.total_changes == before_changes
            commit_args = command_args(f"{preview['next']} --reason r")
        committed = commit_args.func(commit_args, conn)["data"]
        assert committed["dry_run"] is False
        assert len(_stored(conn)) == int(has_candidate)
        status_args = command_args(committed["next"])
        assert status_args.command_name == "tax.sources.status"
        assert status_args.year == YEAR
        assert status_args.func(status_args, conn)["data"]["year"] == YEAR


def test_identical_refresh_is_noop_and_evidence_update_preview_does_not_write(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "first", "AMEX PAYMENT")
        candidate = _only(_candidates(conn))
        unchanged = _candidates(conn)
        assert unchanged["would_change"] == 0
        assert _only(unchanged)["id"] == candidate["id"]

        _txn(conn, "second", "AMERICAN EXPRESS PAYMENT")
        before_rows = _stored(conn)
        before_changes = conn.total_changes
        preview = _candidates(conn, commit=False, reason=None)
        assert preview["would_change"] == 1
        proposed = _only(preview)
        assert proposed["fingerprint"] == candidate["fingerprint"]
        assert set(proposed["evidence"]["txn_ids"]) == {"first", "second"}
        assert proposed["evidence"]["count"] == 2
        assert conn.total_changes == before_changes
        assert _stored(conn) == before_rows
        assert _only(_candidates(conn, refresh=False, commit=False))["evidence"] == candidate["evidence"]


def test_commit_without_refresh_refreshes_candidates(db_path: Path) -> None:
    with connect(db_path) as conn:
        _origin(conn)
        _txn(conn, "card", "AMEX PAYMENT")
        result = _candidates(conn, refresh=False, commit=True, reason="refresh discovery")
        assert result["dry_run"] is False
        assert result["would_change"] == 1
        assert _only(result)["institution_hint"] == "American Express"
        assert len(_stored(conn)) == 1


def test_inventory_discovers_account_without_transactions_and_plaid_without_accounts(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "ledger-only", "Ledger Only Bank")
        _item(conn, "plaid-only", "Plaid Only Bank")
        data = _candidates(conn)
    assert {candidate["institution_hint"] for candidate in data["forgotten_candidates"]} == {
        "Ledger Only Bank", "Plaid Only Bank",
    }
    ledger = _only(data, "Ledger Only Bank")
    plaid = _only(data, "Plaid Only Bank")
    assert ledger["evidence"]["rules"] == ["account_inventory"]
    assert ledger["evidence"]["account_ids"] == ["ledger-only"]
    assert ledger["evidence"]["txn_ids"] == []
    assert ledger["evidence"]["count"] == 0
    assert plaid["evidence"]["rules"] == ["plaid_inventory"]
    assert plaid["evidence"]["account_ids"] == []
    assert plaid["evidence"]["txn_ids"] == []
    assert plaid["evidence"]["count"] == 0
