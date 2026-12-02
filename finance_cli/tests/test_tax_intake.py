from __future__ import annotations

import json
import shlex
from argparse import Namespace
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from finance_cli import ledger_guard, tax_intake, tax_profile, tax_sources
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.tax_intake import questions

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "tax" / "expense_policy_v1.json"
ENVELOPE_KEYS = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        assert conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'tax_config'").fetchone() is None
    return path


@pytest.fixture(scope="module")
def contract() -> dict[str, Any]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def _profile_rows(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM tax_profile").fetchone()[0]


def _fact(fact_key: str, value: Any, status: str = "asserted", **extra: Any) -> dict[str, Any]:
    return {"fact_key": fact_key, "value": value, "status": status, **extra}


def _all_pending(conn, tax_year: int) -> list[dict[str, Any]]:
    """Every pending question; a turn is capped at 8, so the cap is lifted for enumeration."""
    with mock.patch.object(tax_intake, "MAX_QUESTIONS_PER_TURN", len(questions.QUESTIONS)):
        return tax_intake.next_questions(conn, tax_year, limit=len(questions.QUESTIONS))["pending"]


def _pending_keys(conn, tax_year: int) -> set[str]:
    return {item["fact_key"] for item in _all_pending(conn, tax_year)}


FULL_2025: list[dict[str, Any]] = [
    _fact("identity.filing_status", "single"),
    _fact("identity.dependents", 0),
    _fact("identity.state", "NY"),
    _fact("identity.locality", "NYC"),
    _fact("identity.timezone", "America/New_York"),
    _fact("identity.extension_filed", False),
    _fact("identity.prior_year_folder", "/tmp/tax-2024"),
    _fact("institutions.inventory_confirmed", True, "attested"),
    _fact("institutions.second_profiles", []),
    _fact("commingling.business_on_personal", True),
    _fact("commingling.personal_on_business", False),
    _fact("business.entity_type", "sole_prop"),
    _fact("business.revenue_platforms", ["stripe"]),
    _fact(
        "business.income_matchers",
        [{"match_kind": "description_regex", "match_spec": "STRIPE TRANSFER", "rationale": "processor payouts"}],
    ),
    _fact("business.employees", False),
    _fact("business.other_income_types", []),
    _fact("business.naics", "541511"),
    _fact("business.irs_activity_code", "541510", "attested"),
    _fact("business.accounting_method", "cash", "attested"),
    _fact("business.material_participation", True, "attested"),
    _fact("business.started_or_acquired_year", 2019, "attested"),
    _fact("business.payments_requiring_1099", False, "attested"),
    _fact("home_office.method", "actual"),
    _fact("home_office.exclusive_use", True, "attested"),
    _fact("home_office.office_sqft", 120),
    _fact("home_office.total_sqft", 900),
    _fact("home_office.expenses", {"rent": {"direct_cents": 0, "indirect_cents": 2_400_000}}),
    _fact("home_office.same_space_as_prior_year", True),
    _fact("health.coverage_type", "marketplace"),
    _fact("health.premiums_paid", {"annual_cents": 960000, "tie": {"attested": True}}),
    _fact("insurance.policies", []),
    _fact("assets.digital_assets", False),
    _fact("assets.foreign_accounts", True),
    _fact("assets.foreign_accounts_detail", "Wise UK, highest balance GBP 8000"),
    _fact("prior_year.return_filed", "filed", "attested"),
    _fact("prior_year.carryovers", ["none"], "attested"),
    _fact("payments.estimated_payments_made", False, "attested"),
]

# Asked only under conditions FULL_2025 does not meet: the earned income credit questions need a
# frozen return that could carry the credit, and line J needs line I answered yes.
NOT_IN_FULL_2025 = {
    "credits.date_of_birth",
    "credits.spouse_date_of_birth",
    "credits.claimable_as_dependent",
    "credits.qualifying_child_of_another",
    "credits.taxpayer_id",
    "credits.months_main_home_in_us",
    "credits.months_main_home_in_state",
    "credits.us_citizen_or_resident_all_year",
    "credits.foreign_earned_income_exclusion",
    "credits.eic_qualifying_children",
    "credits.investment_income_cents",
    "credits.separated_spouse_rule",
    "credits.prior_credit_disallowed",
    "business.filed_required_1099s",
}

STICKY_KEYS = {
    "identity.filing_status",
    "identity.state",
    "identity.locality",
    "identity.timezone",
    "identity.prior_year_folder",
    "business.entity_type",
    "business.naics",
    "home_office.office_sqft",
    "home_office.total_sqft",
}
RECONFIRM_KEYS = {
    "identity.dependents",
    "institutions.second_profiles",
    "commingling.business_on_personal",
    "commingling.personal_on_business",
    "business.revenue_platforms",
    "business.income_matchers",
    "business.employees",
    "business.irs_activity_code",
    "business.accounting_method",
    "business.started_or_acquired_year",
    "home_office.method",
    "home_office.exclusive_use",
    "health.coverage_type",
    "insurance.policies",
    "assets.foreign_accounts",
    "assets.foreign_accounts_detail",
}
VOLATILE_KEYS = {
    "identity.extension_filed",
    "institutions.inventory_confirmed",
    "business.other_income_types",
    "business.material_participation",
    "business.payments_requiring_1099",
    "home_office.same_space_as_prior_year",
    "home_office.expenses",
    "health.premiums_paid",
    "assets.digital_assets",
    "prior_year.return_filed",
    "prior_year.carryovers",
    "payments.estimated_payments_made",
}


# ---------------------------------------------------------------------------
# Catalog shape
# ---------------------------------------------------------------------------


def test_catalog_entries_are_well_formed_and_cover_canonical_keys() -> None:
    keys = [question["fact_key"] for question in questions.QUESTIONS]
    assert len(keys) == len(set(keys))
    assert set(keys) == STICKY_KEYS | RECONFIRM_KEYS | VOLATILE_KEYS | NOT_IN_FULL_2025
    for question in questions.QUESTIONS:
        assert question["section"] in questions.SECTIONS
        assert question["answer_type"] in questions.ANSWER_TYPES
        assert question["reuse"] in questions.REUSE_MODES
        assert question["evidence_required"] in questions.EVIDENCE_REQUIREMENTS
        if question["answer_type"] == "enum":
            assert question["options"]
        elif question["answer_type"] not in ("text", "list"):
            assert question["options"] == []
        for option in question["options"]:
            assert {"value", "label", "impact_hint"} <= set(option)
        for condition in question["applies_if"]:
            assert condition["op"] in questions.APPLIES_IF_OPS
            assert condition["fact_key"] in keys
        assert set(question.get("requires", ())) <= set(questions.PREREQUISITES)
        assert set(question.get("relevant_if", ())) <= set(questions.LEDGER_SIGNALS)
    by_key = questions.QUESTIONS_BY_KEY
    full = set(keys) - NOT_IN_FULL_2025
    assert {key for key in full if by_key[key]["reuse"] == "sticky"} == STICKY_KEYS
    assert {key for key in full if by_key[key]["reuse"] == "reconfirm"} == RECONFIRM_KEYS
    assert {key for key in full if by_key[key]["reuse"] == "volatile"} == VOLATILE_KEYS
    assert by_key["health.premiums_paid"]["evidence_required"] == "ledger_tie"
    assert by_key["home_office.exclusive_use"]["evidence_required"] == "attest"
    assert by_key["institutions.inventory_confirmed"]["evidence_required"] == "attest"
    assert by_key["institutions.inventory_confirmed"]["requires"] == ["tax_sources"]
    # Taxpayer-only facts are the taxpayer's attestation; every credit question waits on the screen.
    for key in keys:
        if key.startswith(("credits.", "prior_year.")) or by_key[key].get("form_line"):
            assert by_key[key]["evidence_required"] == "attest", key
        if key.startswith("credits."):
            assert by_key[key]["relevant_if"] == ["earned_income_credit_possible"], key


# ---------------------------------------------------------------------------
# intake next
# ---------------------------------------------------------------------------


def test_next_on_empty_db_returns_at_most_eight_grouped_by_section(db_path: Path) -> None:
    with connect(db_path) as conn:
        result = tax_intake.next_questions(conn, 2025)
        assert result["done"] is False
        assert result["answered"] == 0
        assert result["tax_year"] == 2025
        assert len(result["pending"]) == 8
        assert result["remaining"] == 24  # every applicable question; conditional ones are not counted
        pending_keys = [item["fact_key"] for item in result["pending"]]
        assert "identity.locality" not in pending_keys
        assert "home_office.office_sqft" not in pending_keys
        # grouped by section in catalog section order, one contiguous run per section
        sections = [item["section"] for item in result["pending"]]
        assert sections == sorted(sections, key=questions.SECTIONS.index)
        assert [group["section"] for group in result["sections"]] == ["identity", "institutions", "commingling"]
        assert result["sections"][0]["fact_keys"] == pending_keys[:6]
        # The inventory attestation waits for a recorded source and names the step that unblocks it.
        assert "institutions.inventory_confirmed" not in pending_keys
        [blocked] = result["blocked"]
        assert blocked["fact_key"] == "institutions.inventory_confirmed"
        assert blocked["unblock_command"].startswith("finance_cli tax sources add --year 2025 --kind ")
        for item in result["pending"]:
            assert {"fact_key", "prompt", "options", "why_it_matters", "reuse"} <= set(item)
            assert "prior_value" not in item


def test_inventory_attestation_is_asked_once_a_source_is_recorded(db_path: Path) -> None:
    with connect(db_path) as conn:
        only_blocked = tax_intake.next_questions(conn, 2025, section="institutions")
        assert [item["fact_key"] for item in only_blocked["pending"]] == ["institutions.second_profiles"]
        report = tax_intake.handle_intake_next(Namespace(year=2025, section=None, limit=None), conn)["cli_report"]
        assert "unblock: finance_cli tax sources add --year 2025" in report
        tax_intake.answer_questions(conn, 2025, [_fact("institutions.second_profiles", [])], commit=True, reason="t")
        waiting = tax_intake.next_questions(conn, 2025, section="institutions")
        assert waiting["pending"] == [] and waiting["done"] is False and waiting["remaining"] == 1
        assert waiting["next"] == waiting["blocked"][0]["unblock_command"]

        tax_sources.handle_sources_add(
            Namespace(year=2025, kind="bank", institution="Harborlight Credit Union", role="business", dry_run=False),
            conn,
        )
        result = tax_intake.next_questions(conn, 2025, section="institutions")
    assert [item["fact_key"] for item in result["pending"]] == ["institutions.inventory_confirmed"]
    assert result["blocked"] == []


def test_next_cli_report_prints_each_question_with_its_options(db_path: Path) -> None:
    with connect(db_path) as conn:
        result = tax_intake.handle_intake_next(Namespace(year=2025, section=None, limit=None), conn)
    report = result["cli_report"]
    for item in result["data"]["pending"]:
        assert f"- {item['fact_key']} ({item['answer_type']}): {item['prompt']}" in report
    assert "mfj (Married filing jointly)" in report
    assert "finance_cli tax intake answer --year 2025 --facts" in report


def test_next_limit_is_capped_at_eight_and_section_filter_applies(db_path: Path) -> None:
    with connect(db_path) as conn:
        assert len(tax_intake.next_questions(conn, 2025, limit=100)["pending"]) == 8
        assert len(tax_intake.next_questions(conn, 2025, limit=3)["pending"]) == 3
        only_business = tax_intake.next_questions(conn, 2025, section="business")
        assert {item["section"] for item in only_business["pending"]} == {"business"}
        with pytest.raises(ValidationError):
            tax_intake.next_questions(conn, 2025, section="nonsense")
        with pytest.raises(ValidationError):
            tax_intake.next_questions(conn, 2025, limit=0)


def test_applies_if_gates_home_office_questions_on_method(db_path: Path) -> None:
    gated = {
        "home_office.exclusive_use",
        "home_office.office_sqft",
        "home_office.total_sqft",
        "home_office.expenses",
        "home_office.same_space_as_prior_year",
    }
    with connect(db_path) as conn:
        assert not gated & _pending_keys(conn, 2025)

        tax_profile.set_fact(conn, 2025, "home_office.method", "none")
        assert not gated & _pending_keys(conn, 2025)

        tax_profile.set_fact(conn, 2025, "home_office.method", "simplified")
        keys = _pending_keys(conn, 2025)
        assert {
            "home_office.exclusive_use",
            "home_office.office_sqft",
            "home_office.same_space_as_prior_year",
        } <= keys
        assert "home_office.total_sqft" not in keys
        assert "home_office.expenses" not in keys

        tax_profile.set_fact(conn, 2025, "home_office.method", "actual")
        assert gated <= _pending_keys(conn, 2025)


def test_applies_if_gates_locality_premiums_and_foreign_detail(db_path: Path) -> None:
    with connect(db_path) as conn:
        baseline = _pending_keys(conn, 2025)
        assert not {"identity.locality", "health.premiums_paid", "assets.foreign_accounts_detail"} & baseline

        tax_profile.set_fact(conn, 2025, "identity.state", "CA")
        assert "identity.locality" not in _pending_keys(conn, 2025)
        tax_profile.set_fact(conn, 2025, "identity.state", "NY")
        assert "identity.locality" in _pending_keys(conn, 2025)

        tax_profile.set_fact(conn, 2025, "health.coverage_type", "employer")
        assert "health.premiums_paid" not in _pending_keys(conn, 2025)
        tax_profile.set_fact(conn, 2025, "health.coverage_type", "marketplace")
        # Its tie names ledger rows, so it is asked (and counted) once the year's books hold rows.
        assert "health.premiums_paid" not in _pending_keys(conn, 2025)
        _seed_txn(conn)
        assert "health.premiums_paid" in _pending_keys(conn, 2025)

        tax_profile.set_fact(conn, 2025, "assets.foreign_accounts", False)
        assert "assets.foreign_accounts_detail" not in _pending_keys(conn, 2025)
        tax_profile.set_fact(conn, 2025, "assets.foreign_accounts", True)
        assert "assets.foreign_accounts_detail" in _pending_keys(conn, 2025)


def test_unknown_and_declined_answers_count_as_answered_and_needs_reconfirm_is_pending(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.dependents", None, status="unknown")
        tax_profile.set_fact(conn, 2025, "identity.timezone", None, status="declined")
        tax_profile.set_fact(conn, 2025, "identity.state", "NY", status="needs_reconfirm", source="legacy_config")
        result = tax_intake.next_questions(conn, 2025, section="identity")
        keys = {item["fact_key"]: item for item in result["pending"]}
        assert "identity.dependents" not in keys
        assert "identity.timezone" not in keys
        assert result["answered"] == 2
        state = keys["identity.state"]
        assert state["status"] == "needs_reconfirm"
        assert state["prior_value"] == "NY"
        # a needs_reconfirm value still satisfies applies_if of dependents
        assert "identity.locality" in keys


# ---------------------------------------------------------------------------
# intake answer
# ---------------------------------------------------------------------------


def test_answer_without_commit_writes_nothing_and_returns_canonical_envelope(db_path: Path) -> None:
    facts = [_fact("home_office.method", "simplified"), _fact("identity.filing_status", "single")]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, facts)
        assert _profile_rows(conn) == 0
    assert ENVELOPE_KEYS <= set(data)
    assert data["dry_run"] is True
    assert data["would_change"] == 2
    assert data["batch_id"] is None
    assert [entry["fact_key"] for entry in data["would_write"]] == ["home_office.method", "identity.filing_status"]
    assert data["rejected"] == []


def test_answer_commit_writes_all_valid_facts_atomically(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn)  # the year's books hold rows, so the ledger-tied premium question counts
        data = tax_intake.answer_questions(conn, 2025, FULL_2025, commit=True, reason="intake interview")
        assert data["dry_run"] is False
        assert data["rejected"] == []
        assert data["batch_id"]
        assert len(data["written"]) == len(FULL_2025)
        assert _profile_rows(conn) == len(FULL_2025)
        fact = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        assert fact["source"] == "user" and fact["status"] == "asserted" and fact["answered_at"]
        result = tax_intake.next_questions(conn, 2025)
        assert result["done"] is True
        assert result["pending"] == []
        assert result["remaining"] == 0
        assert result["answered"] == len(questions.QUESTIONS) - len(NOT_IN_FULL_2025)


def test_commit_with_any_rejection_writes_nothing(db_path: Path) -> None:
    facts = [
        _fact("identity.filing_status", "single"),
        _fact("identity.state", 5),  # text expected
        _fact("health.coverage_type", "platinum"),  # not an option
    ]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, facts, commit=True, reason="test")
        assert _profile_rows(conn) == 0
    assert data["saved"] is False and data["commit_blocked"] is True and data["batch_id"] is None
    assert [entry["fact_key"] for entry in data["would_write"]] == ["identity.filing_status"]
    assert [entry["fact_key"] for entry in data["rejected"]] == ["identity.state", "health.coverage_type"]
    for entry in data["rejected"]:
        assert entry["reason"]
        assert entry["next_command"].startswith("finance_cli ")


@pytest.mark.parametrize(
    ("fact", "fragment"),
    [
        (_fact("identity.filing_status", "widowed"), "one of"),
        (_fact("identity.dependents", -1), "int"),
        (_fact("identity.dependents", True), "int"),
        (_fact("identity.extension_filed", "yes"), "bool"),
        (_fact("business.revenue_platforms", "stripe"), "list"),
        (_fact("identity.state", "  "), "text"),
        (_fact("identity.timezone", None), "text"),
        (_fact("not.a.question", True), "not an intake question"),
        ({"value": True}, "fact_key"),
        ("identity.state", "object"),
    ],
)
def test_answer_type_enum_and_shape_validation_rejects(db_path: Path, fact: Any, fragment: str) -> None:
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, [fact])
        assert _profile_rows(conn) == 0
    assert data["would_write"] == []
    assert len(data["rejected"]) == 1
    assert fragment in data["rejected"][0]["reason"]


def test_valueless_statuses_skip_type_validation(db_path: Path) -> None:
    facts = [
        _fact("identity.dependents", None, "unknown"),
        _fact("identity.filing_status", None, "declined"),
        _fact("home_office.exclusive_use", None, "unknown"),
    ]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, facts, commit=True, reason="test")
        assert data["rejected"] == []
        assert tax_profile.get_fact(conn, 2025, "identity.dependents")["status"] == "unknown"


def test_duplicate_fact_key_in_one_batch_is_rejected(db_path: Path) -> None:
    facts = [_fact("identity.state", "NY"), _fact("identity.state", "CA")]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, facts)
    assert len(data["would_write"]) == 1
    assert data["rejected"][0]["fact_key"] == "identity.state"


def test_answer_requires_a_list(db_path: Path) -> None:
    with connect(db_path) as conn, pytest.raises(ValidationError):
        tax_intake.answer_questions(conn, 2025, {"fact_key": "identity.state", "value": "NY"})  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# evidence_required
# ---------------------------------------------------------------------------


def _seed_txn(conn, txn_id: str = "t1") -> None:
    conn.execute(
        "INSERT OR IGNORE INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')"
    )
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)
        VALUES (?, 'acct', ?, '2025-01-01', 'Premium', -80000, 'manual')
        """,
        (txn_id, f"dk:{txn_id}"),
    )
    conn.commit()


def test_premiums_without_tie_or_attestation_is_rejected_with_next_command(db_path: Path) -> None:
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(
            conn, 2025, [_fact("health.premiums_paid", {"annual_cents": 960000})], commit=True, reason="test"
        )
        assert _profile_rows(conn) == 0
    assert data["saved"] is False and data["would_write"] == []
    [rejection] = data["rejected"]
    assert rejection["fact_key"] == "health.premiums_paid"
    assert "ledger tie" in rejection["reason"]
    assert "tax intake answer" in rejection["next_command"]
    assert '"tie": {"attested": true}' in rejection["reason"]


def test_premiums_accepted_with_attestation_or_real_ledger_tie(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn)
        attested = _fact("health.premiums_paid", {"annual_cents": 960000, "tie": {"attested": True}})
        via_evidence = _fact("health.premiums_paid", {"annual_cents": 960000}, evidence={"attested": True})
        tied = _fact("health.premiums_paid", {"annual_cents": 80000, "tie": {"txn_ids": ["t1"]}})
        for candidate in (attested, via_evidence, tied):
            data = tax_intake.answer_questions(conn, 2025, [candidate])
            assert data["rejected"] == [], candidate
            assert len(data["would_write"]) == 1

        phantom = _fact("health.premiums_paid", {"annual_cents": 80000, "tie": {"txn_ids": ["nope"]}})
        data = tax_intake.answer_questions(conn, 2025, [phantom])
        assert len(data["rejected"]) == 1
        assert "unknown transactions" in data["rejected"][0]["reason"]

        written = tax_intake.answer_questions(conn, 2025, [tied], commit=True, reason="test")
        assert written["rejected"] == []
        assert tax_profile.get_fact(conn, 2025, "health.premiums_paid")["value"]["tie"] == {"txn_ids": ["t1"]}


def test_attest_required_questions_reject_unattested_values(db_path: Path) -> None:
    unattested = [
        _fact("home_office.exclusive_use", True),
        _fact("institutions.inventory_confirmed", True),
    ]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, unattested)
        assert [entry["fact_key"] for entry in data["rejected"]] == [
            "home_office.exclusive_use",
            "institutions.inventory_confirmed",
        ]
        assert all("attest" in entry["reason"] for entry in data["rejected"])
        assert all("--commit" in entry["next_command"] for entry in data["rejected"])
        assert data["would_write"] == []

        accepted = [
            _fact("home_office.exclusive_use", True, "attested"),
            _fact("institutions.inventory_confirmed", True, evidence={"attested": True}),
        ]
        data = tax_intake.answer_questions(conn, 2025, accepted)
        assert data["rejected"] == []
        assert len(data["would_write"]) == 2


def test_attestation_fix_command_resubmits_the_same_answer_as_attested(db_path: Path) -> None:
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, [_fact("business.accounting_method", "cash")])
        [rejection] = data["rejected"]
        argv = shlex.split(rejection["next_command"])
        assert argv[:5] == ["finance_cli", "tax", "intake", "answer", "--year"]
        facts = json.loads(argv[argv.index("--facts") + 1])
        assert facts == [{"fact_key": "business.accounting_method", "value": "cash", "status": "attested"}]
        assert tax_intake.answer_questions(conn, 2025, facts)["rejected"] == []


@pytest.mark.parametrize(
    ("fact", "fragment"),
    [
        (_fact("credits.date_of_birth", "04/02/1990", "attested"), "YYYY-MM-DD"),
        (_fact("credits.date_of_birth", "2026-01-01", "attested"), "on or before 2025-12-31"),
        (_fact("business.started_or_acquired_year", 2026, "attested"), "from 1900 to 2025"),
        (_fact("credits.months_main_home_in_us", 13, "attested"), "from 0 to 12"),
        (_fact("prior_year.carryovers", [], "attested"), "non-empty list"),
        (_fact("prior_year.carryovers", ["none", "nol"], "attested"), "none must be the only value"),
        (_fact("prior_year.carryovers", ["charity"], "attested"), "values from none, nol"),
    ],
)
def test_new_answer_types_are_validated(db_path: Path, fact: dict[str, Any], fragment: str) -> None:
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, [fact])
    [rejection] = data["rejected"]
    assert fragment in rejection["reason"]


def test_explicit_none_answers_are_recorded(db_path: Path) -> None:
    facts = [
        _fact("identity.prior_year_folder", " None "),
        _fact("prior_year.carryovers", ["none"], "attested"),
        _fact("credits.date_of_birth", "1990-04-02", "attested"),
    ]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, facts, commit=True, reason="no prior-year documents")
        assert data["rejected"] == []
        assert tax_profile.get_fact(conn, 2025, "identity.prior_year_folder")["value"] == "none"
        assert tax_profile.get_fact(conn, 2025, "prior_year.carryovers")["value"] == ["none"]


def test_schedule_c_answers_are_asked_for_schedule_c_businesses_and_line_j_after_line_i(db_path: Path) -> None:
    schedule_c = {
        "business.irs_activity_code",
        "business.accounting_method",
        "business.material_participation",
        "business.started_or_acquired_year",
        "business.payments_requiring_1099",
    }
    with connect(db_path) as conn:
        assert not (schedule_c | {"business.filed_required_1099s"}) & _pending_keys(conn, 2025)
        tax_profile.set_fact(conn, 2025, "business.entity_type", "s_corp")
        assert not schedule_c & _pending_keys(conn, 2025)
        tax_profile.set_fact(conn, 2025, "business.entity_type", "single_member_llc")
        assert schedule_c <= _pending_keys(conn, 2025)
        assert "business.filed_required_1099s" not in _pending_keys(conn, 2025)
        tax_intake.answer_questions(
            conn, 2025, [_fact("business.payments_requiring_1099", True, "attested")], commit=True, reason="paid a contractor"
        )
        assert "business.filed_required_1099s" in _pending_keys(conn, 2025)
        report = tax_intake.handle_intake_next(Namespace(year=2025, section="business", limit=None), conn)["cli_report"]
    assert 'your own statement: answer with "status": "attested"' in report


def _freeze(conn, entries: list[dict[str, Any]]) -> None:
    conn.execute(
        """
        INSERT INTO tax_filing_snapshots
            (id, tax_year, version, ledger_fingerprint, profile_fingerprint, sha256, payload_json,
             markdown, tables_used_json, blockers_json, frozen)
        VALUES ('tfs_1', 2025, 1, 'l', 'p', ?, ?, '# md', '[]', '[]', 1)
        """,
        ("sha256:" + "0" * 64, json.dumps({"entry_payload": entries})),
    )
    conn.commit()


def _net_profit(cents: int, *extra: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"entry_key": "schedule_c.line_31", "kind": "amount", "amount_cents": cents}, *extra]


def _credit_keys(conn) -> set[str]:
    return {key for key in _pending_keys(conn, 2025) if key.startswith("credits.")}


EIC_ASKED_FOR_SINGLE = {
    "credits.date_of_birth",
    "credits.claimable_as_dependent",
    "credits.qualifying_child_of_another",
    "credits.taxpayer_id",
    "credits.months_main_home_in_us",
    "credits.months_main_home_in_state",
    "credits.us_citizen_or_resident_all_year",
    "credits.foreign_earned_income_exclusion",
    "credits.eic_qualifying_children",
    "credits.investment_income_cents",
    "credits.prior_credit_disallowed",
}


def test_credit_questions_wait_for_a_frozen_return_that_could_carry_the_credit(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "single")
        tax_profile.set_fact(conn, 2025, "identity.state", "CA")
        # No frozen snapshot: the credits section is empty and the screen says why.
        assert _credit_keys(conn) == set()
        credits_turn = tax_intake.next_questions(conn, 2025, section="credits")
        assert (credits_turn["pending"], credits_turn["remaining"], credits_turn["done"]) == ([], 0, True)
        screen = tax_intake.earned_income_credit_screen(conn, 2025)
        assert (screen["asked"], screen["reason"], screen["frozen_snapshot_id"], screen["line_31_cents"]) == (False, "neither", None, None)
        assert screen["basis"] == "no earned income credit entry and no Schedule C line 31 (no frozen snapshot yet)"

        _freeze(conn, _net_profit(580_700))
        screen = tax_intake.earned_income_credit_screen(conn, 2025)
        assert screen == {
            "asked": True,
            "reason": "profit_and_agi_under_ceiling",
            "basis": (
                "Schedule C line 31 is $5,807.00 (above $0); no AGI is read back yet, and the screening proxy for AGI "
                "(line 31) is $5,807.00, under the $75,000.00 screening ceiling"
            ),
            "credit_entry_keys": [],
            "frozen_snapshot_id": "tfs_1",
            "readback_sha256": None,
            "line_31_cents": 580_700,
            "agi_cents": None,
            "agi_source": None,
            "screened_cents": 580_700,
            "screened_as": "line_31_proxy",
            "ceiling_cents": 7_500_000,
        }
        assert _credit_keys(conn) == EIC_ASKED_FOR_SINGLE
        # filing status is reused, never asked again; spouse and separated-spouse questions follow it
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "mfj")
        assert _credit_keys(conn) == EIC_ASKED_FOR_SINGLE | {"credits.spouse_date_of_birth"}
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "mfs")
        assert _credit_keys(conn) == EIC_ASKED_FOR_SINGLE | {"credits.separated_spouse_rule"}

        # The software's AGI, once read back, decides the screen over the frozen net profit.
        conn.execute(
            "INSERT INTO ledger_batches (id, op, reason, selector_json, plan_hash) VALUES ('b1', 'tax.entry.verify', 'r', ?, 'h')",
            (json.dumps({"year": 2025, "software_values": {"agi": 9_100_000}}),),
        )
        conn.commit()
        assert _credit_keys(conn) == set()
        screen = tax_intake.earned_income_credit_screen(conn, 2025)
        assert (screen["reason"], screen["agi_source"], screen["agi_cents"]) == ("neither", "readback", 9_100_000)
        assert "AGI read back from the software is $91,000.00, at or above the $75,000.00 screening ceiling" in screen["basis"]


@pytest.mark.parametrize(
    ("entries", "reason"),
    [
        (_net_profit(-50_000), "neither"),
        (_net_profit(9_000_000), "neither"),
        (_net_profit(9_000_000, {"entry_key": "election.eic.claim", "kind": "election", "choice": "yes"}), "eic_entry_found"),
    ],
)
def test_credit_screen_follows_profit_ceiling_and_credit_entries(db_path: Path, entries: list[dict[str, Any]], reason: str) -> None:
    with connect(db_path) as conn:
        _freeze(conn, entries)
        screen = tax_intake.earned_income_credit_screen(conn, 2025)
        assert screen["reason"] == reason
        assert bool(_credit_keys(conn)) is screen["asked"] is (reason != "neither")


def test_review_facts_show_who_answered_when_and_never_claim_verification(db_path: Path) -> None:
    with connect(db_path) as conn:
        _freeze(conn, _net_profit(580_700))
        tax_intake.answer_questions(
            conn,
            2025,
            [
                _fact("identity.filing_status", "single"),
                _fact("credits.date_of_birth", "1990-04-02", "attested"),
                _fact("business.entity_type", "sole_prop"),
                _fact("business.started_or_acquired_year", 2025, "attested"),
            ],
            commit=True,
            reason="intake",
        )
        data = tax_intake.review_facts(conn, 2025)
    rows = {row["fact_key"]: row for row in data["facts"]}
    assert "not verification" in data["statement"]
    assert all(row["verified"] is False for row in rows.values())
    birth = rows["credits.date_of_birth"]
    assert (birth["status"], birth["given_by"], birth["review_checks"], birth["note"]) == ("attested", "user", ["A2"], "age 35 on 2025-12-31")
    assert birth["given_at"]
    assert rows["identity.filing_status"]["status"] == "asserted"
    assert rows["business.started_or_acquired_year"]["note"] == "line H checked for 2025"
    unanswered = rows["credits.taxpayer_id"]
    assert unanswered["status"] == "unanswered"
    assert unanswered["ask_command"] == "finance_cli tax intake next --year 2025 --section credits"
    lines = "\n".join(tax_intake.review_fact_lines(data))
    assert (
        "  A2 earned income credit questions: asked (reason: profit_and_agi_under_ceiling): Schedule C line 31 is $5,807.00"
        in lines
    )
    assert "1 of 10 answered; ask: finance_cli tax intake next --year 2025 --section credits" in lines
    assert '  A2 credits.date_of_birth = "1990-04-02" (age 35 on 2025-12-31); attested by user at ' in lines
    assert "  A2 credits.taxpayer_id: not answered; ask: finance_cli tax intake next --year 2025 --section credits" in lines
    assert "  A8 business.accounting_method [Schedule C line F]: not answered" in lines


def test_preview_with_rejection_reports_partial_error_through_handler(db_path: Path) -> None:
    args = Namespace(
        year=2025,
        facts=json.dumps([_fact("health.premiums_paid", {"annual_cents": 1})]),
        commit=False,
        reason=None,
    )
    with connect(db_path) as conn:
        result = tax_intake.handle_intake_answer(args, conn)
        assert _profile_rows(conn) == 0
    assert result["status"] == "partial_error"
    assert result["data"]["dry_run"] is True
    assert result["data"]["rejected"][0]["fact_key"] == "health.premiums_paid"
    assert result["data"]["rejected"][0]["next_command"]


def test_commit_with_rejection_is_not_saved_and_reports_each_fact(db_path: Path) -> None:
    facts = [_fact("identity.filing_status", "single"), _fact("identity.state", 5)]
    args = Namespace(year=2025, facts=json.dumps(facts), commit=True, reason="intake")
    with connect(db_path) as conn:
        result = tax_intake.handle_intake_answer(args, conn)
        assert _profile_rows(conn) == 0
    assert result["status"] == "not_saved"
    assert result["summary"]["written"] == 0 and result["summary"]["rejected"] == 1
    report = result["cli_report"]
    assert "not saved. 1 of 2 fact(s) rejected" in report
    assert "none of the 1 valid fact(s) were written" in report
    assert "- identity.state: " in report and "expects a text value" in report
    assert "    fix: finance_cli tax intake next --year 2025" in report
    assert "committed" not in report


# ---------------------------------------------------------------------------
# rollover
# ---------------------------------------------------------------------------


def test_rollover_preview_writes_nothing(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_intake.answer_questions(conn, 2025, FULL_2025, commit=True, reason="seed")
        before = _profile_rows(conn)
        data = tax_intake.rollover_intake(conn, 2025, 2026)
        assert _profile_rows(conn) == before
    assert ENVELOPE_KEYS <= set(data)
    assert data["dry_run"] is True
    assert data["would_change"] == len(STICKY_KEYS) + len(RECONFIRM_KEYS)
    assert {item["fact_key"] for item in data["would_copy"]} == STICKY_KEYS | RECONFIRM_KEYS
    assert set(data["skipped_volatile"]) == VOLATILE_KEYS


def test_rollover_commit_copies_sticky_and_reconfirm_and_leaves_volatile_unanswered(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_intake.answer_questions(conn, 2025, FULL_2025, commit=True, reason="seed")
        data = tax_intake.rollover_intake(conn, 2025, 2026, commit=True, reason="new year")
        assert data["dry_run"] is False
        assert data["batch_id"]
        assert {item["fact_key"] for item in data["copied"]} == STICKY_KEYS | RECONFIRM_KEYS
        assert set(data["skipped_volatile"]) == VOLATILE_KEYS

        for fact_key in STICKY_KEYS:
            fact = tax_profile.get_fact(conn, 2026, fact_key)
            assert (fact["status"], fact["source"]) == ("asserted", "prior_year"), fact_key
        for fact_key in RECONFIRM_KEYS:
            fact = tax_profile.get_fact(conn, 2026, fact_key)
            assert (fact["status"], fact["source"]) == ("needs_reconfirm", "prior_year"), fact_key
        for fact_key in VOLATILE_KEYS:
            assert tax_profile.get_fact(conn, 2026, fact_key) is None, fact_key
        assert tax_profile.get_fact(conn, 2026, "identity.state")["value"] == "NY"

        # prior year untouched
        assert tax_profile.get_fact(conn, 2025, "identity.dependents")["status"] == "asserted"


def test_next_after_rollover_returns_only_reconfirm_and_volatile_deltas(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_intake.answer_questions(conn, 2025, FULL_2025, commit=True, reason="seed")
        tax_intake.rollover_intake(conn, 2025, 2026, commit=True, reason="new year")
        _seed_txn(conn)
        conn.execute("UPDATE transactions SET date = '2026-01-05' WHERE id = 't1'")  # 2026 books hold rows

        pending = _all_pending(conn, 2026)
        pending_keys = {item["fact_key"] for item in pending}
        # 2026 has no recorded source yet, so the inventory attestation waits rather than being asked.
        assert pending_keys == (RECONFIRM_KEYS | VOLATILE_KEYS) - {"institutions.inventory_confirmed"}
        blocked = tax_intake.next_questions(conn, 2026, section="institutions")["blocked"]
        assert [item["fact_key"] for item in blocked] == ["institutions.inventory_confirmed"]
        assert not pending_keys & STICKY_KEYS
        for item in pending:
            if item["fact_key"] in RECONFIRM_KEYS:
                assert item["status"] == "needs_reconfirm"
                assert "prior_value" in item
            else:
                assert item["reuse"] == "volatile"
                assert "prior_value" not in item

        first_turn = tax_intake.next_questions(conn, 2026)
        assert first_turn["answered"] == len(STICKY_KEYS)
        assert first_turn["remaining"] == len(RECONFIRM_KEYS | VOLATILE_KEYS)
        assert len(first_turn["pending"]) <= 8

        # reconfirming a fact removes it from the delta list
        tax_intake.answer_questions(
            conn, 2026, [_fact("identity.dependents", 1)], commit=True, reason="reconfirmed"
        )
        assert "identity.dependents" not in _pending_keys(conn, 2026)


def test_rollover_does_not_overwrite_current_year_answers_and_is_idempotent(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_intake.answer_questions(conn, 2025, FULL_2025, commit=True, reason="seed")
        tax_intake.answer_questions(conn, 2026, [_fact("identity.state", "CA")], commit=True, reason="moved")

        first = tax_intake.rollover_intake(conn, 2025, 2026, commit=True, reason="new year")
        assert "identity.state" in first["skipped_existing"]
        assert "identity.state" not in {item["fact_key"] for item in first["copied"]}
        assert tax_profile.get_fact(conn, 2026, "identity.state")["value"] == "CA"
        assert tax_profile.get_fact(conn, 2026, "identity.state")["source"] == "user"

        second = tax_intake.rollover_intake(conn, 2025, 2026, commit=True, reason="again")
        assert second["copied"] == []
        assert second["would_change"] == 0
        assert "identity.filing_status" in second["unchanged"]


def test_rollover_never_launders_unconfirmed_or_valueless_facts(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.state", "NY", status="needs_reconfirm", source="legacy_config")
        tax_profile.set_fact(conn, 2025, "identity.filing_status", None, status="declined")
        tax_profile.set_fact(conn, 2025, "legacy.custom_key", "x", status="asserted")
        data = tax_intake.rollover_intake(conn, 2025, 2026, commit=True, reason="new year")
        state = tax_profile.get_fact(conn, 2026, "identity.state")
        assert state["status"] == "needs_reconfirm"  # sticky key stays unconfirmed
        assert tax_profile.get_fact(conn, 2026, "identity.filing_status") is None
        assert data["skipped_valueless"] == ["identity.filing_status"]
        # keys outside the catalog default to reconfirm
        assert tax_profile.get_fact(conn, 2026, "legacy.custom_key")["status"] == "needs_reconfirm"


def test_rollover_rejects_same_year(db_path: Path) -> None:
    with connect(db_path) as conn, pytest.raises(ValidationError):
        tax_intake.rollover_intake(conn, 2025, 2025)


def test_rollover_handler_requires_reason_on_commit_and_defaults_years(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_intake.answer_questions(conn, 2025, [_fact("identity.state", "NY")], commit=True, reason="seed")
        with pytest.raises(ValidationError) as excinfo:
            tax_intake.handle_intake_rollover(Namespace(from_year=2025, to_year=2026, commit=True, reason=None), conn)
        assert excinfo.value.error_code == "missing_reason"
        assert _profile_rows(conn) == 1

        result = tax_intake.handle_intake_rollover(
            Namespace(from_year=2025, to_year=2026, commit=True, reason="new year"), conn
        )
        assert result["data"]["dry_run"] is False
        assert [item["fact_key"] for item in result["data"]["copied"]] == ["identity.state"]
        assert "status" not in result


# ---------------------------------------------------------------------------
# ExpensePolicyV1 / C3 contract fixture (shared with the Ledger plan's L15 test)
# ---------------------------------------------------------------------------


def test_fixture_canonical_keys_match_the_catalog_and_forbid_legacy_names(contract: dict[str, Any]) -> None:
    assert contract["schema_version"] == "ExpensePolicyV1"
    canonical = contract["canonical_fact_keys"]
    for name in ("commingling_business_on_personal", "commingling_personal_on_business", "business_income_matchers"):
        assert canonical[name] in questions.QUESTIONS_BY_KEY
    assert canonical["home_office_method"] in questions.QUESTIONS_BY_KEY
    assert canonical["expense_policy_prefix"] == tax_intake.EXPENSE_POLICY_PREFIX
    assert not set(contract["forbidden_legacy_ledger_keys"]) & set(questions.QUESTIONS_BY_KEY)


def test_valid_policies_normalize_with_treatment_defaulted_from_home_office_method(contract: dict[str, Any]) -> None:
    assert contract["valid_policies"]
    for case in contract["valid_policies"]:
        normalized = tax_intake.normalize_and_validate_expense_policy(
            case["fact_key"], case["input"], home_office_method=case["home_office_method"]
        )
        assert normalized["treatment"] == case["expected_treatment"], case["fact_key"]
        assert normalized["treatment"] in tax_intake.VALID_TREATMENTS
        assert normalized["match_kind"] in tax_intake.VALID_MATCH_KINDS
        assert normalized["business_pct_bp"] == case["input"]["business_pct_bp"]
        assert normalized["rationale"] == case["input"]["rationale"]
        assert normalized["category"] == case["input"].get("category")
        assert normalized["schedule_c_line"] == case["input"].get("schedule_c_line")
        assert set(normalized) == {
            "match_kind",
            "match_spec",
            "business_pct_bp",
            "treatment",
            "category",
            "schedule_c_line",
            "rationale",
        }


def test_treatment_default_depends_on_home_office_method() -> None:
    policy = {"match_kind": "category", "match_spec": "Rent", "business_pct_bp": 1500, "rationale": "home"}
    for method, expected in (
        (None, "ledger"),
        ("none", "ledger"),
        ("simplified", "filing_adjustment"),
        ("actual", "filing_adjustment"),
    ):
        normalized = tax_intake.normalize_and_validate_expense_policy(
            "expense_policy.home_rent", policy, home_office_method=method
        )
        assert normalized["treatment"] == expected, method

    non_home = {"match_kind": "vendor", "match_spec": "ADOBE", "business_pct_bp": 10000, "rationale": "software"}
    assert (
        tax_intake.normalize_and_validate_expense_policy(
            "expense_policy.software", non_home, home_office_method="actual"
        )["treatment"]
        == "ledger"
    )
    line_30 = {**non_home, "schedule_c_line": "30"}
    assert (
        tax_intake.normalize_and_validate_expense_policy(
            "expense_policy.software", line_30, home_office_method="actual"
        )["treatment"]
        == "filing_adjustment"
    )


def test_personal_only_is_business_pct_bp_zero_and_bounds_are_enforced() -> None:
    base = {"match_kind": "category", "match_spec": "Groceries", "rationale": "personal"}
    personal = tax_intake.normalize_and_validate_expense_policy(
        "expense_policy.groceries", {**base, "business_pct_bp": 0}
    )
    assert personal["business_pct_bp"] == 0
    assert tax_intake.normalize_and_validate_expense_policy(
        "expense_policy.groceries", {**base, "business_pct_bp": 10000}
    )["business_pct_bp"] == 10000
    for bad in (-1, 10001, 50.5, "5000", True, None):
        with pytest.raises(ValidationError):
            tax_intake.normalize_and_validate_expense_policy(
                "expense_policy.groceries", {**base, "business_pct_bp": bad}
            )


@pytest.mark.parametrize(
    ("fact_key", "value"),
    [
        ("identity.state", {"match_kind": "vendor", "match_spec": "X", "business_pct_bp": 1, "rationale": "r"}),
        ("expense_policy.", {"match_kind": "vendor", "match_spec": "X", "business_pct_bp": 1, "rationale": "r"}),
        ("expense_policy.x", "not a dict"),
        ("expense_policy.x", {"match_kind": "bogus", "match_spec": "X", "business_pct_bp": 1, "rationale": "r"}),
        ("expense_policy.x", {"match_kind": "vendor", "match_spec": "", "business_pct_bp": 1, "rationale": "r"}),
        ("expense_policy.x", {"match_kind": "vendor", "match_spec": [], "business_pct_bp": 1, "rationale": "r"}),
        ("expense_policy.x", {"match_kind": "vendor", "match_spec": "X", "business_pct_bp": 1}),
        ("expense_policy.x", {"match_kind": "vendor", "match_spec": "X", "business_pct_bp": 1, "rationale": " "}),
        (
            "expense_policy.x",
            {"match_kind": "vendor", "match_spec": "X", "business_pct_bp": 1, "rationale": "r", "treatment": "x"},
        ),
        (
            "expense_policy.x",
            {"match_kind": "vendor", "match_spec": "X", "business_pct_bp": 1, "rationale": "r", "business_pct": 50},
        ),
    ],
)
def test_invalid_expense_policy_shapes_raise(fact_key: str, value: Any) -> None:
    with pytest.raises(ValidationError) as excinfo:
        tax_intake.normalize_and_validate_expense_policy(fact_key, value)
    assert excinfo.value.next_steps


def test_invalid_policies_from_contract_fixture_are_rejected(db_path: Path, contract: dict[str, Any]) -> None:
    assert contract["invalid_policies"]
    for case in contract["invalid_policies"]:
        with pytest.raises(ValidationError):
            tax_intake.normalize_and_validate_expense_policy(
                case["fact_key"], case["input"], home_office_method=case["home_office_method"]
            )
        facts = [
            _fact("home_office.method", case["home_office_method"]),
            _fact(case["fact_key"], case["input"]),
        ]
        with connect(db_path) as conn:
            data = tax_intake.answer_questions(conn, 2025, facts, commit=True, reason="test")
            assert _profile_rows(conn) == 0
        assert [entry["fact_key"] for entry in data["rejected"]] == [case["fact_key"]]
        assert data["rejected"][0]["next_command"].startswith("finance_cli tax profile set expense_policy.")


def test_home_rent_ledger_treatment_rejected_only_when_method_set_and_pct_positive() -> None:
    rent = {"match_kind": "category", "match_spec": "Rent", "treatment": "ledger", "rationale": "home"}
    with pytest.raises(ValidationError, match="filing_adjustment"):
        tax_intake.normalize_and_validate_expense_policy(
            "expense_policy.home_utilities", {**rent, "business_pct_bp": 1000}, home_office_method="actual"
        )
    for method, bp in (("none", 1000), (None, 1000), ("actual", 0)):
        assert (
            tax_intake.normalize_and_validate_expense_policy(
                "expense_policy.home_rent", {**rent, "business_pct_bp": bp}, home_office_method=method
            )["treatment"]
            == "ledger"
        )


def test_valid_policies_and_facts_pass_through_intake_answer_and_persist_normalized(
    db_path: Path, contract: dict[str, Any]
) -> None:
    with connect(db_path) as conn:
        for case in contract["valid_policies"]:
            facts = [_fact("home_office.method", case["home_office_method"]), _fact(case["fact_key"], case["input"])]
            data = tax_intake.answer_questions(conn, 2025, facts)
            assert data["rejected"] == [], case["fact_key"]
            policy = next(entry for entry in data["would_write"] if entry["fact_key"] == case["fact_key"])
            assert policy["value"]["treatment"] == case["expected_treatment"]

        facts = [_fact(key, value) for key, value in contract["valid_facts"].items()]
        data = tax_intake.answer_questions(conn, 2025, facts, commit=True, reason="contract")
        assert data["rejected"] == []
        assert tax_profile.get_fact(conn, 2025, "commingling.business_on_personal")["value"] is True
        matchers = tax_profile.get_fact(conn, 2025, "business.income_matchers")["value"]
        assert matchers == contract["valid_facts"]["business.income_matchers"]


def test_policy_treatment_uses_stored_home_office_method_when_not_in_batch(db_path: Path, contract: dict[str, Any]) -> None:
    home_rent = next(case for case in contract["valid_policies"] if case["fact_key"] == "expense_policy.home_rent")
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "home_office.method", "actual")
        data = tax_intake.answer_questions(conn, 2025, [_fact(home_rent["fact_key"], home_rent["input"])])
        assert data["would_write"][0]["value"]["treatment"] == "filing_adjustment"
        bad = {**home_rent["input"], "treatment": "ledger"}
        data = tax_intake.answer_questions(conn, 2025, [_fact(home_rent["fact_key"], bad)])
        assert len(data["rejected"]) == 1


def test_forbidden_legacy_ledger_keys_are_rejected_by_intake_answer(db_path: Path, contract: dict[str, Any]) -> None:
    facts = [_fact(key, True) for key in contract["forbidden_legacy_ledger_keys"]]
    with connect(db_path) as conn:
        data = tax_intake.answer_questions(conn, 2025, facts)
    assert [entry["fact_key"] for entry in data["rejected"]] == contract["forbidden_legacy_ledger_keys"]
    assert data["would_write"] == []


def test_income_matchers_validation() -> None:
    good = [{"match_kind": "account", "match_spec": ["acct_1"], "rationale": "business account credits"}]
    assert tax_intake.validate_income_matchers(good) == good
    assert tax_intake.validate_income_matchers([]) == []
    for bad in (
        "STRIPE",
        {"match_kind": "vendor"},
        [{"match_kind": "vendor", "match_spec": "X"}],
        [{"match_kind": "nope", "match_spec": "X", "rationale": "r"}],
        [{"match_kind": "vendor", "match_spec": "", "rationale": "r"}],
        [{"label": "x", "description_contains": ["y"]}],
        [{"match_kind": "vendor", "match_spec": "X", "rationale": "r", "extra": 1}],
        ["not an object"],
    ):
        with pytest.raises(ValidationError):
            tax_intake.validate_income_matchers(bad)


# ---------------------------------------------------------------------------
# CLI handlers
# ---------------------------------------------------------------------------


def test_handle_intake_next_shapes_the_result(db_path: Path) -> None:
    with connect(db_path) as conn:
        result = tax_intake.handle_intake_next(Namespace(year=2025, section=None, limit=None), conn)
    assert result["data"]["done"] is False
    assert len(result["data"]["pending"]) <= 8
    assert result["summary"]["remaining"] == 24
    assert "TY2025" in result["cli_report"]


def test_bare_mutating_handlers_preview_with_zero_rows_and_canonical_envelope(db_path: Path) -> None:
    bare = {"year": None, "commit": False, "reason": None}
    cases = [
        (tax_intake.handle_intake_answer, Namespace(**bare)),
        (tax_intake.handle_intake_rollover, Namespace(**bare, from_year=None, to_year=None)),
        (tax_intake.handle_profile_set, Namespace(**bare, key=None, value=None)),
    ]
    with connect(db_path) as conn:
        for handler, args in cases:
            result = handler(args, conn)
            data = result["data"]
            assert ENVELOPE_KEYS <= set(data), handler.__name__
            assert data["dry_run"] is True, handler.__name__
            assert data["would_change"] == 0, handler.__name__
            assert "status" not in result, handler.__name__
            assert result["summary"]["dry_run"] is True
            assert _profile_rows(conn) == 0, handler.__name__


def test_handle_intake_answer_commit_requires_reason_then_writes(db_path: Path) -> None:
    facts = json.dumps([_fact("identity.state", "NY")])
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_intake.handle_intake_answer(Namespace(year=2025, facts=facts, commit=True, reason=" "), conn)
        assert excinfo.value.error_code == "missing_reason"
        assert _profile_rows(conn) == 0

        result = tax_intake.handle_intake_answer(Namespace(year=2025, facts=facts, commit=True, reason="interview"), conn)
        assert result["data"]["dry_run"] is False
        assert result["data"]["batch_id"]
        assert result["summary"]["written"] == 1
        assert "status" not in result
        assert _profile_rows(conn) == 1


def test_handle_intake_answer_rejects_malformed_json(db_path: Path) -> None:
    with connect(db_path) as conn, pytest.raises(ValidationError) as excinfo:
        tax_intake.handle_intake_answer(Namespace(year=2025, facts="[{oops", commit=False, reason=None), conn)
    assert excinfo.value.error_code == "invalid_json"


def test_handle_intake_answer_names_an_unfilled_placeholder_instead_of_a_json_column(db_path: Path) -> None:
    printed = '[{"fact_key":"payments.estimated_payments_made","value":<true|false>,"status":"attested"}]'
    with connect(db_path) as conn, pytest.raises(ValidationError) as excinfo:
        tax_intake.handle_intake_answer(Namespace(year=2025, facts=printed, commit=True, reason="no payments"), conn)
    error = excinfo.value
    assert error.error_code == "placeholder_text"
    assert error.user_message == (
        "--facts payments.estimated_payments_made value '<true|false>' is the placeholder from a printed command; "
        "replace it with the user's own answer (true or false)."
    )
    assert error.context == {"flag": "--facts", "fact_key": "payments.estimated_payments_made", "field": "value"}
    assert "column" not in str(error)


@pytest.mark.parametrize("commit", [False, True])
def test_handle_intake_answer_rejects_existing_facts_file_path(
    db_path: Path, tmp_path: Path, commit: bool
) -> None:
    facts_path = tmp_path / "server-facts.json"
    facts_path.write_text(json.dumps([_fact("identity.state", "NY")]), encoding="utf-8")
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_intake.handle_intake_answer(
                Namespace(year=2025, facts=str(facts_path), commit=commit, reason="interview"), conn
            )
        assert excinfo.value.error_code == "invalid_json"
        assert _profile_rows(conn) == 0


def test_profile_set_previews_by_default_and_commits_with_reason(db_path: Path) -> None:
    with connect(db_path) as conn:
        preview = tax_intake.handle_profile_set(
            Namespace(year=2025, key="home_office.method", value="simplified", commit=False, reason=None), conn
        )
        assert preview["data"]["dry_run"] is True
        assert preview["data"]["would_change"] == 1
        assert preview["data"]["would_write"][0]["value"] == "simplified"
        assert _profile_rows(conn) == 0

        with pytest.raises(ValidationError) as excinfo:
            tax_intake.handle_profile_set(
                Namespace(year=2025, key="home_office.method", value="simplified", commit=True, reason=None), conn
            )
        assert excinfo.value.error_code == "missing_reason"
        assert _profile_rows(conn) == 0

        committed = tax_intake.handle_profile_set(
            Namespace(year=2025, key="home_office.method", value="simplified", commit=True, reason="elected"), conn
        )
        assert committed["data"]["dry_run"] is False
        assert committed["data"]["written"][0]["status"] == "asserted"
        assert tax_profile.get_fact(conn, 2025, "home_office.method")["value"] == "simplified"


@pytest.mark.parametrize("commit", [False, True])
def test_profile_set_rejects_existing_evidence_file_path(db_path: Path, tmp_path: Path, commit: bool) -> None:
    evidence_path = tmp_path / "server-secrets.json"
    evidence_path.write_text(json.dumps({"client_secret": "not evidence"}), encoding="utf-8")
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_intake.handle_profile_set(
                Namespace(
                    year=2025,
                    key="identity.filing_status",
                    value="single",
                    evidence=str(evidence_path),
                    commit=commit,
                    reason="interview",
                ),
                conn,
            )
        assert excinfo.value.error_code == "invalid_json"
        assert _profile_rows(conn) == 0


def test_profile_set_parses_json_values_but_keeps_text_questions_literal(db_path: Path) -> None:
    with connect(db_path) as conn:
        for key, raw, expected in (
            ("identity.dependents", "2", 2),
            ("assets.foreign_accounts", "true", True),
            ("business.naics", "541511", "541511"),
            ("identity.state", "NY", "NY"),
            ("legacy.free_form", "plain words", "plain words"),
        ):
            tax_intake.handle_profile_set(
                Namespace(year=2025, key=key, value=raw, commit=True, reason="test"), conn
            )
            assert tax_profile.get_fact(conn, 2025, key)["value"] == expected, key


def test_profile_set_applies_catalog_validation(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValidationError):
            tax_intake.handle_profile_set(
                Namespace(year=2025, key="home_office.method", value="maybe", commit=False, reason=None), conn
            )
        with pytest.raises(ValidationError):
            tax_intake.handle_profile_set(
                Namespace(year=2025, key="home_office.exclusive_use", value="true", commit=False, reason=None), conn
            )
        with pytest.raises(ValidationError, match="requires a value"):
            tax_intake.handle_profile_set(
                Namespace(year=2025, key="identity.state", value=None, commit=False, reason=None), conn
            )
        unknown = tax_intake.handle_profile_set(
            Namespace(year=2025, key="identity.state", value=None, status="unknown", commit=True, reason="n/a"), conn
        )
        assert unknown["data"]["written"][0]["status"] == "unknown"
        assert _profile_rows(conn) == 1


def test_profile_set_premiums_without_tie_or_attestation_raises_with_next_command(db_path: Path) -> None:
    args = Namespace(
        year=2025,
        key="health.premiums_paid",
        value=json.dumps({"annual_cents": 960000}),
        commit=False,
        reason=None,
    )
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            tax_intake.handle_profile_set(args, conn)
        assert excinfo.value.next_steps
        assert excinfo.value.next_command  # type: ignore[attr-defined]
        assert _profile_rows(conn) == 0

        args.value = json.dumps({"annual_cents": 960000, "tie": {"attested": True}})
        args.commit = True
        args.reason = "attested by user"
        result = tax_intake.handle_profile_set(args, conn)
        assert result["data"]["written"][0]["value"]["annual_cents"] == 960000


def test_profile_set_normalizes_expense_policy_using_stored_method(db_path: Path) -> None:
    policy = {"match_kind": "category", "match_spec": "Rent", "business_pct_bp": 1500, "rationale": "home rent"}
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "home_office.method", "simplified")
        tax_intake.handle_profile_set(
            Namespace(
                year=2025, key="expense_policy.home_rent", value=json.dumps(policy), commit=True, reason="policy"
            ),
            conn,
        )
        stored = tax_profile.get_fact(conn, 2025, "expense_policy.home_rent")["value"]
        assert stored["treatment"] == "filing_adjustment"
        assert stored["category"] is None


def test_profile_get_and_list(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "home_office.method", "actual")
        tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 100)
        tax_profile.set_fact(conn, 2025, "identity.state", "NY")

        found = tax_intake.handle_profile_get(Namespace(year=2025, key="home_office.method"), conn)
        assert found["data"]["found"] is True
        assert found["data"]["fact"]["value"] == "actual"
        by_flag = tax_intake.handle_profile_get(Namespace(year=2025, key=None, fact_key="identity.state"), conn)
        assert by_flag["data"]["fact"]["value"] == "NY"
        missing = tax_intake.handle_profile_get(Namespace(year=2026, key="home_office.method"), conn)
        assert missing["data"]["found"] is False and missing["data"]["fact"] is None
        with pytest.raises(ValidationError):
            tax_intake.handle_profile_get(Namespace(year=2025, key=None), conn)

        listed = tax_intake.handle_profile_list(Namespace(year=2025, prefix="home_office."), conn)
        assert listed["data"]["count"] == 2
        assert [fact["fact_key"] for fact in listed["data"]["facts"]] == [
            "home_office.method",
            "home_office.office_sqft",
        ]
        assert tax_intake.handle_profile_list(Namespace(year=2025, prefix=None), conn)["data"]["count"] == 3


def test_answer_commit_batch_is_real_and_undoable(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.state", "CA")
        data = tax_intake.answer_questions(
            conn,
            2025,
            [_fact("identity.state", "NY"), _fact("home_office.method", "simplified")],
            commit=True,
            reason="interview",
        )
        batch_id = data["batch_id"]
        assert batch_id
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (batch_id,)).fetchone()
        assert batch is not None
        row_count = conn.execute(
            "SELECT COUNT(*) FROM ledger_batch_rows WHERE batch_id = ?", (batch_id,)
        ).fetchone()[0]
        assert int(batch["rows_changed"]) == int(row_count) > 0
        assert tax_profile.get_fact(conn, 2025, "identity.state")["value"] == "NY"

        ledger_guard.undo_batch(conn, batch_id, commit=True, reason="r")
        assert tax_profile.get_fact(conn, 2025, "identity.state")["value"] == "CA"
        assert tax_profile.get_fact(conn, 2025, "home_office.method") is None


def test_rollover_does_not_copy_volatile_money_facts(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.state", "NY")
        tax_profile.set_fact(conn, 2025, "income.w2_wages_cents", 12_345_00)
        tax_profile.set_fact(conn, 2025, "health.insurance_monthly_cents", 50_000)
        data = tax_intake.rollover_intake(conn, 2025, 2026, commit=True, reason="new year")
        assert "income.w2_wages_cents" in data["skipped_volatile"]
        assert "health.insurance_monthly_cents" in data["skipped_volatile"]
        assert tax_profile.get_fact(conn, 2026, "income.w2_wages_cents") is None
        assert tax_profile.get_fact(conn, 2026, "health.insurance_monthly_cents") is None
        assert tax_profile.get_fact(conn, 2026, "identity.state")["value"] == "NY"


def test_profile_set_fact_key_and_value_opt_win_over_positional(db_path: Path) -> None:
    with connect(db_path) as conn:
        result = tax_intake.handle_profile_set(
            Namespace(
                year=2025,
                key="identity.filing_status",
                value="single",
                fact_key="identity.state",
                value_opt="NY",
                commit=True,
                reason="test",
            ),
            conn,
        )
        assert result["data"]["written"][0]["fact_key"] == "identity.state"
        assert tax_profile.get_fact(conn, 2025, "identity.state")["value"] == "NY"
        assert tax_profile.get_fact(conn, 2025, "identity.filing_status") is None


def test_profile_set_non_integer_cents_value_is_refused(db_path: Path) -> None:
    with connect(db_path) as conn, pytest.raises(ValidationError) as excinfo:
        tax_intake.handle_profile_set(
            Namespace(year=2025, key="income.w2_wages_cents", value="12.5", commit=True, reason="test"),
            conn,
        )
    assert excinfo.value.error_code == "invalid_money_value"


def test_profile_set_prep_key_is_refused(db_path: Path) -> None:
    with connect(db_path) as conn, pytest.raises(ValidationError) as excinfo:
        tax_intake.handle_profile_set(
            Namespace(year=2025, key="prep.mode", value="self_prep", commit=True, reason="test"),
            conn,
        )
    assert excinfo.value.error_code == "prep_key_managed_by_prep_enable"


def test_intake_answer_accepts_facts_file_path(db_path: Path, tmp_path: Path) -> None:
    facts_path = tmp_path / "facts.json"
    facts_path.write_text(json.dumps([_fact("identity.state", "NY")]), encoding="utf-8")
    from finance_cli.__main__ import build_parser

    args = build_parser().parse_args(
        [
            "tax", "intake", "answer", "--year", "2025", "--facts", str(facts_path),
            "--commit", "--reason", "interview",
        ]
    )
    with connect(db_path) as conn:
        result = args.func(args, conn)
        assert result["data"]["dry_run"] is False
        assert tax_profile.get_fact(conn, 2025, "identity.state")["value"] == "NY"


def test_actual_method_home_office_expenses_are_asked_shaped_and_checked_at_preview(db_path: Path, capsys) -> None:
    from finance_cli.__main__ import main

    def answer(value: Any, *commit: str) -> tuple[int, str]:
        facts = json.dumps([{"fact_key": "home_office.expenses", "value": value}])
        code = main(["tax", "intake", "answer", "--year", "2025", "--facts", facts, *commit, "--format", "cli"])
        output = capsys.readouterr()
        return code, output.out + output.err

    method = json.dumps([{"fact_key": "home_office.method", "value": "actual"}])
    assert main(["tax", "intake", "answer", "--year", "2025", "--facts", method, "--commit", "--reason", "actual",
                 "--format", "cli"]) == 0
    capsys.readouterr()
    assert main(["tax", "intake", "next", "--year", "2025", "--section", "home_office", "--format", "cli"]) == 0
    assert f"value: {tax_profile.HOME_OFFICE_EXPENSES_SHAPE}" in capsys.readouterr().out

    code, report = answer({"rent_cents": 3_180_000})
    assert code == 1
    assert ("home_office.expenses.rent_cents must be a standard expense with nonnegative integer direct_cents and "
            f"indirect_cents. The value is {tax_profile.HOME_OFFICE_EXPENSES_SHAPE}.") in report
    assert main(["tax", "profile", "set", "--year", "2025", "--fact-key", "home_office.expenses",
                 "--value", '{"rent_cents": 3180000}', "--format", "cli"]) == 1
    capsys.readouterr()

    next_line = next(line for line in report.splitlines() if line.startswith("Next: ")).removeprefix("Next: ")
    expenses = {"rent": {"direct_cents": 0, "indirect_cents": 3_180_000}}
    filled = next_line.replace("<EXPENSES_JSON>", json.dumps(expenses)).replace("<reason>", "'2025 rent'")
    assert main([*shlex.split(filled)[1:], "--format", "cli"]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        assert tax_profile.get_fact(conn, 2025, "home_office.expenses")["value"] == expenses


def test_profile_set_help_shows_the_shape_of_object_facts(capsys) -> None:
    from finance_cli.__main__ import main

    with pytest.raises(SystemExit):
        main(["tax", "profile", "set", "--help"])
    assert f"  home_office.expenses: {tax_profile.HOME_OFFICE_EXPENSES_SHAPE}" in capsys.readouterr().out


def test_health_premium_question_shows_its_value_shape(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "health.coverage_type", "marketplace", source="user")
        _seed_txn(conn)
        report = tax_intake.handle_intake_next(Namespace(year=2025, section="health", limit=None), conn)["cli_report"]
    assert "- health.premiums_paid (object):" in report
    assert ('    value: {"annual_cents": <PREMIUMS_PAID_CENTS>, "tie": {"txn_ids": ["<PREMIUM_TXN_ID>", ...]}}; with no '
            'premium payment in the ledger, "tie": {"attested": true} is the user\'s statement') in report


@pytest.mark.parametrize("argv", [
    ["--fact-key", "business.naics", "--value", "541511"],
    ["business.naics", "541511"],
    ["--fact-key", "home_office.expenses", "--value", '{"rent": {"direct_cents": 0, "indirect_cents": 3180000}}'],
])
def test_profile_set_preview_next_repeats_the_command_as_run_with_its_value(db_path: Path, capsys, argv) -> None:
    from finance_cli.__main__ import main

    assert main(["tax", "profile", "set", "--year", "2025", *argv, "--format", "cli"]) == 0
    report = capsys.readouterr().out
    next_command = report.split("Next: ", 1)[1].strip()
    assert next_command == shlex.join(["finance_cli", "tax", "profile", "set", "--year", "2025", *argv]) + (
        " --commit --reason <reason>")
    assert main([*shlex.split(next_command.replace("<reason>", "'from the user'"))[1:], "--format", "cli"]) == 0
    capsys.readouterr()
    key = argv[1] if argv[0] == "--fact-key" else argv[0]
    expected = json.loads(argv[-1]) if argv[-1].startswith("{") else "541511"
    with connect(db_path) as conn:
        assert tax_profile.get_fact(conn, 2025, key)["value"] == expected
