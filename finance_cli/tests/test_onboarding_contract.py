from __future__ import annotations

from pathlib import Path

from finance_cli.db import connect, initialize_database
from finance_cli.onboarding_contract import (
    PhaseEvaluation,
    current_phase,
    connect_phase_complete,
    is_fully_onboarded,
    is_gate_open,
    onboarding_signals,
    sanitize_profile,
)


def _init_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def _add_account(conn) -> None:
    conn.execute(
        """
        INSERT INTO accounts (id, institution_name, account_name, account_type, is_active)
        VALUES ('acct_1', 'Test Bank', 'Checking', 'checking', 1)
        """
    )


def _add_history(conn) -> None:
    _add_account(conn)
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, date, description, amount_cents, source, is_active)
        VALUES ('txn_1', 'acct_1', '2026-04-01', 'Coffee', -500, 'manual', 1)
        """
    )
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, date, description, amount_cents, source, is_active)
        VALUES ('txn_2', 'acct_1', '2026-05-01', 'Coffee', -600, 'manual', 1)
        """
    )


def test_connect_check_empty(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        assert connect_phase_complete(conn, {}) is False
        evaluation = PhaseEvaluation.build(conn, {})

    assert evaluation.current_phase.id.value == "connect"
    assert evaluation.entries[0].status.value == "in_progress"
    assert evaluation.entries[0].missing == ("account",)


def test_connect_check_with_data(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        assert connect_phase_complete(conn, {}) is True
        assert is_fully_onboarded(conn, {}) is False
        assert is_gate_open(conn, {}) is False
        evaluation = PhaseEvaluation.build(conn, {})

    assert evaluation.current_phase.id.value == "profile"
    assert [entry.status.value for entry in evaluation.entries] == [
        "complete",
        "in_progress",
        "pending",
        "pending",
    ]


def test_profile_check_requires_user_type(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        evaluation = PhaseEvaluation.build(conn, {"income_stability": "steady"})

    assert evaluation.current_phase.id.value == "profile"
    assert evaluation.entries[1].missing == ("user_type",)


def test_profile_check_requires_income_stability(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        evaluation = PhaseEvaluation.build(conn, {"user_type": "salaried"})

    assert evaluation.current_phase.id.value == "profile"
    assert evaluation.entries[1].missing == ("income_stability",)


def test_focus_check_priority(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        evaluation = PhaseEvaluation.build(
            conn,
            {
                "user_type": "self_employed",
                "income_stability": "variable",
                "priority": "taxes",
            },
        )

    assert evaluation.is_complete is False
    assert evaluation.current_phase.id.value == "setup"
    assert [entry.status.value for entry in evaluation.entries] == [
        "complete",
        "complete",
        "complete",
        "in_progress",
    ]
    assert evaluation.entries[3].missing == ("setup_acknowledged",)


def test_current_phase_progression(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        assert current_phase(conn, {}).id.value == "profile"
        assert current_phase(
            conn,
            {"user_type": "salaried", "income_stability": "steady"},
        ).id.value == "focus"
        assert current_phase(
            conn,
            {
                "user_type": "salaried",
                "income_stability": "steady",
                "priority": "save_more",
            },
        ).id.value == "setup"
        assert is_fully_onboarded(
            conn,
            {
                "user_type": "salaried",
                "income_stability": "steady",
                "priority": "save_more",
                "setup_acknowledged": True,
            },
        ) is True


def test_setup_check_acknowledged(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        evaluation = PhaseEvaluation.build(
            conn,
            {
                "user_type": "self_employed",
                "income_stability": "variable",
                "priority": "taxes",
                "setup_acknowledged": True,
            },
        )

    assert evaluation.is_complete is True
    assert [entry.status.value for entry in evaluation.entries] == [
        "complete",
        "complete",
        "complete",
        "complete",
    ]


def test_is_gate_open_skipped_with_phase1(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        assert is_gate_open(conn, {"onboarding_skipped": True}) is True
        assert is_fully_onboarded(conn, {"onboarding_skipped": True}) is False


def test_is_gate_open_skipped_without_phase1(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        assert is_gate_open(conn, {"onboarding_skipped": True}) is False
        assert is_fully_onboarded(conn, {"onboarding_skipped": True}) is False

def test_connect_needs_transactions_not_just_an_account(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_account(conn)
        assert connect_phase_complete(conn, {}) is False
        evaluation = PhaseEvaluation.build(conn, {})

    assert evaluation.entries[0].missing == ("transactions",)


def test_one_imported_statement_month_completes_onboarding(tmp_path: Path) -> None:
    """A new user who imports one statement month and answers profile, focus and setup is onboarded."""
    db_path = _init_db(tmp_path)
    answered = {
        "user_type": "self_employed",
        "income_stability": "variable",
        "priority": "taxes",
        "setup_acknowledged": True,
    }

    with connect(db_path) as conn:
        _add_account(conn)
        for txn_id, day in (("txn_1", "2025-01-03"), ("txn_2", "2025-01-28")):
            conn.execute(
                """
                INSERT INTO transactions (id, account_id, date, description, amount_cents, source, is_active)
                VALUES (?, 'acct_1', ?, 'Coffee', -500, 'pdf_import', 1)
                """,
                (txn_id, day),
            )
        assert connect_phase_complete(conn, {}) is True
        evaluation = PhaseEvaluation.build(conn, answered)
        assert is_fully_onboarded(conn, answered) is True
        assert is_gate_open(conn, answered) is True

    assert [entry.status.value for entry in evaluation.entries] == ["complete"] * 4
    assert evaluation.is_complete is True


def test_is_fully_onboarded_back_compat_with_data(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        assert is_fully_onboarded(conn, {"complete": True}) is True


def test_is_fully_onboarded_back_compat_wiped(tmp_path: Path) -> None:
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        assert is_fully_onboarded(conn, {"complete": True}) is False
        assert is_gate_open(conn, {"complete": True}) is False


def test_months_of_history_counts_months_with_data_not_the_span(tmp_path: Path) -> None:
    """January, February 2025 and November 2026: three months of history, not the 22 between them."""
    db_path = _init_db(tmp_path)
    with connect(db_path) as conn:
        _add_account(conn)
        for index, day in enumerate(("2025-01-10", "2025-02-10", "2026-11-10")):
            conn.execute(
                "INSERT INTO transactions (id, account_id, date, description, amount_cents, source, is_active) "
                "VALUES (?, 'acct_1', ?, 'Coffee', -500, 'manual', 1)",
                (f"txn_{index}", day),
            )
        signals = onboarding_signals(conn)

    assert signals["months_of_history"] == 3
    assert (signals["first_transaction_date"], signals["latest_transaction_date"]) == ("2025-01-10", "2026-11-10")


def test_sanitize_profile_allowlist() -> None:
    assert sanitize_profile(
        {
            "name": "Jordan",
            "user_type": "self_employed",
            "income_stability": "variable",
            "priority": "taxes",
            "pending_link_token": "secret",
            "onboarding_skipped": True,
            "complete": True,
        }
    ) == {
        "name": "Jordan",
        "user_type": "self_employed",
        "income_stability": "variable",
        "priority": "taxes",
    }


def _program(monkeypatch, *, local: bool, runtime_container: bool = False) -> None:
    if local:
        monkeypatch.setenv("CASHNERD_LOCAL_MODE", "1")
    else:
        monkeypatch.delenv("CASHNERD_LOCAL_MODE", raising=False)
    if runtime_container:
        monkeypatch.setenv("CASHNERD_RUNTIME_INTERNAL", "1")
    else:
        monkeypatch.delenv("CASHNERD_RUNTIME_INTERNAL", raising=False)


def test_local_program_established_ledger_is_fully_onboarded(tmp_path: Path, monkeypatch) -> None:
    _program(monkeypatch, local=True)
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        evaluation = PhaseEvaluation.build(conn, {})
        assert is_fully_onboarded(conn, {}) is True
        assert is_gate_open(conn, {}) is True
        assert current_phase(conn, {}).id.value == "setup"

    assert evaluation.is_complete is True
    # The per-phase checks still report what the interview would have captured.
    assert evaluation.entries[1].status.value == "in_progress"


def test_local_program_needs_an_account_and_transactions(tmp_path: Path, monkeypatch) -> None:
    _program(monkeypatch, local=True)
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_account(conn)
        assert is_fully_onboarded(conn, {}) is False
        assert is_gate_open(conn, {}) is False


def test_hosted_established_ledger_still_needs_the_interview(tmp_path: Path, monkeypatch) -> None:
    _program(monkeypatch, local=False)
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        assert is_fully_onboarded(conn, {}) is False
        assert is_gate_open(conn, {}) is False
        assert is_gate_open(conn, {"onboarding_skipped": True}) is True
        assert is_fully_onboarded(conn, {"onboarding_skipped": True}) is False
        assert current_phase(conn, {}).id.value == "profile"


def test_hosted_private_runtime_container_keeps_hosted_onboarding(tmp_path: Path, monkeypatch) -> None:
    _program(monkeypatch, local=True, runtime_container=True)
    db_path = _init_db(tmp_path)

    with connect(db_path) as conn:
        _add_history(conn)
        assert is_fully_onboarded(conn, {}) is False
        assert is_gate_open(conn, {}) is False
