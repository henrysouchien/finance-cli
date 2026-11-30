from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.debt_calculator import (
    DebtCard,
    _estimate_min_payment,
    compare_strategies,
    compute_dashboard,
    extra_payment_impact,
    load_debt_cards,
    monthly_interest_cents,
    project_interest,
    simulate_paydown,
)


def _card(
    card_id: str,
    label: str,
    balance_cents: int,
    apr: float | None,
    min_payment_cents: int,
    limit_cents: int | None = None,
) -> DebtCard:
    return DebtCard(
        card_id=card_id,
        label=label,
        balance_cents=balance_cents,
        apr=apr,
        min_payment_cents=min_payment_cents,
        limit_cents=limit_cents,
    )


@pytest.fixture()
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    return path


def _seed_credit_card_account(
    conn,
    *,
    account_id: str,
    institution: str = "Test Bank",
    name: str = "Card",
    balance_cents: int = -100_000,
) -> str:
    conn.execute(
        """
        INSERT INTO accounts
            (id, institution_name, account_name, account_type, balance_current_cents, is_active)
        VALUES (?, ?, ?, 'credit_card', ?, 1)
        """,
        (account_id, institution, name, balance_cents),
    )
    conn.commit()
    return account_id


def _seed_credit_liability(
    conn,
    *,
    account_id: str,
    apr_purchase: float | None,
    minimum_payment_cents: int | None = None,
    next_monthly_payment_cents: int | None = None,
) -> str:
    liability_id = f"liability-{account_id}"
    conn.execute(
        """
        INSERT INTO liabilities
            (id, account_id, liability_type, is_active, apr_purchase, minimum_payment_cents, next_monthly_payment_cents)
        VALUES (?, ?, 'credit', 1, ?, ?, ?)
        """,
        (liability_id, account_id, apr_purchase, minimum_payment_cents, next_monthly_payment_cents),
    )
    conn.commit()
    return liability_id


def _seed_debt_balance_portion(
    conn,
    *,
    account_id: str,
    portion_id: str,
    label: str = "Plan It",
    principal_cents: int,
    apr_pct: float | None,
    monthly_payment_cents: int | None = None,
    portion_type: str = "installment",
) -> str:
    conn.execute(
        """
        INSERT INTO debt_balance_portions (
            id, account_id, label, portion_type, principal_cents, apr_pct,
            monthly_payment_cents, source, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'manual', 1)
        """,
        (
            portion_id,
            account_id,
            label,
            portion_type,
            principal_cents,
            apr_pct,
            monthly_payment_cents,
        ),
    )
    conn.commit()
    return portion_id


def test_monthly_interest_cents_basic_rounding() -> None:
    assert monthly_interest_cents(100_000, 24.0) == 2000


def test_monthly_interest_cents_zero_apr_and_zero_balance() -> None:
    assert monthly_interest_cents(100_000, 0.0) == 0
    assert monthly_interest_cents(0, 22.0) == 0


def test_estimate_min_payment_returns_zero_for_non_positive_balance() -> None:
    assert _estimate_min_payment(0, 21.6) == 0
    assert _estimate_min_payment(-1, 21.6) == 0


def test_estimate_min_payment_includes_one_percent_and_interest() -> None:
    assert _estimate_min_payment(9_253_800, 21.6) == 259_106


def test_estimate_min_payment_uses_floor_without_apr() -> None:
    assert _estimate_min_payment(100_000, None) == 2_500
    assert _estimate_min_payment(500_000, None) == 5_000


def test_estimate_min_payment_can_exceed_floor_when_interest_present() -> None:
    assert _estimate_min_payment(100_000, 24.0) == 3_000


def test_estimate_min_payment_caps_floor_to_balance() -> None:
    assert _estimate_min_payment(500, None) == 500


def test_load_debt_cards_normalizes_missing_or_zero_minimum_payments(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_credit_card_account(conn, account_id="reported", institution="Reported", name="Card", balance_cents=-100_000)
        _seed_credit_liability(
            conn,
            account_id="reported",
            apr_purchase=19.99,
            minimum_payment_cents=5_000,
            next_monthly_payment_cents=8_000,
        )

        _seed_credit_card_account(conn, account_id="next-monthly", institution="Next", name="Card", balance_cents=-80_000)
        _seed_credit_liability(
            conn,
            account_id="next-monthly",
            apr_purchase=15.0,
            minimum_payment_cents=None,
            next_monthly_payment_cents=3_000,
        )

        _seed_credit_card_account(conn, account_id="missing", institution="Missing", name="Card", balance_cents=-200_000)
        _seed_credit_liability(
            conn,
            account_id="missing",
            apr_purchase=24.0,
            minimum_payment_cents=None,
            next_monthly_payment_cents=None,
        )

        _seed_credit_card_account(conn, account_id="zero", institution="Zero", name="Card", balance_cents=-50_000)
        _seed_credit_liability(
            conn,
            account_id="zero",
            apr_purchase=24.99,
            minimum_payment_cents=0,
            next_monthly_payment_cents=None,
        )

        _seed_credit_card_account(conn, account_id="no-liability", institution="No Liability", name="Card", balance_cents=-40_000)

        cards = {card.card_id: card for card in load_debt_cards(conn)}

    assert cards["reported"].min_payment_cents == 5_000
    assert cards["next-monthly"].min_payment_cents == 3_000
    assert cards["missing"].min_payment_cents == _estimate_min_payment(200_000, 24.0)
    assert cards["zero"].min_payment_cents == _estimate_min_payment(50_000, 24.99)
    assert cards["no-liability"].apr is None
    assert cards["no-liability"].min_payment_cents == _estimate_min_payment(40_000, None)
    # Only the guessed minimums say so; the dashboard row carries the flag to the page.
    assert {card_id: card.min_payment_estimated for card_id, card in cards.items()} == {
        "reported": False,
        "next-monthly": False,
        "missing": True,
        "zero": True,
        "no-liability": True,
    }
    rows = {row["card_id"]: row for row in compute_dashboard(list(cards.values()))["cards"]}
    assert rows["missing"]["min_payment_estimated"] is True
    assert rows["reported"]["min_payment_estimated"] is False


def test_load_debt_cards_full_balance_portion_replaces_parent_apr(db_path: Path) -> None:
    with connect(db_path) as conn:
        account_id = _seed_credit_card_account(
            conn,
            account_id="amex-gold",
            institution="American Express",
            name="Gold",
            balance_cents=-3_487_500,
        )
        _seed_credit_liability(
            conn,
            account_id=account_id,
            apr_purchase=20.49,
            minimum_payment_cents=120_000,
        )
        portion_id = _seed_debt_balance_portion(
            conn,
            account_id=account_id,
            portion_id="plan-it-1",
            label="Plan It",
            principal_cents=3_487_500,
            apr_pct=10.0,
            monthly_payment_cents=89_600,
        )

        cards = load_debt_cards(conn)
        dashboard = compute_dashboard(cards)

    assert len(cards) == 1
    card = cards[0]
    assert card.card_id == f"{account_id}:{portion_id}"
    assert card.parent_account_id == account_id
    assert card.portion_id == portion_id
    assert card.balance_cents == 3_487_500
    assert card.apr == pytest.approx(10.0)
    assert card.min_payment_cents == 89_600
    assert dashboard["total_balance_cents"] == 3_487_500
    assert dashboard["total_monthly_interest_cents"] == monthly_interest_cents(3_487_500, 10.0)
    assert dashboard["weighted_avg_apr"] == pytest.approx(10.0)


def test_load_debt_cards_partial_portion_keeps_purchase_apr_residual(db_path: Path) -> None:
    with connect(db_path) as conn:
        account_id = _seed_credit_card_account(
            conn,
            account_id="amex-gold",
            institution="American Express",
            name="Gold",
            balance_cents=-3_487_500,
        )
        _seed_credit_liability(
            conn,
            account_id=account_id,
            apr_purchase=20.49,
            minimum_payment_cents=120_000,
        )
        portion_id = _seed_debt_balance_portion(
            conn,
            account_id=account_id,
            portion_id="plan-it-1",
            label="Plan It",
            principal_cents=2_000_000,
            apr_pct=10.0,
            monthly_payment_cents=89_600,
        )

        cards = {card.card_id: card for card in load_debt_cards(conn)}
        dashboard = compute_dashboard(list(cards.values()))

    portion = cards[f"{account_id}:{portion_id}"]
    residual = cards[account_id]
    assert portion.balance_cents == 2_000_000
    assert portion.apr == pytest.approx(10.0)
    assert portion.min_payment_cents == 89_600
    assert residual.balance_cents == 1_487_500
    assert residual.apr == pytest.approx(20.49)
    assert residual.min_payment_cents == 30_400
    assert residual.portion_type == "purchase_residual"
    assert dashboard["total_balance_cents"] == 3_487_500
    assert dashboard["total_min_payment_cents"] == 120_000
    assert dashboard["total_monthly_interest_cents"] == (
        monthly_interest_cents(2_000_000, 10.0)
        + monthly_interest_cents(1_487_500, 20.49)
    )


def test_simulate_paydown_targets_high_apr_residual_before_installment(db_path: Path) -> None:
    with connect(db_path) as conn:
        account_id = _seed_credit_card_account(
            conn,
            account_id="amex-gold",
            institution="American Express",
            name="Gold",
            balance_cents=-3_487_500,
        )
        _seed_credit_liability(
            conn,
            account_id=account_id,
            apr_purchase=20.49,
            minimum_payment_cents=120_000,
        )
        portion_id = _seed_debt_balance_portion(
            conn,
            account_id=account_id,
            portion_id="plan-it-1",
            label="Plan It",
            principal_cents=2_000_000,
            apr_pct=10.0,
            monthly_payment_cents=89_600,
        )

        result = simulate_paydown(
            load_debt_cards(conn),
            extra_cents=25_000,
            strategy="avalanche",
            summary_only=False,
        )

    first_month = result["schedule"][0]
    by_card_id = {row["card_id"]: row for row in first_month["cards"]}
    assert by_card_id[account_id]["extra_payment_cents"] == 25_000
    assert by_card_id[f"{account_id}:{portion_id}"]["extra_payment_cents"] == 0


def test_load_debt_cards_caps_overallocated_portions_at_parent_balance(db_path: Path) -> None:
    with connect(db_path) as conn:
        account_id = _seed_credit_card_account(
            conn,
            account_id="card-1",
            institution="Test Bank",
            name="Rewards",
            balance_cents=-100_000,
        )
        _seed_credit_liability(
            conn,
            account_id=account_id,
            apr_purchase=24.0,
            minimum_payment_cents=5_000,
        )
        _seed_debt_balance_portion(
            conn,
            account_id=account_id,
            portion_id="portion-a",
            label="Installment A",
            principal_cents=80_000,
            apr_pct=10.0,
        )
        _seed_debt_balance_portion(
            conn,
            account_id=account_id,
            portion_id="portion-b",
            label="Installment B",
            principal_cents=50_000,
            apr_pct=12.0,
        )

        cards = {card.card_id: card for card in load_debt_cards(conn)}
        dashboard = compute_dashboard(list(cards.values()))

    assert cards[f"{account_id}:portion-a"].balance_cents == 80_000
    assert cards[f"{account_id}:portion-b"].balance_cents == 20_000
    assert account_id not in cards
    assert dashboard["total_balance_cents"] == 100_000
    assert dashboard["portion_over_allocations"] == [
        {
            "card_id": f"{account_id}:portion-b",
            "label": "Test Bank Rewards: Installment B",
            "parent_account_id": account_id,
            "portion_id": "portion-b",
            "over_allocated_cents": 30_000,
        }
    ]


def test_compute_dashboard_totals_weighted_avg_unknown_apr() -> None:
    cards = [
        _card("a", "A", 10_000, 10.0, 1_000, limit_cents=20_000),
        _card("b", "B", 20_000, None, 1_500),
        _card("c", "C", 30_000, 20.0, 2_000, limit_cents=60_000),
    ]

    result = compute_dashboard(cards)

    assert result["total_balance_cents"] == 60_000
    assert result["total_min_payment_cents"] == 4_500
    assert result["total_monthly_interest_cents"] == 583
    assert result["weighted_avg_apr"] == pytest.approx(17.5)
    assert result["apr_unknown_cards"] == ["B"]
    assert [row["label"] for row in result["cards"]] == ["C", "B", "A"]


def test_compute_dashboard_utilization_and_empty() -> None:
    result = compute_dashboard(
        [
            _card("a", "A", 5_000, 10.0, 300, limit_cents=10_000),
            _card("b", "B", 5_000, 10.0, 300, limit_cents=0),
            _card("c", "C", 5_000, 10.0, 300, limit_cents=None),
        ]
    )
    by_label = {row["label"]: row for row in result["cards"]}
    assert by_label["A"]["utilization_pct"] == pytest.approx(50.0)
    assert by_label["B"]["utilization_pct"] is None
    assert by_label["C"]["utilization_pct"] is None

    empty = compute_dashboard([])
    assert empty["cards"] == []
    assert empty["weighted_avg_apr"] is None


def test_project_interest_one_month_and_unknown_apr() -> None:
    cards = [
        _card("a", "Known", 120_000, 12.0, 10_000),
        _card("b", "Unknown", 50_000, None, 5_000),
    ]

    result = project_interest(cards, months=1)

    assert result["total_interest_cents"] == 1200
    assert result["apr_unknown_count"] == 1
    assert result["apr_unknown_balance_cents"] == 50_000

    by_label = {row["label"]: row for row in result["schedule"][0]["cards"]}
    assert by_label["Known"]["interest_cents"] == 1200
    assert by_label["Known"]["end_balance_cents"] == 111_200
    assert by_label["Unknown"]["interest_cents"] == 0
    assert by_label["Unknown"]["end_balance_cents"] == 45_000


def test_project_interest_card_pays_off_mid_projection() -> None:
    result = project_interest([_card("a", "Solo", 10_000, 12.0, 6_000)], months=3)

    assert result["total_interest_cents"] == 141
    assert result["schedule"][1]["remaining_balance_cents"] == 0
    assert result["schedule"][2]["interest_cents"] == 0


def test_simulate_paydown_avalanche_targets_highest_apr_first() -> None:
    cards = [
        _card("high", "High APR", 10_000, 24.0, 1_000),
        _card("low", "Low APR", 10_000, 12.0, 1_000),
    ]

    result = simulate_paydown(cards, extra_cents=1_000, strategy="avalanche")

    first_month = result["schedule"][0]
    by_label = {row["label"]: row for row in first_month["cards"]}
    assert by_label["High APR"]["extra_payment_cents"] > 0
    assert by_label["Low APR"]["extra_payment_cents"] == 0
    assert result["payoff_order"][0] == "High APR"


def test_simulate_paydown_snowball_targets_lowest_balance_first() -> None:
    cards = [
        _card("small", "Small", 5_000, 10.0, 500),
        _card("large", "Large", 20_000, 25.0, 500),
    ]

    result = simulate_paydown(cards, extra_cents=1_000, strategy="snowball")

    first_month = result["schedule"][0]
    by_label = {row["label"]: row for row in first_month["cards"]}
    assert by_label["Small"]["extra_payment_cents"] > 0
    assert by_label["Large"]["extra_payment_cents"] == 0
    assert result["payoff_order"][0] == "Small"


def test_simulate_paydown_tiebreaker_same_apr_and_balance() -> None:
    cards = [
        _card("a", "Card A", 10_000, 20.0, 0),
        _card("b", "Card B", 10_000, 20.0, 0),
    ]

    result = simulate_paydown(cards, extra_cents=1_000, strategy="avalanche")
    first_month = result["schedule"][0]
    by_id = {row["card_id"]: row for row in first_month["cards"]}
    assert by_id["a"]["extra_payment_cents"] == 1_000
    assert by_id["b"]["extra_payment_cents"] == 0


def test_simulate_paydown_single_card_and_extra_zero() -> None:
    result = simulate_paydown([_card("solo", "Solo", 10_000, 0.0, 1_000)], extra_cents=0, strategy="avalanche")
    assert result["months_to_payoff"] == 10
    assert result["total_interest_cents"] == 0
    assert result["fully_paid_off"] is True


def test_compare_strategies_baselines_are_same_strategy_minimum_runs() -> None:
    cards = [
        _card("high", "High APR", 20_000, 30.0, 400),
        _card("low", "Low APR", 5_000, 5.0, 200),
    ]

    result = compare_strategies(cards, extra_cents=500)

    for strategy in ("avalanche", "snowball"):
        minimums_only = simulate_paydown(cards, extra_cents=0, strategy=strategy)
        assert result["baseline"][strategy] == {
            "total_interest_cents": minimums_only["total_interest_cents"],
            "total_paid_cents": minimums_only["total_paid_cents"],
            "months_to_payoff": minimums_only["months_to_payoff"],
            "paid_off": True,
        }
        assert result["interest_savings_vs_baseline_cents"][strategy] == (
            minimums_only["total_interest_cents"] - result[strategy]["total_interest_cents"]
        )
    assert result["interest_savings_vs_baseline_cents"] == {"avalanche": 86_603, "snowball": 84_888}
    assert result["avalanche"]["total_interest_cents"] < result["snowball"]["total_interest_cents"]


def test_compare_strategies_reports_no_saving_when_minimums_never_clear_the_balance() -> None:
    cards = [_card("a", "A", 100_000, 29.99, 100)]

    result = compare_strategies(cards, extra_cents=5_000)

    assert result["baseline"]["avalanche"]["paid_off"] is False
    assert result["baseline"]["avalanche"]["months_to_payoff"] is None
    assert result["interest_savings_vs_baseline_cents"] == {"avalanche": None, "snowball": None}
    assert result["avalanche"]["fully_paid_off"] is True
    assert result["avalanche"]["months_to_payoff"] == 28


def test_simulate_all_unknown_apr_lower_bound_mode() -> None:
    cards = [
        _card("u1", "Unknown 1", 5_000, None, 500),
        _card("u2", "Unknown 2", 8_000, None, 500),
    ]

    result = simulate_paydown(cards, extra_cents=200, strategy="avalanche")

    assert result["months_to_payoff"] > 0
    assert result["fully_paid_off"] is True
    assert result["assumptions"] == ["all_apr_unknown_zero_interest"]


def test_simulate_cap_hit_returns_not_paid_off_and_capped_cards() -> None:
    cards = [_card("cap", "Cap Card", 10_000, 1200.0, 1)]

    result = simulate_paydown(cards, extra_cents=0, strategy="avalanche")

    assert result["months_to_payoff"] == 360
    assert result["fully_paid_off"] is False
    assert result["capped_cards"] == ["Cap Card"]


def test_simulate_mixed_ranked_and_unranked_spillover() -> None:
    cards = [
        _card("ranked", "Ranked", 5_000, 20.0, 100),
        _card("unknown", "Unknown", 2_000, None, 100),
    ]

    result = simulate_paydown(cards, extra_cents=300, strategy="avalanche")

    assert result["unranked_cards"] == ["Unknown"]
    assert result["assumptions"] == ["unknown_apr_zero_interest_optimistic"]
    assert result["unranked_received_extra"] is True

    ranked_paid_month = None
    for row in result["schedule"]:
        if "Ranked" in row["paid_off_cards"]:
            ranked_paid_month = row["month"]
            break
    assert ranked_paid_month is not None

    pre_spill_extras = []
    post_spill_extras = []
    for row in result["schedule"]:
        unknown_row = next(card for card in row["cards"] if card["label"] == "Unknown")
        if row["month"] < ranked_paid_month:
            pre_spill_extras.append(unknown_row["extra_payment_cents"])
        else:
            post_spill_extras.append(unknown_row["extra_payment_cents"])

    assert all(value == 0 for value in pre_spill_extras)
    assert any(value > 0 for value in post_spill_extras)


def test_simulate_budget_conservation_per_month() -> None:
    cards = [
        _card("a", "A", 3_000, 18.0, 200),
        _card("b", "B", 2_000, 12.0, 150),
    ]

    result = simulate_paydown(cards, extra_cents=250, strategy="avalanche")

    for row in result["schedule"]:
        assert int(row["total_payment_cents"]) <= int(row["payment_budget_cents"])


def test_simulate_empty_input_and_compare_empty() -> None:
    sim = simulate_paydown([], extra_cents=500, strategy="snowball")
    assert sim["months_to_payoff"] == 0
    assert sim["fully_paid_off"] is True

    compare = compare_strategies([], extra_cents=500)
    assert compare["baseline"]["avalanche"]["months_to_payoff"] == 0
    assert compare["interest_savings_vs_baseline_cents"] == {"avalanche": 0, "snowball": 0}
    assert compare["avalanche"]["months_to_payoff"] == 0


def test_mutation_safety_and_compare_deterministic() -> None:
    cards = [
        _card("a", "A", 9_000, 15.0, 300),
        _card("b", "B", 4_000, None, 150),
    ]
    before = [dataclasses.asdict(card) for card in cards]

    simulate_paydown(cards, extra_cents=200, strategy="snowball")
    project_interest(cards, months=6)
    first = compare_strategies(cards, extra_cents=200)
    second = compare_strategies(cards, extra_cents=200)

    assert [dataclasses.asdict(card) for card in cards] == before
    assert first == second


def test_validation_errors() -> None:
    cards = [_card("a", "A", 1_000, 12.0, 100)]

    with pytest.raises(ValueError):
        project_interest(cards, months=0)
    with pytest.raises(ValueError):
        project_interest(cards, months=-1)
    with pytest.raises(ValueError):
        simulate_paydown(cards, extra_cents=-100, strategy="avalanche")
    with pytest.raises(ValueError):
        simulate_paydown(cards, extra_cents=100, strategy="invalid")


# ---------------------------------------------------------------------------
# Lump sum tests
# ---------------------------------------------------------------------------


def test_lump_sum_month1_reduces_interest() -> None:
    """Lump sum at month 1 reduces total interest vs no lump sum."""
    cards = [
        _card("a", "A", 50_000, 24.0, 1_000),
        _card("b", "B", 30_000, 18.0, 500),
    ]
    without = simulate_paydown(cards, extra_cents=500, strategy="avalanche")
    with_lump = simulate_paydown(
        cards, extra_cents=500, strategy="avalanche",
        lump_sum_cents=10_000, lump_sum_month=1,
    )
    assert with_lump["total_interest_cents"] < without["total_interest_cents"]
    assert with_lump["months_to_payoff"] <= without["months_to_payoff"]


def test_lump_sum_month3_works() -> None:
    """Lump sum applied at month 3 still reduces interest."""
    cards = [_card("a", "A", 50_000, 24.0, 1_000)]
    without = simulate_paydown(cards, extra_cents=500, strategy="avalanche")
    with_lump = simulate_paydown(
        cards, extra_cents=500, strategy="avalanche",
        lump_sum_cents=10_000, lump_sum_month=3,
    )
    assert with_lump["total_interest_cents"] < without["total_interest_cents"]
    # Verify lump sum applied field is set on month 3
    assert with_lump["schedule"][2]["lump_sum_applied_cents"] == 10_000
    assert with_lump["schedule"][0]["lump_sum_applied_cents"] == 0


def test_lump_sum_zero_no_change() -> None:
    """Lump sum of 0 produces identical results."""
    cards = [_card("a", "A", 20_000, 18.0, 500)]
    without = simulate_paydown(cards, extra_cents=300, strategy="snowball")
    with_zero = simulate_paydown(
        cards, extra_cents=300, strategy="snowball",
        lump_sum_cents=0, lump_sum_month=1,
    )
    assert without["total_interest_cents"] == with_zero["total_interest_cents"]
    assert without["months_to_payoff"] == with_zero["months_to_payoff"]


def test_lump_sum_exceeds_total_debt_pays_off_month1() -> None:
    """Lump sum exceeding total debt pays everything off quickly."""
    cards = [_card("a", "A", 5_000, 12.0, 500)]
    result = simulate_paydown(
        cards, extra_cents=0, strategy="avalanche",
        lump_sum_cents=100_000, lump_sum_month=1,
    )
    assert result["months_to_payoff"] == 1
    assert result["fully_paid_off"] is True


def test_lump_sum_month_less_than_1_raises() -> None:
    """lump_sum_month < 1 raises ValueError."""
    cards = [_card("a", "A", 5_000, 12.0, 500)]
    with pytest.raises(ValueError, match="lump_sum_month must be >= 1"):
        simulate_paydown(
            cards, extra_cents=0, strategy="avalanche",
            lump_sum_cents=1_000, lump_sum_month=0,
        )


def test_extra_payment_impact_compares_two_avalanche_runs() -> None:
    cards = [_card("a", "A", 100_000, 24.0, 5_000)]

    impact = extra_payment_impact(cards, 2_000)

    baseline = simulate_paydown(cards, extra_cents=0, strategy="avalanche")
    scenario = simulate_paydown(cards, extra_cents=2_000, strategy="avalanche")
    assert impact["baseline_paid_off"] is True
    assert impact["baseline"] == {
        "total_interest_cents": baseline["total_interest_cents"],
        "total_paid_cents": baseline["total_paid_cents"],
        "months_to_payoff": baseline["months_to_payoff"],
        "paid_off": True,
    }
    assert impact["scenario"] == {
        "total_interest_cents": scenario["total_interest_cents"],
        "total_paid_cents": scenario["total_paid_cents"],
        "months_to_payoff": scenario["months_to_payoff"],
        "paid_off": True,
    }
    assert impact["interest_saved_cents"] == baseline["total_interest_cents"] - scenario["total_interest_cents"]
    assert impact["interest_saved_cents"] == 10_046
    assert impact["months_saved"] == 26 - 17


def test_extra_payment_impact_reports_no_dollar_figure_when_baseline_never_pays_off() -> None:
    # $1,000 at 29.99% accrues ~$25/mo of interest against a $1 minimum.
    cards = [_card("a", "A", 100_000, 29.99, 100)]

    impact = extra_payment_impact(cards, 5_000)

    assert impact["baseline_paid_off"] is False
    assert impact["baseline"]["months_to_payoff"] is None
    assert impact["interest_saved_cents"] is None
    assert impact["months_saved"] is None
    assert impact["scenario"] == {
        "total_interest_cents": 39_145,
        "total_paid_cents": 139_145,
        "months_to_payoff": 28,
        "paid_off": True,
    }


def test_extra_payment_impact_rolls_freed_minimums_in_the_baseline() -> None:
    # The big card's own minimum ($20) is below its ~$80 monthly interest; the baseline pays it
    # off only because the small card's $200 minimum rolls over once that card is clear.
    cards = [
        _card("small", "Small", 60_000, 18.0, 20_000),
        _card("big", "Big", 400_000, 24.0, 2_000),
    ]

    impact = extra_payment_impact(cards, 10_000)

    assert impact["baseline"] == {
        "total_interest_cents": 140_701,
        "total_paid_cents": 600_701,
        "months_to_payoff": 28,
        "paid_off": True,
    }
    assert impact["scenario"] == {
        "total_interest_cents": 86_943,
        "total_paid_cents": 546_943,
        "months_to_payoff": 18,
        "paid_off": True,
    }
    assert impact["interest_saved_cents"] == 53_758
    assert impact["months_saved"] == 10


def test_extra_payment_impact_zero_extra_is_the_baseline() -> None:
    cards = [_card("a", "A", 50_000, 19.99, 2_500), _card("b", "B", 20_000, None, 1_000)]

    impact = extra_payment_impact(cards, 0)

    assert impact["scenario"] == impact["baseline"]
    assert impact["interest_saved_cents"] == 0
    assert impact["months_saved"] == 0
    assert impact["apr_unknown_count"] == 1
    assert impact["apr_unknown_balance_cents"] == 20_000


def test_extra_payment_impact_uses_the_requested_strategy_for_both_runs() -> None:
    cards = [
        _card("small", "Small", 60_000, 18.0, 20_000),
        _card("big", "Big", 400_000, 24.0, 2_000),
    ]

    impact = extra_payment_impact(cards, 10_000, strategy="snowball")

    baseline = simulate_paydown(cards, extra_cents=0, strategy="snowball")
    scenario = simulate_paydown(cards, extra_cents=10_000, strategy="snowball")
    assert impact["interest_saved_cents"] == baseline["total_interest_cents"] - scenario["total_interest_cents"]
    assert impact["interest_saved_cents"] == 53_543
