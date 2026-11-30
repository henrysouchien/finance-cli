from __future__ import annotations

from pathlib import Path

import pytest

from finance_cli import home_office_tracking, tax_profile
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def test_setup_home_office_tracking_previews_then_writes_facts(db_path: Path) -> None:
    with connect(db_path) as conn:
        before = conn.total_changes
        preview = home_office_tracking.setup_home_office_tracking(
            conn, year="2026", sqft=180, total_sqft=900,
        )
        assert conn.total_changes == before
        assert tax_profile.list_facts(conn, 2026) == []
        result = home_office_tracking.setup_home_office_tracking(
            conn, year="2026", sqft=180, total_sqft=900,
            commit=True, reason="Dedicated office measured",
        )
        repeat = home_office_tracking.setup_home_office_tracking(
            conn, year="2026", sqft=180, total_sqft=900,
            commit=True, reason="Same measurements",
        )
        facts = tax_profile.list_facts(conn, 2026, prefix="home_office.")

    assert preview["summary"]["would_update_count"] == 3
    assert preview["summary"]["updated_count"] == 0
    assert preview["data"]["dry_run"] is True
    assert preview["data"]["plan_hash"]
    assert result["data"]["batch_id"]
    assert result["summary"]["updated_count"] == 3
    assert result["summary"]["tentative_deduction_cents"] == 90_000
    assert repeat["summary"]["updated_count"] == 0
    assert {fact["fact_key"]: fact["value"] for fact in facts} == {
        "home_office.method": "simplified",
        "home_office.office_sqft": 180,
        "home_office.total_sqft": 900,
    }


def test_setup_actual_method_writes_facts_without_simplified_dollar_claim(db_path: Path) -> None:
    with connect(db_path) as conn:
        result = home_office_tracking.setup_home_office_tracking(
            conn, year=2025, sqft=200, total_sqft=1000, method="actual",
            commit=True, reason="Use actual expenses",
        )
        fact = tax_profile.get_fact(conn, 2025, "home_office.method")
    assert fact["value"] == "actual"
    assert result["summary"]["updated_count"] == 3
    assert result["data"]["tentative_deduction_cents"] is None
    assert result["data"]["blockers"]


def test_setup_commit_requires_reason(db_path: Path) -> None:
    with connect(db_path) as conn:
        with pytest.raises(ValidationError, match="reason"):
            home_office_tracking.setup_home_office_tracking(
                conn, year=2025, sqft=200, commit=True,
            )
        assert tax_profile.list_facts(conn, 2025) == []


def test_setup_home_office_tracking_caps_simplified_square_feet(db_path: Path) -> None:
    with connect(db_path) as conn:
        result = home_office_tracking.setup_home_office_tracking(
            conn,
            year="2026",
            sqft=450,
        )

    assert result["data"]["office_sqft"] == 450
    assert result["data"]["eligible_sqft"] == 300
    assert result["summary"]["tentative_deduction_cents"] == 150_000


def test_setup_home_office_tracking_validation(db_path: Path, tmp_path: Path) -> None:
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text(
        """
        split_rules:
          - match:
              category: Rent
            business_pct: 25
            business_category: Rent
            personal_category: Rent
        """,
        encoding="utf-8",
    )
    with connect(db_path) as conn:
        with pytest.raises(ValidationError, match="YYYY"):
            home_office_tracking.setup_home_office_tracking(conn, year="26", sqft=120)
        with pytest.raises(ValidationError, match="greater than 0"):
            home_office_tracking.setup_home_office_tracking(conn, year="2026", sqft=0)
        with pytest.raises(ValidationError, match="method must"):
            home_office_tracking.setup_home_office_tracking(
                conn, year="2026", sqft=120, method="unknown",
            )
        with pytest.raises(ValidationError, match="less than or equal"):
            home_office_tracking.setup_home_office_tracking(
                conn,
                year="2026",
                sqft=1200,
                total_sqft=900,
            )
        with pytest.raises(ValidationError, match="split rules"):
            home_office_tracking.setup_home_office_tracking(
                conn,
                year="2026",
                sqft=120,
                rules_path=rules_path,
            )


def test_home_office_tracking_tool_is_classified() -> None:
    from finance_cli import mcp_server as _mcp_server  # noqa: F401
    from finance_cli.gateway import tools as gateway_tools
    from finance_cli.sync.tool_classification import DB_WRITE_TOOLS

    assert "setup_home_office_tracking" in gateway_tools.APPROVAL_REQUIRED_TOOLS
    assert "setup_home_office_tracking" in DB_WRITE_TOOLS
