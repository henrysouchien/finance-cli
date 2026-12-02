from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
import sqlite3

from ..commands.goal_cmd import DOLLAR_METRICS, goal_metric_value
from ..db import _connected_main_db_path
from ..spending_analysis import essential_monthly_cents
from .helpers import trailing_avg_expenses_cents, trailing_monthly_saving_cents


@dataclass(frozen=True)
class Goal:
    id: str
    name: str
    metric: str
    target_cents: int | None
    target_pct: float | None
    starting_cents: int | None
    starting_pct: float | None
    direction: str
    deadline: str | None
    # The metric's value now (`goal_cmd.goal_metric_value`), for a dollar metric; None for a rate.
    current_cents: int | None


@dataclass(frozen=True)
class FallbackGoal:
    label: str
    target_cents: int | None
    is_fallback: bool
    # Liquid cash now: how much of the stand-in emergency fund is already held.
    current_cents: int | None


@dataclass(frozen=True)
class StrategyPrefs:
    debt_strategy: str | None = None
    debt_rationale: str | None = None
    debt_source: str | None = None

    def is_empty(self) -> bool:
        return not any((self.debt_strategy, self.debt_rationale, self.debt_source))


@dataclass(frozen=True)
class InterventionContext:
    now: datetime
    data_dir: Path | None
    rules_path: Path | None
    goals: tuple[Goal, ...]
    fallback_goal: FallbackGoal
    strategy_prefs: StrategyPrefs
    trailing_3mo_avg_expense_cents: int | None
    # Income minus spending per month over the last 3 complete months (`helpers.trailing_monthly_saving_cents`):
    # how fast a goal grows, so how many weeks a dollar amount moves it.
    monthly_saving_cents: int | None
    recent_fires: dict[str, datetime]
    recent_dismissals: dict[str, datetime]
    muted_patterns: frozenset[str]
    # The log surfaces whose fires count for this run (`intervention_engine.fire_cooldown_surfaces`);
    # empty for a run that delivers nothing, so its candidates ignore every fire.
    fire_surfaces: frozenset[str] = frozenset()


def build_fallback_goal(essential_monthly: int, liquid_cash_cents: int) -> FallbackGoal:
    """The stand-in goal for a user with none: a 3-month emergency fund, in months of essentials
    (`spending_analysis.essential_monthly_cents`), the one emergency-fund definition."""
    return FallbackGoal(
        label="3-month emergency fund",
        target_cents=essential_monthly * 3 if essential_monthly > 0 else None,
        is_fallback=True,
        current_cents=liquid_cash_cents,
    )


def _parse_db_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(str(value))


def _load_recent_fires(conn: sqlite3.Connection, fire_surfaces: frozenset[str]) -> dict[str, datetime]:
    if not fire_surfaces:
        return {}
    placeholders = ", ".join("?" for _ in fire_surfaces)
    rows = conn.execute(
        f"""
        SELECT pattern_id, MAX(fired_at) AS fired_at
          FROM intervention_log
         WHERE surface IN ({placeholders})
         GROUP BY pattern_id
        """,
        tuple(sorted(fire_surfaces)),
    ).fetchall()
    result: dict[str, datetime] = {}
    for row in rows:
        parsed = _parse_db_datetime(row["fired_at"])
        if parsed is not None:
            result[str(row["pattern_id"])] = parsed
    return result


def _load_recent_dismissals(conn: sqlite3.Connection) -> dict[str, datetime]:
    rows = conn.execute(
        """
        SELECT pattern_id, MAX(acted_at) AS acted_at
          FROM intervention_log
         WHERE user_action = 'dismissed'
           AND acted_at IS NOT NULL
           AND surface <> 'cli'
         GROUP BY pattern_id
        """
    ).fetchall()
    result: dict[str, datetime] = {}
    for row in rows:
        parsed = _parse_db_datetime(row["acted_at"])
        if parsed is not None:
            result[str(row["pattern_id"])] = parsed
    return result


def _load_muted_patterns(conn: sqlite3.Connection) -> frozenset[str]:
    rows = conn.execute("SELECT pattern_id FROM intervention_mutes").fetchall()
    return frozenset(str(row["pattern_id"]) for row in rows)


def _load_goals(conn: sqlite3.Connection) -> tuple[Goal, ...]:
    rows = conn.execute(
        """
        SELECT id, name, metric, target_cents, target_pct, starting_cents, starting_pct,
               direction, deadline
          FROM goals
         WHERE is_active = 1
         ORDER BY created_at, id
        """
    ).fetchall()
    return tuple(
        Goal(
            id=str(row["id"]),
            name=str(row["name"]),
            metric=str(row["metric"]),
            target_cents=None if row["target_cents"] is None else int(row["target_cents"]),
            target_pct=None if row["target_pct"] is None else float(row["target_pct"]),
            starting_cents=None if row["starting_cents"] is None else int(row["starting_cents"]),
            starting_pct=None if row["starting_pct"] is None else float(row["starting_pct"]),
            direction=str(row["direction"]),
            deadline=None if row["deadline"] is None else str(row["deadline"]),
            current_cents=(
                int(goal_metric_value(conn, str(row["metric"]))) if str(row["metric"]) in DOLLAR_METRICS else None
            ),
        )
        for row in rows
    )


def _load_strategy_prefs(conn: sqlite3.Connection) -> StrategyPrefs:
    row = conn.execute(
        """
        SELECT strategy, rationale, source
          FROM user_strategy_preferences
         WHERE domain = 'debt'
        """
    ).fetchone()
    if row is None:
        return StrategyPrefs()
    return StrategyPrefs(
        debt_strategy=str(row["strategy"]),
        debt_rationale=None if row["rationale"] is None else str(row["rationale"]),
        debt_source=None if row["source"] is None else str(row["source"]),
    )


def build_context(
    conn: sqlite3.Connection,
    *,
    now: datetime | None = None,
    rules_path: Path | None = None,
    data_dir: Path | None = None,
    fire_surfaces: frozenset[str] = frozenset(),
) -> InterventionContext:
    resolved_now = (now or datetime.now()).replace(microsecond=0)
    as_of = resolved_now.date()
    db_path = _connected_main_db_path(conn)
    resolved_data_dir = data_dir or (db_path.parent if db_path is not None else None)
    trailing_3mo_avg_expense_cents = trailing_avg_expenses_cents(conn, 3, as_of=as_of)
    return InterventionContext(
        now=resolved_now,
        data_dir=resolved_data_dir,
        rules_path=rules_path,
        goals=_load_goals(conn),
        fallback_goal=build_fallback_goal(
            essential_monthly_cents(conn, as_of=as_of, rules_path=rules_path),
            int(goal_metric_value(conn, "liquid_cash")),
        ),
        strategy_prefs=_load_strategy_prefs(conn),
        trailing_3mo_avg_expense_cents=trailing_3mo_avg_expense_cents,
        monthly_saving_cents=trailing_monthly_saving_cents(conn, 3, as_of=as_of),
        recent_fires=_load_recent_fires(conn, fire_surfaces),
        recent_dismissals=_load_recent_dismissals(conn),
        muted_patterns=_load_muted_patterns(conn),
        fire_surfaces=fire_surfaces,
    )
