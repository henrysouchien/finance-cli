from __future__ import annotations

import json
import textwrap
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.preview_guard import (
    PREVIEW_ALLOWED_TABLES,
    build_preview_side_effects,
    is_preview_active,
    is_preview_args,
    is_telemetry_disabled,
    preview_scope,
)


def _run_cli(args: list[str], capsys) -> tuple[int, dict[str, Any]]:
    code = main(args)
    payload = json.loads(capsys.readouterr().out)
    return code, payload


def _setup_db(tmp_path: Path, monkeypatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.delenv("CASHNERD_DISABLE_TELEMETRY", raising=False)
    initialize_database(db_path)
    _write_rules(
        tmp_path,
        """
        ai_parser:
          provider: openai
          model: gpt-4o-mini
        ai_categorizer:
          provider: openai
        """,
    )
    return db_path


def _write_rules(path: Path, body: str) -> Path:
    rules_path = path / "rules.yaml"
    rules_path.write_text(textwrap.dedent(body).strip() + "\n", encoding="utf-8")
    return rules_path


def _write_pdf(path: Path, name: str = "stmt.pdf", content: bytes = b"dummy") -> Path:
    pdf_path = path / name
    pdf_path.write_bytes(content)
    return pdf_path


def _write_csv(path: Path, name: str, body: str) -> Path:
    csv_path = path / name
    csv_path.write_text(textwrap.dedent(body).strip() + "\n", encoding="utf-8")
    return csv_path


def _write_apple_csv(path: Path, name: str = "apple.csv") -> Path:
    return _write_csv(
        path,
        name,
        """
        Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By
        02/18/2026,02/18/2026,NORTHWIND AIR 0001,NORTHWIND AIR,Airlines,Purchase,42.00,Jordan
        02/17/2026,02/17/2026,ACH DEPOSIT,ACH DEPOSIT,Payment,Payment,-100.00,Jordan
        """,
    )


def _base_payload() -> dict[str, Any]:
    return {
        "statement": {
            "institution": "Citi",
            "account_type": "credit_card",
            "account_label": "Card",
            "statement_period_start": "2025-01-01",
            "statement_period_end": "2025-01-31",
            "new_balance": 130.00,
            "currency": "USD",
        },
        "transactions": [
            {
                "date": "2025-01-03",
                "description": "COFFEE SHOP",
                "amount": -10.00,
                "card_ending": "1234",
                "transaction_id": None,
                "confidence": 0.95,
                "evidence": None,
            },
            {
                "date": "2025-01-05",
                "description": "BOOK STORE",
                "amount": -20.00,
                "card_ending": "1234",
                "transaction_id": None,
                "confidence": 0.92,
                "evidence": None,
            },
        ],
        "extraction_meta": {
            "model": "fake-model",
            "prompt_version": "v1",
            "notes": None,
            "expected_transaction_count": 2,
        },
    }


@pytest.fixture(autouse=True)
def ai_stub(monkeypatch):
    state: dict[str, Any] = {
        "extractor": lambda _path: "statement text\n01/03 COFFEE SHOP -10.00\n01/05 BOOK STORE -20.00\n",
        "response": _base_payload(),
        "usage": {"input_tokens": 13, "output_tokens": 7},
        "calls": [],
    }

    def _fake_extract(pdf_path: Path) -> str:
        extractor = state["extractor"]
        return str(extractor(Path(pdf_path)))

    def _fake_send(
        provider: str,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        max_tokens: int | None = 16384,
        timeout: int = 120,
        api_key: str | None = None,
    ) -> tuple[str, dict[str, int]]:
        state["calls"].append(
            {
                "provider": provider,
                "model": model,
                "user_prompt": user_prompt,
                "system_prompt": system_prompt,
                "max_tokens": max_tokens,
                "timeout": timeout,
                "api_key": api_key,
            }
        )
        response = state["response"]
        value = response(provider, system_prompt, user_prompt, model) if callable(response) else response
        usage = dict(state.get("usage") or {})
        if isinstance(value, str):
            return value, usage
        return json.dumps(value), usage

    monkeypatch.setattr("finance_cli.ai_statement_parser.extract_pdf_text", _fake_extract)
    monkeypatch.setattr("finance_cli.ai_statement_parser._send_ai_request", _fake_send)
    return state


def _row_counts(db_path: Path) -> dict[str, int]:
    with connect(db_path) as conn:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
        ]
        counts: dict[str, int] = {}
        for table in tables:
            if table == "_sync_changelog":
                placeholders = ", ".join("?" for _ in PREVIEW_ALLOWED_TABLES)
                counts[table] = int(
                    conn.execute(
                        f'SELECT COUNT(*) FROM "_sync_changelog" WHERE table_name NOT IN ({placeholders})',
                        tuple(sorted(PREVIEW_ALLOWED_TABLES)),
                    ).fetchone()[0]
                )
            else:
                counts[table] = int(conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
        return counts


def _assert_only_allowlist_changed(before: dict[str, int], after: dict[str, int]) -> None:
    assert set(after) == set(before)
    for table, count in before.items():
        if table in PREVIEW_ALLOWED_TABLES:
            continue
        assert after[table] == count, f"preview wrote to non-allowlisted table {table}: {count} -> {after[table]}"
    for table in ("analytics_events", "captured_errors", "error_occurrences", "transactions", "import_batches", "accounts", "balance_snapshots"):
        if table in before:
            assert after[table] == before[table], f"preview changed {table}"


class _FakeConn:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.committed = False

    def __enter__(self) -> "_FakeConn":
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False

    def execute(self, sql: str, params: Any = ()) -> "_FakeConn":
        self.executed.append((sql, params))
        return self

    def commit(self) -> None:
        self.committed = True



def test_preview_writes_only_allowlist_tables(tmp_path: Path, monkeypatch, capsys, ai_stub: dict[str, Any]) -> None:
    db_path = _setup_db(tmp_path, monkeypatch)
    pdf_path = _write_pdf(tmp_path)

    # 1. Succeeding AI statement preview: only cost_ledger may grow (+1 per run).
    before = _row_counts(db_path)
    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    after_first = _row_counts(db_path)
    _assert_only_allowlist_changed(before, after_first)
    assert after_first["cost_ledger"] == before["cost_ledger"] + 1
    if "agent_command_outcomes" in before:
        assert after_first["agent_command_outcomes"] == before["agent_command_outcomes"]
    assert any(
        effect.get("table") == "cost_ledger" for effect in payload["data"]["side_effects"]
    ), payload["data"]

    # Same file previewed twice yields 2 cost rows in total.
    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 0
    after_second = _row_counts(db_path)
    _assert_only_allowlist_changed(after_first, after_second)
    assert after_second["cost_ledger"] == before["cost_ledger"] + 2

    # 2. Failing statement preview: no analytics/error rows, nothing outside allow-list.
    bad_payload = _base_payload()
    bad_payload["transactions"][0]["amount"] = "bad"
    ai_stub["response"] = bad_payload
    before_fail = _row_counts(db_path)
    code, payload = _run_cli(["ingest", "statement", "--file", str(pdf_path)], capsys)
    assert code == 1
    assert payload["status"] == "error"
    after_fail = _row_counts(db_path)
    _assert_only_allowlist_changed(before_fail, after_fail)
    ai_stub["response"] = _base_payload()

    # 3. CSV preview (success and failure).
    csv_path = _write_apple_csv(tmp_path)
    before_csv = _row_counts(db_path)
    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "apple_card"], capsys
    )
    assert code == 0
    assert payload["data"]["dry_run"] is True
    assert "side_effects" in payload["data"]
    assert payload["data"]["side_effects"] == []
    _assert_only_allowlist_changed(before_csv, _row_counts(db_path))

    before_csv_fail = _row_counts(db_path)
    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv_path), "--institution", "wells_fargo"], capsys
    )
    assert code == 1
    assert payload["status"] == "error"
    _assert_only_allowlist_changed(before_csv_fail, _row_counts(db_path))

    # 4. Batch preview with multiple succeeding PDFs, a failing PDF, and a CSV:
    # per-file side_effects must report each file's own cost (0 for CSV), and
    # batch side_effects must equal the exact cost_ledger rows written (no N(N+1)/2 double-count).
    folder = tmp_path / "inbox"
    folder.mkdir()
    _write_pdf(folder, "a_good.pdf", b"a")
    _write_pdf(folder, "b_bad.pdf", b"b")
    _write_pdf(folder, "c_good.pdf", b"c")
    _write_apple_csv(folder, "d.csv")

    def _extractor(path: Path) -> str:
        if path.name == "b_bad.pdf":
            raise ValueError("broken PDF")
        return "statement text\n01/03 COFFEE SHOP -10.00\n01/05 BOOK STORE -20.00\n"

    ai_stub["extractor"] = _extractor
    before_batch = _row_counts(db_path)
    code, payload = _run_cli(["ingest", "batch", "--dir", str(folder)], capsys)
    assert code == 0
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["errors"] == 1
    assert payload["data"]["side_effects"] == [
        {"table": "cost_ledger", "rows": 2, "reason": "AI spend is real"}
    ]
    by_name = {Path(r["file"]).name: r for r in payload["data"]["reports"]}
    assert by_name["a_good.pdf"]["side_effects"] == [
        {"table": "cost_ledger", "rows": 1, "reason": "AI spend is real"}
    ]
    assert by_name["c_good.pdf"]["side_effects"] == [
        {"table": "cost_ledger", "rows": 1, "reason": "AI spend is real"}
    ]
    assert by_name["d.csv"]["side_effects"] == []
    after_batch = _row_counts(db_path)
    _assert_only_allowlist_changed(before_batch, after_batch)
    assert after_batch["cost_ledger"] == before_batch["cost_ledger"] + 2
    ai_stub["extractor"] = lambda _path: "statement text\n01/03 COFFEE SHOP -10.00\n01/05 BOOK STORE -20.00\n"
    # 4b. Batch preview where a PDF fails validation AFTER the AI call:
    # record_cost already wrote a cost_ledger row, so side_effects must report it.
    fail_folder = tmp_path / "inbox_fail_after_ai"
    fail_folder.mkdir()
    _write_pdf(fail_folder, "only_bad.pdf", b"bad-after-ai")
    bad_after_ai = _base_payload()
    bad_after_ai["transactions"][0]["amount"] = "bad"
    ai_stub["response"] = bad_after_ai
    ai_stub["usage"] = {"input_tokens": 50, "output_tokens": 10}
    before_batch_fail = _row_counts(db_path)
    code, payload = _run_cli(["ingest", "batch", "--dir", str(fail_folder)], capsys)
    assert code == 0
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["errors"] == 1
    after_batch_fail = _row_counts(db_path)
    _assert_only_allowlist_changed(before_batch_fail, after_batch_fail)
    assert after_batch_fail["cost_ledger"] == before_batch_fail["cost_ledger"] + 1
    assert payload["data"]["side_effects"] != []
    assert {"table": "cost_ledger", "rows": 1, "reason": "AI spend is real"} in payload["data"]["side_effects"]
    ai_stub["response"] = _base_payload()
    ai_stub["usage"] = {"input_tokens": 13, "output_tokens": 7}

    # 4c. cat auto-categorize --ai defaults to preview: stubbed AI categorizer spends,
    # so __main__'s default side_effects must report the cost_ledger row.
    from finance_cli.ai_categorizer import AICategorization, BatchResult

    with connect(db_path) as conn:
        if conn.execute("SELECT 1 FROM categories WHERE name = 'Dining'").fetchone() is None:
            conn.execute(
                "INSERT INTO categories (id, name, is_system) VALUES ('cat-dining', 'Dining', 0)"
            )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
            VALUES ('txn_preview_ai', '2025-01-05', 'UNKNOWN MERCHANT', -1200, 'manual', 1)
            """
        )
        conn.commit()

    def _fake_categorize_batch(
        transactions, categories, provider=None, model=None, api_key=None, conn=None,
    ):
        return BatchResult(
            results=[
                AICategorization(
                    transaction_id=str(transactions[0]["id"]),
                    category_name=categories[0] if categories else "Dining",
                    use_type="Personal",
                    confidence=0.9,
                    reasoning="stub",
                )
            ],
            provider="openai",
            model="gpt-4o-mini",
            prompt_hash="stub",
            input_tokens=50,
            output_tokens=10,
        )

    monkeypatch.setattr("finance_cli.ai_categorizer.categorize_batch", _fake_categorize_batch)
    before_cat = _row_counts(db_path)
    code, payload = _run_cli(
        ["cat", "auto-categorize", "--ai", "--provider", "openai"], capsys
    )
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    after_cat = _row_counts(db_path)
    _assert_only_allowlist_changed(before_cat, after_cat)
    # The AI preview lists the rows it would send and calls no provider: no spend, nothing recorded.
    assert after_cat["cost_ledger"] == before_cat["cost_ledger"]
    assert payload["data"]["ai"]["would_send"] >= 1

    # 5. One non-ingest --commit-gated leaf: ledger apply preview.
    with connect(db_path) as conn:
        conn.execute("INSERT INTO settings (key, value) VALUES ('k1', 'old')")
        conn.commit()
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(
        json.dumps(
            {
                "op": "test.preview",
                "selector": {"key": "k1"},
                "reason": "preview test",
                "rows": [["settings", "k1", {"value": "old"}, {"value": "new"}]],
            }
        ),
        encoding="utf-8",
    )
    before_ledger = _row_counts(db_path)
    code, payload = _run_cli(["ledger", "apply", "--from-file", str(plan_path)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert "side_effects" in payload["data"]
    _assert_only_allowlist_changed(before_ledger, _row_counts(db_path))
    with connect(db_path) as conn:
        assert conn.execute("SELECT value FROM settings WHERE key='k1'").fetchone()[0] == "old"

    # 6. Telemetry kill switch: no outcome/analytics/error rows.
    monkeypatch.setenv("CASHNERD_DISABLE_TELEMETRY", "1")
    assert is_telemetry_disabled() is True
    csv2_path = _write_apple_csv(tmp_path, "apple2.csv")
    before_kill = _row_counts(db_path)
    code, payload = _run_cli(
        ["ingest", "csv", "--file", str(csv2_path), "--institution", "apple_card"], capsys
    )
    assert code == 0
    after_kill = _row_counts(db_path)
    assert after_kill == before_kill
    monkeypatch.delenv("CASHNERD_DISABLE_TELEMETRY", raising=False)
    assert is_telemetry_disabled() is False

    # 7. log_event reaches the DB only through connect().
    from finance_cli import analytics

    fake_conn = _FakeConn()
    connect_calls: list[dict[str, Any]] = []

    def _fake_connect(**kwargs: Any) -> _FakeConn:
        connect_calls.append(kwargs)
        return fake_conn

    def _raise_value_error(_path: Any) -> str:
        raise ValueError("no local user")

    monkeypatch.setattr("finance_cli.analytics.connect", _fake_connect)
    monkeypatch.setattr("finance_cli.analytics._resolve_connection_user_id", _raise_value_error)

    with preview_scope(True):
        assert is_preview_active() is True
        analytics.log_event(str(db_path), "import.pdf_completed", properties={"page_count": 1})
    assert connect_calls == []
    assert fake_conn.executed == []

    analytics.log_event(str(db_path), "import.pdf_completed", properties={"page_count": 1})
    assert len(connect_calls) == 1
    assert any("analytics_events" in sql for sql, _params in fake_conn.executed)


def test_preview_guard_helpers(monkeypatch) -> None:
    class _Args:
        pass

    commit_args = _Args()
    commit_args.commit = False  # type: ignore[attr-defined]
    assert is_preview_args(commit_args) is True
    commit_args.commit = True  # type: ignore[attr-defined]
    assert is_preview_args(commit_args) is False

    dry_args = _Args()
    dry_args.dry_run = True  # type: ignore[attr-defined]
    assert is_preview_args(dry_args) is True
    dry_args.dry_run = False  # type: ignore[attr-defined]
    assert is_preview_args(dry_args) is False

    dual_args = _Args()
    dual_args._dual_path_leaf = True  # type: ignore[attr-defined]
    dual_args.commit = False  # type: ignore[attr-defined]
    dual_args.dry_run = True  # type: ignore[attr-defined]
    assert is_preview_args(dual_args) is True
    dual_args.dry_run = False  # type: ignore[attr-defined]
    assert is_preview_args(dual_args) is False

    assert is_preview_args(None) is False

    monkeypatch.delenv("CASHNERD_DISABLE_TELEMETRY", raising=False)
    assert build_preview_side_effects() == []
    assert build_preview_side_effects(cost_rows=2) == [
        {"table": "cost_ledger", "rows": 2, "reason": "AI spend is real"}
    ]
    assert build_preview_side_effects(outcome_rows=1) == [
        {"table": "agent_command_outcomes", "rows": 1, "reason": "outcome log, dry_run=1"}
    ]
    monkeypatch.setenv("CASHNERD_DISABLE_TELEMETRY", "1")
    assert is_telemetry_disabled() is True
    assert build_preview_side_effects(outcome_rows=1) == []

    with preview_scope():
        assert is_preview_active() is True
    assert is_preview_active() is False


def test_capture_error_and_log_event_suppressed_in_preview(tmp_path: Path, monkeypatch) -> None:
    from finance_cli import analytics, error_capture

    db_path = _setup_db(tmp_path, monkeypatch)
    with preview_scope(True):
        assert error_capture.capture_error(
            RuntimeError("boom"), source="test", endpoint="x", db_path=db_path
        ) is None
        analytics.log_event(str(db_path), "import.pdf_completed", properties={"page_count": 1})
    counts = _row_counts(db_path)
    assert counts.get("captured_errors", 0) == 0
    assert counts.get("analytics_events", 0) == 0
