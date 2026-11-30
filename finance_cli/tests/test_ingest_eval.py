from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from finance_cli.__main__ import main
from finance_cli.db import initialize_database
from finance_cli.ingest_eval import run_ingest_eval

CHEAP = ("openai", "gpt-6-luna")
EXPENSIVE = ("claude", "claude-haiku-4-5")
MODELS = ["openai:gpt-6-luna", "claude:claude-haiku-4-5"]


def _institution_for(path: Path) -> str:
    return "Chase" if path.name.startswith("chase") else "Citi"


def _transactions() -> list[dict[str, Any]]:
    return [
        {"date": "2025-01-03", "description": "COFFEE SHOP", "amount": -10.00, "transaction_id": "txn-1"},
        {"date": "2025-01-05", "description": "BOOK STORE", "amount": -20.00, "transaction_id": None},
    ]


def _fake_parser(path, provider=None, model=None):
    is_cheap = (provider, model) == CHEAP
    return {
        "parsed": {
            "statement": {"institution": _institution_for(path), "account_type": "credit_card"},
            "transactions": _transactions(),
        },
        "provider": provider,
        "model": model,
        "prompt_version": "v10",
        "prompt_hash": "a" * 64,
        "input_tokens": 1000,
        "output_tokens": 100,
        "elapsed_ms": 5 if is_cheap else 50,
        "tieout": {"status": "matched", "method": "printed_summary", "delta_cents": 0},
    }


def _write_files(tmp_path: Path, names: list[str]) -> list[Path]:
    files = []
    for name in names:
        p = tmp_path / name
        p.write_bytes(f"dummy-{name}".encode())
        files.append(p)
    return files


def _setup_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def _counts(db_path: Path) -> tuple[int, int, int]:
    conn = sqlite3.connect(db_path)
    try:
        txn = conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]
        batches = conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0]
        costs = conn.execute("SELECT COUNT(*) FROM cost_ledger WHERE operation='ingest_eval'").fetchone()[0]
        return txn, batches, costs
    finally:
        conn.close()


def test_inconclusive_below_min_files(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    files = _write_files(tmp_path, ["chase_a.pdf", "citi_a.pdf"])

    report = run_ingest_eval(
        [str(f) for f in files],
        MODELS,
        db_path=db_path,
        parser=_fake_parser,
    )

    assert report["recommendation"]["status"] == "inconclusive"
    assert report["recommendation"]["winner"] is None
    assert "Sample size below minimum threshold" in report["recommendation"]["reason"]
    assert "evaluated 2 file(s) across 2 institution(s)" in report["recommendation"]["reason"]
    # Full per-file and per-model comparison table despite inconclusive guard
    assert len(report["evaluations"]) == 4
    assert len(report["models_summary"]) == 2
    for entry in report["evaluations"]:
        assert entry["file_sha256"]
        assert entry["institution"] in {"Chase", "Citi"}
        assert entry["account_type"] == "credit_card"
        assert entry["prompt_version"] == "v10"
        assert entry["prompt_hash"] == "a" * 64
        assert entry["rows"] == 2
        assert entry["net_cents"] == -3000
        assert entry["tieout_status"] == "matched"
        assert entry["tieout_method"] == "printed_summary"
        assert entry["delta_cents"] == 0
        assert entry["multiset_diff"]["exact_match"] is True
        assert entry["multiset_diff"]["against"] == "consensus"
        assert entry["duplicate_flags"]["count"] == 0
        assert entry["transaction_id_count"] == 1
        assert entry["transaction_id_fidelity"] == 0.5
        assert entry["input_tokens"] == 1000
        assert entry["output_tokens"] == 100
        assert entry["cost_usd6"] > 0
    for summary in report["models_summary"]:
        assert summary["files_evaluated"] == 2
        assert summary["files_tied"] == 2
        assert summary["tieout_pass_rate"] == 1.0
        assert summary["exact_match_files"] == 2
        assert summary["total_rows"] == 4
    assert _counts(db_path) == (0, 0, 4)


def test_recommend_cheapest_fully_tied(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    names = [f"chase_{i}.pdf" for i in range(6)] + [f"citi_{i}.pdf" for i in range(6)]
    files = _write_files(tmp_path, names)

    controls = {
        name: [
            {"date": "2025-01-03", "description": "coffee shop", "amount_cents": -1000},
            {"date": "2025-01-05", "description": "BOOK   STORE", "amount_cents": -2000},
        ]
        for name in names
    }
    control_path = tmp_path / "controls.json"
    control_path.write_text(json.dumps(controls), encoding="utf-8")
    out_path = tmp_path / "report.json"

    report = run_ingest_eval(
        ",".join(str(f) for f in files),
        ",".join(MODELS),
        control=control_path,
        out=out_path,
        db_path=db_path,
        parser=_fake_parser,
    )

    assert report["recommendation"]["status"] == "recommended"
    assert report["recommendation"]["winner"] == {"provider": "openai", "model": "gpt-6-luna"}
    assert report["recommendation"]["reason"] == "cheapest model with 100% tie-out pass rate"
    assert set(report["distinct_institutions"]) == {"Chase", "Citi"}

    by_model = {(s["provider"], s["model"]): s for s in report["models_summary"]}
    assert by_model[CHEAP]["files_tied"] == 12
    assert by_model[EXPENSIVE]["files_tied"] == 12
    assert by_model[CHEAP]["tieout_pass_rate"] == 1.0
    assert by_model[CHEAP]["total_cost_usd6"] < by_model[EXPENSIVE]["total_cost_usd6"]

    # Multiset diff against --control
    for entry in report["evaluations"]:
        assert entry["multiset_diff"]["against"] == "control"
        assert entry["multiset_diff"]["exact_match"] is True
        assert entry["multiset_diff"]["matched_rows"] == 2
        assert entry["multiset_diff"]["missing_rows"] == []
        assert entry["multiset_diff"]["extra_rows"] == []

    # --out report.json
    assert out_path.exists()
    written = json.loads(out_path.read_text(encoding="utf-8"))
    assert written["recommendation"] == report["recommendation"]
    assert len(written["evaluations"]) == 24
    assert len(written["models_summary"]) == 2

    assert _counts(db_path) == (0, 0, 24)

    # Cross-model consensus (no --control)
    consensus_report = run_ingest_eval(
        files,
        MODELS,
        db_path=db_path,
        parser=_fake_parser,
    )
    assert consensus_report["recommendation"]["status"] == "recommended"
    assert consensus_report["recommendation"]["winner"] == {"provider": "openai", "model": "gpt-6-luna"}
    for entry in consensus_report["evaluations"]:
        assert entry["multiset_diff"]["against"] == "consensus"
        assert entry["multiset_diff"]["exact_match"] is True
    assert _counts(db_path)[0:2] == (0, 0)


def test_ingest_eval_cli(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    files = _write_files(tmp_path, ["chase_a.pdf", "citi_a.pdf"])
    monkeypatch.setattr("finance_cli.ingest_eval.ai_parse_statement", lambda path, provider=None, model=None: _fake_parser(path, provider, model))

    code = main(
        [
            "ingest",
            "eval",
            "--files",
            ",".join(str(f) for f in files),
            "--models",
            ",".join(MODELS),
            "--format",
            "json",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["command"] == "ingest.eval"
    assert payload["data"]["recommendation"]["status"] == "inconclusive"
    assert len(payload["data"]["evaluations"]) == 4
    assert _counts(db_path) == (0, 0, 4)

def test_failed_parse_records_ingest_eval_cost(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    files = _write_files(tmp_path, ["chase_a.pdf"])
    monkeypatch.setattr(
        "finance_cli.ai_statement_parser.extract_pdf_text", lambda _path: "statement text"
    )
    monkeypatch.setattr(
        "finance_cli.ai_statement_parser._send_ai_request",
        lambda *_a, **_k: ("{\"statement\": {\"institution\": \"Chase\"", {"input_tokens": 5000, "output_tokens": 4000}),
    )
    report = run_ingest_eval([str(files[0])], ["openai:gpt-6-luna"], db_path=db_path)
    assert report["evaluations"][0]["error"]
    assert "failed to parse" in report["evaluations"][0]["error"]
    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute(
            "SELECT operation, cost_usd6, input_tokens, output_tokens FROM cost_ledger"
        ).fetchall()
    finally:
        conn.close()
    assert len(rows) == 1
    assert rows[0][0] == "ingest_eval"
    assert rows[0][1] > 0
    assert rows[0][2] == 10000
    assert rows[0][3] == 8000


def test_eval_forwards_ai_parser_limits_to_parser(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    files = _write_files(tmp_path, ["chase_a.pdf", "citi_a.pdf"])
    captured: list[dict[str, Any]] = []

    def _capturing_parser(path, provider=None, model=None, max_text_chars=None, max_tokens=None, db_path=None, operation=None):
        captured.append(
            {
                "max_text_chars": max_text_chars,
                "max_tokens": max_tokens,
                "db_path": db_path,
                "operation": operation,
            }
        )
        return _fake_parser(path, provider, model)

    report = run_ingest_eval(
        [str(f) for f in files],
        MODELS,
        db_path=db_path,
        parser=_capturing_parser,
        ai_parser={"max_text_chars": 200000, "max_tokens": 9999},
    )
    assert len(report["evaluations"]) == 4
    assert captured
    assert all(c["max_text_chars"] == 200000 for c in captured)
    assert all(c["max_tokens"] == 9999 for c in captured)
    assert all(c["operation"] == "ingest_eval" for c in captured)
    assert all(str(c["db_path"]) == str(db_path) for c in captured)
