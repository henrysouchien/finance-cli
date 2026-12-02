"""Reviewer checklist, D1-D12 deterministic checks, verdict schema and distinctness (W4, W5, W7)."""

from __future__ import annotations

import copy
import hashlib
import json
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from finance_cli import tax_payments, tax_profile, tax_review
from finance_cli.tests._tax_review_fixtures import agency_record, synthetic_snapshots_match_the_books
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
FROZEN_NOW = datetime(2026, 4, 1, 16, 0, tzinfo=timezone.utc)
TITLE = "FreeTaxUSA\u00ae -- "
REQUIRED_AGENT_CHECKS = ["A2", "A3", "A4", "A5", "A6", "A7", "A9"]
ALL_D = [f"D{n}" for n in range(1, 13)]
ALL_A = [f"A{n}" for n in range(1, 11)]
WAIVER_PLAN = json.dumps({"if_wrong": "none", "owner": "user", "evidence_needed": "none"})
NOL_PAGE = "Net Operating Loss Carryforward Information"
PAYMENT_PAGE = "Extension and Other Tax Payments"


# ---------------------------------------------------------------------------
# Fixtures and builders
# ---------------------------------------------------------------------------


@pytest.fixture()
def conn(tmp_path: Path, monkeypatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    synthetic_snapshots_match_the_books(monkeypatch)
    monkeypatch.setattr(tax_review, "_utc_now", lambda: FROZEN_NOW)
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _conn, _year: ([], None))
    with connect(path) as db:
        tax_profile.set_fact(db, YEAR, "prep.mode", "self_prep", status="attested", source="user")
        tax_profile.set_fact(
            db,
            YEAR,
            "prep.ack",
            {"version": "v1", "acknowledged_at": "2026-03-01T00:00:00+00:00", "statement_sha256": "abc"},
            status="attested",
            source="user",
        )
        db.commit()
        yield db


def _ns(**kwargs: Any) -> Namespace:
    base = {"year": YEAR, "commit": False, "reason": None}
    base.update(kwargs)
    return Namespace(**base)


def _entry(key: str, cents: int, **extra: Any) -> dict[str, Any]:
    entry = {
        "entry_key": key,
        "kind": "amount",
        "jurisdiction": "US-FED",
        "section": "Schedule C",
        "precision": "whole_dollar",
        "amount_cents": cents,
        "status": "CONFIRMED",
        "provenance_ids": [f"calc:{key}"],
        "do_not_enter": False,
        "entry_ready": True,
    }
    entry.update(extra)
    return entry


def _payload(*, totals: list[dict[str, Any]] | None = None, entries: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    entries = entries if entries is not None else [_entry("schedule_c.line_1", 12_500_000), _entry("schedule_c.line_31", 4_000_000)]
    return {
        "entry_payload": entries,
        "do_not_enter": ["se_tax", "nol_as_deduction", "nol_carryforward"],
        "human_only": ["identity", "send"],
        "elections": [],
        "expected_totals": totals
        if totals is not None
        else [{"entry_key": "schedule_c.line_31", "amount_cents": 4_000_000, "jurisdiction": "US-FED", "precision": "whole_dollar"}],
        "snapshot": {"id": None, "sha256": "sha256:" + "0" * 64},
    }


def _freeze(conn, payload: dict[str, Any] | None = None, *, version: int = 1) -> dict[str, Any]:
    payload = payload if payload is not None else _payload()
    digest = "sha256:" + hashlib.sha256(json.dumps([payload, version], sort_keys=True).encode()).hexdigest()
    snapshot_id = f"tfs_test_{version}"
    stored = {**payload, "snapshot": {"id": snapshot_id, "sha256": digest}}
    conn.execute(
        """
        INSERT INTO tax_filing_snapshots
            (id, tax_year, version, ledger_fingerprint, profile_fingerprint, sha256, payload_json,
             markdown, tables_used_json, blockers_json, frozen)
        VALUES (?, ?, ?, 'l', 'p', ?, ?, '# md', '[]', '[]', 1)
        """,
        (snapshot_id, YEAR, version, digest, json.dumps(stored)),
    )
    conn.commit()
    return {"id": snapshot_id, "sha256": digest, "payload": stored}


def _row(key: str, cents: int | None, *, status: str = "matched", title: str = "Schedule C", **extra: Any) -> dict[str, Any]:
    row = {
        "entry_key": key,
        "page_title": TITLE + title,
        "saved_at": "2026-03-30T10:00:00Z",
        "readback_text": "" if cents is None else f"${cents / 100:,.0f}",
        "readback_value_cents": cents,
        "status": status,
        "screenshot": "shots/page.png",
        "sha256": "a" * 64,
    }
    row.update(extra)
    return row


def _base_rows() -> list[dict[str, Any]]:
    return [_row("schedule_c.line_1", 12_500_000), _row("schedule_c.line_31", 4_000_000)]


def _readback(rows: list[dict[str, Any]] | None = None, **sections: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "entries": rows if rows is not None else _base_rows(),
        "summaries": [
            {"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "screenshot": "s.png", "captured_at": "2026-03-30T11:00:00Z", "key_values": {}}
        ],
        "diagnostics": [{"page_title": TITLE + "Diagnostics", "text_sha256": "c" * 64}],
        "worksheets": [{"page_title": TITLE + "NOL Worksheet", "text_sha256": "d" * 64}],
        "printed_return": {"path": "return.pdf", "sha256": "e" * 64},
    }
    data.update(sections)
    return data


def _write(tmp_path: Path, name: str, data: Any) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(data), encoding="utf-8")
    return str(path)


def _verify(conn, tmp_path: Path, readback: dict[str, Any] | None = None, *, name: str = "readback.json") -> dict[str, Any]:
    path = _write(tmp_path, name, readback if readback is not None else _readback())
    return tax_review.handle_entry_verify(_ns(commit=True, reason="verify readback", readback=path), conn)


def _packet(conn) -> dict[str, Any]:
    return tax_review.handle_presend_packet(_ns(commit=True, reason="build packet"), conn)


def _verdict(snapshot: dict[str, Any], readback_sha: str, **overrides: Any) -> dict[str, Any]:
    not_performed = overrides.pop("not_performed", [])
    skipped = {item["check_id"] for item in not_performed}
    verdict = {
        "schema_version": 1,
        "year": YEAR,
        "snapshot_sha256": snapshot["sha256"],
        "entry_readback_sha256": readback_sha,
        "author": {"run": "sess-author", "provider": "anthropic", "model_id": "claude-author", "role": "author"},
        "reviewer": {"run": "sess-review", "provider": "openai", "model_id": "gpt-reviewer", "role": "reviewer", "skill": "tax_return_review@0.1"},
        "verdict": "GO",
        "summary_plain": "The return matches the frozen snapshot and every required check passed.",
        "checks": [
            {"id": check_id, "mode": "agent", "status": "pass", "notes": "ok", "evidence": [{"kind": "url", "ref": "https://www.irs.gov/", "as_of": "2026-03-30"}]}
            for check_id in REQUIRED_AGENT_CHECKS
            if check_id not in skipped
        ],
        "findings": [],
        "not_performed": not_performed,
        "generated_at": "2026-03-31T12:00:00Z",
    }
    verdict.update(overrides)
    return verdict


def _golden() -> dict[str, Any]:
    return _verdict({"sha256": "sha256:" + "1" * 64}, "sha256:" + "2" * 64)


def _request_review(conn) -> None:
    """`tax review plan --commit`: the review request a verdict answers (reused while one is open)."""
    try:
        tax_review.handle_review_plan(_ns(commit=True, reason="request review"), conn)
    except ValidationError as exc:
        if exc.error_code != "snapshot_required":
            raise


def _submit(conn, tmp_path: Path, verdict: dict[str, Any], *, commit: bool = True, **extra: Any) -> dict[str, Any]:
    path = _write(tmp_path, "verdict.json", verdict)
    _request_review(conn)
    return tax_review.handle_review_submit(_ns(commit=commit, reason="submit verdict" if commit else None, file=path, **extra), conn)


def _review_with(conn, tmp_path: Path, readback: dict[str, Any] | None = None, *, payload: dict[str, Any] | None = None, **verdict_overrides: Any):
    """Freeze, verify (with ``readback``), build the packet and submit a GO verdict."""
    snapshot = _freeze(conn, payload)
    readback_sha = _verify(conn, tmp_path, readback)["data"]["readback_sha256"]
    _packet(conn)
    return snapshot, readback_sha, _submit(conn, tmp_path, _verdict(snapshot, readback_sha, **verdict_overrides))


def _checks(conn) -> dict[str, dict[str, Any]]:
    return {check["id"]: check for check in tax_review.run_deterministic_checks(conn, YEAR)}


def _count(conn, table: str) -> int:
    return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])


def _error(call) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        call()
    return excinfo.value


def _set_setting(conn, key: str, value: str) -> None:
    conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))
    conn.commit()


def _override(conn, field: str, value: Any) -> None:
    conn.execute(
        "INSERT INTO tax_policy_overrides (id, policy, key, field, value_json, reason) VALUES (?, 'review_checklist', 'thresholds', ?, ?, 'test')",
        (f"tpo_{field}", field, json.dumps(value)),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Checklist and state checklist data
# ---------------------------------------------------------------------------


def test_review_checklist_declares_thresholds_d1_to_d12_and_a1_to_a10() -> None:
    data = tax_review.load_review_checklist()
    assert data["version"] == 1
    assert data["thresholds"]["yoy_pct"] == 0.25
    assert data["thresholds"]["yoy_abs_cents"] == 500_000
    assert data["thresholds"]["totals_tolerance_cents"] == 100

    deterministic = data["deterministic_checks"]
    assert [check["id"] for check in deterministic] == ALL_D
    for check in deterministic:
        assert check["mode"] == "deterministic" and check["required"] is True
        assert check["title"] and check["severity"] in {"blocker", "major"}
    assert next(check for check in deterministic if check["id"] == "D6")["severity"] == "major"

    agent = data["agent_checks"]
    assert [check["id"] for check in agent] == ALL_A
    for check in agent:
        assert check["mode"] == "agent" and isinstance(check["required"], bool)
        assert check["title"] and check["description"].strip() and check["evidence_required"].strip()
        assert check["severity"] in {"blocker", "major", "minor", "info"}
    assert tax_review.required_agent_check_ids(data) == REQUIRED_AGENT_CHECKS
    assert {a["id"] for a in agent if not a["required"]} == {"A1", "A8", "A10"}


def test_checklist_artifacts_match_the_d8_contract() -> None:
    artifacts = {item["id"]: item for item in tax_review.load_review_checklist()["required_artifacts"]}
    assert set(artifacts) == {"diagnostics", "federal_summary", "state_summary", "worksheets", "printed_return", "explainer"}
    assert artifacts["diagnostics"]["severity"] == "blocker"
    assert all(item["severity"] == "major" for name, item in artifacts.items() if name != "diagnostics")


def test_ny_state_checklist_and_unsupported_states() -> None:
    for name in ("US-NY", "NY", "us-ny"):
        data = tax_review.load_state_checklist(name)
        assert data is not None and data["jurisdiction"] == "US-NY" and data["version"] == 1
        assert [check["id"] for check in data["checks"]] == [f"NY-{n}" for n in range(1, 6)]
    checks = {check["id"]: check for check in tax_review.load_state_checklist("NY")["checks"]}
    assert "IT-201" in checks["NY-1"]["title"]
    assert "IT-214" in checks["NY-2"]["title"]
    assert "IT-215" in checks["NY-3"]["title"] and "NYC" in checks["NY-3"]["title"]
    assert all(token in checks["NY-4"]["title"] for token in ("IT-204-LL", "UBT", "MCTMT"))
    assert "payments" in checks["NY-5"]["title"].lower()
    assert tax_review.load_state_checklist("CA") is None
    assert tax_review.load_state_checklist("") is None
    assert tax_review.load_state_checklist("X") is None


def test_threshold_overrides_come_from_policy_overrides(conn) -> None:
    assert tax_review.thresholds(conn)["yoy_abs_cents"] == 500_000
    _override(conn, "yoy_abs_cents", 700_000)
    assert tax_review.thresholds(conn)["yoy_abs_cents"] == 700_000
    assert tax_review.thresholds(None)["yoy_abs_cents"] == 500_000


# ---------------------------------------------------------------------------
# Verdict schema and validation
# ---------------------------------------------------------------------------


def test_verdict_schema_is_valid_draft_2020_12_and_tracks_the_checklist() -> None:
    schema = tax_review.load_verdict_schema()
    Draft202012Validator.check_schema(schema)
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert set(schema["required"]) == {
        "schema_version", "year", "snapshot_sha256", "entry_readback_sha256", "author", "reviewer",
        "verdict", "summary_plain", "checks", "findings", "not_performed", "generated_at",
    }
    assert schema["properties"]["schema_version"] == {"const": 1}
    assert schema["properties"]["verdict"]["enum"] == ["GO", "GO_WITH_CONDITIONS", "NO_GO"]
    assert schema["$defs"]["reviewer"]["required"] == ["run", "provider", "model_id", "role", "skill"]
    assert schema["$defs"]["author"]["required"] == ["run", "provider", "model_id", "role"]

    required = tax_review.required_agent_check_ids()
    assert schema["x-required-agent-checks"] == required

    enums: list[list[str]] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            values = node.get("enum")
            if isinstance(values, list) and values and all(isinstance(v, str) and v[:1] == "A" for v in values):
                enums.append(values)
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(schema["allOf"])
    assert enums and all(values == required for values in enums)


def test_golden_verdict_validates() -> None:
    assert tax_review.validate_verdict_payload(_golden()) == []
    bare_hex = _golden()
    bare_hex["snapshot_sha256"] = "1" * 64
    bare_hex["entry_readback_sha256"] = "2" * 64
    assert tax_review.validate_verdict_payload(bare_hex) == []


BLOCKER_FINDING = {"id": "F-001", "check_id": "A3", "severity": "blocker", "title": "Unsupported deduction", "detail": "d", "recommended_action": "fix"}


def test_go_is_rejected_with_a_blocker_finding() -> None:
    verdict = _golden()
    verdict["findings"] = [BLOCKER_FINDING]
    errors = tax_review.validate_verdict_payload(verdict)
    assert errors and any("blocker" in error for error in errors)
    verdict["verdict"] = "GO_WITH_CONDITIONS"
    assert tax_review.validate_verdict_payload(verdict) == []


def test_go_is_rejected_when_a_required_check_is_not_performed() -> None:
    declared = _verdict({"sha256": "1" * 64}, "2" * 64, not_performed=[{"check_id": "A2", "reason": "transcript unavailable"}])
    errors = tax_review.validate_verdict_payload(declared)
    assert errors and any("A2" in error for error in errors)

    via_checks = _golden()
    via_checks["checks"][1]["status"] = "not_performed"
    assert any("A3" in error for error in tax_review.validate_verdict_payload(via_checks))

    missing = _golden()
    missing["checks"] = [check for check in missing["checks"] if check["id"] != "A9"]
    assert any("A9" in error for error in tax_review.validate_verdict_payload(missing))
    assert tax_review.required_not_performed(missing) == {"A9": "required check missing from the verdict"}

    # Forcing GO_WITH_CONDITIONS at best.
    for variant in (declared, via_checks, missing):
        variant["verdict"] = "GO_WITH_CONDITIONS"
        assert tax_review.validate_verdict_payload(variant) == []


def test_go_allows_not_performed_for_optional_checks() -> None:
    verdict = _golden()
    verdict["not_performed"] = [{"check_id": "A1", "reason": "no transcript on hand"}]
    assert tax_review.validate_verdict_payload(verdict) == []


def test_no_go_requires_a_blocker_finding() -> None:
    verdict = _golden()
    verdict["verdict"] = "NO_GO"
    errors = tax_review.validate_verdict_payload(verdict)
    assert errors and any("NO_GO" in error for error in errors)
    verdict["findings"] = [{**BLOCKER_FINDING, "severity": "major"}]
    assert tax_review.validate_verdict_payload(verdict)
    verdict["findings"] = [BLOCKER_FINDING]
    assert tax_review.validate_verdict_payload(verdict) == []


@pytest.mark.parametrize(
    "mutate",
    [
        lambda v: v.pop("summary_plain"),
        lambda v: v.update(schema_version=2),
        lambda v: v.update(verdict="MAYBE"),
        lambda v: v.update(snapshot_sha256="not-a-hash"),
        lambda v: v.update(year="2025"),
        lambda v: v.update(surprise=True),
        lambda v: v["author"].update(role="reviewer"),
        lambda v: v["reviewer"].pop("skill"),
        lambda v: v["checks"][0].update(status="maybe"),
        lambda v: v["checks"][0].update(mode="magic"),
        lambda v: v["checks"][0].update(id="Z9"),
        lambda v: v.update(findings=[{"id": "F", "check_id": "A3", "severity": "fatal", "title": "t"}]),
        lambda v: v.update(not_performed=[{"check_id": "A1"}]),
        lambda v: v["checks"][0].update(evidence=[{"kind": "carrier-pigeon", "ref": "x"}]),
    ],
)
def test_schema_rejects_malformed_verdicts(mutate) -> None:
    verdict = copy.deepcopy(_golden())
    mutate(verdict)
    assert tax_review.validate_verdict_payload(verdict)


def test_summary_is_limited_to_120_words_and_non_objects_are_rejected() -> None:
    verdict = _golden()
    verdict["summary_plain"] = " ".join(["word"] * 121)
    assert any("120" in error for error in tax_review.validate_verdict_payload(verdict))
    verdict["summary_plain"] = " ".join(["word"] * 120)
    assert tax_review.validate_verdict_payload(verdict) == []
    assert tax_review.validate_verdict_payload("nope")
    assert tax_review.validate_verdict_payload(["nope"])


# ---------------------------------------------------------------------------
# tax review submit: recompute, attach, items
# ---------------------------------------------------------------------------


def test_submit_recomputes_deterministic_checks_and_ignores_the_files_claims(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    rows = [*_base_rows(), _row("payment.software_extension", 250_000, title=PAYMENT_PAGE)]
    readback_sha = _verify(conn, tmp_path, _readback(rows))["data"]["readback_sha256"]
    _packet(conn)
    verdict = _verdict(snapshot, readback_sha)
    verdict["checks"] += [
        {"id": "D4", "mode": "deterministic", "status": "pass", "notes": "trust me"},
        {"id": "D1", "mode": "deterministic", "status": "pass", "notes": "trust me too"},
    ]
    result = _submit(conn, tmp_path, verdict)
    assert "D4" in result["data"]["deterministic_failures"]

    stored = conn.execute("SELECT * FROM tax_reviews").fetchone()
    report = json.loads(stored["report_json"])
    deterministic = [check for check in report["checks"] if check["mode"] == "deterministic"]
    assert [check["id"] for check in deterministic] == ALL_D  # exactly one entry each, from the CLI
    d4 = next(check for check in deterministic if check["id"] == "D4")
    assert d4["status"] == "fail" and d4["notes"] != "trust me" and d4["blocking"] is True
    assert d4["evidence"][0]["ref"] == f"tax_payments:{YEAR}"
    assert next(check for check in deterministic if check["id"] == "D1")["status"] == "pass"
    assert [check["id"] for check in report["checks"] if check["mode"] == "agent"] == REQUIRED_AGENT_CHECKS
    assert stored["report_sha256"] == tax_review._fingerprint(report)
    assert stored["verdict"] == "GO" and stored["state"] == "OPEN_ITEMS"
    assert (stored["author_provider"], stored["author_model"]) == ("anthropic", "claude-author")
    assert (stored["reviewer_provider"], stored["reviewer_model"]) == ("openai", "gpt-reviewer")

    items = conn.execute("SELECT check_id, severity, source, kind, status, review_id FROM tax_review_items WHERE check_id = 'D4'").fetchall()
    assert [tuple(item) for item in items] == [("D4", "blocker", "reviewer", "finding", "open", stored["id"])]


def test_submit_previews_by_default_and_writes_nothing(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    _request_review(conn)
    batches = _count(conn, "ledger_batches")
    result = tax_review.handle_review_submit(_ns(file=_write(tmp_path, "verdict.json", _verdict(snapshot, readback_sha))), conn)
    data = result["data"]
    assert data["dry_run"] is True and data["batch_id"] is None and data["side_effects"] == []
    assert data["verdict"] == "GO" and data["target_state"] == "REVIEWED"
    assert [check["id"] for check in data["checks"]] == ALL_D
    assert "This verdict answers review request trv_" in result["cli_report"]
    assert [row["state"] for row in conn.execute("SELECT state FROM tax_reviews")] == ["REVIEW_REQUESTED"] and _count(conn, "tax_review_items") == 0
    assert _count(conn, "ledger_batches") == batches


def test_submit_without_file_is_an_empty_preview(conn) -> None:
    result = tax_review.handle_review_submit(_ns(command_name="tax.review.submit"), conn)
    assert result["data"]["next"] == "finance_cli tax review submit --year 2025 --file <verdict.json> --commit"
    assert "--file <verdict.json> --commit --reason <reason>" in result["cli_report"]
    assert result["data"]["would_change"] == 0 and result["data"]["side_effects"] == []


def test_submit_rejects_invalid_files_and_stale_hashes(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]

    assert not (tmp_path / "nope.json").exists()
    assert _error(lambda: tax_review.handle_review_submit(_ns(file=str(tmp_path / "nope.json")), conn)).error_code == "invalid_verdict_file"
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    assert _error(lambda: tax_review.handle_review_submit(_ns(file=str(bad)), conn)).error_code == "invalid_verdict_file"

    # A verdict answers the open review request for the current snapshot: none yet, so run `tax review plan` first.
    path = _write(tmp_path, "verdict.json", _verdict(snapshot, readback_sha))
    err = _error(lambda: tax_review.handle_review_submit(_ns(file=path), conn))
    assert err.error_code == "no_review_request" and err.next_steps[0].startswith("finance_cli tax review plan --year 2025 --author-run <author run id>")

    invalid = _verdict(snapshot, readback_sha, verdict="NO_GO")
    err = _error(lambda: _submit(conn, tmp_path, invalid, commit=False))
    assert err.error_code == "invalid_verdict" and err.context["errors"]

    wrong_year = _verdict(snapshot, readback_sha, year=2024)
    assert _error(lambda: _submit(conn, tmp_path, wrong_year, commit=False)).error_code == "verdict_year_mismatch"

    other_snapshot = _verdict({"sha256": "sha256:" + "9" * 64}, readback_sha)
    assert _error(lambda: _submit(conn, tmp_path, other_snapshot, commit=False)).error_code == "snapshot_mismatch"

    other_readback = _verdict(snapshot, "sha256:" + "8" * 64)
    assert _error(lambda: _submit(conn, tmp_path, other_readback, commit=False)).error_code == "readback_mismatch"
    assert _error(lambda: _submit(conn, tmp_path, _verdict(snapshot, readback_sha), distinctness="bogus", commit=False)).error_code == "invalid_distinctness"
    assert [row["state"] for row in conn.execute("SELECT state FROM tax_reviews")] == ["REVIEW_REQUESTED"]


def test_not_performed_required_check_opens_a_blocker_item_and_blocks_g1(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    verdict = _verdict(
        snapshot,
        readback_sha,
        verdict="GO_WITH_CONDITIONS",
        not_performed=[{"check_id": "A2", "reason": "transcript unavailable"}],
    )
    verdict["checks"] = [check for check in verdict["checks"] if check["id"] != "A3"]  # silently omitted
    result = _submit(conn, tmp_path, verdict)
    opened = {item["check_id"]: item for item in result["data"]["items_opened"]}
    assert {"A2", "A3"} <= set(opened) and all(opened[c]["severity"] == "blocker" for c in ("A2", "A3"))
    summaries = {row["check_id"]: row["summary"] for row in conn.execute("SELECT check_id, summary FROM tax_review_items").fetchall()}
    assert summaries["A2"] == "Required check A2 was not performed: transcript unavailable"
    assert summaries["A3"] == "Required check A3 was not performed: required check missing from the verdict"
    status = tax_review.gate_status(conn, YEAR)
    assert status["verdict"] == "GO_WITH_CONDITIONS"
    assert status["conditions"]["G1"] is False and status["can_hand_off"] is False


def test_findings_become_reviewer_items_with_evidence_and_are_idempotent(conn, tmp_path: Path) -> None:
    finding = {
        "id": "F-007",
        "check_id": "A4",
        "severity": "major",
        "title": "Mixed-use line departs from ruling",
        "detail": "Line 18 claims 100%.",
        "affects": [{"form": "Schedule C", "line": "18"}],
        "evidence": [{"kind": "db_row", "ref": "rulings:r1"}],
        "recommended_action": "fix",
        "amount_cents": 12_345,
    }
    snapshot, readback_sha, first = _review_with(conn, tmp_path, findings=[finding])
    item = conn.execute("SELECT * FROM tax_review_items WHERE check_id = 'A4'").fetchone()
    assert (item["severity"], item["source"], item["summary"], item["status"]) == ("major", "reviewer", finding["title"], "open")
    evidence = json.loads(item["evidence_json"])
    assert evidence[0] == {"kind": "db_row", "ref": "rulings:r1"}
    assert evidence[-1]["finding_id"] == "F-007" and evidence[-1]["amount_cents"] == 12_345
    assert first["data"]["state"] == "OPEN_ITEMS"  # a major item is open

    again = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, findings=[finding]))
    assert [entry["deduped"] for entry in again["data"]["items_opened"]] == [True]
    assert conn.execute("SELECT COUNT(*) FROM tax_review_items WHERE check_id = 'A4'").fetchone()[0] == 1
    # the re-submission reused no REVIEW_REQUESTED row, so it is a second review of the same snapshot
    assert _count(conn, "tax_reviews") == 2


def test_review_plan_work_order_lists_state_checklist_for_ny_and_not_supported_otherwise(conn) -> None:
    _freeze(conn)
    tax_profile.set_fact(conn, YEAR, "identity.state", "NY", status="asserted", source="user")
    conn.commit()
    order = tax_review.handle_review_plan(_ns(), conn)["data"]["work_order"]
    a5 = next(check for check in order["agent_checks"] if check["id"] == "A5")
    assert a5["inputs"]["state_checklist"]["checks"] == [f"NY-{n}" for n in range(1, 6)]
    assert a5["inputs"]["state_checklist"]["jurisdiction"] == "US-NY"
    assert order["required_agent_checks"] == REQUIRED_AGENT_CHECKS
    assert order["sampling"]["seed"] == int(tax_review._norm_sha(order["snapshot"]["sha256"])[:8], 16)

    tax_profile.set_fact(conn, YEAR, "identity.state", "CA", status="asserted", source="user")
    conn.commit()
    order = tax_review.handle_review_plan(_ns(), conn)["data"]["work_order"]
    a5 = next(check for check in order["agent_checks"] if check["id"] == "A5")
    assert a5["inputs"]["state_checklist"] == {"jurisdiction": "CA", "status": "not_supported"}
    assert "the CA state return (no CA state checklist ships; no product check reviews it)" in order["outside_deterministic_checks"]
    assert "credits and eligibility for them (e.g. the earned income credit)" in order["outside_deterministic_checks"]


def test_review_plan_work_order_shows_taxpayer_answers_as_statements_not_verification(conn) -> None:
    from finance_cli import tax_intake

    _freeze(conn)  # Schedule C net profit $40,000: the earned income credit questions apply
    tax_intake.answer_questions(
        conn,
        YEAR,
        [
            {"fact_key": "identity.filing_status", "value": "single"},
            {"fact_key": "credits.date_of_birth", "value": "1990-04-02", "status": "attested"},
            {"fact_key": "prior_year.carryovers", "value": ["none"], "status": "attested"},
        ],
        commit=True,
        reason="intake",
    )
    result = tax_review.handle_review_plan(_ns(), conn)
    order = result["data"]["work_order"]
    inputs = {check["id"]: check["inputs"].get("taxpayer_answers") for check in order["agent_checks"]}
    assert {"identity.filing_status", "credits.date_of_birth", "credits.investment_income_cents"} <= set(inputs["A2"])
    assert {"identity.prior_year_folder", "prior_year.return_filed", "prior_year.carryovers"} <= set(inputs["A6"])
    assert "business.naics" in inputs["A8"]
    assert inputs["A3"] is None
    rows = {row["fact_key"]: row for row in order["taxpayer_answers"]["facts"]}
    assert (rows["credits.date_of_birth"]["status"], rows["credits.date_of_birth"]["given_by"], rows["credits.date_of_birth"]["verified"]) == ("attested", "user", False)
    assert rows["prior_year.carryovers"]["value"] == ["none"]
    report = result["cli_report"]
    assert "Taxpayer answers (statements, not verification):" in report
    assert "it is not verification" in report
    assert '  A2 credits.date_of_birth = "1990-04-02" (age 35 on 2025-12-31); attested by user at ' in report
    assert '  A6 prior_year.carryovers = ["none"]; attested by user at ' in report
    assert "  A6 prior_year.return_filed: not answered; ask: finance_cli tax intake next --year 2025 --section prior_year" in report


def test_review_plan_says_whether_the_credit_questions_were_asked_and_why(conn) -> None:
    def a2_screen() -> tuple[dict[str, Any], str]:
        result = tax_review.handle_review_plan(_ns(), conn)
        a2 = next(check for check in result["data"]["work_order"]["agent_checks"] if check["id"] == "A2")
        assert a2["inputs"]["earned_income_credit_screen"] == result["data"]["work_order"]["taxpayer_answers"]["earned_income_credit_screen"]
        return a2["inputs"]["earned_income_credit_screen"], result["cli_report"]

    # No frozen snapshot: not asked, and the credits section never appears.
    screen, report = a2_screen()
    assert (screen["asked"], screen["reason"], screen["frozen_snapshot_id"]) == (False, "neither", None)
    assert "  A2 earned income credit questions: not asked (reason: neither): no earned income credit entry and no Schedule C line 31 (no frozen snapshot yet)." in report
    assert not [row for row in tax_review.handle_review_plan(_ns(), conn)["data"]["work_order"]["taxpayer_answers"]["facts"] if row["fact_key"].startswith("credits.")]

    _freeze(conn)  # line 31 $40,000, no AGI captured
    screen, report = a2_screen()
    assert (screen["asked"], screen["reason"], screen["line_31_cents"]) == (True, "profit_and_agi_under_ceiling", 4_000_000)
    assert (screen["agi_cents"], screen["agi_source"], screen["screened_cents"], screen["screened_as"]) == (None, None, 4_000_000, "line_31_proxy")
    assert (
        "  A2 earned income credit questions: asked (reason: profit_and_agi_under_ceiling): Schedule C line 31 is $40,000.00 (above $0); "
        "no AGI is read back yet, and the screening proxy for AGI (line 31) is $40,000.00, under the $75,000.00 screening ceiling. "
        "0 of 10 answered; ask: finance_cli tax intake next --year 2025 --section credits"
    ) in report

    _freeze(conn, _payload(entries=[_entry("schedule_c.line_31", 9_000_000), _entry("election.eic.claim", 0, kind="election", choice="yes")]), version=2)
    screen, report = a2_screen()
    assert (screen["asked"], screen["reason"], screen["credit_entry_keys"]) == (True, "eic_entry_found", ["election.eic.claim"])
    assert "  A2 earned income credit questions: asked (reason: eic_entry_found): the return names earned income credit entries (election.eic.claim)." in report

    _freeze(conn, _payload(entries=[_entry("schedule_c.line_31", 9_000_000)]), version=3)
    screen, report = a2_screen()
    assert (screen["asked"], screen["reason"]) == (False, "neither")
    assert "(line 31) is $90,000.00, at or above the $75,000.00 screening ceiling" in screen["basis"]


CREDIT_ANSWERS = [
    ("credits.date_of_birth", "1991-05-02"),
    ("credits.claimable_as_dependent", False),
    ("credits.qualifying_child_of_another", False),
    ("credits.taxpayer_id", "ssn_valid_for_work"),
    ("credits.months_main_home_in_us", 12),
    ("credits.us_citizen_or_resident_all_year", True),
    ("credits.foreign_earned_income_exclusion", False),
    ("credits.eic_qualifying_children", 0),
    ("credits.investment_income_cents", 0),
    ("credits.prior_credit_disallowed", "no"),
]


def test_review_plan_uses_readback_agi_and_reports_answered_credit_questions(conn, tmp_path: Path) -> None:
    from finance_cli import tax_intake

    _freeze(conn)  # line 31 $40,000
    readback = _readback()
    readback["summaries"][0]["key_values"] = {"Adjusted gross income": "37,174", "Earned income credit": "0"}
    _verify(conn, tmp_path, readback)

    def a2_line() -> tuple[dict[str, Any], str]:
        result = tax_review.handle_review_plan(_ns(), conn)
        screen = result["data"]["work_order"]["taxpayer_answers"]["earned_income_credit_screen"]
        [line] = [line for line in result["cli_report"].splitlines() if "earned income credit questions:" in line]
        return screen, line

    screen, line = a2_line()
    # The Federal Tax Summary's "Adjusted gross income" is the recorded AGI; line 31 is no longer the proxy.
    assert (screen["agi_cents"], screen["agi_source"], screen["screened_as"]) == (3_717_400, "readback", "readback_agi")
    assert "Schedule C line 31 is $40,000.00 (above $0); AGI read back from the software is $37,174.00, under the $75,000.00 screening ceiling." in line
    assert "proxy" not in line
    assert line.endswith("0 of 10 answered; ask: finance_cli tax intake next --year 2025 --section credits")

    facts = [{"fact_key": key, "value": value, "status": "attested"} for key, value in CREDIT_ANSWERS]
    assert tax_intake.answer_questions(conn, YEAR, facts, commit=True, reason="taxpayer answers")["rejected"] == []
    screen, line = a2_line()
    assert (screen["questions_applicable"], screen["questions_answered"], screen["questions_attested"], screen["section_command"]) == (10, 10, 10, None)
    assert line.endswith("All 10 answered (attested).")
    assert "ask:" not in line

    unknown = {"fact_key": "credits.investment_income_cents", "value": None, "status": "unknown"}
    assert tax_intake.answer_questions(conn, YEAR, [unknown], commit=True, reason="taxpayer unsure")["rejected"] == []
    _screen, line = a2_line()
    assert line.endswith("All 10 answered (9 attested).")


def test_review_plan_a6_shows_the_imported_prior_return_without_a_preparer_path(conn) -> None:
    def a6() -> tuple[dict[str, Any], str]:
        result = tax_review.handle_review_plan(_ns(), conn)
        check = next(item for item in result["data"]["work_order"]["agent_checks"] if item["id"] == "A6")
        assert check["inputs"]["prior_return"] == result["data"]["work_order"]["prior_return"]
        return check["inputs"]["prior_return"], result["cli_report"]

    _freeze(conn)
    prior, report = a6()
    assert (prior["imported"], prior["prior_year"], prior["prepared_year"], prior["carryforwards"]) == (False, 2024, 2025, [])
    assert "  TY2024 return (feeds TY2025): not imported; import: finance_cli tax prior-year import --year 2024 --from-json <extraction.json> --commit --reason <reason>" in report

    sha = "f" * 64
    conn.execute(
        "INSERT INTO tax_prior_returns (id, tax_year, form_set_json, filing_status, agi_cents, source_pdf_sha256, extraction_json, standard_or_itemized, confirmed_by_user)"
        " VALUES ('tprior_1', 2024, '[\"1040\", \"Schedule C\", \"Schedule SE\"]', 'single', 4123400, ?, '{}', 'standard', 1)",
        (sha,),
    )
    conn.execute(
        "INSERT INTO carryforwards (id, from_tax_year, to_tax_year, item, jurisdiction, amount_cents, evidence_class, derivation_json, source_pdf_sha256, page_cite, confirmed)"
        " VALUES ('tcf_1', 2024, 2025, 'capital_loss_lt', 'US-FED', 120000, 'SRC', '{\"_prior_year_import_id\": \"tprior_1\"}', ?, 'PDF p9: Schedule D line 15', 1)",
        (sha,),
    )
    conn.execute(
        "INSERT INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic, producer) VALUES ('art_prior', ?, 'artifacts/ff/prior.pdf', 'return-2024.pdf', 10, 'pdf', 'user')",
        (sha,),
    )
    conn.commit()
    prior, report = a6()
    assert (prior["imported"], prior["prior_return_id"], prior["form_set"], prior["source_pdf_sha256"]) == (True, "tprior_1", ["1040", "Schedule C", "Schedule SE"], sha)
    assert [artifact["id"] for artifact in prior["artifacts"]] == ["art_prior"]
    assert [(item["item"], item["amount_cents"], item["origin"], item["entry_ready"]) for item in prior["carryforwards"]] == [("capital_loss_lt", 120000, "imported", True)]
    assert "agi_cents" not in json.dumps(prior) and "41,234" not in report and "artifacts/ff" not in json.dumps(prior)
    assert "  TY2024 return (feeds TY2025): imported " in report
    assert "forms 1040, Schedule C, Schedule SE; filing status single; standard; confirmed by the user" in report
    assert f"source PDF sha256 {sha}; indexed artifact(s): art_prior (return-2024.pdf); open: finance_cli agent artifact show --sha256 {sha}" in report
    assert "    capital_loss_lt US-FED from TY2024: $1,200.00 (SRC, confirmed, entry-ready, imported; cite PDF p9: Schedule D line 15; id tcf_1)" in report


def test_sample_rows_show_a_linked_receipt_and_that_a_claimed_one_is_not_linked(conn) -> None:
    conn.execute(
        "INSERT INTO transactions (id, date, description, amount_cents, source) VALUES ('txn_zqx', '2025-03-20', 'ZQX HOLDINGS 88213', -7319, 'manual')"
    )
    conn.execute("INSERT INTO ledger_batches (id, op, reason, plan_hash) VALUES ('batch_zqx', 'txn.categorize', 'drafting supplies, receipt on file', 'h')")
    conn.execute("INSERT INTO ledger_batch_rows (id, batch_id, table_name, row_pk, seq) VALUES ('batch_zqx:0', 'batch_zqx', 'transactions', 'txn_zqx', 0)")
    conn.commit()
    sample = {"row_id": "txn_zqx", "line": "schedule_c.line_22", "deductible_cents": 7319}
    row = tax_review._row_evidence(conn, sample)
    assert row["evidence_linked"] == "none" and row["evidence"] == []
    assert row["receipt_linked"] == "no receipt linked in the product (a receipt may still exist)" and row["receipts"] == []
    assert [item["reason"] for item in row["categorization_reasons"]] == ["drafting supplies, receipt on file"]

    conn.execute(
        "INSERT INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic) "
        "VALUES ('artifact_zqx', ?, 'uploads/artifacts/zqx.pdf', 'zqx.pdf', 10, 'application/pdf')",
        ("a" * 64,),
    )
    conn.execute("INSERT INTO transaction_evidence (id, transaction_id, artifact_id) VALUES ('txev_zqx', 'txn_zqx', 'artifact_zqx')")
    conn.commit()
    row = tax_review._row_evidence(conn, sample)
    assert row["receipt_linked"] == "receipt linked artifact_zqx"
    assert [(item["kind"], item["name"]) for item in row["receipts"]] == [("receipt", "zqx.pdf")]


# ---------------------------------------------------------------------------
# Seeded defects fail D2 / D4 / D5 and block the gate
# ---------------------------------------------------------------------------


def _blocks_gate(conn, check_id: str, gate: str) -> dict[str, Any]:
    checks = _checks(conn)
    assert checks[check_id]["status"] == "fail" and checks[check_id]["blocking"] is True
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"][gate] is False and status["can_hand_off"] is False
    assert any(blocker["code"] == check_id and blocker["gate"] == gate for blocker in status["blockers"])
    return checks[check_id]


def test_clean_baseline_has_no_blocking_checks(conn, tmp_path: Path) -> None:
    _review_with(conn, tmp_path)
    checks = _checks(conn)
    assert {cid: check["status"] for cid, check in checks.items()} == {
        **{cid: "pass" for cid in ALL_D},
        "D6": "not_applicable",
    }
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True


def test_nol_entered_as_current_year_deduction_fails_d2_and_blocks_the_gate(conn, tmp_path: Path) -> None:
    rows = [*_base_rows(), _row("nol_carryforward", 800_000, title=NOL_PAGE)]
    _, _, submitted = _review_with(conn, tmp_path, _readback(rows))
    d2 = _blocks_gate(conn, "D2", "G4")
    assert any("do_not_enter violation: nol_carryforward" in finding["summary"] for finding in d2["findings"])
    assert any(item["check_id"] == "D2" for item in submitted["data"]["items_opened"])


def test_nol_value_under_an_unlisted_key_on_the_nol_screen_is_still_a_violation(conn, tmp_path: Path) -> None:
    rows = [*_base_rows(), _row("nol.typed.by.worker", 500_000, title=NOL_PAGE)]
    _review_with(conn, tmp_path, _readback(rows))
    d2 = _blocks_gate(conn, "D2", "G4")
    assert any("nol.typed.by.worker" in finding["summary"] and "do_not_enter violation" in finding["summary"] for finding in d2["findings"])


def test_unverified_extension_payment_fails_d4_and_g3_payment_seeded_defect(conn, tmp_path: Path) -> None:
    tax_payments.handle_payments_add(
        _ns(amount_cents=250_000, paid_on="2025-04-15", kind="extension", origin="software_prefill", commit=True, reason="software prefill"), conn
    )
    rows = [*_base_rows(), _row("payment.software_extension", 250_000, title=PAYMENT_PAGE)]
    _, _, submitted = _review_with(conn, tmp_path, _readback(rows))
    d4 = _blocks_gate(conn, "D4", "G3")
    assert "software_prefill_unverified" in d4["findings"][0]["summary"]
    assert any(item["check_id"] == "D4" for item in submitted["data"]["items_opened"])


def test_duplicate_expense_group_fails_d5_and_blocks_the_gate(conn, tmp_path: Path) -> None:
    rows = [
        *_base_rows(),
        _row("schedule_c.other_expenses.1", 120_000, title="Business Expenses", readback_text="Software subscriptions"),
        _row("schedule_c.other_expenses.2", 120_000, title="Business Expenses", readback_text="Software subscriptions"),
    ]
    _review_with(conn, tmp_path, _readback(rows))
    d5 = _blocks_gate(conn, "D5", "G5")
    assert any("Duplicate Schedule C expense group" in finding["summary"] for finding in d5["findings"])
    # the same defect is also an unexplained delta for entry verify (extra rows)
    assert _checks(conn)["D2"]["status"] == "fail"


def test_distinct_expense_rows_are_not_a_duplicate_group(conn, tmp_path: Path) -> None:
    rows = [
        *_base_rows(),
        _row("schedule_c.line_27b.a", 120_000, title="Business Expenses", readback_text="Software subscriptions", status="human_entered"),
        _row("schedule_c.line_27b.b", 120_000, title="Business Expenses", readback_text="Office supplies", status="human_entered"),
    ]
    _freeze(conn)
    _verify(conn, tmp_path, _readback(rows))
    assert _checks(conn)["D5"]["status"] == "pass"


def test_readiness_blockers_fail_d5_and_unevaluable_readiness_fails_closed(conn, tmp_path: Path, monkeypatch) -> None:
    _freeze(conn)
    _verify(conn, tmp_path)
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _c, _y: ([{"id": "ledger:null_use_type", "kind": "null_use_type"}], None))
    d5 = _checks(conn)["D5"]
    assert d5["status"] == "fail" and "ledger:null_use_type" in d5["findings"][0]["summary"]
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _c, _y: ([], "RuntimeError: boom"))
    assert _checks(conn)["D5"]["status"] == "fail"


def test_changed_entry_amount_is_a_d2_mismatch_and_dollar_rounding_is_not(conn, tmp_path: Path) -> None:
    _freeze(conn)
    rows = [_row("schedule_c.line_1", 12_600_000), _row("schedule_c.line_31", 4_000_049)]  # +$1,000 vs +49 cents
    result = _verify(conn, tmp_path, _readback(rows))["data"]["result"]
    assert [item["entry_key"] for item in result["mismatched"]] == ["schedule_c.line_1"]
    assert result["ready"] is False
    d2 = _checks(conn)["D2"]
    assert d2["status"] == "fail" and "schedule_c.line_1 mismatched" in d2["findings"][0]["summary"]


def test_d1_fails_when_the_readback_was_verified_against_an_older_snapshot(conn, tmp_path: Path) -> None:
    _freeze(conn)
    _verify(conn, tmp_path)
    assert _checks(conn)["D1"]["status"] == "pass"
    _freeze(conn, _payload(entries=[_entry("schedule_c.line_1", 13_000_000), _entry("schedule_c.line_31", 4_000_000)]), version=2)
    assert _checks(conn)["D1"]["status"] == "fail"


# ---------------------------------------------------------------------------
# D3 totals, D6 year-over-year, D7 deadline, D8 packet
# ---------------------------------------------------------------------------


def _agi_payload() -> dict[str, Any]:
    return _payload(totals=[{"entry_key": "agi", "amount_cents": 9_000_000, "jurisdiction": "US-FED", "precision": "whole_dollar"}])


def _agi_readback(value: int | None) -> dict[str, Any]:
    summaries = [{"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "key_values": {} if value is None else {"agi": value}}]
    return _readback(summaries=summaries)


@pytest.mark.parametrize(("software", "ok"), [(9_000_000, True), (9_000_100, True), (9_000_300, False), (8_999_700, False)])
def test_d3_totals_within_tolerance_pass_and_beyond_fail(conn, tmp_path: Path, software: int, ok: bool) -> None:
    _freeze(conn, _agi_payload())
    _verify(conn, tmp_path, _agi_readback(software))
    d3 = _checks(conn)["D3"]
    assert (d3["status"] == "pass") is ok
    if not ok:
        assert "agi differs from expected" in d3["findings"][0]["summary"]
        assert tax_review.gate_status(conn, YEAR)["conditions"]["G4"] is False


def test_d3_tolerance_comes_from_overrides_and_uncaptured_totals_fail(conn, tmp_path: Path) -> None:
    _override(conn, "totals_tolerance_cents", 500)
    _freeze(conn, _agi_payload())
    _verify(conn, tmp_path, _agi_readback(9_000_300))
    assert _checks(conn)["D3"]["status"] == "pass"
    _verify(conn, tmp_path, _agi_readback(None), name="no_total.json")
    d3 = _checks(conn)["D3"]
    assert d3["status"] == "fail" and "not captured" in d3["findings"][0]["summary"]


def test_d3_not_applicable_without_expected_totals(conn, tmp_path: Path) -> None:
    _freeze(conn, _payload(totals=[]))
    _verify(conn, tmp_path)
    assert _checks(conn)["D3"]["status"] == "not_applicable"


def _prior_return(conn, *, schedule_c_net: int, agi: int = 5_000_000) -> None:
    conn.execute(
        """
        INSERT INTO tax_prior_returns
            (id, tax_year, form_set_json, filing_status, agi_cents, schedule_c_net_cents, source_pdf_sha256, extraction_json)
        VALUES ('tprior_1', ?, '[]', 'single', ?, ?, ?, '{}')
        """,
        (YEAR - 1, agi, schedule_c_net, "a" * 64),
    )
    conn.commit()


@pytest.mark.parametrize(
    ("prior", "flagged"),
    [
        (1_000_000, True),  # current 4,000,000: +300%
        (3_800_000, False),  # +$2,000 is under the absolute threshold
        (3_200_000, False),  # +$8,000 but exactly +25%, which is not above the threshold
        (3_000_000, True),  # +$10,000 and +33%
        (20_000_000, True),  # -$160,000 and -80%
        (0, True),  # prior year was zero: any change beyond the absolute threshold is flagged
    ],
)
def test_d6_flags_lines_beyond_both_thresholds(conn, tmp_path: Path, prior: int, flagged: bool) -> None:
    _prior_return(conn, schedule_c_net=prior)
    _freeze(conn)
    _verify(conn, tmp_path)
    d6 = _checks(conn)["D6"]
    assert (d6["status"] == "fail") is flagged
    if flagged:
        assert d6["blocking"] is False and d6["findings"][0]["severity"] == "major"
        assert "Schedule C net profit changed" in d6["findings"][0]["summary"]


def test_d6_is_not_applicable_without_a_prior_return_and_overridable(conn, tmp_path: Path) -> None:
    _freeze(conn)
    _verify(conn, tmp_path)
    assert _checks(conn)["D6"]["status"] == "not_applicable"
    _prior_return(conn, schedule_c_net=1_000_000)
    assert _checks(conn)["D6"]["status"] == "fail"
    _override(conn, "yoy_abs_cents", 5_000_000)
    assert _checks(conn)["D6"]["status"] == "pass"


def test_d6_needs_an_explanation_item_but_never_blocks_the_gate(conn, tmp_path: Path) -> None:
    _prior_return(conn, schedule_c_net=1_000_000)
    _, _, submitted = _review_with(conn, tmp_path)
    d6_items = [item for item in submitted["data"]["items_opened"] if item["check_id"] == "D6"]
    assert len(d6_items) == 1 and d6_items[0]["severity"] == "major"
    assert _checks(conn)["D6"]["status"] == "fail"
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is True  # major findings do not gate hand-off

    result = tax_review.handle_review_disposition(
        _ns(item_id=d6_items[0]["id"], action="waive", rationale="One-time large client; documented", commit=True, reason="explain YoY"), conn
    )
    assert result["data"]["status"] == "waived"
    d6 = _checks(conn)["D6"]
    assert d6["status"] == "fail" and d6["waived"] is True and d6["findings"][0]["waived"] is True


def test_a_d6_variance_is_explained_with_the_users_words_not_waived(conn, tmp_path: Path) -> None:
    _prior_return(conn, schedule_c_net=1_000_000)
    _, _, submitted = _review_with(conn, tmp_path)
    [item] = [entry for entry in submitted["data"]["items_opened"] if entry["check_id"] == "D6"]
    [listed] = [entry for entry in tax_review.gate_status(conn, YEAR)["non_blocking"] if entry["item_id"] == item["id"]]
    assert listed["resolution"].startswith("Explain or correct:") and "--action answered" in listed["resolution"]
    assert listed["next_steps"][0].startswith(f"finance_cli tax review disposition --item {item['id']} --action answered --evidence-ref ")
    assert listed["next_steps"][1].startswith(f"finance_cli tax review disposition --item {item['id']} --action waive --by user")

    missing_ref = lambda: tax_review.handle_review_disposition(  # noqa: E731
        _ns(item_id=item["id"], action="answered", rationale="first business year", commit=True, reason="explain"), conn
    )
    with pytest.raises(ValidationError) as excinfo:
        missing_ref()
    assert excinfo.value.error_code == "evidence_ref_required" and "the user's explanation" in excinfo.value.user_message
    result = tax_review.handle_review_disposition(
        _ns(item_id=item["id"], action="answered", evidence_ref="msg_123",
            rationale="2025 was my first year of self-employment; 2024 was wages only", commit=True, reason="user explained the change"),
        conn,
    )
    assert result["data"]["status"] == "answered"
    d6 = _checks(conn)["D6"]
    assert d6["status"] == "fail" and d6["waived"] is True
    # Shown as answered (not waived), with the user's explanation quoted wherever waivers are.
    words = '"2025 was my first year of self-employment; 2024 was wages only" (said in msg_123)'
    plan_report = tax_review.handle_review_plan(_ns(), conn)["cli_report"]
    assert "(answered)" in plan_report and "(waived)" not in plan_report
    assert words in tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert words in tax_review.handle_presend_packet(_ns(), conn)["cli_report"]


def test_a_blocker_finding_cannot_be_answered_instead_of_fixed_or_waived(conn, tmp_path: Path) -> None:
    blocker = {"id": "F-001", "check_id": "A3", "severity": "blocker", "title": "Receipt missing", "recommended_action": "answer"}
    _, _, submitted = _review_with(conn, tmp_path, verdict="NO_GO", findings=[blocker])
    item_id = submitted["data"]["items_opened"][0]["id"]
    with pytest.raises(ValidationError) as excinfo:
        tax_review.handle_review_disposition(
            _ns(item_id=item_id, action="answered", evidence_ref="msg_1", rationale="x", commit=True, reason="x"), conn
        )
    assert excinfo.value.error_code == "answered_only_for_user_question"


def _wages_only_prior(conn, *, agi: int, total_income: int | None) -> None:
    conn.execute(
        """
        INSERT INTO tax_prior_returns
            (id, tax_year, form_set_json, filing_status, agi_cents, total_income_cents, schedule_c_net_cents, source_pdf_sha256, extraction_json)
        VALUES ('tprior_w2', ?, '["1040"]', 'single', ?, ?, NULL, ?, '{}')
        """,
        (YEAR - 1, agi, total_income, "a" * 64),
    )
    conn.commit()


def test_d6_compares_agi_and_total_income_from_the_readback_against_a_wages_only_prior_return(conn, tmp_path: Path) -> None:
    _wages_only_prior(conn, agi=5_000_000, total_income=5_500_000)
    _freeze(conn)
    labelled = {"Adjusted gross income": "$70,000", "Total income": "$58,000"}
    _verify(conn, tmp_path, _readback(summaries=[{"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "key_values": labelled}]))
    d6 = _checks(conn)["D6"]
    assert d6["status"] == "fail" and d6["yoy_compared"] == 2
    assert [finding["summary"] for finding in d6["findings"]] == ["D6: Adjusted gross income changed 40.0% year over year (needs an explanation)"]
    lines = {line["label"]: line for line in d6["yoy_lines"]}
    assert lines["Adjusted gross income"]["status"] == "compared" and lines["Adjusted gross income"]["exceeds_thresholds"] is True
    assert lines["Total income"]["status"] == "compared" and lines["Total income"]["exceeds_thresholds"] is False
    assert lines["Schedule C net profit"] == {
        "label": "Schedule C net profit", "status": "not_compared", "reason": f"the {YEAR - 1} prior-year return has no Schedule C net profit",
    }
    assert lines["Total tax"]["status"] == "not_compared"
    assert d6["notes"].startswith("1 line(s) exceed the year-over-year thresholds. Compared 2 of 4 year-over-year line(s).")


def test_d6_that_compares_nothing_is_not_evaluated_never_within_thresholds(conn, tmp_path: Path) -> None:
    # Prior AGI only (no Schedule C, no totals); the current readback carries no AGI.
    _wages_only_prior(conn, agi=5_000_000, total_income=None)
    _freeze(conn)
    _verify(conn, tmp_path)
    d6 = _checks(conn)["D6"]
    assert d6["status"] == "not_applicable" and d6["yoy_compared"] == 0
    assert d6["notes"].startswith("Not evaluated: no year-over-year line had figures on both sides. Compared 0 of 4")
    assert "within" not in d6["notes"]
    agi = next(line for line in d6["yoy_lines"] if line["label"] == "Adjusted gross income")
    assert agi["reason"] == (
        'the verified readback has no Adjusted gross income: add "Adjusted gross income" to the Federal Tax Summary '
        "page's key_values in the readback and verify it again"
    )
    assert "form_1040.agi" not in d6["notes"]
    assert all(line["status"] == "not_compared" and line["reason"] for line in d6["yoy_lines"])


def test_d7_blocks_past_the_original_deadline_without_an_extension(conn, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(tax_review, "_utc_now", lambda: datetime(2026, 4, 16, 5, 0, tzinfo=timezone.utc))  # 01:00 EDT on 04-16
    _review_with(conn, tmp_path)
    d7 = _blocks_gate(conn, "D7", "G6")
    assert "federal filing deadline" in d7["findings"][0]["summary"]
    tax_profile.set_fact(conn, YEAR, "identity.extension_filed", True, status="asserted", source="user")
    conn.commit()
    assert _checks(conn)["D7"]["status"] == "pass"


def test_d8_requires_a_current_packet_with_blocker_level_diagnostics(conn, tmp_path: Path) -> None:
    _freeze(conn)
    _verify(conn, tmp_path)
    d8 = _checks(conn)["D8"]
    assert d8["status"] == "fail" and d8["blocking"] is True  # no packet at all
    assert {finding["ref"] for finding in d8["findings"]} == {
        f"artifact:{name}" for name in ("diagnostics", "federal_summary", "worksheets", "printed_return", "explainer")
    }
    _packet(conn)
    assert _checks(conn)["D8"]["status"] == "pass"

    _verify(conn, tmp_path, _readback(diagnostics=[]), name="no_diag.json")
    assert _checks(conn)["D8"]["status"] == "fail"  # the packet predates this readback
    _packet(conn)
    d8 = _checks(conn)["D8"]
    assert d8["status"] == "fail" and d8["blocking"] is True
    assert [(f["ref"], f["severity"]) for f in d8["findings"]] == [("artifact:diagnostics", "blocker")]
    assert tax_review.gate_status(conn, YEAR)["conditions"]["G4"] is False


def test_d8_major_artifacts_do_not_block_the_gate(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    sha = _verify(conn, tmp_path, _readback(printed_return=None))["data"]["readback_sha256"]
    _packet(conn)
    _submit(conn, tmp_path, _verdict(snapshot, sha))
    d8 = _checks(conn)["D8"]
    assert d8["status"] == "fail" and d8["blocking"] is False
    assert [(f["ref"], f["severity"]) for f in d8["findings"]] == [("artifact:printed_return", "major")]
    assert tax_review.gate_status(conn, YEAR)["conditions"]["G4"] is True


def test_state_summary_is_required_only_when_a_state_return_exists(conn, tmp_path: Path) -> None:
    tax_profile.set_fact(conn, YEAR, "identity.state", "NY", status="asserted", source="user")
    conn.commit()
    _freeze(conn)
    _verify(conn, tmp_path)
    _packet(conn)
    d8 = _checks(conn)["D8"]
    assert [f["ref"] for f in d8["findings"]] == ["artifact:state_summary"]
    ny_summary = {"page_title": TITLE + "New York Tax Summary", "text_sha256": "f" * 64, "key_values": {}}
    readback = _readback()
    readback["summaries"].append(ny_summary)
    _verify(conn, tmp_path, readback, name="with_ny.json")
    _packet(conn)
    assert _checks(conn)["D8"]["status"] == "pass"


# ---------------------------------------------------------------------------
# W5: D9 author != reviewer
# ---------------------------------------------------------------------------


def _party(run: str, provider: str, model: str, role: str) -> dict[str, Any]:
    party = {"run": run, "provider": provider, "model_id": model, "role": role}
    if role == "reviewer":
        party["skill"] = "tax_return_review@0.1"
    return party


def _preview_d9(conn, tmp_path: Path, author: dict[str, Any], reviewer: dict[str, Any], **extra: Any):
    snapshot = tax_review._snapshot(conn, YEAR) or _freeze(conn)
    sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    result = _submit(conn, tmp_path, _verdict(snapshot, sha, author=author, reviewer=reviewer), commit=False, **extra)
    return result["data"], next(check for check in result["data"]["checks"] if check["id"] == "D9")


def test_same_provider_and_model_fails_d9_by_default(conn, tmp_path: Path) -> None:
    data, d9 = _preview_d9(conn, tmp_path, _party("a", "anthropic", "claude-x", "author"), _party("b", "anthropic", "claude-x", "reviewer"))
    assert d9["status"] == "fail" and d9["blocking"] is True
    assert "D9" in data["deterministic_failures"]
    assert data["distinctness"] == "same_model" and data["same_provider_disclosure"] is True
    assert any(item["check_id"] == "D9" for item in data["items_to_open"])


def test_identity_comparison_ignores_case_and_whitespace(conn, tmp_path: Path) -> None:
    _, d9 = _preview_d9(conn, tmp_path, _party("a", " Anthropic ", "CLAUDE-X", "author"), _party("b", "anthropic", "claude-x", "reviewer"))
    assert d9["status"] == "fail"


def test_same_provider_different_model_passes_with_disclosure(conn, tmp_path: Path) -> None:
    data, d9 = _preview_d9(conn, tmp_path, _party("a", "anthropic", "claude-x", "author"), _party("b", "anthropic", "claude-y", "reviewer"))
    assert d9["status"] == "pass" and "disclosed" in d9["notes"]
    assert data["same_provider_disclosure"] is True and data["distinctness"] == "attested"
    assert "D9" not in data["deterministic_failures"]


def test_different_provider_passes_without_disclosure(conn, tmp_path: Path) -> None:
    data, d9 = _preview_d9(conn, tmp_path, _party("a", "anthropic", "claude-x", "author"), _party("b", "openai", "gpt-y", "reviewer"))
    assert d9["status"] == "pass"
    assert data["same_provider_disclosure"] is False and data["distinctness"] == "attested"


def test_same_session_fails_d9_even_with_distinct_models(conn, tmp_path: Path) -> None:
    _, d9 = _preview_d9(conn, tmp_path, _party("same-run", "anthropic", "claude-x", "author"), _party("same-run", "openai", "gpt-y", "reviewer"))
    assert d9["status"] == "fail" and "same session" in d9["notes"]


def test_gateway_dispatch_reports_enforced_and_desktop_reports_attested(conn, tmp_path: Path) -> None:
    author, reviewer = _party("a", "anthropic", "claude-x", "author"), _party("b", "openai", "gpt-y", "reviewer")
    data, _ = _preview_d9(conn, tmp_path, author, reviewer)
    assert data["distinctness"] == "attested"
    data, _ = _preview_d9(conn, tmp_path, author, reviewer, distinctness="enforced")
    assert data["distinctness"] == "enforced"


@pytest.mark.parametrize("value", ["false", "0", "off", "No"])
def test_require_distinct_model_can_be_turned_off_and_reports_same_model(conn, tmp_path: Path, value: str) -> None:
    _set_setting(conn, "review.require_distinct_model", value)
    data, d9 = _preview_d9(conn, tmp_path, _party("a", "anthropic", "claude-x", "author"), _party("b", "anthropic", "claude-x", "reviewer"))
    assert d9["status"] == "pass"
    assert data["distinctness"] == "same_model" and data["same_provider_disclosure"] is True


def test_missing_identity_fails_d9_closed(conn, tmp_path: Path) -> None:
    data, d9 = _preview_d9(conn, tmp_path, _party("a", "anthropic", "claude-x", "author"), _party("b", "openai", " ", "reviewer"))
    assert d9["status"] == "fail" and "must both be recorded" in d9["notes"]


def test_d9_failure_blocks_g7_until_the_user_waives_it(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    same = _party("b", "anthropic", "claude-author", "reviewer")
    submitted = _submit(conn, tmp_path, _verdict(snapshot, sha, reviewer=same))
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G7"] is False and status["can_hand_off"] is False
    assert status["distinctness"] == "same_model"
    d9_item = next(item for item in submitted["data"]["items_opened"] if item["check_id"] == "D9")

    tax_review.handle_review_disposition(
        _ns(item_id=d9_item["id"], action="waive", by="user", user_ack="Use the same model, I accept", amendment_plan=WAIVER_PLAN, rationale="one provider only", commit=True, reason="waive D9"),
        conn,
    )
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G7"] is True and status["can_hand_off"] is True and status["status"] == "waived"


def test_distinctness_persisted_for_gate_reads(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    _submit(conn, tmp_path, _verdict(snapshot, sha), distinctness="enforced")
    row = conn.execute("SELECT distinctness, reviewer_run, author_run FROM tax_reviews").fetchone()
    assert (row["distinctness"], row["reviewer_run"], row["author_run"]) == ("enforced", "sess-review", "sess-author")
    assert tax_review.gate_status(conn, YEAR)["distinctness"] == "enforced"


# ---------------------------------------------------------------------------
# W7: payment seeded fixtures through submit (payment gate)
# ---------------------------------------------------------------------------


def test_payment_in_readback_verified_in_tax_payments_passes_d4(conn, tmp_path: Path) -> None:
    payment_id = tax_payments.handle_payments_add(
        _ns(amount_cents=250_000, paid_on="2025-04-15", kind="extension", verification="agency_record", designated_year=YEAR, origin="user", evidence_sha256=agency_record(conn), commit=True, reason="IRS record"),
        conn,
    )["data"]["payment"]["id"]
    rows = [*_base_rows(), _row(f"payment.{payment_id}", 250_000, title=PAYMENT_PAGE)]
    _review_with(conn, tmp_path, _readback(rows))
    assert _checks(conn)["D4"]["status"] == "pass"
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True


def test_bank_matched_payment_ties_d4_once_the_user_confirms_its_year(conn, tmp_path: Path) -> None:
    conn.execute(
        "INSERT INTO transactions (id, date, description, amount_cents, source) "
        "VALUES ('txn_irs_ext', '2025-04-15', 'IRS USATAXPYMT 4868', -250000, 'manual')"
    )
    payment_id = tax_payments.handle_payments_add(
        _ns(amount_cents=250_000, paid_on="2025-04-15", kind="extension", verification="ledger_txn", txn_id="txn_irs_ext",
            designated_year=YEAR, origin="user", confirm=True, commit=True, reason="user: the April payment was the 2025 extension"),
        conn,
    )["data"]["payment"]["id"]
    rows = [*_base_rows(), _row(f"payment.{payment_id}", 250_000, title=PAYMENT_PAGE)]
    _review_with(conn, tmp_path, _readback(rows))
    assert _checks(conn)["D4"]["status"] == "pass"


def test_payment_verified_after_review_makes_the_review_stale_and_needs_a_new_one(conn, tmp_path: Path) -> None:
    payment_id = tax_payments.handle_payments_add(
        _ns(amount_cents=250_000, paid_on="2025-04-15", kind="extension", origin="software_prefill", commit=True, reason="software prefill"), conn
    )["data"]["payment"]["id"]
    rows = [*_base_rows(), _row("payment.software_extension", 250_000, title=PAYMENT_PAGE)]
    _review_with(conn, tmp_path, _readback(rows))
    assert tax_review.gate_status(conn, YEAR)["conditions"]["G3"] is False

    tax_payments.handle_payments_verify(
        _ns(payment_id=payment_id, verification="agency_record", designated_year=YEAR, evidence_sha256=agency_record(conn), commit=True, reason="IRS record found"), conn
    )
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G3"] is True  # D4 itself is satisfied...
    assert status["review_state"] == "STALE" and "payments_changed" in status["stale_reasons"]
    assert status["can_hand_off"] is False  # ...but the review predates the payment change
