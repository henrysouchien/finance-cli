"""Review gate G0-G7, single disposition store, payments gate (W7) and question contract (W8)."""

from __future__ import annotations

import hashlib
import json
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from finance_cli import tax_payments, tax_profile, tax_review
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
FROZEN_NOW = datetime(2026, 4, 1, 16, 0, tzinfo=timezone.utc)  # 12 days before the TY2025 federal due date
TITLE = "FreeTaxUSA\u00ae -- "
REQUIRED_AGENT_CHECKS = ["A2", "A3", "A4", "A5", "A6", "A7", "A9"]
WAIVER_PLAN = json.dumps({"if_wrong": "amend", "owner": "user", "evidence_needed": "agency transcript"})


# ---------------------------------------------------------------------------
# Fixtures and builders
# ---------------------------------------------------------------------------


@pytest.fixture()
def conn(tmp_path: Path, monkeypatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    monkeypatch.setattr(tax_review, "_utc_now", lambda: FROZEN_NOW)
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _conn, _year: ([], None))
    with connect(path) as db:
        for year in (YEAR, YEAR + 1):  # YEAR + 1 is the default tax year bare leaf calls resolve to
            tax_profile.set_fact(db, year, "prep.mode", "self_prep", status="attested", source="user")
            tax_profile.set_fact(
                db,
                year,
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


def _payload(entries: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    entries = entries if entries is not None else [_entry("schedule_c.line_1", 12_500_000), _entry("schedule_c.line_31", 4_000_000)]
    return {
        "entry_payload": entries,
        "do_not_enter": ["se_tax", "nol_as_deduction", "nol_carryforward"],
        "human_only": ["identity", "send"],
        "elections": [],
        "expected_totals": [
            {"entry_key": "schedule_c.line_31", "amount_cents": 4_000_000, "jurisdiction": "US-FED", "precision": "whole_dollar"}
        ],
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


def _readback(rows: list[dict[str, Any]] | None = None, **sections: Any) -> dict[str, Any]:
    rows = rows if rows is not None else [_row("schedule_c.line_1", 12_500_000), _row("schedule_c.line_31", 4_000_000)]
    data: dict[str, Any] = {
        "entries": rows,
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


def _submit(conn, tmp_path: Path, verdict: dict[str, Any], *, commit: bool = True, **extra: Any) -> dict[str, Any]:
    path = _write(tmp_path, "verdict.json", verdict)
    return tax_review.handle_review_submit(_ns(commit=commit, reason="submit verdict" if commit else None, file=path, **extra), conn)


def _reviewed(conn, tmp_path: Path, **verdict_overrides: Any) -> tuple[dict[str, Any], str, dict[str, Any]]:
    """Freeze, verify, build the packet and submit a verdict; returns (snapshot, readback_sha, submit result)."""
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    result = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, **verdict_overrides))
    return snapshot, readback_sha, result


def _checks(conn) -> dict[str, dict[str, Any]]:
    return {check["id"]: check for check in tax_review.run_deterministic_checks(conn, YEAR)}


def _count(conn, table: str) -> int:
    return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])


def _open_item(conn, summary: str = "Open blocker", **overrides: Any) -> dict[str, Any]:
    spec = {"kind": "finding", "severity": "blocker", "summary": summary}
    spec.update(overrides)
    source = spec.pop("source", "reviewer")
    return tax_review.open_items(conn, YEAR, source=source, items=[spec])[0]


def _dispose(conn, item_id: str, action: str, **kwargs: Any) -> dict[str, Any]:
    return tax_review.handle_review_disposition(
        _ns(item_id=item_id, action=action, commit=True, reason="disposition", rationale=kwargs.pop("rationale", "because"), **kwargs), conn
    )


# ---------------------------------------------------------------------------
# G0-G7 baseline
# ---------------------------------------------------------------------------


def test_gate_is_open_without_a_review(conn) -> None:
    status = tax_review.gate_status(conn, YEAR)
    assert status["status"] == "open"
    assert status["can_hand_off"] is False
    assert status["review_id"] is None and status["review_state"] is None
    assert status["reviewed_snapshot_matches"] is False
    assert status["conditions"]["G0"] is False
    assert set(status["conditions"]) == {f"G{n}" for n in range(8)}
    assert any(blocker["id"] == "review_missing" for blocker in status["blockers"])
    assert {"tz", "local_now", "minutes_remaining", "ack_required"} <= set(status["deadline"])


def test_gate_goes_go_after_a_clean_review_and_handoff_issues_a_token(conn, tmp_path: Path) -> None:
    snapshot, _, submitted = _reviewed(conn, tmp_path)
    assert submitted["data"]["state"] == "REVIEWED"

    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"] == {f"G{n}": True for n in range(8)}
    assert status["can_hand_off"] is True
    assert status["status"] == "go"
    assert status["verdict"] == "GO"
    assert status["reviewed_snapshot_matches"] is True
    assert status["snapshot_sha256"] == snapshot["sha256"]
    assert status["distinctness"] == "attested"
    assert status["same_provider_disclosure"] is False
    assert status["blockers"] == []

    events_before, batches_before = _count(conn, "tax_gate_events"), _count(conn, "ledger_batches")
    preview = tax_review.handle_handoff(_ns(gate="send"), conn)
    assert preview["data"]["dry_run"] is True and preview["data"]["batch_id"] is None
    assert preview["data"]["would_issue_token"] is True and "token" not in preview["data"]
    assert preview["data"]["side_effects"] == []
    assert "Reviewer verdict: GO" in preview["data"]["handoff_message"]
    assert _count(conn, "tax_gate_events") == events_before and _count(conn, "ledger_batches") == batches_before

    committed = tax_review.handle_handoff(_ns(gate="send", commit=True, reason="user asked to proceed to Send"), conn)
    data = committed["data"]
    assert data["dry_run"] is False and data["batch_id"]
    assert data["token"].startswith("handoff_")
    assert "Deadline (federal)" in data["handoff_message"]
    event = conn.execute("SELECT * FROM tax_gate_events WHERE event = 'handoff_issued'").fetchone()
    assert event["token"] == data["token"] and event["tz"] == "America/New_York"
    assert conn.execute("SELECT state FROM tax_reviews WHERE id = ?", (data["review_id"],)).fetchone()["state"] == "HANDED_OFF"
    batch = conn.execute("SELECT op, reason FROM ledger_batches WHERE id = ?", (data["batch_id"],)).fetchone()
    assert (batch["op"], batch["reason"]) == ("tax.handoff", "user asked to proceed to Send")


def test_handoff_without_gate_flag_is_an_empty_preview(conn) -> None:
    before = _count(conn, "tax_gate_events")
    result = tax_review.handle_handoff(_ns(year=None), conn)
    assert result["data"]["dry_run"] is True and result["data"]["would_change"] == 0
    assert result["data"]["next"] == "finance_cli tax handoff --commit"
    assert result["data"]["side_effects"] == []
    assert _count(conn, "tax_gate_events") == before


def test_handoff_is_refused_while_the_gate_is_open(conn) -> None:
    with pytest.raises(ValidationError) as excinfo:
        tax_review.handle_handoff(_ns(gate="send", commit=True, reason="try"), conn)
    assert excinfo.value.error_code == "gate_blocked"
    assert excinfo.value.next_steps
    assert any(blocker["id"] == "review_missing" for blocker in excinfo.value.context["blockers"])
    assert _count(conn, "tax_gate_events") == 0


def test_gate_is_recomputed_on_every_call_never_cached(conn, tmp_path: Path) -> None:
    _reviewed(conn, tmp_path)
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    item = _open_item(conn, "Newly found problem", source="orchestrator")
    blocked = tax_review.gate_status(conn, YEAR)
    assert blocked["can_hand_off"] is False
    assert [entry["id"] for entry in blocked["blockers"] if entry.get("item_id")] == [item["id"]]

    _dispose(conn, item["id"], "fix")
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True


# ---------------------------------------------------------------------------
# Staleness
# ---------------------------------------------------------------------------


def test_new_snapshot_after_review_flips_it_stale(conn, tmp_path: Path) -> None:
    snapshot, _, _ = _reviewed(conn, tmp_path)
    assert tax_review.gate_status(conn, YEAR)["review_state"] == "REVIEWED"

    newer = _freeze(conn, _payload([_entry("schedule_c.line_1", 13_000_000), _entry("schedule_c.line_31", 4_000_000)]), version=2)
    assert newer["sha256"] != snapshot["sha256"]
    status = tax_review.gate_status(conn, YEAR)
    assert status["review_state"] == "STALE"
    assert status["reviewed_snapshot_matches"] is False
    assert status["conditions"]["G0"] is False and status["can_hand_off"] is False
    assert "snapshot_changed" in status["stale_reasons"]
    assert _checks(conn)["D12"]["status"] == "fail"
    # gate_status is a pure read: the row still says REVIEWED until a mutating command persists the flip.
    assert conn.execute("SELECT state FROM tax_reviews").fetchone()["state"] == "REVIEWED"

    plan = tax_review.handle_review_plan(_ns(commit=True, reason="re-review the new snapshot"), conn)
    assert plan["data"]["state"] == "REVIEW_REQUESTED"
    states = [row["state"] for row in conn.execute("SELECT state FROM tax_reviews ORDER BY created_at, rowid").fetchall()]
    assert states == ["STALE", "REVIEW_REQUESTED"]


def test_changed_entry_readback_after_review_flips_it_stale(conn, tmp_path: Path) -> None:
    _reviewed(conn, tmp_path)
    changed = _readback([_row("schedule_c.line_1", 12_500_000, saved_at="2026-03-31T09:00:00Z"), _row("schedule_c.line_31", 4_000_000)])
    _verify(conn, tmp_path, changed, name="readback2.json")
    status = tax_review.gate_status(conn, YEAR)
    assert status["review_state"] == "STALE"
    assert "entry_readback_changed" in status["stale_reasons"]
    assert status["can_hand_off"] is False


def test_changed_payment_rows_after_review_flip_it_stale(conn, tmp_path: Path) -> None:
    _reviewed(conn, tmp_path)
    assert tax_review.gate_status(conn, YEAR)["review_state"] == "REVIEWED"
    tax_payments.handle_payments_add(
        _ns(amount_cents=100_000, paid_on="2025-06-15", kind="estimated", commit=True, reason="record an estimated payment"), conn
    )
    status = tax_review.gate_status(conn, YEAR)
    assert status["review_state"] == "STALE"
    assert "payments_changed" in status["stale_reasons"]
    assert status["reviewed_snapshot_matches"] is False and status["can_hand_off"] is False


# ---------------------------------------------------------------------------
# open_items: the single ingestion API
# ---------------------------------------------------------------------------


def test_open_items_is_idempotent_and_accepts_year_positionally_or_by_keyword(conn) -> None:
    spec = {"kind": "advisor_blocker", "severity": "blocker", "check_id": "estimated_tax", "summary": "Advisor: safe harbor not met"}
    first = tax_review.open_items(conn, YEAR, source="advisor", items=[spec])
    assert len(first) == 1 and first[0]["deduped"] is False and first[0]["status"] == "open"
    again = tax_review.open_items(conn, year=YEAR, source="advisor", items=[spec])
    assert again[0]["deduped"] is True and again[0]["id"] == first[0]["id"]
    assert _count(conn, "tax_review_items") == 1

    other_source = tax_review.open_items(conn, YEAR, source="orchestrator", items=[spec])
    other_check = tax_review.open_items(conn, YEAR, source="advisor", items=[{**spec, "check_id": "other"}])
    other_summary = tax_review.open_items(conn, YEAR, source="advisor", items=[{**spec, "summary": "Advisor: something else"}])
    assert {r[0]["deduped"] for r in (other_source, other_check, other_summary)} == {False}
    assert _count(conn, "tax_review_items") == 4


def test_open_items_dedupes_within_one_call_and_keeps_interceptor_style_extras(conn) -> None:
    items = [
        {"kind": "finding", "severity": "major", "check_id": "A3", "summary": "Same", "title": "Same", "description": "long detail", "evidence": ["ref-1"], "finding_id": "F-1"},
        {"kind": "finding", "severity": "major", "check_id": "A3", "summary": "Same"},
    ]
    result = tax_review.open_items(conn, YEAR, source="advisor", items=items)
    assert [entry["deduped"] for entry in result] == [False, True]
    assert result[0]["id"] == result[1]["id"]
    assert result[0]["evidence"][0] == "ref-1"
    assert result[0]["evidence"][-1]["finding_id"] == "F-1" and result[0]["evidence"][-1]["detail"] == "long detail"


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"source": "robot", "items": [{"summary": "x"}]}, "invalid_source"),
        ({"source": "user", "items": [{"summary": "x", "kind": "note"}]}, "invalid_kind"),
        ({"source": "user", "items": [{"summary": "x", "severity": "urgent"}]}, "invalid_severity"),
        ({"source": "user", "items": [{"kind": "finding"}]}, "missing_summary"),
    ],
)
def test_open_items_validates_enums(conn, kwargs: dict[str, Any], code: str) -> None:
    with pytest.raises(ValidationError) as excinfo:
        tax_review.open_items(conn, YEAR, **kwargs)
    assert excinfo.value.error_code == code
    assert _count(conn, "tax_review_items") == 0


def test_advisor_blocker_blocks_handoff_and_names_the_item(conn, tmp_path: Path) -> None:
    _reviewed(conn, tmp_path)
    item = _open_item(conn, "Advisor found a missing 1099", kind="advisor_blocker", source="advisor", check_id="documents")
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is False and status["conditions"]["G2"] is False
    assert item["id"] in [blocker.get("item_id") for blocker in status["blockers"]]
    with pytest.raises(ValidationError) as excinfo:
        tax_review.handle_handoff(_ns(gate="send", commit=True, reason="go"), conn)
    assert excinfo.value.error_code == "gate_blocked"
    assert item["id"] in [blocker.get("item_id") for blocker in excinfo.value.context["blockers"]]


def test_item_add_previews_by_default_and_commit_records_a_batch(conn) -> None:
    kwargs = {"source": "advisor", "kind": "advisor_blocker", "severity": "blocker", "check_id": "x", "summary": "Advisor blocker via CLI"}
    preview = tax_review.handle_review_item_add(_ns(**kwargs), conn)
    assert preview["data"]["dry_run"] is True and preview["data"]["batch_id"] is None and preview["data"]["would_change"] == 1
    assert preview["data"]["side_effects"] == [] and preview["data"]["plan_hash"]
    assert _count(conn, "tax_review_items") == 0 and _count(conn, "ledger_batches") == 0

    committed = tax_review.handle_review_item_add(_ns(commit=True, reason="record advisor blocker", **kwargs), conn)
    assert committed["data"]["dry_run"] is False and committed["data"]["batch_id"]
    assert committed["data"]["item"]["deduped"] is False
    assert _count(conn, "tax_review_items") == 1
    row = conn.execute("SELECT op, rows_changed FROM ledger_batches WHERE id = ?", (committed["data"]["batch_id"],)).fetchone()
    assert (row["op"], row["rows_changed"]) == ("tax.review.item-add", 1)

    repeat = tax_review.handle_review_item_add(_ns(commit=True, reason="again", **kwargs), conn)
    assert repeat["data"]["deduped"] is True
    assert _count(conn, "tax_review_items") == 1


def test_item_add_without_summary_is_an_empty_preview(conn) -> None:
    result = tax_review.handle_review_item_add(_ns(year=None, command_name="tax.review.item-add"), conn)
    assert result["data"]["next"] == "finance_cli tax review item-add --commit"
    assert result["data"]["would_change"] == 0 and result["data"]["side_effects"] == []
    assert _count(conn, "tax_review_items") == 0


# ---------------------------------------------------------------------------
# Dispositions: waiver and defer rules
# ---------------------------------------------------------------------------


def _error(call) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        call()
    return excinfo.value


def test_waiving_a_blocker_requires_user_ack_and_a_valid_amendment_plan(conn) -> None:
    item = _open_item(conn, "Blocker to waive")

    def waive(**kwargs):
        return lambda: _dispose(conn, item["id"], "waive", **kwargs)

    assert _error(waive(by="agent", user_ack="ok", amendment_plan=WAIVER_PLAN)).error_code == "waiver_requires_user"
    assert _error(waive()).error_code == "waiver_requires_user"
    assert _error(waive(by="user", amendment_plan=WAIVER_PLAN)).error_code == "waiver_requires_ack"
    assert _error(waive(by="user", user_ack="   ", amendment_plan=WAIVER_PLAN)).error_code == "waiver_requires_ack"
    assert _error(waive(by="user", user_ack="I accept")).error_code == "amendment_plan_required"
    assert _error(waive(by="user", user_ack="I accept", amendment_plan="not json")).error_code == "invalid_amendment_plan"
    assert _error(waive(by="user", user_ack="I accept", amendment_plan=json.dumps({"if_wrong": "later", "owner": "u", "evidence_needed": "x"}))).error_code == "invalid_amendment_plan"
    assert _error(waive(by="user", user_ack="I accept", amendment_plan=json.dumps({"if_wrong": "none", "evidence_needed": "x"}))).error_code == "invalid_amendment_plan"
    assert _error(waive(by="user", user_ack="I accept", amendment_plan=json.dumps({"if_wrong": "none", "owner": "u"}))).error_code == "invalid_amendment_plan"
    assert conn.execute("SELECT status FROM tax_review_items WHERE id = ?", (item["id"],)).fetchone()["status"] == "open"
    assert _count(conn, "tax_review_dispositions") == 0

    result = _dispose(conn, item["id"], "waive", by="user", user_ack="I accept this risk, file it", amendment_plan=WAIVER_PLAN)
    assert result["data"]["status"] == "waived" and result["data"]["batch_id"]
    row = conn.execute("SELECT * FROM tax_review_dispositions").fetchone()
    assert (row["action"], row["by_actor"], row["user_ack"]) == ("waive", "user", "I accept this risk, file it")
    assert json.loads(row["amendment_plan_json"])["if_wrong"] == "amend"
    assert conn.execute("SELECT actor FROM ledger_batches WHERE id = ?", (result["data"]["batch_id"],)).fetchone()["actor"] == "user"


def test_defer_post_filing_is_refused_for_blockers_but_allowed_for_minor_items(conn) -> None:
    blocker = _open_item(conn, "Cannot defer me")
    err = _error(lambda: _dispose(conn, blocker["id"], "defer_post_filing"))
    assert err.error_code == "blocker_defer_forbidden"
    assert err.next_steps
    advisor_blocker = _open_item(conn, "Advisor blocker with minor severity", kind="advisor_blocker", severity="minor", source="advisor")
    assert _error(lambda: _dispose(conn, advisor_blocker["id"], "defer_post_filing")).error_code == "blocker_defer_forbidden"

    minor = _open_item(conn, "Tidy up later", severity="minor")
    result = _dispose(conn, minor["id"], "defer_post_filing")
    assert result["data"]["status"] == "deferred_post_filing"


def test_non_blocker_waiver_by_agent_needs_only_a_rationale(conn) -> None:
    major = _open_item(conn, "Major but not a blocker", severity="major")
    result = _dispose(conn, major["id"], "waive", rationale="Immaterial amount")
    assert result["data"]["status"] == "waived"


def test_dispositions_preview_by_default_and_reject_bad_input(conn) -> None:
    item = _open_item(conn, "Preview me", source="orchestrator")
    preview = tax_review.handle_review_disposition(_ns(item_id=item["id"], action="fix", rationale="done"), conn)
    assert preview["data"]["dry_run"] is True and preview["data"]["would_set_status"] == "fixed"
    assert preview["data"]["batch_id"] is None
    assert _count(conn, "tax_review_dispositions") == 0

    assert _error(lambda: tax_review.handle_review_disposition(_ns(item_id=item["id"], action="nuke", rationale="x"), conn)).error_code == "invalid_action"
    assert _error(lambda: tax_review.handle_review_disposition(_ns(item_id=item["id"], action="fix"), conn)).error_code == "missing_rationale"
    assert _error(lambda: tax_review.handle_review_disposition(_ns(item_id=item["id"], action="fix", rationale="x", commit=True), conn)).error_code == "missing_reason"
    bare = tax_review.handle_review_disposition(_ns(year=None, command_name="tax.review.disposition"), conn)
    assert bare["data"]["next"] == "finance_cli tax review disposition --commit" and bare["data"]["would_change"] == 0

    _dispose(conn, item["id"], "fix")
    assert _error(lambda: _dispose(conn, item["id"], "fix")).error_code == "item_not_open"
    assert _count(conn, "tax_review_dispositions") == 1


# ---------------------------------------------------------------------------
# NO_GO and verdict-driven states
# ---------------------------------------------------------------------------


def test_no_go_verdict_blocks_handoff_until_its_blockers_are_dispositioned(conn, tmp_path: Path) -> None:
    finding = {
        "id": "F-001",
        "check_id": "A3",
        "severity": "blocker",
        "title": "Unsubstantiated large expense",
        "detail": "No receipt for the largest expense line.",
        "recommended_action": "fix",
    }
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    submitted = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="Do not send: one blocker."))
    assert submitted["data"]["state"] == "OPEN_ITEMS"
    opened = submitted["data"]["items_opened"]
    assert [(item["check_id"], item["severity"]) for item in opened] == [("A3", "blocker")]

    status = tax_review.gate_status(conn, YEAR)
    assert status["verdict"] == "NO_GO" and status["can_hand_off"] is False
    assert status["conditions"]["G1"] is False and status["conditions"]["G2"] is False
    with pytest.raises(ValidationError) as excinfo:
        tax_review.handle_handoff(_ns(gate="send", commit=True, reason="go"), conn)
    assert excinfo.value.error_code == "gate_blocked"

    waived = _dispose(conn, opened[0]["id"], "waive", by="user", user_ack="I read the finding and accept it", amendment_plan=WAIVER_PLAN)
    assert waived["data"]["review_state"] == "DISPOSITIONED"
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G1"] is True and status["can_hand_off"] is True
    assert status["status"] == "waived"
    message = tax_review.handle_handoff(_ns(gate="send", commit=True, reason="user waived the finding"), conn)["data"]["handoff_message"]
    assert "Waived items" in message and "I read the finding and accept it" in message


def test_failed_deterministic_check_opens_an_item_that_the_user_can_waive(conn, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _c, _y: ([{"id": "doc_missing_x", "kind": "document_missing"}], None))
    _, _, submitted = _reviewed(conn, tmp_path)
    assert "D5" in submitted["data"]["deterministic_failures"]
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G5"] is False and status["can_hand_off"] is False
    item_id = next(item["id"] for item in status["open_items"] if item["check_id"] == "D5")

    # fix is not effective while D5 still fails
    assert _error(lambda: _dispose(conn, item_id, "fix")).error_code == "fix_not_effective"
    _dispose(conn, item_id, "waive", by="user", user_ack="Known blocker, proceed", amendment_plan=WAIVER_PLAN)
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G5"] is True and status["can_hand_off"] is True
    assert {check["id"]: check for check in status["checks"]}["D5"]["waived"] is True


# ---------------------------------------------------------------------------
# Distinctness reporting (G7)
# ---------------------------------------------------------------------------


def test_gate_reports_attested_distinctness_for_desktop_and_enforced_for_gateway(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    verdict = _verdict(snapshot, readback_sha, reviewer={"run": "r1", "provider": "anthropic", "model_id": "claude-reviewer", "role": "reviewer", "skill": "tax_return_review@0.1"})
    _submit(conn, tmp_path, verdict, distinctness="enforced")
    status = tax_review.gate_status(conn, YEAR)
    assert status["distinctness"] == "enforced"
    assert status["same_provider_disclosure"] is True  # same provider, different model
    assert status["conditions"]["G7"] is True


def test_the_cli_cannot_claim_enforced_distinctness_from_the_verdict_file(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    verdict = _verdict(snapshot, readback_sha)
    verdict["reviewer"]["distinctness"] = "enforced"
    errors = tax_review.validate_verdict_payload(verdict)
    assert errors  # additionalProperties=false: the file has no way to self-report enforcement


# ---------------------------------------------------------------------------
# Preview/commit envelope
# ---------------------------------------------------------------------------


def test_review_plan_previews_by_default_then_commits_one_review_row(conn) -> None:
    _freeze(conn)
    preview = tax_review.handle_review_plan(_ns(command_name="tax.review.plan"), conn)
    data = preview["data"]
    assert data["dry_run"] is True and data["batch_id"] is None and data["backup_path"] is None
    assert data["side_effects"] == [] and data["would_change"] == 1
    assert data["next"] == "finance_cli tax review plan --year 2025 --commit"
    assert len(data["work_order"]["deterministic_checks"]) == 12
    assert [check["id"] for check in data["work_order"]["agent_checks"]] == [f"A{n}" for n in range(1, 11)]
    assert data["work_order"]["sampling"]["top_n"] == 10
    assert _count(conn, "tax_reviews") == 0

    committed = tax_review.handle_review_plan(_ns(commit=True, reason="request review"), conn)
    assert committed["data"]["dry_run"] is False and committed["data"]["batch_id"]
    assert conn.execute("SELECT state FROM tax_reviews").fetchone()["state"] == "REVIEW_REQUESTED"
    again = tax_review.handle_review_plan(_ns(commit=True, reason="request review again"), conn)
    assert again["data"]["review_id"] == committed["data"]["review_id"]
    assert _count(conn, "tax_reviews") == 1


def test_review_plan_commit_requires_a_snapshot_and_a_reason(conn) -> None:
    assert _error(lambda: tax_review.handle_review_plan(_ns(commit=True, reason="x"), conn)).error_code == "snapshot_required"
    _freeze(conn)
    assert _error(lambda: tax_review.handle_review_plan(_ns(commit=True), conn)).error_code == "missing_reason"
    assert _count(conn, "tax_reviews") == 0


def test_bare_review_plan_with_no_snapshot_is_an_empty_preview(conn) -> None:
    result = tax_review.handle_review_plan(_ns(year=None, command_name="tax.review.plan"), conn)
    assert result["data"]["next"] == "finance_cli tax review plan --commit"
    assert result["data"]["would_change"] == 0 and result["data"]["side_effects"] == []
    assert _count(conn, "tax_reviews") == 0 and _count(conn, "ledger_batches") == 0


def test_prep_gated_handlers_require_prep_mode_but_deadline_does_not(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "bare.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setattr(tax_review, "_utc_now", lambda: FROZEN_NOW)
    initialize_database(path)
    with connect(path) as db:
        for handler in (tax_review.handle_review_plan, tax_review.handle_handoff, tax_review.handle_presend_packet, tax_review.handle_entry_verify):
            assert _error(lambda handler=handler: handler(_ns(), db)).error_code == "prep_mode_required"
        deadline = tax_review.handle_deadline(_ns(jurisdiction="federal"), db)
        assert deadline["data"]["jurisdiction"] == "federal"
        gate = tax_review.handle_gate(_ns(), db)
        assert gate["data"]["can_hand_off"] is False

# ---------------------------------------------------------------------------
# W7: payments gate (D4 / G3)
# ---------------------------------------------------------------------------

PAYMENT_PAGE = "Extension and Other Tax Payments"


def _payment_readback(*payment_rows: dict[str, Any]) -> dict[str, Any]:
    return _readback([_row("schedule_c.line_1", 12_500_000), _row("schedule_c.line_31", 4_000_000), *payment_rows])


def _add_payment(conn, **kwargs: Any) -> str:
    args = _ns(amount_cents=250_000, paid_on="2025-04-15", kind="extension", commit=True, reason="record payment")
    for key, value in kwargs.items():
        setattr(args, key, value)
    return tax_payments.handle_payments_add(args, conn)["data"]["payment"]["id"]


def _payment_checks(conn, tmp_path: Path, *payment_rows: dict[str, Any]) -> dict[str, dict[str, Any]]:
    _freeze(conn)
    _verify(conn, tmp_path, _payment_readback(*payment_rows))
    return _checks(conn)


def test_payment_absent_from_tax_payments_fails_d4_and_g3(conn, tmp_path: Path) -> None:
    checks = _payment_checks(conn, tmp_path, _row("payment.software_extension", 250_000, title=PAYMENT_PAGE))
    assert checks["D4"]["status"] == "fail" and checks["D4"]["blocking"] is True
    assert "no_matching_payment" in checks["D4"]["findings"][0]["summary"]
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G3"] is False and status["can_hand_off"] is False
    assert any(blocker["code"] == "D4" and blocker["gate"] == "G3" for blocker in status["blockers"])


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"origin": "software_prefill", "verification": "none"}, "software_prefill_unverified"),
        ({"origin": "user", "verification": "none"}, "designation_unverified"),
        ({"origin": "user", "verification": "user_attested", "designated_year": YEAR}, "designation_unverified"),
    ],
)
def test_unverified_payment_rows_fail_d4_with_a_reason(conn, tmp_path: Path, overrides: dict[str, Any], reason: str) -> None:
    _add_payment(conn, **overrides)
    checks = _payment_checks(conn, tmp_path, _row("payment.software_extension", 250_000, title=PAYMENT_PAGE))
    assert checks["D4"]["status"] == "fail"
    assert reason in checks["D4"]["findings"][0]["summary"]
    assert tax_review.gate_status(conn, YEAR)["conditions"]["G3"] is False


def test_verifying_the_payment_clears_d4_and_g3(conn, tmp_path: Path) -> None:
    payment_id = _add_payment(conn, origin="software_prefill", verification="none")
    checks = _payment_checks(conn, tmp_path, _row("payment.software_extension", 250_000, title=PAYMENT_PAGE))
    assert checks["D4"]["status"] == "fail"

    tax_payments.handle_payments_verify(
        _ns(payment_id=payment_id, verification="agency_record", designated_year=YEAR, commit=True, reason="IRS transcript shows the payment"), conn
    )
    assert _checks(conn)["D4"]["status"] == "pass"
    assert tax_review.gate_status(conn, YEAR)["conditions"]["G3"] is True


def test_attested_payment_needs_the_confirm_flag_to_clear_d4(conn, tmp_path: Path) -> None:
    payment_id = _add_payment(conn, origin="user", verification="none")
    _payment_checks(conn, tmp_path, _row("payment.software_extension", 250_000, title=PAYMENT_PAGE))
    tax_payments.handle_payments_verify(
        _ns(payment_id=payment_id, verification="user_attested", designated_year=YEAR, confirm=True, commit=True, reason="user attests"), conn
    )
    assert _checks(conn)["D4"]["status"] == "pass"


def test_excluded_payment_still_in_the_readback_fails_d4_until_removed_from_the_return(conn, tmp_path: Path) -> None:
    payment_id = _add_payment(conn, origin="software_prefill", verification="none")
    tax_payments.handle_payments_exclude(_ns(payment_id=payment_id, commit=True, reason="not mine"), conn)
    checks = _payment_checks(conn, tmp_path, _row("payment.software_extension", 250_000, title=PAYMENT_PAGE))
    assert checks["D4"]["status"] == "fail" and "excluded" in checks["D4"]["findings"][0]["summary"]

    # removing the payment from the return (cleared: nothing typed) and re-reading it back clears D4
    _verify(conn, tmp_path, _payment_readback(_row("payment.software_extension", None, status="skipped", title=PAYMENT_PAGE)), name="cleared.json")
    assert _checks(conn)["D4"]["status"] == "pass"


def test_one_verified_payment_cannot_back_two_readback_rows(conn, tmp_path: Path) -> None:
    _add_payment(conn, verification="agency_record", designated_year=YEAR, origin="user")
    checks = _payment_checks(
        conn,
        tmp_path,
        _row("payment.extension_a", 250_000, title=PAYMENT_PAGE),
        _row("payment.extension_b", 250_000, title=PAYMENT_PAGE),
    )
    assert checks["D4"]["status"] == "fail"
    assert [f["summary"].count("duplicate_readback_payment") for f in checks["D4"]["findings"]] == [1]


def test_payment_matched_by_entry_key_token_and_included_in_fingerprint(conn, tmp_path: Path) -> None:
    payment_id = _add_payment(conn, verification="agency_record", designated_year=YEAR, origin="user")
    checks = _payment_checks(conn, tmp_path, _row(f"payment.{payment_id}", 250_000, title=PAYMENT_PAGE))
    assert checks["D4"]["status"] == "pass"
    evidence = checks["D4"]["evidence"][0]
    assert evidence["ref"] == f"tax_payments:{YEAR}"
    assert evidence["sha256"] == tax_review._norm_sha(tax_review.payments_fingerprint(conn, YEAR))


def test_no_readback_means_payments_cannot_be_tied(conn) -> None:
    _freeze(conn)
    checks = _checks(conn)
    assert checks["D4"]["status"] == "fail"
    assert checks["D1"]["status"] == "fail" and checks["D2"]["status"] == "fail"


# ---------------------------------------------------------------------------
# W8: question contract (D11 / G2)
# ---------------------------------------------------------------------------


def test_user_question_via_cli_blocks_the_gate_until_answered_with_evidence(conn) -> None:
    result = tax_review.handle_review_item_add(
        _ns(commit=True, reason="record the user's question", kind="user_question", source="user", severity="blocker", summary="Can I deduct the standing desk?"),
        conn,
    )
    item_id = result["data"]["item"]["id"]
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G2"] is False and status["can_hand_off"] is False
    question = next(blocker for blocker in status["blockers"] if blocker.get("item_id") == item_id)
    assert question["kind"] == "user_question" and "--action answered" in question["next"]
    assert _checks(conn)["D11"]["status"] == "fail"

    missing = _error(lambda: _dispose(conn, item_id, "answered"))
    assert missing.error_code == "evidence_ref_required"
    assert _error(lambda: _dispose(conn, item_id, "answered", evidence_ref="  ")).error_code == "evidence_ref_required"
    assert _count(conn, "tax_review_dispositions") == 0

    answered = _dispose(conn, item_id, "answered", evidence_ref="turn-42", rationale="Answered in assistant reply")
    assert answered["data"]["status"] == "answered"
    row = conn.execute("SELECT action, evidence_ref, rationale FROM tax_review_dispositions").fetchone()
    assert tuple(row) == ("answered", "turn-42", "Answered in assistant reply")
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G2"] is True
    assert _checks(conn)["D11"]["status"] == "pass"


def test_user_question_opened_via_open_items_blocks_like_the_cli(conn) -> None:
    items = tax_review.open_items(
        conn,
        year=YEAR,
        source="orchestrator",
        items=[{"kind": "user_question", "severity": "blocker", "summary": "Did the extension go through?", "request_id": "req-1"}],
    )
    status = tax_review.gate_status(conn, YEAR)
    assert items[0]["id"] in [blocker.get("item_id") for blocker in status["blockers"]]
    assert status["conditions"]["G2"] is False
    # deduped re-ingestion by the post-run hook adds nothing
    again = tax_review.open_items(conn, year=YEAR, source="orchestrator", items=[{"kind": "user_question", "severity": "blocker", "summary": "Did the extension go through?"}])
    assert again[0]["deduped"] is True and _count(conn, "tax_review_items") == 1


def test_questions_cannot_be_fixed_and_findings_cannot_be_marked_answered(conn) -> None:
    question = _open_item(conn, "Is this right?", kind="user_question", source="user")
    assert _error(lambda: _dispose(conn, question["id"], "fix")).error_code == "question_requires_answered"
    finding = _open_item(conn, "A finding", source="reviewer")
    assert _error(lambda: _dispose(conn, finding["id"], "answered", evidence_ref="turn-1")).error_code == "answered_only_for_user_question"


def test_question_with_low_severity_still_blocks_d11(conn) -> None:
    _open_item(conn, "Quick question", kind="user_question", severity="info", source="user")
    assert _checks(conn)["D11"]["status"] == "fail"
    assert tax_review.gate_status(conn, YEAR)["conditions"]["G2"] is False


def test_new_no_go_review_does_not_dedupe_against_closed_blocker_from_earlier_review(conn, tmp_path: Path) -> None:
    finding = {
        "id": "F-001",
        "check_id": "A3",
        "severity": "blocker",
        "title": "Unsubstantiated large expense",
        "detail": "Missing receipt.",
        "recommended_action": "fix",
    }
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    first = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="First NO_GO."))
    first_item = first["data"]["items_opened"][0]
    assert first_item["deduped"] is False
    _dispose(conn, first_item["id"], "waive", by="user", user_ack="Waived first review", amendment_plan=WAIVER_PLAN)
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    # Second NO_GO review with the identical A3 blocker must open a new open item, never dedupe against the closed item.
    second = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="Second NO_GO."))
    second_item = second["data"]["items_opened"][0]
    assert second_item["deduped"] is False and second_item["id"] != first_item["id"]
    assert second["data"]["state"] == "OPEN_ITEMS"
    status = tax_review.gate_status(conn, YEAR)
    assert status["verdict"] == "NO_GO" and status["can_hand_off"] is False
    assert status["conditions"]["G1"] is False and status["conditions"]["G2"] is False
    assert _error(lambda: tax_review.handle_handoff(_ns(gate="send", commit=True, reason="try"), conn)).error_code == "gate_blocked"


def test_reviewer_and_advisor_blockers_require_confirming_review_before_action_fix(conn, tmp_path: Path) -> None:
    finding = {
        "id": "F-001",
        "check_id": "A3",
        "severity": "blocker",
        "title": "Unsubstantiated large expense",
        "detail": "Missing receipt.",
        "recommended_action": "fix",
    }
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    # Submit R0 (GO) then R1 (GO), then open an advisor_blocker AFTER both:
    # neither citing R0/R1 via --evidence-ref nor passing --review-id R0 on item-add can allow --action fix.
    r0_go = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[]))
    r0_id = r0_go["data"]["review_id"]
    earlier_go = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[]))
    earlier_go_id = earlier_go["data"]["review_id"]
    adv = _open_item(conn, "Advisor blocker after GO", source="advisor", kind="advisor_blocker", severity="blocker")
    assert _error(lambda: _dispose(conn, adv["id"], "fix")).error_code == "fix_requires_reviewer_confirmation"
    assert _error(lambda: _dispose(conn, adv["id"], "fix", evidence_ref=earlier_go_id)).error_code == "fix_requires_reviewer_confirmation"

    # Attempting to re-add the same advisor blocker with --review-id R0 (or opening a new blocker with --review-id R0)
    # must not rebind or allow R1 to confirm fixing it.
    dedup_readd = tax_review.handle_review_item_add(
        _ns(source="advisor", kind="advisor_blocker", severity="blocker", summary="Advisor blocker after GO", review_id=r0_id, commit=True, reason="re-add"),
        conn,
    )
    assert dedup_readd["data"]["would_change"] == 0
    assert _error(lambda: _dispose(conn, adv["id"], "fix")).error_code == "fix_requires_reviewer_confirmation"
    adv_with_old_rev = _open_item(conn, "Advisor blocker tagged with R0", source="advisor", kind="advisor_blocker", severity="blocker", review_id=r0_id)
    assert _error(lambda: _dispose(conn, adv_with_old_rev["id"], "fix")).error_code == "fix_requires_reviewer_confirmation"

    submitted = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="NO_GO."))
    blocker_id = submitted["data"]["items_opened"][0]["id"]
    assert _error(lambda: _dispose(conn, blocker_id, "fix")).error_code == "fix_requires_reviewer_confirmation"
    assert _error(lambda: _dispose(conn, blocker_id, "fix", evidence_ref=earlier_go_id)).error_code == "fix_requires_reviewer_confirmation"

    # A second NO_GO review with the same open blocker deduplicates without mutating the item.
    second_nogo = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="Second NO_GO while open."))
    assert second_nogo["data"]["items_opened"][0]["deduped"] is True
    assert second_nogo["data"]["items_opened"][0]["id"] == blocker_id

    # After a new confirming GO review is submitted after the blockers, fixing them succeeds.
    confirming = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[]))
    confirming_id = confirming["data"]["review_id"]
    assert _dispose(conn, blocker_id, "fix")["data"]["status"] == "fixed"
    assert _dispose(conn, adv["id"], "fix", evidence_ref=confirming_id)["data"]["status"] == "fixed"
    assert _dispose(conn, adv_with_old_rev["id"], "fix", evidence_ref=confirming_id)["data"]["status"] == "fixed"
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

def test_waived_deterministic_finding_persists_across_subsequent_review_and_rebound_nogo_waiver_clears_g1(
    conn, tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _c, _y: ([{"id": "doc_missing_x", "kind": "document_missing"}], None))
    snapshot, readback_sha, _ = _reviewed(conn, tmp_path)
    status = tax_review.gate_status(conn, YEAR)
    d5_item_id = next(item["id"] for item in status["open_items"] if item["check_id"] == "D5")
    _dispose(conn, d5_item_id, "waive", by="user", user_ack="Waive D5 doc_missing_x", amendment_plan=WAIVER_PLAN)
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    # Submitting a second GO review on the same snapshot must preserve the D5 waiver rather than re-opening D5.
    second_go = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[]))
    assert second_go["data"]["state"] == "REVIEWED"
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    # Two consecutive NO_GO reviews with the same open A3 blocker: waiving the deduped item clears G1 for R2.
    finding = {
        "id": "F-001",
        "check_id": "A3",
        "severity": "blocker",
        "title": "Unverified receipt",
        "detail": "Missing receipt.",
        "recommended_action": "fix",
    }
    r1 = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="R1"))
    item_id = r1["data"]["items_opened"][0]["id"]
    r2 = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="R2"))
    assert r2["data"]["items_opened"][0]["deduped"] is True
    _dispose(conn, item_id, "waive", by="user", user_ack="Waive A3 for R2", amendment_plan=WAIVER_PLAN)
    final_status = tax_review.gate_status(conn, YEAR)
    assert final_status["conditions"]["G1"] is True and final_status["can_hand_off"] is True
