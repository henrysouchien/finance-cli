"""Review gate G0-G7, single disposition store, payments gate (W7) and question contract (W8)."""

from __future__ import annotations

import hashlib
import json
import shlex
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from finance_cli import tax_bridge, tax_payments, tax_profile, tax_review
from finance_cli.tests._tax_review_fixtures import agency_record, synthetic_snapshots_match_the_books
from finance_cli.__main__ import main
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
    synthetic_snapshots_match_the_books(monkeypatch)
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
    assert result["data"]["next"] == "finance_cli tax handoff --gate send --commit"
    assert result["data"]["side_effects"] == []
    assert _count(conn, "tax_gate_events") == before


def test_handoff_is_refused_while_the_gate_is_open(conn) -> None:
    with pytest.raises(ValidationError) as excinfo:
        tax_review.handle_handoff(_ns(gate="send", commit=True, reason="try"), conn)
    assert excinfo.value.error_code == "gate_blocked"
    assert excinfo.value.next_steps
    assert any(blocker["id"] == "review_missing" for blocker in excinfo.value.context["blockers"])
    assert _count(conn, "tax_gate_events") == 0


def test_past_deadline_gate_names_the_user_waiver_and_handoff_passes_once_waived(conn, tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setattr(tax_review, "_utc_now", lambda: datetime(2026, 11, 30, 17, 0, tzinfo=timezone.utc))
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    tax_review.handle_review_plan(_ns(commit=True, reason="request review"), conn)

    before = tax_review.gate_status(conn, YEAR)
    submit = "finance_cli tax review submit --year 2025 --file <verdict.json> --commit --reason <reason>"
    d7 = next(blocker for blocker in before["blockers"] if blocker["code"] == "D7")
    assert d7["gate"] == "G6" and d7["next"] == submit
    assert "only the user can waive it" in d7["resolution"] and "--action waive --by user" in d7["resolution"]
    assert all(blocker["next_steps"] for blocker in before["blockers"])
    assert all("finance_cli tax gate" not in step for blocker in before["blockers"] for step in blocker["next_steps"])
    with pytest.raises(ValidationError) as excinfo:
        tax_review.handle_handoff(_ns(gate="send", commit=True, reason="try"), conn)
    refusal = excinfo.value.user_message
    assert "Gate G6 requires a return that is not past its filing deadline" in refusal and f"Run: {submit}" in refusal

    _submit(conn, tmp_path, _verdict(snapshot, readback_sha))
    status = tax_review.gate_status(conn, YEAR)
    assert status["conditions"]["G6"] is False
    d7_item = next(item for item in status["open_items"] if item["check_id"] == "D7")
    waive = tax_review._waive_command(d7_item["id"])
    assert [blocker["next_steps"] for blocker in status["blockers"] if blocker["code"] == "D7"] == [[waive], [waive]]

    # The printed waiver's placeholders are the user's words and plan: each is refused, by name, until filled in.
    argv = shlex.split(waive)[1:]
    capsys.readouterr()
    for flag, placeholder, words in (
        ("--rationale", "<why>", "the user chose to file late"),
        ("--user-ack", "<user quote>", "I know it is late and accept the penalty"),
        ("--amendment-plan", "<who>", "user"),
        ("--reason", "<reason>", "user waives the late filing"),
    ):
        assert main(argv) == 1
        refusal = capsys.readouterr().out
        assert f"{flag} '" in refusal and "is the placeholder from a printed command" in refusal, refusal
        argv = [token.replace(placeholder, words).replace("<what>", "IRS notice") for token in argv]
    assert main(argv) == 0
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is True and status["status"] == "waived"
    committed = tax_review.handle_handoff(_ns(gate="send", commit=True, reason="user waived the late filing"), conn)
    assert committed["data"]["token"].startswith("handoff_")


def test_submitted_event_without_a_handoff_is_recorded_and_says_so(conn, tmp_path: Path) -> None:
    ungated = tax_review.handle_gate_event_record(_ns(event_type="submitted", at="2026-04-01T12:00:00Z", commit=True, reason="I clicked Send"), conn)
    assert ungated["data"]["handoff"] == {"handoff_issued_before": False, "send_without_gate": True}
    assert "No handoff token was issued before this submission" in ungated["cli_report"]
    assert "send_without_gate" in ungated["cli_report"]

    _reviewed(conn, tmp_path)
    tax_review.handle_handoff(_ns(gate="send", commit=True, reason="user asked to proceed to Send"), conn)
    gated = tax_review.handle_gate_event_record(_ns(event_type="submitted", at="2026-04-01T17:00:00Z"), conn)
    assert gated["data"]["handoff"] == {"handoff_issued_before": True, "send_without_gate": False}
    assert "No handoff token" not in gated["cli_report"]


def test_a_future_event_time_is_recorded_with_a_warning(conn) -> None:
    future = tax_review.handle_gate_event_record(_ns(event_type="submitted", at="2026-04-02T12:00:00Z"), conn)
    assert "Warning: 2026-04-02T12:00:00Z is in the future" in future["cli_report"]
    past = tax_review.handle_gate_event_record(_ns(event_type="submitted", at="2026-04-01T12:00:00Z"), conn)
    assert "in the future" not in past["cli_report"]


def test_gate_cli_lists_open_non_blocker_items_with_their_ids(conn) -> None:
    minor = _open_item(conn, "Tidy up later", severity="minor")
    blocker = _open_item(conn, "Cannot ship")
    report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert "Open but not blocking the handoff:" in report
    assert f"- [minor] Tidy up later ({minor['id']})" in report
    assert f"{blocker['id']} [blocker]" not in report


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

    # One item per (check, reason) per year, whoever raises it.
    other_source = tax_review.open_items(conn, YEAR, source="orchestrator", items=[spec])
    assert other_source[0]["deduped"] is True and other_source[0]["id"] == first[0]["id"]
    other_check = tax_review.open_items(conn, YEAR, source="advisor", items=[{**spec, "check_id": "other"}])
    other_summary = tax_review.open_items(conn, YEAR, source="advisor", items=[{**spec, "summary": "Advisor: something else"}])
    assert {r[0]["deduped"] for r in (other_check, other_summary)} == {False}
    assert _count(conn, "tax_review_items") == 3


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
    assert result["data"]["next"] == "finance_cli tax review item-add --summary <summary> --commit"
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
    assert bare["data"]["next"] == "finance_cli tax review disposition --item <item_id> --action <action> --rationale <why> --commit"
    assert bare["data"]["would_change"] == 0

    _dispose(conn, item["id"], "fix")
    assert _error(lambda: _dispose(conn, item["id"], "fix")).error_code == "item_not_open"
    assert _count(conn, "tax_review_dispositions") == 1


# ---------------------------------------------------------------------------
# NO_GO and verdict-driven states
# ---------------------------------------------------------------------------


def test_no_go_verdict_blocks_handoff_until_its_blockers_are_dispositioned(conn, tmp_path: Path, capsys) -> None:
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
    submitted = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="Do not file this version yet."))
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
    conn.commit()
    # 04 W3: a NO_GO passes once the user decided each blocker; the gate and the handoff say that, and only that.
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert gate.startswith("Tax review gate TY2025: passed on the user's decisions (can_hand_off=True)")
    assert "The reviewer did not approve this version (verdict NO_GO)" in gate and "waived (can_hand_off" not in gate
    assert '-- you said: "I read the finding and accept it"; if this is wrong: amend (owner: user).' in gate
    code, preview = _cli(capsys, "tax", "handoff", "--year", "2025", "--gate", "send")
    code, committed = _cli(capsys, "tax", "handoff", "--year", "2025", "--gate", "send", "--commit", "--reason", "user waived the finding")
    for report in (preview, committed):
        assert "the reviewer did not approve this version (verdict NO_GO). The gate passed because you decided each of the reviewer's blockers" in report
        assert '- Unsubstantiated large expense -- you said: "I read the finding and accept it"; if this is wrong: amend (owner: user).' in report
        assert "Do not file this version yet" not in report and "PASSED" not in report
    assert "gate passed on the user's decisions (the reviewer's verdict is NO_GO)" in preview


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


def test_review_plan_names_the_preparer_from_its_flags(conn) -> None:
    _freeze(conn)
    author = {"author_run": "run-1", "author_provider": "anthropic", "author_model": "claude-opus"}
    preview = tax_review.handle_review_plan(_ns(command_name="tax.review.plan", **author), conn)
    assert preview["data"]["work_order"]["author"] == {"run": "run-1", "provider": "anthropic", "model_id": "claude-opus"}
    assert preview["data"]["next"] == (
        "finance_cli tax review plan --year 2025 --author-run run-1 --author-provider anthropic "
        "--author-model claude-opus --commit"
    )
    tax_review.handle_review_plan(_ns(commit=True, reason="request review", **author), conn)
    row = conn.execute("SELECT author_run, author_provider, author_model FROM tax_reviews").fetchone()
    assert tuple(row) == ("run-1", "anthropic", "claude-opus")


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
        _ns(payment_id=payment_id, verification="agency_record", designated_year=YEAR, evidence_sha256=agency_record(conn), commit=True, reason="IRS transcript shows the payment"), conn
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
    _add_payment(conn, verification="agency_record", designated_year=YEAR, origin="user", evidence_sha256=agency_record(conn))
    checks = _payment_checks(
        conn,
        tmp_path,
        _row("payment.extension_a", 250_000, title=PAYMENT_PAGE),
        _row("payment.extension_b", 250_000, title=PAYMENT_PAGE),
    )
    assert checks["D4"]["status"] == "fail"
    assert [f["summary"].count("duplicate_readback_payment") for f in checks["D4"]["findings"]] == [1]


def test_payment_matched_by_entry_key_token_and_included_in_fingerprint(conn, tmp_path: Path) -> None:
    payment_id = _add_payment(conn, verification="agency_record", designated_year=YEAR, origin="user", evidence_sha256=agency_record(conn))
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


def test_a_waiver_carries_over_to_a_re_review_until_the_facts_change(conn, tmp_path: Path) -> None:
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

    # Same snapshot and readback: the re-review's identical blocker is the waived item, not a duplicate.
    second = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[finding], summary_plain="Second NO_GO."))
    second_item = second["data"]["items_opened"][0]
    assert second_item["deduped"] is True and second_item["id"] == first_item["id"]
    assert conn.execute("SELECT COUNT(*) FROM tax_review_items WHERE check_id = 'A3'").fetchone()[0] == 1

    # A new readback changes the version the waiver was decided on: the same item reads as open again
    # (its waiver lapsed) and needs a fresh decision; no duplicate item is opened.
    changed = _readback(diagnostics=[{"page_title": TITLE + "Diagnostics", "text_sha256": "9" * 64}, {"page_title": TITLE + "Diagnostics 2", "text_sha256": "8" * 64}])
    new_readback_sha = _verify(conn, tmp_path, changed, name="readback2.json")["data"]["readback_sha256"]
    _packet(conn)
    third = _submit(conn, tmp_path, _verdict(snapshot, new_readback_sha, verdict="NO_GO", findings=[finding], summary_plain="Third NO_GO."))
    third_item = third["data"]["items_opened"][0]
    assert third_item["deduped"] is True and third_item["id"] == first_item["id"]
    [lapsed] = [item for item in tax_review.gate_status(conn, YEAR)["open_items"] if item["id"] == first_item["id"]]
    assert lapsed["recorded_status"] == "waived" and lapsed["lapsed"] == "waived for an earlier version - needs a fresh decision"
    status = tax_review.gate_status(conn, YEAR)
    assert status["verdict"] == "NO_GO" and status["can_hand_off"] is False
    assert _error(lambda: tax_review.handle_handoff(_ns(gate="send", commit=True, reason="try"), conn)).error_code == "gate_blocked"


def test_a_second_not_performed_reason_for_the_same_check_keeps_one_item(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    checks = [{"id": cid, "mode": "agent", "status": "pass", "notes": "ok"} for cid in ("A2", "A3", "A4", "A6", "A7", "A9")]
    first = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", checks=checks, not_performed=[{"check_id": "A5", "reason": "No CA checklist ships."}]))
    item_id = next(item["id"] for item in first["data"]["items_opened"] if item["check_id"] == "A5")
    second = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", checks=checks, not_performed=[{"check_id": "A5", "reason": "CA still has no item-level checklist."}]))
    assert [(item["id"], item["deduped"]) for item in second["data"]["items_opened"] if item["check_id"] == "A5"] == [(item_id, True)]
    assert conn.execute("SELECT COUNT(*) FROM tax_review_items WHERE check_id = 'A5'").fetchone()[0] == 1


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

    # A later verdict that does not name the items does not confirm a fix; the refusal names the item and the verdict needed.
    unnamed = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[]))
    err = _error(lambda: _dispose(conn, blocker_id, "fix"))
    assert err.error_code == "fix_requires_reviewer_confirmation" and unnamed["data"]["review_id"]
    assert f'{{"item_id": "{blocker_id}"' in err.user_message and "resolves" in err.user_message

    # A later verdict that lists them in `resolves` confirms the fix.
    resolves = [{"item_id": item_id, "notes": "Receipt seen and line corrected."} for item_id in (blocker_id, adv["id"], adv_with_old_rev["id"])]
    confirming = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[], resolves=resolves))
    confirming_id = confirming["data"]["review_id"]
    fixed = _dispose(conn, blocker_id, "fix")
    assert fixed["data"]["status"] == "fixed"
    assert conn.execute("SELECT evidence_ref FROM tax_review_dispositions WHERE item_id = ?", (blocker_id,)).fetchone()[0] == f"tax_reviews:{confirming_id}"
    assert _dispose(conn, adv["id"], "fix")["data"]["status"] == "fixed"
    assert _dispose(conn, adv_with_old_rev["id"], "fix")["data"]["status"] == "fixed"
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True


def test_the_user_can_restate_a_waiver_and_only_the_current_words_are_quoted(conn, tmp_path: Path) -> None:
    _reviewed(conn, tmp_path)
    item = _open_item(conn, "Estimated payments not reconciled", source="advisor", kind="advisor_blocker", severity="blocker")
    first = _dispose(conn, item["id"], "waive", by="user", user_ack="I have made no payment", amendment_plan=WAIVER_PLAN)

    # Only the user restates; any other second disposition on a waived item is still refused, with the restate path named.
    err = _error(lambda: _dispose(conn, item["id"], "waive", by="agent"))
    assert err.error_code == "item_not_open" and "--action waive --by user" in err.user_message
    assert _error(lambda: _dispose(conn, item["id"], "fix")).error_code == "item_not_open"

    restated = "I made one $500 estimated payment"
    preview = tax_review.handle_review_disposition(
        _ns(item_id=item["id"], action="waive", by="user", user_ack=restated, amendment_plan=WAIVER_PLAN, rationale="restated"), conn
    )
    assert "would supersede the user's earlier statement" in preview["cli_report"]
    second = _dispose(conn, item["id"], "waive", by="user", user_ack=restated, amendment_plan=WAIVER_PLAN)
    assert second["data"]["status"] == "waived"

    # Append-only: both statements stay; the earlier one is marked superseded, by which disposition and when.
    assert conn.execute("SELECT COUNT(*) FROM tax_review_dispositions WHERE item_id = ?", (item["id"],)).fetchone()[0] == 2
    manifest = tax_review.build_presend_packet(conn, YEAR)["manifest"]
    by_id = {entry["id"]: entry for entry in manifest["dispositions"]}
    old = by_id[first["data"]["disposition_id"]]
    assert old["user_ack"] == "I have made no payment" and old["superseded_by"] == second["data"]["disposition_id"] and old["superseded_at"]
    assert by_id[second["data"]["disposition_id"]]["superseded_by"] is None
    [waiver] = [entry for entry in manifest["waivers"] if entry["item_id"] == item["id"]]
    assert waiver["user_ack"] == restated and waiver["superseded"][0]["disposition_id"] == first["data"]["disposition_id"]

    # The gate, the packet and the handoff message quote only the current words and say an earlier statement was superseded.
    reports = [
        tax_review.handle_gate(_ns(), conn)["cli_report"],
        tax_review.handle_presend_packet(_ns(), conn)["cli_report"],
        tax_review.handle_handoff(_ns(gate="send"), conn)["data"]["handoff_message"],
    ]
    for report in reports:
        assert f'"{restated}"' in report and "I have made no payment" not in report
        assert "an earlier statement was superseded" in report


def _raw_item(conn, item_id: str, status: str, summary: str = "Estimated payments not reconciled") -> None:
    """An item written as ledgers from before one-item-per-(check, reason) could hold it."""
    conn.execute(
        "INSERT INTO tax_review_items (id, review_id, year, source, kind, severity, check_id, summary, evidence_json, status)"
        " VALUES (?, NULL, ?, 'advisor', 'advisor_blocker', 'blocker', NULL, ?, '[]', ?)",
        (item_id, YEAR, summary, status),
    )
    conn.commit()


def test_an_older_duplicate_is_superseded_by_the_newer_item_and_needs_no_decision(conn, tmp_path: Path) -> None:
    _reviewed(conn, tmp_path)
    _raw_item(conn, "tri_aa01", "waived")  # an earlier version's item, its waiver not current
    _raw_item(conn, "tri_aa02", "open")  # the newer item for the same check and reason
    status = tax_review.gate_status(conn, YEAR)
    assert [item["id"] for item in status["open_items"]] == ["tri_aa02"]
    assert [b["item_id"] for b in status["blockers"] if b.get("item_id")] == ["tri_aa02"]
    assert status["superseded_items"] == [
        {"item_id": "tri_aa01", "summary": "Estimated payments not reconciled", "recorded_status": "waived", "superseded_by": "tri_aa02"}
    ]
    assert "  - tri_aa01 -> tri_aa02: Estimated payments not reconciled" in tax_review.handle_gate(_ns(), conn)["cli_report"]
    err = _error(lambda: _dispose(conn, "tri_aa01", "waive", by="user", user_ack="x", amendment_plan=WAIVER_PLAN))
    assert err.error_code == "item_not_open" and "superseded by tri_aa02" in err.user_message

    _dispose(conn, "tri_aa02", "waive", by="user", user_ack="I reconciled them myself", amendment_plan=WAIVER_PLAN)
    message = tax_review.handle_handoff(_ns(gate="send"), conn)["data"]["handoff_message"]
    assert message.count("Estimated payments not reconciled") == 1


def test_after_the_handoff_a_lapsed_decision_it_rested_on_is_information_not_a_blocker(conn, tmp_path: Path) -> None:
    from finance_cli import tax_closeout

    _reviewed(conn, tmp_path)
    item = _open_item(conn, "Estimated payments not reconciled", source="advisor", kind="advisor_blocker", severity="blocker")
    waived = _dispose(conn, item["id"], "waive", by="user", user_ack="I reconciled them myself", amendment_plan=WAIVER_PLAN)
    tax_review.handle_handoff(_ns(gate="send", commit=True, reason="hand off"), conn)
    # The decision now reads as made for an earlier version (e.g. a ledger whose decision predates the version record).
    conn.execute(
        "UPDATE ledger_batches SET selector_json = json_set(selector_json, '$.decided_on.snapshot_sha256', ?) WHERE id = ?",
        ("sha256:" + "1" * 64, waived["data"]["batch_id"]),
    )
    conn.commit()
    status = tax_review.gate_status(conn, YEAR)
    assert status["status"] == "handed_off" and status["blockers"] == []
    assert [entry["item_id"] for entry in status["handoff_rested_on_lapsed"]] == [item["id"]]
    report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert report.startswith(f"Tax review gate TY{YEAR}: handed off (the handoff for snapshot")
    assert "can_hand_off" not in report and "For information: the handoff rested on these decisions" in report
    checklist = {entry["id"]: entry for entry in tax_closeout.build_checklist(conn, YEAR)}
    assert checklist["handoff_decision_lapsed"]["status"] == "info" and checklist["handoff_decision_lapsed"]["priority"] == "P2"
    assert "handoff rested on a decision made for an earlier version" in checklist["handoff_decision_lapsed"]["summary"]
    assert "open_review_items" not in checklist
    # The packet, the work order and D10 read the same handed-off state as the gate.
    packet = tax_review.handle_presend_packet(_ns(), conn)
    assert packet["data"]["manifest"]["decisions_needing_fresh_decision"] == []
    assert [entry["item_id"] for entry in packet["data"]["manifest"]["handoff_rested_on_lapsed"]] == [item["id"]]
    assert "Needs a fresh decision" not in packet["cli_report"] and "For information: the handoff rested on these decisions" in packet["cli_report"]
    plan = tax_review.handle_review_plan(_ns(), conn)
    assert plan["data"]["work_order"]["open_prior_items"] == []
    assert [entry["item_id"] for entry in plan["data"]["work_order"]["handoff_rested_on_lapsed"]] == [item["id"]]
    assert _checks(conn)["D10"]["status"] == "pass"
    # A new handoff would need the lapsed decision made again; the refusal names it rather than "0 blockers".
    err = _error(lambda: tax_review.handle_handoff(_ns(gate="send"), conn))
    assert err.error_code == "gate_blocked" and item["id"] in {b.get("item_id") for b in err.context["blockers"]}


def test_review_plan_cli_names_each_failing_check_and_the_d6_comparison(conn, tmp_path: Path) -> None:
    _freeze(conn)
    report = tax_review.handle_review_plan(_ns(), conn)["cli_report"]
    assert "Deterministic checks to know about:" in report
    assert "  D1 failing (" in report and "    - D1: No committed `tax entry verify` result exists for the latest snapshot" in report
    assert "  D6 not applicable: Not evaluated: no year-over-year line had figures on both sides. Compared 0 of 4" in report


def _a3_finding(severity: str) -> dict[str, Any]:
    return {"id": "F-001", "check_id": "A3", "severity": severity, "title": "Unsupported $73.19 supplies deduction", "recommended_action": "fix"}


def _a3_items(conn) -> list[Any]:
    return conn.execute("SELECT * FROM tax_review_items WHERE check_id = 'A3'").fetchall()


def test_a_later_verdict_escalating_minor_to_blocker_blocks_the_gate_on_the_same_item(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    first = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", findings=[_a3_finding("minor")]))
    item_id = first["data"]["items_opened"][0]["id"]
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    preview = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[_a3_finding("blocker")]), commit=False)
    assert f"  severity minor -> blocker: {item_id} Unsupported $73.19 supplies deduction" in preview["cli_report"]
    assert "D10" in preview["data"]["deterministic_failures"]
    second = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[_a3_finding("blocker")]))
    opened = second["data"]["items_opened"][0]
    assert opened["id"] == item_id and opened["deduped"] is True and opened["severity"] == "blocker"
    [row] = _a3_items(conn)  # no duplicate item
    change = [entry for entry in json.loads(row["evidence_json"]) if entry.get("kind") == "severity_change"]
    assert change == [{"kind": "severity_change", "from": "minor", "to": "blocker", "source": "reviewer", "review_id": second["data"]["review_id"], "at": change[0]["at"]}]
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is False and item_id in {b.get("item_id") for b in status["blockers"]}
    plan = tax_review.handle_review_plan(_ns(), conn)["data"]["work_order"]["open_prior_items"]
    assert [entry["severity"] for entry in plan if entry["item_id"] == item_id] == ["blocker"]


def test_a_waiver_made_at_a_lower_severity_lapses_when_escalated_and_a_downgrade_keeps_it(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    first = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", findings=[_a3_finding("minor")]))
    item_id = first["data"]["items_opened"][0]["id"]
    _dispose(conn, item_id, "waive", by="user", user_ack="Minor; I accept it", amendment_plan=WAIVER_PLAN)

    preview = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[_a3_finding("blocker")]), commit=False)
    assert (
        f"  raised minor -> blocker: {item_id} Unsupported $73.19 supplies deduction (it was waived at minor; that decision lapses "
        "and the user decides again at blocker)"
    ) in preview["cli_report"]
    assert "already waived, kept" not in preview["cli_report"]
    _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[_a3_finding("blocker")]))
    [item] = [entry for entry in tax_review.gate_status(conn, YEAR)["open_items"] if entry["id"] == item_id]
    assert item["recorded_status"] == "waived" and item["lapsed"] == "decided when this was minor; it is now blocker - needs a fresh decision"
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is False

    # A fresh decision at the new severity holds; a later downgrade leaves it standing.
    _dispose(conn, item_id, "waive", by="user", user_ack="I accept the blocker risk", amendment_plan=WAIVER_PLAN)
    gate_report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert "(Decided again at blocker severity; the earlier decision was made when this was minor.)" in gate_report
    assert "This restates your decision" not in gate_report
    _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", findings=[_a3_finding("minor")]))
    [row] = _a3_items(conn)
    assert row["severity"] == "minor" and row["status"] == "waived"
    assert all(entry["id"] != item_id for entry in tax_review.gate_status(conn, YEAR)["open_items"])


def test_a_blocker_waiver_stands_when_a_later_verdict_downgrades_it_and_re_adding_cannot_downgrade(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    first = _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="NO_GO", findings=[_a3_finding("blocker")]))
    item_id = first["data"]["items_opened"][0]["id"]
    # Re-adding the item at a lower severity (not a verdict) never weakens it.
    tax_review.handle_review_item_add(
        _ns(source="user", kind="finding", severity="minor", check_id="A3", summary="Unsupported $73.19 supplies deduction", commit=True, reason="re-add"),
        conn,
    )
    assert _a3_items(conn)[0]["severity"] == "blocker"
    _dispose(conn, item_id, "waive", by="user", user_ack="I accept it", amendment_plan=WAIVER_PLAN)
    _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", findings=[_a3_finding("minor")]))
    [row] = _a3_items(conn)
    assert row["severity"] == "minor" and row["status"] == "waived"
    assert all(entry["id"] != item_id for entry in tax_review.gate_status(conn, YEAR)["open_items"])


def test_a_verdict_may_resolve_only_open_items_of_its_year(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    err = _error(lambda: _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO", findings=[], resolves=[{"item_id": "tri_0abc", "notes": "x"}])))
    assert err.error_code == "invalid_resolves" and "tri_0abc, which does not exist" in err.user_message


def test_work_order_lists_open_prior_items_for_the_reviewer(conn, tmp_path: Path) -> None:
    _freeze(conn)
    item = _open_item(conn, "Advisor blocker", source="advisor", kind="advisor_blocker", severity="blocker")
    plan = tax_review.handle_review_plan(_ns(), conn)
    assert [entry["item_id"] for entry in plan["data"]["work_order"]["open_prior_items"]] == [item["id"]]
    assert plan["data"]["work_order"]["open_prior_items"][0]["fix_needs_resolves"] is True
    assert f"  {item['id']} [blocker] Advisor blocker" in plan["cli_report"]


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


# ---------------------------------------------------------------------------
# After the handoff: the filed return stays filed
# ---------------------------------------------------------------------------


def _cli(capsys, *argv: str) -> tuple[int, str]:
    code = main([*argv, "--format", "cli"])
    out = capsys.readouterr().out
    return code, "\n".join(line for line in out.splitlines() if not line.startswith("DB target:"))


def _handed_off_real(conn, tmp_path: Path) -> dict[str, Any]:
    """A real freeze of this ledger (one business expense), its matching readback, a GO review and the handoff."""
    conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
    conn.execute("INSERT INTO categories (id, name) VALUES ('cat_a', 'Supplies'), ('cat_b', 'Office')")
    conn.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, category_id)"
        " VALUES ('txn_old', 'acct', 'txn_old', '2025-03-01', 'Paper', -2500, 'manual', 'cat_a')"
    )
    conn.commit()
    payload = tax_bridge.freeze_filing_export(conn, YEAR, allow_blockers=True, reason="test freeze")
    conn.commit()
    snapshot = {"id": payload["snapshot"]["id"], "sha256": payload["snapshot"]["sha256"]}
    rows = [_row(entry["entry_key"], entry["amount_cents"]) for entry in payload["entry_payload"] if entry.get("amount_cents") is not None]
    readback_sha = _verify(conn, tmp_path, _readback(rows))["data"]["readback_sha256"]
    _packet(conn)
    _submit(conn, tmp_path, _verdict(snapshot, readback_sha))
    tax_review.handle_handoff(_ns(gate="send", commit=True, reason="hand off"), conn)
    conn.commit()
    return snapshot


PAYMENT_AFTER_FILING = (
    "recorded after filing: 1 payment(s) (US-FED estimated Q2 $100.00 paid 2025-06-15) - the filed return did not include them; "
    "amend or carry to next year."
)


def test_changes_recorded_after_the_handoff_are_differences_from_the_filed_return(conn, tmp_path: Path, capsys) -> None:
    snapshot = _handed_off_real(conn, tmp_path)
    code, verify = _cli(capsys, "tax", "filing-export", "--verify", snapshot["id"])
    assert code == 0 and f"Filing snapshot {snapshot['id']}: filed (handed off " in verify and "Nothing was recorded after filing." in verify

    # The closeout payment as the guide's Phase 9 records it.
    code, _ = _cli(
        capsys, "tax", "payments", "add", "--year", "2025", "--jurisdiction", "US-FED", "--kind", "estimated", "--period-label", "Q2",
        "--amount-cents", "10000", "--paid-on", "2025-06-15", "--designated-year", "2025", "--method", "check",
        "--verification", "user_attested", "--commit", "--reason", "payment found at closeout",
    )
    assert code == 0
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert gate.startswith("Tax review gate TY2025: handed off") and "Review: HANDED_OFF" in gate
    assert "STALE" not in gate and "re-freeze" not in gate
    assert PAYMENT_AFTER_FILING in gate and "the product has no amendment workflow" in gate
    code, verify = _cli(capsys, "tax", "filing-export", "--verify", snapshot["id"])
    assert "filed (handed off" in verify and PAYMENT_AFTER_FILING in verify and "stale" not in verify
    code, checklist = _cli(capsys, "tax", "closeout", "checklist", "--year", "2025")
    assert checklist.startswith("tax closeout checklist 2025:") and "0 P0 finding(s)" in checklist
    assert "P0 passed         snapshot_hash_mismatch" in checklist
    assert "P2 info           changed_since_filing: recorded after filing: 1 payment(s) (US-FED estimated Q2 $100.00" in checklist
    code, prep = _cli(capsys, "tax", "prep", "status", "--year", "2025")
    assert PAYMENT_AFTER_FILING in prep

    # Every other input of the filed snapshot reads the same way: a return-fact answer, a recategorization, a new import.
    tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_prop", status="attested", source="user")
    conn.execute("UPDATE transactions SET category_id = 'cat_b' WHERE id = 'txn_old'")
    conn.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)"
        " VALUES ('txn_new', 'acct', 'txn_new', '2025-07-01', 'Imported later', -1000, 'manual')"
    )
    conn.commit()
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert gate.startswith("Tax review gate TY2025: handed off") and "STALE" not in gate
    assert "recorded after filing: return facts (intake answers) changed: business.entity_type - the filed return used the earlier answers" in gate
    assert "recorded after filing: 2 ledger row(s) in 2025 changed (new imports, edits or recategorization: txn_new, txn_old)" in gate
    code, readiness = _cli(capsys, "tax", "readiness", "--year", "2025")
    assert f"Snapshot {snapshot['id']}: filed (the handed-off return)" in readiness and "stale" not in readiness
    assert "For a new or amended filing only (none of this blocks the filed return): blockers:" in readiness

    # Only freezing a new snapshot (a new or amended filing, on purpose) starts the review cycle again.
    tax_bridge.freeze_filing_export(conn, YEAR, allow_blockers=True, reason="amend")
    conn.commit()
    new_snapshot = conn.execute("SELECT id, version FROM tax_filing_snapshots ORDER BY version DESC LIMIT 1").fetchone()
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert "handed off" not in gate.splitlines()[0] and "The review is STALE (snapshot_changed" in gate
    assert (
        f"TY2025 was handed off on 2026-04-01T12:00:00-04:00 for snapshot {snapshot['id']}; a new filing was started by freezing "
        f"snapshot {new_snapshot['id']} (version {new_snapshot['version']}), and this gate is for that new filing."
    ) in gate
    # The snapshot that was handed off keeps reading as the filed return, superseded by the new freeze.
    code, verify = _cli(capsys, "tax", "filing-export", "--verify", snapshot["id"])
    assert (
        f"Filing snapshot {snapshot['id']}: filed (handed off 2026-04-01T12:00:00-04:00); this is the filed return, superseded by "
        f"snapshot {new_snapshot['id']} (version {new_snapshot['version']}) frozen for a new filing."
    ) in verify and "stale" not in verify


def test_a_closed_out_year_keeps_reading_closed_out_after_a_late_payment(conn, tmp_path: Path, capsys) -> None:
    from finance_cli import tax_closeout

    _handed_off_real(conn, tmp_path)
    tax_closeout.handle_closeout_record_filing(Namespace(year=YEAR, jurisdiction="US-FED", status="accepted", commit=True, reason="accepted"), conn)
    code, finalized = _cli(capsys, "tax", "closeout", "finalize", "--year", "2025", "--commit", "--reason", "close out")
    assert code == 0 and "as final" in finalized
    code, _ = _cli(
        capsys, "tax", "payments", "add", "--year", "2025", "--jurisdiction", "US-FED", "--kind", "estimated", "--period-label", "Q2",
        "--amount-cents", "10000", "--paid-on", "2025-06-15", "--designated-year", "2025", "--method", "check",
        "--verification", "user_attested", "--commit", "--reason", "payment found at closeout",
    )
    assert code == 0
    code, prep = _cli(capsys, "tax", "prep", "status", "--year", "2025")
    assert "TY2025 is closed out (closeout version 1" in prep and PAYMENT_AFTER_FILING in prep
    code, checklist = _cli(capsys, "tax", "closeout", "checklist", "--year", "2025")
    assert "P2 info           changed_since_filing:" in checklist and "P0 passed         snapshot_hash_mismatch" in checklist
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert gate.startswith("Tax review gate TY2025: handed off") and PAYMENT_AFTER_FILING in gate


def test_a_review_requested_after_the_handoff_is_a_new_review_of_the_filed_return(conn, tmp_path: Path, capsys) -> None:
    snapshot = _handed_off_real(conn, tmp_path)
    tax_review.handle_gate_event_record(_ns(event_type="submitted", jurisdiction="federal", at="2026-04-02T09:00:00Z", commit=True, reason="sent"), conn)
    conn.commit()
    code, plan = _cli(
        capsys, "tax", "review", "plan", "--year", "2025", "--author-run", "run-2", "--author-provider", "anthropic",
        "--author-model", "claude-author", "--commit", "--reason", "second look",
    )
    assert code == 0 and f"TY2025 is already handed off (snapshot {snapshot['id']}" in plan
    assert "Requesting a review now opens a new review of the filed return" in plan
    later_id = conn.execute("SELECT id FROM tax_reviews WHERE state = 'REVIEW_REQUESTED'").fetchone()["id"]
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert gate.startswith("Tax review gate TY2025: handed off")
    assert f"A new review was requested after the handoff ({later_id}, REVIEW_REQUESTED)" in gate
    assert f"The new review {later_id} has 3 blocker(s) before a new handoff:" in gate and "  recorded: submitted federal at " in gate
    code, checklist = _cli(capsys, "tax", "closeout", "checklist", "--year", "2025")
    header = checklist.splitlines()[0]
    p0_lines = [line for line in checklist.splitlines()[1:] if line.startswith("  P0 ") and " passed " not in line]
    assert header.endswith(f"{len(p0_lines)} P0 finding(s)") or f"{len(p0_lines)} P0 finding(s) (" in header


def test_the_no_review_request_refusal_prints_the_author_flags_as_placeholders(conn, tmp_path: Path) -> None:
    snapshot = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    path = _write(tmp_path, "verdict.json", _verdict(snapshot, readback_sha))
    err = _error(lambda: tax_review.handle_review_submit(_ns(file=path), conn))
    plan = err.next_steps[0]
    assert plan == (
        "finance_cli tax review plan --year 2025 --author-run <author run id> --author-provider <author provider> "
        "--author-model <author model id> --commit --reason <reason>"
    )
    # Run as printed, the placeholder rule refuses it.
    refused = _error(lambda: tax_review.handle_review_plan(
        _ns(author_run="<author run id>", author_provider="<author provider>", author_model="<author model id>", commit=True, reason="x"), conn
    ))
    assert refused.error_code == "placeholder_text" and refused.context["flag"] == "--author-run"


def test_a_second_review_of_the_same_snapshot_supersedes_the_first(conn, tmp_path: Path) -> None:
    finding = {"id": "F-001", "check_id": "A3", "severity": "major", "title": "Receipt missing", "recommended_action": "fix"}
    snapshot, readback_sha, first = _reviewed(conn, tmp_path, verdict="GO_WITH_CONDITIONS", findings=[finding])
    assert first["data"]["state"] == "OPEN_ITEMS"
    second = _submit(conn, tmp_path, _verdict(snapshot, readback_sha))
    assert second["data"]["superseded_reviews"] == [{"review_id": first["data"]["review_id"], "was": "OPEN_ITEMS"}]
    assert f"Review {first['data']['review_id']} (OPEN_ITEMS) of the same snapshot is superseded by this one" in second["cli_report"]
    state = conn.execute("SELECT state FROM tax_reviews WHERE id = ?", (first["data"]["review_id"],)).fetchone()["state"]
    assert state == "STALE"


def _reviewed_real(conn, tmp_path: Path) -> dict[str, Any]:
    """A real freeze of this ledger, its matching readback, and a GO review (no handoff yet)."""
    conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
    conn.execute("INSERT INTO categories (id, name) VALUES ('cat_a', 'Supplies'), ('cat_b', 'Office')")
    conn.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, category_id)"
        " VALUES ('txn_old', 'acct', 'txn_old', '2025-03-01', 'Paper', -2500, 'manual', 'cat_a')"
    )
    conn.commit()
    return _review_real_freeze(conn, tmp_path)


def _review_real_freeze(conn, tmp_path: Path) -> dict[str, Any]:
    payload = tax_bridge.freeze_filing_export(conn, YEAR, allow_blockers=True, reason="test freeze")
    conn.commit()
    snapshot = {"id": payload["snapshot"]["id"], "sha256": payload["snapshot"]["sha256"]}
    rows = [_row(entry["entry_key"], entry["amount_cents"]) for entry in payload["entry_payload"] if entry.get("amount_cents") is not None]
    readback_sha = _verify(conn, tmp_path, _readback(rows))["data"]["readback_sha256"]
    _packet(conn)
    _submit(conn, tmp_path, _verdict(snapshot, readback_sha, verdict="GO_WITH_CONDITIONS", findings=[
        {"id": "F-001", "check_id": "A3", "severity": "blocker", "title": "Receipt missing", "recommended_action": "fix"}
    ]))
    for item in tax_review.gate_status(conn, YEAR)["open_items"]:
        _dispose(conn, item["id"], "waive", by="user", user_ack="I accept it", amendment_plan=WAIVER_PLAN)
    conn.commit()
    return snapshot


def test_books_changed_after_the_freeze_block_the_gate_and_the_handoff_until_a_new_freeze_and_review(conn, tmp_path: Path, capsys) -> None:
    snapshot = _reviewed_real(conn, tmp_path)
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    # A recategorization after the freeze, before any handoff.
    conn.execute("UPDATE transactions SET category_id = 'cat_b' WHERE id = 'txn_old'")
    conn.commit()
    books_line = "1 ledger row(s) in 2025 changed (new imports, edits or recategorization: txn_old)"
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert gate.startswith("Tax review gate TY2025: open (can_hand_off=False)")
    assert f"[G0/D12] The books changed after the freeze: {books_line}; freeze again and request a new review." in gate
    assert "Review: STALE" in gate and "   Run: finance_cli tax filing-export --year 2025 --freeze" in gate
    code, verify = _cli(capsys, "tax", "filing-export", "--verify", snapshot["id"])
    assert f"Filing snapshot {snapshot['id']}: stale; changed row ids: txn_old" in verify
    assert f"The books changed after the freeze: {books_line}; freeze again" in verify
    code, readiness = _cli(capsys, "tax", "readiness", "--year", "2025")
    assert f"Snapshot {snapshot['id']}: stale; the books changed after the freeze: {books_line}" in readiness
    code, refused = _cli(capsys, "tax", "handoff", "--year", "2025", "--gate", "send", "--commit", "--reason", "send")
    assert code != 0 and "gate_blocked" in refused and "The books changed after the freeze" in refused
    assert conn.execute("SELECT COUNT(*) FROM tax_gate_events WHERE event = 'handoff_issued'").fetchone()[0] == 0

    # Freezing again starts a new review cycle on the new snapshot; once reviewed, the gate passes.
    _review_real_freeze(conn, tmp_path)
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is True and all(blocker["id"] != "books_changed" for blocker in status["blockers"])


def test_long_change_lists_count_the_rest_and_facts_are_named(conn, tmp_path: Path) -> None:
    _reviewed_real(conn, tmp_path)
    for index in range(7):
        conn.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)"
            f" VALUES ('txn_{index}', 'acct', 'txn_{index}', '2025-05-0{index + 1}', 'New', -100, 'manual')"
        )
    tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_prop", status="attested", source="user")
    conn.commit()
    [blocker] = [blocker for blocker in tax_review.gate_status(conn, YEAR)["blockers"] if blocker["id"] == "books_changed"]
    assert "7 ledger row(s) in 2025 changed (new imports, edits or recategorization: txn_0, txn_1, txn_2, txn_3, txn_4, and 2 more)" in blocker["summary"]
    assert "return facts (intake answers) changed: business.entity_type" in blocker["summary"]


def test_a_verdict_for_an_earlier_snapshot_is_refused_toward_the_request_open_for_the_new_one(conn, tmp_path: Path, capsys) -> None:
    first = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    old_verdict = _write(tmp_path, "old-verdict.json", _verdict(first, readback_sha))
    second = _freeze(conn, version=2)
    _verify(conn, tmp_path, name="readback-2.json")
    conn.commit()

    # No request is open for the new snapshot yet: request one, with the author identity to fill in.
    code, refused = _cli(capsys, "tax", "review", "submit", "--year", "2025", "--file", old_verdict, "--commit", "--reason", "submit")
    assert code != 0 and "snapshot_mismatch" in refused and f"latest frozen snapshot {second['id']}" in refused
    assert (
        "Next: finance_cli tax review plan --year 2025 --author-run <author run id> --author-provider <author provider> "
        "--author-model <author model id> --commit --reason <reason>"
    ) in refused

    # The request for the new snapshot is open: what it needs is a verdict that reviewed that snapshot.
    _request_review(conn)
    conn.commit()
    request_id = conn.execute("SELECT id FROM tax_reviews WHERE state = 'REVIEW_REQUESTED'").fetchone()["id"]
    code, refused = _cli(capsys, "tax", "review", "submit", "--year", "2025", "--file", old_verdict, "--commit", "--reason", "submit")
    assert code != 0 and "snapshot_mismatch" in refused
    assert (
        f"Review request {request_id} is open for snapshot {second['id']} and needs a verdict that reviewed that snapshot "
        f"(snapshot_sha256 {second['sha256']})"
    ) in refused
    assert "Next: finance_cli tax review submit --year 2025 --file <verdict.json> --commit --reason <reason>" in refused
    assert "tax review plan --year 2025 --commit" not in refused


def test_what_the_product_does_not_cover_for_this_return_is_said_where_it_is_seen(conn, tmp_path: Path, capsys, monkeypatch) -> None:
    for key, value in (("identity.state", "CA"), ("business.payments_requiring_1099", True), ("home_office.method", "simplified")):
        tax_profile.set_fact(conn, YEAR, key, value, status="attested", source="user")
    conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
    conn.execute("INSERT INTO categories (id, name) VALUES ('cat_dep', 'Depreciation')")
    conn.execute(
        "INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, tax_year) VALUES ('map_dep', 'cat_dep', 'Depreciation and section 179', '13', ?)",
        (YEAR,),
    )
    depreciation = "cat_dep"
    conn.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, category_id, use_type)"
        " VALUES ('txn_laptop', 'acct', 'txn_laptop', '2025-07-12', 'Laptop', -190000, 'manual', ?, 'Business')",
        (depreciation,),
    )
    conn.commit()
    snapshot = _review_real_freeze(conn, tmp_path)
    version = conn.execute("SELECT version FROM tax_filing_snapshots WHERE id = ?", (snapshot["id"],)).fetchone()["version"]
    equipment = "Equipment on Schedule C line 13 (1 row(s): 2025-07-12 Laptop cost $1,900.00, business share 100% (txn_laptop))"
    statement = f"I reviewed this CA state return, snapshot {snapshot['id']} (version {version}), myself, and I accept it as it will be filed."
    reports = {
        "readiness": _cli(capsys, "tax", "readiness", "--year", "2025")[1],
        "freeze": _cli(capsys, "tax", "filing-export", "--year", "2025")[1],
        "packet": _cli(capsys, "tax", "presend-packet", "--year", "2025")[1],
        "plan": _cli(capsys, "tax", "review", "plan", "--year", "2025")[1],
    }
    for place, report in reports.items():
        assert equipment in report and "no Form 4562" in report, place
        assert "CA state return: this product computes no CA tax, no CA penalties or interest" in report and f'"{statement}"' in report, place
        assert "California independent-contractor reporting to the EDD (form DE 542) is not checked." in report, place
        assert "simplified method can be elected only on a timely filed original return" not in report, place  # not late yet
    assert "The product does not check these for this return; a finding on one is the user's decision" in reports["plan"]

    # Check A5 on a state with no checklist: the gate prints the statement the user makes.
    a5 = _open_item(conn, "Required check A5 was not performed: no CA checklist ships", check_id="A5")
    conn.commit()
    code, gate = _cli(capsys, "tax", "gate", "--year", "2025")
    assert f'The user says, in their own words: "{statement}" - record those words as the waiver\'s --user-ack.' in gate
    _dispose(conn, a5["id"], "waive", by="user", user_ack=statement, amendment_plan=WAIVER_PLAN)
    conn.commit()
    code, handoff = _cli(capsys, "tax", "handoff", "--year", "2025", "--gate", "send")
    assert code == 0 and "Not covered by this product for this return (information; nothing here blocks):" in handoff
    assert equipment in handoff

    # Past the deadline, the simplified home-office method is named as unavailable on the late original.
    monkeypatch.setattr(tax_review, "_utc_now", lambda: datetime(2026, 11, 30, 17, 0, tzinfo=timezone.utc))
    code, readiness = _cli(capsys, "tax", "readiness", "--year", "2025")
    assert "simplified method can be elected only on a timely filed original return (Rev. Proc. 2013-13 sec. 4.03)" in readiness
    assert "Form 8829, which this product does not produce; `finance_cli tax home-office compare --year 2025` shows its amount" in readiness


def test_a_not_performed_item_kept_by_a_re_review_takes_the_newest_verdicts_title(conn, tmp_path: Path) -> None:
    first = _freeze(conn)
    readback_sha = _verify(conn, tmp_path)["data"]["readback_sha256"]
    _packet(conn)
    v1 = [{"check_id": "A5", "reason": "No CA checklist ships. Requested statement: I reviewed this CA state return, snapshot tfs_test_1 (version 1)."}]
    submitted = _submit(conn, tmp_path, _verdict(first, readback_sha, verdict="GO_WITH_CONDITIONS", not_performed=v1))
    [a5] = [entry for entry in submitted["data"]["items_opened"] if entry["check_id"] == "A5"]

    second = _freeze(conn, version=2)
    readback_sha = _verify(conn, tmp_path, name="readback-2.json")["data"]["readback_sha256"]
    _packet(conn)
    v2 = [{"check_id": "A5", "reason": "No CA checklist ships. The user confirmed snapshot tfs_test_2 (version 2)."}]
    _submit(conn, tmp_path, _verdict(second, readback_sha, verdict="GO_WITH_CONDITIONS", not_performed=v2))
    rows = conn.execute("SELECT id, summary, evidence_json FROM tax_review_items WHERE check_id = 'A5'").fetchall()
    assert [row["id"] for row in rows] == [a5["id"]]  # one item for check A5, kept
    assert rows[0]["summary"] == "Required check A5 was not performed: No CA checklist ships. The user confirmed snapshot tfs_test_2 (version 2)."
    history = [entry for entry in json.loads(rows[0]["evidence_json"]) if entry.get("kind") == "summary_change"]
    assert history[0]["from"].endswith("snapshot tfs_test_1 (version 1).") and history[0]["to"].endswith("(version 2).")
    report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert "The user confirmed snapshot tfs_test_2 (version 2)." in report and "(version 1)." not in report
