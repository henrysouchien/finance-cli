"""Taxpayer-local deadline guard and submission/acceptance timestamp capture (W6)."""

from __future__ import annotations

import hashlib
import json
import shlex
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from finance_cli import tax_profile, tax_review
from finance_cli.tests._tax_review_fixtures import synthetic_snapshots_match_the_books
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
TITLE = "FreeTaxUSA\u00ae -- "
REQUIRED_AGENT_CHECKS = ["A2", "A3", "A4", "A5", "A6", "A7", "A9"]
EXTENDED_DUE_DATE = "2026-10-15"
FEDERAL_URL = "https://www.irs.gov/publications/p509"


def _utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=timezone.utc)


@pytest.fixture()
def clock(monkeypatch):
    """Mutable frozen clock: ``clock.now = ...`` moves ``tax_review._utc_now``."""
    state = SimpleNamespace(now=_utc(2026, 4, 1, 16, 0))
    monkeypatch.setattr(tax_review, "_utc_now", lambda: state.now)
    return state


@pytest.fixture()
def conn(tmp_path: Path, monkeypatch, clock):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    synthetic_snapshots_match_the_books(monkeypatch)
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _conn, _year: ([], None))
    with connect(path) as db:
        for year in (YEAR, YEAR + 1):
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


def _facts(conn, *, tz: str | None = "America/New_York", extended: Any = True) -> None:
    if tz is not None:
        tax_profile.set_fact(conn, YEAR, "identity.timezone", tz, status="asserted", source="user")
    if extended is not None:
        tax_profile.set_fact(conn, YEAR, "identity.extension_filed", extended, status="asserted", source="user")
    conn.commit()


def _error(call) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        call()
    return excinfo.value


def _count(conn, table: str) -> int:
    return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])


def _override(conn, field: str, value: Any) -> None:
    conn.execute(
        "INSERT INTO tax_policy_overrides (id, policy, key, field, value_json, reason) VALUES (?, 'review_checklist', 'thresholds', ?, ?, 'test')",
        (f"tpo_{field}", field, json.dumps(value)),
    )
    conn.commit()


def _fake_tables(monkeypatch, *, due: str, extended: str, status: str = "verified", url: str = "https://example.test/deadline") -> None:
    entry = {"due_date": due, "extended_due_date": extended, "source": "Test table", "url": url, "as_of": "2026-10-01", "status": status}
    monkeypatch.setattr(tax_review, "load_year", lambda _year: SimpleNamespace(deadlines={"federal": entry, "NY": entry}))


# ---------------------------------------------------------------------------
# compute_deadline
# ---------------------------------------------------------------------------


def test_2345_local_on_the_extended_due_date_has_15_minutes_and_requires_an_ack(conn) -> None:
    _facts(conn)
    result = tax_review.compute_deadline(conn, YEAR, jurisdiction="federal", now="2026-10-15T23:45:00-04:00")
    assert result["minutes_remaining"] == 15
    assert result["ack_required"] is True and result["past_deadline"] is False
    assert result["status"] == "ack_required"
    assert result["extended"] is True and result["buffer_min"] == 60
    assert result["tz"] == "America/New_York"
    assert result["due_date"] == EXTENDED_DUE_DATE
    assert result["due_local"] == "2026-10-16T00:00:00-04:00"  # the instant the due date ends, taxpayer-local
    assert result["local_now"] == "2026-10-15T23:45:00-04:00"
    assert result["source_url"] == FEDERAL_URL and result["verified_on"] == "2026-10-01"


def test_0001_local_after_the_due_date_is_past_deadline_and_needs_no_ack(conn) -> None:
    _facts(conn)
    result = tax_review.compute_deadline(conn, YEAR, now="2026-10-16T00:01:00-04:00")
    assert result["past_deadline"] is True and result["minutes_remaining"] == -1
    assert result["ack_required"] is False and result["status"] == "past_deadline"


@pytest.mark.parametrize(
    ("now", "minutes", "past", "ack"),
    [
        ("2026-10-15T23:59:30-04:00", 0, False, True),  # 30 seconds left floors to 0 minutes
        ("2026-10-16T00:00:00-04:00", 0, True, False),  # the deadline instant itself is late
        ("2026-10-15T22:45:00-04:00", 75, False, False),  # outside the 60 minute window
        ("2026-10-15T23:00:00-04:00", 60, False, True),  # window boundary is inclusive
        ("2026-10-15T09:00:00-04:00", 900, False, False),
    ],
)
def test_minutes_remaining_floors_and_the_window_boundaries(conn, now: str, minutes: int, past: bool, ack: bool) -> None:
    _facts(conn)
    result = tax_review.compute_deadline(conn, YEAR, now=now)
    assert (result["minutes_remaining"], result["past_deadline"], result["ack_required"]) == (minutes, past, ack)


def test_without_an_extension_the_original_due_date_applies(conn) -> None:
    _facts(conn, extended=False)
    result = tax_review.compute_deadline(conn, YEAR, now="2026-04-15T12:00:00-04:00")
    assert result["extended"] is False and result["due_date"] == "2026-04-15"
    assert result["minutes_remaining"] == 720 and result["status"] == "ok" and result["ack_required"] is False
    late = tax_review.compute_deadline(conn, YEAR, now="2026-04-16T00:01:00-04:00")
    assert late["past_deadline"] is True


def test_extension_flag_accepts_string_booleans_and_defaults_to_not_filed(conn) -> None:
    assert tax_review.compute_deadline(conn, YEAR, now="2026-04-01T12:00:00-04:00")["extended"] is False  # no fact
    _facts(conn, tz=None, extended="true")
    assert tax_review.compute_deadline(conn, YEAR, now="2026-04-01T12:00:00-04:00")["extended"] is True


def test_deadline_uses_the_taxpayer_timezone_not_the_host_timezone(conn) -> None:
    _facts(conn, tz="America/Los_Angeles")
    # 02:45Z on the 16th is 19:45 PDT on the 15th: 4h15m before local midnight.
    result = tax_review.compute_deadline(conn, YEAR, now="2026-10-16T02:45:00Z")
    assert result["tz"] == "America/Los_Angeles"
    assert result["due_local"] == "2026-10-16T00:00:00-07:00"
    assert result["local_now"] == "2026-10-15T19:45:00-07:00"
    assert result["minutes_remaining"] == 255

    # The same instant in New York is already 22:45 EDT -> only 75 minutes.
    _facts(conn, tz="America/New_York")
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-16T02:45:00Z")["minutes_remaining"] == 75


def test_naive_timestamps_are_interpreted_in_the_taxpayer_timezone(conn) -> None:
    _facts(conn)
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-15T23:45:00")["minutes_remaining"] == 15
    assert tax_review.compute_deadline(conn, YEAR, now=datetime(2026, 10, 15, 23, 45))["minutes_remaining"] == 15
    assert tax_review.compute_deadline(conn, YEAR, now=_utc(2026, 10, 16, 3, 45))["minutes_remaining"] == 15


def test_missing_unknown_or_declined_timezone_falls_back_to_new_york_and_invalid_is_refused(conn) -> None:
    assert tax_review.compute_deadline(conn, YEAR, now="2026-04-01T12:00:00-04:00")["tz"] == "America/New_York"
    tax_profile.set_fact(conn, YEAR, "identity.timezone", None, status="declined", source="user")
    conn.commit()
    assert tax_review.compute_deadline(conn, YEAR, now="2026-04-01T12:00:00-04:00")["tz"] == "America/New_York"
    tax_profile.set_fact(conn, YEAR, "identity.timezone", "Mars/Olympus", status="asserted", source="user")
    conn.commit()
    assert _error(lambda: tax_review.compute_deadline(conn, YEAR)).error_code == "invalid_timezone"


def test_default_now_is_the_injected_clock(conn, clock) -> None:
    _facts(conn)
    clock.now = _utc(2026, 10, 16, 3, 45)  # 23:45 EDT
    assert tax_review.compute_deadline(conn, YEAR)["minutes_remaining"] == 15
    clock.now = _utc(2026, 10, 16, 4, 1)  # 00:01 EDT
    assert tax_review.compute_deadline(conn, YEAR)["past_deadline"] is True


def test_dst_fall_back_day_has_an_extra_hour(conn, monkeypatch) -> None:
    _fake_tables(monkeypatch, due="2026-11-01", extended="2026-11-01")
    _facts(conn, extended=False)
    # 00:30 EDT on Nov 1: wall clock says 23.5h to midnight, but the day has 25 hours -> 24.5h real.
    result = tax_review.compute_deadline(conn, YEAR, now="2026-11-01T00:30:00-04:00")
    assert result["due_local"] == "2026-11-02T00:00:00-05:00"
    assert result["minutes_remaining"] == 1470
    # 23:45 EST that evening is exactly 15 minutes out.
    assert tax_review.compute_deadline(conn, YEAR, now="2026-11-01T23:45:00-05:00")["minutes_remaining"] == 15


def test_dst_spring_forward_day_is_an_hour_short(conn, monkeypatch) -> None:
    _fake_tables(monkeypatch, due="2026-03-08", extended="2026-03-08")
    _facts(conn, extended=False)
    result = tax_review.compute_deadline(conn, YEAR, now="2026-03-08T00:30:00-05:00")  # 00:30 EST
    assert result["due_local"] == "2026-03-09T00:00:00-04:00"
    assert result["minutes_remaining"] == 1350  # 22.5h, not the 23.5h the wall clock suggests
    late = tax_review.compute_deadline(conn, YEAR, now="2026-03-09T00:01:00-04:00")
    assert late["past_deadline"] is True and late["minutes_remaining"] == -1


def test_midnight_deadline_in_a_far_east_timezone(conn, monkeypatch) -> None:
    _fake_tables(monkeypatch, due="2026-10-15", extended="2026-10-15")
    _facts(conn, tz="Pacific/Auckland", extended=False)
    # 2026-10-15T11:45Z is 00:45 NZDT on the 16th: already past the end of the 15th.
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-15T11:45:00Z")["past_deadline"] is True
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-15T10:45:00Z")["minutes_remaining"] == 15


def test_unverified_deadline_entries_are_refused_with_verify_live_and_the_url(conn, monkeypatch) -> None:
    for status in ("provisional", "unverified"):
        _fake_tables(monkeypatch, due="2026-04-15", extended="2026-10-15", status=status, url="https://example.test/deadline")
        err = _error(lambda: tax_review.compute_deadline(conn, YEAR, now="2026-04-01T12:00:00-04:00"))
        assert err.error_code == "deadline_unverified"
        assert "verify live" in err.user_message and "https://example.test/deadline" in err.user_message
        assert err.context["source_url"] == "https://example.test/deadline" and err.context["status"] == status
        assert any("https://example.test/deadline" in step for step in err.next_steps)


@pytest.mark.parametrize(
    ("alias", "expected"),
    [("federal", "federal"), ("Federal", "federal"), ("US-FED", "federal"), ("fed", "federal"), ("NY", "NY"), ("ny", "NY"), ("US-NY", "NY")],
)
def test_jurisdiction_aliases(conn, alias: str, expected: str) -> None:
    result = tax_review.compute_deadline(conn, YEAR, jurisdiction=alias, now="2026-04-01T12:00:00-04:00")
    assert result["jurisdiction"] == expected
    assert result["due_date"] == "2026-04-15"


def test_a_state_without_a_table_deadline_is_answered_as_not_checked(conn) -> None:
    result = tax_review.compute_deadline(conn, YEAR, jurisdiction="CA")
    assert result["checked"] is False and result["status"] == "not_checked"
    assert result["past_deadline"] is None and result["ack_required"] is False and result["due_local"] is None
    assert "not checked by the product" in result["message"]
    assert tax_review.compute_deadline(conn, YEAR, jurisdiction="NY", now="2026-04-01T12:00:00-04:00")["checked"] is True


def test_unsupported_jurisdiction_and_year_are_refused(conn) -> None:
    err = _error(lambda: tax_review.compute_deadline(conn, YEAR, jurisdiction="XX"))
    assert err.error_code == "unsupported_jurisdiction"
    assert err.next_steps == [f"finance_cli tax deadline --year {YEAR} --jurisdiction federal"]
    assert _error(lambda: tax_review.compute_deadline(conn, 2019)).error_code == "unsupported_tax_year"


def test_buffer_comes_from_overrides_or_the_argument(conn) -> None:
    _facts(conn)
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-15T23:20:00-04:00")["ack_required"] is True  # 40 <= 60
    _override(conn, "deadline_buffer_min", 30)
    early = tax_review.compute_deadline(conn, YEAR, now="2026-10-15T23:20:00-04:00")
    assert early["buffer_min"] == 30 and early["ack_required"] is False
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-15T23:45:00-04:00")["ack_required"] is True
    assert tax_review.compute_deadline(conn, YEAR, now="2026-10-15T23:45:00-04:00", buffer_min=10)["ack_required"] is False


# ---------------------------------------------------------------------------
# tax deadline handler (ungated)
# ---------------------------------------------------------------------------


def test_deadline_handler_is_ungated_and_reports_the_ack_window(tmp_path: Path, monkeypatch, clock) -> None:
    path = tmp_path / "noprep.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    initialize_database(path)
    clock.now = _utc(2026, 10, 16, 3, 45)
    with connect(path) as db:
        tax_profile.set_fact(db, YEAR, "identity.extension_filed", True, status="asserted", source="user")
        db.commit()
        result = tax_review.handle_deadline(_ns(jurisdiction="federal"), db)  # no prep mode enabled
    data = result["data"]
    assert data["minutes_remaining"] == 15 and data["ack_required"] is True and data["extended"] is True
    assert result["summary"] == {"status": "ack_required", "minutes_remaining": 15, "ack_required": True}
    assert "--ack-deadline" in result["cli_report"] and FEDERAL_URL in result["cli_report"]


def test_deadline_handler_defaults_to_federal_and_flags_past_deadlines(conn, clock) -> None:
    _facts(conn)
    clock.now = _utc(2026, 10, 16, 4, 1)  # 00:01 EDT
    result = tax_review.handle_deadline(_ns(jurisdiction=None), conn)
    assert result["data"]["jurisdiction"] == "federal" and result["data"]["past_deadline"] is True
    assert "has passed" in result["cli_report"]


def test_deadline_says_which_timezone_it_assumed_until_intake_records_one(conn, capsys) -> None:
    from finance_cli.__main__ import main

    assert main(["tax", "deadline", "--year", str(YEAR), "--format", "cli"]) == 0
    assumed = capsys.readouterr().out
    assert "deadline April 15, 2026, end of day, Eastern time (original due date)" in assumed
    assert (
        "Intake has no timezone recorded for you (identity.timezone), so this deadline is computed in "
        "America/New_York, the IRS's; once intake records yours, deadlines use it."
    ) in assumed

    _facts(conn, tz="America/Los_Angeles", extended=None)
    assert main(["tax", "deadline", "--year", str(YEAR), "--format", "json"]) == 0
    recorded = json.loads(capsys.readouterr().out)["data"]
    assert (recorded["tz"], recorded["tz_note"]) == ("America/Los_Angeles", None)
    assert "Intake has no timezone" not in tax_review.handle_deadline(_ns(jurisdiction="federal"), conn)["cli_report"]


def test_deadline_handler_answers_a_state_the_tables_do_not_cover(conn) -> None:
    result = tax_review.handle_deadline(_ns(jurisdiction="CA"), conn)
    assert result["summary"]["status"] == "not_checked"
    assert "CA filing deadline for tax year 2025 is not checked by the product" in result["cli_report"]
    assert "CA tax agency" in result["cli_report"]


# ---------------------------------------------------------------------------
# D7 / G6 through the gate
# ---------------------------------------------------------------------------


def _entry(key: str, cents: int) -> dict[str, Any]:
    return {
        "entry_key": key, "kind": "amount", "jurisdiction": "US-FED", "section": "Schedule C", "precision": "whole_dollar",
        "amount_cents": cents, "status": "CONFIRMED", "provenance_ids": [f"calc:{key}"], "do_not_enter": False, "entry_ready": True,
    }


def _reviewed(conn, tmp_path: Path, *, state_summary: str | None = None, version: int = 1) -> dict[str, Any]:
    """Freeze (snapshot ``version``), verify, build the packet and submit a clean GO verdict at the current (frozen) time."""
    snapshot_id = f"tfs_dl_{version}"
    payload = {
        "entry_payload": [_entry("schedule_c.line_1", 12_500_000)],
        "do_not_enter": ["se_tax", "nol_as_deduction"],
        "human_only": ["identity", "send"],
        "elections": [],
        "expected_totals": [],
        "snapshot": {"id": None, "sha256": "sha256:" + "0" * 64},
        "version": version,
    }
    digest = "sha256:" + hashlib.sha256(json.dumps(payload).encode()).hexdigest()
    payload["snapshot"] = {"id": snapshot_id, "sha256": digest}
    conn.execute(
        "INSERT INTO tax_filing_snapshots (id, tax_year, version, ledger_fingerprint, profile_fingerprint, sha256, payload_json, markdown, tables_used_json, blockers_json, frozen)"
        " VALUES (?, ?, ?, 'l', 'p', ?, ?, '# md', '[]', '[]', 1)",
        (snapshot_id, YEAR, version, digest, json.dumps(payload)),
    )
    conn.commit()
    readback = {
        "entries": [
            {"entry_key": "schedule_c.line_1", "page_title": TITLE + "Schedule C", "saved_at": "2026-10-15T20:00:00Z", "readback_text": "$125,000",
             "readback_value_cents": 12_500_000, "status": "matched", "screenshot": "s.png", "sha256": "a" * 64}
        ],
        "summaries": [{"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "key_values": {}}]
        + ([{"page_title": state_summary, "text_sha256": "f" * 64, "key_values": {}}] if state_summary else []),
        "diagnostics": [{"page_title": TITLE + "Diagnostics", "text_sha256": "c" * 64}],
        "worksheets": [{"page_title": TITLE + "NOL Worksheet", "text_sha256": "d" * 64}],
        "printed_return": {"path": "return.pdf", "sha256": "e" * 64},
    }
    path = tmp_path / "readback.json"
    path.write_text(json.dumps(readback), encoding="utf-8")
    verified = tax_review.handle_entry_verify(_ns(commit=True, reason="verify", readback=str(path)), conn)
    tax_review.handle_presend_packet(_ns(commit=True, reason="packet"), conn)
    verdict = {
        "schema_version": 1, "year": YEAR, "snapshot_sha256": digest, "entry_readback_sha256": verified["data"]["readback_sha256"],
        "author": {"run": "a1", "provider": "anthropic", "model_id": "claude-author", "role": "author"},
        "reviewer": {"run": "r1", "provider": "openai", "model_id": "gpt-reviewer", "role": "reviewer", "skill": "tax_return_review@0.1"},
        "verdict": "GO", "summary_plain": "All required checks passed.",
        "checks": [{"id": cid, "mode": "agent", "status": "pass", "notes": "ok"} for cid in REQUIRED_AGENT_CHECKS],
        "findings": [], "not_performed": [], "generated_at": "2026-10-15T21:00:00Z",
    }
    verdict_path = tmp_path / "verdict.json"
    verdict_path.write_text(json.dumps(verdict), encoding="utf-8")
    tax_review.handle_review_plan(_ns(commit=True, reason="request review"), conn)
    return tax_review.handle_review_submit(_ns(commit=True, reason="submit", file=str(verdict_path)), conn)


def test_inside_the_buffer_window_g6_needs_the_ack_and_past_the_deadline_nothing_rescues_it(conn, tmp_path: Path, clock) -> None:
    _facts(conn)
    clock.now = _utc(2026, 10, 16, 3, 45)  # 23:45 EDT on the extended due date
    _reviewed(conn, tmp_path)

    status = tax_review.gate_status(conn, YEAR)
    assert status["deadline"]["ack_required"] is True and status["deadline"]["minutes_remaining"] == 15
    assert status["deadline"]["tz"] == "America/New_York" and status["deadline"]["local_now"].startswith("2026-10-15T23:45")
    assert status["conditions"]["G6"] is False and status["can_hand_off"] is False
    assert any(blocker["id"] == "deadline_ack" for blocker in status["blockers"])

    acked = tax_review.gate_status(conn, YEAR, ack_deadline=True)
    assert acked["conditions"]["G6"] is True and acked["can_hand_off"] is True

    clock.now = _utc(2026, 10, 16, 4, 1)  # 00:01 EDT: D7 fails and --ack-deadline cannot help
    late = tax_review.gate_status(conn, YEAR, ack_deadline=True)
    assert late["conditions"]["G6"] is False and late["can_hand_off"] is False
    assert late["deadline"]["past_deadline"] is True
    assert any(blocker["code"] == "D7" and blocker["gate"] == "G6" for blocker in late["blockers"])
    # The finding's summary stays the item identity; due_display is the date the user knows.
    [finding] = {check["id"]: check for check in tax_review.run_deterministic_checks(conn, YEAR)}["D7"]["findings"]
    assert finding["summary"] == "D7: federal filing deadline 2026-10-16T00:00:00-04:00 has passed"
    assert finding["due_display"] == "October 15, 2026, end of day, Eastern time"


def test_handoff_inside_the_window_requires_ack_deadline(conn, tmp_path: Path, clock) -> None:
    _facts(conn)
    clock.now = _utc(2026, 10, 16, 3, 45)
    _reviewed(conn, tmp_path)

    err = _error(lambda: tax_review.handle_handoff(_ns(gate="send", commit=True, reason="go"), conn))
    assert err.error_code == "gate_blocked"
    assert [b["id"] for b in err.context["blockers"]] == ["deadline_ack"]
    assert _count(conn, "tax_gate_events") == 0

    result = tax_review.handle_handoff(_ns(gate="send", ack_deadline=True, commit=True, reason="user acknowledged the deadline window"), conn)
    assert result["data"]["token"].startswith("handoff_")
    assert "You acknowledged the deadline window" in result["data"]["handoff_message"]
    event = conn.execute("SELECT * FROM tax_gate_events WHERE event = 'handoff_issued'").fetchone()
    assert event["reason"].endswith("deadline_ack=true")
    assert event["local_time"] == "2026-10-15T23:45:00-04:00" and event["at_utc"] == "2026-10-16T03:45:00Z"


def test_d7_passes_before_the_deadline_and_cites_the_table_source(conn, tmp_path: Path) -> None:
    _facts(conn, extended=False)
    _reviewed(conn, tmp_path)  # frozen clock: 2026-04-01
    checks = {check["id"]: check for check in tax_review.run_deterministic_checks(conn, YEAR)}
    assert checks["D7"]["status"] == "pass"
    assert checks["D7"]["evidence"][0] == {"kind": "url", "ref": FEDERAL_URL, "as_of": "2026-10-01"}


def _ca_reviewed(conn, tmp_path: Path) -> None:
    tax_profile.set_fact(conn, YEAR, "identity.state", "CA", status="asserted", source="user")
    _facts(conn, extended=False)
    _reviewed(conn, tmp_path, state_summary=TITLE + "California Tax Summary")


def test_an_unchecked_state_deadline_is_an_open_non_blocking_item_listed_by_gate_and_handoff(conn, tmp_path: Path) -> None:
    _ca_reviewed(conn, tmp_path)  # frozen clock: 2026-04-01, before the federal deadline
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is True and status["blockers"] == []
    [item] = status["non_blocking"]
    assert item["check_id"] == "D7" and item["severity"] == "major" and item["item_id"]
    assert item["summary"] == "D7: CA filing deadline is not checked by the product; check it yourself with the CA tax agency"
    report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert "Open but not blocking the handoff: 1" in report and f"--item {item['item_id']} --action answered" in report

    handoff = tax_review.handle_handoff(_ns(gate="send", commit=True, reason="go"), conn)
    assert f"- [major] {item['summary']}" in handoff["data"]["handoff_message"]


def test_an_unchecked_state_deadline_never_blocks_and_the_user_acknowledges_it(conn, tmp_path: Path, clock) -> None:
    _ca_reviewed(conn, tmp_path)
    clock.now = _utc(2026, 12, 1, 6, 0)  # past the federal deadline
    late = tax_review.gate_status(conn, YEAR)
    assert [blocker["code"] for blocker in late["blockers"]] == ["D7"]
    assert "federal filing deadline" in late["blockers"][0]["summary"]
    item_id = late["non_blocking"][0]["item_id"]
    tax_review.handle_review_plan(_ns(commit=True, reason="request review"), conn)
    preview = tax_review.handle_review_submit(_ns(file=str(tmp_path / "verdict.json")), conn)["cli_report"]
    assert "1 item(s) to open:" in preview
    assert "  open [blocker] D7: federal filing deadline 2026-04-16T00:00:00-04:00 has passed" in preview
    assert f"  already open, kept: {item_id} [major] D7: CA filing deadline is not checked" in preview
    tax_review.handle_review_disposition(
        _ns(item=item_id, action="waive", by="user", user_ack="I checked the CA deadline myself", rationale="user checked", commit=True, reason="ack"),
        conn,
    )
    assert tax_review.gate_status(conn, YEAR)["non_blocking"] == []


def _waive_d7(conn) -> str:
    item = next(item for item in tax_review.gate_status(conn, YEAR)["open_items"] if item["check_id"] == "D7")
    tax_review.handle_review_disposition(
        _ns(item=item["id"], action="waive", by="user", user_ack="I choose to file late", rationale="late filing accepted",
            amendment_plan='{"if_wrong": "amend", "owner": "user", "evidence_needed": "none"}', commit=True, reason="waive"),
        conn,
    )
    return item["id"]


def test_a_deadline_waiver_holds_for_its_version_and_lapses_after_a_re_freeze(conn, tmp_path: Path, clock) -> None:
    _facts(conn, extended=False)
    clock.now = _utc(2026, 12, 1, 6, 0)  # past the federal deadline
    _reviewed(conn, tmp_path)
    item_id = _waive_d7(conn)
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True

    # Unchanged snapshot and readback: a re-review keeps the waiver.
    tax_review.handle_review_plan(_ns(commit=True, reason="request review"), conn)
    again = tax_review.handle_review_submit(_ns(commit=True, reason="re-review", file=str(tmp_path / "verdict.json")), conn)
    assert again["data"]["state"] == "REVIEWED"
    status = tax_review.gate_status(conn, YEAR)
    assert status["can_hand_off"] is True and status["status"] == "waived"

    # Re-freeze: the waiver was decided on the earlier version, so D7 is open again and needs a fresh decision.
    _reviewed(conn, tmp_path, version=2)
    lapsed = tax_review.gate_status(conn, YEAR)
    assert lapsed["can_hand_off"] is False
    [item] = [item for item in lapsed["open_items"] if item["check_id"] == "D7"]
    assert item["id"] == item_id and item["recorded_status"] == "waived"
    assert item["lapsed"] == "waived for an earlier version - needs a fresh decision"
    assert any(b["code"] == "D7" and "needs a fresh decision" in b["summary"] for b in lapsed["blockers"])
    assert "needs a fresh decision" in tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert tax_review.handle_review_plan(_ns(), conn)["data"]["work_order"]["open_prior_items"][0]["lapsed"] == item["lapsed"]
    manifest = tax_review.build_presend_packet(conn, YEAR)["manifest"]
    assert manifest["decisions_needing_fresh_decision"][0]["item_id"] == item_id
    assert f"Needs a fresh decision: {item_id}" in tax_review.handle_presend_packet(_ns(), conn)["cli_report"]

    # A fresh decision on the same item, for this version, clears it; the handoff lists only that waiver.
    assert _waive_d7(conn) == item_id
    assert tax_review.gate_status(conn, YEAR)["can_hand_off"] is True
    message = tax_review.handle_handoff(_ns(gate="send"), conn)["data"]["handoff_message"]
    assert message.count('you said: "I choose to file late"') == 1
    assert "(Decided again for this version; the earlier decision was for snapshot tfs_dl_1 (version 1).)" in message
    assert "This restates your decision" not in message


def test_the_packet_and_gate_label_a_verdict_with_its_snapshot_and_mark_it_superseded(conn, tmp_path: Path) -> None:
    _facts(conn, extended=False)
    _reviewed(conn, tmp_path)
    verdict = tax_review.build_presend_packet(conn, YEAR)["manifest"]["reviewer_verdict"]
    assert verdict["snapshot_id"] == "tfs_dl_1" and verdict["superseded"] is False
    payload = {"entry_payload": [], "snapshot": {"id": "tfs_dl_2", "sha256": "sha256:" + "9" * 64}}
    conn.execute(
        "INSERT INTO tax_filing_snapshots (id, tax_year, version, ledger_fingerprint, profile_fingerprint, sha256, payload_json, markdown, tables_used_json, blockers_json, frozen)"
        " VALUES ('tfs_dl_2', ?, 2, 'l', 'p', ?, ?, '# md', '[]', '[]', 1)",
        (YEAR, "sha256:" + "9" * 64, json.dumps(payload)),
    )
    conn.commit()
    superseded = tax_review.build_presend_packet(conn, YEAR)["manifest"]["reviewer_verdict"]
    assert superseded["snapshot_id"] == "tfs_dl_1" and superseded["superseded"] is True
    assert "for snapshot tfs_dl_1; superseded: snapshot tfs_dl_2 was frozen after it" in tax_review.handle_presend_packet(_ns(), conn)["cli_report"]
    assert "superseded: snapshot tfs_dl_2" in tax_review.handle_gate(_ns(), conn)["cli_report"]


def test_gate_after_handoff_points_to_recording_the_send(conn, tmp_path: Path) -> None:
    _facts(conn, extended=False)
    _reviewed(conn, tmp_path)
    tax_review.handle_handoff(_ns(gate="send", commit=True, reason="go"), conn)
    report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert "Handoff already issued" in report and "tax handoff --year" not in report
    assert "Next: finance_cli tax gate-event record --year 2025 --type submitted --jurisdiction federal --at" in report
    tax_review.handle_gate_event_record(_ns(event_type="submitted", jurisdiction="federal", commit=True, reason="sent"), conn)
    report = tax_review.handle_gate(_ns(), conn)["cli_report"]
    assert "recorded: submitted federal" in report and "--type <accepted|rejected>" in report


# ---------------------------------------------------------------------------
# tax gate-event record
# ---------------------------------------------------------------------------


def test_gate_event_preview_echoes_the_resolved_instant_and_writes_nothing(conn) -> None:
    _facts(conn)
    result = tax_review.handle_gate_event_record(
        _ns(event_type="submitted", at="2026-10-16T00:01:00", tz="America/New_York", jurisdiction="federal"), conn
    )
    data = result["data"]
    assert data["dry_run"] is True and data["batch_id"] is None and data["side_effects"] == []
    assert data["resolved"] == {
        "event": "submitted",
        "year": YEAR,
        "jurisdiction": "federal",
        "at_utc": "2026-10-16T04:01:00Z",
        "tz": "America/New_York",
        "local_time": "2026-10-16T00:01:00-04:00",
        "evidence_path": None,
        "evidence_sha256": None,
    }
    assert data["next"] == (
        "finance_cli tax gate-event record --year 2025 --type submitted --jurisdiction federal "
        "--at 2026-10-16T04:01:00Z --tz America/New_York --commit"
    )
    assert data["timeliness"]["on_time"] is False and data["timeliness"]["minutes_before_deadline"] == -1
    assert _count(conn, "tax_gate_events") == 0 and _count(conn, "ledger_batches") == 0


def test_the_deadline_is_shown_as_the_due_date_the_user_knows(conn, capsys) -> None:
    from finance_cli.__main__ import main

    _facts(conn, tz="America/Los_Angeles")
    assert main(["tax", "deadline", "--year", str(YEAR), "--format", "json"]) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    assert data["due_local"] == "2026-10-16T00:00:00-07:00"  # the instant, for programs
    assert data["due_display"] == "October 15, 2026, end of day, Pacific time"
    assert main(["tax", "deadline", "--year", str(YEAR), "--format", "cli"]) == 0
    report = capsys.readouterr().out
    assert report.startswith("federal TY2025 deadline October 15, 2026, end of day, Pacific time (extended due date): ")
    assert "2026-10-16T00:00:00" not in report

    late = [
        "tax", "gate-event", "record", "--year", str(YEAR), "--type", "submitted", "--jurisdiction", "federal",
        "--at", "2026-12-01T16:13:30", "--tz", "America/Los_Angeles", "--format", "cli",
    ]
    assert main(late) == 0
    assert "This is after the federal filing deadline (October 15, 2026, end of day, Pacific time)." in capsys.readouterr().out


def test_gate_event_timeliness_before_the_deadline(conn) -> None:
    _facts(conn)
    result = tax_review.handle_gate_event_record(_ns(event_type="submitted", at="2026-10-15T23:59:00", tz="America/New_York"), conn)
    assert result["data"]["timeliness"]["on_time"] is True and result["data"]["timeliness"]["minutes_before_deadline"] == 1
    assert tax_review.handle_gate_event_record(_ns(event_type="login_state", at="2026-10-15T23:59:00"), conn)["data"]["timeliness"] is None


def test_commit_stores_exactly_the_previewed_values_even_when_the_clock_moves(conn, clock) -> None:
    _facts(conn)
    clock.now = _utc(2026, 10, 16, 3, 50)  # 23:50 EDT; no --at, so the preview resolves "now"
    preview = tax_review.handle_gate_event_record(_ns(event_type="submitted", jurisdiction="federal"), conn)
    resolved = preview["data"]["resolved"]
    assert resolved["at_utc"] == "2026-10-16T03:50:00Z" and resolved["local_time"] == "2026-10-15T23:50:00-04:00"

    clock.now = _utc(2026, 10, 16, 14, 0)  # the commit happens much later
    tokens = shlex.split(preview["data"]["next"])
    flags = {tokens[i]: tokens[i + 1] for i, token in enumerate(tokens) if token in {"--at", "--tz", "--type", "--jurisdiction"}}
    assert flags["--at"] == resolved["at_utc"] and flags["--tz"] == resolved["tz"]

    committed = tax_review.handle_gate_event_record(
        _ns(event_type=flags["--type"], jurisdiction=flags["--jurisdiction"], at=flags["--at"], tz=flags["--tz"], commit=True, reason="Submitted at the IRS site"),
        conn,
    )
    row = conn.execute("SELECT * FROM tax_gate_events WHERE event = 'submitted'").fetchone()
    assert (row["at_utc"], row["tz"], row["local_time"]) == (resolved["at_utc"], resolved["tz"], resolved["local_time"])
    assert row["jurisdiction"] == "federal" and row["reason"] == "Submitted at the IRS site"
    assert committed["data"]["event"]["at_utc"] == resolved["at_utc"] and committed["data"]["timeliness"]["on_time"] is True
    batch = conn.execute("SELECT op, rows_changed, reason FROM ledger_batches WHERE id = ?", (committed["data"]["batch_id"],)).fetchone()
    assert tuple(batch) == ("tax.gate-event.record", 1, "Submitted at the IRS site")


def test_gate_event_tz_defaults_to_the_profile_and_explicit_tz_wins(conn) -> None:
    _facts(conn, tz="America/Chicago")
    preview = tax_review.handle_gate_event_record(_ns(event_type="accepted", at="2026-10-16T09:00:00Z"), conn)
    assert preview["data"]["resolved"]["tz"] == "America/Chicago"
    assert preview["data"]["resolved"]["local_time"] == "2026-10-16T04:00:00-05:00"
    explicit = tax_review.handle_gate_event_record(_ns(event_type="accepted", at="2026-10-16T09:00:00Z", tz="Asia/Tokyo"), conn)
    assert explicit["data"]["resolved"]["local_time"] == "2026-10-16T18:00:00+09:00"
    assert explicit["data"]["resolved"]["at_utc"] == "2026-10-16T09:00:00Z"


def test_gate_event_is_append_only_and_requires_a_reason(conn) -> None:
    _facts(conn)
    kwargs = {"event_type": "rejected", "at": "2026-10-16T09:00:00Z", "tz": "America/New_York"}
    assert _error(lambda: tax_review.handle_gate_event_record(_ns(commit=True, **kwargs), conn)).error_code == "missing_reason"
    assert _count(conn, "tax_gate_events") == 0
    tax_review.handle_gate_event_record(_ns(commit=True, reason="first", **kwargs), conn)
    tax_review.handle_gate_event_record(_ns(commit=True, reason="second", **kwargs), conn)
    assert _count(conn, "tax_gate_events") == 2
    assert [row["reason"] for row in conn.execute("SELECT reason FROM tax_gate_events ORDER BY created_at, rowid").fetchall()] == ["first", "second"]


@pytest.mark.parametrize("event", ["submitted", "accepted", "rejected", "login_state", "browser_mode"])
def test_every_recordable_event_type_is_accepted(conn, event: str) -> None:
    _facts(conn)
    result = tax_review.handle_gate_event_record(_ns(event_type=event, at="2026-10-16T09:00:00Z", commit=True, reason="record"), conn)
    assert result["data"]["event"]["event"] == event
    assert conn.execute("SELECT COUNT(*) FROM tax_gate_events WHERE event = ?", (event,)).fetchone()[0] == 1


def test_gate_event_validation(conn, tmp_path: Path) -> None:
    _facts(conn)
    assert _error(lambda: tax_review.handle_gate_event_record(_ns(event_type="handoff_issued"), conn)).error_code == "invalid_event_type"
    assert _error(lambda: tax_review.handle_gate_event_record(_ns(event_type="submitted", at="yesterday-ish"), conn)).error_code == "invalid_timestamp"
    assert _error(lambda: tax_review.handle_gate_event_record(_ns(event_type="submitted", tz="Mars/Olympus"), conn)).error_code == "invalid_timezone"
    err = _error(lambda: tax_review.handle_gate_event_record(_ns(event_type="submitted", evidence=str(tmp_path / "missing.png")), conn))
    assert err.error_code == "evidence_not_found"
    assert _count(conn, "tax_gate_events") == 0


def test_gate_event_evidence_is_indexed_in_the_same_commit_and_the_manifest_finds_it(conn, tmp_path: Path, monkeypatch) -> None:
    from finance_cli import agent_artifacts, tax_closeout

    data_root = tmp_path / "data"
    monkeypatch.setattr(agent_artifacts.config, "get_data_dir", lambda: data_root)
    _facts(conn)
    archive = tmp_path / "archive"
    archive.mkdir()
    proof = archive / "accepted.txt"
    data = b"Your return has been accepted"
    proof.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    args = {"event_type": "accepted", "at": "2026-10-16T09:00:00Z", "evidence": str(proof)}

    preview = tax_review.handle_gate_event_record(_ns(**args), conn)
    assert f"Will index the evidence file into the agent artifact byte index: accepted.txt (sha256 {digest})." in preview["cli_report"]
    assert _count(conn, "agent_artifacts") == 0 and _count(conn, "tax_gate_events") == 0

    result = tax_review.handle_gate_event_record(_ns(**args, commit=True, reason="status page text"), conn)
    row = conn.execute("SELECT evidence_path, evidence_sha256 FROM tax_gate_events").fetchone()
    assert row["evidence_path"] == str(proof) and row["evidence_sha256"] == digest
    assert result["data"]["event"]["evidence_sha256"] == digest
    [artifact] = conn.execute("SELECT * FROM agent_artifacts").fetchall()
    assert artifact["sha256"] == digest and (data_root / artifact["rel_path"]).read_bytes() == data
    # One ledger batch holds both rows, so undo removes both.
    tables = {r["table_name"] for r in conn.execute("SELECT table_name FROM ledger_batch_rows WHERE batch_id = ?", (result["data"]["batch_id"],))}
    assert tables == {"agent_artifacts", "tax_gate_events"}

    # The closeout manifest finds the file already indexed; a second event with it reuses the index entry.
    manifest = tax_closeout.handle_closeout_manifest(_ns(dir=str(archive), commit=True, reason="archive"), conn)
    assert manifest["data"]["batch_id"]
    again = tax_review.handle_gate_event_record(_ns(**{**args, "event_type": "submitted"}), conn)
    assert "already in the agent artifact byte index" in again["cli_report"] and _count(conn, "agent_artifacts") == 1


def test_bare_gate_event_record_is_an_empty_preview(conn) -> None:
    result = tax_review.handle_gate_event_record(_ns(year=None, command_name="tax.gate-event.record"), conn)
    assert result["data"]["next"] == "finance_cli tax gate-event record --type <event-type> --commit"
    assert result["data"]["would_change"] == 0 and result["data"]["side_effects"] == []
    assert _count(conn, "tax_gate_events") == 0 and _count(conn, "ledger_batches") == 0


def test_a_re_review_keeps_one_state_deadline_item_cleared_one_way(conn, tmp_path: Path, capsys) -> None:
    from finance_cli.__main__ import main

    _ca_reviewed(conn, tmp_path)  # version 1 reviewed: the CA deadline the product does not check opens one item
    [item] = tax_review.gate_status(conn, YEAR)["non_blocking"]
    conn.commit()
    main(["tax", "gate", "--year", "2025", "--format", "cli"])
    gate = capsys.readouterr().out
    assert "The product does not check this state's due date: the user looks it up with the state tax agency" in gate
    assert f"--item {item['item_id']} --action answered" in gate and f"--item {item['item_id']} --action waive" not in gate
    tax_review.handle_review_disposition(
        _ns(item=item["item_id"], action="answered", evidence_ref="msg_ftb", rationale="The FTB site says my CA return is due 2026-10-15",
            commit=True, reason="user checked the CA due date"),
        conn,
    )

    # A second version and a second review: the same item, still answered, never a second one.
    _reviewed(conn, tmp_path, state_summary=TITLE + "California Tax Summary", version=2)
    again = tax_review.open_items(conn, YEAR, source="reviewer", items=[{"check_id": "D7", "severity": "major", "summary": item["summary"]}])
    assert again[0]["deduped"] is True and again[0]["id"] == item["item_id"]
    rows = conn.execute("SELECT id, status FROM tax_review_items WHERE summary LIKE 'D7: CA filing deadline%'").fetchall()
    assert [(row["id"], row["status"]) for row in rows] == [(item["item_id"], "answered")]
    status = tax_review.gate_status(conn, YEAR)
    assert status["non_blocking"] == [] and status["can_hand_off"] is True
    message = tax_review.handle_handoff(_ns(gate="send"), conn)["data"]["handoff_message"]
    assert message.count("CA filing deadline is not checked") == 1
    assert '-- you explained: "The FTB site says my CA return is due 2026-10-15" (said in msg_ftb).' in message
