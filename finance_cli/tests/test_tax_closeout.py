from __future__ import annotations

import hashlib
import json
import sqlite3
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import tax_closeout, tax_profile
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
REASON = "closeout test"

ARCHIVE_FILES = {
    "returns/2025-1040.pdf": b"%PDF federal return",
    "workpapers/snapshot.json": b'{"snapshot": 1}',
    "sources/1099-nec.csv": b"payer,amount\nacme,100\n",
    "evidence/accepted.png": b"\x89PNG accepted",
    "review/verdict.json": b'{"verdict": "GO"}',
    "notes/random.pdf": b"%PDF unclassified",
    "zcopy/2025-1040-copy.pdf": b"%PDF federal return",
    ".DS_Store": b"junk",
}


def _args(**kwargs) -> Namespace:
    return Namespace(**{"year": YEAR, "commit": False, "reason": None, **kwargs})


def _commit(**kwargs) -> Namespace:
    return _args(commit=True, reason=REASON, **kwargs)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def db_path(tmp_path, monkeypatch):
    path = tmp_path / "ledger.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        tax_profile.set_fact(conn, YEAR, "prep.mode", "self_prep", status="attested", source="user")
        tax_profile.set_fact(
            conn,
            YEAR,
            "prep.ack",
            {"version": "v1", "acknowledged_at": "2026-10-22T00:00:00+00:00", "statement_sha256": "abc"},
            status="attested",
            source="user",
        )
        conn.commit()
    return path


@pytest.fixture
def archive(tmp_path) -> Path:
    root = tmp_path / "archive"
    for relpath, data in ARCHIVE_FILES.items():
        target = root / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    return root


def _index(conn, data: bytes, name: str) -> str:
    digest = _sha(data)
    conn.execute(
        "INSERT OR IGNORE INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic) VALUES (?, ?, ?, ?, ?, ?)",
        (f"artifact_{digest}_{name}", digest, f"uploads/artifacts/{digest}/{name}", name, len(data), "application/octet-stream"),
    )
    return digest


def _index_archive(conn) -> None:
    for relpath, data in ARCHIVE_FILES.items():
        _index(conn, data, Path(relpath).name)
    conn.commit()


def _snapshot(root: Path) -> dict[str, str]:
    return {path.relative_to(root).as_posix(): _sha(path.read_bytes()) for path in sorted(root.rglob("*")) if path.is_file()}


def _closeouts(conn) -> list[dict]:
    return [dict(row) for row in conn.execute("SELECT * FROM tax_closeouts ORDER BY tax_year, version").fetchall()]


def _item(result: dict, item_id: str) -> dict:
    matches = [item for item in result["data"]["items"] if item["id"] == item_id]
    assert len(matches) == 1, (item_id, [item["id"] for item in result["data"]["items"]])
    return matches[0]


def _gate_event(conn, event: str, at_utc: str, jurisdiction: str | None = "US-FED") -> None:
    conn.execute(
        "INSERT INTO tax_gate_events (id, year, event, jurisdiction, at_utc, tz, local_time) VALUES (?, ?, ?, ?, ?, 'UTC', ?)",
        (f"gate-{event}-{at_utc}", YEAR, event, jurisdiction, at_utc, at_utc),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# manifest
# ---------------------------------------------------------------------------


def test_manifest_twice_identical_hash_deletes_nothing(db_path, archive):
    before = _snapshot(archive)
    with connect(db_path) as conn:
        first = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)["data"]
        second = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)["data"]
    assert first["manifest_sha256"] == second["manifest_sha256"]
    assert first["manifest"] == second["manifest"]
    assert first["file_count"] == len(ARCHIVE_FILES)
    assert _snapshot(archive) == before

    relpaths = [entry["relpath"] for entry in first["manifest"]]
    assert relpaths == sorted(relpaths)
    classes = {entry["relpath"]: entry["class"] for entry in first["manifest"]}
    assert classes["returns/2025-1040.pdf"] == "return"
    assert classes["workpapers/snapshot.json"] == "workpaper"
    assert classes["sources/1099-nec.csv"] == "source"
    assert classes["evidence/accepted.png"] == "evidence"
    assert classes["review/verdict.json"] == "review"
    assert set(classes.values()) <= set(tax_closeout.FILE_CLASSES)
    for entry in first["manifest"]:
        assert entry["sha256"] == _sha(ARCHIVE_FILES[entry["relpath"]])
        assert entry["size"] == len(ARCHIVE_FILES[entry["relpath"]])

    cleanup = {item["relpath"]: item["reasons"] for item in first["review_only_cleanup"]}
    assert "junk" in cleanup[".DS_Store"]
    assert cleanup["notes/random.pdf"] == ["unclassified"]
    assert cleanup["zcopy/2025-1040-copy.pdf"] == ["duplicate_of:returns/2025-1040.pdf"]
    assert "returns/2025-1040.pdf" not in cleanup
    assert first["cleanup_policy"] == "review_only: no file is deleted or moved"


def test_manifest_hash_changes_when_a_file_changes(db_path, archive):
    with connect(db_path) as conn:
        original = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)["data"]["manifest_sha256"]
        (archive / "workpapers/snapshot.json").write_bytes(b'{"snapshot": 2}')
        changed = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)["data"]["manifest_sha256"]
    assert original != changed


def test_manifest_preview_writes_nothing(db_path, archive):
    with connect(db_path) as conn:
        before = conn.total_changes
        result = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)
        data = result["data"]
        assert data["dry_run"] is True
        assert data["would_change"] == 1
        assert data["batch_id"] is None and data["backup_path"] is None
        assert data["side_effects"] == []
        assert {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"} <= set(data)
        assert data["unresolved"], "unindexed files are reported on preview"
        assert conn.total_changes == before
        assert _closeouts(conn) == []
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 0


def test_manifest_bare_preview_is_canonical_noop(db_path):
    with connect(db_path) as conn:
        before = conn.total_changes
        data = tax_closeout.handle_closeout_manifest(Namespace(year=None, commit=False, reason=None), conn)["data"]
        assert data["dry_run"] is True and data["would_change"] == 0
        assert data["next"] == "finance_cli tax closeout manifest --commit"
        assert conn.total_changes == before


def test_manifest_commit_rejects_unresolved_artifact_sha256(db_path, archive):
    before = _snapshot(archive)
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)
        assert caught.value.error_code == "artifact_unresolved"
        assert caught.value.next_steps[0].startswith("finance_cli agent artifact put --file ")
        unresolved = {item["relpath"] for item in caught.value.context["unresolved"]}
        assert unresolved == set(ARCHIVE_FILES)
        assert _closeouts(conn) == []
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 0
    assert _snapshot(archive) == before


def test_manifest_partially_indexed_still_rejected(db_path, archive):
    with connect(db_path) as conn:
        for relpath, data in ARCHIVE_FILES.items():
            if relpath != "notes/random.pdf":
                _index(conn, data, Path(relpath).name)
        conn.commit()
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)
        assert caught.value.error_code == "artifact_unresolved"
        assert [item["relpath"] for item in caught.value.context["unresolved"]] == ["notes/random.pdf"]


def test_manifest_require_indexed_rejects_on_preview(db_path, archive):
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_manifest(_args(dir=str(archive), require_indexed=True), conn)
        assert caught.value.error_code == "artifact_unresolved"
        _index_archive(conn)
        data = tax_closeout.handle_closeout_manifest(_args(dir=str(archive), require_indexed=True), conn)["data"]
        assert data["indexed"] is True and data["unresolved"] == []


def test_manifest_commit_creates_draft_and_batch_then_is_idempotent(db_path, archive):
    with connect(db_path) as conn:
        _index_archive(conn)
        data = tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)["data"]
        assert data["dry_run"] is False and data["would_change"] == 1
        assert data["batch_id"] and data["backup_path"]
        assert data["side_effects"] == ["tax_closeouts"]
        rows = _closeouts(conn)
        assert len(rows) == 1
        row = rows[0]
        assert (row["tax_year"], row["version"], row["status"]) == (YEAR, 1, "draft")
        assert row["manifest_sha256"] == data["manifest_sha256"]
        assert json.loads(row["manifest_json"]) == data["manifest"]
        batch = conn.execute("SELECT op, reason FROM ledger_batches WHERE id = ?", (data["batch_id"],)).fetchone()
        assert (batch["op"], batch["reason"]) == ("tax.closeout.manifest", REASON)

        again = tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)["data"]
        assert again["would_change"] == 0 and again["batch_id"] is None
        assert len(_closeouts(conn)) == 1


def test_manifest_commit_requires_reason_and_dir(db_path, archive):
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_manifest(_args(dir=str(archive), commit=True), conn)
        assert caught.value.error_code == "missing_reason"
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_manifest(_commit(), conn)
        assert caught.value.error_code == "missing_dir"
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_manifest(_args(dir=str(archive / "missing")), conn)
        assert caught.value.error_code == "dir_not_found"


# ---------------------------------------------------------------------------
# record-filing / finalize / versioning
# ---------------------------------------------------------------------------


def _finalized(conn, archive) -> dict:
    _index_archive(conn)
    tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)
    tax_closeout.handle_closeout_record_filing(
        _commit(jurisdiction="US-FED", status="submitted", submitted_at="2026-04-15T20:00:00Z"), conn
    )
    return tax_closeout.handle_closeout_finalize(_commit(), conn)["data"]


def test_finalize_makes_row_immutable_and_record_filing_creates_version_2(db_path, archive):
    with connect(db_path) as conn:
        finalized = _finalized(conn, archive)
        assert finalized["dry_run"] is False and finalized["batch_id"]
        v1 = _closeouts(conn)[0]
        assert (v1["version"], v1["status"]) == (1, "final")
        assert v1["finalized_at"]
        assert json.loads(v1["checklist_json"]), "finalize stores the checklist"

        with pytest.raises(sqlite3.DatabaseError, match="tax_closeout_finalized_immutable"):
            conn.execute("UPDATE tax_closeouts SET filings_json = '{}' WHERE id = ?", (v1["id"],))
        conn.rollback()

        result = tax_closeout.handle_closeout_record_filing(
            _commit(
                jurisdiction="US-FED",
                status="accepted",
                accepted_at="2026-04-16T09:00:00-04:00",
                balance_or_refund_cents=-12345,
                debit_or_refund_date="2026-05-01",
            ),
            conn,
        )["data"]
        assert result["version"] == 2
        assert result["supersedes_id"] == v1["id"]

        rows = _closeouts(conn)
        assert [(row["version"], row["status"]) for row in rows] == [(1, "final"), (2, "draft")]
        v1_after, v2 = rows
        assert v1_after == v1, "finalized row is untouched"
        assert v2["supersedes_id"] == v1["id"]
        assert v2["manifest_sha256"] == v1["manifest_sha256"]
        assert v2["manifest_json"] == v1["manifest_json"]
        filing = json.loads(v2["filings_json"])["US-FED"]
        assert filing == {
            "status": "accepted",
            "submitted_at_utc": "2026-04-15T20:00:00Z",
            "accepted_at": "2026-04-16T13:00:00Z",
            "balance_or_refund_cents": -12345,
            "debit_or_refund_date": "2026-05-01",
        }
        assert json.loads(v1["filings_json"])["US-FED"]["status"] == "submitted"
        batch = conn.execute("SELECT op FROM ledger_batches WHERE id = ?", (result["batch_id"],)).fetchone()
        assert batch["op"] == "tax.closeout.record-filing"


def test_manifest_after_finalize_creates_new_version(db_path, archive):
    with connect(db_path) as conn:
        _finalized(conn, archive)
        (archive / "workpapers/addendum.md").write_text("late addendum")
        _index(conn, b"late addendum", "addendum.md")
        conn.commit()
        data = tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)["data"]
        v1, v2 = _closeouts(conn)
        assert data["version"] == 2 and v2["supersedes_id"] == v1["id"] and v2["status"] == "draft"
        assert v1["status"] == "final" and v2["manifest_sha256"] != v1["manifest_sha256"]
        assert json.loads(v2["filings_json"]) == json.loads(v1["filings_json"])


def test_record_filing_merges_into_draft_in_place(db_path):
    with connect(db_path) as conn:
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="us-ny", status="submitted"), conn)
        tax_closeout.handle_closeout_record_filing(
            _commit(jurisdiction="US-NY", submitted_local="2026-04-15 4:00 PM EDT"), conn
        )
        rows = _closeouts(conn)
        assert len(rows) == 1 and rows[0]["status"] == "draft"
        assert rows[0]["manifest_sha256"] == tax_closeout.EMPTY_MANIFEST_SHA256
        assert json.loads(rows[0]["filings_json"]) == {
            "US-NY": {"status": "submitted", "submitted_local": "2026-04-15 4:00 PM EDT"}
        }


def test_record_filing_preview_writes_nothing_and_validates(db_path):
    with connect(db_path) as conn:
        before = conn.total_changes
        preview = tax_closeout.handle_closeout_record_filing(
            _args(jurisdiction="US-FED", status="submitted"), conn
        )["data"]
        assert preview["dry_run"] is True and preview["would_change"] == 1 and preview["side_effects"] == []
        assert preview["next"].startswith("finance_cli tax closeout record-filing --year 2025 --jurisdiction US-FED")
        bare = tax_closeout.handle_closeout_record_filing(Namespace(year=None, commit=False, reason=None), conn)["data"]
        assert bare["next"] == "finance_cli tax closeout record-filing --commit" and bare["would_change"] == 0
        assert conn.total_changes == before

        for kwargs, code in (
            ({"jurisdiction": "FED", "status": "submitted"}, "invalid_jurisdiction"),
            ({"jurisdiction": "US-FED"}, "filing_status_required"),
            ({"jurisdiction": "US-FED", "status": "submitted", "submitted_at": "2026-04-15T20:00:00"}, "invalid_timestamp"),
            ({"jurisdiction": "US-FED", "status": "accepted", "debit_or_refund_date": "tomorrow"}, "invalid_date"),
            ({"jurisdiction": "US-FED", "status": "accepted", "evidence_sha256": "xyz"}, "invalid_sha256"),
        ):
            with pytest.raises(ValidationError) as caught:
                tax_closeout.handle_closeout_record_filing(_args(**kwargs), conn)
            assert caught.value.error_code == code
        assert _closeouts(conn) == []


def test_record_filing_evidence_must_resolve_in_agent_artifacts(db_path):
    digest = _sha(b"acknowledgement")
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_record_filing(
                _commit(jurisdiction="US-FED", status="accepted", evidence_sha256=digest), conn
            )
        assert caught.value.error_code == "artifact_unresolved"
        assert _closeouts(conn) == []
        _index(conn, b"acknowledgement", "ack.pdf")
        conn.commit()
        tax_closeout.handle_closeout_record_filing(
            _commit(jurisdiction="US-FED", status="accepted", evidence_sha256=digest), conn
        )
        assert json.loads(_closeouts(conn)[0]["filings_json"])["US-FED"]["ack_evidence_sha256"] == digest


def test_finalize_preview_and_requirements(db_path):
    with connect(db_path) as conn:
        before = conn.total_changes
        bare = tax_closeout.handle_closeout_finalize(Namespace(year=None, commit=False, reason=None), conn)["data"]
        assert bare["dry_run"] is True and bare["next"] == "finance_cli tax closeout finalize --commit"
        assert bare["finalizable"] is False
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_finalize(_commit(), conn)
        assert caught.value.error_code == "closeout_draft_missing"

        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="submitted"), conn)
        mid = conn.total_changes
        preview = tax_closeout.handle_closeout_finalize(_args(), conn)["data"]
        assert preview["dry_run"] is True and preview["finalizable"] is True and preview["side_effects"] == []
        assert conn.total_changes == mid and mid > before
        assert _closeouts(conn)[0]["status"] == "draft"

        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_finalize(_args(commit=True), conn)
        assert caught.value.error_code == "missing_reason"


def test_finalize_attach_review_resolves_and_is_recorded(db_path, tmp_path):
    review = tmp_path / "review-verdict.json"
    review.write_bytes(b'{"verdict": "GO"}')
    digest = _sha(review.read_bytes())
    with connect(db_path) as conn:
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="submitted"), conn)
        for bad in ("review", "Review=abc", f"snapshot={digest}", "review=" + str(tmp_path / "nope.json")):
            with pytest.raises(ValidationError):
                tax_closeout.handle_closeout_finalize(_commit(attach=[bad]), conn)
        with pytest.raises(ValidationError) as caught:
            tax_closeout.handle_closeout_finalize(_commit(attach=[f"review={review}"]), conn)
        assert caught.value.error_code == "artifact_unresolved"
        assert _closeouts(conn)[0]["status"] == "draft"

        _index(conn, review.read_bytes(), review.name)
        conn.commit()
        tax_closeout.handle_closeout_finalize(_commit(attach=[f"review={review}"]), conn)
        row = _closeouts(conn)[0]
        assert row["status"] == "final"
        assert json.loads(row["attachments_json"])["review"] == {"sha256": digest, "name": review.name}


# ---------------------------------------------------------------------------
# checklist
# ---------------------------------------------------------------------------


def test_checklist_derives_acceptance_and_side_filings(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "identity.state", "NY", status="asserted", source="user")
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "llc", status="asserted", source="user")
        conn.commit()
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="accepted"), conn)
        before = conn.total_changes
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
        assert conn.total_changes == before, "checklist is read-only"

        assert _item(result, "acceptance:US-FED")["status"] == "done"
        ny = _item(result, "acceptance:US-NY")
        assert (ny["status"], ny["priority"]) == ("open", "P1")
        assert "record-filing" in ny["next_command"] and "US-NY" in ny["next_command"]
        side = _item(result, "side_filing:IT-204-LL")
        assert side["status"] == "open" and side["jurisdiction"] == "US-NY"
        assert _item(result, "form_1099_review")["status"] == "open"
        priorities = [item["priority"] for item in result["data"]["items"]]
        assert priorities == sorted(priorities)
        assert result["data"]["closeout"]["status"] == "draft"

        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-NY", status="rejected"), conn)
        rejected = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "acceptance:US-NY")
        assert (rejected["status"], rejected["priority"]) == ("failed", "P0")


def test_checklist_side_filing_not_applicable_for_non_llc_entity(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_proprietor", status="asserted", source="user")
        conn.commit()
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
        assert _item(result, "side_filing:IT-204-LL")["status"] == "not_applicable"


def test_checklist_is_deterministic(db_path):
    with connect(db_path) as conn:
        first = tax_closeout.handle_closeout_checklist(_args(), conn)["data"]
        second = tax_closeout.handle_closeout_checklist(_args(), conn)["data"]
    assert first == second


def test_send_without_gate_p0_when_submitted_has_no_handoff(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "submitted", "2026-04-15T20:00:00Z")
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
        item = _item(result, "send_without_gate")
        assert (item["priority"], item["severity"], item["status"]) == ("P0", "blocker", "failed")
        assert item["violations"][0]["jurisdiction"] == "US-FED"
        assert "send_without_gate" in result["data"]["summary"]["p0_findings"]
        assert result["summary"]["p0_findings"] >= 1


def test_send_without_gate_flags_handoff_issued_after_submission(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "submitted", "2026-04-15T20:00:00Z")
        _gate_event(conn, "handoff_issued", "2026-04-15T21:00:00Z")
        item = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "send_without_gate")
        assert item["status"] == "failed"


def test_send_without_gate_cleared_when_handoff_precedes_submission(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "handoff_issued", "2026-04-15T19:00:00Z")
        _gate_event(conn, "submitted", "2026-04-15T20:00:00Z")
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
        item = _item(result, "send_without_gate")
        assert item["status"] == "passed"
        assert "send_without_gate" not in result["data"]["summary"]["p0_findings"]


def test_send_without_gate_handoff_for_other_jurisdiction_does_not_clear(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "handoff_issued", "2026-04-15T19:00:00Z", jurisdiction="US-NY")
        _gate_event(conn, "submitted", "2026-04-15T20:00:00Z", jurisdiction="US-FED")
        assert _item(tax_closeout.handle_closeout_checklist(_args(), conn), "send_without_gate")["status"] == "failed"


def test_send_without_gate_not_evaluable_when_table_absent(db_path):
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_gate_events")
        conn.commit()
        item = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "send_without_gate")
        assert item["status"] == "not_evaluable"
        assert item["priority"] == "P0"


def _seed_snapshot_and_review(conn, *, snapshot_sha: str, reviewed_sha: str) -> None:
    conn.execute(
        """
        INSERT INTO tax_filing_snapshots
            (id, tax_year, version, ledger_fingerprint, profile_fingerprint, sha256, payload_json, markdown,
             tables_used_json, blockers_json)
        VALUES ('snap-1', ?, 1, 'l', 'p', ?, '{}', '', '[]', '[]')
        """,
        (YEAR, snapshot_sha),
    )
    conn.execute(
        "INSERT INTO tax_reviews (id, year, snapshot_id, snapshot_sha256, state) VALUES ('review-1', ?, 'snap-1', ?, 'REVIEWED')",
        (YEAR, reviewed_sha),
    )
    conn.commit()


def test_snapshot_hash_mismatch_flagged_and_clear(db_path):
    with connect(db_path) as conn:
        assert _item(tax_closeout.handle_closeout_checklist(_args(), conn), "snapshot_hash_mismatch")["status"] == "not_evaluable"
        _seed_snapshot_and_review(conn, snapshot_sha="a" * 64, reviewed_sha="b" * 64)
        item = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "snapshot_hash_mismatch")
        assert (item["priority"], item["severity"], item["status"]) == ("P0", "blocker", "failed")
        assert item["mismatches"][0] == {
            "snapshot_id": "snap-1",
            "snapshot_sha256": "a" * 64,
            "reviewed_sha256": "b" * 64,
        }
        conn.execute("UPDATE tax_reviews SET snapshot_sha256 = ? WHERE id = 'review-1'", ("a" * 64,))
        conn.commit()
        item = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "snapshot_hash_mismatch")
        assert item["status"] == "passed"


def test_finalize_stores_checklist_and_gate_attachments(db_path):
    with connect(db_path) as conn:
        _seed_snapshot_and_review(conn, snapshot_sha="a" * 64, reviewed_sha="b" * 64)
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="submitted"), conn)
        data = tax_closeout.handle_closeout_finalize(_commit(), conn)["data"]
        assert "snapshot_hash_mismatch" in data["checklist_summary"]["p0_findings"]
        row = _closeouts(conn)[0]
        attachments = json.loads(row["attachments_json"])
        assert attachments["snapshot"] == {"id": "snap-1", "version": 1, "sha256": "a" * 64}
        assert attachments["gate"]["review_id"] == "review-1"
        stored = {item["id"]: item for item in json.loads(row["checklist_json"])}
        assert stored["snapshot_hash_mismatch"]["status"] == "failed"


# ---------------------------------------------------------------------------
# CLI wiring
# ---------------------------------------------------------------------------


def _run(capsys, argv):
    code = main(argv)
    return code, json.loads(capsys.readouterr().out)


def test_cli_closeout_leaves_are_wired_and_prep_gated(db_path, archive, capsys):
    code, payload = _run(capsys, ["tax", "closeout", "manifest", "--year", "2025", "--dir", str(archive)])
    assert code == 0, payload
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["manifest_sha256"]
    assert payload["data"]["next"].endswith("--commit --reason <reason>")

    code, payload = _run(capsys, ["tax", "closeout", "checklist", "--year", "2025"])
    assert code == 0, payload
    assert any(item["id"] == "send_without_gate" for item in payload["data"]["items"])

    code, payload = _run(
        capsys,
        [
            "tax", "closeout", "record-filing", "--year", "2025", "--jurisdiction", "US-FED", "--status", "submitted",
            "--submitted-at", "2026-04-15T20:00:00Z", "--balance-or-refund-cents", "500",
        ],
    )
    assert code == 0, payload
    assert payload["data"]["filing"]["balance_or_refund_cents"] == 500

    code, payload = _run(capsys, ["tax", "closeout", "finalize", "--year", "2025", "--attach", "review=" + "0" * 64])
    assert code != 0 or payload["data"]["finalizable"] is False

    for leaf in ("manifest", "record-filing", "finalize"):
        code, payload = _run(capsys, ["tax", "closeout", leaf, "--year", "2024"])
        assert code != 0 and payload["error_code"] == "prep_mode_required", (leaf, payload)
    code, payload = _run(capsys, ["tax", "closeout", "checklist", "--year", "2024"])
    assert code == 0, payload


def test_send_without_gate_federal_handoff_covers_blank_federal_and_state_submissions(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "handoff_issued", "2026-04-15T19:00:00Z", jurisdiction="US-FED")
        _gate_event(conn, "submitted", "2026-04-15T20:00:00Z", jurisdiction=None)
        _gate_event(conn, "submitted", "2026-04-15T20:01:00Z", jurisdiction="federal")
        _gate_event(conn, "submitted", "2026-04-15T20:02:00Z", jurisdiction="US-NY")
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
        item = _item(result, "send_without_gate")
        assert item["status"] == "passed"
        assert item["submitted_events"] == 3
