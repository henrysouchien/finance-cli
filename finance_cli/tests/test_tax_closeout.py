from __future__ import annotations

import hashlib
import json
import shlex
import sqlite3
from argparse import Namespace
from datetime import date
from pathlib import Path

import pytest

from finance_cli import tax_closeout, tax_profile
from finance_cli.tests._tax_review_fixtures import synthetic_snapshots_match_the_books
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
    synthetic_snapshots_match_the_books(monkeypatch)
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


def test_manifest_preview_cli_lists_unindexed_files_then_the_put_and_commit_steps(db_path, archive):
    with connect(db_path) as conn:
        preview = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)
        report = preview["cli_report"].splitlines()
        data = preview["data"]
        assert report[0] == "tax closeout manifest: preview; no changes written (1 row(s))."
        assert f"; manifest sha256 {data['manifest_sha256']}" in report[1]
        start = report.index(
            f"Not in the agent artifact byte index ({len(ARCHIVE_FILES)}); --commit refuses until their bytes are stored:"
        )
        assert report[start + 1 : start + 1 + len(ARCHIVE_FILES)] == [f"  {relpath}" for relpath in sorted(ARCHIVE_FILES)]
        assert data["index_commands"] and data["index_commands"][0].startswith("finance_cli agent artifact put --file ")
        assert report[-2:] == [f"Next: {data['index_commands'][0]}", f"Then: {data['next']}"]

        _index_archive(conn)
        indexed = tax_closeout.handle_closeout_manifest(_args(dir=str(archive)), conn)
        assert indexed["data"]["index_commands"] == []
        assert "Not in the agent artifact byte index" not in indexed["cli_report"]
        assert indexed["cli_report"].splitlines()[-1] == f"Next: {indexed['data']['next']}"


def test_manifest_classes_files_the_ledger_records_and_says_what_the_user_fills_in(db_path, tmp_path, capsys, monkeypatch):
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path / "data"))
    files = {
        "papers/bank/ironwood_2207_2025_01.pdf": b"%PDF-1.7 statement",
        "papers/forms/corvid.pdf": b"%PDF-1.7 1099-NEC",
        "papers/paid/irs_direct_pay_2025-04-15.pdf": b"%PDF-1.7 payment",
        "papers/bought/deskhaus_order.pdf": b"%PDF-1.7 receipt",
        "papers/misc/notes.pdf": b"%PDF-1.7 nothing recorded",
    }
    root = tmp_path / "archive2025"
    for relpath, data in files.items():
        (root / relpath).parent.mkdir(parents=True, exist_ok=True)
        (root / relpath).write_bytes(data)
    sha = {relpath: _sha(data) for relpath, data in files.items()}
    with connect(db_path) as conn:
        conn.execute("INSERT INTO import_batches (id, source_type, file_hash_sha256) VALUES ('ib1', 'pdf', ?)",
                     (sha["papers/bank/ironwood_2207_2025_01.pdf"],))
        conn.execute("INSERT INTO tax_documents (id, tax_year, doc_type, issuer_key, status, file_sha256) "
                     "VALUES ('doc1', ?, '1099-NEC', 'corvid', 'verified', ?)", (YEAR, sha["papers/forms/corvid.pdf"]))
        conn.execute("INSERT INTO tax_payments (id, tax_year, jurisdiction, kind, amount_cents, paid_on, evidence_sha256) "
                     "VALUES ('pay1', ?, 'US-FED', 'estimated', 750000, '2025-04-15', ?)",
                     (YEAR, sha["papers/paid/irs_direct_pay_2025-04-15.pdf"]))
        conn.execute("INSERT INTO transactions (id, date, description, amount_cents, source) "
                     "VALUES ('t1', '2025-02-06', 'DESKHAUS', -32900, 'manual')")
        receipt_artifact = f"artifact_{_index(conn, files['papers/bought/deskhaus_order.pdf'], 'deskhaus_order.pdf')}_deskhaus_order.pdf"
        conn.execute("INSERT INTO transaction_evidence (id, transaction_id, artifact_id) VALUES ('ev1', 't1', ?)", (receipt_artifact,))
        conn.commit()

    assert main(["tax", "closeout", "manifest", "--year", str(YEAR), "--dir", str(root), "--format", "cli"]) == 0
    report = capsys.readouterr().out.splitlines()
    assert any("5 file(s) (2 evidence, 2 source, 1 workpaper)" in line for line in report)
    assert ("Classified by what the ledger records: 1 payment confirmation, 1 receipt, 1 statement, 1 tax form"
            in report)
    proposals = report[report.index("Review-only cleanup proposals (1; nothing is deleted or moved):") + 1]
    assert proposals == "  papers/misc/notes.pdf: unclassified"
    note = ("In the commands below, put your own words in place of <reason> (why these files are stored and archived); "
            "run with <reason> left in, they refuse it.")
    put = next(line for line in report if line.startswith("Next: finance_cli agent artifact put"))
    assert report.index(note) < report.index(put) and put.endswith("--commit --reason '<reason>'")

    # The printed line runs once <reason> is the user's words.
    command = shlex.split(put.removeprefix("Next: "))[1:]
    assert main([*command[:-1], "archiving my 2025 tax papers", "--format", "cli"]) == 0
    assert "stored 4 new file(s)" in capsys.readouterr().out
    assert main(["tax", "closeout", "manifest", "--year", str(YEAR), "--dir", str(root), "--format", "cli"]) == 0
    assert "agent artifact put" not in capsys.readouterr().out


def test_prep_status_next_step_follows_the_closeout(db_path, archive, monkeypatch):
    from finance_cli.commands import common, tax_cmd

    monkeypatch.setattr(common, "local_today", lambda: date(2026, 12, 1))
    with connect(db_path) as conn:
        def status() -> dict:
            return tax_cmd.handle_prep_status(Namespace(year=YEAR), conn)

        assert status()["data"]["next"] == f"finance_cli tax intake next --year {YEAR}"
        _index_archive(conn)
        tax_closeout.handle_closeout_manifest(_commit(dir=str(archive)), conn)
        draft = status()
        assert draft["data"]["closeout"]["status"] == "draft"
        assert draft["data"]["next"] == f"finance_cli tax closeout checklist --year {YEAR}"
        finalized = _finalized(conn, archive)

        final = status()
        frozen = finalized["unresolved_items"]
        assert frozen, "the fixture finalizes with open checklist items"
        assert final["data"]["closeout"]["status"] == "final" and final["summary"]["closed_out"] is True
        assert final["data"]["closeout"]["unresolved_items"] == frozen
        assert final["data"]["next"] == next(item["next_command"] for item in frozen if item.get("next_command"))
        report = final["cli_report"]
        assert f"TY{YEAR} is closed out (closeout version 1 finalized " in report
        assert f"with {len(frozen)} open/failed checklist item(s) that the final version recorded open (each with its current next step):" in report
        for item in frozen:
            assert tax_closeout.checklist_item_line(item) in report
        assert "nothing is left" not in report.lower()
        assert report.count("Next: ") == sum(1 for item in frozen if item.get("next_command"))


def test_prep_status_says_nothing_left_only_when_the_closeout_froze_no_open_item(db_path, archive, monkeypatch):
    from finance_cli.commands import common, tax_cmd

    monkeypatch.setattr(common, "local_today", lambda: date(2026, 12, 1))
    monkeypatch.setattr(tax_closeout, "build_checklist", lambda conn, year, closeout=None: [])
    with connect(db_path) as conn:
        assert _finalized(conn, archive)["unresolved_items"] == []
        final = tax_cmd.handle_prep_status(Namespace(year=YEAR), conn)
        assert final["data"]["next"] is None
        assert final["cli_report"].endswith(
            f"Every checklist item is resolved; nothing is left to do for TY{YEAR}."
        )
        monkeypatch.setattr(common, "local_today", lambda: date(2027, 6, 1))
        later = tax_cmd.handle_prep_status(Namespace(year=YEAR), conn)
    assert later["data"]["next"] == f"finance_cli tax prep status --year {YEAR + 1}"
    assert later["cli_report"].endswith(f"Next: {later['data']['next']}")


@pytest.mark.parametrize("with_open_items", [True, False])
def test_prep_status_lists_the_items_the_final_closeout_left_for_after_filing(
    db_path, archive, monkeypatch, with_open_items
):
    from finance_cli.commands import common, tax_cmd

    deferred = tax_closeout._item(
        "deferred_review_items", priority="P2", severity="minor", status="deferred",
        summary="1 review item(s) were deferred to after filing; each still needs its follow-up",
        deferred_items=[{"id": "ri_1", "severity": "minor", "title": "Home office square footage",
                         "follow_up": "measure the office in January"}],
    )
    monkeypatch.setattr(common, "local_today", lambda: date(2026, 12, 1))
    if with_open_items:
        monkeypatch.setattr(tax_closeout, "_deferred_review_items", lambda conn, year: [deferred])
    else:
        monkeypatch.setattr(tax_closeout, "build_checklist", lambda conn, year, closeout=None: [deferred])
    with connect(db_path) as conn:
        finalized = _finalized(conn, archive)
        status = tax_cmd.handle_prep_status(Namespace(year=YEAR), conn)

    assert status["data"]["closeout"]["deferred_items"] == [deferred]
    assert bool(status["data"]["closeout"]["unresolved_items"]) is with_open_items
    report = status["cli_report"]
    assert "nothing is left" not in report.lower()
    assert report.endswith(
        "Left for after filing (recorded in the final closeout):\n"
        + tax_closeout.checklist_item_line(deferred)
    )
    assert "      - ri_1 [minor] Home office square footage -- follow-up: measure the office in January" in report
    if with_open_items:
        assert (f"with {len(finalized['unresolved_items'])} open/failed checklist item(s) that the final version "
                "recorded open (each with its current next step):") in report
    else:
        assert "Every checklist item is resolved except the items left for after filing below." in report
        assert status["data"]["next"] is None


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
        assert ny["next_command"] == (f"finance_cli tax gate-event record --year {YEAR} --type submitted "
                                      "--jurisdiction NY --at <ISO8601> --evidence <EVIDENCE_FILE>")
        side = _item(result, "side_filing:IT-204-LL")
        assert side["status"] == "open" and side["jurisdiction"] == "US-NY"
        assert _item(result, "form_1099_review")["status"] == "open"
        priorities = [item["priority"] for item in result["data"]["items"]]
        assert priorities == sorted(priorities)
        assert result["data"]["closeout"]["status"] == "draft"

        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-NY", status="rejected"), conn)
        rejected = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "acceptance:US-NY")
        assert (rejected["status"], rejected["priority"]) == ("failed", "P0")


def _answer_from(next_command: str, value: str, conn) -> None:
    """Run an intake-answer command as printed, with the user's choice substituted for its placeholder."""
    from finance_cli import tax_intake

    argv = shlex.split(next_command.replace("<true|false>", value))
    assert argv[:4] == ["finance_cli", "tax", "intake", "answer"]
    facts = json.loads(argv[argv.index("--facts") + 1])
    assert tax_intake.answer_questions(conn, YEAR, facts, commit=True, reason=REASON)["rejected"] == []


def test_form_1099_line_closes_on_the_attested_intake_answers(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_prop", status="asserted", source="user")
        conn.commit()
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "form_1099_review")
        assert line["status"] == "open" and "biz 1099-report" in line["summary"]
        ask_required = line["next_command"]
        assert '"fact_key":"business.payments_requiring_1099"' in ask_required

        _answer_from(ask_required, "false", conn)
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "form_1099_review")
        assert (line["status"], line["answer"], line["answer_status"], line["verified"]) == ("done", False, "attested", False)
        assert "No payments required Forms 1099 (attested by user at " in line["summary"]
        assert "the taxpayer's statement, not verified" in line["summary"] and line["next_command"] is None

        _answer_from(ask_required, "true", conn)
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "form_1099_review")
        assert line["status"] == "open" and '"fact_key":"business.filed_required_1099s"' in line["next_command"]

        _answer_from(line["next_command"], "false", conn)
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "form_1099_review")
        assert (line["status"], line["priority"]) == ("open", "P1") and "required and not filed" in line["summary"]
        assert '"value":true' in line["next_command"]

        _answer_from(line["next_command"], "true", conn)
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "form_1099_review")
        assert line["status"] == "done" and "Every required Form 1099 was filed (attested by user" in line["summary"]


def test_estimated_payments_line_closes_on_an_attested_none_made_or_a_recorded_payment(db_path, capsys):
    with connect(db_path) as conn:
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "estimated_tax_payments")
        assert line["status"] == "open" and f"No tax payments recorded for {YEAR}" in line["summary"]
        ask_made = line["next_command"]
        assert '"fact_key":"payments.estimated_payments_made"' in ask_made

        _answer_from(ask_made, "false", conn)
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "estimated_tax_payments")
        assert (line["status"], line["answer"], line["verified"], line["next_command"]) == ("done", False, False, None)
        assert f"No estimated or extension payment was made for {YEAR} (attested by user at " in line["summary"]

        _answer_from(ask_made, "true", conn)
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "estimated_tax_payments")
        assert (line["status"], line["priority"]) == ("open", "P1") and "none is recorded" in line["summary"]
        record = line["next_command"]
        assert record.startswith(f"finance_cli tax payments add --year {YEAR} --kind estimated --amount-cents <amount_cents> --paid-on <YYYY-MM-DD>")

    argv = shlex.split(record.replace("<amount_cents>", "50000").replace("<YYYY-MM-DD>", "2025-06-16").replace("<reason>", "paid-Q2"))
    assert main(argv[1:]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        line = _item(tax_closeout.handle_closeout_checklist(_args(), conn), "estimated_tax_payments")
    assert line["status"] == "done" and "1 estimated/balance payment(s) recorded" in line["summary"]


def test_a_line_closed_after_closeout_is_recorded_by_finalizing_a_new_version(db_path):
    from finance_cli.commands import tax_cmd

    with connect(db_path) as conn:
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="accepted"), conn)
        tax_closeout.handle_closeout_finalize(_commit(), conn)
        frozen = tax_closeout.closeout_state(conn, YEAR)
        assert frozen["version"] == 1 and "estimated_tax_payments" in {item["id"] for item in frozen["unresolved_items"]}
        nothing = tax_closeout.handle_closeout_finalize(_args(), conn)
        assert "nothing to finalize (version 1 is already final and the checklist reads as it froze)" in nothing["cli_report"]

        _answer_from(next(item["next_command"] for item in frozen["unresolved_items"] if item["id"] == "estimated_tax_payments"), "false", conn)
        status = tax_cmd.handle_prep_status(Namespace(year=YEAR), conn)
        report = status["cli_report"]
        assert "Closed after closeout v1 (not yet in a final version):" in report
        assert "estimated_tax_payments: No estimated or extension payment was made for 2025 (attested by user at " in report
        assert "estimated_tax_payments" not in report.split("Closed after closeout v1")[0]
        finalize = f"finance_cli tax closeout finalize --year {YEAR} --commit --reason <reason>"
        assert status["data"]["next"] == finalize and report.endswith(f"Next: {finalize}")

        preview = tax_closeout.handle_closeout_finalize(_args(), conn)
        assert "would freeze version 2 as final, superseding final version 1" in preview["cli_report"]
        assert "Closed after closeout v1 (recorded in this version):" in preview["cli_report"]
        argv = shlex.split(finalize.replace("<reason>", "record lines closed after closeout"))
        committed = tax_closeout.handle_closeout_finalize(_commit(year=int(argv[argv.index("--year") + 1])), conn)
        assert committed["data"]["version"] == 2 and committed["data"]["supersedes_final_version"] == 1
        rows = _closeouts(conn)
        assert [(row["version"], row["status"], row["supersedes_id"]) for row in rows] == [
            (1, "final", None), (2, "final", "tax_closeout_2025_v1"),
        ]
        after = tax_closeout.closeout_state(conn, YEAR)
        assert "estimated_tax_payments" not in {item["id"] for item in after["unresolved_items"]}
        assert "Closed after closeout" not in tax_cmd.handle_prep_status(Namespace(year=YEAR), conn)["cli_report"]
        assert "nothing to finalize (version 2 is already final" in tax_closeout.handle_closeout_finalize(_args(), conn)["cli_report"]


def _cli(capsys, *argv: str) -> tuple[int, str]:
    code = main([*argv, "--format", "cli"])
    out = capsys.readouterr().out
    return code, "\n".join(line for line in out.splitlines() if not line.startswith("DB target:"))


@pytest.fixture
def closed_out_year(db_path, monkeypatch, capsys):
    """TY2025 closed out with one open line (estimated_tax_payments); every other line reads resolved."""
    monkeypatch.setattr(tax_closeout, "_snapshot_hash_mismatch", lambda conn, year: tax_closeout._item(
        "snapshot_hash_mismatch", priority="P0", severity="blocker", status="done", summary="snapshot matches the review"))
    with connect(db_path) as conn:
        from finance_cli import tax_intake

        assert tax_intake.answer_questions(conn, YEAR, [
            {"fact_key": "business.entity_type", "value": "sole_prop"},
            {"fact_key": "business.payments_requiring_1099", "value": False, "status": "attested"},
        ], commit=True, reason=REASON)["rejected"] == []
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="accepted"), conn)
    code, report = _cli(capsys, "tax", "closeout", "finalize", "--year", str(YEAR), "--commit", "--reason", "close out")
    assert code == 0 and "froze version 1 as final" in report and "estimated_tax_payments" in report
    return db_path


def test_prep_status_after_a_line_closes_post_closeout_says_one_thing(closed_out_year, capsys):
    with connect(closed_out_year) as conn:
        _answer_from(
            "finance_cli tax intake answer --year 2025 --facts "
            "'[{\"fact_key\":\"payments.estimated_payments_made\",\"value\":<true|false>,\"status\":\"attested\"}]' "
            "--commit --reason <reason>",
            "false", conn,
        )
    finalize = f"finance_cli tax closeout finalize --year {YEAR} --commit --reason <reason>"
    code, report = _cli(capsys, "tax", "prep", "status", "--year", str(YEAR))
    assert code == 0
    assert "nothing is left to do" not in report
    assert ("Every checklist item now reads resolved, but the final version does not record it yet: "
            "record it as a new final closeout version (the checklist changed since closeout v1).") in report
    assert "Closed after closeout v1 (not yet in a final version):" in report
    assert report.count("record it as a new final closeout version") == 1
    assert report.endswith(f"Next: {finalize}")

    code, report = _cli(capsys, *shlex.split(finalize.replace("<reason>", "record-closed-line"))[1:])
    assert code == 0 and "froze version 2 as final, superseding final version 1" in report
    code, report = _cli(capsys, "tax", "prep", "status", "--year", str(YEAR))
    assert "nothing is left to do for TY2025." in report and "record it as a new final" not in report


def test_finalize_commit_on_an_unchanged_final_version_says_what_the_preview_says(closed_out_year, capsys):
    code_preview, preview = _cli(capsys, "tax", "closeout", "finalize", "--year", str(YEAR))
    code_commit, committed = _cli(capsys, "tax", "closeout", "finalize", "--year", str(YEAR), "--commit", "--reason", "again")
    expected = "tax closeout finalize 2025: nothing to finalize (version 1 is already final and the checklist reads as it froze)."
    assert (code_preview, preview) == (0, expected)
    assert (code_commit, committed) == (0, expected)
    with connect(closed_out_year) as conn:
        assert [row["version"] for row in _closeouts(conn)] == [1]


def test_prep_status_shows_a_frozen_line_with_the_live_checklist_next_command(db_path, monkeypatch, capsys):
    """A version finalized by an earlier build froze older Next commands; prep status shows each line as the live
    checklist derives it, so prep status and `tax closeout checklist` name the same command."""
    monkeypatch.setattr(tax_closeout, "_snapshot_hash_mismatch", lambda conn, year: tax_closeout._item(
        "snapshot_hash_mismatch", priority="P0", severity="blocker", status="done", summary="snapshot matches the review"))
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_prop", status="asserted", source="user")
        conn.commit()
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="accepted"), conn)
    old_lines = [
        tax_closeout._item("estimated_tax_payments", priority="P2", severity="info", status="open",
                           summary=f"No tax payments recorded for {YEAR}", next_command=f"finance_cli tax payments list --year {YEAR}"),
        tax_closeout._item("form_1099_review", priority="P2", severity="minor", status="open",
                           summary="Review contractor payments for 1099 filing obligations",
                           next_command=f"finance_cli biz 1099-report --year {YEAR}"),
    ]
    with monkeypatch.context() as earlier_build:
        earlier_build.setattr(tax_closeout, "_profile_items", lambda conn, year: old_lines)
        code, _report = _cli(capsys, "tax", "closeout", "finalize", "--year", str(YEAR), "--commit", "--reason", "close out")
        assert code == 0

    code, status = _cli(capsys, "tax", "prep", "status", "--year", str(YEAR))
    code_checklist, checklist = _cli(capsys, "tax", "closeout", "checklist", "--year", str(YEAR))
    assert code == code_checklist == 0
    assert "tax payments list" not in status and "biz 1099-report --year 2025\n" not in status
    assert "that the final version recorded open (each with its current next step):" in status
    for line_id, fact_key in (("estimated_tax_payments", "payments.estimated_payments_made"),
                              ("form_1099_review", "business.payments_requiring_1099")):
        live = next(chunk for chunk in checklist.split("\n  P") if f" {line_id}: " in chunk)
        next_line = next(line for line in live.splitlines() if line.strip().startswith("Next: "))
        assert f'"fact_key":"{fact_key}"' in next_line
        assert next_line in status, line_id
    with connect(db_path) as conn:
        frozen = {item["id"]: item for item in tax_closeout.closeout_state(conn, YEAR)["unresolved_items"]}
        assert frozen["estimated_tax_payments"]["next_command"] == f"finance_cli tax payments list --year {YEAR}"  # the record keeps what it froze


def test_checklist_side_filing_not_applicable_for_non_llc_entity(db_path):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "identity.state", "NY", status="asserted", source="user")
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_proprietor", status="asserted", source="user")
        conn.commit()
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
        assert _item(result, "side_filing:IT-204-LL")["status"] == "not_applicable"


def test_closeout_1099_line_names_the_contractor_steps_and_reads_a_linked_issued_form_as_on_file(db_path, capsys):
    from finance_cli import txn_evidence
    from finance_cli.tests.test_mileage_and_contractors import _seed_line11_dataset, _seed_txn

    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "sole_prop", status="asserted", source="user")
        for key in ("business.payments_requiring_1099", "business.filed_required_1099s"):
            tax_profile.set_fact(conn, YEAR, key, True, status="attested", source="user")
        account_id = _seed_line11_dataset(conn)
        payment = _seed_txn(conn, account_id=account_id, amount_cents=-360_000, date_str="2025-05-15",
                            category_name="1099 Contract Labor")
        conn.commit()

    def line() -> tuple[str, str | None]:
        report = _cli(capsys, "tax", "closeout", "checklist", "--year", str(YEAR))[1].splitlines()
        index = next(i for i, text in enumerate(report) if "form_1099_review:" in text)
        follow = report[index + 1].strip() if index + 1 < len(report) else ""
        return report[index], follow.removeprefix("Next: ") if follow.startswith("Next: ") else None

    summary, next_command = line()
    assert "1 Contract Labor payment(s) are not linked to a contractor" in summary
    assert next_command == f"finance_cli biz contractor add --name '<contractor name>' --year {YEAR}"
    assert main([*shlex.split(next_command.replace("<contractor name>", "Ibrahim Castellano"))[1:], "--format", "cli"]) == 0
    link = [text.removeprefix("Next: ") for text in capsys.readouterr().out.splitlines() if text.startswith("Next: ")]
    assert main([*shlex.split(link[0])[1:], "--format", "cli"]) == 0
    capsys.readouterr()

    summary, next_command = line()
    assert summary.split()[1] == "done"
    assert summary.endswith("; no issued form or IRS receipt linked for Ibrahim Castellano")
    assert next_command == f"finance_cli txn evidence add --txn {payment} --artifact <artifact_id> --kind other"

    with connect(db_path) as conn:
        _index(conn, b"IRIS receipt", "irs_iris_receipt.pdf")
        artifact_id = conn.execute("SELECT id FROM agent_artifacts WHERE name = 'irs_iris_receipt.pdf'").fetchone()[0]
        txn_evidence.handle_add(Namespace(txn_id=payment, artifact_id=artifact_id, kind="other", commit=True,
                                          reason="the IRS receipt for the 1099-NEC I issued"), conn)
    summary, next_command = line()
    assert summary.endswith("; document on file for Ibrahim Castellano: irs_iris_receipt.pdf "
                            "(not a filing CashNerd verified)")
    assert next_command is None


def test_checklist_records_filings_from_the_software_confirmation_and_lists_only_the_filer_side_filings(
        db_path, tmp_path, capsys):
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, YEAR, "identity.state", "CA", status="asserted", source="user")
        tax_profile.set_fact(conn, YEAR, "business.entity_type", "llc", status="asserted", source="user")
        conn.commit()
    code, report = _cli(capsys, "tax", "closeout", "checklist", "--year", str(YEAR))
    assert code == 0
    assert "IT-204-LL" not in report  # a New York form is not a California filer's
    assert "--status submitted" not in report
    assert ("No filing recorded for US-CA; once the return is sent, record the tax software's submission page or email\n"
            f"      Next: finance_cli tax gate-event record --year {YEAR} --type submitted --jurisdiction CA "
            "--at <ISO8601> --evidence <EVIDENCE_FILE>") in report

    confirmation = tmp_path / "ftb-accepted.eml"
    confirmation.write_text("Your California return was accepted on April 20, 2026.")
    next_line = next(line for line in report.splitlines() if "--jurisdiction CA" in line).split("Next: ", 1)[1]
    filled = next_line.replace("--type submitted", "--type accepted").replace("<ISO8601>", "2026-04-20T18:00:00Z")
    filled = filled.replace("<EVIDENCE_FILE>", str(confirmation))
    assert main([*shlex.split(filled)[1:], "--commit", "--reason", "FTB accepted", "--format", "cli"]) == 0
    capsys.readouterr()

    code, report = _cli(capsys, "tax", "closeout", "checklist", "--year", str(YEAR))
    record = next(line for line in report.splitlines() if "--jurisdiction US-CA" in line).split("Next: ", 1)[1]
    assert record.startswith(f"finance_cli tax closeout record-filing --year {YEAR} --jurisdiction US-CA "
                             "--status accepted --accepted-at 2026-04-20T18:00:00Z --evidence-sha256 ")
    assert main([*shlex.split(record.replace("<reason>", "'FTB accepted'"))[1:], "--format", "cli"]) == 0
    capsys.readouterr()
    code, report = _cli(capsys, "tax", "closeout", "checklist", "--year", str(YEAR))
    assert "acceptance:US-CA: US-CA return accepted" in report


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


def test_finalize_freezes_send_without_gate_and_names_every_unresolved_item(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "submitted", "2026-11-30T21:00:00Z")
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="submitted"), conn)
        preview = tax_closeout.handle_closeout_finalize(_args(), conn)
        assert "would be recorded in it as-is, including P0 finding(s) send_without_gate" in preview["cli_report"]

        result = tax_closeout.handle_closeout_finalize(_commit(), conn)
        data = result["data"]
        assert data["dry_run"] is False and data["closeout"]["status"] == "final"
        unresolved = {item["id"]: item for item in data["unresolved_items"]}
        assert unresolved["send_without_gate"]["status"] == "failed"
        for item in unresolved.values():
            assert f"{item['id']}: {item['summary']}" in result["cli_report"]
        stored = {item["id"]: item for item in json.loads(_closeouts(conn)[0]["checklist_json"])}
        assert stored["send_without_gate"]["status"] == "failed"


def test_checklist_cli_report_lists_each_item_with_its_next_command(db_path):
    with connect(db_path) as conn:
        _gate_event(conn, "submitted", "2026-11-30T21:00:00Z")
        result = tax_closeout.handle_closeout_checklist(_args(), conn)
    report = result["cli_report"]
    for item in result["data"]["items"]:
        assert f"{item['priority']} {item['status']:<14} {item['id']}: {item['summary']}" in report
        if item.get("next_command"):
            assert f"Next: {item['next_command']}" in report


def test_checklist_and_finalize_list_items_deferred_to_after_filing(db_path):
    from finance_cli import tax_review

    with connect(db_path) as conn:
        [item] = tax_review.open_items(conn, YEAR, source="reviewer", items=[{"kind": "finding", "severity": "minor", "summary": "Keep the ZQX receipt"}])
        tax_review.handle_review_disposition(
            _commit(item_id=item["id"], action="defer_post_filing", rationale="obtain the receipt from the vendor by May 1"), conn
        )
        checklist = tax_closeout.handle_closeout_checklist(_args(), conn)
        deferred = next(entry for entry in checklist["data"]["items"] if entry["id"] == "deferred_review_items")
        assert deferred["status"] == "deferred"
        assert deferred["deferred_items"] == [
            {"id": item["id"], "severity": "minor", "title": "Keep the ZQX receipt", "follow_up": "obtain the receipt from the vendor by May 1"}
        ]
        line = f"- {item['id']} [minor] Keep the ZQX receipt -- follow-up: obtain the receipt from the vendor by May 1"
        assert line in checklist["cli_report"]
        tax_closeout.handle_closeout_record_filing(_commit(jurisdiction="US-FED", status="submitted"), conn)
        final = tax_closeout.handle_closeout_finalize(_commit(), conn)
        assert "Left for after filing (recorded in the final closeout):" in final["cli_report"] and line in final["cli_report"]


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
