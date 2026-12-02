from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from pypdf import PdfWriter

from finance_cli import agent_artifacts as artifacts
from finance_cli import db, ledger_guard, taxdocs
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.sync_protocol import REPLICATED_TABLES

PDF = b"%PDF-1.7\nvalid fixture bytes\n%%EOF\n"


@pytest.fixture
def store(tmp_path, monkeypatch):
    root = tmp_path / "data"
    root.mkdir()
    monkeypatch.setattr(artifacts.config, "get_data_dir", lambda: root)
    path = root / "finance.db"
    initialize_database(path)
    with connect(path, session_id="artifact-test") as conn:
        yield conn, root


def register_pdf(conn, rel_path="taxdocs/form.pdf", name="form.pdf", data=PDF):
    artifacts.write_artifact_bytes(conn, rel_path, data)
    return artifacts.register_artifact(
        conn, sha256=hashlib.sha256(data).hexdigest(), rel_path=rel_path,
        name=name, size_bytes=len(data), magic="application/pdf", metadata={"kind": "source"},
    )


def snapshot(conn, root):
    tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    rows = {name: [tuple(row) for row in conn.execute(f'SELECT * FROM "{name}"')] for name in tables}
    files = {str(path.relative_to(root)): path.read_bytes() for path in root.rglob("*") if path.is_file()}
    dirs = {str(path.relative_to(root)) for path in root.rglob("*") if path.is_dir()}
    return rows, files, dirs


def test_register_and_verified_resolution_in_caller_transaction(store):
    conn, root = store
    record = register_pdf(conn)
    assert "metadata" not in record  # Return only schema columns, usable by ledger audit.
    assert json.loads(record["metadata_json"]) == {"kind": "source"}
    assert record["producer"] == "agent"
    resolved = artifacts.resolve_artifact(conn, record["sha256"])
    assert resolved["id"] == record["id"]
    assert resolved["verified"] is True
    assert artifacts.read_artifact_bytes(conn, resolved) == PDF
    conn.rollback()
    assert conn.execute("SELECT count(*) FROM agent_artifacts").fetchone()[0] == 0
    assert (root / record["rel_path"]).read_bytes() == PDF


def test_duplicate_sha_and_name_rejected_but_alias_name_allowed(store):
    conn, _ = store
    record = register_pdf(conn)
    with pytest.raises(ValueError, match="duplicate"):
        artifacts.register_artifact(conn, sha256=record["sha256"], rel_path=record["rel_path"],
                                    name=record["name"], size_bytes=len(PDF), magic="application/pdf")
    alias = artifacts.register_artifact(conn, sha256=record["sha256"], rel_path=record["rel_path"],
                                        name="alias.pdf", size_bytes=len(PDF), magic="application/pdf")
    assert alias["id"] != record["id"]


def test_non_pdf_named_pdf_rejected_without_index_or_file_writes(store, tmp_path):
    conn, root = store
    source = tmp_path / "error.pdf"
    source.write_bytes(b"<html>not signed in</html>")
    before = snapshot(conn, root)
    with pytest.raises(ValueError, match="magic_bytes"):
        artifacts.handle_put(SimpleNamespace(file=str(source), commit=True, reason="upload"), conn)
    assert snapshot(conn, root) == before


@pytest.mark.parametrize("rel_path", ["../escape.pdf", "/tmp/escape.pdf", "uploads/../escape.pdf",
                                      "uploads//form.pdf", "uploads/./form.pdf", "other/form.pdf",
                                      "uploads\\form.pdf"])
def test_path_containment_rejects_untrusted_paths(store, rel_path):
    conn, root = store
    before = snapshot(conn, root)
    with pytest.raises(ValueError, match="path"):
        artifacts.write_artifact_bytes(conn, rel_path, PDF)
    assert snapshot(conn, root) == before


def test_symlink_escape_rejected_for_writes_and_resolution(store, tmp_path):
    conn, root = store
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "uploads").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="escapes"):
        artifacts.write_artifact_bytes(conn, "uploads/form.pdf", PDF)
    record = register_pdf(conn)
    conn.execute("UPDATE agent_artifacts SET rel_path='uploads/form.pdf' WHERE id=?", (record["id"],))
    with pytest.raises(ValueError, match="escapes"):
        artifacts.resolve_artifact(conn, record["sha256"])
    assert not list(outside.iterdir())


def test_put_and_delete_previews_have_canonical_envelope_and_no_writes(store, tmp_path):
    conn, root = store
    source = tmp_path / "form.pdf"
    source.write_bytes(PDF)
    before = snapshot(conn, root)
    result = artifacts.handle_put(SimpleNamespace(file=str(source)), conn)["data"]
    assert result["dry_run"] is True
    assert result["would_change"] == 1
    assert {"plan_hash", "batch_id", "backup_path", "next"} <= result.keys()
    assert result["batch_id"] is None and result["backup_path"] is None
    assert snapshot(conn, root) == before
    record = register_pdf(conn)
    conn.commit()
    before = snapshot(conn, root)
    result = artifacts.handle_delete(SimpleNamespace(id=record["id"]), conn)["data"]
    assert result["dry_run"] is True and result["would_change"] == 1
    assert result["bytes_retained"] is True
    assert snapshot(conn, root) == before


@pytest.mark.parametrize("handler", [artifacts.handle_put, artifacts.handle_delete])
def test_mutations_require_reason_before_writes(store, handler):
    conn, root = store
    before = snapshot(conn, root)
    with pytest.raises(ValueError, match="--reason"):
        handler(SimpleNamespace(commit=True), conn)
    assert snapshot(conn, root) == before


def test_committed_put_is_idempotent_and_delete_retains_bytes(store, tmp_path, monkeypatch):
    conn, root = store
    monkeypatch.setattr(artifacts, "resolve_backup", lambda conn: "artifact-backup.db")
    monkeypatch.setattr(ledger_guard, "resolve_backup", lambda conn, *args: "artifact-backup.db")
    source = tmp_path / "form.pdf"
    source.write_bytes(PDF)
    args = SimpleNamespace(file=str(source), commit=True, reason="archive source")
    result = artifacts.handle_put(args, conn)["data"]
    assert result["dry_run"] is False and result["batch_id"]
    record = artifacts.resolve_artifact(conn, hashlib.sha256(PDF).hexdigest())
    assert artifacts.handle_show(SimpleNamespace(id=record["id"]), conn)["data"]["artifact"]["id"] == record["id"]
    assert artifacts.handle_verify(SimpleNamespace(id=record["id"]), conn)["data"]["verified"] is True
    assert artifacts.handle_list(SimpleNamespace(), conn)["summary"]["count"] == 1
    before = snapshot(conn, root)
    rerun = artifacts.handle_put(args, conn)["data"]
    assert rerun["would_change"] == 0 and rerun["artifacts"][0]["existing"] is True
    assert snapshot(conn, root) == before
    deleted = artifacts.handle_delete(SimpleNamespace(id=record["id"], commit=True, reason="unindex"), conn)["data"]
    assert deleted["bytes_retained"] is True and deleted["batch_id"]
    assert conn.execute("SELECT count(*) FROM agent_artifacts").fetchone()[0] == 0
    assert (root / record["rel_path"]).read_bytes() == PDF


def test_list_cli_report_is_one_readable_line_per_artifact(store):
    conn, _ = store
    empty = artifacts.handle_list(SimpleNamespace(), conn)["cli_report"]
    assert empty.splitlines() == [
        "agent artifact list: no artifacts indexed.",
        "Next: finance_cli agent artifact put --file <path> --commit --reason '<reason>'",
    ]
    record = register_pdf(conn)
    lines = artifacts.handle_list(SimpleNamespace(), conn)["cli_report"].splitlines()
    assert lines[0] == "agent artifact list: 1 indexed artifact(s)"
    assert lines[1] == (
        f"  {record['id']}  {record['created_at']}  form.pdf  {len(PDF)} bytes  application/pdf  producer agent"
        f"  sha256 {record['sha256']}"
    )


def test_show_verify_and_delete_print_readable_reports(store):
    conn, _ = store
    record = register_pdf(conn)
    head = [
        f"  name form.pdf  {len(PDF)} bytes  application/pdf  producer agent  created {record['created_at']}",
        f"  sha256 {record['sha256']}",
    ]
    shown = artifacts.handle_show(SimpleNamespace(id=record["id"]), conn)["cli_report"].splitlines()
    assert shown == [
        f"agent artifact show: {record['id']}",
        *head,
        "  stored at taxdocs/form.pdf (in the finance data directory)",
        '  metadata {"kind": "source"}',
        f"Next: finance_cli agent artifact verify --id {record['id']}",
    ]
    verified = artifacts.handle_verify(SimpleNamespace(sha256=record["sha256"]), conn)
    assert verified["data"]["integrity"]["bytes_match"] is True
    assert verified["cli_report"].splitlines() == [
        f"agent artifact verify: the stored bytes match the index for {record['id']}",
        *head,
        "  stored at taxdocs/form.pdf (present); size, content type and sha256 all match",
    ]
    preview = artifacts.handle_delete(SimpleNamespace(id=record["id"]), conn)
    assert preview["cli_report"].splitlines() == [
        f"[PREVIEW] agent artifact delete: would remove the index entry {record['id']}; its bytes stay at "
        "taxdocs/form.pdf for ledger undo and any sha256 reference. Nothing saved.",
        *head,
        f"Next: finance_cli agent artifact delete --id {record['id']} --commit --reason '<reason>'",
    ]


@pytest.mark.parametrize(
    ("tamper", "problem", "path_state"),
    [
        (PDF.replace(b"valid", b"wrong"), "artifact integrity: sha256 mismatch", "present"),
        (None, "artifact bytes unavailable: taxdocs/form.pdf", "missing: no file at that path"),
    ],
)
def test_verify_refusal_names_the_mismatch_and_how_to_repair_it(store, tamper, problem, path_state):
    conn, root = store
    record = register_pdf(conn)
    stored = root / record["rel_path"]
    if tamper is None:
        stored.unlink()
    else:
        stored.write_bytes(tamper)
    with pytest.raises(ValidationError) as refused:
        artifacts.handle_verify(SimpleNamespace(id=record["id"]), conn)
    assert refused.value.error_code == "artifact_integrity_failed"
    assert str(refused.value) == (
        f"[artifact_integrity_failed] agent artifact verify: the stored bytes do NOT match the index for {record['id']} "
        f"(form.pdf, sha256 {record['sha256']}): {problem}; stored at taxdocs/form.pdf ({path_state})"
    )
    assert refused.value.context["integrity"]["bytes_match"] is False
    assert refused.value.next_steps[0].endswith(f"then check again: finance_cli agent artifact verify --id {record['id']}")
    assert f"finance_cli agent artifact delete --id {record['id']} --commit --reason '<why>'" in refused.value.next_steps[1]


@pytest.mark.parametrize("tamper,expected", [(b"%PDF-", "size_bytes"),
    (PDF.replace(b"valid", b"wrong"), "sha256"), (b"!" * len(PDF), "magic_bytes")])
def test_verified_resolution_detects_integrity_failure(store, tamper, expected):
    conn, root = store
    record = register_pdf(conn)
    (root / record["rel_path"]).write_bytes(tamper)
    with pytest.raises(ValueError, match=expected):
        artifacts.resolve_artifact(conn, record["sha256"])
    assert artifacts.resolve_artifact(conn, record["sha256"], verify=False)["id"] == record["id"]


def test_registration_checks_size_hash_and_magic_before_indexing(store):
    conn, _ = store
    artifacts.write_artifact_bytes(conn, "uploads/form.pdf", PDF)
    values = dict(sha256=hashlib.sha256(PDF).hexdigest(), rel_path="uploads/form.pdf",
                  name="form.pdf", size_bytes=len(PDF), magic="application/pdf")
    for change in ({"size_bytes": len(PDF) + 1}, {"sha256": "0" * 64}, {"magic": "text/html"}):
        with pytest.raises(ValueError, match="integrity"):
            artifacts.register_artifact(conn, **(values | change))
    assert conn.execute("SELECT count(*) FROM agent_artifacts").fetchone()[0] == 0


def test_missing_bytes_and_unknown_sha_rejected(store):
    conn, root = store
    with pytest.raises(ValueError, match="not found"):
        artifacts.resolve_artifact(conn, "0" * 64)
    record = register_pdf(conn)
    (root / record["rel_path"]).unlink()
    with pytest.raises(ValueError, match="unavailable"):
        artifacts.resolve_artifact(conn, record["sha256"])





def test_migration_registered_replicated_and_repaired(store):
    conn, _ = store
    assert "agent_artifacts" in REPLICATED_TABLES
    assert "agent_artifacts" in db._SYNC_CHANGELOG_TRACKED_TABLES
    assert 110 in db._SPECIAL_MIGRATION_INVARIANTS
    assert conn.execute("SELECT 1 FROM schema_version WHERE version=110").fetchone()
    triggers = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'")}
    assert {f"_sync_log_agent_artifacts_{op}" for op in ("insert", "update", "delete")} <= triggers
    assert "agent_artifacts_restrict_referenced_delete" in triggers
    register_pdf(conn)
    change = conn.execute("SELECT new_json FROM _sync_changelog WHERE table_name='agent_artifacts' AND op='INSERT'").fetchone()
    assert json.loads(change[0])["magic"] == "application/pdf"
    conn.execute("DROP TABLE agent_artifacts")
    db._repair_special_migration_invariants(conn)
    assert conn.execute("SELECT count(*) FROM agent_artifacts").fetchone()[0] == 0
    assert conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='trigger' "
        "AND name='agent_artifacts_restrict_referenced_delete'"
    ).fetchone()


def test_healthy_artifact_schema_ensure_only_reads_schema(store):
    conn, _ = store
    assert not conn.in_transaction
    statements = []
    conn.set_trace_callback(statements.append)
    try:
        db._ensure_agent_artifacts_schema(conn)
        db._ensure_agent_artifacts_schema(conn)
    finally:
        conn.set_trace_callback(None)
    assert statements
    assert all(statement.lstrip().upper().startswith("SELECT ") for statement in statements)
    assert not conn.in_transaction


def test_registration_helper_uses_existing_agent_group():
    parser = argparse.ArgumentParser()
    parent = argparse.ArgumentParser(add_help=False)
    sub = parser.add_subparsers(dest="group", required=True)
    artifacts.register(sub, parent)
    args = parser.parse_args(["artifact", "put", "--file", "one.pdf", "two.pdf"])
    assert args.func is artifacts.handle_put and args.commit is False
    assert args.file == ["one.pdf", "two.pdf"]
    assert parser.parse_args(["artifact", "delete", "--sha256", "0" * 64]).commit is False


def test_register_preserves_explicit_producer(store):
    conn, _ = store
    artifacts.write_artifact_bytes(conn, "uploads/form.pdf", PDF)
    record = artifacts.register_artifact(
        conn, sha256=hashlib.sha256(PDF).hexdigest(), rel_path="uploads/form.pdf",
        name="form.pdf", size_bytes=len(PDF), magic="application/pdf", producer="desktop-import",
    )
    assert record["producer"] == "desktop-import"
    assert artifacts.resolve_artifact(conn, record["sha256"])["producer"] == "desktop-import"


def test_batch_put_reports_bad_named_pdfs_and_only_indexes_valid_files(store, tmp_path, monkeypatch):
    conn, root = store
    monkeypatch.setattr(artifacts, "resolve_backup", lambda conn: "artifact-backup.db")
    good = tmp_path / "good.pdf"
    bad = tmp_path / "bad.pdf"
    good.write_bytes(PDF)
    bad.write_bytes(b"<html>please authenticate</html>")
    before = snapshot(conn, root)
    args = SimpleNamespace(file=[str(good), str(bad)], commit=False, reason="archive downloads")
    preview = artifacts.handle_put(args, conn)["data"]
    assert preview["would_change"] == 1 and len(preview["rejected"]) == 1
    assert snapshot(conn, root) == before
    args.commit = True
    committed = artifacts.handle_put(args, conn)["data"]
    assert committed["would_change"] == 1 and len(committed["rejected"]) == 1
    assert conn.execute("SELECT count(*) FROM agent_artifacts").fetchone()[0] == 1


@pytest.mark.parametrize("reference", ["tax_documents", "tax_source_evidence"])
@pytest.mark.parametrize("with_alias", [False, True])
@pytest.mark.parametrize("repair", [False, True])
def test_referenced_artifact_deletion_is_guarded_in_database(
    store, monkeypatch, reference, with_alias, repair,
):
    conn, root = store
    monkeypatch.setattr(ledger_guard, "resolve_backup", lambda conn, *args: "artifact-backup.db")
    record = register_pdf(conn)
    if with_alias:
        artifacts.register_artifact(
            conn, sha256=record["sha256"], rel_path=record["rel_path"],
            name="alias.pdf", size_bytes=len(PDF), magic="application/pdf",
        )
    if reference == "tax_documents":
        conn.execute(
            "INSERT INTO tax_documents (id,tax_year,doc_type,issuer_key,status,file_sha256) "
            "VALUES ('doc1',2025,'1099-INT','issuer','draft',?)",
            (record["sha256"],),
        )
    else:
        conn.execute(
            "INSERT INTO tax_sources (id,tax_year,kind,institution_name) "
            "VALUES ('source1',2025,'bank','Issuer')"
        )
        conn.execute(
            "INSERT INTO tax_source_evidence "
            "(id,source_id,evidence_kind,period,state,artifact_sha256) "
            "VALUES ('evidence1','source1','tax_form','2025','acquired',?)",
            (record["sha256"],),
        )
    conn.commit()
    if repair:
        conn.execute("DROP TRIGGER agent_artifacts_restrict_referenced_delete")
        conn.commit()
        # Migration 110 is already recorded and the table is intact: repair must
        # still install the guard, and repeated repairs must be safe.
        db._repair_special_migration_invariants(conn)
        db._repair_special_migration_invariants(conn)
        conn.commit()
    before = snapshot(conn, root)
    with pytest.raises(sqlite3.IntegrityError, match="^artifact_referenced$"):
        conn.execute("DELETE FROM agent_artifacts WHERE id=?", (record["id"],))
    conn.rollback()
    assert snapshot(conn, root) == before
    args = SimpleNamespace(id=record["id"], commit=True, reason="remove index")
    with pytest.raises(ValidationError) as excinfo:
        artifacts.handle_delete(args, conn)
    assert excinfo.value.error_code == "artifact_referenced"
    assert excinfo.value.context == {"artifact_id": record["id"], "sha256": record["sha256"]}
    assert isinstance(excinfo.value.__cause__, sqlite3.IntegrityError)
    assert snapshot(conn, root) == before
    assert artifacts.resolve_artifact(conn, record["sha256"])["verified"] is True


@pytest.mark.parametrize("message", ["artifact_referenced", "unrelated constraint"])
def test_delete_maps_only_reference_trigger_errors(store, monkeypatch, message):
    conn, _ = store
    record = register_pdf(conn)
    error = sqlite3.IntegrityError(message)

    def fail_commit(*args, **kwargs):
        raise error

    monkeypatch.setattr(ledger_guard, "commit_plan", fail_commit)
    expected = ValidationError if message == "artifact_referenced" else sqlite3.IntegrityError
    with pytest.raises(expected) as excinfo:
        artifacts.handle_delete(
            SimpleNamespace(id=record["id"], commit=True, reason="remove index"), conn,
        )
    if message == "artifact_referenced":
        assert excinfo.value.error_code == "artifact_referenced"
        assert excinfo.value.__cause__ is error
    else:
        assert excinfo.value is error


def test_undo_artifact_put_cannot_remove_index_used_by_imported_tax_document(
    store, tmp_path, monkeypatch,
):
    conn, _ = store
    monkeypatch.setattr(artifacts, "resolve_backup", lambda conn: "artifact-backup.db")
    monkeypatch.setattr(taxdocs, "resolve_backup", lambda conn: "artifact-backup.db")
    monkeypatch.setattr(ledger_guard, "resolve_backup", lambda conn, *args: "artifact-backup.db")
    source = tmp_path / "form.pdf"
    with PdfWriter() as writer:
        writer.add_blank_page(width=612, height=792)
        writer.add_metadata({"/Subject": "Synthetic tax document " + "x" * 6000})
        writer.write(source)
    put = artifacts.handle_put(
        SimpleNamespace(file=str(source), commit=True, reason="archive source"), conn,
    )["data"]
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    record = artifacts.resolve_artifact(conn, digest)
    imported = taxdocs.import_document(
        conn, file=source, year=2025, issuer_key="issuer", doc_type="1099-INT",
        commit=True, reason="import archived source",
    )
    assert conn.execute(
        "SELECT count(*) FROM agent_artifacts WHERE sha256=?", (digest,),
    ).fetchone()[0] == 1
    assert not conn.execute(
        "SELECT 1 FROM ledger_batch_rows WHERE batch_id=? AND table_name='agent_artifacts'",
        (imported["batch_id"],),
    ).fetchone()
    before = [tuple(row) for row in conn.execute("SELECT * FROM ledger_batches ORDER BY id")]
    with pytest.raises(sqlite3.IntegrityError, match="^artifact_referenced$"):
        ledger_guard.undo_batch(conn, put["batch_id"], commit=True, reason="undo archive")
    assert [tuple(row) for row in conn.execute("SELECT * FROM ledger_batches ORDER BY id")] == before
    assert artifacts.resolve_artifact(conn, digest)["id"] == record["id"]
    assert conn.execute(
        "SELECT file_sha256 FROM tax_documents WHERE id=?", (imported["document"]["id"],),
    ).fetchone()[0] == digest
    with pytest.raises(ValidationError) as excinfo:
        artifacts.handle_delete(
            SimpleNamespace(id=record["id"], commit=True, reason="remove archive"), conn,
        )
    assert excinfo.value.error_code == "artifact_referenced"
    # Once the referencing import is undone, ordinary artifact undo still works.
    ledger_guard.undo_batch(conn, imported["batch_id"], commit=True, reason="undo import")
    ledger_guard.undo_batch(conn, put["batch_id"], commit=True, reason="undo archive")
    assert conn.execute("SELECT 1 FROM agent_artifacts WHERE id=?", (record["id"],)).fetchone() is None


@pytest.fixture
def artifact_mcp(store, monkeypatch):
    from finance_cli import mcp_server
    from finance_cli.user_context import UserContext, reset_user_context, set_user_context

    conn, root = store
    uploads = root / "incoming"
    uploads.mkdir()
    monkeypatch.setattr(mcp_server, "_get_conn", lambda: conn)
    monkeypatch.setattr(mcp_server, "_record_perf_sample", lambda *args, **kwargs: None)
    token = set_user_context(UserContext.from_paths(
        db_path=root / "finance.db", uploads_dir=uploads, local_mode=False,
    ))
    try:
        yield mcp_server, conn, root, uploads
    finally:
        reset_user_context(token)


@pytest.mark.parametrize(
    "tool_name,handler_name,params,expected_params",
    [
        ("agent_artifact_list", "handle_list", {}, {}),
        ("agent_artifact_show", "handle_show", {}, {"id": None, "sha256": None}),
        ("agent_artifact_show", "handle_show", {"id": "artifact-1"},
         {"id": "artifact-1", "sha256": None}),
        ("agent_artifact_verify", "handle_verify", {"sha256": "a" * 64},
         {"id": None, "sha256": "a" * 64}),
        ("agent_artifact_delete", "handle_delete", {"id": "artifact-1"},
         {"id": "artifact-1", "sha256": None, "commit": False, "reason": None}),
        ("agent_artifact_delete", "handle_delete",
         {"sha256": "a" * 64, "commit": True, "reason": "remove index"},
         {"id": None, "sha256": "a" * 64, "commit": True, "reason": "remove index"}),
    ],
)
def test_mcp_artifact_wrappers_forward_to_existing_handlers(
    monkeypatch, tool_name, handler_name, params, expected_params,
):
    from finance_cli import mcp_server

    calls = []
    expected = {"data": {"artifact": {}}, "summary": {}}

    def fake_call(handler, ns_kwargs, **kwargs):
        calls.append((handler, dict(ns_kwargs), kwargs))
        return expected

    monkeypatch.setattr(mcp_server, "_call", fake_call)
    assert getattr(mcp_server, tool_name)(**params) is expected
    assert calls == [(getattr(artifacts, handler_name), expected_params, {})]


@pytest.mark.parametrize("custom_options", [False, True])
def test_mcp_artifact_put_forwards_validated_path_and_options(
    artifact_mcp, monkeypatch, custom_options,
):
    mcp_server, _, _, uploads = artifact_mcp
    source = uploads / "form.pdf"
    source.write_bytes(PDF)
    calls = []
    expected = {"data": {"artifacts": []}, "summary": {}}
    options = (
        {"name": "renamed.pdf", "metadata": {"kind": "source"}, "producer": "desktop-import",
         "commit": True, "reason": "archive source"}
        if custom_options else {}
    )

    def fake_call(handler, ns_kwargs, **kwargs):
        calls.append((handler, dict(ns_kwargs), kwargs))
        return expected

    monkeypatch.setattr(mcp_server, "_call", fake_call)
    # Normalization is observable: the handler receives the resolved path.
    assert mcp_server.agent_artifact_put(
        file=str(uploads / "nested" / ".." / source.name), **options,
    ) is expected
    expected_options = {
        "file": str(source.resolve()), "name": None, "metadata": None,
        "producer": "agent", "commit": False, "reason": None,
    }
    expected_options.update(options)
    assert calls == [(artifacts.handle_put, expected_options, {})]


@pytest.mark.parametrize("escape_kind", ["absolute", "traversal", "symlink"])
@pytest.mark.parametrize("commit", [False, True])
def test_mcp_artifact_put_rejects_upload_escape_before_dispatch(
    artifact_mcp, tmp_path, monkeypatch, escape_kind, commit,
):
    mcp_server, conn, root, uploads = artifact_mcp
    outside = tmp_path / "outside.pdf"
    outside.write_bytes(PDF)
    if escape_kind == "absolute":
        source = outside
    elif escape_kind == "traversal":
        source = uploads / ".." / ".." / outside.name
    else:
        source = uploads / "linked.pdf"
        source.symlink_to(outside)
    before = snapshot(conn, root)

    def unexpected_call(*args, **kwargs):
        pytest.fail("an out-of-scope upload must not reach its artifact handler")

    monkeypatch.setattr(mcp_server, "_call", unexpected_call)
    result = mcp_server.agent_artifact_put(
        file=str(source), commit=commit, reason="archive source",
    )
    assert result["status"] == "error"
    assert result["error_class"] == "ValueError"
    assert "within the user uploads directory" in result["message"]
    assert snapshot(conn, root) == before


@pytest.mark.parametrize("tool_suffix", ["list", "show", "verify"])
@pytest.mark.parametrize("selector", ["id", "sha256"])
def test_mcp_artifact_read_handlers_have_parity_without_writes(
    artifact_mcp, tool_suffix, selector,
):
    mcp_server, conn, root, _ = artifact_mcp
    record = register_pdf(conn)
    conn.commit()
    params = {} if tool_suffix == "list" else {selector: record[selector]}
    before = snapshot(conn, root)
    expected = getattr(artifacts, f"handle_{tool_suffix}")(SimpleNamespace(**params), conn)
    assert getattr(mcp_server, f"agent_artifact_{tool_suffix}")(**params) == {
        "data": expected["data"], "summary": expected.get("summary", {}),
    }
    assert snapshot(conn, root) == before


def test_mcp_artifact_mutations_preview_first_then_commit(artifact_mcp, monkeypatch):
    mcp_server, conn, root, uploads = artifact_mcp
    monkeypatch.setattr(artifacts, "resolve_backup", lambda conn: "artifact-backup.db")
    monkeypatch.setattr(ledger_guard, "resolve_backup", lambda conn, *args: "artifact-backup.db")
    source = uploads / "form.pdf"
    source.write_bytes(PDF)
    options = {
        "file": str(source), "name": "archived.pdf", "metadata": {"kind": "source"},
        "producer": "desktop-import", "reason": "archive source",
    }
    before = snapshot(conn, root)
    preview = mcp_server.agent_artifact_put(**options)
    direct = artifacts.handle_put(SimpleNamespace(**options), conn)
    assert preview == {key: value for key, value in direct.items() if key != "cli_report"}
    assert preview["data"]["dry_run"] is True
    assert preview["data"]["would_change"] == 1
    assert preview["data"]["batch_id"] is None and preview["data"]["backup_path"] is None
    assert preview["data"]["plan_hash"] and preview["data"]["next"]
    assert snapshot(conn, root) == before

    committed = mcp_server.agent_artifact_put(**options, commit=True)["data"]
    assert committed["dry_run"] is False and committed["would_change"] == 1
    assert committed["batch_id"] and committed["backup_path"] == "artifact-backup.db"
    record = artifacts.resolve_artifact(conn, hashlib.sha256(PDF).hexdigest())
    assert record["name"] == "archived.pdf"
    assert record["metadata"] == {"kind": "source"}
    assert record["producer"] == "desktop-import"
    assert (root / record["rel_path"]).read_bytes() == PDF
    assert mcp_server.agent_artifact_list()["summary"]["count"] == 1

    before = snapshot(conn, root)
    deletion = {"sha256": record["sha256"], "reason": "remove index"}
    preview = mcp_server.agent_artifact_delete(**deletion)
    direct = artifacts.handle_delete(SimpleNamespace(**deletion), conn)
    assert preview == {key: value for key, value in direct.items() if key != "cli_report"}
    assert preview["data"]["dry_run"] is True and preview["data"]["would_change"] == 1
    assert preview["data"]["batch_id"] is None and preview["data"]["bytes_retained"] is True
    assert snapshot(conn, root) == before
    deleted = mcp_server.agent_artifact_delete(**deletion, commit=True)["data"]
    assert deleted["dry_run"] is False and deleted["would_change"] == 1
    assert deleted["batch_id"] and deleted["bytes_retained"] is True
    assert conn.execute("SELECT count(*) FROM agent_artifacts").fetchone()[0] == 0
    assert (root / record["rel_path"]).read_bytes() == PDF


@pytest.mark.parametrize(
    "tool_suffix,mutating,excluded,approval_required",
    [("put", True, True, False), ("list", False, False, False),
     ("show", False, False, False), ("verify", False, False, False),
     ("delete", True, False, True)],
)
def test_mcp_artifact_tool_classification_and_approval(
    tool_suffix, mutating, excluded, approval_required,
):
    from finance_cli import mcp_server
    from finance_cli.gateway import tools

    tool_name = f"agent_artifact_{tool_suffix}"
    metadata = dict(mcp_server.tool_registry.iter_registry())[tool_name]
    assert metadata.sync_behavior == ("db_write" if mutating else "no_sync")
    assert metadata.read_only is (not mutating)
    assert metadata.approval_required is approval_required
    assert metadata.excluded_from_agent is excluded
    assert metadata.preview_arg == (("commit", False) if mutating else None)
    assert mcp_server._tool_is_mutating(tool_name) is mutating
    assert (tool_name in tools.READ_ONLY_TOOLS) is (not mutating)
    assert (tool_name in tools.APPROVAL_REQUIRED_TOOLS) is approval_required
    assert (tool_name in tools.EXCLUDED_TOOLS) is excluded
    assert tools.needs_approval(tool_name) is mutating
    assert tools.needs_approval(tool_name, {}) is False
    assert tools.needs_approval(tool_name, {"commit": False}) is False
    assert tools.needs_approval(tool_name, {"commit": True}) is mutating


@pytest.mark.parametrize(
    "tool_suffix,params,summary",
    [
        ("delete", {"id": "artifact-123"}, "Delete agent artifact: artifact-123 (preview)"),
        ("delete", {"sha256": "a" * 64, "commit": True},
         "Delete agent artifact: aaaaaaaaaaaa (apply)"),
    ],
)
def test_mcp_artifact_approval_messages_identify_target_and_mode(tool_suffix, params, summary):
    from finance_cli.telegram_bot.approval import format_approval_message

    message = format_approval_message({
        "tool_name": f"agent_artifact_{tool_suffix}", "tool_input": params,
    })
    assert summary in message.splitlines()[0]
    assert f"Tool: agent_artifact_{tool_suffix}" in message
