"""Commit barrier + writer-lease gate: runtime and local placements, default install untouched."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli import durability
from finance_cli.__main__ import main
from finance_cli.config import PROJECT_ROOT
from finance_cli.db import connect, initialize_database
from finance_cli.user_provisioning import stamp_tenant_marker

STORAGE_ID = "1"
COMMIT_ARGV = ["cat", "normalize", "--commit", "--reason", "durability barrier test"]


def _ds():
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    from infra.user_runtime import cashnerd_desk_sync

    return cashnerd_desk_sync


def _replication():
    from finance_cli.local_runtime import replication

    return replication


def _seed_ledger(db_path: Path) -> None:
    initialize_database(db_path)
    with connect(db_path) as conn:
        stamp_tenant_marker(conn, STORAGE_ID, db_path=db_path)
        conn.execute(
            "INSERT INTO categories (id, name, is_system) VALUES ('legacy_restaurant', 'Restaurant-Restaurant', 0)"
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, source, is_active)
            VALUES ('txn_csv', '2026-01-01', 'CSV Legacy Restaurant', -1500, 'legacy_restaurant', 'csv_import', 1)
            """
        )
        conn.commit()
    (db_path.parent / "rules.yaml").write_text(
        'category_aliases:\n  "Restaurant-Restaurant": "Dining"\n',
        encoding="utf-8",
    )


def _fingerprint(db_path: Path) -> tuple:
    conn = sqlite3.connect(db_path)
    try:
        return (
            conn.execute("SELECT id, category_id, source_category FROM transactions ORDER BY id").fetchall(),
            conn.execute("SELECT id, name FROM categories ORDER BY id").fetchall(),
        )
    finally:
        conn.close()


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, supervisor_lock) -> SimpleNamespace:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv(durability.RUNTIME_FLUSH_URL_ENV, raising=False)
    monkeypatch.delenv("CASHNERD_LOCAL_READONLY", raising=False)
    state = tmp_path / "state"
    data_dir = tmp_path / "ledger"
    data_dir.mkdir()
    db_path = data_dir / "finance.db"
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(state))
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    _seed_ledger(db_path)
    return SimpleNamespace(
        tmp=tmp_path,
        state=state,
        data_dir=data_dir,
        db_path=db_path,
        replica=tmp_path / "replica",
        hold_supervisor_lock=supervisor_lock,
    )


def _run(capsys, argv: list[str] | None = None) -> tuple[int, dict]:
    code = main(argv or COMMIT_ARGV)
    return code, json.loads(capsys.readouterr().out)


# --- stub for the hosted container's loopback POST /internal/flush -----------------


class _FlushStub:
    def __init__(self, status: int, body: dict) -> None:
        self.requests: list[dict] = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 - http.server API
                length = int(self.headers.get("Content-Length") or 0)
                stub.requests.append(
                    {
                        "path": self.path,
                        "content_type": self.headers.get("Content-Type"),
                        "body": self.rfile.read(length),
                    }
                )
                payload = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *_args) -> None:
                return None

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/internal/flush"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> "_FlushStub":
        self.thread.start()
        return self

    def __exit__(self, *_exc) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


# --- local-placement helpers --------------------------------------------------------


def _enable_local_replication(env: SimpleNamespace, *, hold_lease: bool, generation: int = 1) -> None:
    """Replication on in the state dir; ``enable`` seeds ``replication.json`` recording ``env.data_dir``.

    Without the lease that seeded state is kept (what a stopped supervisor leaves: no holder);
    with it, a state held by this process is written over it.
    """

    replication = _replication()
    replication.enable(
        env.state, data_dir=env.data_dir, storage_id=STORAGE_ID, local_replica_dir=str(env.replica)
    )
    if not hold_lease:
        return
    env.hold_supervisor_lock(env.state)  # the lease names this process as the running supervisor
    now = datetime.now(timezone.utc)
    replication.save_state(
        replication.ReplicationState(
            storage_id=STORAGE_ID,
            store_id=f"local:{env.replica}",
            holder_id=replication.make_holder_id(os.getpid()),
            supervisor_pid=os.getpid(),
            generation=generation,
            heartbeat_at=now.isoformat(),
            lease_expires_at=(now + timedelta(seconds=90)).isoformat(),
            last_synced_revision=1,
            last_synced_at=now.isoformat(),
            credentials=None,
            last_refusal=None,
            data_dir=str(env.data_dir.resolve()),
        ),
        env.state,
    )


def _seed_replica(env: SimpleNamespace):
    ds = _ds()
    store = ds.LocalReplicaStore(env.replica)
    seeded = ds.flush_verify_restore(
        user_dir=env.data_dir,
        storage_id=STORAGE_ID,
        generation=1,
        replica_store=store,
        snapshot=True,
    )
    assert seeded["durable"] is True and seeded["revision"] == 1
    return store


def _manifest_revision(store) -> int:
    manifest, _etag = _ds().read_replica_manifest(store, STORAGE_ID)
    return int(manifest["revision"])


# --- mode None: byte-identical to today ---------------------------------------------


def test_mode_none_barrier_is_a_noop_and_touches_nothing(env: SimpleNamespace) -> None:
    assert durability.barrier_mode() is None
    assert durability.commit_barrier(data_dir=env.data_dir) is None
    assert durability.local_writes_locked(env.db_path) is False
    assert not env.state.exists()


def test_mode_none_config_without_replication_section_is_none(env: SimpleNamespace) -> None:
    env.state.mkdir()
    (env.state / "config.json").write_text(json.dumps({"web_port": 18001}), encoding="utf-8")

    assert durability.barrier_mode() is None
    assert durability.commit_barrier(data_dir=env.data_dir) is None


def test_mode_none_cli_commit_envelope_has_no_durable_key(env: SimpleNamespace, capsys) -> None:
    code, payload = _run(capsys)

    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is False
    assert "durable" not in payload["data"]
    assert "durability" not in payload["data"]
    assert "durable" not in payload["summary"]
    assert "durability" not in payload["summary"]
    assert not env.state.exists()


# --- runtime mode ---------------------------------------------------------------------


def test_runtime_mode_posts_to_flush_url_and_returns_its_json(env: SimpleNamespace, monkeypatch) -> None:
    body = {"status": "success", "durable": True, "revision": 7, "generation": 2}
    with _FlushStub(200, body) as stub:
        monkeypatch.setenv(durability.RUNTIME_FLUSH_URL_ENV, stub.url)

        assert durability.barrier_mode() == "runtime"
        assert durability.local_writes_locked(env.db_path) is False
        outcome = durability.commit_barrier(data_dir=env.data_dir)

    assert outcome == body
    assert len(stub.requests) == 1
    assert stub.requests[0]["path"] == "/internal/flush"
    assert stub.requests[0]["content_type"] == "application/json"
    assert json.loads(stub.requests[0]["body"]) == {}


def test_runtime_mode_unreachable_is_computed_but_not_durable(env: SimpleNamespace, monkeypatch) -> None:
    with _FlushStub(200, {}) as stub:
        dead_url = stub.url
    monkeypatch.setenv(durability.RUNTIME_FLUSH_URL_ENV, dead_url)

    outcome = durability.commit_barrier(data_dir=env.data_dir)

    assert outcome["durable"] is False
    assert outcome["status"] == "computed_but_not_durable"
    assert outcome["reason"] == "flush_unreachable"


def test_runtime_mode_flush_refusal_is_never_reported_durable(env: SimpleNamespace, monkeypatch) -> None:
    body = {"status": "computed_but_not_durable", "durable": False, "reason": "s3_denied"}
    with _FlushStub(503, body) as stub:
        monkeypatch.setenv(durability.RUNTIME_FLUSH_URL_ENV, stub.url)
        outcome = durability.commit_barrier(data_dir=env.data_dir)

    assert outcome["durable"] is False
    assert outcome["reason"] == "s3_denied"


def test_runtime_mode_cli_commit_carries_durable_true(env: SimpleNamespace, monkeypatch, capsys) -> None:
    body = {"status": "success", "durable": True, "revision": 3, "generation": 1}
    with _FlushStub(200, body) as stub:
        monkeypatch.setenv(durability.RUNTIME_FLUSH_URL_ENV, stub.url)
        code, payload = _run(capsys)

    assert code == 0
    assert payload["data"]["durable"] is True
    assert payload["summary"]["durable"] is True
    assert len(stub.requests) == 1


def test_runtime_mode_cli_preview_does_not_flush(env: SimpleNamespace, monkeypatch, capsys) -> None:
    with _FlushStub(200, {"durable": True}) as stub:
        monkeypatch.setenv(durability.RUNTIME_FLUSH_URL_ENV, stub.url)
        code, payload = _run(capsys, ["cat", "normalize"])

    assert code == 0
    assert "durable" not in payload["data"]
    assert stub.requests == []


def test_runtime_mode_cli_unreachable_reports_not_durable(env: SimpleNamespace, monkeypatch, capsys) -> None:
    with _FlushStub(200, {}) as stub:
        dead_url = stub.url
    monkeypatch.setenv(durability.RUNTIME_FLUSH_URL_ENV, dead_url)

    code, payload = _run(capsys)

    assert code == 0
    assert payload["data"]["durable"] is False
    assert payload["data"]["durability"]["reason"] == "flush_unreachable"
    assert payload["summary"]["durability"] == "computed_but_not_durable"
    assert "durable" not in payload["summary"]
    assert payload["data"]["durability"]["note"].startswith("Saved. The backup copy had not confirmed it")


def test_a_write_that_is_not_durable_ends_its_cli_report_with_a_plain_note() -> None:
    """`--format cli` prints only the report: it must say the write is saved here and the backup will catch up."""
    result = durability.annotate_result(
        {"data": {}, "cli_report": "Imported 3 transactions."},
        {"durable": False, "status": "computed_but_not_durable", "reason": "replica unreachable: timed out"},
    )
    assert result["cli_report"] == (
        "Imported 3 transactions.\nSaved. The backup copy had not confirmed it when this finished "
        "(replica unreachable: timed out); it is sent with the next sync, nothing needs to be redone."
    )
    assert result["data"]["durable"] is False and result["data"]["durability"]["note"] in result["cli_report"]


# --- local mode (replication enabled; LocalReplicaStore only) -------------------------


def test_local_mode_cli_commit_is_durable_and_advances_the_replica(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)
    assert durability.barrier_mode() == "local"
    assert _manifest_revision(store) == 1

    code, payload = _run(capsys)

    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["durable"] is True
    assert payload["summary"]["durable"] is True
    assert _manifest_revision(store) == 2
    assert _replication().load_state(env.state).last_synced_revision == 2


def test_local_mode_barrier_returns_revision_and_generation(env: SimpleNamespace) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    outcome = durability.commit_barrier(data_dir=env.data_dir)

    assert outcome == {"durable": True, "revision": 2, "generation": 1}
    assert _manifest_revision(store) == 2


def test_local_mode_without_lease_refuses_a_write_with_no_commit_flag(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    store = _seed_replica(env)
    before = _fingerprint(env.db_path)

    code, payload = _run(capsys, ["cat", "add", "X"])

    assert code == 1
    assert payload["status"] == "error"
    assert payload["error_code"] == "lease_not_held"
    assert "cashnerd start" in payload["error"]
    assert _fingerprint(env.db_path) == before
    assert _manifest_revision(store) == 1


def test_local_mode_without_lease_refuses_a_commit_command(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    store = _seed_replica(env)
    before = _fingerprint(env.db_path)

    code, payload = _run(capsys)

    assert code == 1
    assert payload["error_code"] == "lease_not_held"
    assert _fingerprint(env.db_path) == before
    assert _manifest_revision(store) == 1


def test_local_mode_with_lease_a_write_without_commit_flag_is_durable(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    code, payload = _run(capsys, ["cat", "add", "X"])

    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["durable"] is True
    assert payload["summary"]["durable"] is True
    assert _manifest_revision(store) == 2
    assert any(row[1] == "X" for row in _fingerprint(env.db_path)[1])


def test_local_mode_with_lease_a_read_does_not_flush(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    code, payload = _run(capsys, ["cat", "list"])

    assert code == 0
    assert "durable" not in payload["data"]
    assert _manifest_revision(store) == 1


def test_local_mode_without_lease_a_read_still_works(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    code, payload = _run(capsys, ["cat", "list"])

    assert code == 0
    assert payload["status"] == "success"
    assert "durable" not in payload["data"]


def test_local_mode_without_lease_still_serves_reads(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    code, payload = _run(capsys, ["cat", "normalize"])

    assert code == 0
    assert payload["status"] == "success"
    assert "durable" not in payload["data"]


def test_local_mode_other_live_writer_is_live_elsewhere(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    store = _seed_replica(env)
    _ds().claim_writer(replica_store=store, storage_id=STORAGE_ID, kind="hosted", holder_id="hosted:container-1")
    before = _fingerprint(env.db_path)

    code, payload = _run(capsys)

    assert code == 1
    assert payload["error_code"] == "live_elsewhere"
    assert "hosted" in payload["error"]
    assert "cashnerd start" in payload["error"]
    assert _fingerprint(env.db_path) == before


def test_local_mode_fenced_generation_is_computed_but_not_durable(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=True, generation=0)
    store = _seed_replica(env)

    code, payload = _run(capsys)

    assert code == 0
    assert payload["data"]["durable"] is False
    assert payload["data"]["durability"]["reason"] == "generation_fenced"
    assert payload["summary"]["durability"] == "computed_but_not_durable"
    assert _manifest_revision(store) == 1


def test_local_mode_ledger_outside_replicated_workspace_is_untouched(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    _enable_local_replication(env, hold_lease=False)
    store = _seed_replica(env)
    other_dir = env.tmp / "other_ledger"
    other_dir.mkdir()
    other_db = other_dir / "finance.db"
    _seed_ledger(other_db)
    monkeypatch.setenv("FINANCE_CLI_DB", str(other_db))
    before = _fingerprint(env.db_path)

    assert durability.barrier_mode(db_path=other_db) is None
    assert durability.barrier_mode(db_path=env.db_path) == "local"
    assert durability.local_writes_locked(other_db) is False
    assert durability.local_writes_locked(env.db_path) is True
    assert durability.commit_barrier(data_dir=other_dir) is None
    code, payload = _run(capsys)

    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is False
    assert "durable" not in payload["data"]
    assert "durability" not in payload["data"]
    assert "durable" not in payload["summary"]
    assert _fingerprint(env.db_path) == before
    assert _manifest_revision(store) == 1


def test_local_mode_without_replication_state_file_is_mode_none(env: SimpleNamespace, capsys) -> None:
    _replication().enable(
        env.state, data_dir=env.data_dir, storage_id=STORAGE_ID, local_replica_dir=str(env.replica)
    )
    (env.state / "replication.json").unlink()

    assert durability.barrier_mode(db_path=env.db_path) is None
    code, payload = _run(capsys)

    assert code == 0
    assert "durable" not in payload["data"]


def test_writer_lease_error_names_code_and_start_hint() -> None:
    err = durability.WriterLeaseError("lease_not_held", "no lease; run `cashnerd start`")

    assert err.code == "lease_not_held"
    assert str(err) == "[lease_not_held] no lease; run `cashnerd start`"
    assert isinstance(err, RuntimeError)


# --- CASHNERD_LOCAL_READONLY ----------------------------------------------------------


def test_local_readonly_env_blocks_writes_but_not_reads(env: SimpleNamespace, monkeypatch) -> None:
    monkeypatch.setenv("CASHNERD_LOCAL_READONLY", "1")

    with connect(env.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 1
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute("DELETE FROM transactions")


def test_local_readonly_unset_allows_writes(env: SimpleNamespace) -> None:
    with connect(env.db_path) as conn:
        conn.execute("UPDATE transactions SET description = 'edited'")
        conn.commit()
        assert conn.execute("SELECT description FROM transactions").fetchone()[0] == "edited"


# --- MCP server: DurabilityMiddleware (single owner of lease gate + barrier) ------------


def _tool_context(name: str, arguments: dict):
    import mcp.types as mt
    from fastmcp.server.middleware import MiddlewareContext

    return MiddlewareContext(message=mt.CallToolRequestParams(name=name, arguments=arguments))


def _tool_result(payload: dict):
    import mcp.types as mt
    from fastmcp.tools import ToolResult

    return ToolResult(
        content=[mt.TextContent(type="text", text=json.dumps(payload))],
        structured_content=payload,
    )


def _through_middleware(name: str, arguments: dict, call):
    """Run ``call`` (the tool body) behind ``DurabilityMiddleware`` the way the MCP server does."""

    import asyncio

    from finance_cli import mcp_server

    seen = {"called": False}

    async def call_next(_context):
        seen["called"] = True
        return _tool_result(call())

    middleware = mcp_server.DurabilityMiddleware()
    result = asyncio.run(middleware.on_call_tool(_tool_context(name, arguments), call_next))
    return result.structured_content, seen["called"]


def _mcp_normalize(commit: bool):
    from finance_cli import mcp_server

    args = {"dry_run": not commit}
    return _through_middleware("cat_normalize", args, lambda: mcp_server.cat_normalize(**args))


def test_mcp_mode_none_result_has_no_durable_key(env: SimpleNamespace) -> None:
    result, _called = _mcp_normalize(True)

    assert result["data"]["dry_run"] is False
    assert "durable" not in result["data"]
    assert "durable" not in (result.get("summary") or {})


def test_mcp_local_commit_is_durable(env: SimpleNamespace) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    result, _called = _mcp_normalize(True)

    assert result["data"]["durable"] is True
    assert result["summary"]["durable"] is True
    assert _manifest_revision(store) == 2


def _assert_lease_refusal_envelope(result: dict, env: SimpleNamespace, code: str) -> None:
    """The refusal every caller gets: an error envelope with the writer-lease code, its sentence and next steps."""
    assert result["status"] == "error" and result["error_class"] == "WriterLeaseError"
    assert result["error_code"] == code
    assert result["message"] == durability.writer_refusal(env.db_path).message
    assert result["next_steps"] == ["cashnerd start", "cashnerd status"]


def test_mcp_local_commit_without_lease_is_refused_before_the_tool_runs(env: SimpleNamespace) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    before = _fingerprint(env.db_path)

    result, called = _mcp_normalize(True)

    assert called is False
    _assert_lease_refusal_envelope(result, env, "lease_not_held")
    assert _fingerprint(env.db_path) == before


def test_mcp_local_preview_needs_no_lease(env: SimpleNamespace) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    result, called = _mcp_normalize(False)

    assert called is True
    assert result["data"]["dry_run"] is True
    assert "durable" not in result["data"]


def test_mcp_tool_with_its_own_connection_gets_the_barrier(env: SimpleNamespace) -> None:
    """D2c: a tool that opens ``_get_conn()`` itself (never ``_call_full``) is still made durable."""

    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    def own_connection_write() -> dict:
        with connect(env.db_path) as conn:
            conn.execute("INSERT INTO categories (id, name, is_system) VALUES ('own_conn', 'Own Conn', 0)")
        return {"data": {"added": True}, "summary": {}}

    result, called = _through_middleware("cat_add", {"name": "Own Conn"}, own_connection_write)

    assert called is True
    assert result["data"]["durable"] is True
    assert _manifest_revision(store) == 2


def test_mcp_tool_with_its_own_connection_is_refused_without_the_lease(env: SimpleNamespace, monkeypatch) -> None:
    """Audit test DEFECT: with the registry pre-check disabled, only the ``query_only`` lock can refuse."""

    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    before = _fingerprint(env.db_path)
    with connect(env.db_path) as probe:
        assert probe.execute("PRAGMA query_only").fetchone()[0] == 1

    result, called = _own_connection_write_through_middleware(env, monkeypatch)

    assert called is True
    _assert_lease_refusal_envelope(result, env, "lease_not_held")
    assert _fingerprint(env.db_path) == before


def test_mcp_readonly_error_envelope_on_a_locked_ledger_is_a_writer_lease_refusal(env: SimpleNamespace) -> None:
    from finance_cli import mcp_server

    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    envelope = {
        "status": "error",
        "error_class": "OperationalError",
        "message": "attempt to write a readonly database",
    }

    tool = mcp_server._with_structured_error_envelope(lambda: envelope, tool_name="cat_list")
    result, _called = _through_middleware("cat_list", {}, tool)

    _assert_lease_refusal_envelope(result, env, "lease_not_held")


def test_mcp_barrier_runs_only_for_mutating_registry_tools(env: SimpleNamespace) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    result, _called = _through_middleware("cat_list", {}, lambda: {"data": {"categories": []}, "summary": {}})

    assert "durable" not in result["data"]
    assert _manifest_revision(store) == 1
    assert durability.is_mutating_tool("cat_add") is True
    assert durability.is_mutating_tool("cat_list") is False
    assert durability.is_mutating_tool("no_such_tool") is False


# --- regression: pre-landing review defects --------------------------------------------


def test_d1_closed_connection_counts_as_wrote_and_never_raises() -> None:
    """D1: ``db restore`` closes the connection before replacing the file."""

    from finance_cli.__main__ import _total_changes, _wrote_since

    conn = sqlite3.connect(":memory:")
    before = _total_changes(conn)
    conn.close()

    assert _total_changes(conn) is None
    assert _wrote_since(conn, before) is True


def test_d1_cli_command_that_closes_its_connection_still_gets_the_barrier(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    _enable_local_replication(env, hold_lease=False)  # stopped: the restore claims the lease itself
    store = _seed_replica(env)

    def closing_restore(_args, conn):
        conn.close()
        return {"data": {"restored": True}, "summary": {}}

    monkeypatch.setattr("finance_cli.commands.db_cmd.handle_restore", closing_restore)

    code, payload = _run(capsys, ["db", "restore", "--file", str(env.tmp / "bundle.tar.gz"), "--yes"])

    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["durable"] is True
    assert _manifest_revision(store) >= 2


def test_d2a_sidecar_only_write_triggers_the_barrier(env: SimpleNamespace, monkeypatch, capsys) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)

    def sidecar_only(_args, _conn):
        (env.data_dir / "rules.yaml").write_text('category_aliases:\n  "Edited": "Dining"\n', encoding="utf-8")
        return {"data": {"dry_run": False}, "summary": {}}

    monkeypatch.setattr("finance_cli.commands.cat.handle_normalize", sidecar_only)

    code, payload = _run(capsys)

    assert code == 0
    assert payload["data"]["durable"] is True
    assert _manifest_revision(store) == 2


def test_d2a_handler_that_changes_nothing_does_not_flush(env: SimpleNamespace, monkeypatch, capsys) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)
    monkeypatch.setattr(
        "finance_cli.commands.cat.handle_normalize",
        lambda _args, _conn: {"data": {"dry_run": False}, "summary": {}},
    )

    code, payload = _run(capsys)

    assert code == 0
    assert "durable" not in payload["data"]
    assert _manifest_revision(store) == 1


def test_d2b_cli_precheck_refuses_a_mutating_command_before_the_handler_runs(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    ran = []
    monkeypatch.setattr(
        "finance_cli.commands.cat.handle_normalize",
        lambda _args, _conn: ran.append(True) or {"data": {}, "summary": {}},
    )

    code, payload = _run(capsys)

    assert code == 1
    assert payload["error_code"] == "lease_not_held"
    assert ran == []


def test_d2b_cli_precheck_lets_previews_and_reads_through(env: SimpleNamespace, monkeypatch, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    assert durability.command_is_mutating("cat.normalize") is True
    assert durability.command_is_mutating("cat.list") is False
    assert durability.command_is_mutating("txn.transfers.review") is False
    assert durability.command_is_mutating("not.a.command") is True
    assert durability.command_is_mutating("rules.edit") is True
    for argv in (["cat", "normalize"], ["cat", "list"]):
        code, payload = _run(capsys, argv)
        assert code == 0 and payload["status"] == "success"


def test_d3_lease_lost_while_waiting_for_the_lock_is_not_durable(env: SimpleNamespace, monkeypatch) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)
    replication = _replication()
    answers = iter([True, False])  # held at the pre-lock check, gone once the lock is taken
    monkeypatch.setattr(replication, "lease_held_locally", lambda _state, _state_dir, **_kw: next(answers))

    outcome = durability.commit_barrier(data_dir=env.data_dir)

    assert outcome["durable"] is False
    assert outcome["reason"] == "lease_not_held"
    assert _manifest_revision(store) == 1


def _record_lease(env: SimpleNamespace, **fields) -> None:
    replication = _replication()
    state = replication.load_state(env.state)
    for key, value in fields.items():
        setattr(state, key, value)
    replication.save_state(state, env.state)


def test_lease_lapsed_in_a_replica_outage_refuses_as_read_only_without_touching_the_replica(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    _enable_local_replication(env, hold_lease=True)
    store = _seed_replica(env)
    lapsed = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    _record_lease(
        env,
        lease_expires_at=lapsed,
        last_refusal={"code": "replica_unreachable", "message": "heartbeat failed: endpoint down", "at": lapsed},
    )

    def no_network(*_a, **_k):
        raise AssertionError("writer_refusal probed the replica during an outage")

    monkeypatch.setattr(durability, "_foreign_writer", no_network)
    before = _fingerprint(env.db_path)

    assert durability.local_writes_locked(env.db_path) is True
    err = durability.writer_refusal(env.db_path)
    assert err.code == "replica_unreachable"
    assert err.message.startswith("Read-only while the backup connection is down")
    assert "resume by themselves" in err.message and "heartbeat failed" not in err.message  # detail is for status
    assert "cashnerd start" not in err.message and err.next_steps == ["cashnerd status"]

    code, payload = _run(capsys, ["cat", "add", "X"])
    assert code == 1
    assert payload["error_code"] == "replica_unreachable"
    assert _fingerprint(env.db_path) == before
    assert _manifest_revision(store) == 1


def test_lease_lost_to_another_writer_is_named_once_that_writer_is_gone(env: SimpleNamespace, monkeypatch) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    message = "writer lease lost to another writer: writer lease held by 'hosted:c2', not 'local:h:m:1'"
    _record_lease(env, last_refusal={"code": "lease_lost", "message": message, "at": "2026-01-01T00:00:00+00:00"})
    monkeypatch.setattr(durability, "_foreign_writer", lambda *_a, **_k: None)

    err = durability.writer_refusal(env.db_path)

    assert err.code == "lease_lost"
    assert err.message == f"{message}; nothing was changed."


def test_a_bot_store_write_refused_behind_a_held_write_lock_is_recorded_within_one_busy_timeout(
    env: SimpleNamespace, monkeypatch
) -> None:
    import time

    from finance_cli.telegram_bot import store as store_module

    _enable_local_replication(env, hold_lease=True)
    _seed_replica(env)
    bot = store_module.BotStore(env.db_path)
    bot.startup()  # a chat turn's store, opened under the live lease
    lapsed = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    _record_lease(
        env,
        lease_expires_at=lapsed,
        last_refusal={"code": "replica_unreachable", "message": "heartbeat failed: endpoint down", "at": lapsed},
    )
    fence = sqlite3.connect(env.db_path, isolation_level=None)
    fence.execute("BEGIN IMMEDIATE")  # another connection holds the ledger's write lock
    monkeypatch.setattr(
        store_module, "capture_error", lambda *a, **k: (_ for _ in ()).throw(AssertionError("captured a refusal"))
    )
    try:
        began = time.monotonic()
        bot.save_user_message("during the outage", "r1")
        elapsed = time.monotonic() - began
    finally:
        fence.execute("ROLLBACK")
        fence.close()
        bot.shutdown()

    assert elapsed < 6.5  # the connection's one busy timeout, no second wait to capture an error row
    assert bot.write_refusal is not None and bot.write_refusal.code == "replica_unreachable"
    assert bot.write_refusal.message.startswith("Read-only while the backup connection is down")


def test_d6_offline_readonly_refusal_is_read_only_and_makes_no_network_call(
    env: SimpleNamespace, monkeypatch
) -> None:
    monkeypatch.setenv("CASHNERD_LOCAL_READONLY", "1")

    def no_network(*_a, **_k):
        raise AssertionError("writer_refusal touched the replica")

    monkeypatch.setattr(durability, "_foreign_writer", no_network)
    monkeypatch.setattr(durability, "_desk_sync", no_network)

    assert durability.local_writes_locked(env.db_path) is True
    err = durability.writer_refusal(env.db_path)

    assert err.code == "read_only"
    assert isinstance(durability.refusal_for_error(sqlite3.OperationalError("attempt to write a readonly database"), env.db_path), durability.WriterLeaseError)


def test_d6_offline_readonly_cli_write_is_read_only_and_read_works_without_migrations(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    monkeypatch.setenv("CASHNERD_LOCAL_READONLY", "1")
    monkeypatch.setattr(
        "finance_cli.__main__.initialize_database",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("migrations ran on a locked ledger")),
    )
    before = _fingerprint(env.db_path)

    code, payload = _run(capsys, ["cat", "list"])
    assert code == 0 and payload["status"] == "success"

    code, payload = _run(capsys)
    assert code == 1
    assert payload["error_code"] == "read_only"
    assert _fingerprint(env.db_path) == before


def test_d10_locked_replicated_ledger_reads_without_running_migrations(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    monkeypatch.setattr(
        "finance_cli.__main__.initialize_database",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("migrations ran on a locked ledger")),
    )

    code, payload = _run(capsys, ["cat", "list"])

    assert code == 0
    assert payload["status"] == "success"


def test_comment1_local_writes_locked_parses_config_json_once(env: SimpleNamespace, monkeypatch) -> None:
    _enable_local_replication(env, hold_lease=False)
    real_loads = json.loads
    parses: list[int] = []

    def counting_loads(text, *args, **kwargs):
        if isinstance(text, str) and "local_replica_dir" in text:
            parses.append(1)
        return real_loads(text, *args, **kwargs)

    monkeypatch.setattr(json, "loads", counting_loads)

    assert durability.local_writes_locked(env.db_path) is True
    assert len(parses) == 1


# --- regression: audit repairs (a46b741b) --------------------------------------------------


def test_r1_registry_classifiers_cover_server_proxied_and_unmapped_commands() -> None:
    assert durability.is_mutating_tool("db_restore") is True
    assert durability.is_mutating_tool("cat_add") is True
    assert durability.is_mutating_tool("cat_list") is False
    assert durability.command_is_mutating("db.restore") is True
    assert durability.command_is_mutating("rules.edit") is True  # no registry tool => conservative
    for read_command in ("summary", "daily", "txn.list", "cat.list", "budget.status"):
        tool = durability.tool_for_command(read_command)
        assert tool is not None, read_command
        assert durability.is_mutating_tool(tool) is False, read_command
        assert durability.command_is_mutating(read_command) is False, read_command
    assert durability.tool_for_command("summary") == "financial_summary"
    assert durability.tool_for_command("daily") == "daily_summary"


def test_tool_for_command_resolves_registry_declared_cli_command(monkeypatch) -> None:
    from finance_cli import tool_registry

    monkeypatch.setitem(
        tool_registry._TOOL_REGISTRY,
        "zz_reader_tool",
        tool_registry.ToolMetadata(sync_behavior="no_sync", read_only=True, cli_command="zz.read"),
    )

    assert durability.tool_for_command("zz.read") == "zz_reader_tool"
    assert durability.command_is_mutating("zz.read") is False


def test_r1_locked_ledger_refuses_an_unmapped_sidecar_writing_command_up_front(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    rules_path = env.data_dir / "rules.yaml"
    rules_before = rules_path.read_bytes()
    ran: list[bool] = []

    def edit_rules(_args, _conn):
        ran.append(True)
        rules_path.write_text("# edited-without-lease\n", encoding="utf-8")
        return {"data": {}, "summary": {}}

    monkeypatch.setattr("finance_cli.commands.rules.handle_edit", edit_rules)

    code, payload = _run(capsys, ["rules", "edit"])

    assert code == 1
    assert payload["error_code"] == "lease_not_held"
    assert ran == []
    assert rules_path.read_bytes() == rules_before


def test_db_restore_refuses_while_the_program_runs_on_the_ledger(env: SimpleNamespace, capsys) -> None:
    """A restore swaps the ledger file under the running program's open connections: refused, nothing touched."""
    _enable_local_replication(env, hold_lease=True)
    _seed_replica(env)
    bundle = env.tmp / "bundle.tar.gz"
    bundle.write_bytes(b"not a real bundle")
    db_before = env.db_path.read_bytes()

    code, payload = _run(capsys, ["db", "restore", "--file", str(bundle), "--yes"])

    assert code == 1
    assert payload["error_code"] == "supervisor_running"
    assert "cashnerd stop" in payload["next_steps"]
    assert env.db_path.read_bytes() == db_before


def _stopped_program_with_a_bundle(
    env: SimpleNamespace, monkeypatch, *, replicating: bool = True, lease: tuple[int, int] | None = None
):
    """A stopped program (replicated unless ``replicating`` is False) whose bundle lacks ``txn_after`` (written after
    the backup and, replicated, published as `cashnerd stop` leaves it); ``lease`` = (ttl, heartbeat) seconds.
    Returns (bundle, replica store or None)."""
    from finance_cli.backup import create_backup
    from finance_cli.local_runtime.env import load_or_init_config

    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(env.data_dir))
    load_or_init_config(env.state, data_dir=env.data_dir)  # a start records the ledger it serves: keys stay local
    with connect(env.db_path) as conn:
        bundle = create_backup(conn, data_dir=env.data_dir).bundle_path
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source, is_active) "
            "VALUES ('txn_after', '2026-02-01', 'Written after the backup', -700, 'manual', 1)"
        )
        conn.commit()
    if not replicating:
        return bundle, None
    _enable_local_replication(env, hold_lease=False)
    if lease is not None:
        config = json.loads((env.state / "config.json").read_text(encoding="utf-8"))
        config["replication"].update(lease_ttl_seconds=lease[0], heartbeat_seconds=lease[1])
        (env.state / "config.json").write_text(json.dumps(config), encoding="utf-8")
    return bundle, _seed_replica(env)


def _txn_ids(db_path: Path) -> list[str]:
    with sqlite3.connect(db_path) as conn:
        return [row[0] for row in conn.execute("SELECT id FROM transactions ORDER BY id")]


def test_db_restore_of_a_stopped_program_publishes_the_restored_ledger_and_frees_the_lease(
    env: SimpleNamespace, monkeypatch, capsys
) -> None:
    """Program stopped (no supervisor, no lease): the preview runs, ``--yes`` restores under a lease of its own, the
    replica carries the restored ledger (what ``adopt-replica`` on another state dir serves) and the lease is freed."""
    replication = _replication()
    bundle, store = _stopped_program_with_a_bundle(env, monkeypatch)

    code, preview = _run(capsys, ["db", "restore", "--file", str(bundle)])
    assert code == 0 and preview["data"]["dry_run"] is True, preview

    code, payload = _run(capsys, ["db", "restore", "--file", str(bundle), "--yes"])

    assert code == 0, payload
    assert payload["data"]["restored"] is True and payload["data"]["durable"] is True
    assert _txn_ids(env.db_path) == ["txn_csv"]
    writer, _etag = _ds().read_writer(store, STORAGE_ID)
    assert writer.get("released_at")
    assert replication.load_state(env.state).holder_id is None

    other_state, other_data = env.tmp / "other-state", env.tmp / "other-ledger"
    other_data.mkdir()
    adopted = replication.adopt_replica(
        cfg=replication.load_config(env.state), state_dir=other_state, data_dir=other_data, storage_id=STORAGE_ID
    )
    assert adopted["status"] == "adopted"
    assert _txn_ids(other_data / "finance.db") == ["txn_csv"]


@pytest.mark.parametrize("replicating", [False, True], ids=["replication-off", "replication-on"])
def test_mcp_db_restore_runs_only_in_the_stopped_programs_place(
    env: SimpleNamespace, monkeypatch, replicating: bool
) -> None:
    """The stdio tool behind ``DurabilityMiddleware``: a commit while the program runs is refused and touches nothing,
    a preview replaces nothing, and once the program is stopped the commit restores (replicated: and publishes
    durably, then frees the lease)."""
    from finance_cli import mcp_server
    from finance_cli.local_runtime import instance_lock

    bundle, store = _stopped_program_with_a_bundle(env, monkeypatch, replicating=replicating)

    def restore(dry_run: bool):
        args = {"bundle_path": str(bundle), "dry_run": dry_run}
        return _through_middleware("db_restore", args, lambda: mcp_server.db_restore(**args))

    fd = instance_lock.acquire(env.state, os.getpid())  # the program is running (its lock; no lease needed to refuse)
    try:
        before = (_fingerprint(env.db_path), _txn_ids(env.db_path))
        refused, called = restore(dry_run=False)
        assert (_fingerprint(env.db_path), _txn_ids(env.db_path)) == before
        if not replicating:  # a preview beside the running program (replicated, it would run under its lease)
            running_preview, _called = restore(dry_run=True)
            assert running_preview["data"]["restored"] is False, running_preview
    finally:
        instance_lock.release(fd)
    assert refused["error_code"] == "supervisor_running" and called is False

    preview, _called = restore(dry_run=True)  # stopped
    assert (preview.get("data") or {}).get("dry_run") is True and preview["data"]["restored"] is False, preview
    assert _txn_ids(env.db_path) == ["txn_after", "txn_csv"]

    restored, _called = restore(dry_run=False)

    assert restored["data"]["restored"] is True, restored
    assert _txn_ids(env.db_path) == ["txn_csv"]
    if replicating:
        assert restored["data"]["durable"] is True
        assert _ds().read_writer(store, STORAGE_ID)[0].get("released_at")
    else:
        assert "durable" not in restored["data"]


def _slow_decrypt(monkeypatch, seconds: float) -> None:
    """The restore's own work between its pre-restore bundle and the swap takes ``seconds`` (a large ledger): every
    decrypt after the verification's first one sleeps."""
    import time

    from finance_cli import backup_crypto

    decrypt = backup_crypto.decrypt_bundle_any_version
    calls = {"n": 0}

    def slow(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] > 1:
            time.sleep(seconds)
        return decrypt(*args, **kwargs)

    monkeypatch.setattr(backup_crypto, "decrypt_bundle_any_version", slow)


def test_a_restore_that_outlives_the_lease_keeps_it_by_renewing(env: SimpleNamespace, monkeypatch, capsys) -> None:
    """Lease of 3 s (local write deadline 2 s after each renewal), restore working 4 s: the stand-in renews it the way
    the supervisor does, so the restore replaces the ledger and publishes it durably."""
    bundle, store = _stopped_program_with_a_bundle(env, monkeypatch, lease=(3, 1))
    _slow_decrypt(monkeypatch, 4)

    code, payload = _run(capsys, ["db", "restore", "--file", str(bundle), "--yes"])

    assert code == 0, payload
    assert payload["data"]["restored"] is True and payload["data"]["durable"] is True
    assert _txn_ids(env.db_path) == ["txn_csv"]


def test_a_restore_whose_lease_lapses_replaces_nothing_and_says_so(env: SimpleNamespace, monkeypatch, capsys) -> None:
    """The replica stops answering renewals while the restore works: past the lease's local deadline the ledger is not
    replaced, and the operator reads that it was not and what to do."""
    replication = _replication()
    bundle, _store = _stopped_program_with_a_bundle(env, monkeypatch, lease=(3, 1))
    monkeypatch.setattr(replication.ReplicationSession, "heartbeat", lambda self, **_kw: "heartbeat failed: unreachable")
    _slow_decrypt(monkeypatch, 4)

    code, payload = _run(capsys, ["db", "restore", "--file", str(bundle), "--yes"])

    assert code == 1
    assert payload["error_code"] == "replica_unreachable", payload
    assert payload["error"].startswith("the ledger was not replaced: this machine lost the writer lease"), payload
    assert payload["next_steps"] == ["cashnerd status"]
    assert _txn_ids(env.db_path) == ["txn_after", "txn_csv"]


def test_r1_locked_ledger_still_serves_mapped_read_commands(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    for argv in (["cat", "list"], ["txn", "list"], ["budget", "status"], ["summary"]):
        code, payload = _run(capsys, argv)
        assert code == 0 and payload["status"] == "success", argv


_LOCKED_LEDGER_READ_ARGVS = (
    ["debt", "portion", "list"],
    ["agent", "role", "show"],
    ["reminders", "list"],
    ["weekly"],
    ["projection"],
    ["dedup", "review"],
    ["tax", "sources", "list"],
    ["tax", "adjustments", "list"],
    ["tax", "readiness"],
    ["tax", "payments", "list"],
)


def test_r4_locked_ledger_serves_unmapped_read_only_commands(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    for argv in _LOCKED_LEDGER_READ_ARGVS:
        code, payload = _run(capsys, argv)
        assert code == 0, (argv, payload)
        assert payload.get("error_code") != "lease_not_held", argv


def test_r4_locked_ledger_read_set_is_not_mutating_and_unlisted_commands_still_are() -> None:
    for argv in _LOCKED_LEDGER_READ_ARGVS:
        assert durability.command_is_mutating(".".join(argv)) is False, argv
    for command in ("rules.edit", "interventions.list", "db.verify-backup", "ingest.manifest.scan", "debt.portion.add"):
        assert durability.command_is_mutating(command) is True, command


def test_r4_locked_ledger_still_refuses_an_unmapped_mutating_command(env: SimpleNamespace, capsys) -> None:
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)

    code, payload = _run(capsys, ["rules", "edit"])

    assert code == 1
    assert payload["error_code"] == "lease_not_held"


def test_r2_locked_ledger_with_a_pending_migration_serves_mcp_reads_without_a_backup(
    env: SimpleNamespace,
) -> None:
    from finance_cli import db, mcp_server

    raw = sqlite3.connect(env.db_path)
    try:
        raw.execute("DELETE FROM schema_version WHERE version = ?", (db.SCHEMA_VERSION,))
        raw.commit()
    finally:
        raw.close()
    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    backups = env.data_dir / "backups"
    backups_before = sorted(p.name for p in backups.iterdir()) if backups.exists() else []

    result, called = _through_middleware("cat_list", {}, mcp_server.cat_list)

    assert called is True
    assert "categories" in result["data"]
    backups_after = sorted(p.name for p in backups.iterdir()) if backups.exists() else []
    assert backups_after == backups_before


def test_r3_total_changes_treats_any_read_exception_as_wrote() -> None:
    from finance_cli.__main__ import _total_changes, _wrote_since

    class SqlcipherProgrammingError(Exception):
        """Stands in for ``sqlcipher3.dbapi2.ProgrammingError`` (not a ``sqlite3.Error``)."""

    class ClosedEncryptedConn:
        @property
        def total_changes(self) -> int:
            raise SqlcipherProgrammingError("Cannot operate on a closed database.")

    conn = ClosedEncryptedConn()

    assert _total_changes(conn) is None
    assert _wrote_since(conn, 0) is True


def _own_connection_write_through_middleware(env: SimpleNamespace, monkeypatch):
    """A tool body (wrapped as every registered tool is) that writes through its own ``db.connect()``, with the
    registry pre-check out of the way."""

    from finance_cli import mcp_server

    monkeypatch.setattr(durability, "is_mutating_tool", lambda _name: False)

    def own_connection_write() -> dict:
        with connect(env.db_path) as conn:
            conn.execute("INSERT INTO categories (id, name, is_system) VALUES ('own_conn', 'Own Conn', 0)")
        return {"data": {"added": True}, "summary": {}}

    tool = mcp_server._with_structured_error_envelope(own_connection_write, tool_name="cat_add")
    return _through_middleware("cat_add", {"name": "Own Conn"}, tool)


def test_mcp_own_connection_refusal_depends_on_the_writer_lock(env: SimpleNamespace, monkeypatch) -> None:
    """Without the ledger connection's lease checks (``query_only`` at open, the commit check) the same write succeeds:
    the refusal test above really exercises them."""

    from finance_cli import db

    _enable_local_replication(env, hold_lease=False)
    _seed_replica(env)
    before = _fingerprint(env.db_path)
    monkeypatch.setattr(db, "_apply_writer_lock", lambda _conn, _path: None)
    monkeypatch.setattr(db, "_lease_checked_connection_class", lambda base: base)

    result, called = _own_connection_write_through_middleware(env, monkeypatch)

    assert called is True and result["data"]["added"] is True
    assert _fingerprint(env.db_path) != before


def _driver_connection_classes() -> list:
    from finance_cli.perf import TimedConnection

    classes = [pytest.param(sqlite3, sqlite3.Connection, id="sqlite3"), pytest.param(sqlite3, TimedConnection, id="timed")]
    try:
        from sqlcipher3 import dbapi2 as sqlcipher
    except ImportError:  # pragma: no cover - the driver ships with the app
        return classes
    return [*classes, pytest.param(sqlcipher, sqlcipher.Connection, id="sqlcipher")]


@pytest.mark.parametrize(
    "ending",
    [
        "commit()", "with-block", "COMMIT", "END TRANSACTION", "/* note */ commit", "RELEASE outermost",
        "RELEASE SAVEPOINT via executemany cursor", "isolation_level=None", "executescript",
    ],
)
@pytest.mark.parametrize(("driver", "base"), _driver_connection_classes())
def test_the_lease_gate_refuses_every_way_a_transaction_can_end_and_leaves_the_connection_readable(
    tmp_path: Path, monkeypatch, driver, base, ending: str
) -> None:
    """Unit check of ``db._lease_checked_connection_class`` on each driver class ``db.connect`` can open."""
    from finance_cli import db, durability

    locked = {"now": False}
    monkeypatch.setattr(durability, "workspace_writes_locked", lambda _workspace, _state_dir=None: locked["now"])
    conn = driver.connect(str(tmp_path / "ledger.db"), factory=db._lease_checked_connection_class(base))
    conn.execute("CREATE TABLE t (x TEXT)")
    conn.commit()
    conn._lease_arm()

    if ending == "RELEASE outermost":
        conn.execute("SAVEPOINT a")
        conn.execute("INSERT INTO t VALUES ('late')")
    elif ending == "RELEASE SAVEPOINT via executemany cursor":
        cur = conn.cursor()
        cur.execute("SAVEPOINT a")
        cur.executemany("INSERT INTO t VALUES (?)", [("late",), ("late-2",)])
    elif ending != "with-block":
        conn.execute("INSERT INTO t VALUES ('late')")  # implicit BEGIN
    locked["now"] = True

    with pytest.raises(driver.OperationalError, match="readonly database"):
        if ending == "commit()":
            conn.commit()
        elif ending == "with-block":
            with conn:
                conn.execute("INSERT INTO t VALUES ('late')")
        elif ending == "RELEASE outermost":
            conn.execute("RELEASE a")
        elif ending == "RELEASE SAVEPOINT via executemany cursor":
            cur.execute("RELEASE SAVEPOINT a")
        elif ending == "isolation_level=None":
            conn.isolation_level = None
        elif ending == "executescript":
            conn.executescript("INSERT INTO t VALUES ('script');")
        else:
            conn.cursor().execute(ending)

    assert not conn.in_transaction
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 0  # rolled back, readable
    with pytest.raises(driver.OperationalError, match="readonly database"):  # an autocommit write: query_only
        conn.execute("CREATE TABLE late_tbl (x)")
    locked["now"] = False
    conn.execute("INSERT INTO t VALUES ('after')")
    conn.commit()
    assert conn.execute("SELECT x FROM t").fetchall() == [("after",)]
    conn.close()


@pytest.mark.parametrize(("driver", "base"), _driver_connection_classes())
def test_a_script_running_when_the_lease_lapses_cannot_commit(tmp_path: Path, monkeypatch, driver, base) -> None:
    """``executescript`` runs its statements in the driver; the authorizer refuses its COMMIT once the lease lapses."""
    from finance_cli import db, durability

    checks = {"n": 0}

    def lapses_after_the_first_check(_workspace, _state_dir=None) -> bool:
        checks["n"] += 1
        return checks["n"] > 1

    conn = driver.connect(str(tmp_path / "ledger.db"), factory=db._lease_checked_connection_class(base))
    conn.execute("CREATE TABLE t (x TEXT)")
    conn.commit()
    conn._lease_armed = True
    monkeypatch.setattr(durability, "workspace_writes_locked", lapses_after_the_first_check)
    with pytest.raises(driver.OperationalError, match="readonly database"):
        conn.executescript("BEGIN; INSERT INTO t VALUES ('script'); COMMIT;")
    assert not conn.in_transaction
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 0
    conn.close()


_MID_STATEMENT_WRITES = (
    "executemany over a stalling generator (autocommit)",
    "INSERT ... SELECT through a slow function (autocommit)",
    "executemany over a stalling generator (savepoint, RELEASE)",
    "INSERT ... SELECT through a slow function (savepoint, RELEASE)",
)


@pytest.mark.parametrize("case", _MID_STATEMENT_WRITES)
@pytest.mark.parametrize(("driver", "base"), _driver_connection_classes())
def test_a_write_still_running_when_the_lease_lapses_does_not_commit(
    tmp_path: Path, monkeypatch, driver, base, case: str
) -> None:
    """The lease lapses while the statement runs (inside the generator, inside the SQL function): it was admitted with
    the lease, so only a check at its commit can stop it."""
    from finance_cli import db, durability

    locked = {"now": False}
    monkeypatch.setattr(durability, "workspace_writes_locked", lambda _workspace, _state_dir=None: locked["now"])
    conn = driver.connect(str(tmp_path / "ledger.db"), factory=db._lease_checked_connection_class(base))
    conn.execute("CREATE TABLE t (x TEXT)")
    conn.execute("INSERT INTO t VALUES ('seed')")
    conn.commit()
    conn._lease_arm()
    savepoint = "savepoint" in case
    if not savepoint:
        conn.isolation_level = None  # every statement (every executemany item) is its own commit

    def lapse_now(value: str) -> str:
        locked["now"] = True
        return value

    def stalling_items():
        yield ("late-0",)
        locked["now"] = True  # the replica-side expiry passes while the iterable is slow
        for index in range(1, 100):
            yield (f"late-{index}",)

    conn.create_function("lapse_now", 1, lapse_now)
    with pytest.raises(driver.OperationalError, match="readonly database"):
        if savepoint:
            conn.execute("SAVEPOINT s")
        if "executemany" in case:
            conn.executemany("INSERT INTO t VALUES (?)", stalling_items())
        else:
            conn.execute("INSERT INTO t SELECT lapse_now('late-' || x) FROM t")
        if savepoint:
            conn.execute("RELEASE s")

    assert not conn.in_transaction
    assert [row[0] for row in conn.execute("SELECT x FROM t")] == ["seed"]  # nothing written while lapsing persisted
    conn.close()
