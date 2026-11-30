"""Tests for finance_cli.local_runtime.replication (config/state, seeding, start refusals, compare/adopt, litestream, lease).

Everything runs against ``LocalReplicaStore`` in tmp dirs (no AWS); the only mocked AWS boundary is moto's STS in the
credential-minting test. The final section drives the real writer-lease primitives in ``cashnerd_desk_sync``.
"""

from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import re
import socket
import sqlite3
import stat
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import pytest
import yaml
from moto import mock_aws

from finance_cli import db
from finance_cli.local_runtime import replication as repl
from finance_cli.local_runtime.replication import (
    ReplicationConfig,
    ReplicationRefusal,
    ReplicationSession,
    ReplicationState,
)

ds = repl._ds()

TENANT = "synth-local-1"
ROLE_ARN = "arn:aws:iam::123456789012:role/test-desk-access"  # moto's default account
CODE_SCHEMA = db.SCHEMA_VERSION


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _writer_free(writer):
    """True when writer.json is absent or a released/expired tombstone (never a live lease)."""
    if writer is None:
        return True
    expires = writer.get("lease_expires_at") or ""
    return bool(writer.get("released_at")) or expires <= datetime.now(timezone.utc).isoformat()


def make_ledger(
    db_path: Path,
    *,
    tenant: str = TENANT,
    txns: list[dict] | None = None,
    batches: list[dict] | None = None,
    accounts: tuple[str, ...] = ("acct1",),
    categories: tuple[str, ...] = ("Food",),
    vendors: tuple[str, ...] | None = ("ACME",),
    op_log: int = 1,
    extra_table: str | None = None,
    user_version: int = 0,
    schema_version: int | None = CODE_SCHEMA,
) -> Path:
    """Synthetic ledger shaped like ``make_minimal_ledger`` plus the tables ``compare`` inspects."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at TEXT, description TEXT);
        CREATE TABLE tenant_marker (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            user_id TEXT NOT NULL,
            stamped_at TEXT
        );
        CREATE TABLE transactions (
            id TEXT PRIMARY KEY,
            account_id TEXT,
            plaid_txn_id TEXT,
            dedupe_key TEXT,
            date TEXT,
            description TEXT,
            amount_cents INTEGER,
            category_id TEXT,
            use_type TEXT,
            category_source TEXT,
            is_active INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE import_batches (
            id TEXT PRIMARY KEY,
            source_type TEXT NOT NULL,
            file_path TEXT,
            file_hash_sha256 TEXT,
            bank_parser TEXT,
            section_key TEXT,
            imported_count INTEGER,
            created_at TEXT
        );
        CREATE TABLE accounts (id TEXT PRIMARY KEY);
        CREATE TABLE categories (id TEXT PRIMARY KEY, name TEXT UNIQUE);
        CREATE TABLE _operation_log (id INTEGER PRIMARY KEY AUTOINCREMENT, op_type TEXT NOT NULL);
        """
    )
    if vendors is not None:
        conn.execute("CREATE TABLE vendor_memory (id TEXT PRIMARY KEY, description_pattern TEXT)")
        for pattern in vendors:
            conn.execute("INSERT INTO vendor_memory (id, description_pattern) VALUES (?, ?)", (f"v-{pattern}", pattern))
    if extra_table:
        conn.execute(f"CREATE TABLE {extra_table} (id INTEGER PRIMARY KEY)")
    if schema_version is not None:
        conn.execute("INSERT INTO schema_version (version) VALUES (?)", (schema_version,))
    conn.execute("INSERT INTO tenant_marker (singleton, user_id) VALUES (1, ?)", (tenant,))
    for acct in accounts:
        conn.execute("INSERT INTO accounts (id) VALUES (?)", (acct,))
    for name in categories:
        conn.execute("INSERT INTO categories (id, name) VALUES (?, ?)", (f"cat-{name}", name))
    for _ in range(op_log):
        conn.execute("INSERT INTO _operation_log (op_type) VALUES ('seed')")
    for txn in txns or []:
        row = {
            "account_id": "acct1",
            "plaid_txn_id": None,
            "dedupe_key": None,
            "date": "2026-03-01",
            "description": "SYNTH",
            "amount_cents": -100,
            "category_id": None,
            "use_type": None,
            "category_source": None,
            "is_active": 1,
            **txn,
        }
        conn.execute(
            f"INSERT INTO transactions ({', '.join(row)}) VALUES ({', '.join('?' for _ in row)})", tuple(row.values())
        )
    for batch in batches or []:
        row = {
            "source_type": "pdf",
            "file_path": None,
            "file_hash_sha256": None,
            "bank_parser": None,
            "section_key": None,
            "imported_count": 0,
            "created_at": "2026-03-02 00:00:00",
            **batch,
        }
        conn.execute(
            f"INSERT INTO import_batches ({', '.join(row)}) VALUES ({', '.join('?' for _ in row)})", tuple(row.values())
        )
    conn.execute(f"PRAGMA user_version = {int(user_version)}")
    conn.commit()
    conn.close()
    return db_path


def rows(db_path: Path, sql: str) -> list[tuple]:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def txn(key: str, **kw) -> dict:
    return {"id": f"id-{key}", "dedupe_key": key, **kw}


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_manifest(archive: Path) -> dict[str, str]:
    """Independently verify ``MANIFEST.sha256`` (``<sha256>  <rel>`` lines); returns rel -> sha."""
    entries: dict[str, str] = {}
    for line in (archive / "MANIFEST.sha256").read_text(encoding="utf-8").splitlines():
        digest, rel = line.split("  ", 1)
        assert sha256_file(archive / rel) == digest, rel
        entries[rel] = digest
    on_disk = {p.relative_to(archive).as_posix() for p in archive.rglob("*") if p.is_file()} - {"MANIFEST.sha256"}
    assert on_disk == set(entries)
    return entries


@pytest.fixture
def world(tmp_path: Path, monkeypatch, supervisor_lock) -> dict:
    # ``start`` requires the litestream binary; these tests never spawn it, so pretend it is installed.
    monkeypatch.setattr(repl.shutil, "which", lambda binary: binary)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    replica_dir = tmp_path / "replica"
    cfg = ReplicationConfig(enabled=True, storage_id=TENANT, local_replica_dir=str(replica_dir))
    return {
        "tmp": tmp_path,
        "state": state_dir,
        "data": data_dir,
        "replica_dir": replica_dir,
        "cfg": cfg,
        "store": ds.LocalReplicaStore(replica_dir),
        "hold_supervisor_lock": supervisor_lock,
    }


def seed_replica(world: dict, **ledger_kw) -> dict:
    """Seed the replica with a separate 'remote' ledger as generation 1 (no state file left behind)."""
    remote_data = world["tmp"] / "remote-data"
    make_ledger(remote_data / "finance.db", **ledger_kw)
    remote_state = world["tmp"] / "remote-state"
    remote_state.mkdir(exist_ok=True)
    return repl.init_adopt_local(
        cfg=world["cfg"], state_dir=remote_state, data_dir=remote_data, storage_id=TENANT
    )


def start(world: dict, **kw) -> ReplicationSession:
    params = dict(
        cfg=world["cfg"],
        state_dir=world["state"],
        data_dir=world["data"],
        tenant_id=TENANT,
        supervisor_pid=os.getpid(),
        code_schema_version=CODE_SCHEMA,
    )
    params.update(kw)
    if params["supervisor_pid"] == os.getpid():
        world["hold_supervisor_lock"](params["state_dir"])  # as the supervisor running the session does
    return ReplicationSession.start(**params)


def seeded_local_session(world: dict, **ledger_kw) -> ReplicationSession:
    """Local ledger adopted as generation 1, wrapped in a session that does not need the lease."""
    make_ledger(world["data"] / "finance.db", **ledger_kw)
    repl.init_adopt_local(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    return ReplicationSession(
        cfg=world["cfg"],
        storage_id=TENANT,
        state_dir=world["state"],
        data_dir=world["data"],
        store=world["store"],
        generation=1,
        holder_id="local:test-host:1",
        credentials=None,
        supervisor_pid=None,
    )


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


def test_default_region_matches_desk_sync() -> None:
    assert repl.DEFAULT_REGION == ds.DEFAULT_AWS_REGION


def test_load_config_absent_section_is_disabled_and_never_writes(world) -> None:
    assert repl.load_config(world["state"]) == ReplicationConfig()
    assert not (world["state"] / "config.json").exists()
    (world["state"] / "config.json").write_text(json.dumps({"web_port": 1234}), encoding="utf-8")
    before = (world["state"] / "config.json").read_bytes()
    assert repl.load_config(world["state"]).enabled is False
    assert (world["state"] / "config.json").read_bytes() == before


def test_load_config_modes(world) -> None:
    path = world["state"] / "config.json"
    path.write_text(
        json.dumps({"replication": {"enabled": True, "storage_id": TENANT, "bucket": "my-bucket", "role_arn": ROLE_ARN}}),
        encoding="utf-8",
    )
    s3 = repl.load_config(world["state"])
    assert (s3.enabled, s3.bucket, s3.local_replica_dir) == (True, "my-bucket", None)
    assert (s3.region, s3.role_arn) == (ds.DEFAULT_AWS_REGION, ROLE_ARN)
    assert (s3.lease_ttl_seconds, s3.heartbeat_seconds, s3.tier1_interval_seconds) == (90, 30, 5)

    path.write_text(
        json.dumps({"replication": {"enabled": True, "local_replica_dir": "/tmp/r", "litestream_bin": "/x/ls"}}),
        encoding="utf-8",
    )
    local = repl.load_config(world["state"])
    assert (local.bucket, local.local_replica_dir, local.litestream_bin, local.role_arn) == (None, "/tmp/r", "/x/ls", None)
    assert repl.effective_storage_id(local, "7") == "7"
    assert repl.effective_storage_id(s3, "7") == TENANT


def test_load_config_rejects_invalid_section(world) -> None:
    (world["state"] / "config.json").write_text(
        json.dumps({"replication": {"enabled": True, "bucket": "b", "local_replica_dir": "/d"}}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        repl.load_config(world["state"])


def test_load_config_names_missing_s3_keys_and_never_falls_back(world) -> None:
    path = world["state"] / "config.json"
    path.write_text(json.dumps({"replication": {"enabled": True, "storage_id": TENANT}}), encoding="utf-8")
    with pytest.raises(ValueError) as excinfo:
        repl.load_config(world["state"])
    message = str(excinfo.value)
    assert str(path) in message
    assert "replication.bucket is not set" in message and "replication.role_arn is not set" in message
    path.write_text(json.dumps({"replication": {"enabled": False, "storage_id": TENANT}}), encoding="utf-8")
    disabled = repl.load_config(world["state"])
    assert (disabled.bucket, disabled.role_arn) == (None, None)


def test_validate_replication_section() -> None:
    assert repl.validate_replication_section(None) == []
    assert repl.validate_replication_section({}) == []
    assert repl.validate_replication_section({"enabled": True, "bucket": "b", "role_arn": ROLE_ARN, "storage_id": "ok_id-1"}) == []
    assert any("role_arn is not set" in e for e in repl.validate_replication_section({"enabled": True, "bucket": "b"}))
    assert repl.validate_replication_section({"enabled": True, "local_replica_dir": "/d"}) == []
    assert "must be an object" in repl.validate_replication_section([])[0]
    assert any("mutually exclusive" in e for e in repl.validate_replication_section({"bucket": "b", "local_replica_dir": "/d"}))
    assert any("storage_id" in e for e in repl.validate_replication_section({"storage_id": "bad id/../x"}))
    assert any("storage_id" in e for e in repl.validate_replication_section({"storage_id": ""}))
    assert any("not a known key" in e for e in repl.validate_replication_section({"enable": True}))
    assert any("enabled" in e for e in repl.validate_replication_section({"enabled": "yes"}))
    assert any("positive integer" in e for e in repl.validate_replication_section({"tier1_interval_seconds": 0}))
    assert any("positive integer" in e for e in repl.validate_replication_section({"lease_ttl_seconds": True}))
    assert any("smaller" in e for e in repl.validate_replication_section({"lease_ttl_seconds": 30, "heartbeat_seconds": 30}))


def test_effective_storage_id_rejects_bad_ids() -> None:
    with pytest.raises(ValueError):
        repl.effective_storage_id(ReplicationConfig(storage_id="a/b"), "1")
    with pytest.raises(ValueError):
        repl.effective_storage_id(ReplicationConfig(), "has space")


def test_enable_and_disable_roundtrip(world) -> None:
    state = world["state"]
    (state / "config.json").write_text(json.dumps({"web_port": 18101}), encoding="utf-8")
    data = world["data"]
    assert repl.load_state(state) is None
    cfg = repl.enable(state, data_dir=data, storage_id=TENANT, local_replica_dir=str(world["replica_dir"]))
    initial = repl.load_state(state)
    assert (initial.storage_id, initial.data_dir, initial.generation, initial.last_synced_revision) == (
        TENANT,
        str(data.resolve()),
        0,
        0,
    )
    assert initial.store_id == f"local:{world['replica_dir'].resolve()}"
    assert initial.holder_id is None and initial.credentials is None and initial.supervisor_pid is None
    assert stat.S_IMODE((state / "replication.json").stat().st_mode) == 0o600
    assert cfg.enabled and cfg.local_replica_dir == str(world["replica_dir"]) and cfg.bucket is None
    raw = json.loads((state / "config.json").read_text(encoding="utf-8"))
    assert raw["web_port"] == 18101 and raw["replication"]["enabled"] is True

    initial.last_synced_revision = 9
    repl.save_state(initial, state)
    with pytest.raises(ValueError, match="replication.role_arn is not set"):
        repl.enable(state, data_dir=data, bucket="my-bucket", aws_profile="finance-web-deploy")
    cfg = repl.enable(state, data_dir=data, bucket="my-bucket", aws_profile="finance-web-deploy", role_arn=ROLE_ARN)
    assert repl.load_state(state).last_synced_revision == 9  # an existing state file is never reset
    assert (cfg.bucket, cfg.local_replica_dir, cfg.aws_profile, cfg.storage_id, cfg.role_arn) == (
        "my-bucket",
        None,
        "finance-web-deploy",
        TENANT,
        ROLE_ARN,
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        repl.enable(state, data_dir=data, bucket="b", local_replica_dir="/d")
    with pytest.raises(ValueError, match="storage_id"):
        repl.enable(state, data_dir=data, storage_id="no good")

    cfg = repl.disable(state)
    assert cfg.enabled is False and cfg.bucket == "my-bucket"
    assert json.loads((state / "config.json").read_text(encoding="utf-8"))["web_port"] == 18101


def test_disable_without_section_does_not_add_one(world) -> None:
    cfg = repl.disable(world["state"])
    assert cfg.enabled is False
    assert "replication" not in json.loads((world["state"] / "config.json").read_text(encoding="utf-8"))


def test_enable_derives_storage_id_from_ledger_tenant_or_refuses(world) -> None:
    with pytest.raises(ValueError, match="cannot determine storage_id"):
        repl.enable(world["state"], data_dir=world["data"], local_replica_dir=str(world["replica_dir"]))
    assert repl.load_state(world["state"]) is None
    assert "replication" not in json.loads((world["state"] / "config.json").read_text(encoding="utf-8"))
    make_ledger(world["data"] / "finance.db", tenant="derived-9")
    cfg = repl.enable(world["state"], data_dir=world["data"], local_replica_dir=str(world["replica_dir"]))
    assert cfg.enabled and repl.load_state(world["state"]).storage_id == "derived-9"


# ---------------------------------------------------------------------------
# State, lock, store, credentials
# ---------------------------------------------------------------------------


def test_state_roundtrip_is_0600_and_round_trips_data_dir(world) -> None:
    assert repl.load_state(world["state"]) is None
    state = ReplicationState(
        storage_id=TENANT,
        store_id="s3:b",
        holder_id="local:h:1",
        supervisor_pid=1,
        generation=3,
        last_synced_revision=7,
        credentials={"access_key_id": "AK", "secret_access_key": "SK", "session_token": "T", "expiration": "x"},
        data_dir="/abs/data",
    )
    path = repl.save_state(state, world["state"])
    assert path == world["state"] / "replication.json"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert repl.load_state(world["state"]) == state
    path.write_text(json.dumps({"storage_id": TENANT, "store_id": "s", "future_key": 1}), encoding="utf-8")
    assert repl.load_state(world["state"]).generation == 0


def test_lease_held_locally(world) -> None:
    now = datetime.now(timezone.utc)
    state_dir = world["state"]
    base = dict(storage_id=TENANT, store_id="s", holder_id="local:h:1", supervisor_pid=os.getpid())
    live = ReplicationState(**base, lease_expires_at=(now + timedelta(seconds=60)).isoformat())
    # The recorded pid is alive (this process) but holds no local.lock: a reused pid, not this state dir's supervisor.
    assert repl.lease_held_locally(live, state_dir) is False
    world["hold_supervisor_lock"](state_dir)
    assert repl.lease_held_locally(live, state_dir) is True
    assert repl.lease_held_locally(ReplicationState(**base, lease_expires_at=(now - timedelta(seconds=1)).isoformat()), state_dir) is False
    assert repl.lease_held_locally(ReplicationState(**{**base, "holder_id": None}, lease_expires_at=live.lease_expires_at), state_dir) is False
    assert repl.lease_held_locally(None, state_dir) is False
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    dead = ReplicationState(**{**base, "supervisor_pid": child.pid}, lease_expires_at=live.lease_expires_at)
    assert repl.lease_held_locally(dead, state_dir) is False
    assert repl.lease_held_locally(live, state_dir, now=now + timedelta(seconds=120)) is False


def test_credentials_expiring_and_holder_id(tmp_path: Path) -> None:
    soon = (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat()
    later = (datetime.now(timezone.utc) + timedelta(seconds=3000)).isoformat()
    assert repl.credentials_expiring(None) is False
    assert repl.credentials_expiring({"expiration": soon}) is True
    assert repl.credentials_expiring({"expiration": later}) is False
    assert repl.credentials_expiring({"expiration": later}, within_seconds=7200) is True
    assert repl.credentials_expiring({"expiration": "garbage"}) is True
    state_dir = tmp_path / "holder-state"
    state_dir.mkdir()
    holder = repl.make_holder_id(42, state_dir=state_dir)
    assert holder == f"local:{socket.gethostname()}:{repl.machine_id(state_dir)}:42"
    assert repl.make_holder_id(state_dir=state_dir) == repl.make_holder_id(os.getpid(), state_dir=state_dir)


def test_replication_lock_is_exclusive(world) -> None:
    with repl.replication_lock(world["state"]):
        with open(world["state"] / "replication.lock", "a+") as other:
            with pytest.raises(OSError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
    with open(world["state"] / "replication.lock", "a+") as other:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(other, fcntl.LOCK_UN)


def test_build_replica_store_modes(world) -> None:
    local = repl.build_replica_store(world["cfg"])
    assert isinstance(local, ds.LocalReplicaStore)
    assert local.replica_root == world["replica_dir"].resolve()
    s3_cfg = ReplicationConfig(enabled=True, bucket="my-bucket", region="us-east-2")
    creds = {"access_key_id": "AK", "secret_access_key": "SK", "session_token": "T"}
    s3 = repl.build_replica_store(s3_cfg, credentials=creds)
    assert isinstance(s3, ds.S3ReplicaStore) and s3.bucket == "my-bucket"


def test_mint_credentials_uses_profile_session_sts(monkeypatch) -> None:
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(key, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-2")
    seen: dict = {}
    real_session = boto3.Session

    def spy(*args, **kwargs):
        seen["profile_name"] = kwargs.get("profile_name")
        kwargs.pop("profile_name", None)
        return real_session(*args, **kwargs)

    monkeypatch.setattr(boto3, "Session", spy)
    cfg = ReplicationConfig(enabled=True, bucket="b", role_arn=ROLE_ARN, aws_profile="finance-web-deploy")
    with mock_aws():
        creds = repl.mint_credentials(cfg, TENANT)
    assert seen["profile_name"] == "finance-web-deploy"
    assert set(creds) == {"access_key_id", "secret_access_key", "session_token", "expiration"}
    assert creds["access_key_id"] and creds["session_token"]
    assert repl.credentials_expiring(creds) is False


# ---------------------------------------------------------------------------
# archive_workspace
# ---------------------------------------------------------------------------


def test_archive_workspace_includes_wal_content_and_verifies(world) -> None:
    data = world["data"]
    src = make_ledger(data / "finance.db", txns=[txn("base")])
    live = sqlite3.connect(src)
    assert live.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    live.execute("INSERT INTO transactions (id, dedupe_key) VALUES ('id-wal', 'in-wal-only')")
    live.commit()  # committed only in finance.db-wal; connection stays open so no checkpoint
    assert (data / "finance.db-wal").stat().st_size > 0
    (data / "rules.yaml").write_text("rules: []\n", encoding="utf-8")
    (data / "uploads" / "nested").mkdir(parents=True)
    (data / "uploads" / "nested" / "a.pdf").write_bytes(b"%PDF-synthetic")

    now = datetime(2026, 10, 23, 12, 30, 45, tzinfo=timezone.utc)
    archive = repl.archive_workspace(data, label="pre-test", now=now)
    live.close()

    assert archive == data / "archive" / "pre-test-20261023T123045Z"
    entries = verify_manifest(archive)
    assert set(entries) == {"finance.db", "rules.yaml", "uploads/nested/a.pdf"}
    assert sorted(r[0] for r in rows(archive / "finance.db", "SELECT dedupe_key FROM transactions")) == ["base", "in-wal-only"]
    assert rows(archive / "finance.db", "PRAGMA integrity_check") == [("ok",)]
    assert not (archive / "finance.db-wal").exists()

    again = repl.archive_workspace(data, label="pre-test", now=now)
    assert again != archive and again.is_dir()


def test_archive_workspace_without_ledger_still_writes_manifest(world) -> None:
    archive = repl.archive_workspace(world["data"], label="pre-restore")
    assert (archive / "MANIFEST.sha256").read_text(encoding="utf-8") == ""


# ---------------------------------------------------------------------------
# init_adopt_local
# ---------------------------------------------------------------------------


def test_init_adopt_local_seeds_then_refuses_nonempty_prefix(world) -> None:
    make_ledger(world["data"] / "finance.db", txns=[txn("k1")])
    result = repl.init_adopt_local(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert (result["status"], result["generation"], result["revision"]) == ("seeded", 1, 1)

    manifest, _ = ds.read_replica_manifest(world["store"], TENANT)
    assert (manifest["generation"], manifest["revision"], manifest["storage_id"]) == (1, 1, TENANT)
    state = repl.load_state(world["state"])
    assert (state.generation, state.last_synced_revision, state.storage_id) == (1, 1, TENANT)
    assert state.data_dir == str(world["data"].resolve())
    assert state.holder_id is None and state.credentials is None
    assert stat.S_IMODE((world["state"] / "replication.json").stat().st_mode) == 0o600

    keys_before = world["store"].list_keys("")
    with pytest.raises(ReplicationRefusal) as err:
        repl.init_adopt_local(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert err.value.code == "prefix_not_empty"
    assert world["store"].list_keys("") == keys_before


def test_init_adopt_local_refuses_tenant_marker_mismatch(world) -> None:
    make_ledger(world["data"] / "finance.db", tenant="someone-else")
    with pytest.raises(ReplicationRefusal) as err:
        repl.init_adopt_local(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert err.value.code == "replica_tenant_mismatch"
    assert repl.load_state(world["state"]) is None
    assert world["store"].list_keys("") == []  # D11: refused BEFORE any upload


# ---------------------------------------------------------------------------
# ReplicationSession.start refusals (the lease is claimed first, so every refusal must leave it released)
# ---------------------------------------------------------------------------


def assert_no_live_lease(world) -> None:
    assert _writer_free(ds.read_writer(world["store"], TENANT)[0])


def test_start_refuses_when_replication_disabled(world) -> None:
    with pytest.raises(ReplicationRefusal) as err:
        start(world, cfg=ReplicationConfig())
    assert err.value.code == "replication_disabled"


def test_start_refuses_no_replica_and_records_refusal(world) -> None:
    make_ledger(world["data"] / "finance.db")
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "no_replica"
    assert err.value.message == f"no replica for tenant {TENANT}"
    state = repl.load_state(world["state"])
    assert state.last_refusal["code"] == "no_replica" and state.last_refusal["at"]
    assert state.data_dir == str(world["data"].resolve())
    assert world["store"].list_keys("") == []


def test_start_refuses_replica_tenant_mismatch(world) -> None:
    seed_replica(world)
    key = f"users/{TENANT}/manifest.json"
    raw, meta = world["store"].get_object_bytes(key)
    forged = json.loads(raw)
    forged["storage_id"] = "other-tenant"
    world["store"].put_object_bytes(key, json.dumps(forged).encode(), if_match_etag=meta.etag)
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "replica_tenant_mismatch"
    assert_no_live_lease(world)


def test_start_refuses_storage_id_different_from_ledger_tenant(world) -> None:
    seed_replica(world)
    with pytest.raises(ReplicationRefusal) as err:
        start(world, tenant_id="1")
    assert err.value.code == "replica_tenant_mismatch"


def local_workspace_snapshot(data_dir: Path) -> dict[str, str]:
    return {p.relative_to(data_dir).as_posix(): sha256_file(p) for p in sorted(data_dir.rglob("*")) if p.is_file()}


def test_start_refuses_replica_schema_newer_leaving_workspace_untouched(world) -> None:
    seed_replica(world, schema_version=CODE_SCHEMA + 386)
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    (world["data"] / "rules.yaml").write_text("local: rules\n", encoding="utf-8")
    before = local_workspace_snapshot(world["data"])
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "replica_schema_newer"
    assert str(CODE_SCHEMA + 386) in err.value.message and str(CODE_SCHEMA) in err.value.message
    assert local_workspace_snapshot(world["data"]) == before
    assert not (world["data"] / "archive").exists()
    assert not (world["tmp"] / ".data.restore-staging").exists()
    assert_no_live_lease(world)
    assert ds.read_writer(world["store"], TENANT)[0]["released_at"]  # D4.1: claimed first, released on the gate refusal


def test_schema_gate_falls_back_to_user_version_without_schema_version_rows(world) -> None:
    seed_replica(world, schema_version=None, user_version=CODE_SCHEMA + 5)
    make_ledger(world["data"] / "finance.db")
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "replica_schema_newer"
    assert str(CODE_SCHEMA + 5) in err.value.message


def test_staging_dir_is_removed_when_lease_claim_fails(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:c1")
    before = local_workspace_snapshot(world["data"])
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "live_elsewhere"
    assert local_workspace_snapshot(world["data"]) == before
    assert not (world["tmp"] / ".data.restore-staging").exists()
    assert not (world["data"] / "archive").exists()


def test_start_refuses_replica_older_than_this_machine(world) -> None:
    seed_replica(world)
    repl.save_state(
        ReplicationState(storage_id=TENANT, store_id="local:x", generation=1, last_synced_revision=5), world["state"]
    )
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "replica_older"
    assert "replica older than this machine" in err.value.message
    assert repl.load_state(world["state"]).last_synced_revision == 5
    assert_no_live_lease(world)


def test_start_offline_readonly_never_touches_replica(world) -> None:
    make_ledger(world["data"] / "finance.db")
    session = start(world, offline_readonly=True)
    assert session.offline_readonly is True
    assert session.flush() == {"status": "offline_readonly", "durable": False}
    assert session.tier1_tick() is None
    session.heartbeat()
    session.release()
    assert world["store"].list_keys("") == []


# ---------------------------------------------------------------------------
# Flush / tier-1 / status (session built without the lease)
# ---------------------------------------------------------------------------


def test_flush_advances_last_synced_revision_and_replica_is_restorable(world) -> None:
    session = seeded_local_session(world, txns=[txn("k1")])
    conn = sqlite3.connect(world["data"] / "finance.db")
    conn.execute("INSERT INTO transactions (id, dedupe_key) VALUES ('id-k2', 'k2')")
    conn.commit()
    conn.close()

    result = session.flush()
    assert result["durable"] is True and result["revision"] == 2
    state = repl.load_state(world["state"])
    assert state.last_synced_revision == 2 and state.last_synced_at
    manifest, _ = ds.read_replica_manifest(world["store"], TENANT)
    assert manifest["revision"] == 2

    scratch = world["tmp"] / "scratch"
    ds.restore_from_replica(user_dir=scratch, storage_id=TENANT, generation=1, replica_store=world["store"])
    assert sorted(r[0] for r in rows(scratch / "finance.db", "SELECT dedupe_key FROM transactions")) == ["k1", "k2"]

    fields = repl.status_report(cfg=world["cfg"], state_dir=world["state"], storage_id=TENANT)
    assert (fields["generation"], fields["revision"]) == (1, 2)
    assert fields["store"] == f"local:{world['replica_dir'].resolve()}"
    assert 0 <= fields["lag_seconds"] < 60
    assert not hasattr(session, "status_fields")


def test_flush_with_stale_generation_is_fenced(world) -> None:
    session = seeded_local_session(world)
    session.generation = 0
    with pytest.raises(ReplicationRefusal) as err:
        session.flush()
    assert err.value.code == "generation_fenced"
    assert repl.load_state(world["state"]).last_synced_revision == 1


def test_flush_never_lowers_revision_written_by_another_process(world) -> None:
    session = seeded_local_session(world)
    other = repl.load_state(world["state"])
    other.last_synced_revision = 40
    repl.save_state(other, world["state"])
    session.flush()
    assert repl.load_state(world["state"]).last_synced_revision == 40


def test_tier1_tick_uploads_sidecars_without_touching_tier2(world, monkeypatch) -> None:
    """D7: tier-1 is ``FileDesk.sync`` only; ``sync_once_tier1`` (TRUNCATE checkpoint + finance.db re-upload) is never used."""
    session = seeded_local_session(world)

    def boom(**_kw):
        raise AssertionError("tier1_tick must not call sync_once_tier1")

    monkeypatch.setattr(ds, "sync_once_tier1", boom)
    manifest_before, etag_before = ds.read_replica_manifest(world["store"], TENANT)
    desk_state_before = (world["data"] / ".desk_sync_state.json").read_bytes()
    pages_before = sorted(world["store"].list_keys(""))
    assert session.tier1_tick() is None
    (world["data"] / "rules.yaml").write_text("rules: [a]\n", encoding="utf-8")
    assert session.tier1_tick() == {"uploaded": ["rules.yaml"], "errors": {}}
    assert f"users/{TENANT}/current/rules.yaml" in world["store"].list_keys("")
    assert session.tier1_tick() is None
    uploads = world["data"] / "uploads"
    uploads.mkdir()
    (uploads / "s.pdf").write_bytes(b"x")
    assert session.tier1_tick() == {"uploaded": ["uploads/s.pdf"], "errors": {}}

    manifest_after, etag_after = ds.read_replica_manifest(world["store"], TENANT)
    assert (manifest_after, etag_after) == (manifest_before, etag_before)  # no manifest publish
    assert (world["data"] / ".desk_sync_state.json").read_bytes() == desk_state_before  # Tier-2 cache untouched
    assert sorted(set(world["store"].list_keys("")) - set(pages_before)) == [
        f"users/{TENANT}/current/rules.yaml",
        f"users/{TENANT}/current/uploads/s.pdf",
    ]
    assert repl.load_state(world["state"]).last_synced_revision == 1
    assert session.flush()["durable"] is True


def test_tier1_tick_raises_naming_an_unreadable_sidecar_until_it_syncs(world) -> None:
    """A sidecar the pass cannot read is a failure the supervisor shows (``status``, log), not a quiet no-op."""
    session = seeded_local_session(world)
    uploads = world["data"] / "uploads"
    uploads.mkdir()
    locked = uploads / "locked.pdf"
    locked.write_bytes(b"x")
    (world["data"] / "rules.yaml").write_text("rules: [b]\n", encoding="utf-8")
    locked.chmod(0)
    try:
        with pytest.raises(RuntimeError) as err:
            session.tier1_tick()
        assert "uploads/locked.pdf" in str(err.value) and "Permission denied" in str(err.value)
        assert f"users/{TENANT}/current/rules.yaml" in world["store"].list_keys("")  # the rest still synced
        with pytest.raises(RuntimeError):
            session.tier1_tick()  # retried every pass while the cause stands
    finally:
        locked.chmod(0o600)
    assert session.tier1_tick() == {"uploaded": ["uploads/locked.pdf"], "errors": {}}
    assert session.tier1_tick() is None


def test_maybe_refresh_credentials(world, monkeypatch) -> None:
    assert seeded_local_session(world).maybe_refresh_credentials() is False  # directory mode never refreshes

    soon = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
    later = (datetime.now(timezone.utc) + timedelta(seconds=3500)).isoformat()
    s3_cfg = ReplicationConfig(enabled=True, storage_id=TENANT, bucket="my-bucket")
    old = {"access_key_id": "OLD", "secret_access_key": "S", "session_token": "T", "expiration": soon}
    new = {"access_key_id": "NEW", "secret_access_key": "S2", "session_token": "T2", "expiration": later}
    session = ReplicationSession(
        cfg=s3_cfg,
        storage_id=TENANT,
        state_dir=world["state"],
        data_dir=world["data"],
        store=repl.build_replica_store(s3_cfg, credentials=old),
        generation=2,
        holder_id="local:h:1",
        credentials=old,
        supervisor_pid=None,
    )
    calls: list[str] = []
    timeouts: list[float] = []
    monkeypatch.setattr(
        repl, "mint_credentials", lambda cfg, sid, call_timeout=None: timeouts.append(call_timeout) or calls.append(sid) or new
    )
    assert session.maybe_refresh_credentials() is True
    assert calls == [TENANT] and session.credentials == new
    assert repl.load_state(world["state"]).credentials == new
    assert session.maybe_refresh_credentials() is False  # fresh now
    assert calls == [TENANT]
    # The refresh and the heartbeat's own calls: one attempt each, connect + read within 1/8 of the heartbeat interval.
    bound = repl.heartbeat_call_timeout(s3_cfg)
    assert timeouts == [bound] and bound == s3_cfg.heartbeat_seconds / 16
    lease_client = session.lease_store.client
    assert session.lease_store.bucket == "my-bucket" and lease_client is not session.store.client
    assert lease_client.meta.config.connect_timeout == bound and lease_client.meta.config.read_timeout == bound
    assert lease_client.meta.config.retries["total_max_attempts"] == 1
    assert lease_client._request_signer._credentials.access_key == "NEW"


@pytest.mark.parametrize(("ttl", "beat"), [(90, 30), (20, 8)])
def test_a_whole_heartbeat_ends_before_the_next_one_is_due(ttl: int, beat: int) -> None:
    cfg = ReplicationConfig(enabled=True, storage_id=TENANT, bucket="my-bucket", lease_ttl_seconds=ttl, heartbeat_seconds=beat)
    per_call = 2 * repl.heartbeat_call_timeout(cfg)  # connect + read, single attempt
    assert repl._HEARTBEAT_MAX_CALLS * per_call < beat


# ---------------------------------------------------------------------------
# litestream_command
# ---------------------------------------------------------------------------


def _litestream_dbs(text: str) -> list:
    return yaml.safe_load(text)["dbs"]


def _guarded_prefix(session, state_dir: Path) -> list[str]:
    """parent_guard with the lease's dead-man's switch: Litestream is killed a second short of the replica-side
    expiry recorded in replication.json."""
    headroom = (session.cfg.lease_ttl_seconds - session.cfg.heartbeat_seconds) / 2
    return [
        sys.executable, "-m", _GUARD_MODULE, "--parent-pid", str(os.getpid()),
        "--lease-file", str(state_dir / "replication.json"), "--stop-after", str(max(headroom - 1.0, headroom / 2)), "--",
    ]


def test_litestream_command_directory_mode(world, monkeypatch) -> None:
    monkeypatch.setattr(repl.shutil, "which", lambda binary: binary)
    session = seeded_local_session(world)
    argv, env, yml = session.litestream_command()
    assert argv[:10] == _guarded_prefix(session, world["state"])
    assert argv[10:] == ["litestream", "replicate", "-config", str(yml)]
    assert env == {}
    assert yml == world["state"] / "litestream.yml" and stat.S_IMODE(yml.stat().st_mode) == 0o600
    text = yml.read_text(encoding="utf-8")
    # D12: rendered by the desk-sync owner, not hand-written YAML
    assert text == ds.render_litestream_config(
        db_path=world["data"] / "finance.db", storage_id=TENANT, replica_store=world["store"], region=session.cfg.region
    )
    root = Path(world["store"].replica_root)
    assert _litestream_dbs(text) == [
        {
            "path": str(world["data"] / "finance.db"),
            "replicas": [
                {
                    "type": "file",
                    "path": str(root / "users" / TENANT / "litestream" / "finance.db"),
                    "sync-interval": "1s",
                }
            ],
        }
    ]


def test_litestream_command_refuses_when_binary_missing(world, monkeypatch) -> None:
    monkeypatch.setattr(repl.shutil, "which", lambda binary: None)
    with pytest.raises(ReplicationRefusal) as err:
        seeded_local_session(world).litestream_command()
    assert err.value.code == "litestream_unavailable"


def test_litestream_command_s3_mode(world, monkeypatch) -> None:
    monkeypatch.setattr(repl.shutil, "which", lambda binary: binary)
    creds = {"access_key_id": "AK", "secret_access_key": "SK", "session_token": "TOK", "expiration": "2099-01-01T00:00:00+00:00"}
    cfg = ReplicationConfig(enabled=True, storage_id=TENANT, bucket="my-bucket", region="eu-west-1", litestream_bin="/opt/ls")
    session = ReplicationSession(
        cfg=cfg,
        storage_id=TENANT,
        state_dir=world["state"],
        data_dir=world["data"],
        store=repl.build_replica_store(cfg, credentials=creds),
        generation=2,
        holder_id="local:h:1",
        credentials=creds,
        supervisor_pid=None,
    )
    argv, env, yml = session.litestream_command()
    assert argv[:10] == _guarded_prefix(session, world["state"])
    assert argv[10:] == ["/opt/ls", "replicate", "-config", str(yml)]
    assert env["AWS_ACCESS_KEY_ID"] == "AK" and env["AWS_SECRET_ACCESS_KEY"] == "SK" and env["AWS_SESSION_TOKEN"] == "TOK"
    assert env["AWS_REGION"] == "eu-west-1"
    text = yml.read_text(encoding="utf-8")
    assert "AK" not in text and "TOK" not in text
    assert _litestream_dbs(text) == [
        {
            "path": str(world["data"] / "finance.db"),
            "replicas": [
                {
                    "type": "s3",
                    "bucket": "my-bucket",
                    "path": f"users/{TENANT}/litestream/finance.db",
                    "region": "eu-west-1",
                    "sync-interval": "1s",
                }
            ],
        }
    ]
    assert stat.S_IMODE(yml.stat().st_mode) == 0o600


_GUARD_MODULE = "finance_cli.local_runtime.parent_guard"
_REPO_ROOT = Path(repl.__file__).resolve().parents[2]


def _guard_argv(parent_pid: int, *cmd: str) -> list[str]:
    return [sys.executable, "-m", _GUARD_MODULE, "--parent-pid", str(parent_pid), "--", *cmd]


def _wait_for(predicate, timeout: float):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    return predicate()


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _read_pid(path: Path) -> int | None:
    text = path.read_text(encoding="utf-8").strip() if path.exists() else ""
    return int(text) if text else None


def test_parent_guard_kills_child_when_parent_is_killed(tmp_path: Path) -> None:
    import signal

    pidfile, errfile = tmp_path / "child.pid", tmp_path / "guard.err"
    script = (
        "import os, subprocess, sys, time\n"
        f"argv = [sys.executable, '-m', {_GUARD_MODULE!r}, '--parent-pid', str(os.getpid()), '--',"
        f" 'sh', '-c', 'echo $$ > {pidfile}; exec sleep 30']\n"
        f"subprocess.Popen(argv, stderr=open({str(errfile)!r}, 'w'))\n"
        "time.sleep(60)\n"
    )
    parent = subprocess.Popen([sys.executable, "-c", script], cwd=_REPO_ROOT)
    try:
        child_pid = _wait_for(lambda: _read_pid(pidfile), 10)
        assert child_pid and _pid_alive(child_pid)
        parent.send_signal(signal.SIGKILL)
        parent.wait(timeout=5)
        assert _wait_for(lambda: not _pid_alive(child_pid), 3), "child outlived its killed parent"
        line = _wait_for(lambda: errfile.read_text(encoding="utf-8").strip(), 3)
        assert line == f"parent_guard: parent {parent.pid} gone; terminated sh"
    finally:
        parent.kill()
        parent.wait()
        child_pid = _read_pid(pidfile) if pidfile.exists() else None
        if child_pid and _pid_alive(child_pid):
            os.kill(child_pid, signal.SIGKILL)


def test_parent_guard_forwards_sigterm_to_child(tmp_path: Path) -> None:
    import signal

    pidfile = tmp_path / "child.pid"
    guard = subprocess.Popen(
        _guard_argv(os.getpid(), "sh", "-c", f"echo $$ > {pidfile}; exec sleep 30"), cwd=_REPO_ROOT
    )
    try:
        child_pid = _wait_for(lambda: _read_pid(pidfile), 10)
        assert child_pid and _pid_alive(child_pid)
        guard.send_signal(signal.SIGTERM)
        assert guard.wait(timeout=5) == 128 + signal.SIGTERM  # the child's code (killed by SIGTERM)
        assert not _pid_alive(child_pid)
    finally:
        if guard.poll() is None:
            guard.kill()
            guard.wait()


def test_parent_guard_propagates_child_exit_code() -> None:
    done = subprocess.run(_guard_argv(os.getpid(), "sh", "-c", "exit 7"), cwd=_REPO_ROOT, capture_output=True, text=True, timeout=10)
    assert done.returncode == 7 and done.stderr == ""


# ---------------------------------------------------------------------------
# compare
# ---------------------------------------------------------------------------


def run_compare(world, **kw) -> dict:
    return repl.compare(
        cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT, against=None, **kw
    )


def test_compare_seeded_divergence_is_exact_and_writes_nothing(world) -> None:
    # local: 3 local-only (dedupe_key, dedupe_key, plaid-only key), 1 conflict, 2 identical
    make_ledger(
        world["data"] / "finance.db",
        txns=[
            txn("k:c1"),
            txn("k:c2"),
            txn("k:c3", amount_cents=-500),
            txn("k:l1"),
            txn("k:l2"),
            {"id": "id-l3", "plaid_txn_id": "p-l3"},
        ],
        batches=[{"id": "b1", "imported_count": 10}, {"id": "b2", "imported_count": 5}],
        accounts=("acct1", "acct2"),
        categories=("Food", "Rent"),
        vendors=("ACME", "LOCALCO"),
        op_log=3,
        extra_table="only_local",
    )
    # remote: 2 remote-only (dedupe_key, no key at all -> id:<id>), same conflict row
    seed_replica(
        world,
        txns=[
            txn("k:c1"),
            txn("k:c2"),
            txn("k:c3", amount_cents=-600),
            txn("k:r1", date="2026-04-01"),
            {"id": "r2"},
        ],
        batches=[{"id": "b1", "imported_count": 10}, {"id": "b3", "imported_count": 2}],
        accounts=("acct1", "acct3"),
        categories=("Food", "Travel"),
        vendors=None,
        op_log=2,
        extra_table="only_remote",
    )
    local_before = sha256_file(world["data"] / "finance.db")
    keys_before = world["store"].list_keys("")
    manifest_before = ds.read_replica_manifest(world["store"], TENANT)

    report = run_compare(world)

    txns = report["transactions"]
    assert txns["local_only"] == ["k:l1", "k:l2", "p-l3"]
    assert txns["remote_only"] == ["id:r2", "k:r1"]
    assert txns["both"] == 3
    assert txns["conflict"] == [
        {
            "key": "k:c3",
            "local": {"amount_cents": -500, "date": "2026-03-01", "description": "SYNTH", "category_id": None},
            "remote": {"amount_cents": -600, "date": "2026-03-01", "description": "SYNTH", "category_id": None},
        }
    ]
    assert report["tables"]["transactions"] == {"local": 6, "remote": 5}
    assert "only_local" not in report["tables"] and "only_remote" not in report["tables"]
    assert "vendor_memory" not in report["tables"] and "vendor_memory" not in report
    assert report["schema"] == {
        "local_only_tables": ["only_local", "vendor_memory"],
        "remote_only_tables": ["only_remote"],
    }
    assert report["import_batches"] == {
        "local_only": ["b2"],
        "remote_only": ["b3"],
        "per_batch": {
            "b1": {"local": 10, "remote": 10},
            "b2": {"local": 5, "remote": None},
            "b3": {"local": None, "remote": 2},
        },
    }
    assert report["accounts"] == {"local_only": ["acct2"], "remote_only": ["acct3"], "both": 1}
    assert report["categories"] == {"local_only": ["Rent"], "remote_only": ["Travel"], "both": 1}
    assert report["operation_log"] == {
        "local": {"count": 3, "head_id": 3},
        "remote": {"count": 2, "head_id": 2},
    }
    assert report["max_date"] == {"local": "2026-03-01", "remote": "2026-04-01"}
    assert report["replica"]["revision"] == 1

    assert world["store"].list_keys("") == keys_before
    assert ds.read_replica_manifest(world["store"], TENANT) == manifest_before
    assert sha256_file(world["data"] / "finance.db") == local_before
    assert not list(world["tmp"].glob("cashnerd-compare-*"))


def test_compare_emits_replayable_delta(world) -> None:
    pdf_hash = "a" * 64
    pdf_keys = [f"pdf:ai:{pdf_hash}:{i}" for i in range(3)]
    make_ledger(
        world["data"] / "finance.db",
        txns=[
            txn("k:c1", use_type="Business"),
            txn("k:c2"),
            txn("k:c5", is_active=0),
            *[txn(k, date=f"2026-02-0{i + 1}", amount_cents=-1000 - i, description=f"PDF {i}") for i, k in enumerate(pdf_keys)],
            txn(f"pdf:ai:{pdf_hash}:p2-3:0", date="2026-02-09", amount_cents=-77),  # other namespace: not part of the batch
            txn("csv:LX", date="2026-03-05", amount_cents=-1234),  # overlaps remote plaid-RX
        ],
        batches=[
            {"id": "bboth", "file_hash_sha256": "b" * 64, "bank_parser": "ai:x", "imported_count": 4},
            {
                "id": "bpdf",
                "file_hash_sha256": pdf_hash,
                "bank_parser": "ai:claude",
                "imported_count": 3,
                "file_path": "/stmts/feb.pdf",
            },
            {
                "id": "bcsv",
                "source_type": "csv",
                "file_hash_sha256": "c" * 64,
                "file_path": "/stmts/march.csv",
                "imported_count": 1,
            },
        ],
    )
    seed_replica(
        world,
        txns=[
            txn("k:c1", use_type="Personal"),
            txn("k:c2"),
            txn("k:c5", is_active=1),
            {"id": "id-rx", "plaid_txn_id": "plaid-RX", "date": "2026-03-05", "amount_cents": -1234},
            {"id": "id-ry", "plaid_txn_id": "plaid-RY", "date": "2026-03-06", "amount_cents": -1234},
        ],
        batches=[{"id": "bboth", "file_hash_sha256": "b" * 64, "bank_parser": "ai:x", "imported_count": 4}],
    )
    delta_path = world["tmp"] / "out" / "delta.json"
    report = run_compare(world, delta_out=delta_path)

    assert report["transactions"]["local_only"] == sorted([*pdf_keys, f"pdf:ai:{pdf_hash}:p2-3:0", "csv:LX"])
    assert report["transactions"]["remote_only"] == ["plaid-RX", "plaid-RY"]
    assert report["transactions"]["conflict"] == []

    batches = report["local_only_batches"]
    assert [b["id"] for b in batches] == ["bcsv", "bpdf"]
    pdf = batches[1]
    columns = {r[1] for r in rows(world["data"] / "finance.db", "PRAGMA table_info(import_batches)")}
    assert columns <= set(pdf) and pdf["transactions_linked_by"] == "dedupe_key_prefix" and pdf["id_collision"] is False
    assert pdf["file_hash_sha256"] == pdf_hash and pdf["imported_count"] == 3
    assert [t["dedupe_key"] for t in pdf["transactions"]] == pdf_keys
    assert all(t["dedupe_key"].startswith("pdf:") for t in pdf["transactions"])
    assert {"id", "account_id", "date", "description", "amount_cents", "use_type", "is_active"} <= set(pdf["transactions"][0])
    assert pdf["transactions"][1]["amount_cents"] == -1001 and pdf["transactions"][2]["description"] == "PDF 2"
    assert batches[0]["transactions"] == [] and batches[0]["transactions_linked_by"] == "unavailable"

    assert report["edits_pending"] == [
        {"key": "k:c1", "fields": {"use_type": {"local": "Business", "remote": "Personal"}}},
        {"key": "k:c5", "fields": {"is_active": {"local": 0, "remote": 1}}},
    ]
    assert report["edits_pending_count"] == 2
    assert report["overlap_candidates"] == [
        {"local_key": "csv:LX", "remote_key": "plaid-RX", "account_id": "acct1", "date": "2026-03-05", "amount_cents": -1234}
    ]

    assert json.loads(delta_path.read_text(encoding="utf-8")) == json.loads(json.dumps(report, default=str))
    assert stat.S_IMODE(delta_path.stat().st_mode) == 0o600


def test_compare_delta_names_the_storage_id_and_the_replica_tenant(world) -> None:
    make_ledger(world["data"] / "finance.db")
    seed_replica(world)
    delta_path = world["tmp"] / "delta.json"

    report = run_compare(world, delta_out=delta_path)

    replica = report["replica"]
    assert (replica["storage_id"], replica["tenant_id"], replica["generation"], replica["revision"]) == (TENANT, TENANT, 1, 1)
    assert json.loads(delta_path.read_text(encoding="utf-8"))["replica"] == replica


def test_the_delta_tenant_is_the_replica_ledgers_marker_not_the_local_one(tmp_path: Path) -> None:
    local = make_ledger(tmp_path / "local" / "finance.db", tenant="990091")
    remote = make_ledger(tmp_path / "remote" / "finance.db", tenant="990092")
    lconn, rconn = sqlite3.connect(local), sqlite3.connect(remote)
    lconn.row_factory = rconn.row_factory = sqlite3.Row
    try:
        assert repl._compare_connections(lconn, rconn)["replica"] == {"tenant_id": "990092"}
    finally:
        lconn.close()
        rconn.close()


def test_compare_flags_id_collision_with_different_content(world) -> None:
    make_ledger(world["data"] / "finance.db", batches=[{"id": "same", "file_hash_sha256": "1" * 64, "bank_parser": "ai:x"}])
    seed_replica(world, batches=[{"id": "same", "file_hash_sha256": "2" * 64, "bank_parser": "ai:x"}])
    report = run_compare(world)
    assert [(b["id"], b["id_collision"]) for b in report["local_only_batches"]] == [("same", True)]


def test_compare_refuses_without_replica_or_ledger(world) -> None:
    make_ledger(world["data"] / "finance.db")
    with pytest.raises(ReplicationRefusal) as err:
        run_compare(world)
    assert err.value.code == "no_replica"
    with pytest.raises(FileNotFoundError):
        repl.compare(
            cfg=world["cfg"], state_dir=world["state"], data_dir=world["tmp"] / "nowhere", storage_id=TENANT, against=None
        )


def test_compare_against_directory_and_refuses_tenant_mismatch(world) -> None:
    other_dir = world["tmp"] / "prelim-replica"
    other_cfg = ReplicationConfig(enabled=True, storage_id=TENANT, local_replica_dir=str(other_dir))
    remote_data = world["tmp"] / "rd"
    make_ledger(remote_data / "finance.db", txns=[txn("k:r")])
    repl.init_adopt_local(cfg=other_cfg, state_dir=world["tmp"] / "rs", data_dir=remote_data, storage_id=TENANT)
    make_ledger(world["data"] / "finance.db", txns=[txn("k:l")])
    report = repl.compare(
        cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT, against=str(other_dir)
    )
    assert report["transactions"]["local_only"] == ["k:l"] and report["transactions"]["remote_only"] == ["k:r"]
    assert report["replica"]["store"] == f"local:{other_dir.resolve()}"
    assert world["store"].list_keys("") == []  # cfg's own replica untouched (never created content)


def test_adopt_replica_refuses_while_supervisor_holds_local_lock(world) -> None:
    seed_replica(world, txns=[txn("k:r")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:l")])
    before = sha256_file(world["data"] / "finance.db")
    with open(world["state"] / "local.lock", "a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ReplicationRefusal) as err:
            repl.adopt_replica(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert err.value.code == "supervisor_running"
    assert sha256_file(world["data"] / "finance.db") == before
    assert not (world["data"] / "archive").exists()


# ---------------------------------------------------------------------------
# LEASE-DEPENDENT: drive the real writer-lease primitives (ds.claim_writer/heartbeat_writer/release_writer/read_writer)
# ---------------------------------------------------------------------------


def test_lease_start_claims_writer_and_records_state(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    repl.save_state(
        ReplicationState(storage_id=TENANT, store_id="x", generation=1, last_synced_revision=1), world["state"]
    )
    session = start(world)
    assert session.generation == 2  # a free lease always bumps the manifest generation
    assert session.holder_id == repl.make_holder_id(os.getpid(), state_dir=world["state"])
    writer, _ = ds.read_writer(world["store"], TENANT)
    assert (writer["kind"], writer["holder_id"], writer["generation"]) == ("local", session.holder_id, 2)
    manifest, _ = ds.read_replica_manifest(world["store"], TENANT)
    assert manifest["generation"] == 2
    state = repl.load_state(world["state"])
    assert (state.holder_id, state.supervisor_pid, state.generation) == (session.holder_id, os.getpid(), 2)
    assert state.lease_expires_at and state.heartbeat_at and state.last_refusal is None
    assert state.data_dir == str(world["data"].resolve())
    assert repl.lease_held_locally(state, world["state"]) is True
    assert not (world["data"] / "archive").exists()  # replica revision == last synced: nothing restored


def test_start_restores_when_replica_is_newer_after_archiving(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    (world["data"] / "rules.yaml").write_text("local: rules\n", encoding="utf-8")
    assert repl.load_state(world["state"]) is None  # never synced: replica revision 1 > 0

    session = start(world)

    archives = sorted((world["data"] / "archive").glob("pre-restore-*"))
    assert len(archives) == 1 and re.fullmatch(r"pre-restore-\d{8}T\d{6}Z", archives[0].name)
    entries = verify_manifest(archives[0])
    assert set(entries) == {"finance.db", "rules.yaml"}
    assert [r[0] for r in rows(archives[0] / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:local-row"]
    assert rows(archives[0] / "finance.db", "PRAGMA integrity_check") == [("ok",)]

    assert [r[0] for r in rows(world["data"] / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:replica-row"]
    assert not (world["data"] / "rules.yaml").exists()  # replica had none
    assert rows(world["data"] / "finance.db", "SELECT user_id FROM tenant_marker") == [(TENANT,)]
    state = repl.load_state(world["state"])
    assert state.last_synced_revision == 1 and state.generation == session.generation == 2


def test_replicated_sidecar_set_archives_fingerprints_and_restores(world) -> None:
    remote = world["tmp"] / "remote-data"
    (remote / "sessions").mkdir(parents=True)
    (remote / "agent_memory.md").write_text("replica memory\n", encoding="utf-8")
    (remote / "sessions" / "s.json").write_text('{"from": "replica"}', encoding="utf-8")
    seed_replica(world, txns=[txn("k:replica-row")])

    data = world["data"]
    make_ledger(data / "finance.db", txns=[txn("k:local-row")])
    (data / "uploads").mkdir()
    (data / "sessions").mkdir()
    (data / "gateway").mkdir()
    (data / "rules.yaml").write_text("local: rules\n", encoding="utf-8")
    (data / "agent_memory.md").write_text("local memory\n", encoding="utf-8")
    (data / "uploads" / "a.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (data / "sessions" / "s.json").write_text('{"from": "local"}', encoding="utf-8")
    gateway_db = sqlite3.connect(data / "gateway" / "approvals.sqlite3")
    gateway_db.execute("CREATE TABLE approvals (id INTEGER PRIMARY KEY)")
    gateway_db.commit()
    gateway_db.close()

    expected = {
        "finance.db",
        "rules.yaml",
        "agent_memory.md",
        "uploads/a.csv",
        "sessions/s.json",
        "gateway/approvals.sqlite3",
    }
    archive = repl.archive_workspace(data, label="pre-test")
    assert set(verify_manifest(archive)) == expected
    assert (archive / "agent_memory.md").read_text(encoding="utf-8") == "local memory\n"

    before = repl.sidecar_fingerprint(data)
    assert {entry[0] for entry in before} == expected - {"finance.db"}
    (data / "agent_memory.md").write_text("local memory, edited\n", encoding="utf-8")
    assert repl.sidecar_fingerprint(data) != before

    (data / "sessions" / "stale.json").write_text("{}", encoding="utf-8")
    start(world)

    assert (data / "agent_memory.md").read_text(encoding="utf-8") == "replica memory\n"
    assert (data / "sessions" / "s.json").read_text(encoding="utf-8") == '{"from": "replica"}'
    assert not (data / "sessions" / "stale.json").exists()
    assert not (data / "rules.yaml").exists()
    assert not (data / "uploads" / "a.csv").exists()
    assert not (data / "gateway" / "approvals.sqlite3").exists()
    assert [r[0] for r in rows(data / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:replica-row"]


def test_start_restore_failure_releases_lease(world) -> None:
    seed_replica(world)
    manifest, _ = ds.read_replica_manifest(world["store"], TENANT)
    # corrupt the base db object so restore fails its sha256 check
    world["store"].put_object_bytes(manifest["base_db"]["revision_key"], b"not a database")
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    with pytest.raises(ReplicationRefusal):
        start(world)
    assert _writer_free(ds.read_writer(world["store"], TENANT)[0])
    assert [r[0] for r in rows(world["data"] / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:local-row"]


def test_start_refuses_live_elsewhere_naming_holder_kind(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:container-1")
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "live_elsewhere"
    assert "hosted" in err.value.message and "expires in" in err.value.message
    assert repl.load_state(world["state"]).last_refusal["code"] == "live_elsewhere"
    assert ds.read_writer(world["store"], TENANT)[0]["holder_id"] == "hosted:container-1"


def test_start_takes_over_lease_of_dead_local_supervisor(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    dead_holder = repl.make_holder_id(child.pid, state_dir=world["state"])
    claim = ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="local", holder_id=dead_holder)
    repl.save_state(
        ReplicationState(
            storage_id=TENANT,
            store_id="x",
            holder_id=dead_holder,
            supervisor_pid=child.pid,
            generation=claim["generation"],
            last_synced_revision=1,
        ),
        world["state"],
    )
    session = start(world)
    assert session.generation == claim["generation"] + 1
    assert ds.read_writer(world["store"], TENANT)[0]["holder_id"] == session.holder_id


def test_heartbeat_renews_lease_and_updates_state(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    first = repl.load_state(world["state"])
    writer_before, _ = ds.read_writer(world["store"], TENANT)
    session.heartbeat()
    writer_after, _ = ds.read_writer(world["store"], TENANT)
    assert writer_after["lease_expires_at"] >= writer_before["lease_expires_at"]
    second = repl.load_state(world["state"])
    assert second.heartbeat_at >= first.heartbeat_at
    # The local write deadline ends (ttl - heartbeat) / 2 = 30 s before the replica's lease.
    assert repl._parse_ts(second.lease_expires_at) == repl._parse_ts(writer_after["lease_expires_at"]) - timedelta(
        seconds=30
    )
    assert session.replica_lease_expires_at == repl._parse_ts(writer_after["lease_expires_at"])
    assert second.last_synced_revision == first.last_synced_revision and second.generation == first.generation


def test_heartbeat_does_not_clobber_revision_flushed_by_barrier(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    state = repl.load_state(world["state"])
    state.last_synced_revision = 12
    with repl.replication_lock(world["state"]):
        repl.save_state(state, world["state"])
    session.heartbeat()
    assert repl.load_state(world["state"]).last_synced_revision == 12


def test_heartbeat_reports_lease_lost_after_takeover(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    future = datetime.now(timezone.utc) + timedelta(seconds=10_000)
    ds.claim_writer(
        replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:c2", now=future
    )
    with pytest.raises(ReplicationRefusal) as err:
        session.heartbeat()
    assert err.value.code == "lease_lost"
    assert "lost to another writer" in err.value.message and "hosted:c2" in err.value.message
    recorded = repl.load_state(world["state"])
    assert recorded.holder_id is None and recorded.lease_expires_at is None  # no longer this machine's lease
    assert recorded.last_refusal["code"] == "lease_lost"
    assert not session.lease_live()
    with pytest.raises(ReplicationRefusal) as fenced:
        session.flush()
    assert fenced.value.code == "generation_fenced"


_UNUSABLE_LEASE_DOCUMENTS = [
    ("manifest.json", b""),
    ("manifest.json", b'{"generation": 3, "revis'),
    ("manifest.json", b"[]"),
    ("manifest.json", b'{"generation": "3"}'),
    ("manifest.json", b'{"generation": 0}'),
    ("manifest.json", None),  # gone (or not a regular file: a FIFO reads as absent)
    ("writer.json", b""),
    ("writer.json", b'{"holder_id": "local:'),
    ("writer.json", b"null"),
    ("writer.json", b'{"holder_id": 7, "generation": 2, "lease_expires_at": "2026-01-01T00:00:00+00:00"}'),
    ("writer.json", b'{"holder_id": "h", "generation": 0, "lease_expires_at": "2026-01-01T00:00:00+00:00"}'),
    ("writer.json", None),
]


@pytest.mark.parametrize(("document", "body"), _UNUSABLE_LEASE_DOCUMENTS)
def test_an_unusable_lease_document_is_an_unreachable_replica_not_a_takeover(world, document: str, body) -> None:
    """Only a readable document naming another holder, a release or a higher generation stops the program; an empty,
    truncated, mistyped, zero-generation or missing one is ridden out and the same lease renews once it is back."""
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    generation = session.generation
    path = world["store"]._object_path(f"users/{TENANT}/{document}")
    original = path.read_bytes()
    if body is None:
        path.unlink()
    else:
        path.write_bytes(body)

    failure = session.heartbeat()

    assert failure is not None and "unusable lease document, not a takeover" in failure
    state = repl.load_state(world["state"])
    assert state.holder_id == session.holder_id
    assert state.last_refusal["code"] == "replica_unreachable"
    path.write_bytes(original)
    assert session.heartbeat() is None
    assert session.lease_live() and session.generation == generation


def test_a_directory_replica_reader_never_sees_a_half_written_object(tmp_path: Path) -> None:
    """Object and metadata are replaced together under the directory lock (S3 PUTs are atomic per object)."""
    import threading

    store = ds.LocalReplicaStore(tmp_path / "replica")
    key = f"users/{TENANT}/manifest.json"
    store.put_object_bytes(key, b'{"generation": 1}\n', if_none_match_star=True)
    done, torn = threading.Event(), []

    def read() -> None:
        while not done.is_set():
            data, meta = store.get_object_bytes(key)
            if ds._b64_sha256_bytes(data) != meta.checksum_sha256_b64 or len(data) != meta.size_bytes:
                torn.append(data)

    def write(writer: int) -> None:
        for n in range(150):
            store.put_object_bytes(key, json.dumps({"generation": n, "writer": writer, "pad": "x" * n}).encode())

    reader = threading.Thread(target=read)
    writers = [threading.Thread(target=write, args=(i,)) for i in range(3)]
    reader.start()
    for thread in writers:
        thread.start()
    for thread in writers:
        thread.join()
    done.set()
    reader.join()
    assert torn == []
    assert store.list_keys(f"users/{TENANT}/") == [key]  # no temp files left, none listed


class _Unreachable:
    def __getattr__(self, name):
        def call(*_a, **_k):
            raise ConnectionError("Could not connect to the endpoint URL")

        return call


def test_heartbeat_past_expiry_while_unreachable_reports_then_renews_the_same_lease(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    generation = session.generation
    lapsed = datetime.now(timezone.utc) - timedelta(seconds=1)
    session.lease_expires_at = lapsed
    session._merge(lease_expires_at=lapsed.isoformat())
    session.store = session.lease_store = _Unreachable()

    failure = session.heartbeat()  # no refusal: nobody else can have claimed what the replica cannot even serve

    assert failure is not None and "Could not connect to the endpoint URL" in failure
    assert not session.lease_live()
    state = repl.load_state(world["state"])
    assert not repl.lease_held_locally(state, world["state"])  # db.connect() opens the ledger query_only now
    assert repl.lease_outage(state, world["state"]) == failure

    session.store = session.lease_store = world["store"]
    assert session.heartbeat() is None
    assert session.lease_live() and session.generation == generation
    state = repl.load_state(world["state"])
    assert repl.lease_held_locally(state, world["state"]) and repl.lease_outage(state, world["state"]) is None
    writer, _etag = ds.read_writer(world["store"], TENANT)
    assert (writer["holder_id"], writer["generation"]) == (session.holder_id, generation)


def test_litestreams_dead_mans_switch_follows_the_recorded_lease(tmp_path: Path) -> None:
    from finance_cli.local_runtime import parent_guard

    lease = tmp_path / "replication.json"
    now = datetime.now(timezone.utc)
    lease.write_text(json.dumps({"lease_expires_at": (now + timedelta(seconds=10)).isoformat()}))
    assert not parent_guard.lease_deadline_passed(lease, 5.0, now=now)
    assert not parent_guard.lease_deadline_passed(lease, 5.0, now=now + timedelta(seconds=14))
    assert parent_guard.lease_deadline_passed(lease, 5.0, now=now + timedelta(seconds=15))  # a sleep or a stop
    lease.write_text("{")
    assert parent_guard.lease_deadline_passed(lease, 5.0, now=now)


def test_lease_outage_is_none_without_a_live_recorded_supervisor(world) -> None:
    lapsed = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    unreachable = {"code": "replica_unreachable", "message": "heartbeat failed: down", "at": lapsed}
    base = repl.ReplicationState(storage_id=TENANT, store_id="local:x", holder_id="local:h:m:1", lease_expires_at=lapsed)
    state_dir = world["state"]
    # A live recorded pid that does not hold local.lock is a reused number: no program runs, so no outage to report.
    assert repl.lease_outage(dataclasses.replace(base, supervisor_pid=os.getpid(), last_refusal=unreachable), state_dir) is None
    world["hold_supervisor_lock"](state_dir)
    assert repl.lease_outage(dataclasses.replace(base, supervisor_pid=os.getpid(), last_refusal=unreachable), state_dir) == (
        "heartbeat failed: down"
    )
    dead_pid = 2**22 + 12345
    assert repl.lease_outage(dataclasses.replace(base, supervisor_pid=dead_pid, last_refusal=unreachable), state_dir) is None
    # A heartbeat that hangs records no failure: a lapsed lease this live supervisor still names is the same outage.
    assert repl.lease_outage(dataclasses.replace(base, supervisor_pid=os.getpid(), last_refusal=None), state_dir) == (
        "the replica has not answered the heartbeat in time"
    )
    assert (
        repl.lease_outage(dataclasses.replace(base, supervisor_pid=os.getpid(), holder_id=None, last_refusal=None), state_dir)
        is None
    )
    live = (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat()
    assert (
        repl.lease_outage(
            dataclasses.replace(base, supervisor_pid=os.getpid(), lease_expires_at=live, last_refusal=unreachable),
            state_dir,
        )
        is None
    )


def test_lease_outage_covers_a_start_waiting_for_the_replica(world) -> None:
    unreachable = {"code": "replica_unreachable", "message": "writer claim failed: down", "at": "2026-01-01T00:00:00+00:00"}
    waiting = repl.ReplicationState(
        storage_id=TENANT, store_id="local:x", supervisor_pid=os.getpid(), last_refusal=unreachable
    )
    world["hold_supervisor_lock"](world["state"])
    assert repl.lease_outage(waiting, world["state"]) == "writer claim failed: down"
    assert repl.lease_outage(dataclasses.replace(waiting, supervisor_pid=None), world["state"]) is None  # no program running


def test_status_report_names_a_dead_local_holder_and_the_replicas_figures_for_other_owners(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world, supervisor_pid=2**22 + 4321)  # a supervisor pid that is not running
    report = repl.status_report(cfg=world["cfg"], state_dir=world["state"], storage_id=TENANT)
    assert report["owner"] == "local:not-running"

    future = datetime.now(timezone.utc) + timedelta(seconds=10_000)
    ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:c2", now=future)
    report = repl.status_report(cfg=world["cfg"], state_dir=world["state"], storage_id=TENANT)
    manifest, _etag = ds.read_replica_manifest(world["store"], TENANT)
    assert report["owner"] == "other:hosted"
    assert report["generation"] == int(manifest["generation"]) == session.generation + 1  # the replica's, not ours


def test_release_flushes_then_frees_the_lease_for_hosted(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db", txns=[txn("k:before")])
    repl.save_state(
        ReplicationState(storage_id=TENANT, store_id="x", generation=1, last_synced_revision=1), world["state"]
    )
    session = start(world)
    conn = sqlite3.connect(world["data"] / "finance.db")
    conn.execute("INSERT INTO transactions (id, dedupe_key) VALUES ('id-late', 'k:late')")
    conn.commit()
    conn.close()

    session.release()

    assert _writer_free(ds.read_writer(world["store"], TENANT)[0])
    state = repl.load_state(world["state"])
    assert state.holder_id is None and state.supervisor_pid is None and state.lease_expires_at is None
    assert state.last_synced_revision == ds.read_replica_manifest(world["store"], TENANT)[0]["revision"]
    scratch = world["tmp"] / "scratch"
    manifest, _ = ds.read_replica_manifest(world["store"], TENANT)
    ds.restore_from_replica(
        user_dir=scratch, storage_id=TENANT, generation=manifest["generation"], replica_store=world["store"]
    )
    assert "k:late" in [r[0] for r in rows(scratch / "finance.db", "SELECT dedupe_key FROM transactions")]
    hosted = ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:c3")
    assert hosted["generation"] == session.generation + 1


def test_release_refuses_to_free_lease_when_final_flush_not_durable(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    (world["data"] / "finance.db").unlink()  # flush_verify_restore reports computed_but_not_durable
    with pytest.raises(ReplicationRefusal) as err:
        session.release()
    assert err.value.code == "replica_unreachable" and "lease not released" in err.value.message
    assert ds.read_writer(world["store"], TENANT)[0]["holder_id"] == session.holder_id


def test_adopt_replica_archives_then_restores(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    (world["data"] / "uploads").mkdir()
    (world["data"] / "uploads" / "mine.csv").write_text("a,b\n", encoding="utf-8")

    result = repl.adopt_replica(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)

    archives = sorted((world["data"] / "archive").glob("pre-cutover-*"))
    assert len(archives) == 1 and result["archive"] == str(archives[0])
    assert set(verify_manifest(archives[0])) == {"finance.db", "uploads/mine.csv"}
    assert [r[0] for r in rows(archives[0] / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:local-row"]
    assert rows(archives[0] / "finance.db", "PRAGMA integrity_check") == [("ok",)]
    assert [r[0] for r in rows(world["data"] / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:replica-row"]
    assert not (world["data"] / "uploads" / "mine.csv").exists()
    state = repl.load_state(world["state"])
    assert state.last_synced_revision == result["restored_revision"] == 1
    assert state.generation == 1 and state.holder_id is None
    assert state.data_dir == str(world["data"].resolve())
    assert ds.read_writer(world["store"], TENANT)[0] is None  # adopt never claims the lease


def test_adopt_replica_refuses_when_hosted_holds_the_lease(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:c1")
    before = sha256_file(world["data"] / "finance.db")
    with pytest.raises(ReplicationRefusal) as err:
        repl.adopt_replica(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert err.value.code == "live_elsewhere" and "hosted" in err.value.message
    assert sha256_file(world["data"] / "finance.db") == before
    assert not (world["data"] / "archive").exists()


def test_adopt_replica_allowed_once_foreign_lease_expired(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    long_ago = datetime.now(timezone.utc) - timedelta(seconds=10_000)
    ds.claim_writer(
        replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:dead", now=long_ago
    )
    result = repl.adopt_replica(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert result["status"] == "adopted" and result["generation"] == 2


def test_adopt_replica_refuses_schema_newer_replica_leaving_workspace_untouched(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")], schema_version=CODE_SCHEMA + 3)
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    (world["data"] / "uploads").mkdir()
    (world["data"] / "uploads" / "mine.csv").write_text("a,b\n", encoding="utf-8")
    before = local_workspace_snapshot(world["data"])
    with pytest.raises(ReplicationRefusal) as err:
        repl.adopt_replica(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert err.value.code == "replica_schema_newer"
    assert str(CODE_SCHEMA + 3) in err.value.message and str(CODE_SCHEMA) in err.value.message
    assert local_workspace_snapshot(world["data"]) == before
    assert not (world["data"] / "archive").exists()
    assert not (world["tmp"] / ".data.restore-staging").exists()
    assert repl.load_state(world["state"]) is None


def test_adopt_replica_honours_explicit_code_schema_version(world) -> None:
    seed_replica(world, schema_version=CODE_SCHEMA)
    make_ledger(world["data"] / "finance.db")
    with pytest.raises(ReplicationRefusal) as err:
        repl.adopt_replica(
            cfg=world["cfg"],
            state_dir=world["state"],
            data_dir=world["data"],
            storage_id=TENANT,
            code_schema_version=CODE_SCHEMA - 1,
        )
    assert err.value.code == "replica_schema_newer"


def test_restore_clears_stale_files_and_keeps_recovery_notice(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    for stale in ("finance.db-wal", "finance.db-shm", ".desk_sync_state.json", ".desk_sync_pages.bin"):
        (world["data"] / stale).write_bytes(b"stale")
    (world["data"] / ".unflushed_revision.json").write_text("{}", encoding="utf-8")
    start(world)
    for gone in ("finance.db-wal", "finance.db-shm", ".desk_sync_state.json", ".desk_sync_pages.bin", ".unflushed_revision.json"):
        assert not (world["data"] / gone).exists(), gone
    notice = json.loads((world["data"] / "recovery_notice.json").read_text(encoding="utf-8"))
    assert notice["code"] == "recovered_to_last_durable_revision"
    assert [r[0] for r in rows(world["data"] / "finance.db", "SELECT dedupe_key FROM transactions")] == ["k:replica-row"]
    assert not (world["tmp"] / ".data.restore-staging").exists()


# ---------------------------------------------------------------------------
# Review-fix regressions (D4.1 D4.2 D5 D7 D8 D9 D11 D12)
# ---------------------------------------------------------------------------


def _dead_holder(world) -> tuple[str, int]:
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    return repl.make_holder_id(child.pid, state_dir=world["state"]), child.pid


def test_start_claims_lease_before_reading_manifest_or_staging(world, monkeypatch) -> None:
    """D4.1: the lease is claimed before the manifest read, staging, and the gates."""
    seed_replica(world, txns=[txn("k:replica-row")])  # replica revision 1 > never-synced 0: a restore will stage
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    events: list[str] = []
    real_claim, real_manifest, real_restore = ds.claim_writer, ds.read_replica_manifest, ds.restore_from_replica

    def claim(**kw):
        events.append("claim:start")
        try:
            return real_claim(**kw)
        finally:
            events.append("claim:end")

    monkeypatch.setattr(ds, "claim_writer", claim)
    monkeypatch.setattr(ds, "read_replica_manifest", lambda *a, **kw: events.append("manifest") or real_manifest(*a, **kw))
    monkeypatch.setattr(ds, "restore_from_replica", lambda **kw: events.append("restore") or real_restore(**kw))
    start(world)
    assert events[0] == "claim:start"
    claimed = events.index("claim:end")
    assert "restore" not in events[:claimed]
    assert "manifest" in events[claimed:] and "restore" in events[claimed:]


def test_start_gate_refusal_releases_lease_without_flush(world, monkeypatch) -> None:
    seed_replica(world, schema_version=CODE_SCHEMA + 1)
    make_ledger(world["data"] / "finance.db")
    monkeypatch.setattr(ds, "flush_verify_restore", lambda **kw: pytest.fail("a gate refusal must not flush"))
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "replica_schema_newer"
    writer, _ = ds.read_writer(world["store"], TENANT)
    assert writer["released_at"] and writer["holder_id"] == repl.make_holder_id(os.getpid(), state_dir=world["state"])


def test_start_releases_dead_local_lease_found_only_in_writer_json(world) -> None:
    """D4.2: no replication.json knows the dead holder; writer.json alone decides."""
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    dead_holder, _pid = _dead_holder(world)
    claim = ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="local", holder_id=dead_holder)
    assert repl.load_state(world["state"]) is None
    session = start(world)
    assert session.generation == claim["generation"] + 1
    assert ds.read_writer(world["store"], TENANT)[0]["holder_id"] == session.holder_id


def test_start_releases_a_local_lease_whose_pid_was_reused_by_another_process(world) -> None:
    """The holder names this state dir's machine and a pid that is alive (here the test runner's parent) but that does
    not hold local.lock: that supervisor is gone and the number was reused. A start must claim, not wait it out as
    ``live_elsewhere``."""
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    reused = repl.make_holder_id(os.getppid(), state_dir=world["state"])
    claim = ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="local", holder_id=reused)
    session = start(world)
    assert session.generation == claim["generation"] + 1
    assert ds.read_writer(world["store"], TENANT)[0]["holder_id"] == session.holder_id


def test_start_does_not_release_dead_looking_lease_of_another_host(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    _dead, pid = _dead_holder(world)
    ds.claim_writer(
        replica_store=world["store"], storage_id=TENANT, kind="local", holder_id=f"local:some-other-host:{pid}"
    )
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "live_elsewhere"


def test_start_does_not_release_dead_pid_holder_of_another_machine_with_same_hostname(world) -> None:
    """A second Mac with the same hostname (other machine_id) is foreign even though its pid is dead HERE."""
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    _dead, pid = _dead_holder(world)
    foreign = f"local:{socket.gethostname()}:other-machine-id:{pid}"
    legacy = f"local:{socket.gethostname()}:{pid}"  # pre-machine_id format: cannot be attributed to this machine
    assert repl._dead_local_holder(foreign, state_dir=world["state"]) is False
    assert repl._dead_local_holder(legacy, state_dir=world["state"]) is False
    assert repl._dead_local_holder(_dead, state_dir=world["state"]) is True
    claim = ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="local", holder_id=foreign)
    assert repl.release_dead_local_writer(ds, world["store"], TENANT, state_dir=world["state"]) is False
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "live_elsewhere"
    writer, _ = ds.read_writer(world["store"], TENANT)
    assert writer["holder_id"] == foreign and writer["generation"] == claim["generation"]
    assert not writer.get("released_at")


def test_machine_id_is_persisted_and_survives_state_rewrites(world) -> None:
    first = repl.machine_id(world["state"])
    assert first and repl.machine_id(world["state"]) == first
    repl.save_state(ReplicationState(storage_id=TENANT, store_id="x"), world["state"])  # fresh state object, no id
    assert repl.machine_id(world["state"]) == first
    assert json.loads((world["state"] / "replication.json").read_text())["machine_id"] == first
    assert repl.load_state(world["state"]).storage_id == TENANT


def test_start_without_litestream_refuses_before_claiming_the_lease(world, monkeypatch) -> None:
    """A missing binary must not touch the lease or bump the generation (the supervisor would crash-loop on it)."""
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    writer_before, _ = ds.read_writer(world["store"], TENANT)
    manifest_before, _ = ds.read_replica_manifest(world["store"], TENANT)
    monkeypatch.setattr(repl.shutil, "which", lambda binary: None)
    with pytest.raises(ReplicationRefusal) as err:
        start(world)
    assert err.value.code == "litestream_unavailable"
    assert ds.read_writer(world["store"], TENANT)[0] == writer_before
    assert ds.read_replica_manifest(world["store"], TENANT)[0] == manifest_before
    assert repl.load_state(world["state"]).last_refusal["code"] == "litestream_unavailable"
    # offline read-only never needs the binary
    assert start(world, offline_readonly=True).offline_readonly is True


def _seed_scoped_replica(world, *, scope: int) -> None:
    """Replica carrying (scope 2) or never carrying (scope 1, no ``files_scope`` key) the extended sidecars."""
    remote = world["tmp"] / "remote-data"
    make_ledger(remote / "finance.db")
    if scope >= 2:
        (remote / "agent_memory.md").write_text("replica memory", encoding="utf-8")
        (remote / "sessions").mkdir()
        (remote / "sessions" / "s.json").write_text('{"from": "replica"}', encoding="utf-8")
        (remote / "gateway").mkdir()
        sqlite3.connect(remote / "gateway" / "approvals.sqlite3").close()
    remote_state = world["tmp"] / "remote-state"
    remote_state.mkdir(exist_ok=True)
    repl.init_adopt_local(cfg=world["cfg"], state_dir=remote_state, data_dir=remote, storage_id=TENANT)
    manifest, etag = ds.read_replica_manifest(world["store"], TENANT)
    if scope < 2:
        manifest.pop("files_scope", None)
        raw = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8") + b"\n"
        world["store"].put_object_bytes(
            f"users/{TENANT}/manifest.json",
            raw,
            expected_checksum_sha256_b64=ds._b64_sha256_bytes(raw),
            if_match_etag=etag,
        )
    assert ds._manifest_files_scope(ds.read_replica_manifest(world["store"], TENANT)[0]) == scope


def _local_extended_workspace(data: Path) -> None:
    make_ledger(data / "finance.db")
    (data / "agent_memory.md").write_text("local memory", encoding="utf-8")
    (data / "sessions").mkdir()
    (data / "sessions" / "s.json").write_text('{"from": "local"}', encoding="utf-8")
    (data / "gateway").mkdir()
    conn = sqlite3.connect(data / "gateway" / "approvals.sqlite3")
    conn.execute("CREATE TABLE approvals (note TEXT)")
    conn.execute("INSERT INTO approvals VALUES ('local')")
    conn.commit()
    conn.close()


def test_restore_of_scope1_replica_keeps_local_files_it_never_carried(world) -> None:
    _seed_scoped_replica(world, scope=1)
    data = world["data"]
    _local_extended_workspace(data)
    session = start(world)
    assert session.restored_revision == 1
    assert (data / "agent_memory.md").read_text(encoding="utf-8") == "local memory"
    assert json.loads((data / "sessions" / "s.json").read_text(encoding="utf-8")) == {"from": "local"}
    assert rows(data / "gateway" / "approvals.sqlite3", "SELECT note FROM approvals") == [("local",)]


def test_restore_of_scope2_replica_replaces_covered_local_files(world) -> None:
    _seed_scoped_replica(world, scope=2)
    data = world["data"]
    _local_extended_workspace(data)
    (data / "sessions" / "local-only.json").write_text("{}", encoding="utf-8")
    start(world)
    assert (data / "agent_memory.md").read_text(encoding="utf-8") == "replica memory"
    assert json.loads((data / "sessions" / "s.json").read_text(encoding="utf-8")) == {"from": "replica"}
    assert not (data / "sessions" / "local-only.json").exists()
    assert rows(data / "gateway" / "approvals.sqlite3", "SELECT count(*) FROM sqlite_master") == [(0,)]


def test_start_does_not_restore_when_flush_published_but_state_was_not_recorded(world) -> None:
    """D5: replica at R+1 (flush published) while replication.json still says R: the Tier-2 cache proves we published it."""
    seeded_local_session(world, txns=[txn("k:local")])
    conn = sqlite3.connect(world["data"] / "finance.db")
    conn.execute("INSERT INTO transactions (id, dedupe_key) VALUES ('id-k2', 'k2')")
    conn.commit()
    conn.close()
    published = ds.flush_verify_restore(
        user_dir=world["data"], storage_id=TENANT, generation=1, replica_store=world["store"]
    )
    assert published["durable"] and published["revision"] == 2
    assert repl.load_state(world["state"]).last_synced_revision == 1  # died before replication.json was written

    session = start(world)

    assert session.restored_revision is None and session.archive_dir is None
    assert not (world["data"] / "archive").exists()
    assert sorted(r[0] for r in rows(world["data"] / "finance.db", "SELECT dedupe_key FROM transactions")) == ["k2", "k:local"]
    assert repl.load_state(world["state"]).last_synced_revision == 2


def test_effective_last_synced_revision_requires_matching_cache_identity(world) -> None:
    state = ReplicationState(storage_id=TENANT, store_id="x", last_synced_revision=3)
    cache = world["data"] / ".desk_sync_state.json"
    cache.write_text(json.dumps({"storage_id": TENANT, "store_id": "s", "revision": 9}), encoding="utf-8")
    assert repl.effective_last_synced_revision(state, world["data"], TENANT, "s") == 9
    assert repl.effective_last_synced_revision(state, world["data"], TENANT, "other-store") == 3
    assert repl.effective_last_synced_revision(state, world["data"], "other-tenant", "s") == 3
    assert repl.effective_last_synced_revision(None, world["data"], TENANT, "s") == 9
    cache.write_text("not json", encoding="utf-8")
    assert repl.effective_last_synced_revision(state, world["data"], TENANT, "s") == 3
    cache.unlink()
    assert repl.effective_last_synced_revision(None, world["data"], TENANT, "s") == 0


def test_archive_workspace_reads_sqlite_sidecars_through_backup_api(world) -> None:
    """D8: committed WAL content of a ``*.sqlite3`` sidecar must be in the archive."""
    data = world["data"]
    make_ledger(data / "finance.db")
    (data / "gateway").mkdir()
    path = data / "gateway" / "approvals.sqlite3"
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA wal_autocheckpoint=0")
    conn.execute("CREATE TABLE approvals (id INTEGER PRIMARY KEY, note TEXT)")
    conn.execute("INSERT INTO approvals (note) VALUES ('in-wal')")
    conn.commit()
    assert path.with_name(path.name + "-wal").stat().st_size > 0
    try:
        archive = repl.archive_workspace(data, label="pre-test")
    finally:
        conn.close()
    assert "gateway/approvals.sqlite3" in verify_manifest(archive)
    assert rows(archive / "gateway" / "approvals.sqlite3", "SELECT note FROM approvals") == [("in-wal",)]


def test_install_staged_removes_sqlite_siblings_of_every_file(world) -> None:
    """D8: -wal/-shm/-journal siblings of every installed or removed file are deleted, not only finance.db's."""
    data, staging = world["data"], world["tmp"] / "staged"
    make_ledger(staging / "finance.db")
    (staging / "gateway").mkdir()
    staged_gateway = sqlite3.connect(staging / "gateway" / "approvals.sqlite3")
    staged_gateway.execute("CREATE TABLE approvals (id INTEGER PRIMARY KEY)")
    staged_gateway.commit()
    staged_gateway.close()
    make_ledger(data / "finance.db")
    (data / "gateway").mkdir()
    for name in ("gateway/approvals.sqlite3", "gateway/old.sqlite3"):
        (data / name).write_bytes(b"local")
    for name in ("finance.db", "gateway/approvals.sqlite3", "gateway/old.sqlite3"):
        for suffix in ("-wal", "-shm", "-journal"):
            (data / (name + suffix)).write_bytes(b"stale")

    repl._install_staged(staging, data, {"files_scope": 2})

    assert [p.name for p in data.rglob("*") if p.name.endswith(("-wal", "-shm", "-journal"))] == []
    assert not (data / "gateway" / "old.sqlite3").exists()
    assert rows(data / "gateway" / "approvals.sqlite3", "SELECT count(*) FROM approvals") == [(0,)]
    assert rows(data / "finance.db", "SELECT user_id FROM tenant_marker") == [(TENANT,)]


def test_release_without_flush_frees_lease_and_publishes_nothing(world, monkeypatch) -> None:
    """D9: ``release(flush=False)`` drops the lease only; ``flush()`` stays available to the supervisor."""
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    session = start(world)
    conn = sqlite3.connect(world["data"] / "finance.db")
    conn.execute("INSERT INTO transactions (id, dedupe_key) VALUES ('id-late', 'k:late')")
    conn.commit()
    conn.close()
    revision_before = ds.read_replica_manifest(world["store"], TENANT)[0]["revision"]
    monkeypatch.setattr(ds, "flush_verify_restore", lambda **kw: pytest.fail("release(flush=False) must not flush"))

    assert session.release(flush=False) is None

    assert _writer_free(ds.read_writer(world["store"], TENANT)[0])
    assert ds.read_replica_manifest(world["store"], TENANT)[0]["revision"] == revision_before
    state = repl.load_state(world["state"])
    assert state.holder_id is None and state.supervisor_pid is None


def test_release_locks_local_writers_before_the_final_flush_and_lease_release(world, monkeypatch) -> None:
    """D3: while ``release()`` is in flight (final flush done, ``release_writer`` not yet), a concurrent process
    opening the replicated ledger through ``db.connect()`` is already ``query_only`` and the barrier refuses."""
    from finance_cli import durability

    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(world["state"]))
    repl.enable(world["state"], data_dir=world["data"], storage_id=TENANT, local_replica_dir=str(world["replica_dir"]))
    db_path = world["data"] / "finance.db"
    assert durability.local_writes_locked(db_path) is True  # enabled, lease not yet claimed
    session = start(world)
    assert durability.local_writes_locked(db_path) is False
    seen: dict = {}
    real_release = ds.release_writer

    def paused_release(**kw):
        # A CLI that arrives between the final flush and the lease release: locked out, not durable.
        seen["locked"] = durability.local_writes_locked(db_path)
        conn = db.connect(db_path)
        try:
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                conn.execute("INSERT INTO transactions (id, dedupe_key) VALUES ('id-race', 'k:race')")
        finally:
            conn.close()
        revision = ds.read_replica_manifest(world["store"], TENANT)[0]["revision"]
        seen["revision_during"] = revision
        return real_release(**kw)

    monkeypatch.setattr(ds, "release_writer", paused_release)
    result = session.release()

    assert result["durable"] is True
    assert seen["locked"] is True
    assert ds.read_replica_manifest(world["store"], TENANT)[0]["revision"] == seen["revision_during"]
    assert _writer_free(ds.read_writer(world["store"], TENANT)[0])
    rows = sqlite3.connect(db_path).execute("SELECT count(*) FROM transactions WHERE id='id-race'").fetchone()[0]
    assert rows == 0


def test_init_adopt_local_refuses_before_upload_while_local_lock_is_held(world) -> None:
    make_ledger(world["data"] / "finance.db")
    with open(world["state"] / "local.lock", "a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ReplicationRefusal) as err:
            repl.init_adopt_local(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)
    assert err.value.code == "supervisor_running"
    assert world["store"].list_keys("") == []
    assert repl.load_state(world["state"]) is None


def test_compare_store_accepts_bucket_and_bucket_with_storage_prefix(world, monkeypatch) -> None:
    monkeypatch.setattr(
        repl,
        "mint_credentials",
        lambda cfg, sid: {"access_key_id": "A", "secret_access_key": "S", "session_token": "T", "expiration": "2099-01-01T00:00:00+00:00"},
    )
    cfg = ReplicationConfig(enabled=True, storage_id=TENANT)
    for against in ("s3://other-bucket", "s3://other-bucket/", f"s3://other-bucket/users/{TENANT}", f"s3://other-bucket/users/{TENANT}/"):
        assert repl._compare_store(cfg, TENANT, against).bucket == "other-bucket", against
    with pytest.raises(ValueError, match="does not name this storage id"):
        repl._compare_store(cfg, TENANT, "s3://other-bucket/users/someone-else/")
    with pytest.raises(ValueError, match="does not name this storage id"):
        repl._compare_store(cfg, TENANT, "s3://other-bucket/elsewhere")
    with pytest.raises(ValueError, match="invalid --against"):
        repl._compare_store(cfg, TENANT, "s3://")


def test_adopt_replica_releases_dead_local_lease_instead_of_orphaning_it(world) -> None:
    seed_replica(world, txns=[txn("k:replica-row")])
    make_ledger(world["data"] / "finance.db", txns=[txn("k:local-row")])
    dead_holder, _pid = _dead_holder(world)
    ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="local", holder_id=dead_holder)
    assert repl.load_state(world["state"]) is None

    result = repl.adopt_replica(cfg=world["cfg"], state_dir=world["state"], data_dir=world["data"], storage_id=TENANT)

    assert result["status"] == "adopted"
    writer, _ = ds.read_writer(world["store"], TENANT)
    assert writer["holder_id"] == dead_holder and writer["released_at"]


def test_writer_is_live() -> None:
    now = datetime.now(timezone.utc)
    later = (now + timedelta(seconds=30)).isoformat()
    assert repl.writer_is_live({"lease_expires_at": later}) is True
    assert repl.writer_is_live({"lease_expires_at": later, "released_at": now.isoformat()}) is False
    assert repl.writer_is_live({"lease_expires_at": (now - timedelta(seconds=1)).isoformat()}) is False
    assert repl.writer_is_live({"lease_expires_at": later}, now=now + timedelta(seconds=60)) is False
    assert repl.writer_is_live({}) is False and repl.writer_is_live(None) is False
    assert repl.writer_is_live({"lease_expires_at": "garbage"}) is False


def test_status_report_owner_states(world) -> None:
    seed_replica(world)
    make_ledger(world["data"] / "finance.db")
    kwargs = dict(cfg=world["cfg"], state_dir=world["state"], storage_id=TENANT)
    store_id = f"local:{world['replica_dir'].resolve()}"

    idle = repl.status_report(**kwargs)
    assert (idle["owner"], idle["holder_id"], idle["lease_expires_at"], idle["lag_seconds"]) == ("none", None, None, None)
    assert (idle["generation"], idle["revision"], idle["store"]) == (1, 1, store_id)

    session = start(world)
    mine = repl.status_report(**kwargs)
    assert (mine["owner"], mine["holder_id"]) == ("local", session.holder_id)
    assert (mine["generation"], mine["revision"], mine["store"]) == (2, 1, store_id)
    assert mine["lease_expires_at"] and 0 <= mine["lag_seconds"] < 60

    session.release()
    assert repl.status_report(**kwargs)["owner"] == "none"
    ds.claim_writer(replica_store=world["store"], storage_id=TENANT, kind="hosted", holder_id="hosted:c1")
    other = repl.status_report(**kwargs)
    assert (other["owner"], other["holder_id"]) == ("other:hosted", "hosted:c1")


def test_refusal_codes_cover_every_code_the_module_raises() -> None:
    source = Path(repl.__file__).read_text(encoding="utf-8")
    raised = set(re.findall(r'ReplicationRefusal\(\s*"([a-z_]+)"', source)) | set(re.findall(r'default_code="([a-z_]+)"', source))
    assert raised and raised <= ReplicationRefusal.CODES
    assert {"litestream_unavailable", "offline_readonly"} <= ReplicationRefusal.CODES


def test_credential_refresh_success_clears_prior_refusal(world, monkeypatch) -> None:
    soon = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
    later = (datetime.now(timezone.utc) + timedelta(seconds=3500)).isoformat()
    cfg = ReplicationConfig(enabled=True, storage_id=TENANT, bucket="my-bucket")
    old = {"access_key_id": "OLD", "secret_access_key": "S", "session_token": "T", "expiration": soon}
    new = {"access_key_id": "NEW", "secret_access_key": "S2", "session_token": "T2", "expiration": later}
    session = ReplicationSession(
        cfg=cfg,
        storage_id=TENANT,
        state_dir=world["state"],
        data_dir=world["data"],
        store=repl.build_replica_store(cfg, credentials=old),
        generation=2,
        holder_id="local:h:1",
        credentials=old,
        supervisor_pid=None,
    )

    def fail(cfg, sid, call_timeout=None):
        raise RuntimeError("sts down")

    monkeypatch.setattr(repl, "mint_credentials", fail)
    assert session.maybe_refresh_credentials() is False
    assert repl.load_state(world["state"]).last_refusal["code"] == "replica_unreachable"
    monkeypatch.setattr(repl, "mint_credentials", lambda cfg, sid, call_timeout=None: new)
    assert session.maybe_refresh_credentials() is True
    assert repl.load_state(world["state"]).last_refusal is None


def test_the_workspace_archive_counts_the_rows_the_restored_ledger_lacks(tmp_path: Path) -> None:
    """Per table, the rows of this machine that the restored replica does not have; sqlite_sequence and full-text
    shadow tables follow those rows and are not counted again, and the replica's own newer rows are not counted."""
    archive, live = tmp_path / "pre-restore", tmp_path / "data"
    for directory, archived in ((archive, True), (live, False)):
        directory.mkdir()
        conn = sqlite3.connect(directory / "finance.db")
        conn.execute("CREATE TABLE transactions (id TEXT PRIMARY KEY)")
        conn.execute("CREATE TABLE notes (body TEXT)")
        conn.execute("CREATE TABLE chat (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT)")
        conn.execute("CREATE VIRTUAL TABLE chat_fts USING fts5(body)")
        conn.executemany("INSERT INTO transactions VALUES (?)", [("t0",), ("t1",)])
        conn.execute("INSERT INTO chat (body) VALUES ('shared')")
        if archived:
            conn.execute("INSERT INTO notes VALUES ('only on this machine')")
            conn.execute("INSERT INTO chat (body) VALUES ('only on this machine')")
            conn.execute("INSERT INTO chat_fts (body) VALUES ('only on this machine')")
        else:
            conn.execute("INSERT INTO transactions VALUES ('published by the other writer')")
        conn.commit()
        conn.close()

    record = repl._workspace_archive_record(archive, live / "finance.db")

    assert (record["tables"], record["rows_differing"]) == ({"chat": 1, "notes": 1}, 2)
    summary = repl.workspace_archive_summary(record)
    assert "2 row(s) (chat: 1, notes: 1)" in summary and str(archive) in summary
