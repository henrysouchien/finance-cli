from __future__ import annotations

import importlib.util
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

from infra.user_runtime import cashnerd_desk_sync as ds

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("private_runtime_backup_verify", ROOT / "scripts" / "private_runtime_backup_verify.py")
verifier = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(verifier)

SID = "9401"


def _published_replica(tmp_path: Path) -> tuple[ds.LocalReplicaStore, dict]:
    """A replica whose manifest has a page base, one WAL delta and a sidecar (the shapes a restore reads)."""
    user_dir = tmp_path / "user"
    user_dir.mkdir()
    conn = sqlite3.connect(user_dir / "finance.db")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE tenant_marker (singleton INTEGER PRIMARY KEY, user_id TEXT NOT NULL)")
    conn.execute("INSERT INTO tenant_marker VALUES (1, ?)", (SID,))
    conn.execute("CREATE TABLE transactions (id INTEGER PRIMARY KEY, note TEXT)")
    conn.executemany("INSERT INTO transactions (note) VALUES (?)", [("x" * 200,) for _ in range(500)])
    conn.commit()
    (user_dir / "rules.yaml").write_text("rules: []\n", encoding="utf-8")
    store = ds.LocalReplicaStore(tmp_path / "replica")
    ds.flush_verify_restore(user_dir=user_dir, storage_id=SID, generation=1, replica_store=store, snapshot=True)
    conn.executemany("INSERT INTO transactions (note) VALUES (?)", [("y",) for _ in range(50)])
    conn.commit()
    conn.close()
    ds.flush_verify_restore(user_dir=user_dir, storage_id=SID, generation=1, replica_store=store)
    manifest, _etag = ds.read_replica_manifest(store, SID)
    assert manifest is not None and manifest["wal_deltas"] and "rules.yaml" in manifest["files"]
    return store, manifest


def _verify(store: ds.LocalReplicaStore) -> dict:
    return verifier.verify_user(store, SID, now=datetime.now(timezone.utc))


def test_every_object_a_restore_reads_is_checked_and_a_changed_byte_fails(tmp_path: Path) -> None:
    store, manifest = _published_replica(tmp_path)
    clean = _verify(store)
    assert clean["status"] == "verified"
    assert clean["revision"] == manifest["revision"]
    # base + one delta + rules.yaml; files["finance.db"] is rebuilt from the base, not read.
    assert clean["objects_verified"] == 3

    delta_key = manifest["wal_deltas"][-1]["revision_key"]
    path = store.replica_root / delta_key
    raw = path.read_bytes()
    path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    tampered = _verify(store)
    assert tampered["status"] == "failed"
    assert tampered["failures"] == [f"sha256_mismatch:{delta_key}:{delta_key}"]


def test_missing_object_and_missing_manifest_fail(tmp_path: Path) -> None:
    store, manifest = _published_replica(tmp_path)
    sidecar_key = manifest["files"]["rules.yaml"]["revision_key"]
    store.delete_key(sidecar_key)
    assert _verify(store)["failures"] == [f"missing:{sidecar_key}"]
    assert verifier.verify_user(store, "9402", now=datetime.now(timezone.utc))["failures"] == ["no_manifest"]


def test_read_only_restore_refuses_any_replica_other_than_a_minted_desk_session(tmp_path: Path, monkeypatch) -> None:
    """`restore --read-only` must fail closed whenever a writable replica is named, even beside `--s3-bucket`."""

    def _no_sts(*_args, **_kwargs):
        raise AssertionError("a refused read-only restore must not mint credentials")

    monkeypatch.setattr(ds, "mint_desk_session_credentials", _no_sts)
    base = ["restore", "--read-only", "--user-dir", str(tmp_path / "u"), "--storage-id", SID]
    for extra in (
        ["--s3-bucket", "b", "--local-replica-dir", str(tmp_path / "replica")],
        ["--s3-bucket", "b", "--replica", f"file://{tmp_path / 'replica'}"],
        ["--local-replica-dir", str(tmp_path / "replica")],
    ):
        with pytest.raises(SystemExit, match="--read-only needs --s3-bucket alone"):
            ds._build_replica_store(ds._parse_args(base + extra))
