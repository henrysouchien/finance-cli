"""Writer-lease tests for `infra/user_runtime/cashnerd_desk_sync.py` (`claim_writer` / `heartbeat_writer` / `release_writer`).

The S3 half runs only when asked for by name (`CASHNERD_TEST_REAL_DESK_BUCKET=1`, with working AWS credentials);
it uses a throw-away `users/synth-img-<uuid8>/` prefix in the real desk bucket and purges every version and
delete marker. A default pytest run touches no AWS service, at collection or later.
"""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from finance_cli.tests.test_cashnerd_desk_sync import _seed_test_db
from infra.user_runtime.cashnerd_desk_sync import (
    DEFAULT_DESK_BUCKET,
    LiveElsewhereError,
    LocalReplicaStore,
    RestoreVerificationError,
    S3ReplicaStore,
    StaleGenerationFenceError,
    claim_writer,
    flush_verify_restore,
    heartbeat_writer,
    read_replica_manifest,
    read_writer,
    release_writer,
    restore_from_replica,
)


# The S3 half claims a lease and flushes a synthetic ledger in the REAL desk bucket, then purges it. A plain pytest
# run never does that and never calls AWS at collection: it runs only when the caller asks for it by name.
_REAL_BUCKET_ENV = "CASHNERD_TEST_REAL_DESK_BUCKET"
_REAL_BUCKET_OPT_IN = os.environ.get(_REAL_BUCKET_ENV) == "1"


def _seed_replica(tmp_path: Path, store, sid: str) -> tuple[Path, sqlite3.Connection]:
    """Seed workspace A and publish the generation-1 baseline manifest."""
    user_dir = tmp_path / "user_a"
    conn = _seed_test_db(user_dir, sid)
    res = flush_verify_restore(
        user_dir=user_dir, storage_id=sid, generation=1, replica_store=store, snapshot=True
    )
    assert res["status"] == "success" and res["durable"] is True
    manifest, _ = read_replica_manifest(store, sid)
    assert manifest is not None and manifest["generation"] == 1
    return user_dir, conn


def _insert_and_flush(conn: sqlite3.Connection, user_dir: Path, store, sid: str, generation: int, row_id: int) -> dict:
    conn.execute("INSERT INTO flags (id, flag, note) VALUES (?, 1, ?)", (row_id, f"row{row_id}"))
    return flush_verify_restore(
        user_dir=user_dir, storage_id=sid, generation=generation, replica_store=store
    )


def _lease_scenario(tmp_path: Path, store, sid: str) -> None:
    user_dir_a, conn_a = _seed_replica(tmp_path, store, sid)
    t0 = datetime.now(timezone.utc)

    # Claim on a fresh manifest (generation 1) -> generation 2, writer.json written.
    claim_a = claim_writer(
        replica_store=store, storage_id=sid, kind="hosted", holder_id="hosted-a", ttl_seconds=90, now=t0
    )
    assert claim_a["generation"] == 2
    writer, _ = read_writer(store, sid)
    assert writer is not None
    assert writer["kind"] == "hosted" and writer["holder_id"] == "hosted-a" and writer["generation"] == 2
    manifest, manifest_etag = read_replica_manifest(store, sid)
    assert manifest["generation"] == 2 and "writer" not in manifest
    assert claim_a["manifest_etag"] == manifest_etag

    # Another holder before expiry is refused and the error names kind and seconds.
    with pytest.raises(LiveElsewhereError) as live:
        claim_writer(
            replica_store=store,
            storage_id=sid,
            kind="local",
            holder_id="local-b",
            ttl_seconds=90,
            now=t0 + timedelta(seconds=30),
        )
    assert live.value.holder_kind == "hosted"
    assert live.value.holder_id == "hosted-a"
    assert live.value.expires_in_seconds == 60
    assert "hosted" in str(live.value) and "60" in str(live.value)
    assert read_replica_manifest(store, sid)[0]["generation"] == 2

    # Same holder re-claim renews without bumping.
    again = claim_writer(
        replica_store=store,
        storage_id=sid,
        kind="hosted",
        holder_id="hosted-a",
        ttl_seconds=90,
        now=t0 + timedelta(seconds=10),
    )
    assert again["generation"] == 2
    assert read_replica_manifest(store, sid)[1] == manifest_etag

    # Heartbeat renews lease_expires_at; wrong holder / generation is fenced.
    hb = heartbeat_writer(
        replica_store=store,
        storage_id=sid,
        holder_id="hosted-a",
        generation=2,
        ttl_seconds=90,
        now=t0 + timedelta(seconds=40),
    )
    expected_expiry = (t0 + timedelta(seconds=130)).isoformat()
    assert hb["writer"]["lease_expires_at"] == expected_expiry
    assert read_writer(store, sid)[0]["lease_expires_at"] == expected_expiry
    with pytest.raises(StaleGenerationFenceError):
        heartbeat_writer(replica_store=store, storage_id=sid, holder_id="hosted-x", generation=2, now=t0)
    with pytest.raises(StaleGenerationFenceError):
        heartbeat_writer(replica_store=store, storage_id=sid, holder_id="hosted-a", generation=1, now=t0)

    # Holder A flushes durably under generation 2.
    res = _insert_and_flush(conn_a, user_dir_a, store, sid, 2, 2)
    assert res["status"] == "success" and res["durable"] is True and res["generation"] == 2

    # Expired lease takeover bumps generation and fences A.
    claim_b = claim_writer(
        replica_store=store,
        storage_id=sid,
        kind="local",
        holder_id="local-b",
        ttl_seconds=90,
        now=t0 + timedelta(seconds=200),
    )
    assert claim_b["generation"] == 3
    assert read_writer(store, sid)[0]["holder_id"] == "local-b"
    with pytest.raises(StaleGenerationFenceError):
        _insert_and_flush(conn_a, user_dir_a, store, sid, 2, 3)
    with pytest.raises(StaleGenerationFenceError):
        heartbeat_writer(replica_store=store, storage_id=sid, holder_id="hosted-a", generation=2)

    user_dir_b = tmp_path / "user_b"
    restored = restore_from_replica(
        user_dir=user_dir_b, storage_id=sid, generation=3, replica_store=store
    )
    assert restored["status"] == "restored"
    conn_b = sqlite3.connect(str(user_dir_b / "finance.db"), isolation_level=None)
    try:
        conn_b.execute("PRAGMA journal_mode=WAL")
        conn_b.execute("PRAGMA wal_autocheckpoint=0")
        res_b = _insert_and_flush(conn_b, user_dir_b, store, sid, 3, 10)
        assert res_b["status"] == "success" and res_b["durable"] is True and res_b["generation"] == 3
    finally:
        conn_b.close()
        conn_a.close()

    # Release writes a tombstone (never a delete); a zombie cannot release, and a later claim bumps again.
    with pytest.raises(StaleGenerationFenceError):
        release_writer(replica_store=store, storage_id=sid, holder_id="hosted-a", generation=2)
    assert read_writer(store, sid)[0]["holder_id"] == "local-b"
    release_writer(replica_store=store, storage_id=sid, holder_id="local-b", generation=3)
    released, _ = read_writer(store, sid)
    assert released["holder_id"] == "local-b" and released["released_at"]
    assert released["lease_expires_at"] == released["released_at"]
    with pytest.raises(StaleGenerationFenceError):
        heartbeat_writer(replica_store=store, storage_id=sid, holder_id="local-b", generation=3)
    claim_c = claim_writer(
        replica_store=store, storage_id=sid, kind="hosted", holder_id="hosted-c", ttl_seconds=90
    )
    assert claim_c["generation"] == 4
    assert read_replica_manifest(store, sid)[0]["generation"] == 4


def _no_manifest_scenario(store, sid: str) -> None:
    with pytest.raises(RestoreVerificationError):
        claim_writer(replica_store=store, storage_id=sid, kind="hosted", holder_id="hosted-a")
    assert store.list_keys(f"users/{sid}/") == []


def test_claim_without_manifest_creates_nothing(tmp_path: Path) -> None:
    store = LocalReplicaStore(tmp_path / "replica")
    _no_manifest_scenario(store, "9901")
    assert read_writer(store, "9901") == (None, None)


def test_claim_on_fresh_manifest_bumps_generation_and_writes_writer(tmp_path: Path) -> None:
    store = LocalReplicaStore(tmp_path / "replica")
    _seed_replica(tmp_path, store, "9901")
    claim = claim_writer(
        replica_store=store, storage_id="9901", kind="hosted", holder_id="hosted-9901-g2-aaaaaaaaaaaa", generation=None
    )
    assert claim["generation"] == 2
    writer, _ = read_writer(store, "9901")
    assert writer["holder_id"] == "hosted-9901-g2-aaaaaaaaaaaa"
    # An explicitly requested higher generation wins over manifest.generation + 1.
    release_writer(
        replica_store=store, storage_id="9901", holder_id="hosted-9901-g2-aaaaaaaaaaaa", generation=2
    )
    claim = claim_writer(
        replica_store=store, storage_id="9901", kind="hosted", holder_id="hosted-9901-g7-bbbbbbbbbbbb", generation=7
    )
    assert claim["generation"] == 7


def test_lease_lifecycle_local_replica(tmp_path: Path) -> None:
    store = LocalReplicaStore(tmp_path / "replica")
    _lease_scenario(tmp_path, store, "9901")


def _seeded_local_replica(tmp_path: Path, sid: str = "9901") -> LocalReplicaStore:
    store = LocalReplicaStore(tmp_path / "replica")
    _seed_replica(tmp_path, store, sid)[1].close()
    return store


def test_zombie_release_cannot_clobber_new_holder(tmp_path: Path) -> None:
    sid = "9901"
    store = _seeded_local_replica(tmp_path, sid)
    t0 = datetime.now(timezone.utc)
    claim_writer(replica_store=store, storage_id=sid, kind="hosted", holder_id="hosted-a", now=t0)
    claim_b = claim_writer(
        replica_store=store,
        storage_id=sid,
        kind="local",
        holder_id="local-b",
        now=t0 + timedelta(seconds=100),
    )
    assert claim_b["generation"] == 3
    with pytest.raises(StaleGenerationFenceError):
        release_writer(
            replica_store=store,
            storage_id=sid,
            holder_id="hosted-a",
            generation=2,
            now=t0 + timedelta(seconds=101),
        )
    writer, _ = read_writer(store, sid)
    assert writer["holder_id"] == "local-b" and writer["generation"] == 3
    assert not writer.get("released_at")
    heartbeat_writer(
        replica_store=store,
        storage_id=sid,
        holder_id="local-b",
        generation=3,
        now=t0 + timedelta(seconds=102),
    )
    with pytest.raises(LiveElsewhereError):
        claim_writer(
            replica_store=store,
            storage_id=sid,
            kind="hosted",
            holder_id="hosted-c",
            now=t0 + timedelta(seconds=103),
        )
    assert read_replica_manifest(store, sid)[0]["generation"] == 3


def test_release_racing_a_takeover_loses_atomically(tmp_path: Path) -> None:
    """B takes over between A's ownership check and A's tombstone put: A's If-Match put must lose."""
    sid = "9901"
    base = _seeded_local_replica(tmp_path, sid)
    t0 = datetime.now(timezone.utc)
    claim_writer(replica_store=base, storage_id=sid, kind="hosted", holder_id="hosted-a", now=t0)
    armed = {"on": True}

    def _takeover_inside_release(op: str, key: str) -> None:
        if armed["on"] and op == "put_object" and key.endswith("/writer.json"):
            armed["on"] = False
            claim_writer(
                replica_store=base,
                storage_id=sid,
                kind="local",
                holder_id="local-b",
                now=t0 + timedelta(seconds=100),
            )

    racing = LocalReplicaStore(base.replica_root, fault_injector=_takeover_inside_release)
    with pytest.raises(StaleGenerationFenceError):
        release_writer(
            replica_store=racing,
            storage_id=sid,
            holder_id="hosted-a",
            generation=2,
            now=t0 + timedelta(seconds=100),
        )
    writer, _ = read_writer(base, sid)
    assert writer["holder_id"] == "local-b" and not writer.get("released_at")
    assert read_replica_manifest(base, sid)[0]["generation"] == 3


def test_release_tombstone_frees_lease_and_next_claim_bumps(tmp_path: Path) -> None:
    sid = "9901"
    store = _seeded_local_replica(tmp_path, sid)
    t0 = datetime.now(timezone.utc)
    claim_writer(replica_store=store, storage_id=sid, kind="hosted", holder_id="hosted-a", now=t0)
    t1 = t0 + timedelta(seconds=10)
    assert release_writer(
        replica_store=store, storage_id=sid, holder_id="hosted-a", generation=2, now=t1
    ) is None
    writer, _ = read_writer(store, sid)
    assert writer["holder_id"] == "hosted-a" and writer["kind"] == "hosted" and writer["generation"] == 2
    assert writer["released_at"] == t1.isoformat() and writer["lease_expires_at"] == t1.isoformat()
    assert writer["heartbeat_at"] == t0.isoformat()
    with pytest.raises(StaleGenerationFenceError):  # already released
        release_writer(replica_store=store, storage_id=sid, holder_id="hosted-a", generation=2, now=t1)
    claim_b = claim_writer(
        replica_store=store,
        storage_id=sid,
        kind="local",
        holder_id="local-b",
        now=t1,
    )
    assert claim_b["generation"] == 3
    assert read_replica_manifest(store, sid)[0]["generation"] == 3
    assert read_writer(store, sid)[0]["holder_id"] == "local-b"
    # A released holder re-claiming is a fresh claim (generation bump), not a renewal.
    release_writer(replica_store=store, storage_id=sid, holder_id="local-b", generation=3, now=t1)
    again = claim_writer(
        replica_store=store, storage_id=sid, kind="local", holder_id="local-b", now=t1
    )
    assert again["generation"] == 4


def test_losing_contender_never_bumps_generation(tmp_path: Path) -> None:
    sid = "9901"
    base = _seeded_local_replica(tmp_path, sid)
    armed = {"on": True}

    def _winner_writes_first(op: str, key: str) -> None:
        if armed["on"] and op == "put_object" and key.endswith("/writer.json"):
            armed["on"] = False
            claim_writer(replica_store=base, storage_id=sid, kind="hosted", holder_id="hosted-a")

    contender = LocalReplicaStore(base.replica_root, fault_injector=_winner_writes_first)
    with pytest.raises(LiveElsewhereError) as live:
        claim_writer(replica_store=contender, storage_id=sid, kind="local", holder_id="local-b")
    assert live.value.holder_kind == "hosted" and live.value.holder_id == "hosted-a"
    assert read_replica_manifest(base, sid)[0]["generation"] == 2  # bumped exactly once, by the winner
    writer, _ = read_writer(base, sid)
    assert writer["holder_id"] == "hosted-a" and writer["generation"] == 2


def test_manifest_put_conflict_retries_from_newer_manifest(tmp_path: Path) -> None:
    sid = "9901"
    base = _seeded_local_replica(tmp_path, sid)
    armed = {"on": True}
    manifest_key = f"users/{sid}/manifest.json"

    def _publish_newer_manifest(op: str, key: str) -> None:
        if armed["on"] and op == "put_object" and key == manifest_key:
            armed["on"] = False
            manifest, etag = read_replica_manifest(base, sid)
            newer = {**manifest, "generation": 5, "revision": int(manifest["revision"]) + 1}
            base.put_object_bytes(
                manifest_key,
                json.dumps(newer, indent=2, sort_keys=True).encode("utf-8") + b"\n",
                if_match_etag=etag,
            )

    claimer = LocalReplicaStore(base.replica_root, fault_injector=_publish_newer_manifest)
    claim = claim_writer(replica_store=claimer, storage_id=sid, kind="hosted", holder_id="hosted-a")
    assert claim["generation"] == 6  # newer manifest generation 5 + 1
    manifest, manifest_etag = read_replica_manifest(base, sid)
    assert manifest["generation"] == 6 and manifest["revision"] == 2
    assert claim["manifest_etag"] == manifest_etag
    writer, _ = read_writer(base, sid)
    assert writer["holder_id"] == "hosted-a" and writer["generation"] == 6


def _purge_prefix(client, bucket: str, prefix: str) -> None:
    to_delete: list[dict[str, str]] = []
    for page in client.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
        for item in (page.get("Versions") or []) + (page.get("DeleteMarkers") or []):
            to_delete.append({"Key": item["Key"], "VersionId": item["VersionId"]})
    for start in range(0, len(to_delete), 1000):
        resp = client.delete_objects(
            Bucket=bucket, Delete={"Objects": to_delete[start : start + 1000], "Quiet": True}
        )
        assert not resp.get("Errors"), resp.get("Errors")
    remaining = client.list_object_versions(Bucket=bucket, Prefix=prefix)
    assert not remaining.get("Versions") and not remaining.get("DeleteMarkers")


@pytest.mark.skipif(not _REAL_BUCKET_OPT_IN, reason=f"writes to the real desk bucket: set {_REAL_BUCKET_ENV}=1 to run")
def test_lease_lifecycle_real_s3_replica(tmp_path: Path) -> None:
    store = S3ReplicaStore(bucket=DEFAULT_DESK_BUCKET)
    sid = f"synth-img-{uuid.uuid4().hex[:8]}"
    empty_sid = f"synth-img-{uuid.uuid4().hex[:8]}"
    try:
        _no_manifest_scenario(store, empty_sid)
        _lease_scenario(tmp_path, store, sid)
    finally:
        for prefix in (f"users/{sid}/", f"users/{empty_sid}/"):
            _purge_prefix(store.client, DEFAULT_DESK_BUCKET, prefix)
