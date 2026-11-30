"""Unit and regression tests for `infra/user_runtime/cashnerd_desk_sync.py` incremental Tier-2 WAL/page-delta sync."""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from concurrent.futures import Future, ThreadPoolExecutor
import threading

import pytest

from infra.user_runtime.cashnerd_desk_sync import (
    FileDesk,
    LocalReplicaStore,
    StaleGenerationFenceError,
    _collect_user_workspace_files,
    claim_writer,
    flush_verify_restore,
    main as desk_sync_main,
    read_replica_manifest,
    read_writer,
    restore_from_replica,
)


def _seed_test_db(user_dir: Path, storage_id: str = "9001") -> sqlite3.Connection:
    user_dir.mkdir(parents=True, exist_ok=True)
    db_path = user_dir / "finance.db"
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    conn.execute("PRAGMA page_size=4096")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA wal_autocheckpoint=0")
    conn.execute("CREATE TABLE tenant_marker (singleton INTEGER PRIMARY KEY, user_id TEXT NOT NULL)")
    conn.execute("INSERT INTO tenant_marker (singleton, user_id) VALUES (1, ?)", (storage_id,))
    conn.execute("CREATE TABLE flags (id INTEGER PRIMARY KEY, flag INTEGER NOT NULL, note TEXT)")
    conn.execute("INSERT INTO flags (id, flag, note) VALUES (1, 0, 'initial')")
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    return conn


def test_fast_path_then_revert_and_checkpoint_restores_reverted_value(tmp_path: Path) -> None:
    """Regression for P1-1 (a0bb40fa4745): fast-path r2 (flag=1) -> revert flag=0 + PASSIVE checkpoint -> slow-path r3 -> restore must yield flag=0."""
    user_dir = tmp_path / "user"
    replica_store = LocalReplicaStore(tmp_path / "replica")
    conn = _seed_test_db(user_dir, "9001")
    try:
        # r1: baseline flush (flag=0)
        r1 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r1["status"] == "success" and r1["flush_mode"] == "baseline"

        # r2: fast-path WAL flush setting flag=1
        conn.execute("BEGIN")
        conn.execute("UPDATE flags SET flag = 1 WHERE id = 1")
        conn.execute("COMMIT")
        r2 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r2["status"] == "success" and r2["flush_mode"] == "incremental_delta"

        # r3: revert flag=0, run PASSIVE checkpoint (simulating Litestream checkpoint), then flush
        conn.execute("BEGIN")
        conn.execute("UPDATE flags SET flag = 0 WHERE id = 1")
        conn.execute("COMMIT")
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        r3 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r3["status"] == "success" and r3["flush_mode"] == "incremental_delta"
    finally:
        conn.close()

    restored_dir = tmp_path / "restored"
    rest = restore_from_replica(
        user_dir=restored_dir, storage_id="9001", generation=1, replica_store=replica_store
    )
    assert rest["status"] == "restored" and rest["restored_revision"] == 3
    with sqlite3.connect(str(restored_dir / "finance.db")) as rconn:
        flag_val = rconn.execute("SELECT flag FROM flags WHERE id = 1").fetchone()[0]
        integ = rconn.execute("PRAGMA integrity_check").fetchone()[0]
        quick = rconn.execute("PRAGMA quick_check").fetchone()[0]
        tenant = rconn.execute("SELECT user_id FROM tenant_marker WHERE singleton=1").fetchone()[0]
    assert integ == "ok"
    assert quick == "ok" and tenant == "9001"
    assert flag_val == 0


def test_crash_between_manifest_publish_and_state_file_write_does_not_corrupt_replica(
    tmp_path: Path,
) -> None:
    """Regression for P1-2 (a0bb40fa4745): stale .desk_sync_state.json after a crash never overwrites r3's delta in S3/replica."""
    user_dir = tmp_path / "user"
    replica_store = LocalReplicaStore(tmp_path / "replica")
    conn = _seed_test_db(user_dir, "9001")
    try:
        r1 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r1["status"] == "success" and r1["revision"] == 1

        conn.execute("BEGIN")
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (2, 10, 'r2')")
        conn.execute("COMMIT")
        r2 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r2["status"] == "success" and r2["revision"] == 2
        state_r2 = (user_dir / ".desk_sync_state.json").read_bytes()
        pages_r2 = (user_dir / ".desk_sync_pages.bin").read_bytes()

        conn.execute("BEGIN")
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (3, 20, 'r3')")
        conn.execute("COMMIT")
        r3 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r3["status"] == "success" and r3["revision"] == 3

        # Simulate worker crash right after publishing r3 manifest but before updating local state files
        (user_dir / ".desk_sync_state.json").write_bytes(state_r2)
        (user_dir / ".desk_sync_pages.bin").write_bytes(pages_r2)

        conn.execute("BEGIN")
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (4, 30, 'r4')")
        conn.execute("COMMIT")
        r4 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=replica_store
        )
        assert r4["status"] == "success" and r4["durable"] is True and r4["revision"] == 4
    finally:
        conn.close()

    restored_dir = tmp_path / "restored"
    rest = restore_from_replica(
        user_dir=restored_dir, storage_id="9001", generation=1, replica_store=replica_store
    )
    assert rest["status"] == "restored" and rest["restored_revision"] == 4
    with sqlite3.connect(str(restored_dir / "finance.db")) as rconn:
        notes = [r[0] for r in rconn.execute("SELECT note FROM flags ORDER BY id").fetchall()]
        integ = rconn.execute("PRAGMA integrity_check").fetchone()[0]
    assert integ == "ok"
    assert notes == ["initial", "r2", "r3", "r4"]
    shutil.rmtree(restored_dir)



def test_pack_unpack_page_delta_and_corrupt_delta_rejection() -> None:
    import pytest
    from infra.user_runtime.cashnerd_desk_sync import (
        RestoreVerificationError,
        _pack_page_delta,
        _unpack_page_delta,
    )

    p1 = b"SQLite format 3\x00" + b"\x10\x00" + b"\x00" * (4096 - 18)
    p5 = b"X" * 4096
    blob = _pack_page_delta(4096, 10, {1: p1, 5: p5})
    ps, db_pages, unpacked = _unpack_page_delta(blob)
    assert ps == 4096 and db_pages == 10 and unpacked == {1: p1, 5: p5}

    with pytest.raises(RestoreVerificationError, match="header magic"):
        _unpack_page_delta(b"BADMAGIC" + blob[8:])
    with pytest.raises(RestoreVerificationError, match="corrupt"):
        _unpack_page_delta(blob[:-5] + b"12345")


def test_corrupt_replica_delta_refuses_durable_and_preserves_manifest(tmp_path: Path) -> None:
    user_dir = tmp_path / "user"
    conn = _seed_test_db(user_dir, "9001")
    try:
        base_store = LocalReplicaStore(tmp_path / "replica")
        r1 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=base_store
        )
        assert r1["status"] == "success" and r1["revision"] == 1
        manifest_before = base_store.get_object_bytes("users/9001/manifest.json")
        assert (user_dir / ".desk_sync_pages.bin").is_file()
        assert (user_dir / ".desk_sync_state.json").is_file()

        conn.execute("BEGIN")
        conn.execute("UPDATE flags SET flag = 99 WHERE id = 1")
        conn.execute("COMMIT")

        def _corrupt_on_get(op: str, key: str) -> None:
            if op == "get_object" and key.endswith(".delta"):
                obj_path = base_store._object_path(key)
                raw = obj_path.read_bytes()
                obj_path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))

        faulty_store = LocalReplicaStore(tmp_path / "replica", fault_injector=_corrupt_on_get)
        r2 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=faulty_store
        )
        assert r2["status"] == "computed_but_not_durable"
        assert r2["durable"] is False
        assert "downloaded delta SHA-256 mismatch" in r2["reason"]
        assert base_store.get_object_bytes("users/9001/manifest.json") == manifest_before
        assert not (user_dir / ".desk_sync_pages.bin").exists()
        assert not (user_dir / ".desk_sync_state.json").exists()
    finally:
        conn.close()

    restored_dir = tmp_path / "restored"
    rest = restore_from_replica(
        user_dir=restored_dir, storage_id="9001", generation=1, replica_store=base_store
    )
    assert rest["restored_revision"] == 1
    with sqlite3.connect(str(restored_dir / "finance.db")) as rconn:
        assert rconn.execute("SELECT flag FROM flags WHERE id = 1").fetchone()[0] == 0


@pytest.fixture
def incremental_desk(tmp_path: Path):
    user_dir = tmp_path / "user"
    conn = _seed_test_db(user_dir)
    (user_dir / "rules.yaml").write_text("rules: old\n")
    (user_dir / "sessions").mkdir()
    (user_dir / "sessions" / "unchanged.json").write_text("{}\n")
    store = LocalReplicaStore(tmp_path / "replica")
    try:
        baseline = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
        )
        assert baseline["durable"] and baseline["revision"] == 1
        conn.execute("UPDATE flags SET flag=99, note='advanced image' WHERE id=1")
        (user_dir / "rules.yaml").write_text("rules: changed\n")
        yield user_dir, store, conn
    finally:
        conn.close()


def _assert_refused_incremental(user_dir, store, before, result):
    assert result["status"] == "computed_but_not_durable"
    assert result["durable"] is False
    assert result["verified_restorable"] is False
    assert store.get_object_bytes("users/9001/manifest.json") == before
    assert not (user_dir / ".desk_sync_pages.bin").exists()
    assert not (user_dir / ".desk_sync_state.json").exists()


def test_incremental_changed_sidecar_is_uploaded_and_download_verified_before_publish(
    incremental_desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir, store, _ = incremental_desk
    before, before_etag = read_replica_manifest(store, "9001")
    operations = []
    verified = []
    original_verify = desk_module._verify_tenant_marker_fast

    def verify(*args, **kwargs):
        result = original_verify(*args, **kwargs)
        assert result["quick_check"] == "ok" and result["tenant_marker"] == "9001"
        verified.append(result)
        operations.append(("verified", "finance.db"))
        return result

    def record(op, key):
        if op == "put_object" and key == "users/9001/manifest.json":
            assert verified
        operations.append((op, key))

    monkeypatch.setattr(desk_module, "_verify_tenant_marker_fast", verify)
    store.fault_injector = record
    result = flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
    )
    assert result["durable"] and result["flush_mode"] == "incremental_delta"
    manifest, _ = read_replica_manifest(store, "9001")
    assert manifest["parent_etag"] == before_etag
    sidecar_key = manifest["files"]["rules.yaml"]["revision_key"]
    delta_key = manifest["wal_deltas"][-1]["revision_key"]
    publish = operations.index(("put_object", "users/9001/manifest.json"))
    for key in (delta_key, sidecar_key):
        assert operations.index(("put_object", key)) < operations.index(("get_object", key)) < publish
    assert operations.index(("put_object", sidecar_key)) < operations.index(
        ("put_object", "users/9001/current/rules.yaml")
    ) < operations.index(("get_object", sidecar_key))
    assert operations.index(("verified", "finance.db")) < publish
    raw, _ = store.get_object_bytes(sidecar_key)
    assert raw == b"rules: changed\n"
    assert manifest["files"]["rules.yaml"]["sha256"] == hashlib.sha256(raw).hexdigest()
    assert store.get_object_bytes("users/9001/current/rules.yaml")[0] == raw
    assert manifest["files"]["sessions/unchanged.json"] == before["files"]["sessions/unchanged.json"]
    assert not any(
        op == "put_object" and key.endswith("sessions/unchanged.json") for op, key in operations
    )


def test_incremental_changed_sidecar_corruption_refuses_publish(incremental_desk) -> None:
    user_dir, store, _ = incremental_desk
    before = store.get_object_bytes("users/9001/manifest.json")

    def corrupt(op, key):
        if op == "get_object" and "/revisions/g1-r2/" in key and key.endswith("/rules.yaml"):
            raw = store._object_path(key).read_bytes()
            store._object_path(key).write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))

    store.fault_injector = corrupt
    result = flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
    )
    assert "sidecar SHA-256 mismatch" in result["reason"]
    _assert_refused_incremental(user_dir, store, before, result)


@pytest.mark.parametrize("failure", ["quick_check", "tenant_marker"])
def test_incremental_advanced_image_verification_failure_refuses_publish(
    incremental_desk, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir, store, _ = incremental_desk
    before = store.get_object_bytes("users/9001/manifest.json")
    apply_delta = desk_module._apply_page_delta_in_place
    checked = []
    connect = sqlite3.connect

    def damage_advanced_image(path, delta):
        result = apply_delta(path, delta)
        with connect(path) as conn:
            assert conn.execute("SELECT flag FROM flags WHERE id=1").fetchone()[0] == 99
            if failure == "tenant_marker":
                conn.execute("UPDATE tenant_marker SET user_id='9002' WHERE singleton=1")
            else:
                root_page = conn.execute(
                    "SELECT rootpage FROM sqlite_master WHERE name='flags'"
                ).fetchone()[0]
        if failure == "quick_check":
            with path.open("r+b") as image:
                image.seek((root_page - 1) * 4096)
                image.write(b"\xff")  # Invalid b-tree page type; real quick_check must reject it.
        return result

    def traced_connect(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(checked.append)
        return conn

    monkeypatch.setattr(desk_module, "_apply_page_delta_in_place", damage_advanced_image)
    monkeypatch.setattr(desk_module.sqlite3, "connect", traced_connect)
    result = flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
    )
    assert "PRAGMA quick_check" in checked
    assert ("malformed" if failure == "quick_check" else "tenant marker mismatch") in result["reason"]
    _assert_refused_incremental(user_dir, store, before, result)


def test_incremental_preflight_overlaps_local_delta_build(
    incremental_desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir, store, _ = incremental_desk
    preflight_entered = threading.Event()
    build_entered = threading.Event()
    preflight_complete = threading.Event()
    pack = desk_module._pack_page_delta
    get = store.get_object_bytes
    caller = threading.get_ident()
    preflight_threads = []

    def get_manifest(key, **kwargs):
        if key == "users/9001/manifest.json":
            preflight_threads.append(threading.get_ident())
            preflight_entered.set()
            assert build_entered.wait(10), "preflight blocked local delta construction"
            result = get(key, **kwargs)
            preflight_complete.set()
            return result
        return get(key, **kwargs)

    def pack_delta(*args, **kwargs):
        assert threading.get_ident() == caller
        assert preflight_entered.wait(10), "local build ran without starting remote preflight"
        build_entered.set()
        assert preflight_complete.wait(10), "preflight did not progress during local build"
        return pack(*args, **kwargs)

    monkeypatch.setattr(store, "get_object_bytes", get_manifest)
    monkeypatch.setattr(desk_module, "_pack_page_delta", pack_delta)
    result = flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
    )
    assert result["durable"], result
    assert preflight_threads and all(ident != caller for ident in preflight_threads)


def test_incremental_remote_chain_overlaps_local_verification(
    incremental_desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir, store, _ = incremental_desk
    verify_entered = threading.Event()
    sidecar_downloaded = threading.Event()
    get = store.get_object_bytes
    verify = desk_module._verify_tenant_marker_fast
    caller = threading.get_ident()
    remote_threads = []
    connect = sqlite3.connect
    overlap_observed = []

    def trace(statement):
        if statement == "PRAGMA quick_check":
            verify_entered.set()
            overlap_observed.append(sidecar_downloaded.wait(10))

    def traced_connect(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(trace)
        return conn

    def download(key, **kwargs):
        if key.endswith(".delta"):
            remote_threads.append(threading.get_ident())
            assert verify_entered.wait(10), "delta GET serialized ahead of local verification"
        result = get(key, **kwargs)
        if "/revisions/g1-r2/" in key and key.endswith("/rules.yaml"):
            remote_threads.append(threading.get_ident())
            sidecar_downloaded.set()
        return result

    def verify_image(path, sid, **kwargs):
        assert threading.get_ident() == caller
        with sqlite3.connect(path) as conn:
            assert conn.execute("SELECT flag FROM flags WHERE id=1").fetchone()[0] == 99
        return verify(path, sid, **kwargs)

    monkeypatch.setattr(store, "get_object_bytes", download)
    monkeypatch.setattr(desk_module.sqlite3, "connect", traced_connect)
    monkeypatch.setattr(desk_module, "_verify_tenant_marker_fast", verify_image)
    result = flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
    )
    assert result["durable"], result
    assert overlap_observed == [True], "remote chain did not overlap the real quick_check"
    assert len(remote_threads) == 2 and all(ident != caller for ident in remote_threads)


@pytest.mark.parametrize("blocked", ["quick_check", "delta_get", "sidecar_get"])
def test_incremental_publish_waits_for_both_verification_branches(
    incremental_desk, monkeypatch: pytest.MonkeyPatch, blocked: str
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir, store, _ = incremental_desk
    before = store.get_object_bytes("users/9001/manifest.json")
    entered = threading.Event()
    release = threading.Event()
    local_done = threading.Event()
    remote_done = threading.Event()
    get = store.get_object_bytes
    verify = desk_module._verify_tenant_marker_fast
    put = store.put_object_bytes
    published = []

    def block():
        entered.set()
        assert release.wait(10), "test did not release verification branch"

    def download(key, **kwargs):
        delta = key.endswith(".delta")
        sidecar = "/revisions/g1-r2/" in key and key.endswith("/rules.yaml")
        if (blocked == "delta_get" and delta) or (blocked == "sidecar_get" and sidecar):
            block()
        result = get(key, **kwargs)
        if sidecar:
            remote_done.set()
        return result

    def verify_image(*args, **kwargs):
        if blocked == "quick_check":
            block()
        result = verify(*args, **kwargs)
        local_done.set()
        return result

    def publish(key, data, **kwargs):
        if key == "users/9001/manifest.json":
            assert local_done.is_set() and remote_done.is_set()
            published.append(key)
        return put(key, data, **kwargs)

    monkeypatch.setattr(store, "get_object_bytes", download)
    monkeypatch.setattr(store, "put_object_bytes", publish)
    monkeypatch.setattr(desk_module, "_verify_tenant_marker_fast", verify_image)
    with ThreadPoolExecutor(max_workers=1) as caller:
        result = caller.submit(
            flush_verify_restore,
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=store,
        )
        try:
            assert entered.wait(10), "verification branch was not reached"
            other_done = remote_done if blocked == "quick_check" else local_done
            assert other_done.wait(10), "independent verification branch could not finish"
            assert not result.done()
            assert published == []
            assert get("users/9001/manifest.json") == before
        finally:
            release.set()
        assert result.result(timeout=10)["durable"]
    assert published == ["users/9001/manifest.json"]


def test_incremental_local_failure_joins_remote_worker_before_return(
    incremental_desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir, store, _ = incremental_desk
    before = store.get_object_bytes("users/9001/manifest.json")
    remote_entered = threading.Event()
    release_remote = threading.Event()
    remote_done = threading.Event()
    local_failed = threading.Event()
    join_or_return = threading.Event()
    joining = threading.Event()
    returned = threading.Event()
    caller_ident = []
    get = store.get_object_bytes
    put = store.put_object_bytes
    future_result = Future.result
    thread_join = threading.Thread.join
    uploads = []

    def observe_join():
        if (
            caller_ident
            and threading.get_ident() == caller_ident[0]
            and local_failed.is_set()
            and not remote_done.is_set()
        ):
            joining.set()
            join_or_return.set()

    def wait_future(self, *args, **kwargs):
        observe_join()
        return future_result(self, *args, **kwargs)

    def join_thread(self, *args, **kwargs):
        observe_join()
        return thread_join(self, *args, **kwargs)

    def download(key, **kwargs):
        if key.endswith(".delta"):
            remote_entered.set()
            assert release_remote.wait(10), "test did not release remote worker"
        result = get(key, **kwargs)
        if "/revisions/g1-r2/" in key and key.endswith("/rules.yaml"):
            remote_done.set()
        return result

    def upload(key, data, **kwargs):
        assert not returned.is_set(), "remote upload escaped flush lifetime"
        assert key != "users/9001/manifest.json", "local failure published a manifest"
        uploads.append(key)
        return put(key, data, **kwargs)

    def fail_local_verify(*args, **kwargs):
        assert remote_entered.wait(10), "remote chain did not run alongside local verification"
        local_failed.set()
        raise desk_module.RestoreVerificationError("injected advanced-image quick_check failure")

    def flush():
        caller_ident.append(threading.get_ident())
        try:
            return flush_verify_restore(
                user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
            )
        finally:
            returned.set()
            join_or_return.set()

    monkeypatch.setattr(Future, "result", wait_future)
    monkeypatch.setattr(threading.Thread, "join", join_thread)
    monkeypatch.setattr(store, "get_object_bytes", download)
    monkeypatch.setattr(store, "put_object_bytes", upload)
    monkeypatch.setattr(desk_module, "_verify_tenant_marker_fast", fail_local_verify)
    with ThreadPoolExecutor(max_workers=1) as caller:
        result = caller.submit(flush)
        try:
            assert join_or_return.wait(10), "flush neither joined its worker nor returned"
            assert joining.is_set(), "local failure returned without joining remote work"
            assert not returned.is_set()
            assert not result.done()
        finally:
            release_remote.set()
        refused = result.result(timeout=10)
    assert remote_done.is_set()
    assert "injected advanced-image quick_check failure" in refused["reason"]
    _assert_refused_incremental(user_dir, store, before, refused)
    assert returned.is_set()
    assert "users/9001/current/rules.yaml" in uploads


@pytest.mark.parametrize("case", ["unchanged", "changed", "appended", "truncated"])
def test_page_diff_matches_pagewise_reference(case: str) -> None:
    from infra.user_runtime.cashnerd_desk_sync import _SUPERBLOCK_PAGES, _diff_pages_against_snapshot

    page_size = 512
    count = _SUPERBLOCK_PAGES * 2 + 3
    prior = b"".join(bytes([index % 251]) * page_size for index in range(count))
    current = bytearray(prior)
    if case == "changed":
        for page in (0, _SUPERBLOCK_PAGES - 1, _SUPERBLOCK_PAGES, count - 1):
            current[page * page_size + 17] ^= 0xFF
    elif case == "appended":
        current.extend(b"A" * page_size + b"B" * page_size)
    elif case == "truncated":
        del current[-page_size * 4:]
    current = bytes(current)
    expected = {1: current[:page_size]}
    expected.update({
        offset // page_size + 1: current[offset:offset + page_size]
        for offset in range(0, len(current), page_size)
        if current[offset:offset + page_size] != prior[offset:offset + page_size]
    })
    actual = _diff_pages_against_snapshot(current, page_size, prior)
    assert actual == expected
    assert all(type(page) is bytes for page in actual.values())




def test_crash_before_manifest_put_followed_by_checkpoint_preserves_all_rows(
    tmp_path: Path,
) -> None:
    """Regression for P1 (4b7d5a601d72): BaseException/SIGKILL at manifest PUT after pages_file update + PASSIVE checkpoint must not drop row 2 on next flush."""
    import pytest

    user_dir = tmp_path / "user"
    base_store = LocalReplicaStore(tmp_path / "replica")
    conn = _seed_test_db(user_dir, "9001")
    try:
        r1 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=base_store
        )
        assert r1["status"] == "success" and r1["revision"] == 1

        conn.execute("BEGIN")
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (2, 10, 'r2')")
        conn.execute("COMMIT")

        def _kill_at_manifest_put(op: str, key: str) -> None:
            if op == "put_object" and key.endswith("/manifest.json"):
                raise BaseException("simulated SIGKILL before manifest PUT")

        kill_store = LocalReplicaStore(tmp_path / "replica", fault_injector=_kill_at_manifest_put)
        with pytest.raises(BaseException, match="simulated SIGKILL"):
            flush_verify_restore(
                user_dir=user_dir, storage_id="9001", generation=1, replica_store=kill_store
            )

        # Litestream runs a PASSIVE checkpoint before the next flush
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        r2_retry = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=base_store
        )
        assert r2_retry["status"] == "success" and r2_retry["durable"] is True and r2_retry["revision"] == 2
    finally:
        conn.close()

    restored_dir = tmp_path / "restored"
    rest = restore_from_replica(
        user_dir=restored_dir, storage_id="9001", generation=1, replica_store=base_store
    )
    assert rest["status"] == "restored" and rest["restored_revision"] == 2
    assert rest["sqlite_verification"]["integrity_check"] == "ok"
    with sqlite3.connect(str(restored_dir / "finance.db")) as rconn:
        rows = rconn.execute("SELECT id, note FROM flags ORDER BY id").fetchall()
    assert rows == [(1, "initial"), (2, "r2")]


def test_collect_replicated_workspace_set_and_exclusions(tmp_path: Path) -> None:
    user_dir = tmp_path / "user"
    conn = _seed_test_db(user_dir)
    conn.execute("INSERT INTO flags (id, flag, note) VALUES (2, 0, 'wal-only')")  # leaves finance.db-wal behind
    (user_dir / "rules.yaml").write_text("rules: []\n")
    (user_dir / "agent_memory.md").write_text("memory\n")
    (user_dir / "skill_state.json").write_text("{}")
    (user_dir / "institution_names.json").write_text("{}")
    for rel in (
        "uploads/a/statement.pdf",
        "normalizers/bank.yaml",
        "sessions/x.json",
        "gateway/autonomous-approval-decisions.jsonl",
        "gateway/agent-run-schedules.json",
        # exclusions
        "gateway/approvals.sqlite3-wal",
        "gateway/approvals.sqlite3-shm",
        "gateway/tmp/scratch.bin",
        "gateway/logs/gw.log",
        "uploads/litestream/x",
        ".desk_sync_state.json",
        ".unflushed_revision.json",
        "recovery_notice.json",
        ".user.restore_stage_abc/finance.db",
        "litestream/litestream.yml",
        "logs/product.log",
        "tmp/t",
        "other/unlisted.txt",
    ):
        path = user_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
    sidecar_db = sqlite3.connect(str(user_dir / "gateway" / "approvals.sqlite3"))
    sidecar_db.execute("CREATE TABLE t (v TEXT)")
    sidecar_db.commit()
    sidecar_db.close()

    files = _collect_user_workspace_files(user_dir)
    assert set(files) == {
        "finance.db",
        "rules.yaml",
        "agent_memory.md",
        "skill_state.json",
        "institution_names.json",
        "uploads/a/statement.pdf",
        "normalizers/bank.yaml",
        "sessions/x.json",
        "gateway/approvals.sqlite3",
        "gateway/autonomous-approval-decisions.jsonl",
        "gateway/agent-run-schedules.json",
    }
    assert all(isinstance(p, Path) and p.is_file() for p in files.values())
    conn.close()


def test_sqlite_sidecar_is_uploaded_as_consistent_backup_copy(tmp_path: Path) -> None:
    user_dir = tmp_path / "user"
    _seed_test_db(user_dir).close()
    gateway_db = user_dir / "gateway" / "approvals.sqlite3"
    gateway_db.parent.mkdir(parents=True)
    live = sqlite3.connect(str(gateway_db), isolation_level=None)
    live.execute("PRAGMA journal_mode=WAL")
    live.execute("PRAGMA wal_autocheckpoint=0")
    live.execute("CREATE TABLE approvals (id INTEGER PRIMARY KEY, v TEXT)")
    live.execute("INSERT INTO approvals (v) VALUES ('only-in-wal')")
    assert (user_dir / "gateway" / "approvals.sqlite3-wal").stat().st_size > 0

    store = LocalReplicaStore(tmp_path / "replica")
    res = flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )
    assert res["status"] == "success"
    manifest, _ = read_replica_manifest(store, "9001")
    assert "gateway/approvals.sqlite3" in manifest["files"]
    restored_dir = tmp_path / "restored"
    restore_from_replica(user_dir=restored_dir, storage_id="9001", generation=1, replica_store=store)
    with sqlite3.connect(str(restored_dir / "gateway" / "approvals.sqlite3")) as rconn:
        assert rconn.execute("SELECT v FROM approvals").fetchall() == [("only-in-wal",)]
    live.close()


def test_filedesk_uploads_only_changed_sidecars(tmp_path: Path) -> None:
    user_dir = tmp_path / "user"
    _seed_test_db(user_dir).close()
    (user_dir / "rules.yaml").write_text("v1\n")
    (user_dir / "sessions").mkdir()
    (user_dir / "sessions" / "x.json").write_text("{}")
    gateway_db = user_dir / "gateway" / "approvals.sqlite3"
    gateway_db.parent.mkdir()
    live = sqlite3.connect(str(gateway_db), isolation_level=None)
    live.execute("PRAGMA journal_mode=WAL")
    live.execute("CREATE TABLE approvals (id INTEGER PRIMARY KEY, v TEXT)")

    puts: list[str] = []

    def _record(op: str, key: str) -> None:
        if op == "put_object":
            puts.append(key)

    store = LocalReplicaStore(tmp_path / "replica", fault_injector=_record)
    desk = FileDesk(user_dir, "9001", store)
    assert desk.adopt_replica() == 3  # rules.yaml, sessions/x.json, gateway/approvals.sqlite3
    assert desk.sync() == {"uploaded": [], "errors": {}}
    assert puts == []

    (user_dir / "rules.yaml").write_text("v2 changed\n")
    assert desk.sync()["uploaded"] == ["rules.yaml"]
    assert puts == ["users/9001/current/rules.yaml"]
    assert (tmp_path / "replica" / "users/9001/current/rules.yaml").read_text() == "v2 changed\n"
    assert desk.sync()["uploaded"] == []

    live.execute("INSERT INTO approvals (v) VALUES ('granted')")
    assert desk.sync()["uploaded"] == ["gateway/approvals.sqlite3"]
    copy = tmp_path / "copy.sqlite3"
    copy.write_bytes((tmp_path / "replica" / "users/9001/current/gateway/approvals.sqlite3").read_bytes())
    with sqlite3.connect(str(copy)) as cconn:
        assert cconn.execute("SELECT v FROM approvals").fetchall() == [("granted",)]
    assert desk.sync()["uploaded"] == []

    # New file appears and a tracked one vanishes: one clean pass, no exception, finance.db never uploaded.
    (user_dir / "sessions" / "x.json").unlink()
    (user_dir / "uploads").mkdir()
    (user_dir / "uploads" / "new.csv").write_text("a,b\n")
    assert desk.sync() == {"uploaded": ["uploads/new.csv"], "errors": {}}
    assert not any(key.endswith("finance.db") for key in puts)
    assert read_replica_manifest(store, "9001") == (None, None)
    live.close()


def test_cli_generation_fenced_json_exit_for_flush_sync_once_restore(tmp_path: Path, capsys) -> None:
    user_dir = tmp_path / "user"
    _seed_test_db(user_dir, "9001").close()
    replica_dir = tmp_path / "replica"
    store = LocalReplicaStore(replica_dir)
    assert flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["status"] == "success"
    assert claim_writer(
        replica_store=store, storage_id="9001", kind="hosted", holder_id="hosted-9001-g2-aaaaaaaaaaaa"
    )["generation"] == 2
    capsys.readouterr()

    for cmd in ("flush", "sync-once", "restore"):
        rc = desk_sync_main(
            [
                cmd,
                "--user-dir",
                str(user_dir),
                "--storage-id",
                "9001",
                "--generation",
                "1",
                "--replica",
                f"file://{replica_dir}",
            ]
        )
        out = json.loads(capsys.readouterr().out)
        assert rc == 1, cmd
        assert out["status"] == "generation_fenced", cmd
        assert out["durable"] is False and out["generation"] == 1 and "stale generation" in out["reason"]


def test_stale_generation_cache_hit_flush_uploads_no_orphan_revision(tmp_path: Path) -> None:
    user_dir = tmp_path / "user"
    store = LocalReplicaStore(tmp_path / "replica")
    conn = _seed_test_db(user_dir, "9001")
    try:
        assert flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=store, snapshot=True
        )["status"] == "success"
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (2, 1, 'g1-r2')")
        r2 = flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
        )
        assert r2["status"] == "success" and r2["flush_mode"] == "incremental_delta"
        assert (user_dir / ".desk_sync_state.json").is_file()  # next flush is a cache hit

        assert claim_writer(
            replica_store=store, storage_id="9001", kind="hosted", holder_id="hosted-9001-g2-aaaaaaaaaaaa"
        )["generation"] == 2
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (3, 1, 'zombie')")
        before = set(store.list_keys("users/9001/revisions/"))
        attempted_puts = []
        store.fault_injector = lambda op, key: attempted_puts.append(key) if op == "put_object" else None

        with pytest.raises(StaleGenerationFenceError, match="stale generation 1 fenced"):
            flush_verify_restore(
                user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
            )
        assert set(store.list_keys("users/9001/revisions/")) == before
        assert attempted_puts == []
        assert not (user_dir / ".desk_sync_pages.bin").exists()
        assert not (user_dir / ".desk_sync_state.json").exists()
    finally:
        conn.close()


def test_stale_generation_is_reported_when_local_delta_build_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pre-flight GET overlaps the local build; a failed build must still surface the fence."""
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    user_dir = tmp_path / "user"
    store = LocalReplicaStore(tmp_path / "replica")
    conn = _seed_test_db(user_dir, "9001")
    try:
        assert flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=store, snapshot=True
        )["status"] == "success"
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (2, 1, 'g1-r2')")
        assert flush_verify_restore(
            user_dir=user_dir, storage_id="9001", generation=1, replica_store=store
        )["status"] == "success"
        assert claim_writer(
            replica_store=store, storage_id="9001", kind="hosted", holder_id="hosted-9001-g2-bbbbbbbbbbbb"
        )["generation"] == 2
        conn.execute("INSERT INTO flags (id, flag, note) VALUES (3, 1, 'zombie')")

        def broken_pack(*args, **kwargs):
            raise OSError("local delta build failed")

        monkeypatch.setattr(desk_module, "_pack_page_delta", broken_pack)
        with pytest.raises(StaleGenerationFenceError, match="stale generation 1 fenced"):
            flush_verify_restore(user_dir=user_dir, storage_id="9001", generation=1, replica_store=store)
        assert not (user_dir / ".desk_sync_state.json").exists()
    finally:
        conn.close()


def _rewrite_manifest(store: LocalReplicaStore, sid: str, mutate) -> dict:
    key = f"users/{sid}/manifest.json"
    raw, meta = store.get_object_bytes(key)
    manifest = json.loads(raw)
    mutate(manifest)
    store.put_object_bytes(
        key,
        json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8") + b"\n",
        if_match_etag=meta.etag,
    )
    return manifest


def _populate_extended_workspace(work: Path) -> None:
    work.mkdir(parents=True, exist_ok=True)
    (work / "agent_memory.md").write_text("local memory\n")
    (work / "sessions").mkdir()
    (work / "sessions" / "x.json").write_text('{"local": true}\n')
    (work / "normalizers").mkdir()
    (work / "normalizers" / "n.yaml").write_text("local: normalizer\n")
    (work / "gateway").mkdir()
    (work / "gateway" / "approvals.sqlite3").write_bytes(b"local approvals bytes")


def test_restore_from_scope1_manifest_preserves_extended_local_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An older replica (no `files_scope`) never held the extended sidecars, so restore must not delete them."""
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    sid = "9001"
    store = LocalReplicaStore(tmp_path / "replica")
    seed_dir = tmp_path / "seed"
    _seed_test_db(seed_dir, sid).close()
    (seed_dir / "rules.yaml").write_text("replica rules\n")
    (seed_dir / "uploads").mkdir()
    (seed_dir / "uploads" / "u.txt").write_text("replica upload\n")
    (seed_dir / "agent_memory.md").write_text("replica memory\n")
    with monkeypatch.context() as patched:  # publish exactly what scope-1 code published
        patched.setattr(desk_module, "_REPLICATED_NAMED_FILES", ("rules.yaml",))
        patched.setattr(desk_module, "_REPLICATED_DIRS", ("uploads",))
        assert flush_verify_restore(
            user_dir=seed_dir, storage_id=sid, generation=1, replica_store=store, snapshot=True
        )["status"] == "success"
    manifest = _rewrite_manifest(store, sid, lambda m: m.pop("files_scope", None))
    assert "files_scope" not in manifest
    assert sorted(manifest["files"]) == ["finance.db", "rules.yaml", "uploads/u.txt"]

    work = tmp_path / "work"
    _populate_extended_workspace(work)
    (work / "rules.yaml").write_text("local rules\n")
    (work / "uploads").mkdir()
    (work / "uploads" / "stale.txt").write_text("stale local upload\n")
    restored = restore_from_replica(user_dir=work, storage_id=sid, generation=1, replica_store=store)
    assert restored["status"] == "restored"

    assert (work / "agent_memory.md").read_text() == "local memory\n"
    assert (work / "sessions" / "x.json").read_text() == '{"local": true}\n'
    assert (work / "normalizers" / "n.yaml").read_text() == "local: normalizer\n"
    assert (work / "gateway" / "approvals.sqlite3").read_bytes() == b"local approvals bytes"
    # Scope-1 classes are still replaced/cleaned from the replica.
    assert (work / "rules.yaml").read_text() == "replica rules\n"
    assert (work / "uploads" / "u.txt").read_text() == "replica upload\n"
    assert not (work / "uploads" / "stale.txt").exists()


def test_restore_from_scope2_manifest_removes_local_files_the_replica_lacks(tmp_path: Path) -> None:
    sid = "9001"
    store = LocalReplicaStore(tmp_path / "replica")
    seed_dir = tmp_path / "seed"
    _seed_test_db(seed_dir, sid).close()
    (seed_dir / "agent_memory.md").write_text("replica memory\n")
    assert flush_verify_restore(
        user_dir=seed_dir, storage_id=sid, generation=1, replica_store=store, snapshot=True
    )["status"] == "success"
    manifest, _ = read_replica_manifest(store, sid)
    assert manifest["files_scope"] == 2
    assert "agent_memory.md" in manifest["files"] and "sessions/x.json" not in manifest["files"]

    work = tmp_path / "work"
    _populate_extended_workspace(work)
    restore_from_replica(user_dir=work, storage_id=sid, generation=1, replica_store=store)

    assert (work / "agent_memory.md").read_text() == "replica memory\n"  # listed -> replaced
    assert not (work / "sessions" / "x.json").exists()  # scope 2 covers it and the replica lacks it
    assert not (work / "normalizers" / "n.yaml").exists()
    assert not (work / "gateway" / "approvals.sqlite3").exists()


def _litestream_bin() -> str | None:
    for candidate in ("/opt/homebrew/bin/litestream", shutil.which("litestream")):
        if candidate and Path(candidate).exists():
            return candidate
    return None


def _control_request(sock_path: Path, op: str, timeout: float = 90.0) -> dict:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        sock.connect(str(sock_path))
        sock.sendall(json.dumps({"op": op}).encode() + b"\n")
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
    return json.loads(buf)


def _read_status(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, ValueError):
        return {}


def _wait_for(predicate, timeout: float, interval: float = 0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("timed out waiting for condition")


@pytest.mark.skipif(_litestream_bin() is None, reason="litestream binary not available")
def test_replicate_end_to_end_local_replica(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[2]
    desk_sync = repo_root / "infra" / "user_runtime" / "cashnerd_desk_sync.py"
    sid = "9901"
    replica_dir = tmp_path / "replica"
    store = LocalReplicaStore(replica_dir)
    seed_dir = tmp_path / "seed"
    _seed_test_db(seed_dir, sid).close()
    assert flush_verify_restore(
        user_dir=seed_dir, storage_id=sid, generation=1, replica_store=store, snapshot=True
    )["status"] == "success"

    child_script = tmp_path / "child.py"
    child_script.write_text(
        "import sqlite3, sys, time\n"
        "conn = sqlite3.connect(sys.argv[1] + '/finance.db', isolation_level=None, timeout=10)\n"
        "while True:\n"
        "    conn.execute(\"INSERT INTO flags (flag, note) VALUES (1, 'child')\")\n"
        "    time.sleep(0.2)\n"
    )
    sock_dir = Path(tempfile.mkdtemp(prefix="cn-ds-", dir="/tmp"))
    runtime_dir = tmp_path / "runtime" / "user"
    status_file = tmp_path / "runtime" / "status.json"
    log_path = tmp_path / "product.log"

    def _replicate_cmd(user_dir: Path, holder: str, status: Path, sock: Path, *, with_exec: bool) -> list[str]:
        cmd = [
            sys.executable, str(desk_sync), "replicate",
            "--storage-id", sid,
            "--user-dir", str(user_dir),
            "--generation", "1",
            "--replica", f"file://{replica_dir}",
            "--writer-kind", "hosted",
            "--holder-id", holder,
            "--ttl-seconds", "90",
            "--heartbeat-seconds", "30",
            "--litestream", _litestream_bin(),
            "--control-socket", str(sock),
            "--status-file", str(status),
        ]
        if with_exec:
            cmd += ["--exec", sys.executable, str(child_script), str(user_dir)]
        return cmd

    sock_path = sock_dir / "d.sock"
    with log_path.open("wb") as log:
        proc = subprocess.Popen(
            _replicate_cmd(runtime_dir, "hosted-9901-g1-aaaaaaaaaaaa", status_file, sock_path, with_exec=True),
            cwd=repo_root,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    try:
        status = _wait_for(
            lambda: _read_status(status_file) if _read_status(status_file).get("phase") in {"replicating", "failed"} else None,
            60,
        )
        assert status["phase"] == "replicating", (status, log_path.read_text())
        assert status["generation"] == 2
        assert {"claiming", "restoring", "replicating"} <= set(status["phase_at"]), status
        assert status["timings_ms"]["claim"] >= 0 and status["timings_ms"]["restore"] >= 0, status
        assert oct(status_file.stat().st_mode & 0o777) == "0o600"
        assert oct(sock_path.stat().st_mode & 0o777) == "0o600"
        writer, _ = read_writer(store, sid)
        assert writer is not None and writer["holder_id"] == "hosted-9901-g1-aaaaaaaaaaaa" and writer["generation"] == 2
        assert (runtime_dir / "finance.db").is_file()
        assert (status_file.parent / "litestream.yml").is_file()
        ps_rows = subprocess.run(
            ["ps", "-axo", "pid=,ppid=,command="], capture_output=True, text=True
        ).stdout.splitlines()
        children = "\n".join(row for row in ps_rows if row.split(None, 2)[1] == str(proc.pid))
        assert "litestream" in children and "child.py" in children

        rev_before = read_replica_manifest(store, sid)[0]["revision"]
        time.sleep(1.0)  # let the child commit at least a few rows
        reply = _control_request(sock_path, "flush")
        assert reply["status"] == "success" and reply["durable"] is True, reply
        assert reply["generation"] == 2
        assert reply["current_revision"] == rev_before + 1
        assert read_replica_manifest(store, sid)[0]["revision"] == rev_before + 1
        assert reply["next_due_at"] is None and "parked_resume_at" not in reply
        assert reply["last_successful_persistence_time"]
        assert _control_request(sock_path, "status")["phase"] == "replicating"

        # A second holder while the first is alive is refused with exit 3 / live_elsewhere.
        status_b = tmp_path / "runtime_b" / "status.json"
        second = subprocess.run(
            _replicate_cmd(tmp_path / "runtime_b" / "user", "hosted-9901-g1-bbbbbbbbbbbb", status_b, sock_dir / "b.sock", with_exec=False),
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert second.returncode == 3, second.stdout + second.stderr
        status_b_data = _read_status(status_b)
        assert status_b_data["phase"] == "failed" and status_b_data["error"] == "live_elsewhere"
        assert status_b_data["holder_kind"] == "hosted"
        assert status_b_data["holder_id"] == "hosted-9901-g1-aaaaaaaaaaaa"
        assert not (tmp_path / "runtime_b" / "user" / "finance.db").exists()

        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=90) == 0
        log_text = log_path.read_text()
        assert "final_flush=" in log_text
        assert "writer_released=" in log_text and "writer_release_skipped=" not in log_text
        released, _ = read_writer(store, sid)
        assert released is not None and released["released_at"]
        assert released["holder_id"] == "hosted-9901-g1-aaaaaaaaaaaa" and released["generation"] == 2
        assert released["lease_expires_at"] == released["released_at"]
        assert _read_status(status_file)["phase"] == "stopped"
        assert not sock_path.exists()

        restored_dir = tmp_path / "verify_restore"
        restored = restore_from_replica(
            user_dir=restored_dir, storage_id=sid, generation=2, replica_store=store
        )
        assert restored["status"] == "restored"
        with sqlite3.connect(str(restored_dir / "finance.db")) as rconn:
            assert rconn.execute("SELECT COUNT(*) FROM flags WHERE note='child'").fetchone()[0] >= 1
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        shutil.rmtree(sock_dir, ignore_errors=True)


@pytest.mark.skipif(_litestream_bin() is None, reason="litestream binary not available")
@pytest.mark.parametrize("trigger", ["flush", "heartbeat"])
def test_replicate_fenced_by_takeover_exits_4(tmp_path: Path, trigger: str) -> None:
    from datetime import datetime, timedelta, timezone

    repo_root = Path(__file__).resolve().parents[2]
    sid = "9901"
    replica_dir = tmp_path / "replica"
    store = LocalReplicaStore(replica_dir)
    seed_dir = tmp_path / "seed"
    _seed_test_db(seed_dir, sid).close()
    assert flush_verify_restore(
        user_dir=seed_dir, storage_id=sid, generation=1, replica_store=store, snapshot=True
    )["status"] == "success"
    sock_dir = Path(tempfile.mkdtemp(prefix="cn-ds-", dir="/tmp"))
    sock_path = sock_dir / "d.sock"
    status_file = tmp_path / "runtime" / "status.json"
    log_path = tmp_path / "product.log"
    with log_path.open("wb") as log:
        proc = subprocess.Popen(
            [
                sys.executable, str(repo_root / "infra/user_runtime/cashnerd_desk_sync.py"), "replicate",
                "--storage-id", sid,
                "--user-dir", str(tmp_path / "runtime" / "user"),
                "--replica", f"file://{replica_dir}",
                "--holder-id", "hosted-9901-g1-aaaaaaaaaaaa",
                "--heartbeat-seconds", "0.5" if trigger == "heartbeat" else "30",
                "--litestream", _litestream_bin(),
                "--control-socket", str(sock_path),
                "--status-file", str(status_file),
                "--exec", sys.executable, "-c", "import time; time.sleep(600)",
            ],
            cwd=repo_root,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    try:
        _wait_for(lambda: _read_status(status_file).get("phase") == "replicating", 60)
        takeover = claim_writer(
            replica_store=store,
            storage_id=sid,
            kind="local",
            holder_id="local-9901-b",
            now=datetime.now(timezone.utc) + timedelta(seconds=1000),
        )
        assert takeover["generation"] == 3
        if trigger == "flush":
            reply = _control_request(sock_path, "flush")
            assert reply["status"] == "generation_fenced" and reply["durable"] is False
            assert reply["generation"] == 2 and "stale generation" in reply["reason"]
        assert proc.wait(timeout=60) == 4
        assert _read_status(status_file)["phase"] == "fenced"
        log_text = log_path.read_text()
        assert "final_flush=" in log_text
        # A fenced run must never attempt a release; the supervisor logs the skip, not a release.
        assert "writer_release_skipped=fenced" in log_text
        assert "writer_released=" not in log_text
        writer, _ = read_writer(store, sid)
        assert writer is not None and writer["holder_id"] == "local-9901-b"
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        shutil.rmtree(sock_dir, ignore_errors=True)


@pytest.mark.skipif(_litestream_bin() is None, reason="litestream binary not available")
@pytest.mark.skipif(os.geteuid() == 0, reason="read-only replica cannot be enforced as root")
def test_replicate_final_flush_not_durable_keeps_lease_and_exits_5(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[2]
    sid = "9901"
    replica_dir = tmp_path / "replica"
    store = LocalReplicaStore(replica_dir)
    seed_dir = tmp_path / "seed"
    _seed_test_db(seed_dir, sid).close()
    assert flush_verify_restore(
        user_dir=seed_dir, storage_id=sid, generation=1, replica_store=store, snapshot=True
    )["status"] == "success"
    child_script = tmp_path / "child.py"
    child_script.write_text(
        "import sqlite3, sys, time\n"
        "conn = sqlite3.connect(sys.argv[1] + '/finance.db', isolation_level=None, timeout=10)\n"
        "while True:\n"
        "    conn.execute(\"INSERT INTO flags (flag, note) VALUES (1, 'child')\")\n"
        "    time.sleep(0.2)\n"
    )
    sock_dir = Path(tempfile.mkdtemp(prefix="cn-ds-", dir="/tmp"))
    runtime_dir = tmp_path / "runtime" / "user"
    status_file = tmp_path / "runtime" / "status.json"
    log_path = tmp_path / "product.log"
    holder = "hosted-9901-g1-aaaaaaaaaaaa"
    with log_path.open("wb") as log:
        proc = subprocess.Popen(
            [
                sys.executable, str(repo_root / "infra/user_runtime/cashnerd_desk_sync.py"), "replicate",
                "--storage-id", sid,
                "--user-dir", str(runtime_dir),
                "--generation", "1",
                "--replica", f"file://{replica_dir}",
                "--writer-kind", "hosted",
                "--holder-id", holder,
                "--ttl-seconds", "90",
                "--heartbeat-seconds", "30",
                "--litestream", _litestream_bin(),
                "--control-socket", str(sock_dir / "d.sock"),
                "--status-file", str(status_file),
                "--exec", sys.executable, str(child_script), str(runtime_dir),
            ],
            cwd=repo_root,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def _chmod_replica_dirs(mode: int) -> None:
        for directory in [replica_dir, *[p for p in replica_dir.rglob("*") if p.is_dir()]]:
            directory.chmod(mode)

    try:
        status = _wait_for(
            lambda: _read_status(status_file) if _read_status(status_file).get("phase") in {"replicating", "failed"} else None,
            60,
        )
        assert status["phase"] == "replicating", (status, log_path.read_text())
        time.sleep(1.0)  # let the child commit rows the final flush must publish
        _chmod_replica_dirs(0o500)  # replica is now read-only: no object or manifest PUT can land
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=90) == 5, log_path.read_text()
        log_text = log_path.read_text()
        assert "computed_but_not_durable" in log_text and "final_flush=" in log_text
        assert "writer_release_skipped=final_flush_not_durable" in log_text
        assert "writer_released=" not in log_text
        writer, _ = read_writer(store, sid)
        assert writer is not None and writer["holder_id"] == holder and writer["generation"] == 2
        assert "released_at" not in writer
        stopped = _read_status(status_file)
        assert stopped["phase"] == "stopped" and stopped["exit_code"] == 5
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        _chmod_replica_dirs(0o700)
        shutil.rmtree(sock_dir, ignore_errors=True)


# ---- cutover helpers: seed_preliminary / publish_cutover / archive_bundle / delete_preliminary ----


def _cutover_workspace(tmp_path: Path, sid: str = "9001") -> Path:
    user_dir = tmp_path / "staging"
    _seed_test_db(user_dir, sid).close()
    (user_dir / "rules.yaml").write_text("rules: []\n")
    (user_dir / "uploads").mkdir()
    (user_dir / "uploads" / "a.txt").write_text("upload\n")
    return user_dir


def _seed_prelim(user_dir: Path, store: LocalReplicaStore, sid: str = "9001") -> dict:
    from infra.user_runtime.cashnerd_desk_sync import seed_preliminary

    return seed_preliminary(
        user_dir=user_dir,
        storage_id=sid,
        replica_store=store,
        source_bundle_id="bundle-1",
        schema_version=114,
        row_counts={"flags": 1},
    )


def _publish(user_dir: Path, store: LocalReplicaStore, sid: str = "9001", **kwargs) -> dict:
    from infra.user_runtime.cashnerd_desk_sync import publish_cutover

    params = dict(
        generation=1,
        parent_bundle_id="bundle-1",
        schema_version=114,
        row_counts={"flags": 1},
        table_hashes={"flags": "abc"},
        sync_epoch=3,
        sync_cursor_hwm={"plaid": "cur"},
        provider_refs_sha256="f" * 64,
    )
    params.update(kwargs)
    return publish_cutover(user_dir=user_dir, storage_id=sid, replica_store=store, **params)


def test_seed_preliminary_publishes_generation_zero_preliminary_manifest(tmp_path: Path) -> None:
    store = LocalReplicaStore(tmp_path / "replica")
    user_dir = _cutover_workspace(tmp_path)
    res = _seed_prelim(user_dir, store)
    assert res["status"] == "success" and res["generation"] == 0 and res["stage"] == "preliminary"

    manifest, etag = read_replica_manifest(store, "9001")
    assert etag == res["manifest_etag"]
    assert manifest["generation"] == 0 and manifest["stage"] == "preliminary"
    assert manifest["source_bundle_id"] == "bundle-1" and manifest["schema_version"] == 114
    assert manifest["row_counts"] == {"flags": 1}
    # Every baseline key survives the annotation republish.
    for key in ("files", "files_scope", "base_db", "wal_deltas", "sqlite_verification", "revision"):
        assert key in manifest
    assert set(manifest["files_sha256"]) == {"finance.db", "rules.yaml", "uploads/a.txt"}
    assert manifest["files_sha256"] == {rel: e["sha256"] for rel, e in manifest["files"].items()}

    # A fresh flush after annotation re-reads the replica instead of hitting a stale-ETag cache.
    assert flush_verify_restore(
        user_dir=user_dir, storage_id="9001", generation=0, replica_store=store
    )["status"] == "success"

    restored = tmp_path / "restored"
    assert restore_from_replica(
        user_dir=restored, storage_id="9001", generation=0, replica_store=store
    )["status"] == "restored"
    assert (restored / "rules.yaml").read_text() == "rules: []\n"


def test_seed_preliminary_may_be_repeated_but_refuses_cut_over_prefix(tmp_path: Path) -> None:
    store = LocalReplicaStore(tmp_path / "replica")
    user_dir = _cutover_workspace(tmp_path)
    _seed_prelim(user_dir, store)
    assert _seed_prelim(user_dir, store)["stage"] == "preliminary"
    published = _publish(user_dir, store)
    assert published["generation"] == 1 and published["stage"] == "cutover"

    before, _ = read_replica_manifest(store, "9001")
    with pytest.raises(RuntimeError, match="prefix already cut over"):
        _seed_prelim(user_dir, store)
    after, _ = read_replica_manifest(store, "9001")
    assert after == before


@pytest.mark.parametrize("failure_point", ["before_manifest", "before_annotation"])
@pytest.mark.parametrize("delete_first", [False, True], ids=["direct_reseed", "r1_then_reseed"])
def test_interrupted_preliminary_seed_can_be_deleted_and_reseeded(
    tmp_path: Path, failure_point: str, delete_first: bool
) -> None:
    from infra.user_runtime.cashnerd_desk_sync import DeskSyncError, delete_preliminary

    user_dir = _cutover_workspace(tmp_path)
    manifest_puts = 0

    def fail_publish(op: str, key: str) -> None:
        nonlocal manifest_puts
        if op == "put_object" and key == "users/9001/manifest.json":
            manifest_puts += 1
            if failure_point == "before_manifest":
                raise RuntimeError("injected flush failure")
            if manifest_puts == 2:
                raise BaseException("simulated death after first publish")

    replica_root = tmp_path / "replica"
    faulty_store = LocalReplicaStore(replica_root, fault_injector=fail_publish)
    if failure_point == "before_manifest":
        with pytest.raises(DeskSyncError, match="baseline flush not durable"):
            _seed_prelim(user_dir, faulty_store)
    else:
        with pytest.raises(BaseException, match="simulated death after first publish"):
            _seed_prelim(user_dir, faulty_store)

    store = LocalReplicaStore(replica_root)
    manifest, _ = read_replica_manifest(store, "9001")
    if failure_point == "before_manifest":
        assert manifest is None
    else:
        assert manifest["generation"] == 0
        assert "stage" not in manifest
    keys_before = store.list_keys("users/9001/")
    assert any(key.startswith("users/9001/revisions/g0-") for key in keys_before)
    assert any(key.startswith("users/9001/current/") for key in keys_before)
    if delete_first:
        assert set(delete_preliminary(replica_store=store, storage_id="9001")) == set(keys_before)
        assert store.list_keys("users/9001/") == []
    assert _seed_prelim(user_dir, store)["stage"] == "preliminary"
    restored = tmp_path / "restored"
    assert restore_from_replica(
        user_dir=restored, storage_id="9001", generation=0, replica_store=store
    )["status"] == "restored"
    assert (restored / "uploads" / "a.txt").read_text() == "upload\n"


@pytest.mark.parametrize("manifest_state", ["absent", "preliminary", "cutover"])
def test_seed_and_r1_refuse_generation_one_artifacts(
    tmp_path: Path, manifest_state: str
) -> None:
    from infra.user_runtime.cashnerd_desk_sync import delete_preliminary

    store = LocalReplicaStore(tmp_path / "replica")
    user_dir = _cutover_workspace(tmp_path)
    if manifest_state == "preliminary":
        _seed_prelim(user_dir, store)
        store.put_object_bytes("users/9001/revisions/g1-r2/finance.db", b"runtime data")
    else:
        _publish(user_dir, store)
        if manifest_state == "absent":
            store.delete_key("users/9001/manifest.json")
        else:
            # Stage alone cannot authorize deletion of a generation-1 manifest.
            _rewrite_manifest(store, "9001", lambda manifest: manifest.update(stage="preliminary"))
    keys_before = store.list_keys("users/9001/")
    with pytest.raises(RuntimeError, match="prefix already cut over"):
        _seed_prelim(user_dir, store)
    with pytest.raises(RuntimeError, match="replica is not preliminary"):
        delete_preliminary(replica_store=store, storage_id="9001")
    assert store.list_keys("users/9001/") == keys_before


@pytest.mark.parametrize("key", ["bundles/unknown.tar.enc", "writer.json", "revisions/g0-other"])
def test_seed_and_r1_refuse_unclassified_manifestless_objects(tmp_path: Path, key: str) -> None:
    from infra.user_runtime.cashnerd_desk_sync import delete_preliminary

    store = LocalReplicaStore(tmp_path / "replica")
    user_dir = _cutover_workspace(tmp_path)
    _seed_prelim(user_dir, store)
    store.delete_key("users/9001/manifest.json")
    # A released lease record as release_writer writes it (holder, generation, expiry, released_at).
    store.put_object_bytes(
        f"users/9001/{key}",
        b'{"holder_id": "hosted:old", "generation": 1, "lease_expires_at": "2026-01-01T00:00:00+00:00", '
        b'"released_at": "2026-01-01T00:00:00+00:00"}',
    )
    keys_before = store.list_keys("users/9001/")
    with pytest.raises(RuntimeError, match="prefix already cut over"):
        _seed_prelim(user_dir, store)
    with pytest.raises(RuntimeError, match="replica is not preliminary"):
        delete_preliminary(replica_store=store, storage_id="9001")
    assert store.list_keys("users/9001/") == keys_before



def test_publish_cutover_publishes_generation_one_cutover_manifest(tmp_path: Path) -> None:
    store = LocalReplicaStore(tmp_path / "replica")
    user_dir = _cutover_workspace(tmp_path)
    _seed_prelim(user_dir, store)
    res = _publish(user_dir, store)
    assert res["status"] == "success" and res["generation"] == 1 and res["stage"] == "cutover"

    manifest, _ = read_replica_manifest(store, "9001")
    assert manifest["generation"] == 1 and manifest["stage"] == "cutover"
    assert manifest["parent_bundle_id"] == "bundle-1" and manifest["schema_version"] == 114
    assert manifest["row_counts"] == {"flags": 1} and manifest["table_hashes"] == {"flags": "abc"}
    assert manifest["sync_epoch"] == 3 and manifest["sync_cursor_hwm"] == {"plaid": "cur"}
    assert manifest["provider_refs_sha256"] == "f" * 64
    assert set(manifest["files_sha256"]) == {"finance.db", "rules.yaml", "uploads/a.txt"}
    for key in ("files", "files_scope", "base_db", "wal_deltas", "sqlite_verification", "revision"):
        assert key in manifest

    restored = tmp_path / "restored"
    assert restore_from_replica(
        user_dir=restored, storage_id="9001", generation=1, replica_store=store
    )["status"] == "restored"


def test_seed_and_publish_refuse_live_writer_lease(tmp_path: Path) -> None:
    from infra.user_runtime.cashnerd_desk_sync import LiveElsewhereError, release_writer

    store = LocalReplicaStore(tmp_path / "replica")
    user_dir = _cutover_workspace(tmp_path)
    _seed_prelim(user_dir, store)
    claim = claim_writer(
        replica_store=store, storage_id="9001", kind="hosted", holder_id="hosted-9001-g1-aaaaaaaaaaaa"
    )
    before, before_etag = read_replica_manifest(store, "9001")
    assert before["generation"] == claim["generation"] == 1

    with pytest.raises(LiveElsewhereError):
        _seed_prelim(user_dir, store)
    with pytest.raises(LiveElsewhereError):
        _publish(user_dir, store, generation=2)
    after, after_etag = read_replica_manifest(store, "9001")
    assert (after, after_etag) == (before, before_etag)

    release_writer(
        replica_store=store, storage_id="9001", holder_id="hosted-9001-g1-aaaaaaaaaaaa", generation=1
    )
    assert _publish(user_dir, store, generation=2)["generation"] == 2


def test_archive_bundle_and_delete_preliminary_only_for_preliminary_stage(tmp_path: Path) -> None:
    from infra.user_runtime.cashnerd_desk_sync import archive_bundle, delete_preliminary

    store = LocalReplicaStore(tmp_path / "replica")
    other = _cutover_workspace(tmp_path / "other", "90010")
    _seed_prelim(other, store, "90010")
    user_dir = _cutover_workspace(tmp_path)
    _seed_prelim(user_dir, store)
    key = archive_bundle(
        replica_store=store, storage_id="9001", name="prelim-bundle-1.tar.enc", data=b"opaque"
    )
    assert key == "users/9001/bundles/prelim-bundle-1.tar.enc"
    assert store.get_object_bytes(key)[0] == b"opaque"
    with pytest.raises(ValueError):
        archive_bundle(replica_store=store, storage_id="9001", name="../x", data=b"")

    deleted = delete_preliminary(replica_store=store, storage_id="9001")
    assert key in deleted and "users/9001/manifest.json" in deleted
    assert store.list_keys("users/9001/") == []
    assert store.list_keys("users/90010/") != []  # sibling prefix with a shared leading id is untouched
    assert delete_preliminary(replica_store=store, storage_id="9001") == []

    _seed_prelim(user_dir, store)
    _publish(user_dir, store)
    keys_before = store.list_keys("users/9001/")
    with pytest.raises(RuntimeError, match="replica is not preliminary"):
        delete_preliminary(replica_store=store, storage_id="9001")
    assert store.list_keys("users/9001/") == keys_before


def test_cli_seed_publish_and_export_bundle_generation(
    tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CASHNERD_KMS_ENVELOPE_KEY_HEX", "11" * 32)
    replica_dir = tmp_path / "replica"
    user_dir = _cutover_workspace(tmp_path)
    common = ["--user-dir", str(user_dir), "--storage-id", "9001", "--local-replica-dir", str(replica_dir)]

    assert desk_sync_main(
        [
            "seed-preliminary", *common,
            "--source-bundle-id", "bundle-1", "--schema-version", "114",
            "--row-counts-json", json.dumps({"flags": 1}),
        ]
    ) == 0
    seeded = json.loads(capsys.readouterr().out)
    assert seeded["generation"] == 0 and seeded["manifest"]["stage"] == "preliminary"

    assert desk_sync_main(
        [
            "publish-cutover", *common,
            "--generation", "1", "--parent-bundle-id", "bundle-1", "--schema-version", "114",
            "--row-counts-json", json.dumps({"flags": 1}),
            "--table-hashes-json", json.dumps({"flags": "abc"}),
            "--sync-epoch", "3", "--sync-cursor-hwm-json", json.dumps({"plaid": "cur"}),
            "--provider-refs-sha256", "f" * 64,
        ]
    ) == 0
    published = json.loads(capsys.readouterr().out)["manifest"]
    assert published["generation"] == 1 and published["stage"] == "cutover"
    assert published["sync_cursor_hwm"] == {"plaid": "cur"}

    assert desk_sync_main(
        [
            "seed-preliminary", *common,
            "--source-bundle-id", "bundle-1", "--schema-version", "114",
            "--row-counts-json", "{}",
        ]
    ) == 1
    assert json.loads(capsys.readouterr().out) == {"status": "refused", "reason": "prefix already cut over"}

    with_gen = tmp_path / "bundle-gen"
    assert desk_sync_main(
        ["export-bundle", "--user-dir", str(user_dir), "--storage-id", "9001",
         "--bundle-dir", str(with_gen), "--generation", "3"]
    ) == 0
    assert json.loads(capsys.readouterr().out)["generation"] == 3
    assert json.loads((with_gen / "manifest.json").read_text())["generation"] == 3

    without_gen = tmp_path / "bundle-nogen"
    assert desk_sync_main(
        ["export-bundle", "--user-dir", str(user_dir), "--storage-id", "9001", "--bundle-dir", str(without_gen)]
    ) == 0
    capsys.readouterr()
    assert "generation" not in json.loads((without_gen / "manifest.json").read_text())


def _marker_product_script(tmp_path: Path) -> Path:
    script = tmp_path / "marker_product.py"
    script.write_text(
        "import json, sqlite3, sys\n"
        "from pathlib import Path\n"
        "user, status, marker = map(Path, sys.argv[1:])\n"
        "phase = json.loads(status.read_text())['phase']\n"
        "with sqlite3.connect(f'file:{user / \"finance.db\"}?mode=ro', uri=True) as conn:\n"
        "    note = conn.execute('SELECT note FROM flags WHERE id=1').fetchone()[0]\n"
        "marker.write_text(json.dumps({'phase': phase, 'note': note}))\n"
    )
    return script


def _warm_marker_product(tmp_path: Path):
    """A real parked child whose first product action reads restored state, then writes a marker."""
    from infra.user_runtime.warm_start import spawn_warm

    repo = Path(__file__).resolve().parents[2]
    script = _marker_product_script(tmp_path)
    child = spawn_warm(
        [
            sys.executable, str(repo / "infra/user_runtime/warm_start.py"),
            "--cwd", str(repo), "--script", str(script), "--preimport", "sqlite3",
        ],
        cwd=str(repo), env=dict(os.environ),
    )
    child.wait_warm(20)
    return child, script


@pytest.mark.parametrize(
    "failure",
    ["live_elsewhere", "claim", "expect_revision", "restore", "stop", "config", "litestream"],
)
def test_warm_supervisor_aborts_parked_product_on_every_early_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    _seed_test_db(seed).close()
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    user_dir = tmp_path / "user"
    marker = user_dir / "launched.json"
    status_file = tmp_path / "status.json"
    child, script = _warm_marker_product(tmp_path)
    args = desk_module._parse_args([
        "replicate", "--user-dir", str(user_dir), "--storage-id", "9001",
        "--holder-id", "warm-test", "--status-file", str(status_file),
        "--litestream", str(tmp_path / "missing-litestream"),
        "--exec", sys.executable, str(script), str(user_dir), str(status_file), str(marker),
    ])
    stop = {"signal": None}
    if failure == "live_elsewhere":
        claim_writer(
            replica_store=store, storage_id="9001", kind="local", holder_id="another-writer"
        )
    elif failure == "claim":
        def fail_claim(**_kwargs):
            raise RuntimeError("claim unavailable")
        monkeypatch.setattr(desk_module, "claim_writer", fail_claim)
    elif failure == "expect_revision":
        args.expect_revision = 999
    elif failure == "restore":
        _rewrite_manifest(store, "9001", lambda manifest: manifest["base_db"].update(sha256="0" * 64))
    elif failure == "stop":
        real_restore = desk_module.restore_from_replica
        def restore_then_stop(**kwargs):
            result = real_restore(**kwargs)
            stop["signal"] = signal.SIGTERM
            return result
        monkeypatch.setattr(desk_module, "restore_from_replica", restore_then_stop)
    elif failure == "config":
        blocked = tmp_path / "not-a-directory"
        blocked.write_text("blocked")
        args.litestream_config = blocked / "litestream.yml"
    wake_r, wake_w = socket.socketpair()
    status = desk_module._SupervisorStatus(status_file, holder_id="warm-test")
    session = desk_module._ReplicateSession(
        args, store, status, stop, wake_r, warm_boot=child, launch_started=time.monotonic()
    )
    try:
        assert not user_dir.exists()  # warm imports have not touched this user's workspace
        assert session.run() == (3 if failure == "live_elsewhere" else 0 if failure == "stop" else 2)
        assert child.process.poll() == 0
        assert not marker.exists()
        if failure in {"live_elsewhere", "claim", "expect_revision"}:
            assert not user_dir.exists()
        assert status.data["timings_ms"]["start"] >= 0
        assert status.data["phase"] != "replicating"
    finally:
        session.close()
        child.abort()
        wake_r.close()
        wake_w.close()


def test_warm_supervisor_launches_only_after_restore_and_replicating_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    conn = _seed_test_db(seed)
    conn.execute("UPDATE flags SET note='restored before launch' WHERE id=1")
    conn.close()
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    user_dir = tmp_path / "user"
    status_file = tmp_path / "status.json"
    marker = user_dir / "launched.json"
    litestream = tmp_path / "litestream"
    litestream.write_text("#!/bin/sh\nexec sleep 600\n")
    litestream.chmod(0o700)
    child, script = _warm_marker_product(tmp_path)
    original_pid = child.process.pid
    # The order is observed from the supervisor side, at the moment it releases the parked product:
    # the status file must already say `replicating` (restore complete under the held lease).
    phase_at_launch: list[str] = []
    release = child.launch

    def launch_after_status(*launch_args, **launch_kwargs):
        phase_at_launch.append(_read_status(status_file)["phase"])
        writer_at_launch, _ = read_writer(store, "9001")
        assert writer_at_launch["holder_id"] == "warm-test" and not writer_at_launch.get("released_at")
        return release(*launch_args, **launch_kwargs)

    child.launch = launch_after_status
    args = desk_module._parse_args([
        "replicate", "--user-dir", str(user_dir), "--storage-id", "9001",
        "--holder-id", "warm-test", "--replica", f"file://{tmp_path / 'replica'}",
        "--status-file", str(status_file), "--litestream", str(litestream),
        "--exec", sys.executable, str(script), str(user_dir), str(status_file), str(marker),
    ])
    observed = {}
    def serve(session):
        assert session.app.pid == original_pid
        assert child.process.wait(timeout=20) == 0
        observed.update(json.loads(marker.read_text()))
        writer, _ = read_writer(store, "9001")
        assert writer["holder_id"] == "warm-test" and not writer.get("released_at")
        timings = session.status.data["timings_ms"]
        assert timings["start"] >= 0 and timings["claim"] >= 0 and timings["restore"] >= 0
        assert set(timings["restore_split"]) == {
            "manifest", "fetch", "verify", "write", "sqlite_check", "swap", "fence",
        }
        assert all(isinstance(value, int) and value >= 0 for value in timings["restore_split"].values())
    monkeypatch.setattr(desk_module._ReplicateSession, "_serve", serve)
    try:
        assert not user_dir.exists()
        assert desk_module.run_replicate(
            args, warm_boot=child, launch_started=time.monotonic() - 0.025
        ) == 0
        assert phase_at_launch == ["replicating"]
        assert observed["note"] == "restored before launch"
        assert _read_status(status_file)["timings_ms"]["start"] >= 25
        assert read_writer(store, "9001")[0]["released_at"]
    finally:
        child.abort()


def test_restore_fetches_base_deltas_and_sidecars_concurrently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    conn = _seed_test_db(seed)
    (seed / "rules.yaml").write_text("replicated rules\n")
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    conn.execute("UPDATE flags SET note='delta value' WHERE id=1")
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store
    )["durable"]
    conn.close()
    manifest, _ = read_replica_manifest(store, "9001")
    assert manifest["wal_deltas"]
    expected = {
        manifest["base_db"]["revision_key"],
        *(entry["revision_key"] for entry in manifest["wal_deltas"]),
        manifest["files"]["rules.yaml"]["revision_key"],
    }
    barrier = threading.Barrier(len(expected))
    get_object = store.get_object_bytes
    def fetch_together(key, **kwargs):
        if key in expected:
            barrier.wait(timeout=10)
        return get_object(key, **kwargs)
    monkeypatch.setattr(store, "get_object_bytes", fetch_together)
    restored_dir = tmp_path / "restored"
    result = restore_from_replica(
        user_dir=restored_dir, storage_id="9001", generation=1, replica_store=store
    )
    assert result["sqlite_verification"]["integrity_check"] == "ok"
    assert (restored_dir / "rules.yaml").read_text() == "replicated rules\n"
    with sqlite3.connect(restored_dir / "finance.db") as restored:
        assert restored.execute("SELECT note FROM flags WHERE id=1").fetchone()[0] == "delta value"
    assert all(isinstance(value, int) and value >= 0 for value in result["timings_ms"].values())


def test_restore_uses_prefetch_only_for_keys_of_the_post_claim_manifest(tmp_path: Path) -> None:
    from infra.user_runtime.cashnerd_desk_sync import RestorePrefetch

    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    conn = _seed_test_db(seed)
    (seed / "rules.yaml").write_text("rules v1\n")
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    prefetch = RestorePrefetch(store, "9001")
    try:
        # A publish lands between the prefetch and the restore: the restore must follow the newer manifest.
        prefetch.take("warm-up: wait for the prefetch plan")
        (seed / "rules.yaml").write_text("rules v2\n")
        conn.execute("UPDATE flags SET note='published after prefetch' WHERE id=1")
        assert flush_verify_restore(
            user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
        )["durable"]
        conn.close()
        restored_dir = tmp_path / "restored"
        restore_from_replica(
            user_dir=restored_dir, storage_id="9001", generation=1, replica_store=store, prefetch=prefetch
        )
    finally:
        prefetch.close()
    assert (restored_dir / "rules.yaml").read_text() == "rules v2\n"
    with sqlite3.connect(restored_dir / "finance.db") as restored:
        assert restored.execute("SELECT note FROM flags WHERE id=1").fetchone()[0] == "published after prefetch"


def test_prefetched_bytes_are_still_verified_against_the_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from infra.user_runtime.cashnerd_desk_sync import RestorePrefetch, RestoreVerificationError

    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    _seed_test_db(seed).close()
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    get_object = store.get_object_bytes

    def tampered(key, **kwargs):
        raw, meta = get_object(key, **kwargs)
        if key.endswith("manifest.json"):
            return raw, meta
        return raw[:-1] + bytes([raw[-1] ^ 1]), meta

    monkeypatch.setattr(store, "get_object_bytes", tampered)
    prefetch = RestorePrefetch(store, "9001")
    prefetch.take("warm-up: wait for the prefetch plan")
    # The restore itself reads genuine bytes: a mismatch can only come from the prefetched object.
    monkeypatch.setattr(store, "get_object_bytes", get_object)
    try:
        with pytest.raises(RestoreVerificationError, match="SHA-256 mismatch"):
            restore_from_replica(
                user_dir=tmp_path / "restored", storage_id="9001", generation=1,
                replica_store=store, prefetch=prefetch,
            )
    finally:
        prefetch.close()
    assert not (tmp_path / "restored" / "finance.db").exists()



@pytest.mark.parametrize("corrupt", ["base_db", "delta", "sidecar"])
def test_restore_rejects_any_corrupt_blob_before_swapping_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, corrupt: str
) -> None:
    from infra.user_runtime.cashnerd_desk_sync import RestoreVerificationError

    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    conn = _seed_test_db(seed)
    (seed / "rules.yaml").write_text("replica rules\n")
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    conn.execute("UPDATE flags SET note='delta value' WHERE id=1")
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store
    )["durable"]
    conn.close()
    manifest, _ = read_replica_manifest(store, "9001")
    corrupt_key = (
        manifest["base_db"]["revision_key"] if corrupt == "base_db"
        else manifest["wal_deltas"][0]["revision_key"] if corrupt == "delta"
        else manifest["files"]["rules.yaml"]["revision_key"]
    )
    get_object = store.get_object_bytes
    def corrupt_fetch(key, **kwargs):
        raw, metadata = get_object(key, **kwargs)
        return (raw + b"corrupted" if key == corrupt_key else raw), metadata
    monkeypatch.setattr(store, "get_object_bytes", corrupt_fetch)
    work = tmp_path / "work"
    _seed_test_db(work).close()
    original_db = (work / "finance.db").read_bytes()
    (work / "rules.yaml").write_text("local rules\n")
    with pytest.raises(RestoreVerificationError):
        restore_from_replica(user_dir=work, storage_id="9001", generation=1, replica_store=store)
    assert (work / "finance.db").read_bytes() == original_db
    assert (work / "rules.yaml").read_text() == "local rules\n"


def test_restore_sqlite_verification_keeps_integrity_without_duplicate_quick_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import infra.user_runtime.cashnerd_desk_sync as desk_module

    _seed_test_db(tmp_path / "user").close()
    statements = []
    connect = sqlite3.connect
    def traced_connect(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(statements.append)
        return conn
    monkeypatch.setattr(desk_module.sqlite3, "connect", traced_connect)
    verification = desk_module._verify_sqlite_bytes_and_tenant_marker(
        tmp_path / "user" / "finance.db", expected_storage_id="9001"
    )
    assert verification["header_magic_valid"]
    assert verification["integrity_check"] == "ok"
    assert verification["tenant_marker"] == "9001"
    assert "PRAGMA integrity_check" in statements
    assert "PRAGMA quick_check" not in statements


@pytest.mark.parametrize("launch", [True, False], ids=["launch", "eof"])
def test_replicate_warm_entry_owns_boot_chain_until_launch(
    tmp_path: Path, launch: bool
) -> None:
    from infra.user_runtime.warm_start import spawn_warm

    repo = Path(__file__).resolve().parents[2]
    runtime_scripts = repo / "infra/user_runtime"
    store = LocalReplicaStore(tmp_path / "replica")
    seed = tmp_path / "seed"
    _seed_test_db(seed).close()
    assert flush_verify_restore(
        user_dir=seed, storage_id="9001", generation=1, replica_store=store, snapshot=True
    )["durable"]
    script = _marker_product_script(tmp_path)
    litestream = tmp_path / "litestream"
    litestream.write_text("#!/bin/sh\nexec sleep 600\n")
    litestream.chmod(0o700)
    user_dir = tmp_path / "user"
    status_file = tmp_path / "status.json"
    marker = user_dir / "launched.json"
    log_file = tmp_path / "supervisor.log"
    environment = dict(os.environ)
    with log_file.open("wb") as log:
        supervisor = spawn_warm(
            [
                sys.executable, str(runtime_scripts / "cashnerd_desk_sync.py"), "replicate-warm",
                "--", sys.executable, str(runtime_scripts / "warm_start.py"),
                "--cwd", str(repo), "--script", str(script), "--preimport", "sqlite3",
            ],
            cwd=str(repo), env=environment, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            metadata = supervisor.wait_warm(30)
            assert isinstance(metadata["warm_ms"], int)
            assert isinstance(metadata["boot"]["warm_ms"], int)
            assert not user_dir.exists()
            if launch:
                supervisor.launch(
                    [
                        sys.executable, str(runtime_scripts / "cashnerd_desk_sync.py"), "replicate",
                        "--storage-id", "9001", "--user-dir", str(user_dir),
                        "--replica", f"file://{tmp_path / 'replica'}", "--holder-id", "warm-entry-test",
                        "--status-file", str(status_file), "--litestream", str(litestream),
                        "--exec", sys.executable, str(script), str(user_dir), str(status_file), str(marker),
                    ],
                    env=environment, cwd=str(repo),
                )
                assert supervisor.process.wait(timeout=30) == 0, log_file.read_text()
                # Restored data reached the product; the status/launch order is pinned in-process by
                # test_warm_supervisor_launches_only_after_restore_and_replicating_status.
                assert json.loads(marker.read_text())["note"] == "initial"
                status = _read_status(status_file)
                assert status["pid"] == supervisor.process.pid
                assert status["timings_ms"]["start"] >= 0
                assert status["timings_ms"]["restore_split"]
                assert "mode=warm" in log_file.read_text()
            else:
                supervisor.abort()
                assert supervisor.process.returncode == 0
                assert not user_dir.exists()
                assert not status_file.exists()
        finally:
            supervisor.abort()


def test_replicate_warm_reports_boot_chain_failure_reason(tmp_path: Path) -> None:
    from infra.user_runtime.warm_start import spawn_warm

    repo = Path(__file__).resolve().parents[2]
    runtime_scripts = repo / "infra/user_runtime"
    supervisor = spawn_warm(
        [
            sys.executable, str(runtime_scripts / "cashnerd_desk_sync.py"), "replicate-warm",
            "--", sys.executable, str(runtime_scripts / "warm_start.py"),
            "--cwd", str(tmp_path), "--script", str(tmp_path / "unused.py"), "--preimport", "missing_warm_dependency",
        ],
        cwd=str(repo), env=dict(os.environ), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        # The grandchild's root reason survives both readiness hops unwrapped; neither stderr is readable here.
        with pytest.raises(RuntimeError) as failure:
            supervisor.wait_warm(30)
        assert failure.value.reason == "ModuleNotFoundError: No module named 'missing_warm_dependency'"
        assert supervisor.process.wait(timeout=30) == 1
    finally:
        supervisor.abort()


def test_replicate_warm_refuses_without_the_module_top_launch_guard(tmp_path: Path) -> None:
    from infra.user_runtime import cashnerd_desk_sync

    # Imported as a module, the pre-import guard was never installed: nothing may be warmed.
    marker = tmp_path / "spawned"
    with pytest.raises(SystemExit) as refused:
        cashnerd_desk_sync.main(
            ["replicate-warm", "--ready-fd", "0", "--", sys.executable, "-c", f"open({str(marker)!r}, 'w')"]
        )
    assert refused.value.code == 2
    assert not marker.exists()