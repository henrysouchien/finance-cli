"""Persistent SHA-256 byte index and preview-first agent artifact commands.

``register_artifact`` indexes bytes already stored by a caller, in its transaction.
``resolve_artifact`` verifies the stored size, magic and content hash by default.
"""
from __future__ import annotations

import hashlib
import json
import mimetypes
from pathlib import Path, PurePosixPath
import re
import shlex
import sqlite3
from typing import Any, Mapping

from . import config
from .exceptions import ValidationError
from .ledger_guard import (
    LedgerPlan, LedgerRowChange, canonical_mutation_envelope,
    record_batch, resolve_backup,
)

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def _digest(value: str) -> str:
    if not isinstance(value, str) or not _SHA256.fullmatch(value):
        raise ValueError("sha256 must be 64 lowercase hexadecimal characters")
    return value


def _name(value: str) -> str:
    if not isinstance(value, str) or not value or value in {".", ".."} or any(c in value for c in ("/", "\\", "\x00")):
        raise ValueError("artifact name must be a nonempty filename, not a path")
    return value


def _relative_path(value: str) -> str:
    if not isinstance(value, str) or not value or "\\" in value or "\x00" in value:
        raise ValueError("invalid artifact relative path")
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in value.split("/")):
        raise ValueError("artifact path must stay inside the data directory")
    if len(path.parts) < 2 or path.parts[0] not in {"uploads", "taxdocs"}:
        raise ValueError("artifact path must be inside uploads or taxdocs")
    return path.as_posix()


def _local_path(rel_path: str) -> Path:
    relative = _relative_path(rel_path)
    root = config.get_data_dir().resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_relative_to(root / PurePosixPath(relative).parts[0]):
        raise ValueError("artifact path escapes its storage directory")
    return path


def read_artifact_bytes(conn, artifact: Mapping[str, Any]) -> bytes:
    """Read contained bytes from the local data directory."""
    rel_path = _relative_path(artifact["rel_path"])
    try:
        return _local_path(rel_path).read_bytes()
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"artifact bytes unavailable: {rel_path}") from exc


def write_artifact_bytes(conn, rel_path: str, content: bytes) -> None:
    """Store bytes under uploads/taxdocs; does not mutate or commit the index."""
    path = _local_path(rel_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)


def delete_artifact_bytes(conn, rel_path: str) -> None:
    """Remove contained bytes without changing the index."""
    _local_path(rel_path).unlink(missing_ok=True)


def artifact_magic(data: bytes, name: str) -> str:
    """Sniff bytes, rejecting an HTML/error body masquerading as a named PDF."""
    _name(name)
    if data.startswith(b"%PDF-"):
        return "application/pdf"
    if name.lower().endswith(".pdf"):
        raise ValueError("magic_bytes: named PDF does not start with %PDF-")
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"PK\x03\x04"):
        return "application/zip"
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return "application/octet-stream"
    return mimetypes.guess_type(name)[0] or "text/plain"


def _artifact(row) -> dict[str, Any]:
    result = dict(row)
    result["metadata"] = json.loads(result["metadata_json"])
    return result


def artifact_rel_path(sha256: str, name: str) -> str:
    """Where a stored artifact's bytes live under the data directory: ``uploads/artifacts/<sha256>/<name>``."""
    return f"uploads/artifacts/{sha256}/{name}"


def _record(*, sha256, rel_path, name, size_bytes, magic, metadata=None, producer="agent") -> dict[str, Any]:
    _digest(sha256)
    _name(name)
    rel_path = _relative_path(rel_path)
    if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
        raise ValueError("size_bytes must be a nonnegative integer")
    if not isinstance(magic, str) or not magic:
        raise ValueError("magic must be a nonempty content type")
    if not isinstance(producer, str) or not producer.strip():
        raise ValueError("producer must be a nonempty string")
    if metadata is not None and not isinstance(metadata, Mapping):
        raise ValueError("metadata must be an object")
    return {
        "id": "artifact_" + hashlib.sha256((sha256 + "\x00" + name).encode()).hexdigest(),
        "sha256": sha256, "rel_path": rel_path, "name": name,
        "size_bytes": size_bytes, "magic": magic,
        "producer": producer.strip(),
        "metadata_json": json.dumps(dict(metadata or {}), sort_keys=True, separators=(",", ":")),
    }


def _integrity(artifact: Mapping[str, Any]) -> dict[str, Any]:
    """Check an artifact's stored bytes against its index row: where they are and which check fails first.

    ``path_state`` is ``present``, ``missing``, ``unreadable`` or ``outside_storage``; ``problem`` is the first
    failure (``None`` when the bytes match the indexed size, content type and sha256).
    """
    report: dict[str, Any] = {
        "rel_path": artifact["rel_path"], "path_state": "present",
        "size_bytes_found": None, "magic_found": None, "sha256_found": None, "bytes_match": False, "problem": None,
    }
    try:
        path = _local_path(artifact["rel_path"])
    except ValueError as exc:
        return {**report, "path_state": "outside_storage", "problem": str(exc)}
    try:
        data = path.read_bytes()
    except (OSError, RuntimeError):
        state = "unreadable" if path.exists() else "missing"
        return {**report, "path_state": state, "problem": f"artifact bytes unavailable: {artifact['rel_path']}"}
    report.update(size_bytes_found=len(data), sha256_found=hashlib.sha256(data).hexdigest())
    try:
        report["magic_found"] = artifact_magic(data, artifact["name"])
        magic_problem = None if report["magic_found"] == artifact["magic"] else "artifact integrity: magic mismatch"
    except ValueError as exc:
        magic_problem = str(exc)
    if report["size_bytes_found"] != artifact["size_bytes"]:
        report["problem"] = "artifact integrity: size_bytes mismatch"
    elif magic_problem is not None:
        report["problem"] = magic_problem
    elif report["sha256_found"] != artifact["sha256"]:
        report["problem"] = "artifact integrity: sha256 mismatch"
    report["bytes_match"] = report["problem"] is None
    return report


def _verify(conn, artifact: Mapping[str, Any]) -> None:
    problem = _integrity(artifact)["problem"]
    if problem is not None:
        raise ValueError(problem)


def register_artifact(conn, *, sha256: str, rel_path: str, name: str,
                      size_bytes: int, magic: str, metadata=None, producer: str = "agent") -> dict[str, Any]:
    """Verify and index already-stored bytes; never commit the caller's transaction.

    A duplicate (sha256, name) is an error, even when all metadata matches.
    """
    record = _record(sha256=sha256, rel_path=rel_path, name=name,
                     size_bytes=size_bytes, magic=magic, metadata=metadata, producer=producer)
    if conn.execute("SELECT id FROM agent_artifacts WHERE sha256=? AND name=?", (sha256, name)).fetchone():
        raise ValueError("duplicate artifact (sha256, name)")
    _verify(conn, record)
    columns = tuple(record)
    conn.execute(
        f"INSERT INTO agent_artifacts ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        tuple(record.values()),
    )
    return dict(conn.execute("SELECT * FROM agent_artifacts WHERE id=?", (record["id"],)).fetchone())


def resolve_artifact(conn, sha256: str, *, verify: bool = True) -> dict[str, Any]:
    """Resolve a SHA-256 reference, verifying contained bytes unless opted out."""
    _digest(sha256)
    rows = conn.execute("SELECT * FROM agent_artifacts WHERE sha256=? ORDER BY id", (sha256,)).fetchall()
    if not rows:
        raise ValueError(f"artifact not found: {sha256}")
    failures = []
    for row in rows:
        artifact = _artifact(row)
        _relative_path(artifact["rel_path"])
        if not verify:
            return artifact
        try:
            _verify(conn, artifact)
        except ValueError as exc:
            failures.append(str(exc))
            continue
        artifact["verified"] = True
        return artifact
    raise ValueError("artifact integrity verification failed: " + "; ".join(failures))


def _arg(args, name, default=None):
    return args.get(name, default) if isinstance(args, Mapping) else getattr(args, name, default)


def _select(args, conn) -> dict[str, Any]:
    artifact_id = _arg(args, "id")
    sha256 = _arg(args, "sha256")
    if artifact_id:
        row = conn.execute("SELECT * FROM agent_artifacts WHERE id=?", (artifact_id,)).fetchone()
        if row is None:
            raise ValueError(f"artifact not found: {artifact_id}")
        return _artifact(row)
    if sha256:
        return resolve_artifact(conn, sha256, verify=False)
    raise ValueError("--id or --sha256 is required")


def handle_list(args, conn):
    rows = conn.execute("SELECT * FROM agent_artifacts ORDER BY created_at, id").fetchall()
    artifacts = [_artifact(row) for row in rows]
    if artifacts:
        lines = [f"agent artifact list: {len(artifacts)} indexed artifact(s)"]
        for artifact in artifacts:
            lines.append(
                f"  {artifact['id']}  {artifact['created_at']}  {artifact['name']}  {artifact['size_bytes']} bytes  {artifact['magic']}"
                f"  producer {artifact['producer']}  sha256 {artifact['sha256']}"
            )
    else:
        lines = [
            "agent artifact list: no artifacts indexed.",
            "Next: finance_cli agent artifact put --file <path> --commit --reason '<reason>'",
        ]
    return {"data": {"artifacts": artifacts}, "summary": {"count": len(artifacts)}, "cli_report": "\n".join(lines)}


def _artifact_lines(artifact: Mapping[str, Any]) -> list[str]:
    """The indexed facts of one artifact, as the CLI shows them under a report's first line."""
    return [
        f"  name {artifact['name']}  {artifact['size_bytes']} bytes  {artifact['magic']}  producer {artifact['producer']}"
        f"  created {artifact['created_at']}",
        f"  sha256 {artifact['sha256']}",
        f"  stored at {artifact['rel_path']} (in the finance data directory)",
    ]


def handle_show(args, conn):
    artifact = _select(args, conn)
    lines = [
        f"agent artifact show: {artifact['id']}",
        *_artifact_lines(artifact),
        f"  metadata {json.dumps(artifact['metadata'], sort_keys=True)}",
        f"Next: finance_cli agent artifact verify --id {artifact['id']}",
    ]
    return {"data": {"artifact": artifact}, "cli_report": "\n".join(lines)}


_PATH_STATES = {
    "present": "present",
    "missing": "missing: no file at that path",
    "unreadable": "present but unreadable",
    "outside_storage": "outside the artifact storage directory",
}


def handle_verify(args, conn):
    """Re-read the stored bytes and check them against the index (size, content type, sha256)."""
    artifact = _select(args, conn)
    integrity = _integrity(artifact)
    path_state = _PATH_STATES[integrity["path_state"]]
    if not integrity["bytes_match"]:
        verify = f"finance_cli agent artifact verify --id {artifact['id']}"
        raise ValidationError(
            f"agent artifact verify: the stored bytes do NOT match the index for {artifact['id']} "
            f"({artifact['name']}, sha256 {artifact['sha256']}): {integrity['problem']}; "
            f"stored at {artifact['rel_path']} ({path_state})",
            error_code="artifact_integrity_failed",
            next_steps=[
                f"Restore the original file (the download or a backup) to {artifact['rel_path']} in the finance data "
                f"directory, then check again: {verify}",
                "If no tax document or evidence references it, index it again from the original file: "
                f"finance_cli agent artifact delete --id {artifact['id']} --commit --reason '<why>', then "
                "finance_cli agent artifact put --file '<original file>' --commit --reason '<why>'",
            ],
            context={"artifact_id": artifact["id"], "integrity": integrity},
        )
    artifact["verified"] = True
    lines = [
        f"agent artifact verify: the stored bytes match the index for {artifact['id']}",
        *_artifact_lines(artifact)[:2],
        f"  stored at {artifact['rel_path']} ({path_state}); size, content type and sha256 all match",
    ]
    return {
        "data": {"artifact": artifact, "verified": True, "integrity": integrity},
        "cli_report": "\n".join(lines),
    }


def _require_commit_reason(args):
    reason = str(_arg(args, "reason") or "").strip()
    if _arg(args, "commit", False) and not reason:
        raise ValueError("--reason is required with --commit")
    return reason


def _result(plan, *, commit, batch_id=None, backup_path=None, extra=None, next_command=None):
    payload = canonical_mutation_envelope(
        dry_run=not commit, would_change=len(plan.rows), plan_hash=plan.hash,
        batch_id=batch_id, backup_path=backup_path,
        next_command=None if commit else next_command,
        extra=extra,
    )
    return {"data": payload, "summary": {"dry_run": not commit, "would_change": len(plan.rows)}}


def handle_put(args, conn):
    reason = _require_commit_reason(args)
    files = _arg(args, "file")
    files = [files] if isinstance(files, (str, Path)) else list(files or [])
    if not files:
        raise ValueError("--file is required")
    if len(files) > 1 and _arg(args, "name"):
        raise ValueError("--name requires exactly one file")
    metadata = _arg(args, "metadata")
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    if metadata is not None and not isinstance(metadata, Mapping):
        raise ValueError("metadata must be a JSON object")
    accepted, rejected, pending = [], [], []
    seen = set()
    for filename in files:
        try:
            source = Path(filename).expanduser()
            data = source.read_bytes()
            name = _name(_arg(args, "name") or source.name)
            magic = artifact_magic(data, name)
            sha256 = hashlib.sha256(data).hexdigest()
            key = (sha256, name)
            if key in seen:
                continue
            seen.add(key)
            existing = conn.execute("SELECT * FROM agent_artifacts WHERE sha256=? AND name=?", key).fetchone()
            if existing:
                artifact = _artifact(existing)
                _verify(conn, artifact)
                accepted.append({**artifact, "existing": True})
                continue
            rel_path = artifact_rel_path(sha256, name)
            _local_path(rel_path)
            record = _record(sha256=sha256, rel_path=rel_path, name=name,
                             size_bytes=len(data), magic=magic, metadata=metadata,
                             producer=_arg(args, "producer", "agent"))
            pending.append((record, data))
            accepted.append({**record, "metadata": dict(metadata or {}), "existing": False})
        except (OSError, ValueError) as exc:
            if len(files) == 1:
                raise ValueError(str(exc)) from exc
            rejected.append({"file": str(filename), "reason": str(exc)})
    plan = LedgerPlan("agent.artifact.put", reason=reason, rows=[
        LedgerRowChange("agent_artifacts", record["id"], new=record) for record, _ in pending
    ])
    extra = {"artifacts": accepted, "rejected": rejected,
             "idempotency": "Existing (sha256, name) entries are verified and returned without writes."}
    if not _arg(args, "commit", False) or not pending:
        command = ["finance_cli", "agent", "artifact", "put", "--file", *map(str, files)]
        if _arg(args, "name"):
            command.extend(["--name", _arg(args, "name")])
        if metadata is not None:
            command.extend(["--metadata", json.dumps(dict(metadata), sort_keys=True)])
        if _arg(args, "producer", "agent") != "agent":
            command.extend(["--producer", _arg(args, "producer")])
        command.extend(["--commit", "--reason", reason or "<reason>"])
        return _put_result(_result(plan, commit=bool(_arg(args, "commit", False)), extra=extra,
                                   next_command=shlex.join(command)))
    backup_path = resolve_backup(conn)
    conn.execute("SAVEPOINT artifact_put")
    try:
        for record, data in pending:
            write_artifact_bytes(conn, record["rel_path"], data)
            register_artifact(conn, sha256=record["sha256"], rel_path=record["rel_path"],
                              name=record["name"], size_bytes=record["size_bytes"],
                              magic=record["magic"], metadata=metadata, producer=record["producer"])
        batch_id = record_batch(conn, plan, plan.rows, backup_path=backup_path)
        conn.execute("RELEASE artifact_put")
        conn.commit()
    except Exception:
        conn.execute("ROLLBACK TO artifact_put")
        conn.execute("RELEASE artifact_put")
        raise
    return _put_result(_result(plan, commit=True, batch_id=batch_id, backup_path=backup_path, extra=extra))


def _put_result(result):
    """``agent artifact put``'s result with a readable report of each file: stored, already indexed, or rejected."""
    data = result["data"]
    artifacts, rejected = data["artifacts"], data["rejected"]
    new = sum(1 for artifact in artifacts if not artifact["existing"])
    counts = f"{len(artifacts) - new} already indexed, {len(rejected)} rejected"
    if data["dry_run"]:
        head = f"[PREVIEW] agent artifact put: would store {new} new file(s); {counts}. Nothing saved."
    elif data["batch_id"] is None:
        head = f"agent artifact put: nothing new to store; {counts}."
    else:
        head = f"agent artifact put: stored {new} new file(s) as {data['batch_id']}; {counts}."
    lines = [head]
    for artifact in artifacts:
        state = "indexed" if artifact["existing"] else ("new" if data["dry_run"] else "stored")
        lines.append(f"  {state:<8} {artifact['name']}  {artifact['size_bytes']} bytes  sha256 {artifact['sha256']}")
    lines.extend(f"  rejected {item['file']}: {item['reason']}" for item in rejected)
    if data["next"] and new:
        lines.append(f"Next: {data['next']}")
    return {**result, "cli_report": "\n".join(lines)}


def handle_delete(args, conn):
    reason = _require_commit_reason(args)
    artifact = _select(args, conn)
    # Delete only index metadata: bytes remain for ledger undo and any external
    # SHA-256 references. Byte retention is independent of index registration.
    row = {key: value for key, value in artifact.items() if key != "metadata"}
    plan = LedgerPlan("agent.artifact.delete", reason=reason, rows=[
        LedgerRowChange("agent_artifacts", artifact["id"], old=row)
    ])
    extra = {"artifact": artifact, "bytes_retained": True}
    kept = f"its bytes stay at {artifact['rel_path']} for ledger undo and any sha256 reference"
    if not _arg(args, "commit", False):
        next_command = shlex.join(["finance_cli", "agent", "artifact", "delete",
                                   "--id", artifact["id"], "--commit", "--reason", reason or "<reason>"])
        result = _result(plan, commit=False, extra=extra, next_command=next_command)
        lines = [
            f"[PREVIEW] agent artifact delete: would remove the index entry {artifact['id']}; {kept}. Nothing saved.",
            *_artifact_lines(artifact)[:2],
            f"Next: {next_command}",
        ]
        return {**result, "cli_report": "\n".join(lines)}
    from .ledger_guard import commit_plan
    try:
        payload = commit_plan(conn, plan, extra=extra)
    except sqlite3.IntegrityError as exc:
        if str(exc) != "artifact_referenced":
            raise
        raise ValidationError(
            "Artifact is referenced by tax documents, source evidence or a transaction's linked evidence; cannot delete its byte index",
            error_code="artifact_referenced",
            next_steps=[f"finance_cli agent artifact show --id {artifact['id']}"],
            context={"artifact_id": artifact["id"], "sha256": artifact["sha256"]},
        ) from exc
    lines = [
        f"agent artifact delete: removed the index entry {artifact['id']} as {payload['batch_id']}; {kept}.",
        *_artifact_lines(artifact)[:2],
    ]
    return {"data": payload, "summary": {"dry_run": False, "would_change": 1}, "cli_report": "\n".join(lines)}


def register(agent_sub, format_parent) -> None:
    """Register beneath the existing agent parser (MCP exposure is separate)."""
    parser = agent_sub.add_parser("artifact", parents=[format_parent], help="Persistent verified artifact byte index")
    sub = parser.add_subparsers(dest="artifact_action", required=True)
    put = sub.add_parser("put", parents=[format_parent], help="Index files (preview by default)")
    put.add_argument("--file", nargs="+", required=True)
    put.add_argument("--name")
    put.add_argument("--producer", default="agent", help="Identity of the byte producer")
    put.add_argument("--metadata", help="JSON metadata object; not used as verification evidence")
    put.add_argument("--commit", action="store_true")
    put.add_argument("--reason")
    put.set_defaults(func=handle_put, command_name="agent.artifact.put")
    listing = sub.add_parser("list", parents=[format_parent])
    listing.set_defaults(func=handle_list, command_name="agent.artifact.list")
    for action, handler in (("show", handle_show), ("verify", handle_verify), ("delete", handle_delete)):
        leaf = sub.add_parser(
            action, parents=[format_parent],
            help="Delete index entry; retain bytes for ledger undo" if action == "delete" else f"{action.title()} an artifact",
        )
        selector = leaf.add_mutually_exclusive_group(required=True)
        selector.add_argument("--id")
        selector.add_argument("--sha256")
        if action == "delete":
            leaf.add_argument("--commit", action="store_true")
            leaf.add_argument("--reason")
        leaf.set_defaults(func=handler, command_name=f"agent.artifact.{action}")
