"""Backup bundle crypto helpers for encrypted v2 bundles."""

from __future__ import annotations

import base64
import hashlib
import hmac
import importlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from . import crypto_envelope

MAGIC = b"FCLIBDL\x02"
MAGIC_V3 = crypto_envelope.MAGIC
FORMAT_VERSION = 2
# v2 headers carrying ``stamp_version`` 2 stamp ``user_id`` with the owner of the backed-up ledger
# (``backup.ledger_owner``); headers without it predate 2026-11-28 and stamp the caller's id.
OWNER_STAMP_VERSION = 2
_LEGACY_UNOWNED_STAMP = "default"
_AUTH_TAG_LEN = 16
_AES_KEY_LEN = 32
_NONCE_LEN = 12


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _namespace() -> str:
    return str(os.getenv("FINANCE_SECRETS_NAMESPACE") or "finance-cli").strip() or "finance-cli"


def _secrets_backend():
    return importlib.import_module("finance_cli.secrets_backend")


def _key_store() -> Any:
    """Where backup bundle keys and signing keys (current and previous) live for the ledger this process serves.

    For the ledger directory the local program recorded (``local_runtime.env.program_key_file_for``), that program's
    key file, so its backups, verifies and restores run offline whichever process makes them (supervisor, web,
    gateway, stdio MCP, a shell CLI). For any other ledger, the process's ordinary store (``secrets_backend``:
    ``FINANCE_SECRETS_FILE`` if set, else Secrets Manager). The program's key file holds backup keys only; every other
    secret (a legacy ledger key, provider keys) stays in the ordinary store. Both answer ``get_secret``/``put_secret``/
    ``delete_secret``.
    """
    from finance_cli.config import get_data_dir
    from finance_cli.local_runtime.env import program_key_file_for

    store = _secrets_backend()
    program_file = program_key_file_for(get_data_dir())
    return store.KeyFile(program_file) if program_file is not None else store


def _signing_key_ref(user_id: str) -> str:
    return f"{_namespace()}/users/{user_id}/backup-signing-key"


def _previous_signing_key_ref(user_id: str) -> str:
    """The signing key a user's earlier bundles were signed with, kept when the key file already had its own.

    Only ``copy_keys_from_aws`` writes it: bundles made after the local program switched to its key file and before
    the copy are signed with a key the file minted, the older ones with AWS's, and both must keep verifying.
    """
    return f"{_signing_key_ref(user_id)}-previous"


def _bundle_key_ref(user_id: str, bundle_id: str) -> str:
    return f"{_namespace()}/users/{user_id}/backup-keys/{bundle_id}"


COPY_KEYS_COMMAND = "cashnerd backup-keys copy-from-aws"


def _canonical_manifest_payload(manifest: dict[str, Any]) -> bytes:
    payload = dict(manifest)
    payload.pop("signature", None)
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _decode_secret_bytes(*, raw: str | None, label: str) -> bytes:
    if raw is None:
        raise ValueError(f"Missing secret for {label}")
    try:
        decoded = base64.b64decode(raw, validate=True)
    except Exception as exc:
        raise ValueError(f"Secret for {label} is not valid base64") from exc
    if len(decoded) != _AES_KEY_LEN:
        raise ValueError(f"Secret for {label} has unexpected length")
    return decoded


def ensure_signing_key(user_id: str) -> str:
    """Idempotent: create the per-user backup signing key secret if absent."""
    secret_ref = _signing_key_ref(str(user_id))
    store = _key_store()
    existing = store.get_secret(secret_ref, missing_ok=True)
    if existing is not None:
        _decode_secret_bytes(raw=existing, label=secret_ref)
        return secret_ref

    key = os.urandom(_AES_KEY_LEN)
    store.put_secret(
        secret_ref,
        base64.b64encode(key).decode("ascii"),
        description=f"backup signing key for user {user_id}",
    )
    return secret_ref


def sign_manifest(manifest: dict[str, Any], user_id: str) -> dict[str, Any]:
    """Return a signed manifest using the per-user HMAC signing key."""
    resolved_user_id = str(user_id)
    signed_manifest = dict(manifest)
    signed_manifest["user_id"] = resolved_user_id
    secret_ref = ensure_signing_key(resolved_user_id)
    signing_key = _decode_secret_bytes(
        raw=_key_store().get_secret(secret_ref, missing_ok=False),
        label=secret_ref,
    )
    signature_hex = hmac.new(
        signing_key,
        _canonical_manifest_payload(signed_manifest),
        hashlib.sha256,
    ).hexdigest()
    signed_manifest["signature"] = {
        "alg": "HMAC-SHA256",
        "key_ref": secret_ref,
        "signature_hex": signature_hex,
    }
    return signed_manifest


def verify_manifest(manifest: dict[str, Any]) -> bool:
    """Verify the manifest HMAC with the signing key derived from manifest.user_id, or that user's previous one."""
    if not isinstance(manifest, dict):
        return False

    user_id = str(manifest.get("user_id") or "").strip()
    signature = manifest.get("signature")
    if not user_id or not isinstance(signature, dict):
        return False
    if str(signature.get("alg") or "").strip() != "HMAC-SHA256":
        return False

    provided_signature = str(signature.get("signature_hex") or "").strip().lower()
    if not provided_signature:
        return False
    payload = _canonical_manifest_payload(manifest)
    store = _key_store()
    for ref in (_signing_key_ref(user_id), _previous_signing_key_ref(user_id)):
        try:
            raw = store.get_secret(ref, missing_ok=True)
            if raw is None:
                continue
            signing_key = _decode_secret_bytes(raw=raw, label=ref)
        except Exception:
            return False
        computed_signature = hmac.new(signing_key, payload, hashlib.sha256).hexdigest()
        if hmac.compare_digest(computed_signature, provided_signature):
            return True
    return False


def parse_bundle_header(encrypted_bundle_bytes: bytes) -> dict[str, Any]:
    """Parse the plaintext header from a v2 backup bundle."""
    if len(encrypted_bundle_bytes) < len(MAGIC) + 2 + 16 + 4 + _AUTH_TAG_LEN:
        raise ValueError("Backup bundle is truncated")
    if encrypted_bundle_bytes[: len(MAGIC)] != MAGIC:
        raise ValueError("Backup bundle magic mismatch")

    offset = len(MAGIC)
    version = int.from_bytes(encrypted_bundle_bytes[offset : offset + 2], "big")
    offset += 2
    if version != FORMAT_VERSION:
        raise ValueError(f"Unsupported backup bundle version: {version}")

    bundle_uuid = uuid.UUID(bytes=encrypted_bundle_bytes[offset : offset + 16])
    offset += 16
    header_len = int.from_bytes(encrypted_bundle_bytes[offset : offset + 4], "big")
    offset += 4
    header_end = offset + header_len
    if header_end > len(encrypted_bundle_bytes) - _AUTH_TAG_LEN:
        raise ValueError("Backup bundle header is truncated")

    try:
        header = json.loads(encrypted_bundle_bytes[offset:header_end].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Backup bundle header is invalid JSON") from exc
    if not isinstance(header, dict):
        raise ValueError("Backup bundle header must be an object")

    parsed = dict(header)
    parsed["bundle_id"] = str(bundle_uuid)
    parsed["version"] = version
    parsed["header_len"] = header_len
    parsed["payload_offset"] = header_end
    return parsed


def parse_bundle_header_v3(encrypted_bundle_bytes: bytes) -> dict[str, Any]:
    """Parse the plaintext header from a v3 backup bundle."""

    return crypto_envelope.parse_bundle_header_v3(encrypted_bundle_bytes)


def parse_bundle_header_any_version(encrypted_bundle_bytes: bytes) -> dict[str, Any]:
    """Parse a v2 or v3 plaintext bundle header by MAGIC."""

    if encrypted_bundle_bytes[: len(MAGIC)] == MAGIC:
        return parse_bundle_header(encrypted_bundle_bytes)
    if encrypted_bundle_bytes[: len(MAGIC_V3)] == MAGIC_V3:
        return parse_bundle_header_v3(encrypted_bundle_bytes)
    raise ValueError("Backup bundle magic mismatch")


def bundle_owner(header: dict[str, Any]) -> str | None:
    """The user whose ledger a bundle holds, as its plaintext header states it.

    ``None`` for a v2 header written before 2026-11-28 (no ``stamp_version``) stamped 'default':
    the local program's scheduled and pre-migration bundles all fell back to that stamp whatever
    the ledger's tenant, so it names only the key namespace, and the tenant is the embedded
    ledger's ``tenant_marker``. Delete this branch once no such bundle is kept: backup-prune keeps
    nothing past 365 days, so 2027-11-28 for bundles left in place.
    """
    user_id = str(header.get("user_id") or "").strip()
    if (
        header.get("version") == FORMAT_VERSION
        and "stamp_version" not in header
        and user_id == _LEGACY_UNOWNED_STAMP
    ):
        return None
    return user_id


def encrypt_bundle(plaintext_tar_bytes: bytes, user_id: str, bundle_id: str) -> bytes:
    """Encrypt tar bytes with a fresh per-bundle AES-256-GCM DEK."""
    resolved_user_id = str(user_id)
    resolved_bundle_id = str(uuid.UUID(str(bundle_id)))
    dek_secret_ref = _bundle_key_ref(resolved_user_id, resolved_bundle_id)
    dek = os.urandom(_AES_KEY_LEN)
    _key_store().put_secret(
        dek_secret_ref,
        base64.b64encode(dek).decode("ascii"),
        description=f"backup bundle key for user {resolved_user_id} bundle {resolved_bundle_id}",
    )

    nonce = os.urandom(_NONCE_LEN)
    encrypted = AESGCM(dek).encrypt(nonce, plaintext_tar_bytes, None)
    ciphertext = encrypted[:-_AUTH_TAG_LEN]
    auth_tag = encrypted[-_AUTH_TAG_LEN:]
    header = {
        "user_id": resolved_user_id,
        "stamp_version": OWNER_STAMP_VERSION,
        "created_at": _utc_now_iso(),
        "dek_secret_ref": dek_secret_ref,
        "nonce_hex": nonce.hex(),
    }
    header_json = json.dumps(
        header,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return (
        MAGIC
        + FORMAT_VERSION.to_bytes(2, "big")
        + uuid.UUID(resolved_bundle_id).bytes
        + len(header_json).to_bytes(4, "big")
        + header_json
        + ciphertext
        + auth_tag
    )


def encrypt_bundle_v3(
    plaintext_tar_bytes: bytes,
    user_id: str,
    bundle_id: str,
    *,
    mode: str,
    recovery_db_dek_present: bool,
) -> bytes:
    """Encrypt tar bytes using the KMS envelope v3 bundle format."""

    return crypto_envelope.encrypt_bundle_v3(
        plaintext_tar_bytes,
        user_id,
        bundle_id,
        mode=mode,
        recovery_db_dek_present=recovery_db_dek_present,
    )


def decrypt_bundle(encrypted_bundle_bytes: bytes, user_id: str) -> tuple[bytes, dict[str, Any]]:
    """Decrypt a v2 bundle after confirming the header user matches the caller."""
    header = parse_bundle_header(encrypted_bundle_bytes)
    resolved_user_id = str(user_id)
    header_user_id = str(header.get("user_id") or "").strip()
    if header_user_id != resolved_user_id:
        raise ValueError(
            f"Backup bundle belongs to {header_user_id!r}, not {resolved_user_id!r}"
        )

    dek_secret_ref = str(header.get("dek_secret_ref") or "").strip()
    nonce_hex = str(header.get("nonce_hex") or "").strip()
    if not dek_secret_ref or not nonce_hex:
        raise ValueError("Backup bundle header is missing encryption metadata")

    try:
        nonce = bytes.fromhex(nonce_hex)
    except ValueError as exc:
        raise ValueError("Backup bundle nonce is invalid") from exc
    if len(nonce) != _NONCE_LEN:
        raise ValueError("Backup bundle nonce has unexpected length")

    store = _key_store()
    key_file = store.path if isinstance(store, _secrets_backend().KeyFile) else None
    raw_dek = store.get_secret(dek_secret_ref, missing_ok=key_file is not None)
    if raw_dek is None and key_file is not None:
        raise ValueError(
            f"The key for backup bundle {header['bundle_id']} is not in the local key file {key_file}; copy it from "
            f"AWS Secrets Manager with `{COPY_KEYS_COMMAND} --commit` (without --commit it lists the bundles it "
            "would copy), then retry."
        )
    dek = _decode_secret_bytes(raw=raw_dek, label=dek_secret_ref)
    payload_offset = int(header["payload_offset"])
    ciphertext = encrypted_bundle_bytes[payload_offset:-_AUTH_TAG_LEN]
    auth_tag = encrypted_bundle_bytes[-_AUTH_TAG_LEN:]
    if not ciphertext:
        raise ValueError("Backup bundle ciphertext is missing")
    try:
        plaintext = AESGCM(dek).decrypt(nonce, ciphertext + auth_tag, None)
    except InvalidTag as exc:
        raise ValueError("Backup bundle authentication failed") from exc
    return plaintext, header


def decrypt_bundle_v3(encrypted_bundle_bytes: bytes, user_id: str) -> tuple[bytes, dict[str, Any]]:
    """Decrypt a v3 bundle after confirming the header user matches the caller."""

    plaintext = crypto_envelope.decrypt_bundle_v3(encrypted_bundle_bytes, user_id)
    header = crypto_envelope.parse_bundle_header_v3(encrypted_bundle_bytes)
    return plaintext, header


def decrypt_bundle_any_version(encrypted_bundle_bytes: bytes, user_id: str) -> tuple[bytes, dict[str, Any]]:
    """Decrypt a v2 or v3 bundle by MAGIC."""

    if encrypted_bundle_bytes[: len(MAGIC)] == MAGIC:
        return decrypt_bundle(encrypted_bundle_bytes, user_id)
    if encrypted_bundle_bytes[: len(MAGIC_V3)] == MAGIC_V3:
        return decrypt_bundle_v3(encrypted_bundle_bytes, user_id)
    raise ValueError("Backup bundle magic mismatch")


def delete_bundle_key(user_id: str, bundle_id: str) -> None:
    """Schedule the per-bundle DEK for soft deletion."""
    _key_store().delete_secret(
        _bundle_key_ref(str(user_id), str(bundle_id)),
        recovery_window_days=7,
    )


_HEADER_READ_BYTES = 1 << 16


def copy_keys_from_aws(bundle_paths: list[Path], key_file: Path, *, client: Any, commit: bool) -> dict[str, Any]:
    """Copy into ``key_file`` the Secrets Manager keys of ``bundle_paths`` and the signing key of each user they
    belong to (``COPY_KEYS_COMMAND``); a preview unless ``commit``. The result names bundle ids and user ids only.

    Idempotent: a key the file already holds is left alone. When the file already holds a different signing key for a
    user (bundles made after the switch to the key file and before this copy were signed with a key the file minted),
    that key stays current and AWS's goes in as the user's previous key, so bundles signed by either verify. A user
    whose file holds two other signing keys is reported as a conflict and nothing is written for that user.
    """
    from finance_cli.ledger_guard import count_key, write_counts

    store = _secrets_backend()
    target = store.KeyFile(Path(key_file))
    entries: dict[str, str] = {}
    copied: list[str] = []
    present: list[str] = []
    missing_in_aws: list[str] = []
    skipped: list[str] = []
    users: set[str] = set()
    for path in sorted(bundle_paths):
        try:
            with open(path, "rb") as handle:
                header = parse_bundle_header_any_version(handle.read(_HEADER_READ_BYTES))
        except (OSError, ValueError):
            skipped.append(path.name)
            continue
        user_id = str(header.get("user_id") or "").strip()
        if user_id:
            users.add(user_id)
        ref = str(header.get("dek_secret_ref") or "").strip()
        if not ref:  # v3: the bundle key travels wrapped in the bundle itself
            continue
        bundle_id = str(header.get("bundle_id"))
        if target.has(ref):
            present.append(bundle_id)
            continue
        value = store.get_aws_secret(ref, missing_ok=True, client=client)
        if value is None:
            missing_in_aws.append(bundle_id)
            continue
        entries[ref] = value
        copied.append(bundle_id)

    signing: list[dict[str, str]] = []
    for user_id in sorted(users):
        current_ref, previous_ref = _signing_key_ref(user_id), _previous_signing_key_ref(user_id)
        aws_value = store.get_aws_secret(current_ref, missing_ok=True, client=client)
        local_current = target.get_secret(current_ref, missing_ok=True)
        local_previous = target.get_secret(previous_ref, missing_ok=True)
        if aws_value is None:
            outcome = "missing_in_aws"
        elif aws_value in (local_current, local_previous):
            outcome = "present"
        elif local_current is None:
            entries[current_ref] = aws_value
            outcome = count_key("copied", saved=commit)
        elif local_previous is None:
            entries[previous_ref] = aws_value
            outcome = count_key("copied_as_previous", saved=commit)
        else:
            outcome = "conflict"
        signing.append({"user_id": user_id, "signing_key": outcome})

    if commit and entries:
        target.put_many(entries)
    return {
        "key_file": str(key_file),
        **write_counts(
            saved=commit,
            bundle_keys_copied=len(copied),
            signing_keys_copied=len(entries) - len(copied),
        ),
        "bundle_ids": copied,
        "bundle_ids_already_present": present,
        "bundle_ids_missing_in_aws": missing_in_aws,
        "skipped_bundles": skipped,
        "signing_keys": signing,
    }
