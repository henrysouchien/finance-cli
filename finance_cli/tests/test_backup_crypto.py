from __future__ import annotations

import base64
import hashlib
import hmac
import json
import stat
import uuid

import pytest
import boto3
from moto import mock_aws

from finance_cli import backup_crypto, crypto_envelope, secrets_backend
from finance_cli.exceptions import InvalidCiphertextError


@pytest.fixture(autouse=True)
def _mock_backup_secrets(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("FINANCE_SECRETS_NAMESPACE", "finance-cli-test")
    secrets_backend._client = None
    with mock_aws():
        key_arn = boto3.client("kms", region_name="us-east-1").create_key(Description="test")["KeyMetadata"]["Arn"]
        monkeypatch.setenv("FINANCE_CLI_KMS_KEY_ARN", key_arn)
        yield
    secrets_backend._client = None


def _manifest(*, user_id: str = "alice") -> dict:
    return {
        "schema_version": 2,
        "bundle_id": str(uuid.uuid4()),
        "user_id": user_id,
        "created_at": "2026-04-15T12:34:56Z",
        "finance_cli_version": "1.2.3",
        "sqlcipher_db": True,
        "db_integrity_check": "ok",
        "migration_version": 73,
        "files": [
            {"path": "finance.db", "size_bytes": 12345},
            {"path": "rules.yaml", "size_bytes": 42},
        ],
    }


def _canonical_manifest_payload(manifest: dict) -> bytes:
    payload = dict(manifest)
    payload.pop("signature", None)
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _header_bounds(bundle: bytes) -> tuple[int, int, int]:
    header_len_offset = len(backup_crypto.MAGIC_V3) + 2 + 16
    header_offset = header_len_offset + 4
    header_len = int.from_bytes(bundle[header_len_offset:header_offset], "big")
    return header_len_offset, header_offset, header_offset + header_len


def _canonical_header(header: dict) -> bytes:
    return json.dumps(
        header,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def _replace_v3_header(bundle: bytes, header: dict) -> bytes:
    header_len_offset, _header_offset, header_end = _header_bounds(bundle)
    header_json = _canonical_header(header)
    return (
        bundle[:header_len_offset]
        + len(header_json).to_bytes(4, "big")
        + header_json
        + bundle[header_end:]
    )


def test_encrypt_decrypt_roundtrip() -> None:
    bundle_id = str(uuid.uuid4())
    encrypted = backup_crypto.encrypt_bundle(b"test tar bytes", "alice", bundle_id)

    plaintext, header = backup_crypto.decrypt_bundle(encrypted, "alice")

    assert plaintext == b"test tar bytes"
    assert header["user_id"] == "alice"
    assert header["bundle_id"] == bundle_id
    assert header["dek_secret_ref"] == f"finance-cli-test/users/alice/backup-keys/{bundle_id}"


def test_encrypt_decrypt_v3_roundtrip() -> None:
    bundle_id = str(uuid.uuid4())
    encrypted = backup_crypto.encrypt_bundle_v3(
        b"test tar bytes",
        "alice",
        bundle_id,
        mode="portable",
        recovery_db_dek_present=True,
    )

    plaintext, header = backup_crypto.decrypt_bundle_v3(encrypted, "alice")

    assert encrypted[: len(backup_crypto.MAGIC_V3)] == backup_crypto.MAGIC_V3
    assert plaintext == b"test tar bytes"
    assert header["user_id"] == "alice"
    assert header["bundle_id"] == bundle_id
    assert header["mode"] == "portable"
    assert header["recovery_db_dek_present"] is True


def test_decrypt_bundle_any_version_dispatches_by_magic() -> None:
    v2 = backup_crypto.encrypt_bundle(b"v2 tar bytes", "alice", str(uuid.uuid4()))
    v3 = backup_crypto.encrypt_bundle_v3(
        b"v3 tar bytes",
        "alice",
        str(uuid.uuid4()),
        mode="compact",
        recovery_db_dek_present=False,
    )

    assert backup_crypto.decrypt_bundle_any_version(v2, "alice")[0] == b"v2 tar bytes"
    assert backup_crypto.decrypt_bundle_any_version(v3, "alice")[0] == b"v3 tar bytes"


@pytest.mark.parametrize(
    ("mode", "recovery_present"),
    [("portable", True), ("compact", False)],
)
def test_v3_mode_round_trips(mode: str, recovery_present: bool) -> None:
    encrypted = backup_crypto.encrypt_bundle_v3(
        b"test tar bytes",
        "alice",
        str(uuid.uuid4()),
        mode=mode,
        recovery_db_dek_present=recovery_present,
    )

    _plaintext, header = backup_crypto.decrypt_bundle_v3(encrypted, "alice")

    assert header["mode"] == mode
    assert header["recovery_db_dek_present"] is recovery_present


@pytest.mark.parametrize(
    ("field", "value"),
    [("mode", "compacu"), ("recovery_db_dek_present", True)],
)
def test_v3_aad_authenticates_mode_and_recovery_fields(field: str, value) -> None:
    encrypted = backup_crypto.encrypt_bundle_v3(
        b"test tar bytes",
        "alice",
        str(uuid.uuid4()),
        mode="compact",
        recovery_db_dek_present=False,
    )
    header = backup_crypto.parse_bundle_header_v3(encrypted)
    header.pop("bundle_id")
    header.pop("version")
    header.pop("header_len")
    header.pop("payload_offset")
    header[field] = value
    tampered = _replace_v3_header(encrypted, header)

    with pytest.raises(InvalidCiphertextError):
        crypto_envelope.decrypt_bundle_v3(tampered, "alice")


def test_tampered_ciphertext_rejected() -> None:
    encrypted = bytearray(backup_crypto.encrypt_bundle(b"abcdef", "alice", str(uuid.uuid4())))
    encrypted[-17] ^= 0x01

    with pytest.raises(ValueError, match="authentication failed"):
        backup_crypto.decrypt_bundle(bytes(encrypted), "alice")


def test_tampered_manifest_rejected() -> None:
    manifest = backup_crypto.sign_manifest(_manifest(), "alice")
    manifest["migration_version"] = 999

    assert backup_crypto.verify_manifest(manifest) is False


def test_header_user_mismatch_rejected() -> None:
    encrypted = backup_crypto.encrypt_bundle(b"abcdef", "alice", str(uuid.uuid4()))

    with pytest.raises(ValueError, match="belongs to"):
        backup_crypto.decrypt_bundle(encrypted, "bob")


def test_signing_key_created_on_first_backup() -> None:
    secret_ref = "finance-cli-test/users/alice/backup-signing-key"
    assert secrets_backend.get_secret(secret_ref, missing_ok=True) is None

    manifest = backup_crypto.sign_manifest(_manifest(), "alice")

    assert manifest["signature"]["key_ref"] == secret_ref
    assert secrets_backend.get_secret(secret_ref, missing_ok=True) is not None


def test_verify_uses_manifest_user_id_not_signature_key_ref() -> None:
    alice_ref = backup_crypto.ensure_signing_key("alice")
    mallory_ref = backup_crypto.ensure_signing_key("mallory")
    alice_key = base64.b64decode(secrets_backend.get_secret(alice_ref), validate=True)
    mallory_key = base64.b64decode(secrets_backend.get_secret(mallory_ref), validate=True)
    assert alice_key != mallory_key

    attack_manifest = _manifest(user_id="alice")
    attack_manifest["signature"] = {
        "alg": "HMAC-SHA256",
        "key_ref": mallory_ref,
        "signature_hex": hmac.new(
            mallory_key,
            _canonical_manifest_payload(attack_manifest),
            hashlib.sha256,
        ).hexdigest(),
    }

    assert backup_crypto.verify_manifest(attack_manifest) is False


def _aws_era_bundles(tmp_path, monkeypatch: pytest.MonkeyPatch, count: int) -> tuple[list, dict]:
    """Bundles (and a manifest) made while their keys went to Secrets Manager, as files in a backups dir."""
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(tmp_path / "no-program"))
    monkeypatch.delenv("FINANCE_SECRETS_FILE", raising=False)
    backups = tmp_path / "backups"
    backups.mkdir()
    paths = []
    for index in range(count):
        path = backups / f"finance_backup_{index}.bundle"
        path.write_bytes(backup_crypto.encrypt_bundle(b"tar %d" % index, "default", str(uuid.uuid4())))
        paths.append(path)
    return paths, backup_crypto.sign_manifest(_manifest(user_id="default"), "default")


def _bundle_id(path) -> str:
    return backup_crypto.parse_bundle_header(path.read_bytes())["bundle_id"]


def _program_serving(tmp_path, monkeypatch: pytest.MonkeyPatch):
    """The local program at ``state`` recorded ``ledger`` at its last writable start (``supervisor._pin_local_env``)
    and this process serves that ledger; returns the program's key file."""
    from finance_cli.local_runtime import env as lr_env

    state, ledger = tmp_path / "state", tmp_path / "ledger"
    ledger.mkdir(exist_ok=True)
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(state))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(ledger))
    lr_env.load_or_init_config(lr_env.get_state_dir(), data_dir=ledger)
    return lr_env.backup_key_file(state)


def test_copy_keys_from_aws_previews_then_copies_once(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, manifest = _aws_era_bundles(tmp_path, monkeypatch, 2)
    (tmp_path / "backups" / "notes.bundle").write_bytes(b"not a bundle")
    bundles = sorted((tmp_path / "backups").glob("*.bundle"))
    key_file = _program_serving(tmp_path, monkeypatch)
    client = secrets_backend._get_client()
    ids = sorted(_bundle_id(path) for path in paths)
    aws_values = [
        client.get_secret_value(SecretId=name)["SecretString"]
        for name in [f"finance-cli-test/users/default/backup-keys/{bundle_id}" for bundle_id in ids]
        + ["finance-cli-test/users/default/backup-signing-key"]
    ]

    preview = backup_crypto.copy_keys_from_aws(bundles, key_file, client=client, commit=False)

    assert preview["saved"] is False
    assert (preview["would_copy_bundle_keys"], preview["would_copy_signing_keys"]) == (2, 1)
    assert sorted(preview["bundle_ids"]) == ids
    assert preview["signing_keys"] == [{"user_id": "default", "signing_key": "would_copy"}]
    assert preview["skipped_bundles"] == ["notes.bundle"]
    assert not key_file.exists()
    assert not any(value in json.dumps(preview) for value in aws_values)

    committed = backup_crypto.copy_keys_from_aws(bundles, key_file, client=client, commit=True)

    assert committed["saved"] is True
    assert (committed["bundle_keys_copied"], committed["signing_keys_copied"]) == (2, 1)
    assert stat.S_IMODE(key_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(key_file.parent.stat().st_mode) == 0o700
    again = backup_crypto.copy_keys_from_aws(bundles, key_file, client=client, commit=True)
    assert (again["bundle_keys_copied"], again["signing_keys_copied"]) == (0, 0)
    assert sorted(again["bundle_ids_already_present"]) == ids
    assert again["signing_keys"] == [{"user_id": "default", "signing_key": "present"}]

    # From here the key file alone opens and verifies the bundles made while the keys were in AWS.
    monkeypatch.setattr(secrets_backend, "_get_client", lambda: pytest.fail("reached Secrets Manager"))
    for index, path in enumerate(paths):
        assert backup_crypto.decrypt_bundle(path.read_bytes(), "default")[0] == b"tar %d" % index
    assert backup_crypto.verify_manifest(manifest) is True


def test_bundles_signed_before_and_after_the_copy_both_verify(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A bundle made after the switch to the key file but before the copy is signed with a key the file minted: the
    copy keeps that key current and adds AWS's as the previous one."""
    paths, aws_manifest = _aws_era_bundles(tmp_path, monkeypatch, 1)
    client = secrets_backend._get_client()
    key_file = _program_serving(tmp_path, monkeypatch)
    before_copy = backup_crypto.sign_manifest(_manifest(user_id="default"), "default")
    assert backup_crypto.verify_manifest(aws_manifest) is False

    report = backup_crypto.copy_keys_from_aws(paths, key_file, client=client, commit=True)

    assert report["signing_keys"] == [{"user_id": "default", "signing_key": "copied_as_previous"}]
    after_copy = backup_crypto.sign_manifest(_manifest(user_id="default"), "default")
    for manifest in (aws_manifest, before_copy, after_copy):
        assert backup_crypto.verify_manifest(manifest) is True
    again = backup_crypto.copy_keys_from_aws(paths, key_file, client=client, commit=True)
    assert again["signing_keys"] == [{"user_id": "default", "signing_key": "present"}]
    assert again["signing_keys_copied"] == 0


def test_bundle_key_missing_from_the_key_file_names_the_copy_command(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, _manifest_unused = _aws_era_bundles(tmp_path, monkeypatch, 1)
    key_file = _program_serving(tmp_path, monkeypatch)

    with pytest.raises(ValueError) as excinfo:
        backup_crypto.decrypt_bundle(paths[0].read_bytes(), "default")

    assert str(excinfo.value) == (
        f"The key for backup bundle {_bundle_id(paths[0])} is not in the local key file {key_file}; copy it from AWS "
        "Secrets Manager with `cashnerd backup-keys copy-from-aws --commit` (without --commit it lists the bundles "
        "it would copy), then retry."
    )

    # Any other ledger keeps the ordinary store and its own error: the copy command fills only the program's file.
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path / "other"))
    monkeypatch.setenv("FINANCE_SECRETS_FILE", str(tmp_path / "ordinary.json"))
    with pytest.raises(RuntimeError, match="Failed to retrieve secret"):
        backup_crypto.decrypt_bundle(paths[0].read_bytes(), "default")


def test_backup_keys_of_other_ledgers_and_hosts_without_the_program_stay_in_secrets_manager(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("FINANCE_SECRETS_FILE", raising=False)
    key_file = _program_serving(tmp_path, monkeypatch)
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path / "other"))
    backup_crypto.ensure_signing_key("7")

    # The hosted web host and a private runtime: no local program state dir at all.
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(tmp_path / "no-program"))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path / "ledger"))
    bundle_id = str(uuid.uuid4())
    backup_crypto.encrypt_bundle(b"tar", "8", bundle_id)

    names = {entry["Name"] for entry in secrets_backend._get_client().list_secrets()["SecretList"]}
    assert names == {"finance-cli-test/users/7/backup-signing-key", f"finance-cli-test/users/8/backup-keys/{bundle_id}"}
    assert not key_file.exists()
    assert not (tmp_path / "no-program").exists()
