"""Secret storage shared by finance_cli modules: AWS Secrets Manager, or one local file when selected.

``FINANCE_SECRETS_FILE`` names a JSON file (mode 0600) that takes Secrets Manager's place for the whole
process: tests, the isolated instance and offline use keep their keys there and never reach AWS. Unset,
the default, is Secrets Manager. The file has no soft delete: ``delete_secret`` removes the entry.

``KeyFile`` is that file as a store with this module's interface; ``backup_crypto._key_store`` also uses it for the
local program's backup key file, which holds backup keys only.
"""

from __future__ import annotations

import fcntl
import importlib
import json
import logging
import os
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)

_DEFAULT_REGION = "us-east-1"
_DEFAULT_RECOVERY_WINDOW_DAYS = 7
_client: Any | None = None


class KeyFile:
    """Secrets as one JSON object (mode 0600 in a 0700 directory, replaced atomically), answering this module's
    ``get_secret``/``describe_secret``/``put_secret``/``delete_secret``/``restore_secret``; writes are
    read-modify-write under an flock on ``<file>.lock``. No descriptions, no soft delete."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _read(self) -> dict[str, str]:
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}

    @contextmanager
    def _locked(self) -> Iterator[dict[str, str]]:
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        lock_fd = os.open(f"{self.path}.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            data = self._read()
            yield data
            staged = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
            fd = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(data, handle, indent=2, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(staged, self.path)
        finally:
            os.close(lock_fd)

    def get_secret(self, secret_name: str, *, missing_ok: bool = False) -> str | None:
        value = self._read().get(secret_name)
        if value is None and not missing_ok:
            raise RuntimeError(f"Failed to retrieve secret {secret_name}")
        return value

    def describe_secret(self, secret_name: str, *, missing_ok: bool = False) -> dict[str, Any] | None:
        if secret_name in self._read():
            return {"Name": secret_name}
        if missing_ok:
            return None
        raise RuntimeError(f"Failed to describe secret {secret_name}")

    def put_secret(self, secret_name: str, value: str, *, description: str | None = None) -> None:
        del description
        with self._locked() as data:
            data[secret_name] = value

    def put_many(self, entries: dict[str, str]) -> None:
        with self._locked() as data:
            data.update(entries)

    def has(self, secret_name: str) -> bool:
        return secret_name in self._read()

    def delete_secret(
        self,
        secret_name: str,
        recovery_window_days: int = _DEFAULT_RECOVERY_WINDOW_DAYS,
        *,
        force: bool = False,
    ) -> None:
        del recovery_window_days, force
        with self._locked() as data:
            data.pop(secret_name, None)

    def restore_secret(self, secret_name: str) -> None:
        if secret_name not in self._read():
            raise RuntimeError(f"Failed to restore secret {secret_name}")


def _file_secrets() -> KeyFile | None:
    raw = str(os.getenv("FINANCE_SECRETS_FILE") or "").strip()
    return KeyFile(Path(raw).expanduser()) if raw else None


def _region() -> str:
    return str(os.getenv("AWS_REGION") or _DEFAULT_REGION).strip() or _DEFAULT_REGION


def _get_client() -> Any:
    global _client
    if _client is None:
        _client = importlib.import_module("boto3").client("secretsmanager", region_name=_region())
    return _client


def aws_client(env_values: dict[str, str]) -> Any:
    """A Secrets Manager client of its own, for copying the local program's backup keys out of AWS.

    Credentials are ``env_values``'s ``AWS_ACCESS_KEY_ID``/``AWS_SECRET_ACCESS_KEY`` (and ``AWS_SESSION_TOKEN``) when
    it has both, else boto3's default chain; the region is its ``AWS_REGION``, else the one ``_get_client`` uses, so
    it reads where this module wrote.
    """
    has_keys = bool(env_values.get("AWS_ACCESS_KEY_ID") and env_values.get("AWS_SECRET_ACCESS_KEY"))
    session = importlib.import_module("boto3").session.Session(
        aws_access_key_id=env_values["AWS_ACCESS_KEY_ID"] if has_keys else None,
        aws_secret_access_key=env_values["AWS_SECRET_ACCESS_KEY"] if has_keys else None,
        aws_session_token=(env_values.get("AWS_SESSION_TOKEN") or None) if has_keys else None,
    )
    return session.client("secretsmanager", region_name=str(env_values.get("AWS_REGION") or "").strip() or _region())


def _client_error_code(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Code") or "").strip()


def _client_error_message(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Message") or "").strip()


def _scheduled_for_deletion(exc: ClientError) -> bool:
    if _client_error_code(exc) != "InvalidRequestException":
        return False
    message = _client_error_message(exc).lower()
    return "scheduled for deletion" in message or "marked for deletion" in message or "marked deleted" in message


def _restore_if_deleted(client: Any, secret_name: str) -> None:
    try:
        response = client.describe_secret(SecretId=secret_name)
    except ClientError:
        return
    except BotoCoreError:
        return
    if response.get("DeletedDate") is not None:
        restore_secret(secret_name)


def get_secret(secret_name: str, *, missing_ok: bool = False) -> str | None:
    """Return a plaintext secret string from the selected store."""
    local = _file_secrets()
    if local is not None:
        return local.get_secret(secret_name, missing_ok=missing_ok)
    return get_aws_secret(secret_name, missing_ok=missing_ok)


def get_aws_secret(secret_name: str, *, missing_ok: bool = False, client: Any | None = None) -> str | None:
    """Read ``secret_name`` from Secrets Manager, through ``client`` when given (copying keys out of AWS)."""
    client = client if client is not None else _get_client()
    try:
        response = client.get_secret_value(SecretId=secret_name)
    except ClientError as exc:
        code = _client_error_code(exc)
        if missing_ok and code == "ResourceNotFoundException":
            return None
        if missing_ok and _scheduled_for_deletion(exc):
            return None
        raise RuntimeError(f"Failed to retrieve secret {secret_name}") from exc
    except BotoCoreError as exc:
        raise RuntimeError(f"Failed to retrieve secret {secret_name}") from exc

    raw = response.get("SecretString")
    if raw is None:
        return None
    return str(raw)


def describe_secret(secret_name: str, *, missing_ok: bool = False) -> dict[str, Any] | None:
    """Return secret metadata without reading the secret value."""
    local = _file_secrets()
    if local is not None:
        return local.describe_secret(secret_name, missing_ok=missing_ok)
    client = _get_client()
    try:
        response = client.describe_secret(SecretId=secret_name)
    except ClientError as exc:
        if missing_ok and _client_error_code(exc) == "ResourceNotFoundException":
            return None
        raise RuntimeError(f"Failed to describe secret {secret_name}") from exc
    except BotoCoreError as exc:
        raise RuntimeError(f"Failed to describe secret {secret_name}") from exc
    return dict(response)


def put_secret(secret_name: str, value: str, *, description: str | None = None) -> None:
    """Create or update a secret, restoring soft-deleted entries when needed."""
    local = _file_secrets()
    if local is not None:
        local.put_secret(secret_name, value)
        return
    client = _get_client()
    create_kwargs: dict[str, Any] = {
        "Name": secret_name,
        "SecretString": value,
    }
    if description is not None:
        create_kwargs["Description"] = description

    try:
        client.create_secret(**create_kwargs)
        return
    except ClientError as exc:
        code = _client_error_code(exc)
        if _scheduled_for_deletion(exc):
            restore_secret(secret_name)
        elif code == "ResourceExistsException":
            _restore_if_deleted(client, secret_name)
        else:
            raise RuntimeError(f"Failed to store secret {secret_name}") from exc
    except BotoCoreError as exc:
        raise RuntimeError(f"Failed to store secret {secret_name}") from exc

    try:
        if description is not None:
            client.update_secret(
                SecretId=secret_name,
                SecretString=value,
                Description=description,
            )
        else:
            client.put_secret_value(SecretId=secret_name, SecretString=value)
    except ClientError as exc:
        if _scheduled_for_deletion(exc):
            restore_secret(secret_name)
            if description is not None:
                client.update_secret(
                    SecretId=secret_name,
                    SecretString=value,
                    Description=description,
                )
            else:
                client.put_secret_value(SecretId=secret_name, SecretString=value)
            return
        raise RuntimeError(f"Failed to store secret {secret_name}") from exc
    except BotoCoreError as exc:
        raise RuntimeError(f"Failed to store secret {secret_name}") from exc


def delete_secret(
    secret_name: str,
    recovery_window_days: int = _DEFAULT_RECOVERY_WINDOW_DAYS,
    *,
    force: bool = False,
) -> None:
    """Delete a secret, defaulting to a soft-delete recovery window."""
    local = _file_secrets()
    if local is not None:
        local.delete_secret(secret_name)
        return
    client = _get_client()
    kwargs: dict[str, Any] = {"SecretId": secret_name}
    if force:
        kwargs["ForceDeleteWithoutRecovery"] = True
    else:
        kwargs["RecoveryWindowInDays"] = int(recovery_window_days)

    try:
        client.delete_secret(**kwargs)
    except ClientError as exc:
        code = _client_error_code(exc)
        if code == "ResourceNotFoundException" or _scheduled_for_deletion(exc):
            return
        raise RuntimeError(f"Failed to delete secret {secret_name}") from exc
    except BotoCoreError as exc:
        raise RuntimeError(f"Failed to delete secret {secret_name}") from exc


def restore_secret(secret_name: str) -> None:
    """Restore a secret that is pending deletion."""
    local = _file_secrets()
    if local is not None:
        local.restore_secret(secret_name)
        return
    client = _get_client()
    try:
        client.restore_secret(SecretId=secret_name)
    except ClientError as exc:
        raise RuntimeError(f"Failed to restore secret {secret_name}") from exc
    except BotoCoreError as exc:
        raise RuntimeError(f"Failed to restore secret {secret_name}") from exc
