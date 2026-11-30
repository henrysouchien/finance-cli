from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

import finance_cli.mcp_server as mcp_server
from finance_cli.commands import ingest
from finance_cli.user_context import UserContext, reset_user_context, set_user_context


@contextmanager
def _upload_context(
    tmp_path: Path, uploads: Path, *, local_mode: bool = False
) -> Iterator[None]:
    token = set_user_context(
        UserContext.from_paths(
            db_path=tmp_path / "finance.db",
            uploads_dir=uploads,
            local_mode=local_mode,
        )
    )
    try:
        yield
    finally:
        reset_user_context(token)


@pytest.fixture()
def hosted_uploads(tmp_path: Path) -> Iterator[Path]:
    uploads = tmp_path / "uploads"
    uploads.mkdir()
    with _upload_context(tmp_path, uploads):
        yield uploads


@pytest.mark.parametrize("path_kind", ["absolute", "traversal", "symlink"])
def test_ingest_batch_rejects_directory_outside_hosted_uploads(
    tmp_path: Path,
    hosted_uploads: Path,
    path_kind: str,
) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    if path_kind == "traversal":
        supplied = hosted_uploads / ".." / outside.name
    elif path_kind == "symlink":
        supplied = hosted_uploads / "external"
        supplied.symlink_to(outside, target_is_directory=True)
    else:
        supplied = outside
    validate = Mock(wraps=mcp_server._validate_upload_path)

    with pytest.raises(ValueError, match="within the user uploads directory"):
        ingest.validate_ingest_batch_paths(str(supplied), validate_path=validate)

    validate.assert_called_once_with(str(supplied))


@pytest.mark.parametrize("map_kind", ["list", "path", "none"])
def test_ingest_batch_validates_hosted_paths_and_preserves_inline_map(
    hosted_uploads: Path,
    map_kind: str,
) -> None:
    folder = hosted_uploads / "statements"
    folder.mkdir()
    routes = [
        {
            "match": {"last4": "1234", "filename_glob": "checking*.pdf"},
            "account_id": "acct-checking",
        }
    ]
    map_file = hosted_uploads / "routes.json"
    map_file.write_text(json.dumps(routes), encoding="utf-8")
    account_map = (
        routes if map_kind == "list" else str(map_file) if map_kind == "path" else None
    )
    run_record = hosted_uploads / "run-record.json"
    validate = Mock(wraps=mcp_server._validate_upload_path)

    result = ingest.validate_ingest_batch_paths(
        str(folder / ".." / folder.name),
        account_map=account_map,
        run_record_out=str(run_record),
        validate_path=validate,
    )

    assert result == {
        "dir": str(folder.resolve()),
        "account_map": routes if map_kind == "list" else (
            str(map_file.resolve()) if map_kind == "path" else None
        ),
        "run_record_out": str(run_record.resolve()),
    }
    if map_kind == "list":
        assert result["account_map"] is routes
    validate.assert_any_call(str(folder / ".." / folder.name))
    validate.assert_any_call(str(run_record))
    if map_kind == "path":
        validate.assert_any_call(str(map_file))
    assert validate.call_count == (3 if map_kind == "path" else 2)
    assert not run_record.exists()


def test_ingest_batch_omitted_auxiliary_paths_remain_none(hosted_uploads: Path) -> None:
    validate = Mock(wraps=mcp_server._validate_upload_path)

    result = ingest.validate_ingest_batch_paths(str(hosted_uploads), validate_path=validate)

    assert result == {
        "dir": str(hosted_uploads.resolve()),
        "account_map": None,
        "run_record_out": None,
    }
    validate.assert_called_once_with(str(hosted_uploads))


@pytest.mark.parametrize("field", ["account_map", "run_record_out"])
@pytest.mark.parametrize("path_kind", ["absolute", "traversal", "symlink"])
def test_ingest_batch_rejects_external_auxiliary_paths(
    tmp_path: Path,
    hosted_uploads: Path,
    field: str,
    path_kind: str,
) -> None:
    folder = hosted_uploads / "statements"
    folder.mkdir()
    outside = tmp_path / "external.json"
    if field == "account_map":
        outside.write_text("[]", encoding="utf-8")
    if path_kind == "traversal":
        supplied = hosted_uploads / ".." / outside.name
    elif path_kind == "symlink":
        supplied = hosted_uploads / "external.json"
        supplied.symlink_to(outside)
    else:
        supplied = outside
    validate = Mock(wraps=mcp_server._validate_upload_path)

    with pytest.raises(ValueError, match="within the user uploads directory"):
        ingest.validate_ingest_batch_paths(
            str(folder), validate_path=validate, **{field: str(supplied)}
        )

    validate.assert_any_call(str(supplied))
    if field == "run_record_out":
        assert not outside.exists()


@pytest.mark.parametrize("map_kind", ["list", "path", "none"])
def test_ingest_batch_allows_external_paths_in_local_mode(
    tmp_path: Path, map_kind: str
) -> None:
    uploads = tmp_path / "uploads"
    uploads.mkdir()
    folder = tmp_path / "statements"
    folder.mkdir()
    routes = [{"match": {"last4": "1234"}, "account_id": "acct-checking"}]
    map_file = tmp_path / "routes.json"
    map_file.write_text(json.dumps(routes), encoding="utf-8")
    account_map = (
        routes if map_kind == "list" else str(map_file) if map_kind == "path" else None
    )
    run_record = tmp_path / "run-record.json"

    with _upload_context(tmp_path, uploads, local_mode=True):
        result = ingest.validate_ingest_batch_paths(
            str(folder),
            account_map=account_map,
            run_record_out=str(run_record),
            validate_path=mcp_server._validate_upload_path,
        )

    assert result == {
        "dir": str(folder.resolve()),
        "account_map": account_map,
        "run_record_out": str(run_record.resolve()),
    }
    if map_kind == "list":
        assert result["account_map"] is routes
    assert not run_record.exists()
