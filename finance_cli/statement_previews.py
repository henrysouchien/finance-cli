"""A statement's preview reading, kept for the commit the user approves.

Reading a statement is a paid extraction whose answer can change from one call to the next, so the commit
imports the reading the user saw, never a second one. The preview keeps its reading here, in the user's private
uploads directory, under a key made of everything that decides it: the user, the file's bytes, the extractor
and its settings, and the user's answers (account, account type, hints). The kept reading is named by its plan
hash, which the commit presents as ``expect_plan``, the binding every ledger-guard preview and commit share.
A reading older than ``PREVIEW_TTL_SECONDS``, or one another preview of the same file replaced, is not there
for the commit: the statement is previewed again for the user to approve.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

from .extractors import ExtractorMeta, ExtractorOutput
from .importers.pdf import ExtractResult
from .user_context import current_expected_user_id, current_uploads_dir

PREVIEW_TTL_SECONDS = 60 * 60


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class StatementPreview:
    """The kept preview reading of one statement under one set of settings and answers."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        file_path: Path,
        backend: str,
        extractor_config: dict[str, Any],
        answers: dict[str, Any],
    ) -> None:
        uploads = current_uploads_dir()
        self._dir = (Path(uploads) if uploads else Path(db_path).parent / "uploads") / "statement-previews"
        key = json.dumps(
            {
                "user": current_expected_user_id(),
                "file_sha256": _sha256_file(file_path),
                "backend": backend,
                "extractor": {k: v for k, v in extractor_config.items() if k != "config_source"},
                "answers": answers,
            },
            sort_keys=True,
            default=str,
        )
        self.path = self._dir / f"{hashlib.sha256(key.encode('utf-8')).hexdigest()}.json"

    def keep(self, readings: dict[str, dict[str, Any]], rules: dict[str, str]) -> str:
        """Keep this preview's readings (``serialize``d, by section) and what the user's rules do to their new rows (a
        `rulings.RulesOnImport.signature` by section), and return their plan hash: a commit saves this reading only
        while the rules still do to its rows what this preview showed."""
        body = json.dumps({"readings": readings, "rules": rules}, sort_keys=True, separators=(",", ":"))
        plan_hash = "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()
        self._dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        payload = json.dumps({"plan_hash": plan_hash, "kept_at": time.time(), "readings": readings, "rules": rules})
        fd, tmp = tempfile.mkstemp(dir=self._dir, prefix=".preview-", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
            os.replace(tmp, self.path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
        return plan_hash

    def approved(self, expect_plan: str) -> tuple[dict[str, ExtractorOutput], dict[str, str]] | None:
        """The readings the user approved (plan hash ``expect_plan``) and what that preview said the rules do to their
        rows, or None when they are not kept any more."""
        try:
            kept = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if time.time() - float(kept.get("kept_at") or 0) > PREVIEW_TTL_SECONDS:
            self.path.unlink(missing_ok=True)
            return None
        if kept.get("plan_hash") != expect_plan:
            return None
        readings = {name: _deserialize(reading) for name, reading in kept["readings"].items()}
        return readings, dict(kept.get("rules") or {})


def serialize(output: ExtractorOutput) -> dict[str, Any]:
    """``output`` as JSON-ready data, taken before anything downstream changes it."""
    return json.loads(
        json.dumps({"result": dataclasses.asdict(output.result), "meta": dataclasses.asdict(output.meta)})
    )


def _deserialize(reading: dict[str, Any]) -> ExtractorOutput:
    return ExtractorOutput(result=ExtractResult(**reading["result"]), meta=ExtractorMeta(**reading["meta"]))


__all__ = ["PREVIEW_TTL_SECONDS", "StatementPreview", "serialize"]
