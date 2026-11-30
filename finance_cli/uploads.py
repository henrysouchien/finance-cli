"""How an attached file is kept for import: under the name the user gave it, in a directory of its own.

The name is part of what the importer reads (a card ending such as ``Chase7712_…``,
``csv_normalizers.card_ending_from_filename``) and what the ledger records as the import's file, so every surface that
takes a file (the import page's drop zone, a chat attachment, a Telegram document) keeps it under
``upload_file_name``. Each upload gets its own directory, so two files with the same name never overwrite each other.
"""

from __future__ import annotations

import re
import uuid
from pathlib import Path, PurePosixPath

_UNSAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._ -]")
_MAX_NAME_CHARS = 96


def upload_file_name(given: str | None, suffix: str) -> str:
    """The name an upload is kept and imported under: the final component of the name the user gave, with anything
    but letters, digits, ``._ -`` replaced, ending in ``suffix`` (the type the upload was accepted as), at most 96
    characters."""
    name = _UNSAFE_NAME_RE.sub("_", PurePosixPath((given or "").replace("\\", "/")).name).strip(" .")
    if name.lower().endswith(suffix):
        stem, ext = name[: -len(suffix)], name[-len(suffix):]
    else:
        stem, ext = Path(name).stem, suffix
    return f"{stem[: _MAX_NAME_CHARS - len(ext)].rstrip(' .') or 'upload'}{ext}"


def user_uploads_dir(db_path: Path) -> Path:
    """The uploads directory of the user whose ledger is addressed as ``db_path``: beside that path as given (a ledger
    reached through a link keeps its uploads where it is addressed, not where the link points), so the surface that
    stores a file (web, Telegram) and the gateway that confines the file tools to it name the same directory."""
    return Path(db_path).expanduser().parent / "uploads"


def new_upload_path(uploads_dir: Path, given: str | None, suffix: str) -> Path:
    """Where a new upload is written: ``<uploads_dir>/<upload id>/<upload_file_name>``, its directory created (owner
    only). The upload id is the directory's name."""
    directory = uploads_dir / uuid.uuid4().hex[:8]
    directory.mkdir(mode=0o700, parents=True)
    return directory / upload_file_name(given, suffix)


def upload_reference(path: str) -> str:
    """An upload as the file tools take it (``upload_path``): its path inside the user's uploads,
    ``<upload id>/<file name>`` (a bare ``<id>.<ext>`` for an upload kept before uploads kept their names), never a
    server path. An absolute path is cut to what follows its last ``uploads`` directory, else to its name; ``.`` and
    ``..`` are dropped, so a reference stays inside the uploads."""
    pure = PurePosixPath(path.replace("\\", "/"))
    parts = [part for part in pure.parts if part not in ("/", ".", "..")]
    if pure.is_absolute():
        parts = parts[len(parts) - parts[::-1].index("uploads"):] if "uploads" in parts else parts[-1:]
    return "/".join(parts)
