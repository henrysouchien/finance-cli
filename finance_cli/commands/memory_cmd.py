"""Flat-file agent memory handlers."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from finance_cli.config import ensure_data_dir, runtime_cli_settings

MEMORY_FILENAME = "agent_memory.md"
SESSIONS_DIR = "sessions"
MAX_BYTES = 65536
MAX_LINES = 600


def _memory_path(data_dir: Path | None = None) -> Path:
    return (data_dir or ensure_data_dir()) / MEMORY_FILENAME


def _sessions_dir(data_dir: Path | None = None) -> Path:
    return (data_dir or ensure_data_dir()) / SESSIONS_DIR


def handle_read(args, conn, data_dir: Path | None = None) -> dict[str, Any]:
    """Read agent memory file."""
    path = _memory_path(data_dir=data_dir)
    if not path.exists():
        return {
            "data": {"content": "", "exists": False},
            "summary": {"message": "No memory stored yet."},
        }

    content = path.read_text(encoding="utf-8")
    return {
        "data": {"content": content, "exists": True},
        "summary": {"message": f"Memory loaded ({len(content)} bytes)."},
    }


def handle_update(args, conn, data_dir: Path | None = None) -> dict[str, Any]:
    """Overwrite agent memory file (full replace)."""
    content = args.content
    settings = runtime_cli_settings()
    max_bytes = settings.memory_max_bytes
    max_lines = settings.memory_max_lines
    byte_count = len(content.encode("utf-8"))
    if byte_count > max_bytes:
        raise ValueError(
            f"Content exceeds {max_bytes} byte limit. Consolidate older items with agent_session_write or raise FINANCE_MEMORY_MAX_BYTES."
        )
    if content.count("\n") + 1 > max_lines:
        raise ValueError(
            f"Content exceeds {max_lines} line limit. Consolidate older items with agent_session_write or raise FINANCE_MEMORY_MAX_LINES."
        )
    path = _memory_path(data_dir=data_dir)
    tmp = path.with_suffix(".md.tmp")
    tmp.write_text(content, encoding="utf-8")
    tmp.replace(path)
    return {
        "data": {"ok": True, "bytes": byte_count},
        "summary": {"message": f"Memory updated ({byte_count} bytes)."},
    }


def handle_session_write(args, conn, data_dir: Path | None = None) -> dict[str, Any]:
    """Append a session note to today's file."""
    del conn
    content = args.content
    today = date.today().isoformat()
    path = _sessions_dir(data_dir=data_dir) / f"{today}.md"
    path.parent.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%H:%M")
    entry = f"\n## {timestamp}\n{content}\n"

    with open(path, "a", encoding="utf-8") as f:
        f.write(entry)

    return {
        "data": {"ok": True, "date": today, "bytes": len(entry.encode("utf-8"))},
        "summary": {"message": f"Session note saved ({today})."},
    }


def _parse_date_stem(stem: str) -> date | None:
    """Parse YYYY-MM-DD filename stem, return None for malformed."""
    try:
        return date.fromisoformat(stem)
    except (ValueError, TypeError):
        return None


def _extract_matching_sections(content: str, query: str, max_chars: int = 500) -> str:
    """Extract sections (## delimited) that contain the query, up to max_chars."""
    sections = re.split(r"(?=^## )", content, flags=re.MULTILINE)
    matches = [section.strip() for section in sections if query in section.lower()]
    if not matches:
        return content[:max_chars]
    result = "\n\n".join(matches)
    return result[:max_chars]


def handle_session_search(args, conn, data_dir: Path | None = None) -> dict[str, Any]:
    """Search session notes by keyword. Returns matching section excerpts."""
    del conn
    query = args.query.lower()
    days = getattr(args, "days", 30)
    results = []
    sessions_dir = _sessions_dir(data_dir=data_dir)
    if not sessions_dir.exists():
        return {
            "data": {"results": [], "count": 0},
            "summary": {"message": "No session notes yet."},
        }

    cutoff = date.today() - timedelta(days=days)
    for path in sorted(sessions_dir.glob("*.md"), reverse=True):
        file_date = _parse_date_stem(path.stem)
        if file_date is None:
            continue
        if file_date < cutoff:
            break
        content = path.read_text(encoding="utf-8")
        if query in content.lower():
            excerpt = _extract_matching_sections(content, query, max_chars=500)
            results.append({"date": file_date.isoformat(), "excerpt": excerpt})

    return {
        "data": {"results": results[:10], "count": len(results)},
        "summary": {"message": f"Found {len(results)} session notes matching '{args.query}'."},
    }


def handle_session_read(args, conn, data_dir: Path | None = None) -> dict[str, Any]:
    """Read a specific day's session notes."""
    del conn
    raw = getattr(args, "date", "") or ""
    if raw:
        try:
            target_date = date.fromisoformat(raw).isoformat()
        except (ValueError, TypeError):
            return {
                "data": {"content": "", "exists": False},
                "summary": {"message": f"Invalid date format: {raw!r}. Use YYYY-MM-DD."},
            }
    else:
        target_date = date.today().isoformat()
    path = _sessions_dir(data_dir=data_dir) / f"{target_date}.md"
    if not path.exists():
        return {
            "data": {"content": "", "exists": False},
            "summary": {"message": f"No session notes for {target_date}."},
        }
    content = path.read_text(encoding="utf-8")
    return {
        "data": {"content": content, "exists": True},
        "summary": {"message": f"Session notes for {target_date} ({len(content)} bytes)."},
    }
