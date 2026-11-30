"""Institution CSV adapters that emit canonical rows for CSV import."""

from __future__ import annotations

import ast
import csv
import logging
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Mapping

from ..exceptions import ValidationError
from ..institution_names import canonicalize, is_known
from ..models import normalize_date

logger = logging.getLogger(__name__)


@dataclass
class NormalizeResult:
    rows: list[dict[str, str]]
    source_name: str
    warnings: list[str]
    raw_row_count: int
    skipped_row_count: int


_ALLOWED_ACCOUNT_TYPES = {"checking", "savings", "credit_card", "investment", "loan"}
_REQUIRED_ROW_KEYS = {"Account Type", "Amount", "Date", "Description"}
_OPTIONAL_ROW_KEYS = {"Card Ending", "Category", "Is Payment", "Reference ID", "Running Balance", "Source", "Stripe Txn ID", "Transaction ID", "Use Type"}
_ALLOWED_ROW_KEYS = _REQUIRED_ROW_KEYS | _OPTIONAL_ROW_KEYS


def _row_value(row: dict[str, str], *keys: str) -> str:
    for key in keys:
        if key in row and row[key] is not None:
            return str(row[key]).strip()
    return ""


def _parse_amount(value: str) -> Decimal:
    cleaned = value.strip().replace("$", "").replace(",", "")
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = f"-{cleaned[1:-1]}"
    try:
        return Decimal(cleaned)
    except InvalidOperation as exc:
        raise ValueError(f"invalid amount '{value}'") from exc


def _format_amount(amount: Decimal) -> str:
    quantized = amount.quantize(Decimal("0.01"))
    if quantized == Decimal("-0.00"):
        quantized = Decimal("0.00")
    return f"{quantized:.2f}"


def skipped_row_warning(line: int, *, date: str, amount: str, description: str | None = None) -> str:
    """Why a reader leaves a row of the file out of the import, in words a person reads on the preview: which line,
    what the row shows, what it lacks (a date, a description, an amount) or the amount that is not a number, and that
    the row is not imported. ``description`` None: the reader does not need one."""
    shown = " · ".join(part for part in (date, description or "") if part)
    where = f"Line {line} of the file" + (f" ({shown})" if shown else "")
    fields = (("date", date), ("description", description), ("amount", amount))
    missing = [name for name, value in fields if value is not None and not value]
    if missing:
        problem = "has no " + (
            missing[0] if len(missing) == 1 else f"{', '.join(missing[:-1])} or {missing[-1]}"
        )
    else:
        problem = f"has an amount that is not a number (\u201c{amount}\u201d)"
    return f"{where} {problem}, so it is not imported."


# "Chase1234_Activity.csv", "Amex3333_activity.csv": letters, then four digits that end the word.
_FILENAME_ENDING_RE = re.compile(r"^[A-Za-z]+(\d{4})(?=[_\-. ]|$)")


def card_ending_from_filename(file_path: str | Path) -> str:
    """The card or account ending a file's name carries (``<letters><4 digits>_…``), else "".

    The letters are whatever the user or the bank named the file; they are never read as the institution,
    which is the file's format's to say.
    """
    match = _FILENAME_ENDING_RE.search(Path(file_path).stem)
    return match.group(1) if match else ""


# One CSV field piece: a quoted run (its closing quote may be missing), a bare run, a separator or a line end.
_CSV_TOKEN_RE = re.compile(r'"(?:[^"]|"")*(?P<close>")?|[^,"\r\n]+|\r\n|[,\r\n]')


def _unreadable_csv(path: Path, error: csv.Error) -> ValidationError:
    """Why ``path`` cannot be read as a CSV: the row and the cell at fault when a cell is over the field limit."""
    limit = csv.field_size_limit()
    text = path.read_text(encoding="utf-8-sig", errors="replace")
    row, length, unclosed = 1, 0, False
    for token in _CSV_TOKEN_RE.finditer(text):
        value = token.group(0)
        if value not in (",", "\n", "\r", "\r\n"):
            length += len(value)
            unclosed = unclosed or (value.startswith('"') and token.group("close") is None)
            continue
        if length > limit:
            break
        length, unclosed = 0, False
        if value != ",":
            row += 1
    if length <= limit:
        return ValidationError(f"This file is not a readable CSV: {error}.", error_code="csv_unreadable")
    if unclosed:
        message = (
            f"Row {row} (counting the header as row 1) opens a quote mark (\") that is never closed, so the rest "
            f"of the file reads as one cell of {length:,} characters. Close or remove that quote mark and import "
            "the file again."
        )
    else:
        message = (
            f"Row {row} (counting the header as row 1) has a cell {length:,} characters long; CashNerd reads at "
            f"most {limit:,} characters in one cell, and a bank export never has a cell that long. Check that this "
            "is the export you meant, or remove that cell and import the file again."
        )
    return ValidationError(message, error_code="csv_unreadable", context={"row": row, "cell_length": length})


def _extract_card_ending(line: str) -> str:
    account_match = re.search(r"account\s*number\s*:?\s*(.+)", line, flags=re.IGNORECASE)
    if account_match:
        digits = re.sub(r"\D", "", account_match.group(1))
        if len(digits) >= 4:
            return digits[-4:]

    # Starts only at the first mask character of a run and never gives it back, so a long mask run stays linear.
    masked_match = re.search(r"(?<![Xx*])[Xx*]{4,}+\s*+(\d{4})", line)
    if masked_match:
        return masked_match.group(1)

    return ""


def normalize_result_from_payload(payload: Mapping[str, Any]) -> NormalizeResult:
    if not isinstance(payload, Mapping):
        raise ValueError("NormalizeResult payload must be a mapping")

    raw_rows = payload.get("rows", [])
    if not isinstance(raw_rows, list):
        raise ValueError("NormalizeResult.rows must be a list")

    rows: list[dict[str, str]] = []
    for raw_row in raw_rows:
        if not isinstance(raw_row, Mapping):
            raise ValueError("Each normalized row must be a mapping")
        row = {str(key): "" if value is None else str(value) for key, value in raw_row.items() if key is not None}
        rows.append(row)

    warnings = payload.get("warnings", [])
    if not isinstance(warnings, list):
        raise ValueError("NormalizeResult.warnings must be a list")

    return NormalizeResult(
        rows=rows,
        source_name=str(payload.get("source_name", "")).strip(),
        warnings=[str(item) for item in warnings],
        raw_row_count=int(payload.get("raw_row_count", 0)),
        skipped_row_count=int(payload.get("skipped_row_count", 0)),
    )


def validate_normalize_result(
    result: NormalizeResult,
    *,
    expected_source_name: str | None = None,
) -> dict[str, Any]:
    """Whether a reader's output meets the row contract.

    With ``expected_source_name`` (the name the reader declares), the output must carry exactly that name; whether
    the name is a registered bank is the reader's, checked when it is loaded (``NormalizerLoader``) and settled for a
    taught reader when the user approves it (``statement_normalizer_import`` registers a new bank). Without it, the
    output's own names must be registered banks.
    """
    issues: list[str] = []
    source_name = str(result.source_name or "").strip()

    if not source_name:
        issues.append("missing NormalizeResult.source_name")
    elif not expected_source_name and not is_known(source_name):
        issues.append(f"unknown source_name '{source_name}'")

    if expected_source_name and source_name != expected_source_name:
        issues.append(
            f"source_name '{source_name}' does not match expected '{expected_source_name}'"
        )

    for row_idx, row in enumerate(result.rows, start=1):
        missing = sorted(key for key in _REQUIRED_ROW_KEYS if not str(row.get(key, "")).strip())
        if missing:
            issues.append(f"row {row_idx}: missing required fields: {', '.join(missing)}")

        extras = sorted(set(row) - _ALLOWED_ROW_KEYS)
        if extras:
            issues.append(f"row {row_idx}: unexpected fields: {', '.join(extras)}")

        date_value = str(row.get("Date", "")).strip()
        if date_value:
            try:
                normalize_date(date_value)
            except Exception:
                issues.append(f"row {row_idx}: invalid date '{date_value}'")

        amount_value = str(row.get("Amount", "")).strip()
        if amount_value:
            try:
                _parse_amount(amount_value)
            except ValueError:
                issues.append(f"row {row_idx}: invalid amount '{amount_value}'")

        account_type = str(row.get("Account Type", "")).strip()
        if account_type and account_type not in _ALLOWED_ACCOUNT_TYPES:
            issues.append(f"row {row_idx}: invalid account type '{account_type}'")

        row_source = str(row.get("Source", "")).strip()
        if not row_source:
            issues.append(f"row {row_idx}: missing Source")
        elif expected_source_name and row_source != expected_source_name:
            issues.append(
                f"row {row_idx}: Source '{row_source}' does not match expected '{expected_source_name}'"
            )
        elif not expected_source_name and not is_known(row_source):
            issues.append(f"row {row_idx}: unknown Source '{row_source}'")

        payment_value = str(row.get("Is Payment", "")).strip().lower()
        if payment_value and payment_value not in {"0", "1", "false", "no", "true", "y", "yes"}:
            issues.append(f"row {row_idx}: invalid Is Payment '{row.get('Is Payment', '')}'")

    return {
        "issues": issues,
        "raw_row_count": result.raw_row_count,
        "row_count": len(result.rows),
        "skipped_row_count": result.skipped_row_count,
        "source_name": source_name,
        "valid": not issues,
        "warning_count": len(result.warnings),
    }


from .normalizers import (  # noqa: E402
    get_normalizer_loader,
    normalize_registry_key,
    read_normalizer_text,
)


def detect_csv_institution(file_path: str | Path, institution: str | None = None) -> str | None:
    """Return the registry key of the normalizer for this CSV, or None.

    ``institution`` narrows the choice; the file's header still has to match.
    A registry key or alias names that one normalizer. An institution name such
    as "Chase" names every normalizer whose SOURCE_NAME is that institution, and
    the header picks among them, because one institution exports several formats
    (card and checking). A file matching none of them is None: a chosen bank never
    forces a parse (``normalize_csv`` with a key is the explicit way to force one).
    Omitted, every normalizer's detection is tried in load order.
    """
    path = Path(file_path)
    loader = get_normalizer_loader()
    if institution:
        entry = loader.get_entry(institution)
        wanted = normalize_registry_key(canonicalize(institution))
        candidates = [
            candidate
            for candidate in loader.detection_entries()
            if candidate is entry or normalize_registry_key(canonicalize(candidate.source_name)) == wanted
        ]
    else:
        candidates = loader.detection_entries()

    try:
        with path.open("r", newline="", encoding="utf-8-sig") as fh:
            lines = [fh.readline() for _ in range(20)]
    except (OSError, UnicodeError):
        logger.info("CSV institution detection failed file=%s reason=read_error", path)
        return None

    for entry in candidates:
        try:
            if entry.detect_fn(lines):
                logger.info("CSV institution detection file=%s institution=%s", path, entry.primary_key)
                return entry.primary_key
        except Exception as exc:
            logger.warning(
                "CSV institution detection module failed file=%s normalizer=%s error=%s",
                path,
                entry.primary_key,
                exc,
            )

    logger.info("CSV institution detection file=%s institution=%s", path, "none")
    return None


def normalize_csv(file_path: str | Path, institution: str) -> NormalizeResult:
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"CSV not found: {path}")

    normalized_institution = normalize_registry_key(institution)
    loader = get_normalizer_loader()
    entry = loader.get_entry(normalized_institution)
    if entry is None:
        supported = ", ".join(supported_institutions())
        raise ValueError(
            f"unsupported institution '{institution}'. supported institutions: {supported}"
        )

    try:
        result = entry.normalize_fn(path)
    except csv.Error as exc:
        raise _unreadable_csv(path, exc) from exc
    logger.info(
        "CSV normalization complete file=%s institution=%s source=%s rows=%s skipped=%s warnings=%s",
        path,
        normalized_institution,
        result.source_name,
        len(result.rows),
        result.skipped_row_count,
        len(result.warnings),
    )
    return result


def supported_institutions() -> list[str]:
    return get_normalizer_loader().supported_keys()


def _adapter_source_metadata(source: str, file_path: Path) -> tuple[list[str], str]:
    """Describe a registered adapter without executing user-supplied code.

    Detection markers include string literals in ``detect`` and in the module
    constants/helpers it references. Account types are the statically declared
    canonical values; a fully dynamic user normalizer may declare none.
    """
    tree = ast.parse(source, filename=str(file_path))
    definitions: dict[str, ast.AST] = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            definitions[node.name] = node
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if isinstance(target, ast.Name) and node.value is not None:
                    definitions[target.id] = node.value

    def referenced_nodes(node: ast.AST, seen: set[str]):
        yield node
        for child in ast.walk(node):
            if isinstance(child, ast.Name) and child.id in definitions and child.id not in seen:
                seen.add(child.id)
                yield from referenced_nodes(definitions[child.id], seen)

    account_types: set[str] = set()
    for node in ast.walk(tree):
        values: list[ast.AST] = []
        if isinstance(node, ast.Dict):
            values = [
                value for key, value in zip(node.keys, node.values)
                if isinstance(key, ast.Constant) and key.value == "Account Type"
            ]
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(
                isinstance(target, ast.Subscript)
                and isinstance(target.slice, ast.Constant)
                and target.slice.value == "Account Type"
                for target in targets
            ):
                values = [node.value]
        for value in values:
            for resolved in referenced_nodes(value, set()):
                account_types.update(
                    child.value for child in ast.walk(resolved)
                    if isinstance(child, ast.Constant)
                    and isinstance(child.value, str)
                    and child.value in _ALLOWED_ACCOUNT_TYPES
                )

    markers: set[str] = set()
    detect = definitions["detect"]
    for node in referenced_nodes(detect, {"detect"}):
        markers.update(
            child.value for child in ast.walk(node)
            if isinstance(child, ast.Constant)
            and isinstance(child.value, str)
            and child.value.strip()
        )
    # A docstring describes the function, not the CSV signature.
    docstring = (
        ast.get_docstring(detect)
        if isinstance(detect, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Module))
        else None
    )
    if docstring:
        markers.discard(docstring)
    signature = ", ".join(sorted(markers)) or ast.unparse(detect)
    return sorted(account_types), signature


def list_registered_adapters(conn=None) -> list[dict[str, Any]]:
    """List active built-in and user CSV adapters in stable primary-key order.

    ``conn`` is accepted for CLI/MCP handler parity; the registry itself is
    filesystem-backed and scoped by the current user context, not ledger rows.
    Staged, invalid, and conflicting modules are excluded by the existing loader.
    Detection signatures are static markers, not a substitute for ``detect()``.
    """
    adapters: list[dict[str, Any]] = []
    for entry in get_normalizer_loader().list_entries():
        source = (
            entry.file_path.read_text(encoding="utf-8")
            if entry.tier == "built_in"
            else read_normalizer_text(entry.file_path)
        )
        account_types, signature = _adapter_source_metadata(source, entry.file_path)
        adapters.append({
            "key": entry.primary_key,
            "aliases": sorted(entry.aliases),
            "tier": entry.tier,
            "source_name": entry.source_name,
            "account_types": account_types,
            "detect_signature": signature,
        })
    return sorted(adapters, key=lambda adapter: adapter["key"])


__all__ = [
    "NormalizeResult",
    "detect_csv_institution",
    "list_registered_adapters",
    "normalize_csv",
    "supported_institutions",
]
