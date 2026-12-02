"""Versioned tax PDFs and cited extraction values.

Extraction is supplied by an agent or recipe. This owner verifies citations and
cross-foot arithmetic; it never infers financial values from an uncited PDF.
Bytes are indexed by agent_artifacts, shared with other document consumers.
"""
from __future__ import annotations

import hashlib
import io
import json
import re
from pathlib import Path
from typing import Any

import yaml
from pypdf import PdfReader

from . import agent_artifacts
from .exceptions import ValidationError
from .ledger_guard import (
    LedgerPlan, canonical_mutation_envelope, commit_plan, preview_plan,
    record_batch, resolve_backup,
)

_PII = re.compile(r"(?<!\d)(?:\d{3}-\d{2}-\d{4}|\d{2}-\d{7}|\d{9})(?!\d)")
_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")
_HASH = re.compile(r"[a-fA-F0-9]{64}\Z")
_RULES_PATH = Path(__file__).with_name("data") / "taxdoc_checks.yaml"
_DOC_TYPES = frozenset({
    "1099-B", "1099-DIV", "1099-INT", "1099-OID", "1099-MISC", "1099-NEC",
    "1099-K", "1099-R", "1099-SA", "1099-G", "1098", "1098-E", "1098-T",
    "5498", "5498-SA", "W-2", "K-1", "8949-worksheet", "1256-worksheet",
    "fx-worksheet", "composite", "other",
})
# Who read a form's boxes: ``agent`` (the default), ``manual`` (a person typed them) or ``recipe`` (a fetch recipe);
# ``attestation`` marks the record ``tax doc attest-none`` writes for a form that was never issued.
EXTRACTION_METHODS = ("agent", "manual", "recipe", "attestation")
EXTRACTION_METHODS_TEXT = (
    "extraction_method is one of agent (the default), manual or recipe; attestation is the value tax doc attest-none "
    "records for a form that was never issued"
)

_LINE_FIELDS = (
    "line_no", "category", "description", "date_acquired", "date_sold",
    "proceeds_cents", "basis_cents", "adj_code", "adj_cents", "gain_loss_cents", "term", "page",
)


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _corrected(value: Any) -> int:
    if isinstance(value, bool):
        return int(value)
    if type(value) is int and value in (0, 1):
        return value
    if isinstance(value, str) and value in ("true", "false"):
        return int(value == "true")
    raise ValidationError("corrected must be true/false or 1/0", error_code="invalid_corrected")


def _safe_text(value: Any) -> None:
    if isinstance(value, str) and _PII.search(value):
        raise ValueError("Full TIN/SSN/EIN-shaped strings are not allowed in extraction metadata or cite_text; use last4 only")
    if isinstance(value, dict):
        for child in value.values():
            _safe_text(child)
    elif isinstance(value, list):
        for child in value:
            _safe_text(child)


def _pdf_pages(content: bytes) -> list[str]:
    if not content.startswith(b"%PDF-"):
        raise ValueError("Tax document must have %PDF- magic bytes")
    if len(content) < 5 * 1024:
        raise ValueError("Tax document PDF must be at least 5 KB (5120 bytes)")
    try:
        reader = PdfReader(io.BytesIO(content))
        pages = [page.extract_text() or "" for page in reader.pages]
    except Exception as exc:
        raise ValueError("Tax document PDF cannot be read") from exc
    if not pages:
        raise ValueError("Tax document PDF has no pages")
    return pages


def _citation(page: Any, text: Any, pages: list[str], *, visual_hash: str | None = None) -> dict[str, Any]:
    if not isinstance(page, int) or isinstance(page, bool) or not 1 <= page <= len(pages):
        raise ValueError("Every extracted box/line must cite an existing PDF page (1-based)")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Every extracted box/line must include nonempty cite_text/text")
    _safe_text(text)
    verified_by = "text_layer" if text in pages[page - 1] else "visual" if visual_hash else "unverified"
    result = {"page": page, "cite_text": text, "verified_by": verified_by, "passed": verified_by != "unverified"}
    if visual_hash and verified_by == "visual":
        result["visual_ok_hash"] = visual_hash.lower()
    if verified_by == "unverified":
        # The page's own lines that the cited text contains or starts with: what the box's text should read.
        # A line holding a full TIN/SSN/EIN is never copied (the same rule as cite_text).
        result["page_lines"] = [
            line for line in (raw.strip() for raw in pages[page - 1].splitlines())
            if len(line) >= 8 and (line in text or text.startswith(line[:12])) and not _PII.search(line)
        ][:3]
    return result


def _crossfoot(doc_type: str, boxes: list[dict], lines: list[dict]) -> list[dict]:
    rules = yaml.safe_load(_RULES_PATH.read_text(encoding="utf-8"))["rules"]
    by_code = {box.get("box_code", box.get("code")): box for box in boxes}
    checks = []
    for rule in rules:
        if rule["kind"] == "less_equal" and doc_type in rule["doc_types"]:
            left, right = by_code.get(rule["left"]), by_code.get(rule["right"])
            if left is not None and right is not None and left.get("value_cents") is not None and right.get("value_cents") is not None:
                checks.append({"code": rule["id"], "passed": left["value_cents"] <= right["value_cents"],
                               "qualified_cents": left["value_cents"], "ordinary_cents": right["value_cents"]})
        elif rule["kind"] == "category_totals":
            for box in boxes:
                code = str(box.get("box_code", box.get("code", "")))
                category, field = box.get("category"), box.get("field")
                if code.startswith("category:"):
                    parts = code.split(":", 2)
                    if len(parts) == 3:
                        _, category, field = parts
                if field == "gain":
                    field = "gain_loss_cents"
                if field and not field.endswith("_cents"):
                    field += "_cents"
                if category is None or field not in rule["fields"] or box.get("value_cents") is None:
                    continue
                actual = sum(line.get(field) or 0 for line in lines if line.get("category") == category)
                checks.append({"code": "category_totals", "category": category, "field": field,
                               "expected_cents": box["value_cents"], "actual_cents": actual,
                               "passed": actual == box["value_cents"]})
        elif rule["kind"] == "row_count":
            worksheet = next((by_code[c] for c in rule["worksheet_codes"] if c in by_code), None)
            composite = next((by_code[c] for c in rule["composite_codes"] if c in by_code), None)
            if worksheet is not None and composite is not None:
                def count(box):
                    value = box.get("value_text")
                    if value is None:
                        value = box.get("value_cents")
                    try:
                        return int(value)
                    except (TypeError, ValueError, OverflowError):
                        return None
                expected, actual = count(worksheet), count(composite)
                checks.append({"code": "count_mismatch", "worksheet_rows": expected, "composite_rows": actual,
                               "passed": expected is not None and actual is not None and expected == actual})
    return sorted(checks, key=_json)


def get_document(conn, document_id: str) -> dict:
    row = conn.execute("SELECT * FROM tax_documents WHERE id = ?", (document_id,)).fetchone()
    if row is None:
        raise ValueError(f"Tax document not found: {document_id}")
    result = dict(row)
    result["boxes"] = [dict(r) for r in conn.execute("SELECT * FROM tax_document_boxes WHERE document_id = ? ORDER BY page, box_code", (document_id,)).fetchall()]
    result["lines"] = [dict(r) for r in conn.execute("SELECT * FROM tax_document_lines WHERE document_id = ? ORDER BY line_no", (document_id,)).fetchall()]
    result["checks"] = json.loads(result["checks_json"])
    return result


def list_documents(conn, *, year: int | None = None) -> list[dict]:
    sql = "SELECT * FROM tax_documents"
    params = ()
    if year is not None:
        sql += " WHERE tax_year = ?"
        params = (year,)
    return [dict(r) for r in conn.execute(sql + " ORDER BY tax_year DESC, issuer_key, doc_type, version", params).fetchall()]


def _change(table: str, row: dict, old: dict | None = None) -> dict:
    return {"table_name": table, "row_pk": row["id"], "old": old, "new": row}


def _insert(conn, table: str, row: dict) -> None:
    columns = list(row)
    conn.execute(f"INSERT INTO {table} ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})", tuple(row[c] for c in columns))


def import_document(conn, *, file: str | Path, year: int, issuer_key: str,
                    payload: dict | None = None, doc_type: str = "auto", account_id: str | None = None,
                    commit: bool = False, reason: str | None = None) -> dict:
    """Preview or atomically insert a document version and its cited values.

    The caller supplies an extraction mapping, not trusted verification flags.
    Same-byte reimports are no-ops, including across filenames and issuers.
    """
    if commit and (not reason or not reason.strip()):
        raise ValueError("reason is required for tax document commit")
    if not _KEY.fullmatch(issuer_key) or issuer_key in {".", ".."}:
        raise ValueError("issuer_key must be a safe path component")
    payload = payload or {}
    if not isinstance(payload, dict):
        raise ValueError("Extraction payload must be a JSON object")
    _safe_text(payload)
    for key, expected in (("issuer_key", issuer_key), ("tax_year", year)):
        if key in payload and payload[key] != expected:
            raise ValueError(f"Payload {key} does not match import argument")
    payload = dict(payload)
    for key in ("recipient_account_last4", "payer_tin_last4"):
        if payload.get(key) is not None:
            value = str(payload[key])
            if not re.fullmatch(r"[0-9]{4}", value):
                raise ValidationError(f"{key} must contain exactly four digits", error_code="invalid_last4")
            payload[key] = value
    corrected = _corrected(payload.get("corrected", False))
    content = Path(file).read_bytes()
    pages = _pdf_pages(content)
    digest = hashlib.sha256(content).hexdigest()
    existing = conn.execute("SELECT id FROM tax_documents WHERE file_sha256 = ? ORDER BY version DESC LIMIT 1", (digest,)).fetchone()
    if existing is not None:
        stored = get_document(conn, existing["id"])
        return canonical_mutation_envelope(dry_run=not commit, would_change=0, plan_hash=LedgerPlan(op="tax.doc.import").hash,
            extra={"document": stored, "sha256": digest,
                   "file_relpath": stored["file_relpath"], "idempotent": True})
    kind = payload.get("doc_type", "other") if doc_type in (None, "auto") else doc_type
    if payload.get("doc_type") and doc_type not in (None, "auto", payload["doc_type"]):
        raise ValueError("Payload doc_type does not match --type")
    if not isinstance(kind, str) or kind not in _DOC_TYPES:
        raise ValidationError(f"Unsupported tax document type: {kind!r}", error_code="invalid_doc_type")
    extraction_method = payload.get("extraction_method", "agent")
    if extraction_method is not None and (
        not isinstance(extraction_method, str) or extraction_method not in EXTRACTION_METHODS
    ):
        raise ValidationError(
            f"Unsupported extraction_method: {extraction_method!r}; {EXTRACTION_METHODS_TEXT}",
            error_code="invalid_extraction_method",
        )
    if account_id is not None and conn.execute("SELECT 1 FROM accounts WHERE id = ?", (account_id,)).fetchone() is None:
        raise ValidationError(f"Account not found: {account_id}", error_code="account_not_found")
    previous = conn.execute("SELECT * FROM tax_documents WHERE tax_year = ? AND issuer_key = ? AND doc_type = ? AND IFNULL(recipient_account_last4,'') = ? ORDER BY version DESC LIMIT 1",
                            (year, issuer_key, kind, payload.get("recipient_account_last4") or "")).fetchone()
    version = int(previous["version"]) + 1 if previous else 1
    document_id = "taxdoc_" + digest
    relpath = f"taxdocs/{year}/{issuer_key}/{digest}.pdf"
    indexed = conn.execute("SELECT * FROM agent_artifacts WHERE sha256 = ? LIMIT 1", (digest,)).fetchone()
    if indexed is not None:
        relpath = agent_artifacts.resolve_artifact(conn, digest)["rel_path"]
    boxes, lines, checks = [], [], []
    crossfoot_boxes = []
    box_keys, line_numbers = set(), set()
    for index, item in enumerate(payload.get("boxes", [])):
        cite = _citation(item.get("page"), item.get("text", item.get("cite_text")), pages)
        code = str(item.get("code", item.get("box_code", ""))).strip()
        if not code:
            raise ValueError("Every box must include a code")
        box_key = (code, cite["page"])
        if box_key in box_keys:
            raise ValidationError("Box codes must be unique on each page", error_code="duplicate_box")
        box_keys.add(box_key)
        value_text = item.get("value_text")
        if value_text is not None:
            if not isinstance(value_text, (str, int, float, bool)):
                raise ValidationError("Box value_text must be scalar", error_code="invalid_value_text")
            value_text = str(value_text)
        value = item.get("value_cents")
        if value is not None and (not isinstance(value, int) or isinstance(value, bool)):
            raise ValueError("Box value_cents must be integer cents")
        box = {"id": f"{document_id}:box:{index}", "document_id": document_id, "box_code": code,
               "label": item.get("label"), "value_cents": value, "value_text": value_text,
               "page": cite["page"], "cite_text": cite["cite_text"], "verified_by": cite["verified_by"]}
        boxes.append(box)
        crossfoot_boxes.append({**item, **box})
        checks.append({"code": "box_citation", "box_code": code, **cite})
    for index, item in enumerate(payload.get("lines", [])):
        cite = _citation(item.get("page"), item.get("text", item.get("cite_text")), pages)
        line = {key: item.get(key) for key in _LINE_FIELDS}
        line["line_no"] = item.get("line_no", index + 1)
        if not isinstance(line["line_no"], int) or isinstance(line["line_no"], bool) or line["line_no"] < 1:
            raise ValueError("Line numbers must be positive integers")
        if line["line_no"] in line_numbers:
            raise ValidationError("Line numbers must be unique", error_code="duplicate_line_no")
        line_numbers.add(line["line_no"])
        for field in _LINE_FIELDS:
            if field.endswith("_cents") and line[field] is not None and (not isinstance(line[field], int) or isinstance(line[field], bool)):
                raise ValueError(f"{field} must be integer cents")
        line.update(id=f"{document_id}:line:{index}", document_id=document_id)
        lines.append(line)
        checks.append({"code": "line_citation", "line_no": line["line_no"], **cite})
    checks += _crossfoot(kind, crossfoot_boxes, lines)
    checks.append({"code": "artifact_resolves", "passed": True, "sha256": digest})
    # Keep extraction hints needed for later deterministic cross-foot verification
    # alongside the checks, since the line/box tables contain only filing values.
    hints = [{"box_code": b["box_code"], "page": b["page"], "category": b.get("category"), "field": b.get("field")}
             for b in crossfoot_boxes if b.get("category") is not None]
    if hints:
        checks.append({"code": "crossfoot_hints", "boxes": hints, "passed": True})
    verified = bool(boxes or lines) and all(check["passed"] for check in checks)
    document = {"id": document_id, "tax_year": year, "account_id": account_id, "doc_type": kind,
                "issuer_key": issuer_key, "issuer_name": payload.get("issuer_name"),
                "payer_tin_last4": payload.get("payer_tin_last4"), "recipient_account_last4": payload.get("recipient_account_last4"),
                "version": version, "corrected": corrected,
                "supersedes_id": previous["id"] if previous else None, "status": "verified" if verified else "needs_review",
                "extraction_method": extraction_method, "extracted_by": payload.get("extracted_by"),
                "recipe_id": payload.get("recipe_id"), "file_sha256": digest, "file_relpath": relpath,
                "page_count": len(pages), "content_text_sha256": hashlib.sha256("\f".join(pages).encode()).hexdigest(),
                "checks_json": _json(checks)}
    rows = [_change("tax_documents", document)]
    if previous and previous["status"] != "attested_none":
        old = dict(previous)
        rows.insert(0, _change("tax_documents", {**old, "status": "superseded"}, old))
    rows += [_change("tax_document_boxes", box) for box in boxes]
    rows += [_change("tax_document_lines", line) for line in lines]
    plan = LedgerPlan(op="tax.doc.import", selector={"sha256": digest}, reason=reason, rows=rows)
    public = {**document, "boxes": boxes, "lines": lines, "checks": checks}
    extra = {"document": public, "sha256": digest, "file_relpath": relpath, "idempotent": False}
    next_command = f"finance_cli tax doc import --file {file} --year {year} --issuer-key {issuer_key} --commit --reason 'import tax document'"
    if not commit:
        return preview_plan(plan, next_command=next_command, extra=extra)
    backup = resolve_backup(conn)
    artifact = None
    newly_written = False
    conn.execute("SAVEPOINT taxdoc_import")
    try:
        if indexed is None:
            try:
                agent_artifacts.read_artifact_bytes(conn, {"rel_path": relpath})
            except ValueError:
                newly_written = True
            agent_artifacts.write_artifact_bytes(conn, relpath, content)
            artifact = agent_artifacts.register_artifact(conn, sha256=digest, rel_path=relpath,
                name=f"{digest}.pdf", size_bytes=len(content), magic=agent_artifacts.artifact_magic(content, f"{digest}.pdf"),
                metadata={"kind": "tax_document"}, producer="tax.doc.import")
        # Hashless attestations retain their schema-required status; the new
        # version's supersedes_id records that the real form replaced them.
        if previous and previous["status"] != "attested_none":
            conn.execute("UPDATE tax_documents SET status = 'superseded' WHERE id = ?", (previous["id"],))
        _insert(conn, "tax_documents", document)
        for box in boxes:
            _insert(conn, "tax_document_boxes", box)
        for line in lines:
            _insert(conn, "tax_document_lines", line)
        applied = list(rows)
        if indexed is None:
            applied.insert(0, _change("agent_artifacts", artifact))
        batch = record_batch(conn, plan, applied, backup_path=backup)
        conn.commit()
    except Exception:
        conn.execute("ROLLBACK TO taxdoc_import")
        conn.execute("RELEASE taxdoc_import")
        if newly_written:
            referenced = conn.execute(
                """SELECT EXISTS(SELECT 1 FROM agent_artifacts WHERE sha256=? OR rel_path=?)
                       OR EXISTS(SELECT 1 FROM tax_documents WHERE file_sha256=? OR file_relpath=?)
                       OR EXISTS(SELECT 1 FROM tax_source_evidence WHERE artifact_sha256=? OR artifact_relpath=?)
                       AS referenced""",
                (digest, relpath, digest, relpath, digest, relpath),
            ).fetchone()["referenced"]
            if not referenced:
                agent_artifacts.delete_artifact_bytes(conn, relpath)
        raise
    return canonical_mutation_envelope(dry_run=False, would_change=len(applied), plan_hash=plan.hash,
        batch_id=batch, backup_path=backup, extra={**extra, "document": get_document(conn, document_id),
                                                  "file_relpath": document["file_relpath"]})


def verify_document(conn, *, document_id: str, visual_ok_hash: str | None = None,
                    commit: bool = False, reason: str | None = None) -> dict:
    """Recheck stored bytes and citations; visual approval cannot waive arithmetic."""
    if commit and (not reason or not reason.strip()):
        raise ValueError("reason is required for tax document commit")
    if visual_ok_hash and not _HASH.fullmatch(visual_ok_hash):
        raise ValueError("visual_ok_hash must be a SHA256 hex digest of the reviewed crop")
    doc = get_document(conn, document_id)
    checks, rows = [], []
    pages = None
    try:
        artifact = agent_artifacts.resolve_artifact(conn, doc["file_sha256"])
        pages = _pdf_pages(agent_artifacts.read_artifact_bytes(conn, artifact))
        checks.append({"code": "artifact_resolves", "passed": True, "sha256": doc["file_sha256"]})
    except (ValueError, OSError) as exc:
        checks.append({"code": "artifact_resolves", "passed": False, "detail": str(exc)})
    old_cites = {(c.get("line_no"), c.get("box_code"), c.get("page")): c for c in doc["checks"] if c.get("code") in {"box_citation", "line_citation"}}
    if pages is not None:
        for box in doc["boxes"]:
            previous = old_cites.get((None, box["box_code"], box["page"]), {})
            try:
                cite = _citation(box["page"], box["cite_text"], pages,
                                 visual_hash=visual_ok_hash or previous.get("visual_ok_hash"))
            except ValueError as exc:
                cite = {"page": box["page"], "cite_text": box["cite_text"], "verified_by": "unverified", "passed": False, "detail": str(exc)}
            checks.append({"code": "box_citation", "box_code": box["box_code"], **cite})
            if box["verified_by"] != cite["verified_by"]:
                rows.append(_change("tax_document_boxes", {**box, "verified_by": cite["verified_by"]}, box))
        for line in doc["lines"]:
            previous = old_cites.get((line["line_no"], None, line["page"]), {})
            try:
                cite = _citation(line["page"], previous.get("cite_text"), pages,
                                 visual_hash=visual_ok_hash or previous.get("visual_ok_hash"))
            except ValueError as exc:
                cite = {"page": line["page"], "verified_by": "unverified", "passed": False, "detail": str(exc)}
            checks.append({"code": "line_citation", "line_no": line["line_no"], **cite})
    else:
        # Lines keep their cite in checks_json (the filing-value table has no
        # cite column). Preserve it through a missing-byte verification so a
        # later successful recheck can still verify the original extraction.
        for box in doc["boxes"]:
            previous = old_cites.get((None, box["box_code"], box["page"]), {})
            checks.append({**previous, "code": "box_citation", "box_code": box["box_code"],
                           "page": box["page"], "cite_text": box["cite_text"],
                           "verified_by": "unverified", "passed": False})
            if box["verified_by"] != "unverified":
                rows.append(_change("tax_document_boxes", {**box, "verified_by": "unverified"}, box))
        for line in doc["lines"]:
            previous = old_cites.get((line["line_no"], None, line["page"]), {})
            checks.append({**previous, "code": "line_citation", "line_no": line["line_no"],
                           "page": line["page"], "verified_by": "unverified", "passed": False})
    hints = next((c for c in doc["checks"] if c.get("code") == "crossfoot_hints"), None)
    crossfoot_boxes = [dict(box) for box in doc["boxes"]]
    if hints:
        for box in crossfoot_boxes:
            box.update(next((h for h in hints["boxes"] if h["box_code"] == box["box_code"] and h["page"] == box["page"]), {}))
        checks.append(hints)
    checks += _crossfoot(doc["doc_type"], crossfoot_boxes, doc["lines"])
    status = "verified" if (doc["boxes"] or doc["lines"]) and all(c["passed"] for c in checks) else "needs_review"
    if doc["status"] in {"superseded", "rejected", "attested_none"}:
        status = doc["status"]
    # Reconciliation findings belong to I21; verifying citations preserves them.
    owned_codes = {"box_citation", "line_citation", "artifact_resolves", "qualified_dividends", "category_totals", "count_mismatch", "crossfoot_hints"}
    checks += [c for c in doc["checks"] if c.get("code") not in owned_codes]
    old = {k: v for k, v in doc.items() if k not in {"boxes", "lines", "checks"}}
    new = {**old, "status": status, "checks_json": _json(checks)}
    if new != old:
        rows.append(_change("tax_documents", new, old))
    plan = LedgerPlan(op="tax.doc.verify", selector={"id": document_id, "visual_ok_hash": visual_ok_hash}, reason=reason, rows=rows)
    public_boxes = [{**b, "verified_by": next((c["verified_by"] for c in checks if c.get("code") == "box_citation" and c.get("box_code") == b["box_code"] and c.get("page") == b["page"]), b["verified_by"])} for b in doc["boxes"]]
    extra = {"document": {**doc, **new, "boxes": public_boxes, "checks": checks}, "checks": checks}
    if not commit:
        return preview_plan(plan, next_command=f"finance_cli tax doc verify --id {document_id} --commit --reason 'verify tax document'", extra=extra)
    if not rows:
        return canonical_mutation_envelope(dry_run=False, would_change=0, plan_hash=plan.hash, extra=extra)
    return commit_plan(conn, plan, extra=extra)
