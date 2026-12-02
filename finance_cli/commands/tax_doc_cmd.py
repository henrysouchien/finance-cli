"""Tax document CLI: core import/verification and lazy reconciliation handlers."""

from __future__ import annotations

import json
import shlex
from importlib import import_module
from pathlib import Path
from typing import Any

from ..exceptions import ValidationError
from ..ledger_guard import LedgerPlan, canonical_mutation_envelope
from .tax_cmd import _group, _leaf, _make_mutating_handler


def _load_payload(filename: str | None) -> dict[str, Any] | None:
    if filename is None:
        return None
    try:
        payload = json.loads(Path(filename).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError) as exc:
        raise ValidationError(
            f"Cannot read --payload as a JSON file: {exc}",
            context={"payload": filename},
        ) from exc
    if not isinstance(payload, dict):
        raise ValidationError("--payload must contain a JSON object")
    return payload


def _incomplete_preview(args, required: tuple[tuple[str, str], ...]) -> dict[str, Any] | None:
    missing = [flag for attribute, flag in required if getattr(args, attribute) is None]
    if not missing:
        return None
    if args.commit:
        raise ValidationError(
            f"Missing required arguments: {', '.join(missing)}",
            context={"missing_required": missing},
        )
    next_command = f"finance_cli {args.command_name.replace('.', ' ')} --commit"
    data = canonical_mutation_envelope(
        dry_run=True,
        would_change=0,
        plan_hash=LedgerPlan(op=args.command_name).hash,
        next_command=next_command,
        extra={"missing_required": missing, "side_effects": []},
    )
    return {
        "data": data,
        "summary": {"dry_run": True, "would_change": 0},
        "cli_report": (
            f"{args.command_name}: preview; no changes planned or written. "
            f"Supply {', '.join(missing)} to plan this operation."
        ),
    }


def _money(cents: int) -> str:
    return f"{'-' if cents < 0 else ''}${abs(cents) / 100:,.2f}"


def _document_lines(document: dict[str, Any]) -> list[str]:
    """A tax document as the user reads it: form, issuer, year, each box with its value and citation, the checks."""
    account = f", account {document['account_id']}" if document.get("account_id") else ""
    lines = [
        f"{document['doc_type']} TY{document['tax_year']} from {document['issuer_name'] or document['issuer_key']}"
        f" ({document['issuer_key']}{account}): status {document['status']}, version {document['version']}"
    ]
    for box in document.get("boxes") or []:
        value = _money(int(box["value_cents"])) if box.get("value_cents") is not None else str(box.get("value_text"))
        cite = f"  [p{box['page']}: {box['cite_text']}]" if box.get("cite_text") else ""
        lines.append(f"  Box {box['box_code']:<4} {box.get('label') or '':<32} {value:>14}{cite}")
    if document.get("lines"):
        lines.append(f"  {len(document['lines'])} detail line(s)")
    checks = document.get("checks") or []
    failed = [check for check in checks if not check.get("passed")]
    lines.append(
        f"Checks: {len(checks) - len(failed)} passed, {len(failed)} failed"
        + (" (" + ", ".join(f"{c['code']} {c.get('box_code') or ''}".strip() for c in failed) + ")" if failed else "")
    )
    lines.append(f"Document id: {document['id']}")
    return lines


def _citation_steps(document: dict[str, Any], *, preview_command: str | None = None,
                    commit_command: str | None = None) -> list[str]:
    """What fixes each box whose cited text is not on its page word for word: correct the payload and preview again
    (before the form is saved), or read the box on the form and accept it with ``tax doc verify --visual-ok-hash``."""
    failed = [check for check in document.get("checks") or []
              if check.get("code") == "box_citation" and not check.get("passed")]
    if not failed:
        return []
    lines = [f"Box {check['box_code']} (page {check['page']}): this text is not on the page word for word, so the form is "
             f"needs_review: {check.get('cite_text')!r}"
             + (f"; the page prints {' / '.join(repr(line) for line in check['page_lines'])}" if check.get("page_lines") else "")
             for check in failed]
    verify = shlex.join(["finance_cli", "tax", "doc", "verify", "--id", document["id"],
                         "--visual-ok-hash", "<sha256 of your image of the box>", "--commit", "--reason", "<reason>"])
    boxes = ", ".join(str(check["box_code"]) for check in failed)
    if preview_command is not None:
        lines.append(f"Next: set the payload text of box {boxes} to the words exactly as the page prints them, then preview "
                     f"again: {preview_command}")
        lines.append(f"Or save it as needs_review and accept the box once you have read it on the form: {commit_command}, "
                     f"then {verify}")
    else:
        lines.append(f"Next, after reading box {boxes} on the form yourself: {verify}")
    return lines


def _mutation_result(operation: str, data: dict[str, Any], *, preview_command: str | None = None) -> dict[str, Any]:
    summary = {"dry_run": data["dry_run"], "would_change": data["would_change"]}
    if "idempotent" in data:
        summary["idempotent"] = data["idempotent"]
    state = "preview; no changes written" if data["dry_run"] else "committed"
    if data.get("idempotent"):
        state += "; document already imported"
    lines = [f"tax doc {operation}: {state}.", *_document_lines(data["document"])]
    new_import = preview_command is not None and data["dry_run"] and not data.get("idempotent")
    steps = _citation_steps(data["document"], preview_command=preview_command if new_import else None,
                            commit_command=data.get("next"))
    lines.extend(steps)
    if data["dry_run"] and data.get("next") and not (steps and new_import):
        lines.append(f"Next: {data['next']}")
    return {"data": data, "summary": summary, "cli_report": "\n".join(lines)}


def _import(args, conn) -> dict[str, Any]:
    incomplete = _incomplete_preview(
        args, (("file", "--file"), ("year", "--year"), ("issuer_key", "--issuer-key"))
    )
    if incomplete is not None:
        return incomplete

    from .. import taxdocs

    data = taxdocs.import_document(
        conn,
        file=args.file,
        year=args.year,
        issuer_key=args.issuer_key,
        payload=_load_payload(args.payload),
        doc_type=args.doc_type,
        account_id=args.account_id,
        commit=args.commit,
        reason=args.reason,
    )
    if data["dry_run"]:
        command = [
            "finance_cli", "tax", "doc", "import",
            "--file", args.file, "--year", str(args.year), "--issuer-key", args.issuer_key,
            "--type", args.doc_type,
        ]
        if args.account_id is not None:
            command.extend(["--account-id", args.account_id])
        if args.payload is not None:
            command.extend(["--payload", args.payload])
        data["next"] = shlex.join([*command, "--commit", "--reason", args.reason if args.reason is not None else "<reason>"])
        return _mutation_result("import", data, preview_command=shlex.join(command))
    return _mutation_result("import", data)


def _list(args, conn) -> dict[str, Any]:
    from .. import taxdocs

    documents = taxdocs.list_documents(conn, year=args.year)
    lines = [f"Tax documents: {len(documents)}"]
    lines.extend(
        f"{doc['id']}  TY{doc['tax_year']}  {doc['issuer_key']}  "
        f"{doc['doc_type']}  {doc['status']}"
        for doc in documents
    )
    return {
        "data": {"documents": documents},
        "summary": {"year": args.year, "count": len(documents)},
        "cli_report": "\n".join(lines),
    }


def _show(args, conn) -> dict[str, Any]:
    from .. import taxdocs

    document = taxdocs.get_document(conn, args.doc_id)
    return {
        "data": document,
        "summary": {"id": document["id"], "status": document["status"]},
        "cli_report": "\n".join([*_document_lines(document), *_citation_steps(document)]),
    }


def _verify(args, conn) -> dict[str, Any]:
    incomplete = _incomplete_preview(args, (("doc_id", "--id"),))
    if incomplete is not None:
        return incomplete

    from .. import taxdocs

    data = taxdocs.verify_document(
        conn,
        document_id=args.doc_id,
        visual_ok_hash=args.visual_ok_hash,
        commit=args.commit,
        reason=args.reason,
    )
    if data["dry_run"]:
        command = ["finance_cli", "tax", "doc", "verify", "--id", args.doc_id]
        if args.visual_ok_hash is not None:
            command.extend(["--visual-ok-hash", args.visual_ok_hash])
        command.extend(["--commit", "--reason", args.reason if args.reason is not None else "<reason>"])
        data["next"] = shlex.join(command)
    return _mutation_result("verify", data)


def _delegate(handler_name: str, command_name: str, mode: str):
    """Resolve I21 only on invocation; delegates return a complete CLI result."""
    def handler(args, conn):
        module_name = "finance_cli.tax_doc_reconcile"
        try:
            module = import_module(module_name)
        except ModuleNotFoundError as exc:
            if exc.name != module_name:
                raise
            module = None
        delegate = getattr(module, handler_name, None)
        if not callable(delegate):
            if mode == "mut":
                return _make_mutating_handler(command_name)(args, conn)
            raise ValidationError(
                f"{command_name} is not implemented yet",
                error_code="not_implemented",
                next_steps=[f"finance_cli {command_name.replace('.', ' ')} --help"],
                context={"command": command_name},
            )
        return delegate(args, conn)

    return handler


def _year(parser) -> None:
    parser.add_argument("--year", type=int, default=None)


def _identity(parser) -> None:
    parser.add_argument("--issuer-key", dest="issuer_key", default=None)
    parser.add_argument("--type", dest="doc_type", default=None)


def _configure_import(parser) -> None:
    from .. import taxdocs

    parser.add_argument("--file", default=None)
    _year(parser)
    parser.add_argument("--issuer-key", dest="issuer_key", default=None)
    parser.add_argument("--type", dest="doc_type", default="auto")
    parser.add_argument("--account-id", dest="account_id", default=None)
    parser.add_argument(
        "--payload", default=None,
        help=f"Extraction payload JSON file; {taxdocs.EXTRACTION_METHODS_TEXT}",
    )


def _configure_show(parser) -> None:
    parser.add_argument("--id", dest="doc_id", required=True)


def _configure_verify(parser) -> None:
    parser.add_argument("--id", dest="doc_id", default=None)
    parser.add_argument("--visual-ok-hash", dest="visual_ok_hash", default=None)


def _configure_reconcile(parser) -> None:
    _year(parser)
    parser.add_argument("--doc", dest="doc_id", default=None)
    parser.add_argument("--explain", action="append", default=None, metavar="BOX=TEXT")


def _configure_expectation(parser) -> None:
    _identity(parser)
    _year(parser)
    parser.add_argument("--account-id", dest="account_id", default=None)
    parser.add_argument("--fetch-recipe", dest="fetch_recipe", default=None)
    parser.add_argument("--corrected-check-after", dest="corrected_check_after", default=None)


def _configure_attestation(parser) -> None:
    _year(parser)
    _identity(parser)
    parser.add_argument("--account-id", dest="account_id", default=None)


def register(tax_sub, format_parent) -> None:
    """Register I20 leaves and the I21 ``handler(args, conn)`` boundary."""
    _, sub = _group(tax_sub, "doc", format_parent, "tax_doc_command", "Tax documents")
    leaves = (
        ("import", "mut", "Import a tax document", _configure_import, _import),
        ("list", "read", "List tax documents", _year, _list),
        ("show", "read", "Show a tax document", _configure_show, _show),
        ("verify", "mut", "Verify a tax document", _configure_verify, _verify),
        ("reconcile", "mut", "Reconcile tax documents", _configure_reconcile, "reconcile"),
        ("expected", "read", "Expected tax documents", _year, "expected"),
        ("recheck-corrected", "mut", "Recheck corrected documents", _year, "recheck_corrected"),
        ("attest-none", "mut",
         "Record that a form (any type) was never issued; --reason carries the taxpayer's statement",
         _configure_attestation, "attest_none"),
    )
    for name, mode, help_text, configure, handler in leaves:
        command_name = f"tax.doc.{name}"
        parser = _leaf(sub, name, format_parent, command_name, mode, help_text, configure)
        parser.set_defaults(func=_delegate(handler, command_name, mode) if isinstance(handler, str) else handler)

    _, expectations = _group(
        sub, "expectations", format_parent, "tax_doc_expectations_command", "Tax document expectations"
    )
    command_name = "tax.doc.expectations.add"
    parser = _leaf(
        expectations,
        "add",
        format_parent,
        command_name,
        "mut",
        "Add a document expectation",
        _configure_expectation,
    )
    parser.set_defaults(func=_delegate("add_expectation", command_name, "mut"))
