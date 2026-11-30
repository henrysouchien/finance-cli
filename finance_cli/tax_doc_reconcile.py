"""Tax-document ledger comparisons and the source/document expectation matrix.

The CLI delegates here; taxdocs owns extracted PDFs and their filing values.
Expectations are packaged defaults plus the DB-resident per-user settings key.
"""
from __future__ import annotations

import getpass
import json
import re
import shlex
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import uuid4

import yaml

from . import tax_profile, taxdocs
from .advisory.tax_tables import default_prep_year
from .exceptions import ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, commit_plan, preview_plan

_EXPECTATIONS_PATH = Path(__file__).with_name("data") / "tax_document_expectations.yaml"
_SETTINGS_KEY = "tax_documents.expected"
# These are income boxes, not withheld tax, expense, basis, or reporting flags.
_INCOME_BOXES = {
    "1099-DIV": {"1a": "dividend", "1b": "qualified dividend", "2a": "capital gain", "2b": "unrecaptured section 1250", "2c": "section 1202", "2d": "collectibles", "5": "section 199a", "12": "tax exempt interest", "13": "private activity bond"},
    "1099-INT": {"1": "interest", "3": "treasury interest", "8": "tax exempt interest", "9": "private activity bond", "10": "market discount"},
    "1099-MISC": {"1": "rent", "2": "royalt", "3": "other income", "5": "fishing", "6": "medical", "8": "substitute payment", "9": "crop insurance", "10": "attorney", "11": "fish resale", "13": "golden parachute", "14": "deferred compensation", "15": "deferred compensation"},
}


def _arg(args, name, default=None):
    return getattr(args, name, default)


def _year(args):
    value = _arg(args, "year")
    return tax_profile._validate_tax_year(default_prep_year() if value is None else value)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _normal(value):
    return re.sub(r"[^a-z0-9]+", " ", str(value or "").lower()).strip()


def _issuer(value):
    return _normal(value).replace(" ", "-")


def _live_documents(conn, year):
    latest = {}
    for doc in taxdocs.list_documents(conn, year=year):
        identity = (doc["issuer_key"], doc["doc_type"], doc["recipient_account_last4"] or "")
        if identity not in latest or doc["version"] > latest[identity]["version"]:
            latest[identity] = doc
    return sorted(latest.values(), key=lambda d: (d["issuer_key"], d["doc_type"], d["recipient_account_last4"] or ""))


def _reason(args):
    reason = str(_arg(args, "reason") or "").strip()
    if _arg(args, "commit", False) and not reason:
        raise ValidationError("--reason is required with --commit", error_code="reason_required")
    return reason or None


def _result(data, report, summary=None):
    if summary is None:
        summary = {key: data[key] for key in ("dry_run", "would_change") if key in data}
    return {"data": data, "summary": summary, "cli_report": report}


def _change(table, row, old=None):
    pk = row["key"] if table == "settings" else row["id"]
    return {"table_name": table, "row_pk": pk, "old": old, "new": row}


def _commit_command(leaf, options, reason):
    tokens = ["finance_cli", "tax", "doc", *leaf]
    for flag, value in options:
        if value is not None:
            tokens.extend([flag, str(value)])
    return shlex.join([*tokens, "--commit", "--reason", reason])


def _preview_next(args, command):
    tokens = ["finance_cli", *command.split(".")]
    for name, flag in (("year", "--year"), ("doc_id", "--doc")):
        value = _arg(args, name)
        if value is not None:
            tokens.extend([flag, str(value)])
    return shlex.join([*tokens, "--commit"])


def _incomplete_preview(args, command, required):
    missing = [flag for name, flag in required if _arg(args, name) is None]
    if not missing:
        return None
    if _arg(args, "commit", False):
        raise ValidationError("Missing required arguments: " + ", ".join(missing),
                              context={"missing_required": missing})
    data = preview_plan(LedgerPlan(op=command),
                        next_command=_preview_next(args, command),
                        extra={"missing_required": missing, "side_effects": []})
    return _result(data, "Preview; supply " + ", ".join(missing) + " to plan changes.")


def _finish(args, conn, plan, extra, next_command):
    if not _arg(args, "commit", False):
        return preview_plan(plan, extra={"side_effects": [], **extra},
                            next_command=next_command or _preview_next(args, plan.op))
    if not plan.rows:
        return canonical_mutation_envelope(dry_run=False, would_change=0, plan_hash=plan.hash, extra=extra)
    return commit_plan(conn, plan, extra=extra)


def _box_kind(doc_type, box):
    code = str(box["box_code"]).strip().lower()
    family = doc_type
    if family == "composite":
        match = re.fullmatch(r"(?:1099[-_ ]?)?(div|int|misc)[:._ /-]+(.+)", code, re.I)
        if match:
            family = "1099-" + match[1].upper()
            code = match[2]
        else:
            label = _normal(box.get("label"))
            if "dividend" in label or code in {"1a", "1b", "2a", "2b", "2c", "2d"}:
                family = "1099-DIV"
            elif "interest" in label:
                family = "1099-INT"
            elif any(word in label for word in ("rent", "royalt", "other income", "substitute payment")):
                family = "1099-MISC"
    code = code.removeprefix("box ").strip()
    selector = _INCOME_BOXES.get(family, {}).get(code)
    return (family, code, selector) if selector is not None else None


def _matches_income(row, family, code, selector):
    if selector == "qualified dividend" and any(
        re.search(r"\bnon\s*qualified\b", _normal(row.get(field)))
        for field in ("category", "source_category")
    ):
        return False
    for field in ("category", "source_category"):
        text = _normal(row.get(field))
        if not text:
            continue
        if text == _normal(f"{family} {code}"):
            return True
        if selector == "dividend":
            if "dividend" in text and not any(word in text for word in ("capital gain", "exempt")):
                return True
        elif selector == "interest":
            if "interest" in text and not any(word in text for word in ("expense", "margin", "paid", "treasury", "exempt", "bond", "mortgage", "loan")):
                return True
        elif re.search(r"\b" + re.escape(selector), text):
            return True
    return False


def _ledger_rows(conn, account_id, year):
    if account_id is None:
        return []
    rows = conn.execute(
        """SELECT t.id, t.date, t.description, t.amount_cents, c.name AS category, t.source_category
             FROM transactions t LEFT JOIN categories c ON c.id=t.category_id
            WHERE t.account_id=? AND t.date>=? AND t.date<?
              AND t.is_active=1 AND t.is_payment=0
              AND NOT EXISTS (SELECT 1 FROM transactions child
                              WHERE child.parent_transaction_id=t.id AND child.is_active=1)
            ORDER BY t.date,t.id""",
        (account_id, f"{year}-01-01", f"{year + 1}-01-01"),
    ).fetchall()
    return [dict(row) for row in rows]


def reconcile(args, conn):
    """Compare income boxes; persist only explicitly supplied explanations."""
    year, reason = _year(args), _reason(args)
    doc_id = _arg(args, "doc_id")
    if doc_id:
        selected = taxdocs.get_document(conn, doc_id)
        if selected["tax_year"] != year:
            raise ValidationError("--doc does not belong to --year", error_code="document_year_mismatch")
        docs = [selected]
    else:
        docs = [taxdocs.get_document(conn, doc["id"]) for doc in _live_documents(conn, year)
                if doc["status"] not in {"rejected", "superseded", "attested_none"}]
    explanations = {}
    for item in _arg(args, "explain") or []:
        key, separator, text = item.partition("=")
        if not separator or not key.strip() or not text.strip():
            raise ValidationError("--explain must be BOX=TEXT", error_code="invalid_explanation")
        taxdocs._safe_text(text)
        explanations[key.strip()] = text.strip()
    used, documents, rows = set(), [], []
    for doc in docs:
        ledger = _ledger_rows(conn, doc["account_id"], year)
        findings = []
        previous = {(check.get("box_code"), check.get("page")): check for check in doc["checks"]
                    if check.get("code") == "ledger_reconcile"}
        for box in doc["boxes"]:
            kind = _box_kind(doc["doc_type"], box)
            if kind is None or box["value_cents"] is None:
                continue
            family, code, selector = kind
            candidates = [{**row, "matched": _matches_income(row, family, code, selector)} for row in ledger]
            linked = doc["account_id"] is not None
            total = sum(row["amount_cents"] for row in candidates if row["matched"]) if linked else None
            delta = box["value_cents"] - total if total is not None else None
            explanation = previous.get((box["box_code"], box["page"]), {}).get("explanation")
            for key in (box["box_code"], f"{doc['id']}:{box['box_code']}"):
                if key in explanations:
                    explanation = explanations[key]
                    used.add(key)
            status = "tie" if delta == 0 else "explained" if explanation else "unexplained"
            finding = {"code": "ledger_reconcile", "box_code": box["box_code"], "page": box["page"],
                       "document_cents": box["value_cents"], "ledger_cents": total,
                       "delta_cents": delta, "status": status, "candidate_rows": candidates,
                       "explanation": explanation, "account_id": doc["account_id"]}
            findings.append(finding)
        crossfoot = [check for check in doc["checks"] if check.get("code") in {"qualified_dividends", "category_totals", "count_mismatch"}]
        documents.append({"document_id": doc["id"], "doc_type": doc["doc_type"], "issuer_key": doc["issuer_key"],
                          "boxes": findings, "crossfoot_checks": crossfoot,
                          "ledger_side": doc["doc_type"] != "1099-B"})
        if explanations and any(f"{doc['id']}:{b['box_code']}" in used or b["box_code"] in used for b in findings):
            checks = [c for c in doc["checks"] if c.get("code") != "ledger_reconcile"] + findings
            old = {key: value for key, value in doc.items() if key not in {"boxes", "lines", "checks"}}
            new = {**old, "checks_json": _json(checks)}
            if new != old:
                rows.append(_change("tax_documents", new, old))
    unknown = set(explanations) - used
    if unknown:
        raise ValidationError("Explanation does not name an income box: " + ", ".join(sorted(unknown)), error_code="unknown_income_box")
    plan = LedgerPlan(op="tax.doc.reconcile", selector={"year": year, "doc": doc_id}, reason=reason, rows=rows)
    options = [("--year", year), ("--doc", doc_id)]
    options.extend(("--explain", f"{key}={text}") for key, text in explanations.items())
    next_command = _commit_command(["reconcile"], options, reason or "explain ledger difference") if explanations else None
    data = _finish(args, conn, plan, {"year": year, "documents": documents}, next_command)
    counts = Counter(box["status"] for doc in documents for box in doc["boxes"])
    report = [f"Tax document reconciliation {year}: " + ", ".join(f"{status}={counts[status]}" for status in ("tie", "explained", "unexplained"))]
    for doc in documents:
        report.extend(f"{doc['document_id']} {box['box_code']}: {box['status']} delta_cents={box['delta_cents']}" for box in doc["boxes"])
        if not doc["ledger_side"]:
            report.append(f"{doc['document_id']}: 1099-B cross-foot only (no ledger side)")
    return _result(data, "\n".join(report), {**counts, "dry_run": data["dry_run"], "would_change": data["would_change"]})


def _defaults():
    return yaml.safe_load(_EXPECTATIONS_PATH.read_text(encoding="utf-8"))["expectations"]


def _stored_expectations(conn):
    row = conn.execute("SELECT * FROM settings WHERE key=?", (_SETTINGS_KEY,)).fetchone()
    entries = json.loads(row["value"]) if row else []
    if not isinstance(entries, list) or not all(isinstance(entry, dict) for entry in entries):
        raise ValidationError(f"{_SETTINGS_KEY} must be a JSON list of expectations", error_code="invalid_expectations")
    return entries, dict(row) if row else None


def _date_for_year(value, year):
    if value is None:
        return None
    rendered = str(value).format(year=year, next_year=year + 1)
    try:
        return date.fromisoformat(rendered).isoformat()
    except ValueError:
        raise ValidationError("corrected_check_after must be YYYY-MM-DD", error_code="invalid_date") from None


def _condition(conn, year, key):
    if not key:
        return True
    fact = tax_profile.get_fact(conn, year, key)
    if fact is None or fact["status"] in {"unknown", "declined"} or fact["value"] is None:
        return None
    value = fact["value"]
    if isinstance(value, bool):
        return value
    if value in ("true", "yes", 1):
        return True
    if value in ("false", "no", 0):
        return False
    return None


def _source_matches(doc, source, account_ids):
    if doc.get("source_id"):
        return doc["source_id"] == source["id"]
    if doc.get("account_id"):
        return doc["account_id"] in account_ids
    return _issuer(doc.get("issuer_name") or doc["issuer_key"]) == _issuer(source["institution_name"])


def _expectation_matrix(conn, year):
    docs = _live_documents(conn, year)
    defaults = _defaults()
    sources = [dict(row) for row in conn.execute("SELECT * FROM tax_sources WHERE tax_year=? AND status!='not_applicable' ORDER BY institution_name,profile_label", (year,)).fetchall()]
    entries = []
    for source in sources:
        accounts = [row["account_id"] for row in conn.execute("SELECT account_id FROM tax_source_accounts WHERE source_id=? ORDER BY account_id", (source["id"],)).fetchall()]
        source_docs = [doc for doc in docs if _source_matches(doc, source, accounts)]
        for account_id in accounts or [None]:
            matching_docs = [doc for doc in source_docs if doc["account_id"] in (account_id, None)]
            issuer_keys = sorted({doc["issuer_key"] for doc in matching_docs}) or [_issuer(source["institution_name"])]
            for issuer_key in issuer_keys:
                for rule in defaults:
                    if rule["source_kind"] == source["kind"]:
                        entries.append({**rule, "issuer_key": issuer_key, "source_id": source["id"], "account_id": account_id, "tax_year": year})
    stored, _ = _stored_expectations(conn)
    for rule in stored:
        if rule.get("tax_year") not in (None, year):
            continue
        entry = {key: value for key, value in rule.items() if value is not None}
        entry["tax_year"] = year
        candidates = [item for item in entries if item["issuer_key"] == entry["issuer_key"] and item["doc_type"] == entry["doc_type"]
                      and (entry.get("account_id") is None or item.get("account_id") == entry["account_id"])]
        if candidates:
            for item in candidates:
                item.update(entry)
        else:
            source = next((source for source in sources if _issuer(source["institution_name"]) == _issuer(entry["issuer_key"])), None)
            entry.setdefault("source_id", source["id"] if source else None)
            entry.setdefault("account_id", None)
            entries.append(entry)
    # Imported documents remain visible even without an inventory source/default.
    for doc in docs:
        if not any(item["issuer_key"] == doc["issuer_key"] and item["doc_type"] == doc["doc_type"]
                   and item.get("account_id") in (None, doc["account_id"]) for item in entries):
            entries.append({"tax_year": year, "issuer_key": doc["issuer_key"], "doc_type": doc["doc_type"],
                            "account_id": doc["account_id"], "source_id": doc["source_id"]})
    matrix = []
    for entry in entries:
        applies = _condition(conn, year, entry.get("condition"))
        matching = [doc for doc in docs if doc["issuer_key"] == entry["issuer_key"] and doc["doc_type"] == entry["doc_type"]
                    and (entry.get("account_id") is None or doc["account_id"] == entry["account_id"])
                    and doc["status"] not in {"rejected", "superseded"}]
        if applies is False and not matching:
            continue
        received = [doc for doc in matching if doc["status"] != "attested_none"]
        status = "received" if received else "attested" if matching else "conditional" if applies is None else "missing"
        matrix.append({**entry, "status": status, "document_ids": [doc["id"] for doc in matching],
                       "fetch_recipe": entry.get("fetch_recipe"),
                       "corrected_check_after": _date_for_year(entry.get("corrected_check_after"), year),
                       "condition": entry.get("condition"),
                       "question": f"Does {entry['condition']} apply for {year}?" if applies is None and not matching else None})
    return sorted(matrix, key=lambda item: (item["issuer_key"], item["doc_type"], item.get("account_id") or ""))


def expected(args, conn):
    """Report received/missing/attested/conditional without changing source cells."""
    year = _year(args)
    matrix = _expectation_matrix(conn, year)
    counts = Counter(row["status"] for row in matrix)
    report = [f"Expected tax documents {year}"]
    report.extend(f"{row['issuer_key']} {row['doc_type']}: {row['status']}" + (f" — {row['question']}" if row["question"] else "") for row in matrix)
    return _result({"year": year, "expectations": matrix}, "\n".join(report), dict(counts))


def add_expectation(args, conn):
    """Preview/add one per-user expectation to the DB settings owner."""
    incomplete = _incomplete_preview(args, "tax.doc.expectations.add",
                                     (("issuer_key", "--issuer-key"), ("doc_type", "--type")))
    if incomplete is not None:
        return incomplete
    reason = _reason(args)
    issuer_key, doc_type = _arg(args, "issuer_key"), _arg(args, "doc_type")
    if not issuer_key or not taxdocs._KEY.fullmatch(issuer_key) or issuer_key in {".", ".."}:
        raise ValidationError("--issuer-key must be a safe nonempty key", error_code="invalid_issuer_key")
    if doc_type not in taxdocs._DOC_TYPES:
        raise ValidationError("--type must be a supported tax document type", error_code="invalid_doc_type")
    year = _year(args) if _arg(args, "year") is not None else None
    account_id = _arg(args, "account_id")
    if account_id is not None and conn.execute("SELECT 1 FROM accounts WHERE id=?", (account_id,)).fetchone() is None:
        raise ValidationError("Account not found: " + account_id, error_code="account_not_found")
    entry = {"issuer_key": issuer_key, "doc_type": doc_type, "tax_year": year, "account_id": account_id,
             "fetch_recipe": _arg(args, "fetch_recipe"),
             "corrected_check_after": _date_for_year(_arg(args, "corrected_check_after"), year or default_prep_year())}
    entry = {key: value for key, value in entry.items() if value is not None}
    entries, old = _stored_expectations(conn)
    identity = lambda row: (row.get("issuer_key"), row.get("doc_type"), row.get("tax_year"), row.get("account_id"))
    previous = next((row for row in entries if identity(row) == identity(entry)), {})
    entry = {**{key: value for key, value in previous.items() if value is not None}, **entry}
    entries = [row for row in entries if identity(row) != identity(entry)] + [entry]
    new = {**(old or {}), "key": _SETTINGS_KEY, "value": _json(entries)}
    rows = [] if new == old else [_change("settings", new, old)]
    plan = LedgerPlan(op="tax.doc.expectations.add", selector=entry, reason=reason, rows=rows)
    next_command = _commit_command(["expectations", "add"], [
        ("--issuer-key", issuer_key), ("--type", doc_type), ("--year", year),
        ("--account-id", account_id), ("--fetch-recipe", entry.get("fetch_recipe")),
        ("--corrected-check-after", entry.get("corrected_check_after")),
    ], reason or "add expected document")
    data = _finish(args, conn, plan, {"expectation": entry, "settings_key": _SETTINGS_KEY}, next_command)
    return _result(data, f"Tax document expectation {issuer_key} {doc_type}: {'preview' if data['dry_run'] else 'committed'}")


def recheck_corrected(args, conn):
    """Surface forms due for a provider check, never claim one was performed."""
    year, reason = _year(args), _reason(args)
    matrix, due, today = _expectation_matrix(conn, year), [], date.today().isoformat()
    for doc in _live_documents(conn, year):
        if doc["status"] in {"rejected", "superseded"}:
            continue
        expectations = [entry for entry in matrix if doc["id"] in entry["document_ids"] and entry["corrected_check_after"]]
        if not expectations:
            continue
        threshold = min(entry["corrected_check_after"] for entry in expectations)
        if threshold <= today and (doc["last_checked_at"] is None or doc["last_checked_at"][:10] < threshold):
            due.append({**doc, "corrected_check_after": threshold,
                        "fetch_recipe": expectations[0]["fetch_recipe"],
                        "next": "Check the issuer dashboard; import any corrected PDF as a new document version."})
    plan = LedgerPlan(op="tax.doc.recheck-corrected", selector={"year": year}, reason=reason)
    data = preview_plan(plan, extra={"year": year, "due": due, "as_of": today, "side_effects": []},
                        next_command="finance_cli tax doc recheck-corrected --commit"
                        if _arg(args, "year") is None else f"finance_cli tax doc recheck-corrected --year {year} --commit")
    report = [f"Corrected document rechecks {year}: {len(due)} due (no dashboard check recorded)"]
    report.extend(f"{doc['id']} {doc['issuer_key']} {doc['doc_type']}: due since {doc['corrected_check_after']}" for doc in due)
    return _result(data, "\n".join(report), {"due": len(due), "dry_run": data["dry_run"], "would_change": 0})


def attest_none(args, conn):
    """Append a user dashboard attestation for a 1099-K, preserving history."""
    incomplete = _incomplete_preview(args, "tax.doc.attest-none",
                                     (("issuer_key", "--issuer-key"), ("doc_type", "--type")))
    if incomplete is not None:
        return incomplete
    year, reason = _year(args), _reason(args)
    issuer_key, doc_type, account_id = _arg(args, "issuer_key"), _arg(args, "doc_type"), _arg(args, "account_id")
    if doc_type != "1099-K":
        raise ValidationError("attest-none supports --type 1099-K only", error_code="invalid_attestation_type")
    if not issuer_key or not taxdocs._KEY.fullmatch(issuer_key) or issuer_key in {".", ".."}:
        raise ValidationError("--issuer-key must be a safe nonempty key", error_code="invalid_issuer_key")
    account = None
    if account_id is not None:
        account = conn.execute("SELECT * FROM accounts WHERE id=?", (account_id,)).fetchone()
        if account is None:
            raise ValidationError("Account not found: " + account_id, error_code="account_not_found")
    last4 = account["card_ending"] if account else None
    if last4 is not None and not re.fullmatch(r"[0-9]{4}", str(last4)):
        last4 = None
    previous = conn.execute("SELECT * FROM tax_documents WHERE tax_year=? AND issuer_key=? AND doc_type=? AND IFNULL(recipient_account_last4,'')=? ORDER BY version DESC LIMIT 1", (year, issuer_key, doc_type, last4 or "")).fetchone()
    source = conn.execute("SELECT s.id FROM tax_sources s JOIN tax_source_accounts a ON a.source_id=s.id WHERE s.tax_year=? AND a.account_id=? ORDER BY s.id LIMIT 1", (year, account_id)).fetchone() if account_id else None
    now = datetime.now(timezone.utc).isoformat()
    document = {"id": "taxdoc_attest_" + uuid4().hex, "tax_year": year, "source_id": source["id"] if source else None,
                "issuer_key": issuer_key, "doc_type": doc_type, "account_id": account_id,
                "recipient_account_last4": last4, "version": previous["version"] + 1 if previous else 1,
                "supersedes_id": previous["id"] if previous else None, "corrected": 0,
                "status": "attested_none", "extraction_method": "attestation", "file_sha256": None,
                "file_relpath": None, "attested_by": getpass.getuser(), "attested_at": now,
                "note": reason, "checks_json": "[]"}
    rows = []
    # A hashless historical attestation must retain its status to satisfy the
    # schema's PDF-or-attestation invariant; version/supersedes_id owns history.
    if previous and previous["status"] != "attested_none":
        old = dict(previous)
        rows.append(_change("tax_documents", {**old, "status": "superseded"}, old))
    rows.append(_change("tax_documents", document))
    plan = LedgerPlan(op="tax.doc.attest-none", selector={"year": year, "issuer_key": issuer_key, "doc_type": doc_type}, reason=reason, rows=rows)
    next_command = _commit_command(["attest-none"], [
        ("--year", year), ("--issuer-key", issuer_key), ("--type", doc_type),
        ("--account-id", account_id),
    ], reason or "dashboard checked")
    data = _finish(args, conn, plan, {"document": document}, next_command)
    return _result(data, f"1099-K no-form attestation {issuer_key} {year}: {'preview' if data['dry_run'] else 'committed'}")
