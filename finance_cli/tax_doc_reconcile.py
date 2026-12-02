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
from types import SimpleNamespace
from uuid import uuid4

import yaml

from . import tax_bridge, tax_profile, tax_sources, taxdocs
from .advisory.tax_tables import load_year
from .commands.common import default_prep_year
from .exceptions import ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, commit_plan, preview_plan
from .transfer_pairs import description_names_payer

_EXPECTATIONS_PATH = Path(__file__).with_name("data") / "tax_document_expectations.yaml"
_SETTINGS_KEY = "tax_documents.expected"
# These are income boxes, not withheld tax, expense, basis, or reporting flags.
_INCOME_BOXES = {
    "1099-DIV": {"1a": "dividend", "1b": "qualified dividend", "2a": "capital gain", "2b": "unrecaptured section 1250", "2c": "section 1202", "2d": "collectibles", "5": "section 199a", "12": "tax exempt interest", "13": "private activity bond"},
    "1099-INT": {"1": "interest", "3": "treasury interest", "8": "tax exempt interest", "9": "private activity bond", "10": "market discount"},
    "1099-MISC": {"1": "rent", "2": "royalt", "3": "other income", "5": "fishing", "6": "medical", "8": "substitute payment", "9": "crop insurance", "10": "attorney", "11": "fish resale", "13": "golden parachute", "14": "deferred compensation", "15": "deferred compensation"},
}
# Boxes reporting what one payer paid the recipient, compared with that payer's Schedule C gross receipts
# (``tax_bridge``'s line 1 rows). A monthly 1099-K box compares one month (the value is the month number).
_PAYER_INCOME_BOXES = {
    "1099-NEC": {"1": None},
    "1099-K": {"1a": None, **{f"5{letter}": month for month, letter in enumerate("abcdefghijkl", start=1)}},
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


def _payer_rows(conn, doc, year, gross_receipt_ids):
    """The payer's rows in the form's account: its name is in the description, the account is the payer's own, or the
    user linked the row to this form (``txn evidence add`` with the form's file). ``matched`` is whether the row counts
    in Schedule C gross receipts (line 1)."""
    if doc["account_id"] is None:
        return []
    payer = doc.get("issuer_name") or doc["issuer_key"]
    rows = conn.execute(
        """SELECT t.id, t.date, t.description, t.amount_cents, c.name AS category, t.source_category, t.use_type,
                  a.institution_name,
                  EXISTS (SELECT 1 FROM transaction_evidence e JOIN agent_artifacts f ON f.id = e.artifact_id
                           WHERE e.transaction_id = t.id AND f.sha256 = ?) AS linked_to_form
             FROM transactions t LEFT JOIN categories c ON c.id=t.category_id JOIN accounts a ON a.id=t.account_id
            WHERE t.account_id=? AND t.date>=? AND t.date<? AND t.is_active=1
              AND NOT EXISTS (SELECT 1 FROM transactions child
                              WHERE child.parent_transaction_id=t.id AND child.is_active=1)
            ORDER BY t.date,t.id""",
        (doc["file_sha256"], doc["account_id"], f"{year}-01-01", f"{year + 1}-01-01"),
    ).fetchall()
    return [
        {**{key: row[key] for key in ("id", "date", "description", "amount_cents", "category", "source_category", "use_type")},
         "linked_to_form": bool(row["linked_to_form"]), "matched": row["id"] in gross_receipt_ids}
        for row in rows
        if row["linked_to_form"] or description_names_payer(row["description"], payer)
        or description_names_payer(row["institution_name"], payer)
    ]


def _form_artifact_id(conn, doc):
    row = conn.execute("SELECT id FROM agent_artifacts WHERE sha256 = ? ORDER BY created_at, id LIMIT 1",
                       (doc["file_sha256"],)).fetchone()
    return row["id"] if row else None


def _candidate_lines(box):
    """The rows a compared box looked at: each one counted in the ledger figure, and each inflow that was not."""
    shown = [row for row in box["candidate_rows"] if row["matched"] or row["amount_cents"] > 0]
    left_out = "not business income" if box["compared_with"] == "payer_gross_receipts" else "other category"
    lines = [
        f"    {'counted' if row['matched'] else left_out:<19} {row['date']}  {row['description']}  "
        f"${row['amount_cents'] / 100:,.2f}  {row['category'] or 'uncategorized'}  {row['id']}"
        for row in shown[:10]
    ]
    if len(shown) > 10:
        lines.append(f"    (+{len(shown) - 10} more rows; --format json lists every row)")
    return lines


def reconcile(args, conn):
    """Report every box of each form: income boxes are compared with the ledger; every other box is listed as
    not compared with the reason (the ledger holds no figure for withholding, expense, basis or flag boxes).
    Persist only explicitly supplied explanations."""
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
    gross_receipt_ids = None
    for doc in docs:
        ledger = _ledger_rows(conn, doc["account_id"], year)
        payer_boxes = _PAYER_INCOME_BOXES.get(doc["doc_type"], {})
        payer_rows = None
        artifact_id = _form_artifact_id(conn, doc) if payer_boxes else None
        findings, not_compared = [], []
        previous = {(check.get("box_code"), check.get("page")): check for check in doc["checks"]
                    if check.get("code") == "ledger_reconcile"}
        for box in doc["boxes"]:
            code = str(box["box_code"]).strip().lower().removeprefix("box ").strip()
            kind = ("payer", code, payer_boxes[code]) if code in payer_boxes else _box_kind(doc["doc_type"], box)
            if kind is None or box["value_cents"] is None:
                reason = ("no value on the form" if box["value_cents"] is None
                          else "1099-B is checked by cross-foot only; no ledger figure for this box" if doc["doc_type"] == "1099-B"
                          else "no ledger figure for this box")
                not_compared.append({"code": "ledger_reconcile", "box_code": box["box_code"], "page": box["page"],
                                     "label": box.get("label"), "document_cents": box["value_cents"],
                                     "ledger_cents": None, "delta_cents": None, "status": "not_compared",
                                     "reason": reason, "account_id": doc["account_id"]})
                continue
            family, code, selector = kind
            if family == "payer":
                if payer_rows is None:
                    if gross_receipt_ids is None:
                        gross_receipt_ids = set(tax_bridge.schedule_c_transaction_groups(
                            conn, start=date(year, 1, 1), end=date(year, 12, 31), tax_year=year)["income"]["row_ids"])
                    payer_rows = _payer_rows(conn, doc, year, gross_receipt_ids)
                candidates = [row for row in payer_rows if selector is None or int(row["date"][5:7]) == selector]
            else:
                candidates = [{**row, "matched": _matches_income(row, family, code, selector)} for row in ledger]
            linked = doc["account_id"] is not None
            total = sum(row["amount_cents"] for row in candidates if row["matched"]) if linked else None
            # Without a linked account the ledger side is unknown, except for a zero box: a form reporting no
            # income from this payer has nothing to reconcile (a linked account still compares its rows).
            if total is not None:
                delta = box["value_cents"] - total
            else:
                delta = 0 if box["value_cents"] == 0 else None
            explanation = previous.get((box["box_code"], box["page"]), {}).get("explanation")
            for key in (box["box_code"], f"{doc['id']}:{box['box_code']}"):
                if key in explanations:
                    explanation = explanations[key]
                    used.add(key)
            status = "tie" if delta == 0 else "explained" if explanation else "unexplained"
            finding = {"code": "ledger_reconcile", "box_code": box["box_code"], "page": box["page"],
                       "label": box.get("label"), "document_cents": box["value_cents"], "ledger_cents": total,
                       "delta_cents": delta, "status": status, "candidate_rows": candidates,
                       "compared_with": "payer_gross_receipts" if family == "payer" else "income_category",
                       "explanation": explanation, "account_id": doc["account_id"]}
            findings.append(finding)
        crossfoot = [check for check in doc["checks"] if check.get("code") in {"qualified_dividends", "category_totals", "count_mismatch"}]
        documents.append({"document_id": doc["id"], "doc_type": doc["doc_type"], "issuer_key": doc["issuer_key"],
                          "boxes": findings + not_compared, "crossfoot_checks": crossfoot,
                          "ledger_side": doc["doc_type"] != "1099-B", "artifact_id": artifact_id})
        if explanations and any(f"{doc['id']}:{b['box_code']}" in used or b["box_code"] in used for b in findings):
            checks = [c for c in doc["checks"] if c.get("code") != "ledger_reconcile"] + findings
            old = {key: value for key, value in doc.items() if key not in {"boxes", "lines", "checks"}}
            new = {**old, "checks_json": _json(checks)}
            if new != old:
                rows.append(_change("tax_documents", new, old))
    open_payer_boxes = [(doc, box) for doc in documents for box in doc["boxes"]
                        if box.get("compared_with") == "payer_gross_receipts" and box["status"] != "tie"]
    if open_payer_boxes:
        claimed = {row["id"] for live in _live_documents(conn, year)
                   if live["doc_type"] in _PAYER_INCOME_BOXES and live["status"] not in {"rejected", "superseded", "attested_none"}
                   for row in _payer_rows(conn, live, year, gross_receipt_ids)}
        for doc, box in open_payer_boxes:
            selector = _PAYER_INCOME_BOXES[doc["doc_type"]][str(box["box_code"]).strip().lower().removeprefix("box ").strip()]
            box["unclaimed_rows"] = [
                row for row in _ledger_rows(conn, box["account_id"], year)
                if row["id"] in gross_receipt_ids and row["id"] not in claimed
                and (selector is None or int(row["date"][5:7]) == selector)
            ]
    unknown = set(explanations) - used
    if unknown:
        raise ValidationError("Explanation does not name an income box: " + ", ".join(sorted(unknown)), error_code="unknown_income_box")
    plan = LedgerPlan(op="tax.doc.reconcile", selector={"year": year, "doc": doc_id}, reason=reason, rows=rows)
    options = [("--year", year), ("--doc", doc_id)]
    options.extend(("--explain", f"{key}={text}") for key, text in explanations.items())
    next_command = _commit_command(["reconcile"], options, reason or "explain ledger difference") if explanations else None
    data = _finish(args, conn, plan, {"year": year, "documents": documents}, next_command)
    counts = Counter(box["status"] for doc in documents for box in doc["boxes"])
    report = [f"Tax document reconciliation {year}: " + ", ".join(f"{status}={counts[status]}" for status in ("tie", "explained", "unexplained", "not_compared"))]
    for doc in documents:
        report.append(f"{doc['document_id']} ({doc['doc_type']}, {doc['issuer_key']}):")
        for box in doc["boxes"]:
            label = f" {box['label']}" if box.get("label") else ""
            form = "-" if box["document_cents"] is None else f"${box['document_cents'] / 100:,.2f}"
            if box["status"] == "not_compared":
                report.append(f"  box {box['box_code']}{label}: form {form}; not compared: {box['reason']}")
                continue
            ledger = "unknown (no linked account)" if box["ledger_cents"] is None else f"${box['ledger_cents'] / 100:,.2f}"
            delta = "-" if box["delta_cents"] is None else f"${box['delta_cents'] / 100:,.2f}"
            line = f"  box {box['box_code']}{label}: form {form}, ledger {ledger}, delta {delta}: {box['status']}"
            report.append(line + (f" ({box['explanation']})" if box["status"] == "explained" else ""))
            if box["status"] != "tie":
                report.extend(_candidate_lines(box))
                report.extend(
                    f"    {'no form names it':<19} {row['date']}  {row['description']}  ${row['amount_cents'] / 100:,.2f}  "
                    f"{row['category'] or 'uncategorized'}  {row['id']}"
                    for row in box.get("unclaimed_rows", [])[:10]
                )
        unexplained = [box for box in doc["boxes"] if box["status"] == "unexplained"]
        if any(box["compared_with"] == "payer_gross_receipts" for box in unexplained) and doc["artifact_id"]:
            report.append(
                "  Next, for each deposit from this payer that does not name it (a mobile check deposit, a shortened "
                "name): " + shlex.join([
                    "finance_cli", "txn", "evidence", "add", "--txn", "<txn_id>", "--artifact", doc["artifact_id"],
                    "--kind", "other", "--commit", "--reason", "<reason>",
                ])
            )
        interest = [row["id"] for box in unexplained if box["compared_with"] == "income_category"
                    for row in box["candidate_rows"] if not row["matched"] and row["amount_cents"] > 0
                    and "interest" in _normal(row["description"]).split()]
        if interest and doc["doc_type"] in {"1099-INT", "composite"}:
            report.append("  Next, to count the interest rows: " + shlex.join([
                "finance_cli", "txn", "categorize", "--bulk", "--ids", ",".join(dict.fromkeys(interest)),
                "--category", "Income: Interest",
            ]))
        if unexplained:
            lead = "Or explain the difference" if report[-1].startswith("  Next") else "Next, explain the difference"
            report.append(f"  {lead}: " + shlex.join([
                "finance_cli", "tax", "doc", "reconcile", "--year", str(year), "--doc", doc["document_id"],
                "--explain", f"{unexplained[0]['box_code']}=<why the ledger differs>", "--commit", "--reason", "<reason>",
            ]))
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


def form_attestations(conn, year):
    """The one owner of "this form was not issued": each taxpayer statement that a form does not exist.

    Two records carry it: a ``tax doc attest-none`` document (``status`` ``attested_none``, keyed by issuer,
    type and account) and a ``tax sources mark --kind tax_form|attestation --state attested`` evidence row
    (keyed by source, form and account). ``tax doc expected`` (and through it readiness and the filing
    export) reads only this.
    """
    attestations = [
        {"record": "document", "id": doc["id"], "issuer_key": doc["issuer_key"], "source_id": None,
         "doc_type": doc["doc_type"], "account_id": doc["account_id"], "statement": doc["note"]}
        for doc in _live_documents(conn, year) if doc["status"] == "attested_none"
    ]
    rows = conn.execute(
        """SELECT e.id, e.source_id, e.account_id, e.detail_json, e.attestation_text
             FROM tax_source_evidence e JOIN tax_sources s ON s.id = e.source_id
            WHERE s.tax_year = ? AND e.period = ? AND e.state = 'attested' AND e.supersedes_id IS NULL
              AND e.evidence_kind IN ('tax_form', 'attestation')
            ORDER BY e.created_at, e.id""",
        (year, str(year)),
    ).fetchall()
    for row in rows:
        form = json.loads(row["detail_json"] or "{}").get("form")
        if form:
            attestations.append({"record": "source_evidence", "id": row["id"], "issuer_key": None,
                                 "source_id": row["source_id"], "doc_type": form, "account_id": row["account_id"],
                                 "statement": row["attestation_text"]})
    return attestations


def _attestation_for(entry, attestations):
    for item in attestations:
        if item["doc_type"] != entry["doc_type"]:
            continue
        if item["record"] == "document":
            if item["issuer_key"] == entry["issuer_key"] and (entry.get("account_id") is None or item["account_id"] == entry["account_id"]):
                return item
        elif item["source_id"] == entry.get("source_id") and item["account_id"] in (None, entry.get("account_id")):
            return item
    return None


def _ledger_basis(conn, year, account_id, rule):
    """What the books show for a form that needs a reason (``ledger_basis`` in the packaged defaults): the account's
    income for the form's box against the form's reporting threshold in the year's tax tables."""
    basis = rule["ledger_basis"]
    doc_type, box = rule["doc_type"], str(basis["box"])
    selector = _INCOME_BOXES[doc_type][box]
    income = sum(row["amount_cents"] for row in _ledger_rows(conn, account_id, year)
                 if _matches_income(row, doc_type, box, selector))
    threshold = int(load_year(year).form_1099_thresholds[basis["threshold"]])
    return {"box": box, "income": selector, "income_cents": income, "threshold_cents": threshold,
            "reached": income >= threshold}


def _account_label(conn, account_id):
    if account_id is None:
        return ""
    row = conn.execute("SELECT account_name, institution_name, card_ending FROM accounts WHERE id=?", (account_id,)).fetchone()
    name = (row["account_name"] or row["institution_name"]) if row else None
    return f" for account {name} ({account_id})" if name else f" for account {account_id}"


def _money(cents):
    return f"${cents / 100:,.2f}"


def _summary(entry, account):
    """The expectation as one sentence: what is expected, from whom, its state and why."""
    head = f"{entry['doc_type']} from {entry['issuer_key']}{account}"
    basis = entry.get("ledger_basis")
    why = (f" (the books show {_money(basis['income_cents'])} of {basis['income']} income, the reporting threshold is "
           f"{_money(basis['threshold_cents'])})") if basis else ""
    if entry["status"] == "missing" and entry.get("on_file"):
        return f"Expected {head} is on file but not imported."
    if entry["status"] == "missing":
        return f"Expected {head} is missing{why}."
    if entry["status"] == "conditional":
        return f"{head} is expected only if the answer is yes: {entry['question']}"
    if entry["status"] == "attested":
        return f'{head}: no form was issued; taxpayer\'s statement: "{entry["statement"]}"'
    if entry["status"] == "not_expected":
        return f"{head} is not expected{why}."
    return f"{head} received."


def attest_none_command(year, entry):
    """The step that records the taxpayer's statement that an expected form was never issued."""
    return _commit_command(["attest-none"], [
        ("--year", year), ("--issuer-key", entry["issuer_key"]), ("--type", entry["doc_type"]),
        ("--account-id", entry.get("account_id")),
    ], "<taxpayer statement>")


def import_command(year, entry):
    """The step that imports a form the taxpayer has on file (``entry["on_file"]``, else a placeholder path); the
    payload is the extraction transcribed from the form."""
    return shlex.join(["finance_cli", "tax", "doc", "import", "--file", entry.get("on_file") or "<the form PDF>",
                       "--year", str(year), "--issuer-key", entry["issuer_key"], "--type", entry["doc_type"],
                       "--payload", "<extraction payload JSON file>"])


def _forms_on_file(conn, year):
    """Source evidence that a form is in hand but not necessarily imported: the manifest's file or a mark."""
    rows = conn.execute(
        """SELECT e.* FROM tax_source_evidence e JOIN tax_sources s ON s.id = e.source_id
            WHERE s.tax_year = ? AND e.period = ? AND e.evidence_kind = 'tax_form'
              AND e.state IN ('acquired', 'reconciled') AND e.supersedes_id IS NULL
            ORDER BY e.created_at, e.id""",
        (year, str(year)),
    ).fetchall()
    return [dict(row) for row in rows]


def _expectation_matrix(conn, year):
    docs = _live_documents(conn, year)
    defaults = _defaults()
    sources = [dict(row) for row in conn.execute("SELECT * FROM tax_sources WHERE tax_year=? AND status!='not_applicable' ORDER BY institution_name,profile_label", (year,)).fetchall()]
    entries = []
    for source in sources:
        accounts = [row["account_id"] for row in conn.execute("SELECT account_id FROM tax_source_accounts WHERE source_id=? ORDER BY account_id", (source["id"],)).fetchall()]
        # The packaged defaults for the source's kind, plus the forms the user recorded the source sends
        # (`tax sources add --expect`, a client's 1099-NEC): a declared form is expected whatever the books show
        # or the profile says.
        declared = set(tax_sources.expected_periods_for_source(source, year)[1])
        rules = [{**rule, "ledger_basis": None, "condition": None} if rule["doc_type"] in declared else rule
                 for rule in defaults if rule["source_kind"] == source["kind"]]
        rules += [{"source_kind": source["kind"], "doc_type": form}
                  for form in sorted(declared - {rule["doc_type"] for rule in rules})]
        own_types = {rule["doc_type"] for rule in rules}
        # The institution's own forms name its issuer key; a form from someone else imported against the same
        # account (a client's 1099-NEC, a processor's 1099-K) never relabels or adds what the institution owes.
        source_docs = [doc for doc in docs if doc["doc_type"] in own_types and _source_matches(doc, source, accounts)]
        for account_id in accounts or [None]:
            matching_docs = [doc for doc in source_docs if doc["account_id"] in (account_id, None)]
            issuer_keys = sorted({doc["issuer_key"] for doc in matching_docs}) or [_issuer(source["institution_name"])]
            for issuer_key in issuer_keys:
                for rule in rules:
                    entry = {**rule, "issuer_key": issuer_key, "source_id": source["id"], "account_id": account_id, "tax_year": year}
                    if rule.get("ledger_basis"):
                        entry["ledger_basis"] = _ledger_basis(conn, year, account_id, rule)
                    entries.append(entry)
    stored, _ = _stored_expectations(conn)
    for rule in stored:
        if rule.get("tax_year") not in (None, year):
            continue
        # A form the user said to expect is expected whatever the books show.
        entry = {**{key: value for key, value in rule.items() if value is not None}, "ledger_basis": None}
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
    attestations = form_attestations(conn, year)
    forms_on_file = _forms_on_file(conn, year)
    source_types = {}
    for entry in entries:
        source_types.setdefault(entry.get("source_id"), set()).add(entry["doc_type"])
    matrix = []
    for entry in entries:
        applies = _condition(conn, year, entry.get("condition"))
        matching = [doc for doc in docs if doc["issuer_key"] == entry["issuer_key"] and doc["doc_type"] == entry["doc_type"]
                    and (entry.get("account_id") is None or doc["account_id"] == entry["account_id"])
                    and doc["status"] not in {"rejected", "superseded", "attested_none"}]
        attestation = None if matching else _attestation_for(entry, attestations)
        # A form the taxpayer has in hand (the source's evidence) is expected whatever the books or profile say;
        # evidence that names no form is the form of a source that sends one kind.
        held = [] if matching or attestation else [
            row for row in forms_on_file
            if row["source_id"] == entry.get("source_id") and row["account_id"] in (None, entry.get("account_id"))
            and json.loads(row["detail_json"] or "{}").get("form") in (
                (entry["doc_type"], None) if len(source_types[entry.get("source_id")]) == 1 else (entry["doc_type"],))]
        on_file = tax_sources.artifact_path(held, "<the form PDF>") if held else None
        if applies is False and not matching and attestation is None and on_file is None:
            continue
        basis = entry.get("ledger_basis")
        status = ("received" if matching else "attested" if attestation else "missing" if on_file
                  else "conditional" if applies is None
                  else "not_expected" if basis and not basis["reached"] else "missing")
        row = {**entry, "status": status, "on_file": on_file,
               "document_ids": [doc["id"] for doc in matching] or ([attestation["id"]] if attestation and attestation["record"] == "document" else []),
               "attestation": attestation, "statement": attestation["statement"] if attestation else None,
               "ledger_basis": basis,
               "fetch_recipe": entry.get("fetch_recipe"),
               "corrected_check_after": _date_for_year(entry.get("corrected_check_after"), year),
               "condition": entry.get("condition"),
               "question": f"Does {entry['condition']} apply for {year}?" if status == "conditional" else None}
        # Without a linked account, a source's profile label (checking 2207, savings 8854) tells apart the
        # expectations one issuer key has for several sources.
        source = next((item for item in sources if item["id"] == row.get("source_id")), None)
        scope = (_account_label(conn, row["account_id"]) if row.get("account_id")
                 else f" for {source['institution_name']} [{source['profile_label']}]"
                 if source and source["profile_label"] else "")
        row["summary"] = _summary(row, scope)
        matrix.append(row)
    return sorted(matrix, key=lambda item: (item["issuer_key"], item["doc_type"], item.get("account_id") or ""))


def source_form_states(conn, year):
    """Each source's expected form as the documents record it: ``{(source_id, doc_type): {...}}``.

    The documents own a form's state (one inventory for ``tax doc expected``, ``tax sources status`` and
    readiness): ``attested`` when no form was issued, ``reconciled`` when every imported copy is verified and
    ``tax doc reconcile`` ties (or explains) each box it compares with the ledger, or, for a form with no ledger
    side (a 1099-B), its cross-foot checks all pass; ``acquired`` when imported but not tied, and ``unknown`` when
    missing. Several expectations for one source and form (one per linked account)
    count as their weakest. ``document_ids`` and ``issuer_key`` name the copy the next step works on;
    ``unverified`` lists its imported copies whose boxes are not verified yet."""
    rows = [row for row in _expectation_matrix(conn, year) if row.get("source_id") and row["status"] != "not_expected"]
    verified = {doc["id"] for doc in _live_documents(conn, year) if doc["status"] == "verified"}
    tied = set()
    if any(row["status"] == "received" for row in rows):
        tied = {
            doc["document_id"] for doc in reconcile(SimpleNamespace(year=year), conn)["data"]["documents"]
            if doc["document_id"] in verified and (
                any(box["status"] in {"tie", "explained"} for box in doc["boxes"])
                and not any(box["status"] == "unexplained" for box in doc["boxes"])
                if doc["ledger_side"]
                else bool(doc["crossfoot_checks"]) and all(check.get("passed") for check in doc["crossfoot_checks"])
            )
        }
    states = {}
    for row in rows:
        if row["status"] == "received":
            state = "reconciled" if all(doc_id in tied for doc_id in row["document_ids"]) else "acquired"
        else:
            state = "attested" if row["status"] == "attested" else "unknown"
        key = (row["source_id"], row["doc_type"])
        if key not in states or tax_sources.cell_rank(state) < tax_sources.cell_rank(states[key]["state"]):
            documents = row["document_ids"] if row["status"] == "received" else []
            states[key] = {"state": state, "document_ids": documents, "issuer_key": row["issuer_key"],
                           "account_id": row.get("account_id"),
                           "unverified": [doc_id for doc_id in documents if doc_id not in verified]}
    return states


def expected(args, conn):
    """Report received/missing/attested/conditional without changing source cells.

    ``expectations`` lists every form expected of the year's sources; ``not_expected`` the default forms whose
    reason the books do not give (a bank's 1099-INT below the interest reporting threshold)."""
    year = _year(args)
    rows = _expectation_matrix(conn, year)
    matrix = [row for row in rows if row["status"] != "not_expected"]
    not_expected = [row for row in rows if row["status"] == "not_expected"]
    counts = Counter(row["status"] for row in matrix)
    report = [f"Expected tax documents {year}"]
    for row in matrix:
        line = f"{row['issuer_key']} {row['doc_type']}: {row['status']}"
        if row["question"]:
            line += f" — {row['question']}"
        elif row["status"] in {"attested", "missing"}:
            line += f" — {row['summary']}"
        report.append(line)
        if row["status"] == "missing" and row["on_file"]:
            report.append(f"  Import it: {import_command(year, row)}")
        elif row["status"] == "missing":
            report.append(f"  If it was never issued, record the taxpayer's statement: {attest_none_command(year, row)}")
    if not_expected:
        report.append("Not expected (the books give no reason for the form):")
        report.extend(f"  {row['summary']}" for row in not_expected)
    next_command = None
    if not matrix:
        if tax_sources.count_sources(conn, year) == 0:
            next_command = tax_sources.add_source_command(year)
            report.append(f"No tax sources recorded for {year}; expected documents come from the source inventory.")
        else:
            next_command = (f"finance_cli tax doc expectations add --year {year} --issuer-key <issuer-key> "
                            "--type <doc-type> --commit --reason '<why>'")
            report.append(f"No tax document is expected from the {year} sources; record any form an institution "
                          "issues (doc type such as 1099-INT, 1099-K, 1099-NEC).")
        report.append(f"Next: {next_command}")
    return _result({"year": year, "expectations": matrix, "not_expected": not_expected, "next": next_command},
                   "\n".join(report), dict(counts))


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
    """Record the taxpayer's statement that a form of any type was not issued; appends a version, preserving history.

    The statement (``--reason``) is kept on the attestation and shown wherever the expectation is listed."""
    incomplete = _incomplete_preview(args, "tax.doc.attest-none",
                                     (("issuer_key", "--issuer-key"), ("doc_type", "--type")))
    if incomplete is not None:
        return incomplete
    year, reason = _year(args), _reason(args)
    issuer_key, doc_type, account_id = _arg(args, "issuer_key"), _arg(args, "doc_type"), _arg(args, "account_id")
    if doc_type not in taxdocs._DOC_TYPES:
        raise ValidationError("--type must be a supported tax document type", error_code="invalid_doc_type")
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
    ], reason or "<taxpayer statement>")
    data = _finish(args, conn, plan, {"document": document}, next_command)
    head = (f"{doc_type} no-form attestation {issuer_key} {year}{_account_label(conn, account_id)}: "
            f"{'preview; nothing saved' if data['dry_run'] else 'committed'}")
    lines = [head + (f'; taxpayer\'s statement: "{reason}"' if reason else "")]
    if data["dry_run"]:
        lines.append(f"Next: {next_command}")
    return _result(data, "\n".join(lines))
