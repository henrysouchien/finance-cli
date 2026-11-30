"""Strict agent-extracted prior returns; no PDF parsing or identity data.

Import JSON fields: source_pdf_sha256, filing_status, form_set (strings),
extraction (line name -> {value: integer cents, page: positive integer, cite: text}),
carryforwards (item, amount_cents, page_cite, evidence_class, optional derivation,
jurisdiction, to_tax_year, confirmed, notes), income_documents ({issuer, doc_type,
optional kind}), standard_or_itemized, confirmed_by_user, optional tax_year.
Required extraction line: agi_cents. Optional cross-foot lines: total_income_cents
and adjustments_to_income_cents. Form 8829 area inputs are business_area_sqft and
total_area_sqft; Schedule D worksheet inputs are schedule_d_line_7_cents,
schedule_d_line_15_cents, schedule_d_line_21_cents, taxable_income_cents.

AGI and its cross-foot inputs are hidden unless explicit show --reveal is used.
AGI never enters the mutation journal. Superseded rows point to their replacement,
as in tax_payments; import-created carryforwards retain their prior return ID in
derivation_json. Imported carryforwards omitted by a corrected return point to
themselves to retain history without leaving a live opening balance. Manual
carryforwards are not retired merely because they cite the same PDF.
"""
from __future__ import annotations

import hashlib
import json
import re
import shlex
from pathlib import Path
from typing import Any
from uuid import uuid4

from . import tax_profile
from .advisory.tax_tables import default_prep_year
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, resolve_backup
from .redaction import redact_text

ITEMS = ('capital_loss_st', 'capital_loss_lt', 'qbi_loss', 'home_office_8829',
         'nol_federal', 'nol_state', 'foreign_tax_credit', 'form_4952',
         'passive_loss', 'charitable', 'amt_credit', 'other')
EVIDENCE_CLASSES = ('SRC', 'LOCK', 'DER', 'INF', 'OPEN')
_LINES = frozenset({'agi_cents', 'total_income_cents', 'adjustments_to_income_cents',
    'total_tax_cents', 'schedule_c_net_cents', 'home_office_8829_cents',
    'business_area_sqft', 'total_area_sqft', 'schedule_d_line_7_cents',
    'schedule_d_line_15_cents', 'schedule_d_line_21_cents', 'taxable_income_cents'})
_AGI_FIELDS = frozenset({'agi_cents', 'total_income_cents', 'adjustments_to_income_cents'})
_TOP = frozenset({'tax_year', 'source_pdf_sha256', 'filing_status', 'form_set',
    'extraction', 'income_documents', 'carryforwards', 'standard_or_itemized', 'confirmed_by_user'})
_CF = frozenset({'item', 'amount_cents', 'page_cite', 'evidence_class', 'derivation',
    'jurisdiction', 'to_tax_year', 'confirmed', 'notes'})
_NUMERIC_FIELDS = frozenset({'tax_year', 'from_year', 'to_year', 'from_tax_year',
    'to_tax_year', 'year', 'version', 'page', 'capital_loss_st', 'capital_loss_lt'})
_IMPORT_ORIGIN = '_prior_year_import_id'
_ACCOUNT_SHAPE = re.compile(r'(?<![A-Za-z0-9])(?:\d[ -]?){8,17}\d(?![A-Za-z0-9])')
_SSN_SHAPE = re.compile(r'(?<![A-Za-z0-9])\d{3}[ -]\d{2}[ -]\d{4}(?![A-Za-z0-9])')


def _invalid(message: str, code: str = 'invalid_prior_year') -> None:
    raise ValidationError(message, error_code=code)


def _json(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    except (ValueError, TypeError):
        _invalid('Extraction must contain finite JSON values')


def _load_json(text: str) -> Any:
    def unique_object(pairs):
        value = {}
        for key, child in pairs:
            if key in value:
                _invalid('Extraction JSON contains a duplicate object field')
            value[key] = child
        return value

    def reject_constant(value):
        _invalid('Extraction JSON cannot contain non-finite numbers')

    return json.loads(text, object_pairs_hook=unique_object, parse_constant=reject_constant)


def _integer(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        _invalid(f'{field} must be integer cents (area inputs use integer square feet)')
    return value


def _year(value: Any) -> int:
    value = _integer(value, 'tax year')
    if not 2000 <= value <= 2100:
        _invalid('tax year must be between 2000 and 2100')
    return value


def _object(value: Any, allowed: frozenset[str], field: str) -> dict:
    if not isinstance(value, dict) or set(value) - allowed:
        _invalid(f'{field} must be an object containing only documented fields')
    return value


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        _invalid(f'{field} must be nonempty text')
    return value.strip()


def reject_pii(value: Any, *, field: str | None = None) -> None:
    """Reject identity-shaped scalars except integers in numeric schema fields."""
    if isinstance(value, dict):
        for key, child in value.items():
            reject_pii(key)
            # Extraction line values inherit their documented money/area key;
            # free-form dictionaries and lists do not inherit that exemption.
            child_field = field if key == 'value' and field in _LINES else key
            reject_pii(child, field=child_field)
    elif isinstance(value, list):
        for child in value:
            reject_pii(child)
    elif isinstance(value, (str, int, float)) and not isinstance(value, bool):
        if isinstance(value, int) and isinstance(field, str) and (
                field in _NUMERIC_FIELDS or field.endswith(('_cents', '_sqft', '_bp'))):
            return
        text = str(value)
        redacted = redact_text(text)
        if (any(marker in redacted for marker in ('[SSN]', '[ACCT]', '[CARD]'))
                or _ACCOUNT_SHAPE.search(text) or _SSN_SHAPE.search(text)):
            _invalid('Extraction contains an SSN or account-number-shaped value; remove identity data', 'prior_year_pii')


def _hash(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch(r'[0-9a-fA-F]{64}', value):
        _invalid('source_pdf_sha256 must be a 64-character hexadecimal SHA-256')
    return value.lower()


def _boolean(value: Any, field: str) -> int:
    if not isinstance(value, bool):
        _invalid(f'{field} must be a JSON boolean')
    return int(value)


def derive_8829_ratio(business_area_sqft: int, total_area_sqft: int) -> dict:
    """Form 8829 Part I lines 1-3: business area / total area; round half up."""
    business = _integer(business_area_sqft, 'business_area_sqft')
    total = _integer(total_area_sqft, 'total_area_sqft')
    if total <= 0 or business < 0 or business > total:
        _invalid('Form 8829 areas require 0 <= business area <= positive total area', 'prior_year_crossfoot')
    return {'fact_key': 'home_office.prior_8829_ratio_bp',
            'value': (business * 10000 * 2 + total) // (total * 2),
            'evidence_class': 'DER', 'worksheet': 'Form 8829 Part I, lines 1-3',
            'source_url': 'https://www.irs.gov/forms-pubs/about-form-8829',
            'inputs': {'business_area_sqft': business, 'total_area_sqft': total}}


def derive_capital_loss_carryover(*, tax_year: int, schedule_d_line_7_cents: int,
        schedule_d_line_15_cents: int, schedule_d_line_21_cents: int,
        taxable_income_cents: int) -> dict:
    """Schedule D instructions, Capital Loss Carryover Worksheet, lines 1-13.

    Line 21 is supplied as its positive loss magnitude; taxable income can be
    negative as instructed by worksheet line 1. Deduction uses short-term losses
    first after netting opposite-sign short/long balances. Verify live for year.
    """
    _year(tax_year)
    st = _integer(schedule_d_line_7_cents, 'Schedule D line 7')
    lt = _integer(schedule_d_line_15_cents, 'Schedule D line 15')
    loss = _integer(schedule_d_line_21_cents, 'Schedule D line 21')
    taxable = _integer(taxable_income_cents, 'taxable income')
    if loss < 0 or loss > max(0, -(st + lt)):
        _invalid('Schedule D line 21 must be a nonnegative loss no larger than the net capital loss', 'prior_year_crossfoot')
    deduction = min(loss, max(0, taxable + loss))
    st_loss = max(0, -st - max(0, lt))
    lt_loss = max(0, -lt - max(0, st))
    return {'capital_loss_st': max(0, st_loss - deduction),
            'capital_loss_lt': max(0, lt_loss - max(0, deduction - st_loss)),
            'evidence_class': 'DER', 'verify_live': True, 'tax_year': tax_year,
            'worksheet': f'{tax_year} Schedule D instructions, Capital Loss Carryover Worksheet, lines 1-13',
            'source_url': f'https://www.irs.gov/pub/irs-prior/i1040sd--{tax_year}.pdf',
            'inputs': {'schedule_d_line_7_cents': st, 'schedule_d_line_15_cents': lt,
                       'schedule_d_line_21_cents': loss, 'taxable_income_cents': taxable}}


def validate_carryforward(raw: Any, year: int, source_hash: str) -> dict:
    raw = _object(raw, _CF, 'carryforward')
    reject_pii(raw)
    item = raw.get('item')
    evidence = raw.get('evidence_class', 'SRC')
    if item not in ITEMS or evidence not in EVIDENCE_CLASSES:
        _invalid('Unknown carryforward item or evidence_class')
    amount = _integer(raw.get('amount_cents'), 'amount_cents')
    if amount < 0:
        _invalid('Carryforward amounts, including Form 8829 carryover, cannot be negative', 'prior_year_crossfoot')
    page = _text(raw.get('page_cite'), 'carryforward page_cite')
    derivation = raw.get('derivation')
    if derivation is not None and (not isinstance(derivation, dict) or not derivation):
        _invalid('derivation must be a nonempty JSON object')
    if derivation and _IMPORT_ORIGIN in derivation:
        _invalid(f'{_IMPORT_ORIGIN} is reserved for import provenance')
    if item in ('nol_federal', 'nol_state'):
        evidence = 'INF'
        if not derivation:
            _invalid('NOL remains INF and requires derivation inputs/worksheet')
    if evidence == 'DER' and not derivation:
        _invalid('DER carryforward requires its computation in derivation')
    to_year = _year(raw.get('to_tax_year', year + 1))
    if to_year <= year:
        _invalid('to_tax_year must follow the prior return year')
    jurisdiction = _text(raw.get('jurisdiction', 'US-FED'), 'jurisdiction').upper()
    if not re.fullmatch(r'[A-Z]{2}-[A-Z][A-Z0-9-]*', jurisdiction):
        _invalid('jurisdiction must be a code such as US-FED or US-NY')
    notes = raw.get('notes')
    if notes is not None:
        notes = _text(notes, 'notes')
    return {'from_tax_year': year, 'to_tax_year': to_year, 'item': item,
            'jurisdiction': jurisdiction, 'amount_cents': amount, 'evidence_class': evidence,
            'derivation_json': _json(derivation) if derivation else None,
            'source_pdf_sha256': source_hash, 'page_cite': page,
            'confirmed': _boolean(raw.get('confirmed', False), 'confirmed'), 'notes': notes}


def validate_extraction(raw: Any, tax_year: int) -> tuple[dict, list[dict], dict | None]:
    """Validate strict JSON and cross-foot; return DB values, carryovers, ratio."""
    reject_pii(raw)
    raw = _object(raw, _TOP, 'extraction document')
    year = _year(tax_year)
    if 'tax_year' in raw and _year(raw['tax_year']) != year:
        _invalid('JSON tax_year differs from --year', 'prior_year_crossfoot')
    source = _hash(raw.get('source_pdf_sha256'))
    status = raw.get('filing_status')
    if status not in ('single', 'mfj', 'mfs', 'hoh', 'qss'):
        _invalid('filing_status must be single, mfj, mfs, hoh or qss')
    lines = _object(raw.get('extraction'), _LINES, 'extraction')
    if 'agi_cents' not in lines:
        _invalid('AGI is required', 'prior_year_crossfoot')
    values = {}
    for key, line in lines.items():
        _object(line, frozenset({'value', 'page', 'cite'}), 'extraction line')
        values[key] = _integer(line.get('value'), 'line value')
        if _integer(line.get('page'), 'line page') <= 0:
            _invalid('Every extracted line requires a positive PDF page', 'prior_year_crossfoot')
        _text(line.get('cite'), 'line cite')
    if {'total_income_cents', 'adjustments_to_income_cents'} <= values.keys():
        if values['total_income_cents'] - values['adjustments_to_income_cents'] != values['agi_cents']:
            _invalid('Total income minus adjustments does not equal AGI', 'prior_year_crossfoot')
    if values.get('home_office_8829_cents', 0) < 0:
        _invalid('Form 8829 carryover cannot be negative', 'prior_year_crossfoot')
    forms = raw.get('form_set', [])
    if not isinstance(forms, list) or any(not isinstance(f, str) or not f.strip() for f in forms):
        _invalid('form_set must be an array of form names')
    docs = raw.get('income_documents', [])
    if not isinstance(docs, list):
        _invalid('income_documents must be an array')
    for document in docs:
        _object(document, frozenset({'issuer', 'doc_type', 'kind'}), 'income document')
        for key in ('issuer', 'doc_type'):
            _text(document.get(key), key)
        if 'kind' in document:
            _text(document['kind'], 'kind')
    deduction = raw.get('standard_or_itemized')
    if deduction is not None and deduction not in ('standard', 'itemized'):
        _invalid('standard_or_itemized must be standard or itemized')
    carry_raw = raw.get('carryforwards', [])
    if not isinstance(carry_raw, list):
        _invalid('carryforwards must be an array')
    carry = [validate_carryforward(c, year, source) for c in carry_raw]
    area_keys = {'business_area_sqft', 'total_area_sqft'}
    ratio = None
    if area_keys & values.keys():
        if not area_keys <= values.keys():
            _invalid('Form 8829 ratio requires both area lines', 'prior_year_crossfoot')
        ratio = derive_8829_ratio(values['business_area_sqft'], values['total_area_sqft'])
    worksheet_keys = {'schedule_d_line_7_cents', 'schedule_d_line_15_cents',
                      'schedule_d_line_21_cents', 'taxable_income_cents'}
    if worksheet_keys & values.keys():
        if not worksheet_keys <= values.keys():
            _invalid('Capital loss worksheet requires all four Schedule D/taxable income inputs', 'prior_year_crossfoot')
        derived = derive_capital_loss_carryover(tax_year=year, **{k: values[k] for k in worksheet_keys})
        for item in ('capital_loss_st', 'capital_loss_lt'):
            existing = [c for c in carry if c['item'] == item and c['jurisdiction'] == 'US-FED']
            if existing and existing[0]['amount_cents'] != derived[item]:
                _invalid('Capital carryover does not tie to the Schedule D worksheet', 'prior_year_crossfoot')
            if not existing and derived[item]:
                cite = lines['schedule_d_line_7_cents' if item.endswith('_st') else 'schedule_d_line_15_cents']
                carry.append(validate_carryforward({'item': item, 'amount_cents': derived[item],
                    'page_cite': f"PDF p{cite['page']}: {cite['cite']}", 'evidence_class': 'DER',
                    'derivation': derived}, year, source))
    if 'home_office_8829_cents' in values:
        matching = [c for c in carry if c['item'] == 'home_office_8829' and c['jurisdiction'] == 'US-FED']
        if matching and matching[0]['amount_cents'] != values['home_office_8829_cents']:
            _invalid('Form 8829 carryover does not tie to extracted line', 'prior_year_crossfoot')
        if not matching:
            line = lines['home_office_8829_cents']
            carry.append(validate_carryforward({'item': 'home_office_8829',
                'amount_cents': values['home_office_8829_cents'],
                'page_cite': f"PDF p{line['page']}: {line['cite']}"}, year, source))
    keys = [(c['item'], c['jurisdiction']) for c in carry]
    if len(set(keys)) != len(keys):
        _invalid('Duplicate carryforward item/jurisdiction in extraction')
    prior = {'tax_year': year, 'form_set_json': _json(forms), 'filing_status': status,
             'agi_cents': values['agi_cents'], 'source_pdf_sha256': source,
             'extraction_json': _json(lines), 'income_documents_json': _json(docs),
             'standard_or_itemized': deduction, 'sensitive': 1,
             'confirmed_by_user': _boolean(raw.get('confirmed_by_user', False), 'confirmed_by_user')}
    for key in ('total_income_cents', 'total_tax_cents', 'schedule_c_net_cents'):
        prior[key] = values.get(key)
    return prior, carry, ratio


def compute_included_in_filing(row: Any) -> bool:
    return row['evidence_class'] in ('SRC', 'LOCK', 'DER') and bool(row['confirmed'])


def _without_agi(value: Any) -> Any:
    if isinstance(value, list):
        return [_without_agi(child) for child in value]
    if not isinstance(value, dict):
        return value
    public = {}
    for key, child in value.items():
        if key in _AGI_FIELDS:
            continue
        if key == 'derivation_json' and child is not None:
            public[key] = _json(_without_agi(json.loads(child)))
        else:
            public[key] = _without_agi(child)
    return public


def list_live_carryforwards(conn, tax_year: int) -> list[dict]:
    rows = conn.execute('SELECT * FROM carryforwards WHERE to_tax_year = ? AND supersedes_id IS NULL ORDER BY item, jurisdiction, from_tax_year, id', (tax_year,)).fetchall()
    return [_without_agi({**dict(r), 'entry_ready': compute_included_in_filing(r),
             'included_in_filing': compute_included_in_filing(r)}) for r in rows]


def _public_prior(row: Any, *, reveal: bool = False) -> dict:
    value = dict(row)
    value['form_set'] = json.loads(value.pop('form_set_json'))
    value['income_documents'] = json.loads(value.pop('income_documents_json'))
    value['extraction'] = json.loads(value.pop('extraction_json'))
    return value if reveal else _without_agi(value)


def _replace(conn, table: str, values: dict, where: str, params: tuple, applied: list) -> str:
    old = conn.execute(f'SELECT * FROM {table} WHERE {where} AND supersedes_id IS NULL', params).fetchone()
    old = dict(old) if old else None
    row_id = ('tprior_' if table == 'tax_prior_returns' else 'tcf_') + uuid4().hex
    new = {'id': row_id, **values, 'supersedes_id': old['id'] if old else None}
    conn.execute(f"INSERT INTO {table} ({', '.join(new)}) VALUES ({', '.join('?' for _ in new)})", tuple(new.values()))
    if old:
        conn.execute(f'UPDATE {table} SET supersedes_id = ? WHERE id = ? AND supersedes_id IS NULL', (row_id, old['id']))
        conn.execute(f'UPDATE {table} SET supersedes_id = NULL WHERE id = ?', (row_id,))
    # Keep drift checks for public values, but never duplicate AGI in the journal.
    journal = dict(conn.execute(f'SELECT * FROM {table} WHERE id = ?', (row_id,)).fetchone())
    if table == 'tax_prior_returns':
        journal.pop('agi_cents')
        journal.pop('extraction_json')
    else:
        journal.pop('derivation_json')
    if old:
        applied.append({'table': table, 'pk': old['id'],
            'old': {'supersedes_id': None}, 'new': {'supersedes_id': row_id}})
    applied.append({'table': table, 'pk': row_id, 'old': None, 'new': journal})
    return row_id


def _result(args, conn, *, op: str, rows: list, extra: dict, write, next_command: str) -> dict:
    commit = bool(getattr(args, 'commit', False))
    reason = str(getattr(args, 'reason', None) or '').strip()
    if commit and not reason:
        _invalid('--reason is required with --commit', 'missing_reason')
    plan = LedgerPlan(op=op, selector={'year': extra['tax_year']}, rows=rows, reason=reason)
    batch = backup = None
    if commit:
        backup = resolve_backup(conn)
        applied = []
        try:
            if not conn.in_transaction:
                conn.execute('BEGIN')
            extra.update(write(applied))
            batch = record_batch(conn, plan, applied, backup_path=backup)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    data = canonical_mutation_envelope(dry_run=not commit, would_change=len(rows),
        plan_hash=plan.hash, batch_id=batch, backup_path=backup,
        next_command=None if commit else next_command,
        extra={**_without_agi(extra), 'side_effects': sorted({r['table'] for r in rows}) if commit else []})
    return {'data': data, 'summary': {'dry_run': not commit, 'would_change': len(rows)},
            'cli_report': f"{op.replace('.', ' ')}: {'committed' if commit else 'preview; no changes written'} ({len(rows)} artifact(s))."}


def _empty(args, conn, op: str) -> dict:
    return _result(args, conn, op=op, rows=[],
        extra={'tax_year': _resolve_year(args), 'input_help': f"finance_cli {op.replace('.', ' ')} --help"},
        write=lambda applied: {}, next_command=f"finance_cli {op.replace('.', ' ')} --commit")


def _resolve_year(args) -> int:
    return _year(getattr(args, 'year', None) or default_prep_year())


def handle_prior_year_import(args, conn) -> dict:
    year = _resolve_year(args)
    path = getattr(args, 'from_json', None)
    if path is None:
        if not getattr(args, 'commit', False):
            return _empty(args, conn, 'tax.prior-year.import')
        _invalid('--from-json is required')
    try:
        raw = _load_json(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError, TypeError):
        _invalid('Cannot read strict extraction JSON from --from-json')
    prior, carry, ratio = validate_extraction(raw, year)
    replacement_keys = {(c['item'], c['jurisdiction']) for c in carry}
    sourced = conn.execute(
        'SELECT c.id, c.item, c.jurisdiction FROM carryforwards c '
        'JOIN tax_prior_returns p ON p.tax_year = c.from_tax_year '
        "AND json_extract(c.derivation_json, '$._prior_year_import_id') = p.id "
        'WHERE p.tax_year = ? AND p.supersedes_id IS NULL AND c.supersedes_id IS NULL '
        'ORDER BY c.id', (year,)).fetchall()
    # No replacement exists for omitted items: a self-reference retires the old
    # row while preserving its source and allowing the journal to restore it.
    retired = [{'table': 'carryforwards', 'pk': c['id'],
                'old': {'supersedes_id': None}, 'new': {'supersedes_id': c['id']}}
               for c in sourced if (c['item'], c['jurisdiction']) not in replacement_keys]
    # Hash the validated content, not raw identity-bearing extraction text. No AGI in logs.
    rows = [{'table': 'tax_prior_returns', 'pk': f'year:{year}', 'old': None,
             'new': {'source_pdf_sha256': prior['source_pdf_sha256'],
                     'extraction_sha256': hashlib.sha256(_json(prior).encode()).hexdigest()}}]
    rows += [{'table': 'carryforwards', 'pk': f"{c['item']}:{c['jurisdiction']}:{year}", 'old': None, 'new': c} for c in carry]
    rows += retired
    if ratio:
        rows.append({'table': 'tax_profile', 'pk': f'{year + 1}:home_office.prior_8829_ratio_bp', 'old': None, 'new': ratio})
    def write(applied):
        prior_id = _replace(conn, 'tax_prior_returns', prior, 'tax_year = ?', (year,), applied)
        ids = []
        for c in carry:
            derivation = json.loads(c['derivation_json']) if c['derivation_json'] else {}
            imported = {**c, 'derivation_json': _json({**derivation, _IMPORT_ORIGIN: prior_id})}
            ids.append(_replace(conn, 'carryforwards', imported,
                'item = ? AND jurisdiction = ? AND from_tax_year = ?',
                (c['item'], c['jurisdiction'], year), applied))
        for retirement in retired:
            conn.execute('UPDATE carryforwards SET supersedes_id = id '
                         'WHERE id = ? AND supersedes_id IS NULL', (retirement['pk'],))
            applied.append(retirement)
        if ratio:
            tax_profile.set_fact(conn, year + 1, ratio['fact_key'], ratio['value'], status='derived',
                source='prior_year', evidence={**ratio, 'source_pdf_sha256': prior['source_pdf_sha256']},
                commit=False, applied_rows=applied)
        return {'prior_return_id': prior_id, 'carryforward_ids': ids}
    return _result(args, conn, op='tax.prior-year.import', rows=rows,
        extra={'tax_year': year, 'prior_return': _public_prior(prior), 'carryforwards': carry, 'derived_ratio': ratio},
        write=write, next_command=f'finance_cli tax prior-year import --year {year} --from-json {shlex.quote(str(path))} --commit --reason <reason>')


def handle_prior_year_show(args, conn) -> dict:
    year = _resolve_year(args)
    row = conn.execute('SELECT * FROM tax_prior_returns WHERE tax_year = ? AND supersedes_id IS NULL', (year,)).fetchone()
    prior = _public_prior(row, reveal=bool(getattr(args, 'reveal', False))) if row else None
    return {'data': {'tax_year': year, 'prior_return': prior}, 'summary': {'found': row is not None},
            'cli_report': f'Tax prior-year TY{year}: ' + (_json(prior) if prior else 'not imported')}


def handle_carryforwards_list(args, conn) -> dict:
    year = _resolve_year(args)
    rows = list_live_carryforwards(conn, year)
    return {'data': {'tax_year': year, 'carryforwards': rows}, 'summary': {'count': len(rows),
        'entry_ready': sum(r['entry_ready'] for r in rows)}, 'cli_report': _json(rows)}


def handle_carryforwards_set(args, conn) -> dict:
    year = _resolve_year(args)
    item = getattr(args, 'item', None)
    if item is None and not getattr(args, 'commit', False):
        return _empty(args, conn, 'tax.carryforwards.set')
    from_year = _year(getattr(args, 'from_year', None) or year - 1)
    derivation = getattr(args, 'derivation_json', None)
    if derivation is not None:
        try:
            derivation = _load_json(derivation)
        except (ValueError, TypeError):
            _invalid('--derivation-json must be a JSON object')
    raw = {'item': item, 'amount_cents': getattr(args, 'amount_cents', None),
           'page_cite': getattr(args, 'page_cite', None), 'to_tax_year': year,
           'evidence_class': getattr(args, 'evidence_class', None) or 'SRC',
           'jurisdiction': getattr(args, 'jurisdiction', None) or 'US-FED',
           'derivation': derivation, 'notes': getattr(args, 'notes', None)}
    reject_pii(getattr(args, 'source_pdf_sha256', None))
    values = validate_carryforward(raw, from_year, _hash(getattr(args, 'source_pdf_sha256', None)))
    rows = [{'table': 'carryforwards', 'pk': f'{item}:{from_year}', 'old': None, 'new': values}]
    def write(applied):
        row_id = _replace(conn, 'carryforwards', values, 'item = ? AND jurisdiction = ? AND from_tax_year = ?',
            (item, values['jurisdiction'], from_year), applied)
        return {'carryforward_id': row_id}
    flags = [f'--year {year}', f'--from-year {from_year}']
    for flag, key in (('item','item'), ('amount-cents','amount_cents'), ('page-cite','page_cite'),
                      ('evidence-class','evidence_class'), ('jurisdiction','jurisdiction'),
                      ('source-pdf-sha256','source_pdf_sha256'), ('derivation-json','derivation_json'), ('notes','notes')):
        if values.get(key) is not None:
            rendered = values[key]
            if key == 'derivation_json' and _without_agi(derivation) != derivation:
                rendered = '<worksheet-json>'
            flags.append(f'--{flag} {shlex.quote(str(rendered))}')
    return _result(args, conn, op='tax.carryforwards.set', rows=rows,
        extra={'tax_year': year, 'carryforward': values}, write=write,
        next_command='finance_cli tax carryforwards set ' + ' '.join(flags) + ' --commit --reason <reason>')


def handle_carryforwards_confirm(args, conn) -> dict:
    year = _resolve_year(args)
    row_id = getattr(args, 'carryforward_id', None)
    if row_id is None and not getattr(args, 'commit', False):
        return _empty(args, conn, 'tax.carryforwards.confirm')
    row = conn.execute('SELECT * FROM carryforwards WHERE id = ? AND to_tax_year = ? AND supersedes_id IS NULL', (row_id, year)).fetchone()
    if row is None:
        raise NotFoundError('Live carryforward not found for this year', error_code='carryforward_not_found')
    values = {k: row[k] for k in row.keys() if k not in ('id', 'supersedes_id', 'created_at')}
    values['confirmed'] = 1
    rows = [{'table': 'carryforwards', 'pk': row_id, 'old': {'confirmed': row['confirmed']}, 'new': values}]
    def write(applied):
        latest = conn.execute('SELECT supersedes_id FROM carryforwards WHERE id = ?', (row_id,)).fetchone()
        if latest['supersedes_id'] is not None:
            _invalid('Carryforward changed; list again before confirming', 'supersede_conflict')
        new_id = _replace(conn, 'carryforwards', values, 'id = ?', (row_id,), applied)
        return {'carryforward_id': new_id}
    return _result(args, conn, op='tax.carryforwards.confirm', rows=rows,
        extra={'tax_year': year, 'carryforward': {**values, 'entry_ready': compute_included_in_filing(values)}},
        write=write, next_command=f'finance_cli tax carryforwards confirm --year {year} --id {shlex.quote(str(row_id))} --commit --reason <reason>')
