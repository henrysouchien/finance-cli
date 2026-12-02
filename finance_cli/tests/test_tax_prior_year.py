from __future__ import annotations

import copy
import json
import re
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import tax_prior_year as prior, tax_profile
from finance_cli.__main__ import main
from finance_cli.commands import tax_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError


def _line(value, page=1, cite='Form 1040 line 11'):
    return {'value': value, 'page': page, 'cite': cite}


def _document():
    return {'tax_year': 2024, 'filing_status': 'single', 'form_set': ['1040', '8829'],
            'source_pdf_sha256': 'ab' * 32, 'standard_or_itemized': 'standard',
            'extraction': {'agi_cents': _line(5123400),
                           'total_income_cents': _line(5223400, cite='Form 1040 line 9'),
                           'adjustments_to_income_cents': _line(100000, cite='Form 1040 line 10'),
                           'home_office_8829_cents': _line(120000, 5, 'Form 8829 line 43'),
                           'business_area_sqft': _line(150, 5, 'Form 8829 line 1'),
                           'total_area_sqft': _line(1000, 5, 'Form 8829 line 2')},
            'income_documents': [{'issuer': 'Example Bank', 'doc_type': '1099-INT', 'kind': 'bank'}],
            'carryforwards': [{'item': 'nol_federal', 'amount_cents': 250000,
                              'page_cite': 'PDF p7 NOL worksheet', 'evidence_class': 'INF',
                              'derivation': {'worksheet': 'NOL worksheet', 'loss_cents': 250000,
                                             'agi_cents': 5123400}}]}


def _args(**kwargs):
    return Namespace(**{'year': 2024, 'commit': False, 'reason': None, **kwargs})


@pytest.fixture
def db_path(tmp_path, monkeypatch):
    path = tmp_path / 'ledger.db'
    monkeypatch.setenv('FINANCE_CLI_DB', str(path))
    monkeypatch.setenv('FINANCE_CLI_DISABLE_DOTENV', '1')
    initialize_database(path)
    with connect(path) as conn:
        for year in (2024, 2025):
            tax_profile.set_fact(conn, year, 'prep.mode', 'self_prep', status='attested', source='user')
            tax_profile.set_fact(conn, year, 'prep.ack', {'version': 'v1',
                'acknowledged_at': '2026-10-22T00:00:00+00:00', 'statement_sha256': 'abc'},
                status='attested', source='user')
        conn.commit()
    return path


@pytest.fixture
def extracted(tmp_path):
    path = tmp_path / 'extracted.json'
    path.write_text(json.dumps(_document()))
    return path


@pytest.mark.parametrize('value', ['123-45-6789', '123 45 6789', '123456789', 123456789,
                                   '123456789012', '4111 1111 1111 1111', 4111111111111111,
                                   '123456789012345'])
def test_ssn_and_account_shapes_rejected_anywhere(value):
    raw = _document()
    raw['carryforwards'][0]['derivation']['identity'] = value
    with pytest.raises(ValidationError) as error:
        prior.validate_extraction(raw, 2024)
    assert error.value.error_code == 'prior_year_pii'
    assert str(value) not in str(error.value)


@pytest.mark.parametrize('mutate', [
    lambda r: r['extraction'].pop('agi_cents'),
    lambda r: r['extraction']['agi_cents'].update(value=1),
    lambda r: r['extraction']['home_office_8829_cents'].update(value=-1),
    lambda r: r['extraction']['agi_cents'].pop('page'),
    lambda r: r['extraction']['agi_cents'].update(page=0),
    lambda r: r['extraction']['agi_cents'].update(value=1.5),
    lambda r: r['carryforwards'][0].pop('page_cite'),
    lambda r: r['carryforwards'][0].update(page_cite=' '),
    lambda r: r.update(tax_year=2023),
    lambda r: r.update(account_number='identity is not an extraction line'),
    lambda r: r['extraction'].update(unknown_line=_line(1)),
    lambda r: r['extraction'].pop('total_area_sqft'),
    lambda r: r['extraction']['business_area_sqft'].update(value=2000),
    lambda r: r['carryforwards'][0].pop('derivation'),
    lambda r: r.update(source_pdf_sha256='not-a-hash'),
])
def test_schema_and_crossfoot_failures_rejected(mutate):
    raw = _document()
    mutate(raw)
    with pytest.raises(ValidationError):
        prior.validate_extraction(raw, 2024)


def test_import_names_every_unknown_field_with_the_fields_its_object_accepts(db_path, tmp_path, capsys):
    raw = _document()
    raw['business_code'] = '541920'
    raw['extraction']['schedule_c_profit_cents'] = _line(940000, 3, 'Schedule C line 31')
    raw['carryforwards'][0]['memo'] = 'from the worksheet'
    path = tmp_path / 'unknown.json'
    path.write_text(json.dumps(raw))
    assert main(['tax', 'prior-year', 'import', '--year', '2024', '--from-json', str(path), '--format', 'cli']) == 1
    output = capsys.readouterr()
    report = output.out + output.err
    assert ('top level: business_code; extraction: schedule_c_profit_cents; carryforwards[0]: memo') in report
    for place in ('extraction document', 'extraction', 'carryforward'):
        assert f"{place} accepts {', '.join(sorted(prior.IMPORT_FIELDS[place]))}" in report
    assert 'All accepted fields: finance_cli tax prior-year import --help' in report


def test_import_help_lists_the_fields_the_validator_accepts(capsys):
    with pytest.raises(SystemExit) as exit_info:
        main(['tax', 'prior-year', 'import', '--help'])
    assert exit_info.value.code == 0
    text = capsys.readouterr().out
    for place, fields in prior.IMPORT_FIELDS.items():
        assert f"  {place} (" in text
        assert ', '.join(sorted(fields)) in text
    assert f"  carryforward item names: {', '.join(prior.ITEMS)}" in text


def test_tax_prep_guide_lists_the_same_import_fields_as_help():
    guide = (Path(__file__).resolve().parents[2] / 'docs' / 'tax' / 'TAX_PREP_WORKFLOW.md').read_text()
    listed = {match['label']: match['names'].replace('`', '').split(', ') for match in re.finditer(
        r'^\s*- (?P<label>[^`\n]+?): (?P<names>`[^`]+`(?:, `[^`]+`)*)$', guide, re.MULTILINE)}
    expected = {label: names.split(', ') for label, names in (
        line.strip().split(': ', 1) for line in prior.import_fields_help().splitlines())}
    assert {label: listed.get(label) for label in expected} == expected
    assert 'finance_cli/tax_prior_year.py' not in guide
    assert 'tax_prior_year.ITEMS' not in guide


def _import_cli(tmp_path, raw, *extra):
    path = tmp_path / f'extraction-{len(list(tmp_path.iterdir()))}.json'
    path.write_text(json.dumps(raw))
    return main(['tax', 'prior-year', 'import', '--year', '2024', '--from-json', str(path), '--format', 'cli', *extra])


def test_import_takes_taxable_income_alone_and_names_the_worksheet_lines_it_lacks(db_path, tmp_path, capsys):
    raw = _document()
    raw['extraction']['taxable_income_cents'] = _line(3900000, 1, 'Form 1040 line 15')
    assert _import_cli(tmp_path, raw) == 0
    assert 'taxable_income_cents' in capsys.readouterr().out

    raw['extraction']['schedule_d_line_7_cents'] = _line(-120000, 4, 'Schedule D line 7')
    assert _import_cli(tmp_path, raw) == 1
    output = capsys.readouterr()
    assert ('The capital loss carryover worksheet uses schedule_d_line_7_cents, schedule_d_line_15_cents, '
            'schedule_d_line_21_cents and taxable_income_cents together; missing: schedule_d_line_15_cents, '
            'schedule_d_line_21_cents') in output.out + output.err


def test_a_simplified_method_return_derives_no_form_8829_ratio(db_path, tmp_path, capsys):
    raw = _document()
    assert _import_cli(tmp_path, raw) == 0
    assert 'derived TY2025 home_office.prior_8829_ratio_bp: 1500 bp (Form 8829 Part I, lines 1-3)' in capsys.readouterr().out

    raw['form_set'] = ['1040', 'Schedule C']
    raw['extraction'].pop('home_office_8829_cents')
    assert _import_cli(tmp_path, raw) == 0
    assert 'prior_8829_ratio_bp' not in capsys.readouterr().out
    assert _import_cli(tmp_path, raw, '--commit', '--reason', 'my 2024 return') == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        assert tax_profile.get_fact(conn, 2025, 'home_office.prior_8829_ratio_bp') is None


@pytest.mark.parametrize('handler,command', [
    (prior.handle_prior_year_import, 'tax prior-year import'),
    (prior.handle_carryforwards_set, 'tax carryforwards set'),
    (prior.handle_carryforwards_confirm, 'tax carryforwards confirm'),
])
def test_inputless_preview_preserves_canonical_commit_next(db_path, handler, command):
    with connect(db_path) as conn:
        before = conn.total_changes
        data = handler(_args(year=2026), conn)['data']
        assert data['dry_run'] is True
        assert data['would_change'] == 0
        assert data['side_effects'] == []
        assert data['next'] == f'finance_cli {command} --commit'
        assert data['input_help'] == f'finance_cli {command} --help'
        assert data['batch_id'] is data['backup_path'] is None
        assert conn.total_changes == before


def test_import_preview_no_rows_no_fact_no_batch(db_path, extracted):
    with connect(db_path) as conn:
        before = conn.total_changes
        result = prior.handle_prior_year_import(_args(from_json=str(extracted)), conn)
        data = result['data']
        assert data['dry_run'] is True
        assert data['would_change'] == 4  # prior return, NOL, 8829 carryover, ratio fact
        assert data['batch_id'] is data['backup_path'] is None
        assert data['plan_hash'].startswith('sha256:')
        assert data['side_effects'] == []
        assert '--from-json' in data['next'] and '--reason' in data['next']
        assert conn.total_changes == before
        for table in ('tax_prior_returns', 'carryforwards', 'ledger_batches'):
            assert conn.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0
        assert tax_profile.get_fact(conn, 2025, 'home_office.prior_8829_ratio_bp') is None
        assert 'agi_cents' not in json.dumps(result)
        assert '5123400' not in json.dumps(result)


def test_import_commit_persists_only_validated_values_and_journals_without_agi(db_path, extracted):
    with connect(db_path) as conn:
        with pytest.raises(ValidationError, match='reason'):
            prior.handle_prior_year_import(_args(from_json=str(extracted), commit=True), conn)
        data = prior.handle_prior_year_import(_args(from_json=str(extracted), commit=True,
                    reason='prior-year intake'), conn)['data']
        assert data['batch_id'] and data['backup_path']
        assert data['dry_run'] is False
        row = conn.execute('SELECT * FROM tax_prior_returns').fetchone()
        assert row['agi_cents'] == 5123400 and row['sensitive'] == 1
        assert row['source_pdf_sha256'] == 'ab' * 32
        assert json.loads(row['income_documents_json']) == _document()['income_documents']
        assert len(data['carryforward_ids']) == 2
        assert tax_profile.get_fact(conn, 2025, 'home_office.prior_8829_ratio_bp')['value'] == 1500
        batch = conn.execute('SELECT * FROM ledger_batches WHERE id=?', (data['batch_id'],)).fetchone()
        assert batch['reason'] == 'prior-year intake'
        journal = [dict(r) for r in conn.execute('SELECT * FROM ledger_batch_rows WHERE batch_id=?', (data['batch_id'],))]
        assert 'agi_cents' not in json.dumps(journal)
        assert '5123400' not in json.dumps(journal)
        assert 'agi_cents' not in json.dumps(data)


def test_import_supersedes_and_preserves_history(db_path, extracted):
    args = _args(from_json=str(extracted), commit=True, reason='first intake')
    with connect(db_path) as conn:
        first = prior.handle_prior_year_import(args, conn)['data']
        args.reason = 'corrected intake'
        second = prior.handle_prior_year_import(args, conn)['data']
        assert first['prior_return_id'] != second['prior_return_id']
        assert conn.execute('SELECT count(*) FROM tax_prior_returns').fetchone()[0] == 2
        assert conn.execute('SELECT supersedes_id FROM tax_prior_returns WHERE id=?', (first['prior_return_id'],)).fetchone()[0] == second['prior_return_id']
        assert len(prior.list_live_carryforwards(conn, 2025)) == 2
        assert conn.execute('SELECT count(*) FROM carryforwards').fetchone()[0] == 4
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []


def test_failed_domain_write_rolls_back_all_artifacts(db_path, extracted, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError('journal unavailable')
    monkeypatch.setattr(prior, 'record_batch', fail)
    with connect(db_path) as conn:
        with pytest.raises(RuntimeError, match='journal unavailable'):
            prior.handle_prior_year_import(_args(from_json=str(extracted), commit=True, reason='intake'), conn)
        assert conn.execute('SELECT count(*) FROM tax_prior_returns').fetchone()[0] == 0
        assert conn.execute('SELECT count(*) FROM carryforwards').fetchone()[0] == 0
        assert tax_profile.get_fact(conn, 2025, 'home_office.prior_8829_ratio_bp') is None


def test_agi_hidden_in_show_and_revealed_only_explicitly(db_path, extracted):
    with connect(db_path) as conn:
        prior.handle_prior_year_import(_args(from_json=str(extracted), commit=True, reason='intake'), conn)
        hidden = prior.handle_prior_year_show(_args(), conn)
        shown = prior.handle_prior_year_show(_args(reveal=True), conn)
        assert 'agi_cents' not in json.dumps(hidden)
        assert '5123400' not in json.dumps(hidden)
        assert shown['data']['prior_return']['agi_cents'] == 5123400
        assert shown['data']['prior_return']['extraction']['agi_cents']['value'] == 5123400


def test_import_cli_report_says_what_it_would_record(db_path, extracted, capsys):
    command = ['tax', 'prior-year', 'import', '--year', '2024', '--from-json', str(extracted), '--format', 'cli']
    assert main(command) == 0
    report = capsys.readouterr().out
    assert 'tax prior-year import: preview; no changes written (4 ledger row(s)).' in report
    assert 'TY2024 return feeding TY2025 (would record): forms 1040, 8829; filing status single; standard; not confirmed by the user' in report
    assert '    home_office_8829_cents: $1,200.00 (p5: Form 8829 line 43)' in report
    assert '    business_area_sqft: 150 (p5: Form 8829 line 1)' in report
    assert 'AGI, total income and adjustments to income are hidden; add --reveal to show them' in report
    assert '51,234' not in report and '52,234' not in report and 'agi_cents' not in report
    assert '  carryforwards into TY2025: 2' in report
    assert '    nol_federal US-FED into TY2025: $2,500.00 (INF, unconfirmed; cite PDF p7 NOL worksheet)' in report
    assert '    home_office_8829 US-FED into TY2025: $1,200.00 (SRC, unconfirmed; cite PDF p5: Form 8829 line 43)' in report
    assert '  derived TY2025 home_office.prior_8829_ratio_bp: 1500 bp (Form 8829 Part I, lines 1-3)' in report
    assert f"  source PDF sha256 {'ab' * 32}; no indexed artifact holds it; index it: finance_cli agent artifact put" in report
    assert f"Next: finance_cli tax prior-year import --year 2024 --from-json {extracted} --commit --reason <reason>" in report

    # --reveal shows AGI in the report and in the JSON output, as `show --reveal` does; never in the journal.
    assert main([*command, '--reveal']) == 0
    assert '    agi_cents: $51,234.00 (p1: Form 1040 line 11)' in capsys.readouterr().out
    assert main(command[:-2] + ['--reveal']) == 0
    assert json.loads(capsys.readouterr().out)['data']['prior_return']['agi_cents'] == 5123400

    with connect(db_path) as conn:
        conn.execute("INSERT INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic, producer) "
                     "VALUES ('art_1', ?, 'a/return.pdf', 'return-2024.pdf', 10, 'pdf', 'user')", ('ab' * 32,))
        conn.commit()
    assert main([*command, '--commit', '--reason', 'import TY2024 return']) == 0
    report = capsys.readouterr().out
    assert 'tax prior-year import: committed (4 ledger row(s)).' in report and '(recorded):' in report
    assert f"source PDF sha256 {'ab' * 32}; held by indexed artifact(s) art_1" in report
    assert '  recorded as tprior_' in report and 'Next:' not in report
    with connect(db_path) as conn:
        journal = ' '.join(row[0] or '' for row in conn.execute('SELECT new_json FROM ledger_batch_rows'))
    assert '5123400' not in journal


def test_cli_preview_commit_show_and_prep_gate(db_path, extracted, capsys):
    command = ['tax', 'prior-year', 'import', '--year', '2024', '--from-json', str(extracted)]
    assert main(command) == 0
    assert json.loads(capsys.readouterr().out)['data']['dry_run'] is True
    with connect(db_path) as conn:
        assert conn.execute('SELECT count(*) FROM tax_prior_returns').fetchone()[0] == 0
    assert main([*command, '--commit', '--reason', 'prior-year intake']) == 0
    assert json.loads(capsys.readouterr().out)['data']['batch_id']
    assert main(['tax', 'prior-year', 'show', '--year', '2024']) == 0
    hidden = capsys.readouterr().out
    assert 'agi_cents' not in hidden and '5123400' not in hidden
    assert main(['tax', 'prior-year', 'show', '--year', '2024', '--reveal']) == 0
    assert json.loads(capsys.readouterr().out)['data']['prior_return']['agi_cents'] == 5123400
    assert main(['tax', 'prior-year', 'show', '--year', '2024', '--format', 'cli']) == 0
    report = capsys.readouterr().out
    assert 'TY2024 return (feeds TY2025): imported' in report and 'forms 1040, 8829' in report
    assert 'carryforwards into TY2025:' in report
    assert '51,234' not in report and 'AGI' not in report
    with connect(db_path) as conn:
        # The import serves TY2025 (the year being prepared); TY2024's own prep mode does not gate it.
        tax_profile.set_fact(conn, 2024, 'prep.mode', 'readiness')
    assert main(command) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, 'prep.mode', 'readiness')
    assert main(command) == 1
    output = capsys.readouterr()
    assert 'prep_mode_required' in output.out + output.err
    assert 'tax prep enable --year 2025' in output.out + output.err


def test_mcp_dispatch_reaches_real_gated_import(db_path, extracted):
    handler = tax_cmd.gated_leaf_handler('tax.prior-year.import')
    assert getattr(handler, '_prep_gated', False)
    assert 'tax.prior-year.import' in tax_cmd.GATED_TAX_LEAVES
    with connect(db_path) as conn:
        data = handler(_args(from_json=str(extracted)), conn)['data']
        assert data['would_change'] == 4
        assert data.get('implemented') is not False
        tax_profile.set_fact(conn, 2025, 'prep.mode', 'readiness')
        with pytest.raises(ValidationError) as error:
            handler(_args(from_json=str(extracted)), conn)
        assert error.value.error_code == 'prep_mode_required'


@pytest.mark.parametrize('evidence', ['INF', 'OPEN'])
def test_inferred_or_open_carryforward_never_entry_ready_even_after_confirmation(db_path, evidence):
    with connect(db_path) as conn:
        args = _args(year=2025, from_year=2024, item='nol_federal' if evidence == 'INF' else 'other',
            amount_cents=50000, page_cite='PDF p7 worksheet', evidence_class=evidence,
            source_pdf_sha256='ab' * 32, derivation_json='{"worksheet":"loss workpaper"}',
            commit=True, reason='opening balance')
        row_id = prior.handle_carryforwards_set(args, conn)['data']['carryforward_id']
        preview = prior.handle_carryforwards_confirm(_args(year=2025, carryforward_id=row_id), conn)['data']
        assert preview['dry_run'] is True
        assert preview['carryforward']['entry_ready'] is False
        assert conn.execute('SELECT confirmed FROM carryforwards WHERE id=?', (row_id,)).fetchone()[0] == 0
        prior.handle_carryforwards_confirm(_args(year=2025, carryforward_id=row_id, commit=True, reason='user confirmed'), conn)
        rows = prior.list_live_carryforwards(conn, 2025)
        assert rows[0]['confirmed'] == 1
        assert rows[0]['entry_ready'] is False
        assert [r for r in rows if r['entry_ready']] == []
        assert rows[0]['evidence_class'] == evidence


def test_set_preview_confirm_live_history_and_default_exclude(db_path):
    args = _args(year=2025, item='capital_loss_lt', amount_cents=12000,
        source_pdf_sha256='ab' * 32, page_cite='PDF p6 Schedule D worksheet')
    with connect(db_path) as conn:
        assert prior.handle_carryforwards_set(args, conn)['data']['dry_run'] is True
        assert conn.execute('SELECT count(*) FROM carryforwards').fetchone()[0] == 0
        args.commit, args.reason = True, 'opening balance'
        first = prior.handle_carryforwards_set(args, conn)['data']['carryforward_id']
        assert prior.list_live_carryforwards(conn, 2025)[0]['entry_ready'] is False
        confirmed = prior.handle_carryforwards_confirm(_args(year=2025, carryforward_id=first,
                    commit=True, reason='confirmed worksheet'), conn)['data']
        assert confirmed['carryforward']['entry_ready'] is True
        assert prior.list_live_carryforwards(conn, 2025)[0]['id'] == confirmed['carryforward_id']
        assert conn.execute('SELECT supersedes_id FROM carryforwards WHERE id=?', (first,)).fetchone()[0] == confirmed['carryforward_id']
        with pytest.raises(NotFoundError):
            prior.handle_carryforwards_confirm(_args(year=2025, carryforward_id=first), conn)


def test_nol_cannot_be_promoted_by_supplied_evidence_class():
    row = prior.validate_carryforward({'item': 'nol_federal', 'evidence_class': 'SRC',
        'amount_cents': 100, 'page_cite': 'PDF p8 worksheet', 'confirmed': True,
        'derivation': {'worksheet': 'NOL calculation'}}, 2024, 'ab' * 32)
    assert row['evidence_class'] == 'INF'
    assert not prior.compute_included_in_filing(row)


def test_ratio_integer_rounding():
    assert prior.derive_8829_ratio(150, 1000)['value'] == 1500
    assert prior.derive_8829_ratio(1, 32)['value'] == 313
    assert prior.derive_8829_ratio(1, 3)['value'] == 3333


@pytest.mark.parametrize('st,lt,deduction,taxable,expected', [
    (-500000, -700000, 300000, 1000000, (200000, 700000)),
    (-500000, 200000, 300000, 1000000, (0, 0)),
    (200000, -800000, 300000, 1000000, (0, 300000)),
    (-100000, -800000, 300000, 1000000, (0, 600000)),
    (-500000, -700000, 300000, -200000, (400000, 700000)),
    (-500000, -700000, 300000, -400000, (500000, 700000)),
])
def test_capital_loss_worksheet_signed_netting(st, lt, deduction, taxable, expected):
    result = prior.derive_capital_loss_carryover(tax_year=2024,
        schedule_d_line_7_cents=st, schedule_d_line_15_cents=lt,
        schedule_d_line_21_cents=deduction, taxable_income_cents=taxable)
    assert (result['capital_loss_st'], result['capital_loss_lt']) == expected
    assert result['verify_live'] is True
    assert '2024' in result['worksheet'] and result['evidence_class'] == 'DER'


def test_import_derives_and_crossfoots_capital_loss_worksheet():
    raw = _document()
    raw['extraction'].update({
        'schedule_d_line_7_cents': _line(-500000, 6, 'Schedule D line 7'),
        'schedule_d_line_15_cents': _line(-700000, 6, 'Schedule D line 15'),
        'schedule_d_line_21_cents': _line(300000, 6, 'Schedule D line 21 (loss magnitude)'),
        'taxable_income_cents': _line(1000000, 1, 'Form 1040 line 15 worksheet amount')})
    _, carry, _ = prior.validate_extraction(raw, 2024)
    by_item = {r['item']: r for r in carry}
    assert by_item['capital_loss_st']['amount_cents'] == 200000
    assert by_item['capital_loss_lt']['amount_cents'] == 700000
    assert json.loads(by_item['capital_loss_st']['derivation_json'])['verify_live']
    raw['carryforwards'].append({'item': 'capital_loss_st', 'amount_cents': 1,
                                'page_cite': 'PDF p6 worksheet'})
    with pytest.raises(ValidationError) as error:
        prior.validate_extraction(raw, 2024)
    assert error.value.error_code == 'prior_year_crossfoot'


def test_duplicate_carryforward_rejected():
    raw = _document()
    raw['carryforwards'].append(copy.deepcopy(raw['carryforwards'][0]))
    with pytest.raises(ValidationError, match='Duplicate'):
        prior.validate_extraction(raw, 2024)


@pytest.mark.parametrize('text', [
    '{"filing_status":"single","filing_status":"mfj"}',
    '{"extraction":{"agi_cents":{"value":NaN,"page":1,"cite":"1040"}}}',
    '{"carryforwards":[{"derivation":{"loss_cents":Infinity}}]}',
    '{broken JSON',
])
def test_strict_json_rejects_duplicate_or_nonfinite_values(db_path, tmp_path, text):
    path = tmp_path / 'invalid.json'
    path.write_text(text)
    with connect(db_path) as conn:
        with pytest.raises(ValidationError):
            prior.handle_prior_year_import(_args(from_json=str(path)), conn)
        assert conn.execute('SELECT count(*) FROM tax_prior_returns').fetchone()[0] == 0


def test_journal_undo_restores_superseded_opening_balances(db_path, extracted):
    from finance_cli.ledger_guard import undo_batch

    with connect(db_path) as conn:
        args = _args(from_json=str(extracted), commit=True, reason='first intake')
        first = prior.handle_prior_year_import(args, conn)['data']
        args.reason = 'second intake'
        second = prior.handle_prior_year_import(args, conn)['data']
        undo_batch(conn, second['batch_id'], commit=True, reason='revert second intake')
        live = conn.execute('SELECT id, agi_cents FROM tax_prior_returns WHERE supersedes_id IS NULL').fetchone()
        assert live['id'] == first['prior_return_id']
        assert live['agi_cents'] == 5123400
        assert {r['id'] for r in prior.list_live_carryforwards(conn, 2025)} == set(first['carryforward_ids'])
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []


def test_agi_in_carryforward_worksheet_is_not_repeated_in_output_or_journal(db_path):
    args = _args(year=2025, item='nol_federal', amount_cents=10000,
        source_pdf_sha256='ab' * 32, page_cite='PDF p8 NOL worksheet',
        derivation_json='{"agi_cents":5123400,"worksheet":"NOL computation"}')
    with connect(db_path) as conn:
        preview = prior.handle_carryforwards_set(args, conn)
        assert 'agi_cents' not in json.dumps(preview)
        assert '5123400' not in json.dumps(preview)
        args.commit, args.reason = True, 'opening NOL'
        data = prior.handle_carryforwards_set(args, conn)['data']
        assert 'agi_cents' not in json.dumps(data)
        stored = conn.execute('SELECT derivation_json FROM carryforwards WHERE id=?', (data['carryforward_id'],)).fetchone()[0]
        assert json.loads(stored)['agi_cents'] == 5123400
        assert 'agi_cents' not in json.dumps(prior.list_live_carryforwards(conn, 2025))
        journal = [dict(r) for r in conn.execute('SELECT * FROM ledger_batch_rows WHERE batch_id=?', (data['batch_id'],))]
        assert 'agi_cents' not in json.dumps(journal)
        assert '5123400' not in json.dumps(journal)


@pytest.mark.parametrize('amount', [100_000_000, 120_000_000])
def test_large_money_values_import_without_pii_rejection(db_path, extracted, amount):
    raw = _document()
    raw['extraction']['agi_cents']['value'] = amount
    raw['extraction']['total_income_cents']['value'] = amount + 100000
    raw['carryforwards'][0]['amount_cents'] = amount
    raw['carryforwards'][0]['derivation'].update(agi_cents=amount, loss_cents=amount)
    extracted.write_text(json.dumps(raw))
    with connect(db_path) as conn:
        result = prior.handle_prior_year_import(_args(from_json=str(extracted),
            commit=True, reason='large prior-year amounts'), conn)['data']
        stored = conn.execute('SELECT agi_cents FROM tax_prior_returns WHERE id=?',
                              (result['prior_return_id'],)).fetchone()
        assert stored['agi_cents'] == amount
        carry = prior.list_live_carryforwards(conn, 2025)
        assert next(row for row in carry if row['item'] == 'nol_federal')['amount_cents'] == amount


def test_cli_carryforward_set_accepts_large_integer_cents(db_path, capsys):
    assert main(['tax', 'carryforwards', 'set', '--year', '2025',
        '--item', 'capital_loss_lt', '--amount-cents', '120000000',
        '--source-pdf-sha256', 'ab' * 32, '--page-cite', 'PDF p6 Schedule D',
        '--commit', '--reason', 'large carryover']) == 0
    data = json.loads(capsys.readouterr().out)['data']
    assert data['carryforward']['amount_cents'] == 120_000_000
    with connect(db_path) as conn:
        assert prior.list_live_carryforwards(conn, 2025)[0]['amount_cents'] == 120_000_000


def test_agi_crossfoot_inputs_hidden_in_preview_and_show_unless_revealed(db_path, extracted):
    with connect(db_path) as conn:
        preview = prior.handle_prior_year_import(_args(from_json=str(extracted)), conn)
        prior.handle_prior_year_import(_args(from_json=str(extracted),
            commit=True, reason='intake'), conn)
        hidden = prior.handle_prior_year_show(_args(), conn)
        for result in (preview, hidden):
            rendered = json.dumps(result)
            for key in ('agi_cents', 'total_income_cents', 'adjustments_to_income_cents'):
                assert key not in rendered
            for value in (5123400, 5223400):
                assert str(value) not in rendered
        revealed = prior.handle_prior_year_show(_args(reveal=True), conn)['data']['prior_return']
        assert revealed['total_income_cents'] == 5223400
        assert revealed['extraction']['total_income_cents']['value'] == 5223400
        assert revealed['extraction']['adjustments_to_income_cents']['value'] == 100000
        assert revealed['agi_cents'] == 5123400


@pytest.mark.parametrize('replacement_items', [[], ['capital_loss_lt']])
def test_reimport_retires_all_carryforwards_from_superseded_return(
        db_path, extracted, replacement_items):
    from finance_cli.ledger_guard import undo_batch

    raw = _document()
    raw['extraction'].pop('home_office_8829_cents')
    raw['carryforwards'] = [
        {'item': item, 'amount_cents': 300000, 'page_cite': 'PDF p6 worksheet',
         'confirmed': True} for item in ('capital_loss_lt', 'charitable')]
    extracted.write_text(json.dumps(raw))
    with connect(db_path) as conn:
        first = prior.handle_prior_year_import(_args(from_json=str(extracted),
            commit=True, reason='first intake'), conn)['data']
        independent = prior.handle_carryforwards_set(_args(year=2025, item='other',
            amount_cents=50000, source_pdf_sha256='cd' * 32, page_cite='PDF p2',
            commit=True, reason='independent carryforward'), conn)['data']['carryforward_id']
        raw['source_pdf_sha256'] = 'ef' * 32
        raw['carryforwards'] = [
            {'item': item, 'amount_cents': 100000, 'page_cite': 'PDF p6 corrected worksheet'}
            for item in replacement_items]
        extracted.write_text(json.dumps(raw))
        preview = prior.handle_prior_year_import(_args(from_json=str(extracted)), conn)['data']
        assert {r['id'] for r in prior.list_live_carryforwards(conn, 2025)} == {
            independent, *first['carryforward_ids']}
        second = prior.handle_prior_year_import(_args(from_json=str(extracted),
            commit=True, reason='corrected intake'), conn)['data']
        assert second['plan_hash'] == preview['plan_hash']
        live = prior.list_live_carryforwards(conn, 2025)
        assert {r['id'] for r in live} == {independent, *second['carryforward_ids']}
        assert {r['item'] for r in live} == {'other', *replacement_items}
        assert not {r['id'] for r in live} & set(first['carryforward_ids'])
        assert conn.execute('SELECT count(*) FROM carryforwards WHERE supersedes_id IS NULL '
                            'AND source_pdf_sha256=?', ('ab' * 32,)).fetchone()[0] == 0
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []
        undo_batch(conn, second['batch_id'], commit=True, reason='undo corrected intake')
        assert {r['id'] for r in prior.list_live_carryforwards(conn, 2025)} == {
            independent, *first['carryforward_ids']}
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []


@pytest.mark.parametrize('identity', [
    {'ssn': 123456789, 'card': 4111111111111111},
    {'unknown': 123456789},
    {'inputs': {'account': 123456789012}},
    {'amount_cents': {'identity': 123456789}},
    {'amount_cents': [123456789]},
])
def test_integer_identity_fields_in_freeform_derivation_are_rejected(identity):
    raw = _document()
    raw['carryforwards'][0]['derivation'] = identity
    with pytest.raises(ValidationError) as error:
        prior.validate_extraction(raw, 2024)
    assert error.value.error_code == 'prior_year_pii'


@pytest.mark.parametrize('field', [
    'amount_cents', 'agi_cents', 'loss_cents', 'business_area_sqft', 'ratio_bp',
    'tax_year', 'from_year', 'from_tax_year', 'to_tax_year', 'version', 'page',
    'capital_loss_st', 'capital_loss_lt',
])
def test_numeric_money_measurement_and_schema_fields_are_not_pii(field):
    prior.reject_pii({field: 120_000_000})


def test_manual_carryforward_with_same_pdf_survives_corrected_import(db_path, extracted):
    with connect(db_path) as conn:
        first = prior.handle_prior_year_import(_args(from_json=str(extracted),
            commit=True, reason='first intake'), conn)['data']
        for row_id in first['carryforward_ids']:
            row = conn.execute('SELECT derivation_json FROM carryforwards WHERE id=?',
                               (row_id,)).fetchone()
            assert json.loads(row['derivation_json'])['_prior_year_import_id'] == first['prior_return_id']
        manual_id = prior.handle_carryforwards_set(_args(year=2025, item='charitable',
            amount_cents=50000, source_pdf_sha256='ab' * 32, page_cite='PDF p2',
            commit=True, reason='manual workpaper'), conn)['data']['carryforward_id']
        raw = _document()
        raw['confirmed_by_user'] = True
        extracted.write_text(json.dumps(raw))
        corrected = prior.handle_prior_year_import(_args(from_json=str(extracted),
            commit=True, reason='corrected intake'), conn)['data']
        live = prior.list_live_carryforwards(conn, 2025)
        assert {row['id'] for row in live} == {manual_id, *corrected['carryforward_ids']}
        manual = next(row for row in live if row['id'] == manual_id)
        assert manual['supersedes_id'] is None
        assert manual['source_pdf_sha256'] == 'ab' * 32
        assert manual['derivation_json'] is None
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []


def test_import_provenance_cannot_be_supplied_in_carryforward_derivation():
    with pytest.raises(ValidationError, match='reserved'):
        prior.validate_carryforward({'item': 'charitable', 'amount_cents': 50000,
            'page_cite': 'PDF p2', 'derivation': {'_prior_year_import_id': 'tprior_forged'}},
            2024, 'ab' * 32)
