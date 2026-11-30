from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from finance_cli.config import PACKAGE_TEMPLATE_DIR

SCHEMA_PATH = PACKAGE_TEMPLATE_DIR / "tax" / "entry_payload.v1.json"
FIXTURE_PATH = Path(__file__).parent / "fixtures" / "tax" / "filing_export_min.json"


@pytest.fixture(scope="module")
def schema() -> dict[str, Any]:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def validator(schema: dict[str, Any]) -> Draft202012Validator:
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


@pytest.fixture(scope="module")
def golden() -> dict[str, Any]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def _errors(validator: Draft202012Validator, payload: Any) -> list[str]:
    return [error.message for error in validator.iter_errors(payload)]


def _entry(payload: dict[str, Any], kind: str) -> dict[str, Any]:
    return next(entry for entry in payload["entry_payload"] if entry["kind"] == kind)


def test_schema_file_is_valid_json_schema(validator: Draft202012Validator) -> None:
    # check_schema already ran in the fixture; the schema must identify itself as v1.
    assert validator.schema["$id"] == "entry_payload.v1.json"


def test_golden_filing_export_validates(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    assert _errors(validator, golden) == []


def test_golden_covers_every_entry_kind(golden: dict[str, Any]) -> None:
    kinds = {entry["kind"] for entry in golden["entry_payload"]}
    assert {"amount", "document_box", "carryforward", "payment", "election"} <= kinds
    # The amount entry is the Schedule C one named in 03 D5's example.
    schedule_c = _entry(golden, "amount")
    assert schedule_c["entry_key"] == "schedule_c.line_1"
    assert isinstance(schedule_c["amount_cents"], int)


@pytest.mark.parametrize("field", ["entry_key", "kind", "provenance_ids"])
def test_entry_missing_required_field_fails(
    validator: Draft202012Validator, golden: dict[str, Any], field: str
) -> None:
    payload = copy.deepcopy(golden)
    del _entry(payload, "amount")[field]
    assert _errors(validator, payload) != []


def test_unknown_kind_fails(validator: Draft202012Validator, golden: dict[str, Any]) -> None:
    payload = copy.deepcopy(golden)
    _entry(payload, "amount")["kind"] = "spreadsheet_cell"
    assert _errors(validator, payload) != []


def test_parallel_entries_key_fails(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    payload = copy.deepcopy(golden)
    payload["entries"] = []
    assert _errors(validator, payload) != []


@pytest.mark.parametrize("evidence_class", ["INF", "OPEN"])
def test_inferred_or_open_carryforward_in_entry_ready_fails(
    validator: Draft202012Validator, golden: dict[str, Any], evidence_class: str
) -> None:
    payload = copy.deepcopy(golden)
    carryforward = _entry(payload, "carryforward")
    assert carryforward["entry_ready"] is True
    carryforward["evidence_class"] = evidence_class
    assert _errors(validator, payload) != []


@pytest.mark.parametrize("status", ["INFERENCE", "OPEN"])
def test_unconfirmed_carryforward_in_entry_ready_fails(
    validator: Draft202012Validator, golden: dict[str, Any], status: str
) -> None:
    payload = copy.deepcopy(golden)
    carryforward = _entry(payload, "carryforward")
    carryforward["status"] = status
    assert _errors(validator, payload) != []


def test_unconfirmed_carryforward_not_entry_ready_still_validates(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    # Non-ready entries may stay in entry_payload (listed as blockers, 03 D5 rule 2);
    # only placing them in entry_ready is refused.
    payload = copy.deepcopy(golden)
    carryforward = _entry(payload, "carryforward")
    carryforward["evidence_class"] = "INF"
    carryforward["status"] = "INFERENCE"
    carryforward["entry_ready"] = False
    assert _errors(validator, payload) == []


def test_payment_not_included_in_filing_fails(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    payload = copy.deepcopy(golden)
    _entry(payload, "payment")["included_in_filing"] = False
    assert _errors(validator, payload) != []


def test_election_without_choice_fails(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    payload = copy.deepcopy(golden)
    del _entry(payload, "election")["choice"]
    assert _errors(validator, payload) != []


def test_amount_entry_without_amount_cents_fails(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    payload = copy.deepcopy(golden)
    del _entry(payload, "amount")["amount_cents"]
    assert _errors(validator, payload) != []


def test_amount_cents_must_be_integer_cents(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    payload = copy.deepcopy(golden)
    _entry(payload, "amount")["amount_cents"] = 125000.50
    assert _errors(validator, payload) != []


def test_snapshot_without_sha256_fails(
    validator: Draft202012Validator, golden: dict[str, Any]
) -> None:
    payload = copy.deepcopy(golden)
    del payload["snapshot"]["sha256"]
    assert _errors(validator, payload) != []
