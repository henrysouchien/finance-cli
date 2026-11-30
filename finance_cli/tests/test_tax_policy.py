"""W16: human-gates config, automation-hostility register, DB-resident policy overrides."""

from __future__ import annotations

import copy
import json
from argparse import Namespace
from pathlib import Path

import pytest
import yaml

from finance_cli import tax_policy
from finance_cli.commands import setup_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError
from finance_cli.tax_constants import ACCESS_MODES

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "finance_cli" / "data" / "tax"
CANONICAL_GATES = (
    "account_login_mfa",
    "identity_block",
    "attestations",
    "ledger_mutation_approval",
    "elections",
    "payment_and_upsells",
    "consent_prior_year_agi_signature",
    "send_click",
    "post_filing_confirmations",
)
REGISTER_SITES = (
    "chase", "bofa", "amex", "citi", "barclays", "apple_card", "paypal", "venmo", "venmo_card",
    "schwab", "merrill", "ibkr", "stripe", "plaid",
)
ENVELOPE_KEYS = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}


def _gates_yaml() -> dict:
    return yaml.safe_load((DATA / "human_gates.yaml").read_text(encoding="utf-8"))


def _register_yaml() -> dict:
    return yaml.safe_load((DATA / "hostility_register.yaml").read_text(encoding="utf-8"))


@pytest.fixture()
def conn(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as connection:
        yield connection


def _counts(conn) -> dict[str, int]:
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()]
    return {name: conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in names}


def _set_gate(conn, **kwargs):
    values = {"gate_id": None, "field": None, "value": None, "commit": False, "reason": None}
    values.update(kwargs)
    return tax_policy.handle_gates_set(Namespace(**values), conn)


def _set_site(conn, **kwargs):
    values = {"site": None, "field": None, "value": None, "commit": False, "reason": None}
    values.update(kwargs)
    return tax_policy.handle_hostility_set(Namespace(**values), conn)


# ---------------------------------------------------------------------------
# Shipped YAML
# ---------------------------------------------------------------------------


def test_human_gates_yaml_validates_and_seeds_the_nine_canonical_gates() -> None:
    data = _gates_yaml()
    tax_policy.validate_human_gates(data)
    assert tuple(gate["id"] for gate in data["gates"]) == CANONICAL_GATES
    assert all(gate["locked"] is True for gate in data["gates"])
    by_id = {gate["id"]: gate for gate in data["gates"]}
    assert by_id["attestations"]["needs_proof"] is True
    assert by_id["ledger_mutation_approval"]["evidence"] == "plan_hash"
    assert by_id["ledger_mutation_approval"]["actor"] == "human_confirm"
    assert by_id["send_click"]["blocks"] == ["filed"]
    assert by_id["identity_block"]["agent_must_not"] == ["read_screens", "type_values"]


def test_hostility_register_yaml_validates_with_shared_access_mode_enum() -> None:
    data = _register_yaml()
    tax_policy.validate_hostility_register(data)
    sites = {entry["site"]: entry for entry in data["sites"]}
    assert set(REGISTER_SITES) <= set(sites)
    for entry in sites.values():
        assert entry["mode"] in ACCESS_MODES
        assert entry["policy"] == {
            "attestations": "stop",
            "interstitial": "stop_and_report",
            "never": ["money_movement", "settings"],
        }
        assert entry["verified_on"] == "2026-10-15"
    assert sites["paypal"]["mode"] == sites["venmo"]["mode"] == "relay"
    assert sites["venmo_card"]["mode"] == "phone_mirror"
    assert sites["stripe"]["mode"] == "api"
    assert sites["plaid"]["mode"] == "plaid_statements"
    assert sites["bofa"]["idle_timeout_min"] == 10


def test_register_modes_match_recipe_modes_for_every_recipe_slug() -> None:
    recipes = tax_policy.load_fetch_recipes()["recipes"]
    sites = {entry["site"]: entry for entry in _register_yaml()["sites"]}
    for slug, recipe in recipes.items():
        assert slug in sites, slug
        assert sites[slug]["mode"] == recipe["mode"], slug


def test_validate_policy_schemas_accepts_a_fresh_database(conn) -> None:
    report = tax_policy.validate_policy_schemas(conn)
    assert report["ok"] is True
    assert report["human_gates"] == 9
    assert report["hostility_sites"] >= len(REGISTER_SITES)
    assert report["overrides"] == 0 and report["overrides_rejected"] == 0
    assert tax_policy.validate_policy_schemas(None)["ok"] is True


# ---------------------------------------------------------------------------
# Schema validators
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d["gates"].pop(0),
        lambda d: d["gates"][0].__setitem__("actor", "robot"),
        lambda d: d["gates"][0].__setitem__("phase", "never"),
        lambda d: d["gates"][0].__setitem__("blocks", []),
        lambda d: d["gates"][0].__setitem__("locked", "yes"),
        lambda d: d["gates"][0].__setitem__("surprise", 1),
        lambda d: d["gates"][0].pop("evidence"),
        lambda d: d["gates"][1].__setitem__("id", d["gates"][0]["id"]),
        lambda d: d.__setitem__("version", 2),
    ],
)
def test_validate_human_gates_rejects_schema_violations(mutate) -> None:
    data = copy.deepcopy(_gates_yaml())
    mutate(data)
    with pytest.raises(ValidationError):
        tax_policy.validate_human_gates(data)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d["sites"][0].__setitem__("mode", "mirror"),
        lambda d: d["sites"][0]["policy"].__setitem__("interstitial", "bypass"),
        lambda d: d["sites"][0]["policy"].__setitem__("attestations", "answer"),
        lambda d: d["sites"][0]["policy"].__setitem__("never", ["settings"]),
        lambda d: d["sites"][0].__setitem__("idle_timeout_min", 0),
        lambda d: d["sites"][0].__setitem__("verified_on", "yesterday"),
        lambda d: d["sites"][0].pop("policy"),
        lambda d: d["sites"][1].__setitem__("site", d["sites"][0]["site"]),
        lambda d: d["sites"][1].__setitem__("aliases", list(d["sites"][0]["aliases"])),
    ],
)
def test_validate_hostility_register_rejects_schema_violations(mutate) -> None:
    data = copy.deepcopy(_register_yaml())
    mutate(data)
    with pytest.raises(ValidationError):
        tax_policy.validate_hostility_register(data)


def test_validate_hostility_register_accepts_a_bare_site_list() -> None:
    tax_policy.validate_hostility_register(_register_yaml()["sites"])


# ---------------------------------------------------------------------------
# gates show / set
# ---------------------------------------------------------------------------


def test_gates_show_filters_by_phase_and_id(conn) -> None:
    result = tax_policy.handle_gates_show(Namespace(phase="send", gate_id=None), conn)
    ids = [gate["id"] for gate in result["data"]["gates"]]
    assert ids == ["payment_and_upsells", "consent_prior_year_agi_signature", "send_click"]
    one = tax_policy.handle_gates_show(Namespace(phase=None, gate_id="identity_block"), conn)
    assert [gate["id"] for gate in one["data"]["gates"]] == ["identity_block"]
    with pytest.raises(ValidationError):
        tax_policy.handle_gates_show(Namespace(phase="nonsense", gate_id=None), conn)
    with pytest.raises(NotFoundError):
        tax_policy.handle_gates_show(Namespace(phase=None, gate_id="nope"), conn)


@pytest.mark.parametrize("field", ["actor", "blocks", "locked"])
@pytest.mark.parametrize("gate_id", ["send_click", "identity_block"])
@pytest.mark.parametrize("commit", [False, True])
def test_gates_set_refuses_locked_fields_on_preview_and_commit(conn, gate_id, field, commit) -> None:
    value = {"actor": "human_confirm", "blocks": "filed", "locked": "false"}[field]
    before = _counts(conn)
    with pytest.raises(ValidationError) as excinfo:
        _set_gate(conn, gate_id=gate_id, field=field, value=value, commit=commit, reason="try to weaken")
    assert excinfo.value.error_code == "gate_locked"
    assert _counts(conn) == before


def test_gates_set_refuses_a_locked_field_even_when_the_value_is_missing(conn) -> None:
    with pytest.raises(ValidationError) as excinfo:
        _set_gate(conn, gate_id="send_click", field="blocks")
    assert excinfo.value.error_code == "gate_locked"


def test_gates_set_preview_writes_nothing_and_returns_the_canonical_envelope(conn) -> None:
    before = _counts(conn)
    result = _set_gate(conn, gate_id="elections", field="agent_may", value="present_options,propose_election")
    data = result["data"]
    assert ENVELOPE_KEYS <= set(data)
    assert data["dry_run"] is True and data["would_change"] == 1 and data["batch_id"] is None
    assert data["old"] != data["new"] == ["present_options", "propose_election"]
    assert data["side_effects"] == []
    assert data["next"].endswith("--commit --reason \"<why>\"")
    assert _counts(conn) == before


def test_gates_set_bare_preview_is_empty_and_next_is_the_bare_commit_command(conn) -> None:
    before = _counts(conn)
    data = _set_gate(conn)["data"]
    assert data["dry_run"] is True and data["would_change"] == 0
    assert data["next"] == "finance_cli tax gates set --commit"
    assert data["side_effects"] == []
    assert _counts(conn) == before
    with pytest.raises(ValidationError):
        _set_gate(conn, commit=True, reason="no args")


def test_gates_set_commit_requires_a_reason_and_writes_nothing_without_it(conn) -> None:
    before = _counts(conn)
    for reason in (None, "   "):
        with pytest.raises(ValidationError) as excinfo:
            _set_gate(conn, gate_id="elections", field="needs_proof", value="true", commit=True, reason=reason)
        assert excinfo.value.error_code == "missing_reason"
    assert _counts(conn) == before


def test_gates_set_commit_writes_override_and_ledger_batch_and_merges(conn) -> None:
    preview = _set_gate(conn, gate_id="elections", field="needs_proof", value="true")["data"]
    committed = _set_gate(
        conn, gate_id="elections", field="needs_proof", value="true", commit=True, reason="require evidence for elections"
    )["data"]
    assert committed["dry_run"] is False and committed["would_change"] == 1
    assert committed["plan_hash"] == preview["plan_hash"]
    assert committed["batch_id"] and committed["backup_path"]

    row = conn.execute(
        "SELECT policy, key, field, value_json, reason, actor FROM tax_policy_overrides"
    ).fetchall()
    assert [tuple(r) for r in row] == [
        ("human_gates", "elections", "needs_proof", "true", "require evidence for elections", "agent")
    ]
    batch = conn.execute("SELECT op, reason, rows_changed FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()
    assert tuple(batch) == ("tax.gates.set", "require evidence for elections", 1)

    merged = {g["id"]: g for g in tax_policy.load_human_gates(conn)["gates"]}
    assert merged["elections"]["needs_proof"] is True
    assert merged["send_click"]["actor"] == "human"
    assert tax_policy.validate_policy_schemas(conn)["overrides"] == 1

    # Re-applying the same value is a no-op: nothing more written.
    again = _set_gate(conn, gate_id="elections", field="needs_proof", value="true")["data"]
    assert again["would_change"] == 0
    assert conn.execute("SELECT COUNT(*) FROM tax_policy_overrides").fetchone()[0] == 1


def test_gates_set_later_override_wins_and_values_are_validated(conn) -> None:
    _set_gate(conn, gate_id="elections", field="evidence", value="artifact", commit=True, reason="first")
    _set_gate(conn, gate_id="elections", field="evidence", value="chat_ack", commit=True, reason="second")
    merged = {g["id"]: g for g in tax_policy.load_human_gates(conn)["gates"]}
    assert merged["elections"]["evidence"] == "chat_ack"
    with pytest.raises(ValidationError):
        _set_gate(conn, gate_id="elections", field="evidence", value="telepathy")
    with pytest.raises(ValidationError) as excinfo:
        _set_gate(conn, gate_id="elections", field="no_such_field", value="x")
    assert excinfo.value.error_code == "unknown_field"
    with pytest.raises(NotFoundError):
        _set_gate(conn, gate_id="no_such_gate", field="needs_proof", value="true")


def test_injected_override_cannot_weaken_a_locked_gate_and_fails_validation(conn) -> None:
    conn.execute(
        "INSERT INTO tax_policy_overrides (id, policy, key, field, value_json, reason) "
        "VALUES ('tpo_injected', 'human_gates', 'send_click', 'actor', '\"agent\"', 'hand edit')"
    )
    conn.commit()
    merged = {g["id"]: g for g in tax_policy.load_human_gates(conn)["gates"]}
    assert merged["send_click"]["actor"] == "human"
    shown = tax_policy.handle_gates_show(Namespace(phase=None, gate_id="send_click"), conn)["data"]
    assert shown["overrides_rejected"][0]["field"] == "actor"
    with pytest.raises(ValidationError) as excinfo:
        tax_policy.validate_policy_schemas(conn)
    assert excinfo.value.error_code == "policy_schema_invalid"
    assert any("send_click" in item for item in excinfo.value.context["errors"])


def test_setup_check_human_gates_valid_reports_ok_then_fails_on_override_corruption(conn) -> None:
    ok = setup_cmd._check_human_gates_valid(conn=conn, db_path=None, year=None, probe=False)  # noqa: SLF001
    assert ok["id"] == "human_gates_valid" and ok["status"] == "OK"
    conn.execute(
        "INSERT INTO tax_policy_overrides (id, policy, key, field, value_json, reason) "
        "VALUES ('tpo_bad', 'human_gates', 'elections', 'evidence', '\"telepathy\"', 'corrupt')"
    )
    conn.commit()
    failed = setup_cmd._check_human_gates_valid(conn=conn, db_path=None, year=None, probe=False)  # noqa: SLF001
    assert failed["status"] == "FAIL"
    assert "elections" in failed["detail"] and failed["next_step"]


def test_setup_check_human_gates_valid_fails_on_corrupt_packaged_yaml(
    conn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = tmp_path / "human_gates.yaml"
    data = copy.deepcopy(_gates_yaml())
    data["gates"][0]["actor"] = "robot"
    broken.write_text(yaml.safe_dump(data), encoding="utf-8")
    monkeypatch.setattr(tax_policy, "HUMAN_GATES_PATH", broken)
    failed = setup_cmd._check_human_gates_valid(conn=conn, db_path=None, year=None, probe=False)  # noqa: SLF001
    assert failed["status"] == "FAIL" and "human_gates.yaml" in failed["detail"]


# ---------------------------------------------------------------------------
# hostility list / show / set
# ---------------------------------------------------------------------------


def test_hostility_list_and_show_resolve_sites_aliases_and_names(conn) -> None:
    listed = tax_policy.handle_hostility_list(Namespace(mode="relay"), conn)["data"]
    assert [entry["site"] for entry in listed["sites"]] == ["paypal", "venmo"]
    shown = tax_policy.handle_hostility_show(Namespace(site="Bank of America"), conn)["data"]
    assert shown["site"]["site"] == "bofa" and shown["overridden"] is False
    assert tax_policy.handle_hostility_show(Namespace(site="venmo_card"), conn)["data"]["site"]["mode"] == "phone_mirror"
    with pytest.raises(NotFoundError):
        tax_policy.handle_hostility_show(Namespace(site="local credit union"), conn)
    with pytest.raises(ValidationError):
        tax_policy.handle_hostility_show(Namespace(site=None), conn)
    with pytest.raises(ValidationError):
        tax_policy.handle_hostility_list(Namespace(mode="mirror"), conn)


def test_hostility_set_preview_then_commit_writes_override_and_ledger_batch(conn) -> None:
    before = _counts(conn)
    preview = _set_site(conn, site="chase", field="idle_timeout_min", value="15")["data"]
    assert preview["dry_run"] is True and preview["would_change"] == 1 and preview["new"] == 15
    assert ENVELOPE_KEYS <= set(preview) and preview["side_effects"] == []
    assert _counts(conn) == before

    committed = _set_site(
        conn, site="chase", field="idle_timeout_min", value="15", commit=True, reason="observed 15 minute timeout"
    )["data"]
    assert committed["batch_id"] and committed["plan_hash"] == preview["plan_hash"]
    row = conn.execute("SELECT policy, key, field, value_json FROM tax_policy_overrides").fetchone()
    assert tuple(row) == ("hostility_register", "chase", "idle_timeout_min", "15")
    op = conn.execute("SELECT op FROM ledger_batches WHERE id = ?", (committed["batch_id"],)).fetchone()[0]
    assert op == "tax.hostility.set"
    merged = {entry["site"]: entry for entry in tax_policy.load_hostility_register(conn)}
    assert merged["chase"]["idle_timeout_min"] == 15
    assert merged["bofa"]["idle_timeout_min"] == 10
    shown = tax_policy.handle_hostility_show(Namespace(site="chase"), conn)["data"]
    assert shown["overridden"] is True


def test_hostility_set_bare_preview_and_reason_required(conn) -> None:
    before = _counts(conn)
    data = _set_site(conn)["data"]
    assert data["would_change"] == 0 and data["next"] == "finance_cli tax hostility set --commit"
    with pytest.raises(ValidationError) as excinfo:
        _set_site(conn, site="chase", field="hazards", value="a_hazard", commit=True, reason=" ")
    assert excinfo.value.error_code == "missing_reason"
    assert _counts(conn) == before


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("mode", "mirror"),
        ("policy", json.dumps({"attestations": "answer", "interstitial": "stop_and_report", "never": ["money_movement", "settings"]})),
        ("policy", json.dumps({"attestations": "stop", "interstitial": "bypass", "never": ["money_movement", "settings"]})),
        ("policy", json.dumps({"attestations": "stop", "interstitial": "stop_and_report", "never": ["settings"]})),
        ("idle_timeout_min", "-3"),
        ("idle_timeout_min", "soon"),
        ("verified_on", "last week"),
    ],
)
def test_hostility_set_rejects_invalid_or_weakening_values(conn, field, value) -> None:
    before = _counts(conn)
    with pytest.raises(ValidationError):
        _set_site(conn, site="chase", field=field, value=value, commit=True, reason="x")
    assert _counts(conn) == before


def test_hostility_set_can_add_a_new_site_with_a_valid_mode(conn) -> None:
    _set_site(conn, site="example_credit_union", field="mode", value="relay", commit=True, reason="new site")
    _set_site(conn, site="example_credit_union", field="aliases", value="examplecu", commit=True, reason="alias")
    merged = {entry["site"]: entry for entry in tax_policy.load_hostility_register(conn)}
    assert merged["example_credit_union"]["mode"] == "relay"
    assert merged["example_credit_union"]["policy"]["interstitial"] == "stop_and_report"
    assert [e["site"] for e in tax_policy.load_hostility_register(conn)][-1] == "example_credit_union"
    shown = tax_policy.handle_hostility_show(Namespace(site="examplecu"), conn)["data"]
    assert shown["site"]["site"] == "example_credit_union"
    with pytest.raises(ValidationError):
        _set_site(conn, site="Bad Site!", field="mode", value="relay")


# ---------------------------------------------------------------------------
# fetch recipes
# ---------------------------------------------------------------------------


def test_load_fetch_recipes_and_resolve_by_alias() -> None:
    data = tax_policy.load_fetch_recipes()
    assert data["schema_version"] == 1 and "chase" in data["recipes"]
    slug, recipe = tax_policy.resolve_fetch_recipe("JPMorgan Chase")
    assert slug == "chase" and recipe["mode"] == "managed"
    assert tax_policy.resolve_fetch_recipe("Venmo Card")[0] == "venmo_card"
    assert tax_policy.resolve_fetch_recipe("Nowhere Credit Union") is None
    assert tax_policy.resolve_fetch_recipe("  ") is None


def test_driver_brief_fields_match_the_shipped_template() -> None:
    import string

    template = (DATA / "driver_brief.md.tmpl").read_text(encoding="utf-8")
    assert tax_policy.DRIVER_BRIEF_FIELDS == {name for _, name, _, _ in string.Formatter().parse(template) if name}
