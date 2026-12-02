from __future__ import annotations

import hashlib
from types import SimpleNamespace

import pytest

from finance_cli import agent_artifacts as artifacts
from finance_cli import ledger_guard, txn_evidence
from finance_cli.__main__ import build_parser
from finance_cli.commands import txn
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import NotFoundError, ValidationError

PDF = b"%PDF-1.7\nreceipt fixture bytes\n%%EOF\n"
TXN = "txn_staples"


@pytest.fixture
def conn(tmp_path, monkeypatch):
    root = tmp_path / "data"
    root.mkdir()
    monkeypatch.setattr(artifacts.config, "get_data_dir", lambda: root)
    path = root / "finance.db"
    initialize_database(path)
    with connect(path, session_id="txn-evidence-test") as connection:
        connection.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source) "
            "VALUES (?, '2025-03-20', 'STAPLES 0042', -7319, 'manual')",
            (TXN,),
        )
        connection.commit()
        yield connection


def _artifact(conn) -> dict:
    artifacts.write_artifact_bytes(conn, "uploads/artifacts/receipt.pdf", PDF)
    record = artifacts.register_artifact(
        conn, sha256=hashlib.sha256(PDF).hexdigest(), rel_path="uploads/artifacts/receipt.pdf",
        name="receipt.pdf", size_bytes=len(PDF), magic="application/pdf",
    )
    conn.commit()
    return record


def _add(conn, artifact_id, **extra):
    return txn_evidence.handle_add({"txn_id": TXN, "artifact_id": artifact_id, **extra}, conn)


def _links(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM transaction_evidence").fetchone()[0]


def test_txn_show_says_no_receipt_is_linked_and_how_to_link_one(conn) -> None:
    result = txn.handle_show(SimpleNamespace(id=TXN), conn)
    assert result["data"]["evidence"] == []
    assert "Evidence: no receipt linked in the product (a receipt may still exist)." in result["cli_report"]
    assert f"finance_cli txn evidence add --txn {TXN} --artifact <artifact_id>" in result["cli_report"]


def test_add_previews_then_commits_a_link_that_show_list_and_undo_see(conn) -> None:
    artifact = _artifact(conn)
    preview = _add(conn, artifact["id"])
    assert preview["data"]["dry_run"] is True and preview["data"]["would_change"] == 1
    assert preview["cli_report"].startswith("[PREVIEW] txn evidence add: would link receipt")
    assert f"--expect-plan {preview['data']['plan_hash']} --commit --reason '<reason>'" in preview["data"]["next"]
    assert _links(conn) == 0

    committed = _add(conn, artifact["id"], commit=True, reason="Staples receipt",
                     expect_plan=preview["data"]["plan_hash"])
    assert committed["data"]["dry_run"] is False and committed["data"]["batch_id"]
    assert f"Undo: finance_cli ledger undo {committed['data']['batch_id']} --commit" in committed["cli_report"]

    shown = txn.handle_show(SimpleNamespace(id=TXN), conn)
    assert [(item["kind"], item["artifact_id"], item["name"]) for item in shown["data"]["evidence"]] == [
        ("receipt", artifact["id"], "receipt.pdf")
    ]
    assert f"receipt  {artifact['id']}  receipt.pdf" in shown["cli_report"]
    assert txn_evidence.handle_list({"txn_id": TXN}, conn)["summary"] == {"count": 1}

    again = _add(conn, artifact["id"], commit=True, reason="again")
    assert again["data"]["already_linked"] is True and again["data"]["would_change"] == 0
    assert _links(conn) == 1

    ledger_guard.undo_batch(conn, committed["data"]["batch_id"], commit=True, reason="wrong receipt")
    assert _links(conn) == 0


def test_add_needs_a_real_transaction_artifact_and_reason(conn) -> None:
    artifact = _artifact(conn)
    with pytest.raises(NotFoundError, match="Artifact artifact_missing not found"):
        _add(conn, "artifact_missing")
    with pytest.raises(NotFoundError, match="Transaction nope not found"):
        txn_evidence.handle_add({"txn_id": "nope", "artifact_id": artifact["id"]}, conn)
    with pytest.raises(ValidationError, match="--reason is required"):
        _add(conn, artifact["id"], commit=True)


def test_a_linked_artifact_keeps_its_index_entry(conn) -> None:
    artifact = _artifact(conn)
    _add(conn, artifact["id"], commit=True, reason="Staples receipt")
    with pytest.raises(ValidationError, match="transaction's linked evidence"):
        artifacts.handle_delete({"id": artifact["id"], "commit": True, "reason": "cleanup"}, conn)


def test_cli_parser_registers_evidence_add_and_list() -> None:
    args = build_parser().parse_args(
        ["txn", "evidence", "add", "--txn", TXN, "--artifact", "artifact_x", "--kind", "invoice"]
    )
    assert (args.command_name, args.txn_id, args.artifact_id, args.kind, args.commit) == (
        "txn.evidence.add", TXN, "artifact_x", "invoice", False
    )
    assert build_parser().parse_args(["txn", "evidence", "list", "--txn", TXN]).command_name == "txn.evidence.list"
