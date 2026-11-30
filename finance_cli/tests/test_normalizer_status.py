"""`statement_normalizer_status`: where teaching a CSV format stands, so a teach turn never has to remember a key
or ask the user for one (bba3a8f4: after an interrupted turn the model registered a second bank and asked the user for
the "institution key")."""

from __future__ import annotations

from pathlib import Path

from finance_cli.tests.test_mcp_normalizer_tools import (  # noqa: F401  (mcp_module is a fixture)
    _normalizer_source,
    _register_demo_bank,
    _write_csv,
    mcp_module,
)


def test_status_names_the_registered_bank_and_the_staged_reader_and_whether_it_passed(mcp_module, tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "demo.csv")
    empty = mcp_module.statement_normalizer_status(file=str(csv_path))
    assert empty["data"]["registered_banks"] == []
    assert empty["data"]["staged_readers"] == []
    assert empty["data"]["recognised_by"] is None

    _register_demo_bank(mcp_module)
    mcp_module.statement_normalizer_stage(key="demo_bank", source=_normalizer_source("-1.00"))
    staged = mcp_module.statement_normalizer_status()["data"]
    assert staged["registered_banks"] == [{"canonical_name": "Demo Bank", "aliases": ["demo", "demo bank"]}]
    assert staged["staged_readers"] == [{"key": "demo_bank", "tested": False, "reads_as": []}]

    passed = mcp_module.statement_normalizer_test(file=str(csv_path), institution="demo_bank")
    tested = mcp_module.statement_normalizer_status(file=str(csv_path))["data"]
    assert tested["staged_readers"] == [
        {"key": "demo_bank", "tested": True, "reads_as": passed["data"]["reads_as"]["lines"]}
    ]
    assert tested["recognised_by"] is None
    assert tested["active_user_readers"] == []

    mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
    active = mcp_module.statement_normalizer_status(file=str(csv_path))["data"]
    assert active["staged_readers"] == []
    assert active["active_user_readers"] == ["demo_bank"]
    assert active["recognised_by"] == "demo_bank"
