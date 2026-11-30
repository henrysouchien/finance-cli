from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli import stripe_client, transfer_pairs
from finance_cli.db import connect, initialize_database


def _ts(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())


def _bt(
    txn_id: str,
    amount: int,
    *,
    category: str = "charge",
    created: str = "2025-01-15T12:00:00Z",
    available_on: str | None = None,
    fee: int = 0,
    source: str | None = None,
) -> dict:
    return {
        "id": txn_id,
        "reporting_category": category,
        # Deliberately not the category: reporting_category owns classification.
        "type": "adjustment",
        "amount": amount,
        "fee": fee,
        "net": amount - fee,
        "currency": "usd",
        "created": _ts(created),
        "available_on": _ts(available_on or created),
        "source": source or f"ch_{txn_id}",
        "description": f"Synthetic {category}",
    }


def _payout(
    payout_id: str,
    amount: int,
    *,
    created: str = "2025-03-15T12:00:00Z",
    arrival: str = "2025-03-16T12:00:00Z",
) -> dict:
    return {
        "id": payout_id,
        "amount": amount,
        "currency": "usd",
        "status": "paid",
        "created": _ts(created),
        "arrival_date": _ts(arrival),
    }


class _Pages:
    def __init__(self, pages: list[list[dict]] | None = None, *, objects: bool = False):
        self.pages = pages if pages is not None else [[]]
        self.objects = objects
        self.calls: list[dict] = []
        self.error: Exception | None = None

    def list(self, params: dict) -> dict | SimpleNamespace:
        self.calls.append(dict(params))
        if self.error is not None:
            raise self.error
        cursor = params.get("starting_after")
        index = 0
        if cursor is not None:
            cursors = [page[-1]["id"] for page in self.pages[:-1] if page]
            index = cursors.index(cursor) + 1
        page = {"data": self.pages[index], "has_more": index < len(self.pages) - 1}
        return SimpleNamespace(**page) if self.objects else page


class _FakeStripe:
    def __init__(
        self,
        *,
        account: dict | None = None,
        balance_transactions: list[list[dict]] | None = None,
        payouts: list[list[dict]] | None = None,
        disputes: list[list[dict]] | None = None,
        objects: bool = False,
    ):
        self.account = account if account is not None else {"id": "acct_synthetic_1234", "country": "US", "livemode": True}
        self.client_keys: list[str] = []
        self.account_calls = 0
        self.resources = {
            "balance_transactions": _Pages(balance_transactions, objects=objects),
            "payouts": _Pages(payouts, objects=objects),
            "disputes": _Pages(disputes, objects=objects),
            "charges": _Pages(objects=objects),
            "refunds": _Pages(objects=objects),
        }
        self.v1 = SimpleNamespace(
            accounts=SimpleNamespace(retrieve_current=self._account),
            balance=SimpleNamespace(retrieve=self._balance),
            **self.resources,
        )
        # Existing sync still uses the legacy SDK surface; all calls remain fake.
        self.Account = SimpleNamespace(retrieve=self._account)
        self.Balance = SimpleNamespace(retrieve=self._balance)
        self.BalanceTransaction = SimpleNamespace(list=lambda **params: self.resources["balance_transactions"].list(params))

    def StripeClient(self, api_key: str, **kwargs):
        self.client_keys.append(api_key)
        return SimpleNamespace(v1=self.v1)

    def _account(self):
        self.account_calls += 1
        return self.account

    @staticmethod
    def _balance():
        return {"available": [{"currency": "usd", "amount": 0}], "pending": []}


def _patch_stripe(monkeypatch, fake: _FakeStripe, *, mode: str = "live", restricted: bool = True) -> str:
    # Synthetic credentials only; the resolver and SDK import cannot reach a network.
    key = f"{'rk' if restricted else 'sk'}_{mode}_synthetic_not_a_secret"
    monkeypatch.setattr(stripe_client, "_has_stripe_sdk", lambda: True)
    monkeypatch.setattr(stripe_client, "_import_stripe", lambda: fake)
    monkeypatch.setattr(stripe_client, "_resolve_stripe_api_key", lambda *args, **kwargs: (key, "STRIPE_API_KEY"))
    monkeypatch.setenv("STRIPE_API_KEY", key)
    return key


@pytest.fixture()
def conn(tmp_path: Path):
    # Use the application migration owner, including Python-backed migrations.
    # A file-backed database lets ledger-guard commits take their real backup.
    path = tmp_path / "stripe-summary.db"
    initialize_database(path)
    connection = connect(path)
    try:
        yield connection
    finally:
        connection.close()


def _bank_leg(conn, *, txn_id: str = "bank-deposit", source: str = "csv_import", amount: int = 12_000) -> str:
    account_id = f"account-{txn_id}"
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, source, is_business) "
        "VALUES (?, 'Synthetic Bank', ?, 'checking', ?, 1)",
        (account_id, account_id, source),
    )
    conn.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, use_type, notes) "
        "VALUES (?, ?, ?, '2025-03-16', 'STRIPE PAYOUT', ?, ?, 'Business', 'Original bank evidence')",
        (txn_id, account_id, f"bank:{txn_id}", amount, source),
    )
    conn.commit()
    return txn_id


def _check(result: dict, check_id: str) -> dict:
    return next(check for check in result["checks"] if check["id"] == check_id)


def _is_cost_dump_statement(statement: str) -> bool:
    if statement.startswith('INSERT INTO "cost_ledger" '):
        return True
    if statement.startswith('INSERT INTO "_sync_changelog" VALUES('):
        # Columns: id, table_name, ...; only the cost_ledger trigger rows are API-call bookkeeping.
        return statement.split(",", 2)[1] == "'cost_ledger'"
    if statement.startswith('INSERT INTO "sqlite_sequence" VALUES('):
        return statement.split("(", 1)[1].split(",", 1)[0] in ("'cost_ledger'", "'_sync_changelog'")
    return False


def _non_cost_dump(conn) -> list[str]:
    """``iterdump`` without the cost_ledger rows that every Stripe API call now appends.

    Tax-summary previews record one ledger row per API call (and the sync triggers mirror each
    into ``_sync_changelog``/``sqlite_sequence``). Schema statements, including the
    ``_sync_log_cost_ledger_*`` triggers, stay in the dump: the ledger write connects through
    ``db.connect``, whose migration/repair pass is a no-op on an already-migrated database, so
    they are identical before and after.
    """
    return [statement for statement in conn.iterdump() if not _is_cost_dump_statement(statement)]


@pytest.mark.parametrize("restricted", [False, True])
def test_livemode_rejects_test_key(conn, monkeypatch, restricted) -> None:
    # Account objects from the real API need not contain a livemode field.
    fake = _FakeStripe(account={"id": "acct_synthetic_1234", "country": "US"})
    key = _patch_stripe(monkeypatch, fake, mode="test", restricted=restricted)

    with pytest.raises(stripe_client.StripeSyncError, match="livemode") as exc:
        stripe_client.tax_summary(conn, year=2025)
    assert key not in str(exc.value)
    assert not fake.resources["balance_transactions"].calls

    result = stripe_client.tax_summary(conn, year=2025, allow_test=True)
    assert result["account"]["livemode"] is False
    assert key not in json.dumps(result)
    assert fake.client_keys and all(value == key for value in fake.client_keys)


@pytest.mark.parametrize("key_mode,payload_mode", [("live", False), ("test", True)])
def test_account_livemode_is_authoritative(conn, monkeypatch, key_mode, payload_mode) -> None:
    fake = _FakeStripe(account={"id": "acct_synthetic_1234", "country": "US", "livemode": payload_mode})
    _patch_stripe(monkeypatch, fake, mode=key_mode)
    if payload_mode:
        result = stripe_client.tax_summary(conn, year=2025)
        assert result["account"]["livemode"] is True
    else:
        with pytest.raises(stripe_client.StripeSyncError, match="livemode"):
            stripe_client.tax_summary(conn, year=2025)


@pytest.mark.parametrize("objects", [False, True])
def test_pagination_to_has_more_false(conn, monkeypatch, objects) -> None:
    fake = _FakeStripe(
        balance_transactions=[[_bt("bt_first", 1000)], [_bt("bt_second", 2000)], [_bt("bt_last", 3000)]],
        payouts=[[_payout("po_first", 1000)], [_payout("po_last", 2000)]],
        disputes=[
            [{"id": "du_first", "created": _ts("2025-06-01T00:00:00Z"), "amount": 100, "status": "won", "currency": "usd"}],
            [{"id": "du_last", "created": _ts("2026-01-10T00:00:00Z"), "amount": 200, "status": "needs_response", "currency": "usd"}],
        ],
        objects=objects,
    )
    _patch_stripe(monkeypatch, fake)

    result = stripe_client.tax_summary(conn, year=2025)

    for resource, pages, rows, cursors in (
        ("balance_transactions", 3, 3, [None, "bt_first", "bt_second"]),
        ("payouts", 2, 2, [None, "po_first"]),
        ("disputes", 2, 2, [None, "du_first"]),
    ):
        stats = result["pagination"][resource]
        assert stats["pages"] == pages
        assert stats["rows"] == rows
        assert stats["has_more_final"] is False
        calls = fake.resources[resource].calls
        assert [call.get("starting_after") for call in calls] == cursors
        assert all(call["created"] == {"gte": _ts("2025-01-01T00:00:00Z"), "lt": _ts("2026-04-01T00:00:00Z")} for call in calls)
    assert result["totals"]["gross_charges_cents"] == 6000
    assert {row["id"] for row in result["disputes"]} == {"du_first", "du_last"}
    assert _check(result, "pagination_complete")["status"] == "pass"


def test_monthly_totals_and_tail(conn, monkeypatch) -> None:
    rows = [
        _bt("bt_charge", 10_000, fee=300),
        _bt("bt_refund", -2000, category="refund"),
        _bt("bt_dispute", -1500, category="dispute"),
        _bt("bt_reversal", 500, category="dispute_reversal"),
        _bt("bt_fee", -100, category="fee"),
        _bt("bt_adjustment", 250, category="other_adjustment"),
        _bt("bt_december", 20_000, fee=600, created="2025-12-31T20:00:00Z", available_on="2026-01-02T00:00:00Z"),
        _bt("bt_payout", -12_000, category="payout", created="2025-12-31T22:00:00Z", source="po_tail"),
        _bt("bt_tail_charge", 5000, fee=150, created="2026-01-05T12:00:00Z"),
    ]
    fake = _FakeStripe(
        balance_transactions=[rows],
        payouts=[[_payout("po_tail", 12_000, created="2025-12-31T22:00:00Z", arrival="2026-01-03T12:00:00Z")]],
    )
    key = _patch_stripe(monkeypatch, fake)

    result = stripe_client.tax_summary(conn, year=2025)

    assert result["year"] == 2025
    assert result["tz"] == "UTC"
    assert result["basis"] == "created"
    assert [month["month"] for month in result["monthly"]] == [f"2025-{month:02d}" for month in range(1, 13)]
    january = result["monthly"][0]
    assert {field: january[field] for field in (
        "gross_charges_cents", "refunds_cents", "fees_cents", "disputes_cents", "adjustments_cents", "net_cents", "charge_count"
    )} == {
        "gross_charges_cents": 10_000,
        "refunds_cents": 2000,
        "fees_cents": 400,
        "disputes_cents": 1000,
        "adjustments_cents": 250,
        "net_cents": 6850,
        "charge_count": 1,
    }
    assert result["monthly"][11]["net_cents"] == 19_400
    for field, expected in {
        "gross_charges_cents": 30_000, "refunds_cents": 2000, "fees_cents": 1000,
        "disputes_cents": 1000, "adjustments_cents": 250, "net_cents": 26_250, "charge_count": 2,
    }.items():
        assert result["totals"][field] == expected
    for month in result["monthly"][1:11]:
        assert month["net_cents"] == month["charge_count"] == 0
    assert result["year_end_tail"]["payouts_arriving_next_year"][0]["id"] == "po_tail"
    assert result["year_end_tail"]["undelivered_net_cents"] == 12_000
    assert result["year_end_tail"]["pending_balance_net_cents"] == 19_400
    assert result["unmatched_payouts"] == [{"id": "po_tail", "amount_cents": 12_000, "arrival_date": "2026-01-03"}]
    assert result["form_1099k"]["state"] == "unknown"
    assert "tax doc" in result["form_1099k"]["next_step"]
    assert key not in json.dumps(result)


@pytest.mark.parametrize("tz", ["UTC", "America/New_York", "America/Los_Angeles"])
def test_payout_arrival_is_utc_calendar_date(conn, monkeypatch, tz) -> None:
    fake = _FakeStripe(payouts=[[
        _payout("po_new_year", 5000, created="2025-12-31T20:00:00Z", arrival="2026-01-01T00:00:00Z")
    ]])
    _patch_stripe(monkeypatch, fake)
    calls: list[list[dict]] = []
    real_link = transfer_pairs.link_transfer_candidates

    def capture(connection, legs, **kwargs):
        calls.append(list(legs))
        return real_link(connection, legs, **kwargs)

    monkeypatch.setattr(stripe_client, "link_transfer_candidates", capture)

    result = stripe_client.tax_summary(conn, year=2025, tz=tz)

    assert result["payouts"][0]["arrival_date"] == "2026-01-01"
    assert result["year_end_tail"]["payouts_arriving_next_year"] == result["payouts"]
    assert result["year_end_tail"]["undelivered_net_cents"] == 5000
    assert result["unmatched_payouts"] == [
        {"id": "po_new_year", "amount_cents": 5000, "arrival_date": "2026-01-01"}
    ]
    assert calls == [[{
        "external_ref": "po_new_year", "kind": "processor_payout",
        "amount_cents": 5000, "date": "2026-01-01",
    }]]


def test_available_on_basis_uses_timezone_and_created_api_filter(conn, monkeypatch) -> None:
    fake = _FakeStripe(balance_transactions=[[
        _bt("bt_local_december", 1000, created="2024-12-31T12:00:00Z", available_on="2025-01-01T07:59:59Z"),
        _bt("bt_local_january", 2000, created="2024-12-31T12:00:00Z", available_on="2025-01-01T08:00:00Z"),
        _bt("bt_local_year_end", 3000, created="2025-12-30T12:00:00Z", available_on="2026-01-01T07:59:59Z"),
        _bt("bt_local_next_year", 4000, created="2025-12-31T12:00:00Z", available_on="2026-01-01T08:00:00Z"),
    ]])
    _patch_stripe(monkeypatch, fake)

    result = stripe_client.tax_summary(conn, year=2025, tz="America/Los_Angeles", basis="available_on", tail_days=2)

    call = fake.resources["balance_transactions"].calls[0]
    # Stripe only supports a created filter. Include the configured lookback:
    # prior-year transactions can become available inside the local year.
    assert "available_on" not in call
    assert call["created"] == {"gte": _ts("2024-12-30T08:00:00Z"), "lt": _ts("2026-01-03T08:00:00Z")}
    assert result["fetch_window"] == {
        "created_gte": _ts("2024-12-30T08:00:00Z"),
        "created_lt": _ts("2026-01-03T08:00:00Z"),
        "created_from": "2024-12-30T00:00:00-08:00",
        "created_to_exclusive": "2026-01-03T00:00:00-08:00",
        "lookback_days": 2,
        "tail_days": 2,
    }
    for name in ("payouts", "disputes"):
        assert fake.resources[name].calls[0]["created"] == {
            "gte": _ts("2025-01-01T08:00:00Z"), "lt": _ts("2026-01-03T08:00:00Z")
        }
    assert result["tz"] == "America/Los_Angeles"
    assert result["basis"] == "available_on"
    assert result["monthly"][0]["gross_charges_cents"] == 2000
    assert result["monthly"][11]["gross_charges_cents"] == 3000
    assert result["totals"]["gross_charges_cents"] == 5000


@pytest.mark.parametrize("link_payouts,commit", [(False, False), (True, False), (True, True)])
def test_payout_pairing_via_link_api(conn, monkeypatch, link_payouts, commit) -> None:
    bank_id = _bank_leg(conn)
    fake = _FakeStripe(payouts=[[_payout("po_pair", 12_000)]])
    _patch_stripe(monkeypatch, fake)
    calls: list[dict] = []
    real_link = transfer_pairs.link_transfer_candidates

    def capture(connection, legs, **kwargs):
        calls.append({"connection": connection, "legs": list(legs), **kwargs})
        return real_link(connection, legs, **kwargs)

    monkeypatch.setattr(stripe_client, "link_transfer_candidates", capture)
    before = _non_cost_dump(conn)
    result = stripe_client.tax_summary(
        conn, year=2025, link_payouts=link_payouts, commit=commit, reason="Match synthetic payout"
    )

    assert len(calls) == 1
    assert calls[0]["connection"] is conn
    assert calls[0]["kind"] == "processor_payout"
    assert calls[0]["commit"] is (link_payouts and commit)
    assert calls[0]["reason"] == "Match synthetic payout"
    assert calls[0]["legs"][0]["external_ref"] == "po_pair"
    bank_leg = result["payouts"][0]["bank_leg"]
    assert bank_leg["txn_id"] == bank_id
    if link_payouts and commit:
        assert bank_leg["status"] == "matched"
        assert bank_leg["link_id"]
        assert result["unmatched_payouts"] == []
        assert _check(result, "payouts_all_paired")["status"] == "pass"
    else:
        assert bank_leg["status"] == "proposed"
        assert result["unmatched_payouts"] == [{"id": "po_pair", "amount_cents": 12_000, "arrival_date": "2025-03-16"}]
        assert _non_cost_dump(conn) == before
        assert _check(result, "payouts_all_paired")["status"] == "fail"


@pytest.mark.parametrize("status", ["failed", "canceled"])
@pytest.mark.parametrize("include_eligible", [False, True])
def test_failed_and_canceled_payouts_do_not_need_pairing(conn, monkeypatch, status, include_eligible) -> None:
    payouts = [{**_payout("po_terminal", 12_000), "status": status}]
    if include_eligible:
        payouts.append(_payout("po_eligible", 5000))
    _patch_stripe(monkeypatch, _FakeStripe(payouts=[payouts]))

    result = stripe_client.tax_summary(conn, year=2025)

    assert result["payouts"][0]["status"] == status
    assert len(result["payouts"]) == len(payouts)
    assert result["unmatched_payouts"] == (
        [{"id": "po_eligible", "amount_cents": 5000, "arrival_date": "2025-03-16"}]
        if include_eligible else []
    )
    check = _check(result, "payouts_all_paired")
    assert check["status"] == ("fail" if include_eligible else "pass")
    assert check["detail"] == ("1 of 1 unmatched" if include_eligible else "0 of 0 unmatched")


@pytest.mark.parametrize("replace_bank_leg", [False, True])
def test_inactive_saved_bank_leg_is_not_paired(conn, monkeypatch, replace_bank_leg) -> None:
    bank_id = _bank_leg(conn)
    _patch_stripe(monkeypatch, _FakeStripe(payouts=[[_payout("po_stale", 12_000)]]))
    committed = stripe_client.tax_summary(
        conn, year=2025, link_payouts=True, commit=True, reason="Pair original deposit"
    )
    assert committed["payouts"][0]["bank_leg"]["status"] == "matched"
    conn.execute("UPDATE transactions SET is_active = 0 WHERE id = ?", (bank_id,))
    conn.commit()
    replacement_id = _bank_leg(conn, txn_id="replacement-deposit") if replace_bank_leg else None
    before = _non_cost_dump(conn)

    result = stripe_client.tax_summary(conn, year=2025)

    bank_leg = result["payouts"][0]["bank_leg"]
    assert bank_leg["status"] == ("proposed" if replace_bank_leg else "unmatched")
    assert bank_leg["txn_id"] == replacement_id
    assert result["unmatched_payouts"] == [
        {"id": "po_stale", "amount_cents": 12_000, "arrival_date": "2025-03-16"}
    ]
    assert _check(result, "payouts_all_paired")["status"] == "fail"
    assert _non_cost_dump(conn) == before


@pytest.mark.parametrize("source", ["csv_import", "pdf_import"])
def test_no_deactivation_of_bank_leg(conn, monkeypatch, source) -> None:
    bank_id = _bank_leg(conn, source=source)
    fake = _FakeStripe(payouts=[[_payout("po_active", 12_000)]])
    _patch_stripe(monkeypatch, fake)

    first = stripe_client.tax_summary(conn, year=2025, link_payouts=True, commit=True, reason="Pair imported bank leg")
    second = stripe_client.tax_summary(conn, year=2025)

    row = conn.execute("SELECT * FROM transactions WHERE id = ?", (bank_id,)).fetchone()
    assert row["is_active"] == 1
    assert row["is_payment"] == 1
    assert row["amount_cents"] == 12_000
    assert row["source"] == source
    assert row["notes"] == "Original bank evidence"
    assert row["use_type"] == "Business"
    link = conn.execute("SELECT * FROM transfer_links WHERE external_ref = 'po_active'").fetchone()
    assert (link["kind"], link["status"], link["leg_a_txn_id"]) == ("processor_payout", "matched", bank_id)
    assert first["payouts"][0]["bank_leg"]["status"] == second["payouts"][0]["bank_leg"]["status"] == "matched"
    assert second["unmatched_payouts"] == []
    assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 1


def test_payout_commit_requires_reason(conn, monkeypatch) -> None:
    _bank_leg(conn)
    _patch_stripe(monkeypatch, _FakeStripe(payouts=[[_payout("po_reason", 12_000)]]))
    before = list(conn.iterdump())
    with pytest.raises(ValueError, match="reason"):
        stripe_client.tax_summary(conn, year=2025, link_payouts=True, commit=True)
    assert list(conn.iterdump()) == before


def test_payout_commit_requires_link_payouts(conn, monkeypatch) -> None:
    _bank_leg(conn)
    _patch_stripe(monkeypatch, _FakeStripe(payouts=[[_payout("po_flags", 12_000)]]))
    before = list(conn.iterdump())
    with pytest.raises(ValueError, match="link-payouts"):
        stripe_client.tax_summary(conn, year=2025, commit=True, reason="Pair bank leg")
    assert list(conn.iterdump()) == before


def test_ambiguous_and_absent_payouts_list_ids(conn, monkeypatch) -> None:
    _bank_leg(conn, txn_id="bank-first")
    _bank_leg(conn, txn_id="bank-second")
    _patch_stripe(monkeypatch, _FakeStripe(payouts=[[_payout("po_review", 12_000), _payout("po_absent", 9999)]]))

    result = stripe_client.tax_summary(conn, year=2025)

    by_id = {row["id"]: row for row in result["payouts"]}
    assert by_id["po_review"]["bank_leg"]["status"] == "review"
    assert by_id["po_absent"]["bank_leg"]["status"] == "unmatched"
    assert {row["id"] for row in result["unmatched_payouts"]} == {"po_review", "po_absent"}
    assert all(set(row) >= {"id", "amount_cents", "arrival_date"} for row in result["unmatched_payouts"])
    assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 0


def test_ledger_tieout_excludes_fee_and_payout_duplicates(conn, monkeypatch) -> None:
    account = stripe_client._ensure_stripe_balance_account(conn)
    for row_id, bt_id, category, amount, active, raw in (
        ("book-charge", "bt_present", "charge", 10_000, 1, {}),
        ("book-extra", "bt_extra", "charge", 2500, 1, {}),
        ("book-fee", None, "fee", -300, 1, {"id": "bt_present", "reporting_category": "charge"}),
        ("book-payout", "bt_payout", "payout", -9700, 1, {}),
        ("book-inactive", "bt_inactive", "charge", 9000, 0, {}),
    ):
        conn.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, stripe_txn_id, date, description, amount_cents, "
            "source, source_category, is_active, raw_plaid_json, is_payment) "
            "VALUES (?, ?, ?, ?, '2025-01-15', 'Synthetic ledger row', ?, 'stripe', ?, ?, ?, ?)",
            (row_id, account, row_id, bt_id, amount, category, active, json.dumps(raw), int(category == "payout")),
        )
    conn.commit()
    _patch_stripe(monkeypatch, _FakeStripe(balance_transactions=[[
        _bt("bt_present", 10_000, fee=300),
        _bt("bt_missing", 5000),
        _bt("bt_payout", -9700, category="payout", source="po_ledger"),
    ]]))

    result = stripe_client.tax_summary(conn, year=2025)

    tieout = result["ledger_tieout"]
    assert tieout["books_gross_cents"] == 12_500
    assert tieout["delta_cents"] == 2500
    assert tieout["missing_in_books"] == ["bt_missing"]
    assert tieout["extra_in_books"] == ["bt_extra"]


def test_key_read_permissions_do_not_leak_key(conn, monkeypatch) -> None:
    fake = _FakeStripe()
    key = _patch_stripe(monkeypatch, fake)
    fake.resources["refunds"].error = PermissionError(f"Denied credential {key}")

    result = stripe_client.key_read_status(conn)

    assert result["key_kind"] == "restricted"
    assert result["key_mode"] == "live"
    probes = result["read_permissions"]
    assert set(probes) == {"accounts", "balance", "balance_transactions", "charges", "refunds", "payouts", "disputes"}
    assert probes["refunds"] == {"status": "fail", "error_type": "PermissionError"}
    assert all(probe["status"] == "pass" for name, probe in probes.items() if name != "refunds")
    assert key not in json.dumps(result)
    assert fake.client_keys == [key]


def _stripe_cost_rows(conn) -> list[tuple[str, str, int, int]]:
    rows = conn.execute(
        "SELECT provider, operation, cost_usd6, cost_known FROM cost_ledger ORDER BY id"
    ).fetchall()
    return [(r["provider"], r["operation"], r["cost_usd6"], r["cost_known"]) for r in rows]


def test_tax_summary_records_one_ledger_row_per_api_call(conn, monkeypatch) -> None:
    fake = _FakeStripe(
        balance_transactions=[[_bt("bt_first", 1000)], [_bt("bt_second", 2000)]],
        payouts=[[_payout("po_only", 1000)]],
        disputes=[
            [{"id": "du_only", "created": _ts("2025-06-01T00:00:00Z"), "amount": 100, "status": "won", "currency": "usd"}]
        ],
    )
    _patch_stripe(monkeypatch, fake)

    stripe_client.tax_summary(conn, year=2025)

    rows = _stripe_cost_rows(conn)
    assert len(rows) == 5
    assert all(provider == "stripe" and cost == 0 and known == 1 for provider, _op, cost, known in rows)
    operations = [op for _provider, op, _cost, _known in rows]
    assert operations.count("accounts_retrieve_current") == 1
    assert operations.count("balance_transactions_list") == 2
    assert operations.count("payouts_list") == 1
    assert operations.count("disputes_list") == 1


def test_key_read_status_records_one_ledger_row_per_probe_even_on_failure(conn, monkeypatch) -> None:
    fake = _FakeStripe()
    key = _patch_stripe(monkeypatch, fake)
    fake.resources["refunds"].error = PermissionError(f"Denied credential {key}")

    result = stripe_client.key_read_status(conn)

    assert result["read_permissions"]["refunds"] == {"status": "fail", "error_type": "PermissionError"}
    assert _stripe_cost_rows(conn) == [
        ("stripe", operation, 0, 1)
        for operation in (
            "accounts_retrieve_current",
            "balance_retrieve",
            "balance_transactions_list",
            "charges_list",
            "refunds_list",
            "payouts_list",
            "disputes_list",
        )
    ]


def test_sync_returns_unmatched_payout_ids(conn, monkeypatch) -> None:
    fake = _FakeStripe(balance_transactions=[[
        _bt("bt_unmatched_sync", -4321, category="payout", source="po_unmatched_sync"),
    ]])
    _patch_stripe(monkeypatch, fake)

    result = stripe_client.run_sync(conn, force=True, backfill=True)

    assert result["payouts_unmatched"] == 1
    assert result["unmatched_payouts"] == [{"id": "po_unmatched_sync", "amount_cents": 4321, "arrival_date": "2025-01-15"}]


def test_live_key_without_account_livemode(conn, monkeypatch) -> None:
    fake = _FakeStripe(account={"id": "acct_synthetic_1234", "country": "US"})
    _patch_stripe(monkeypatch, fake)

    result = stripe_client.tax_summary(conn, year=2025)

    assert result["account"]["livemode"] is True
    assert _check(result, "livemode")["status"] == "pass"


def test_summary_api_error_does_not_leak_key(conn, monkeypatch, caplog, capsys) -> None:
    fake = _FakeStripe()
    key = _patch_stripe(monkeypatch, fake)
    fake.resources["balance_transactions"].error = PermissionError(f"Denied credential {key}")

    with pytest.raises(stripe_client.StripeSyncError) as exc:
        stripe_client.tax_summary(conn, year=2025)

    assert "PermissionError" in str(exc.value)
    assert key not in str(exc.value)
    assert key not in caplog.text
    captured = capsys.readouterr()
    assert key not in captured.out + captured.err


def test_available_on_default_fetch_window_is_ninety_days(conn, monkeypatch) -> None:
    fake = _FakeStripe()
    _patch_stripe(monkeypatch, fake)

    result = stripe_client.tax_summary(conn, year=2025, basis="available_on")

    assert fake.resources["balance_transactions"].calls[0]["created"] == {
        "gte": _ts("2024-10-03T00:00:00Z"), "lt": _ts("2026-04-01T00:00:00Z")
    }
    assert result["fetch_window"] == {
        "created_gte": _ts("2024-10-03T00:00:00Z"),
        "created_lt": _ts("2026-04-01T00:00:00Z"),
        "created_from": "2024-10-03T00:00:00+00:00",
        "created_to_exclusive": "2026-04-01T00:00:00+00:00",
        "lookback_days": 90,
        "tail_days": 90,
    }


def test_foreign_payout_is_unmatched_without_usd_pairing(conn, monkeypatch) -> None:
    payout = _payout(
        "po_foreign", 12_000, created="2025-12-31T12:00:00Z", arrival="2026-01-03T12:00:00Z"
    )
    payout["currency"] = "eur"
    _patch_stripe(monkeypatch, _FakeStripe(payouts=[[payout]]))
    legs_seen: list[list[dict]] = []
    real_link = transfer_pairs.link_transfer_candidates

    def capture(connection, legs, **kwargs):
        legs_seen.append(list(legs))
        return real_link(connection, legs, **kwargs)

    monkeypatch.setattr(stripe_client, "link_transfer_candidates", capture)

    result = stripe_client.tax_summary(conn, year=2025)

    assert legs_seen == [[]]
    assert result["payouts"][0]["currency"] == "eur"
    assert result["payouts"][0]["bank_leg"]["status"] == "unmatched"
    assert result["unmatched_payouts"] == [
        {"id": "po_foreign", "amount_cents": 12_000, "arrival_date": "2026-01-03"}
    ]
    assert result["year_end_tail"]["undelivered_net_cents"] == 0
    assert result["totals"]["net_cents"] == 0
