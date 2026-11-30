"""Subscription detection and rollup helpers."""

from __future__ import annotations

import re
import sqlite3
import uuid
from dataclasses import dataclass
from collections import Counter, defaultdict
from itertools import takewhile
from datetime import date, timedelta
from statistics import median

from .categorizer import normalize_description
from .commands.common import local_today
from .ledger_guard import LedgerRowChange

FREQ_TO_DAYS = {
    "weekly": 7,
    "biweekly": 14,
    "monthly": 30,
    "quarterly": 91,
    "yearly": 365,
}

SUBSCRIPTION_EXCLUDED_KEYWORDS: tuple[str, ...] = (
    "plan fee",
    "interest charge",
    "purchase interest",
    "total interest",
    "late fee",
    "annual fee",
    "finance charge",
    "minimum interest",
    "autopay",
    "auto pymt",
    "auto pmt",
    "pymt received",
    "payment received",
    "ach pmt",
    "scheduled transfer",
    "credit crd",
    "creditcard",
    "barclaycard",
    "credit card",
    "health & harmony",
    "juice generation",
    "players theat",
)

TRANSACTION_EXCLUDED_PATTERNS: tuple[str, ...] = (
    "plan fee",
)

# Vendor tokens too generic for metered subscription grouping
METERED_EXCLUDED_TOKENS: frozenset[str] = frozenset({
    "check", "payment", "transfer", "deposit", "withdrawal",
    "fee", "interest", "credit", "debit", "refund",
})

# Categories that are recurring spending patterns but never subscriptions.
# These pass variance filters (fixed fares, consistent grocery runs, rent) but
# are not fixed-price service subscriptions. This is an intentional
# precision-over-recall tradeoff: false positives are costlier than
# occasionally missing a real subscription that can be manually added.
# "Rent" also holds mortgage payments (categorizer maps LOAN_PAYMENTS_MORTGAGE_PAYMENT
# there); card and loan payments are is_payment rows or "Payments & Transfers".
SUBSCRIPTION_EXCLUDED_CATEGORIES: frozenset[str] = frozenset({
    "Payments & Transfers",
    "Rent",
    "Transportation",
    "Transit",
    "Groceries",
    "Dining",
    "Coffee",
    "Shopping",
    "Personal Expense",
})
STALENESS_THRESHOLDS = {
    "weekly": 21,
    "biweekly": 42,
    "monthly": 60,
    "quarterly": 120,
    "yearly": 400,
}
MIN_SUBSCRIPTION_INTERVAL_DAYS = 5

TOKEN_RE = re.compile(r"[a-z0-9]{3,}")
_ADJACENT_FREQUENCIES: set[frozenset[str]] = {
    frozenset({"weekly", "biweekly"}),
    frozenset({"biweekly", "monthly"}),
}
_KNOWN_STATES_RE = (
    r"(?:al|ak|az|ar|ca|ct|de|fl|ga|hi|id|il|in|ia|ks|ky|la|me|md|ma|mi|mn|"
    r"ms|mo|mt|ne|nv|nh|nj|nm|ny|nc|nd|oh|ok|or|pa|ri|sc|sd|tn|tx|ut|vt|va|"
    r"wa|wv|wi|wy|dc|ab|bc|mb|nb|nl|ns|nt|nu|on|pe|qc|sk|yt)"
)


@dataclass
class RecurringPattern:
    vendor_name: str
    account_id: str | None
    frequency: str
    median_amount_cents: int
    amount_variance: float
    category_id: str | None
    use_type: str | None
    next_expected: str
    transaction_ids: list[str]
    occurrence_count: int
    # Share of gaps between consecutive billing dates within CADENCE_TOLERANCE of the period:
    # 1.0 is one billing date every period on schedule; habitual shopping scatters well below it.
    cadence_regularity: float = 0.0


CADENCE_TOLERANCE = 0.25
MIN_SUBSCRIPTION_CADENCE_REGULARITY = 0.75


def _cadence_regularity(dates: list[date], frequency: str) -> float:
    billing_dates = sorted(set(dates))
    gaps = [(later - earlier).days for earlier, later in zip(billing_dates, billing_dates[1:])]
    if not gaps:
        return 0.0
    period = FREQ_TO_DAYS[frequency]
    return sum(abs(gap - period) <= period * CADENCE_TOLERANCE for gap in gaps) / len(gaps)


@dataclass
class _ClusterGroup:
    description: str
    clustering_description: str
    account_id: str | None
    transactions: list[sqlite3.Row]
    dominant_category_id: str | None
    inferred_frequency: str | None
    # Computed once per group; the merge predicates compare them pairwise.
    median_amount: float = 0.0
    first_token: str | None = None
    tokens: frozenset[str] = frozenset()


def _normalize_for_clustering(description: str) -> str:
    """Aggressive normalization used only by clustering merge predicates."""
    base = normalize_description(description)
    text = base
    text = re.sub(r"https?://|www\.", "", text)
    text = re.sub(r"\.(com|org|net|io|co)\b", "", text)
    text = re.sub(r"[,.*\/]+", " ", text)
    text = re.sub(r"\b\d{3}[- ]?\d{3}[- ]?\d{4}\b", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    # Trim trailing city/state noise while protecting short suffixes like "tv"/"ai".
    text = re.sub(r"\s+\w+\s+\w+\s+" + _KNOWN_STATES_RE + r"(?:\s+usa?)?\s*$", "", text)
    text = re.sub(r"\s+\w{5,}\s+" + _KNOWN_STATES_RE + r"(?:\s+usa?)?\s*$", "", text)
    text = re.sub(r"\s+" + _KNOWN_STATES_RE + r"(?:\s+usa?)?\s*$", "", text)
    text = text.strip()
    return text or base


def _infer_frequency(interval_days: float) -> str | None:
    best = min(FREQ_TO_DAYS.items(), key=lambda item: abs(item[1] - interval_days))
    if abs(best[1] - interval_days) > 8:
        return None
    return best[0]


def _monthly_equivalent(amount_cents: int, frequency: str) -> int:
    if frequency == "weekly":
        return int(round(amount_cents * 52 / 12))
    if frequency == "biweekly":
        return int(round(amount_cents * 26 / 12))
    if frequency == "monthly":
        return amount_cents
    if frequency == "quarterly":
        return int(round(amount_cents / 3))
    if frequency == "yearly":
        return int(round(amount_cents / 12))
    return amount_cents


def _dominant_non_null(values: list[str | None]) -> str | None:
    non_null = [value for value in values if value]
    if not non_null:
        return None
    return Counter(non_null).most_common(1)[0][0]


def _infer_frequency_from_transactions(txns: list[sqlite3.Row]) -> str | None:
    if len(txns) < 2:
        return None
    dates = sorted(date.fromisoformat(str(txn["date"])) for txn in txns)
    intervals = [(dates[i] - dates[i - 1]).days for i in range(1, len(dates)) if (dates[i] - dates[i - 1]).days > 0]
    intervals = [interval for interval in intervals if interval >= MIN_SUBSCRIPTION_INTERVAL_DAYS]
    if not intervals:
        return None
    return _infer_frequency(float(median(intervals)))


def _build_cluster_group(description: str, account_id: str | None, txns: list[sqlite3.Row]) -> _ClusterGroup:
    sorted_txns = sorted(txns, key=lambda txn: str(txn["date"]))
    clustering_description = _normalize_for_clustering(description)
    return _ClusterGroup(
        description=description,
        clustering_description=clustering_description,
        account_id=account_id,
        transactions=sorted_txns,
        dominant_category_id=_dominant_non_null([txn["category_id"] for txn in sorted_txns]),
        inferred_frequency=_infer_frequency_from_transactions(sorted_txns),
        median_amount=float(median(abs(int(txn["amount_cents"])) for txn in sorted_txns)) if sorted_txns else 0.0,
        first_token=_first_significant_token(clustering_description),
        tokens=frozenset(TOKEN_RE.findall(clustering_description)),
    )


def _jaccard_similarity(desc_a: str, desc_b: str) -> float:
    return _token_jaccard(frozenset(TOKEN_RE.findall(desc_a)), frozenset(TOKEN_RE.findall(desc_b)))


def _token_jaccard(tokens_a: frozenset[str], tokens_b: frozenset[str]) -> float:
    if not tokens_a or not tokens_b:
        return 0.0
    return len(tokens_a & tokens_b) / len(tokens_a | tokens_b)


def _first_significant_token(description: str) -> str | None:
    match = TOKEN_RE.search(description)
    if not match:
        return None
    token = match.group(0)
    return token if len(token) >= 3 else None


def _can_merge_groups(group_a: _ClusterGroup, group_b: _ClusterGroup) -> bool:
    category_a = group_a.dominant_category_id
    category_b = group_b.dominant_category_id
    return bool(category_a and category_b and category_a == category_b)


def _canonical_pair(description_a: str, description_b: str) -> tuple[str, str]:
    if (len(description_a), description_a) <= (len(description_b), description_b):
        return description_a, description_b
    return description_b, description_a


def _prefix_merge_match(group_a: _ClusterGroup, group_b: _ClusterGroup) -> bool:
    shorter, longer = _canonical_pair(group_a.clustering_description, group_b.clustering_description)
    return len(shorter) >= 6 and longer.startswith(shorter)


def _token_merge_match(group_a: _ClusterGroup, group_b: _ClusterGroup) -> bool:
    return _token_jaccard(group_a.tokens, group_b.tokens) >= 0.6


def _high_jaccard_merge_match(group_a: _ClusterGroup, group_b: _ClusterGroup) -> bool:
    return _token_jaccard(group_a.tokens, group_b.tokens) >= 0.8


def _first_token_merge_match(group_a: _ClusterGroup, group_b: _ClusterGroup) -> bool:
    token_a = group_a.first_token
    token_b = group_b.first_token
    if not token_a or not token_b or token_a != token_b:
        return False
    if not group_a.inferred_frequency and not group_b.inferred_frequency:
        return False

    med_a = group_a.median_amount
    med_b = group_b.median_amount
    if med_a <= 0 or med_b <= 0:
        return False
    ratio = max(med_a, med_b) / min(med_a, med_b)

    if group_a.inferred_frequency and group_b.inferred_frequency:
        if group_a.inferred_frequency != group_b.inferred_frequency:
            if frozenset({group_a.inferred_frequency, group_b.inferred_frequency}) not in _ADJACENT_FREQUENCIES:
                return False
            return ratio <= 1.5

    return ratio <= 2.0


def _merge_pass(
    account_id: str | None,
    groups: dict[str, _ClusterGroup],
    predicate,
    merge_gate=None,
) -> dict[str, _ClusterGroup]:
    """Repeatedly merge the first matching pair, in (length, description) order, into the earlier one.

    Same merges as rescanning every pair after each merge, without the rescan: all pairs among
    rows before the current one are known not to match, so a merge only re-checks pairs that
    involve the group it changed (the rows before it, then its own row). That keeps a pass at
    O(groups^2 + merges * groups) instead of O(merges * groups^2).
    """
    if merge_gate is None:
        merge_gate = _can_merge_groups
    merged = dict(groups)
    order = sorted(merged.keys(), key=lambda value: (len(value), value))
    alive = [True] * len(order)

    def matches(i: int, j: int) -> bool:
        group_a, group_b = merged[order[i]], merged[order[j]]
        # Both are pure; the predicates are the cheaper and more selective test, so they go first.
        return predicate(group_a, group_b) and merge_gate(group_a, group_b)

    def merge(i: int, j: int) -> None:
        # order is (len, value)-sorted, so order[i] is the canonical (_canonical_pair) description.
        canonical, source = merged[order[i]], merged[order[j]]
        merged[order[i]] = _build_cluster_group(order[i], account_id, canonical.transactions + source.transactions)
        del merged[order[j]]
        alive[j] = False

    row = 0
    # Rows below this index have been scanned clean against the current groups, except the row
    # being rescanned; after an upward merge the scan rescans the changed row, then jumps back here.
    resume = 0
    while row < len(order):
        if not alive[row]:
            row += 1
            continue
        match = next((j for j in range(row + 1, len(order)) if alive[j] and matches(row, j)), None)
        if match is None:
            row = max(row + 1, resume)
            continue
        merge(row, match)
        current = row
        # The changed group may now match a row before it: merge into the first such row, repeatedly.
        while True:
            earlier = next((x for x in range(current) if alive[x] and matches(x, current)), None)
            if earlier is None:
                break
            merge(earlier, current)
            current = earlier
        if current < row:
            # order[row] was merged away; rows between current and row only lost partners, so
            # once the changed row scans clean the scan resumes after row.
            resume = max(resume, row + 1)
            row = current
    return merged


def _can_merge_groups_relaxed(group_a: _ClusterGroup, group_b: _ClusterGroup) -> bool:
    """Allow different categories when amounts are still highly similar.

    Same vendor on different import sources often gets different categories
    (e.g., Spotify → Entertainment from Plaid, Personal Expense from CSV).
    But "Amazon" (shopping $27) vs "Amazon Prime Video" ($1.88) are different services.
    """
    # Same category → always OK
    if (group_a.dominant_category_id and group_b.dominant_category_id
            and group_a.dominant_category_id == group_b.dominant_category_id):
        return True
    # Different/null categories → check amount similarity (within 50% of each other)
    med_a = group_a.median_amount
    med_b = group_b.median_amount
    if med_a <= 0 or med_b <= 0:
        return False
    ratio = max(med_a, med_b) / min(med_a, med_b)
    return ratio <= 1.5


def _cluster_vendor_groups(
    groups: dict[tuple[str, str | None], list[sqlite3.Row]],
) -> dict[tuple[str, str | None], list[sqlite3.Row]]:
    grouped_by_account: dict[str | None, dict[str, _ClusterGroup]] = defaultdict(dict)
    for (description, account_id), txns in groups.items():
        grouped_by_account[account_id][description] = _build_cluster_group(description, account_id, txns)

    clustered: dict[tuple[str, str | None], list[sqlite3.Row]] = {}
    for account_id, account_groups in grouped_by_account.items():
        # Prefix pass: high confidence, relax category gate (same vendor, different categorization)
        merged = _merge_pass(account_id, account_groups, _prefix_merge_match, _can_merge_groups_relaxed)
        # Token pass: lower confidence, keep strict category gate.
        merged = _merge_pass(account_id, merged, _token_merge_match)
        # High Jaccard pass: allow cross-category matches only when similarity is very high.
        merged = _merge_pass(account_id, merged, _high_jaccard_merge_match, _can_merge_groups_relaxed)
        # First-token pass: relax category gate but enforce frequency/amount constraints.
        merged = _merge_pass(account_id, merged, _first_token_merge_match, _can_merge_groups_relaxed)
        for description, group in merged.items():
            clustered[(description, account_id)] = group.transactions
    return clustered


def _is_excluded_subscription_keyword(vendor_name: str) -> bool:
    lowered = vendor_name.lower()
    return any(keyword in lowered for keyword in SUBSCRIPTION_EXCLUDED_KEYWORDS)


def detect_recurring_patterns(conn: sqlite3.Connection) -> list[RecurringPattern]:
    """Recurring expense patterns in the active ledger; reads only (marking is `subs detect --commit`)."""
    rows = conn.execute(
        """
        SELECT id, account_id, date, description, amount_cents, category_id, use_type
          FROM transactions
         WHERE is_active = 1
           AND amount_cents < 0
           AND is_payment = 0
        ORDER BY date ASC
        """
    ).fetchall()

    groups: dict[tuple[str, str | None], list[sqlite3.Row]] = defaultdict(list)
    for row in rows:
        normalized = normalize_description(row["description"])
        if not normalized:
            continue
        lowered = normalized.lower()
        if any(pattern in lowered for pattern in TRANSACTION_EXCLUDED_PATTERNS):
            continue
        acct = row["account_id"]
        groups[(normalized, acct)].append(row)

    clustered_groups = _cluster_vendor_groups(groups)
    patterns: list[RecurringPattern] = []

    for (pattern, account_id), txns in clustered_groups.items():
        if len(txns) < 2:
            continue

        dates = [date.fromisoformat(str(t["date"])) for t in txns]
        intervals = [(dates[i] - dates[i - 1]).days for i in range(1, len(dates)) if (dates[i] - dates[i - 1]).days > 0]
        intervals = [interval for interval in intervals if interval >= MIN_SUBSCRIPTION_INTERVAL_DAYS]
        if not intervals:
            continue

        median_interval = float(median(intervals))
        frequency = _infer_frequency(median_interval)
        if not frequency:
            continue

        amounts = [abs(int(t["amount_cents"])) for t in txns]
        med_amount = float(median(amounts))
        if med_amount <= 0:
            continue

        mad = float(median(abs(amount - med_amount) for amount in amounts)) / med_amount
        if mad > 0.50:
            continue

        last_date = max(dates)
        next_expected = (last_date + timedelta(days=FREQ_TO_DAYS[frequency])).isoformat()

        category_id = _dominant_non_null([t["category_id"] for t in txns])
        use_type = _dominant_non_null([t["use_type"] for t in txns])

        transaction_ids = [str(t["id"]) for t in txns]
        patterns.append(
            RecurringPattern(
                vendor_name=pattern.title()[:80],
                account_id=account_id,
                frequency=frequency,
                median_amount_cents=int(round(med_amount)),
                amount_variance=mad,
                category_id=category_id,
                use_type=use_type,
                next_expected=next_expected,
                transaction_ids=transaction_ids,
                occurrence_count=len(txns),
                cadence_regularity=_cadence_regularity(dates, frequency),
            )
        )

    patterns.sort(key=lambda item: (item.vendor_name.lower(), item.account_id or "", item.frequency))
    return patterns


def _build_category_name_map(conn: sqlite3.Connection) -> dict[str, str]:
    """Return {category_id: category_name} for all categories."""
    rows = conn.execute("SELECT id, name FROM categories").fetchall()
    return {row["id"]: row["name"] for row in rows}


def _is_essential_category(category_name: str, essential_categories: frozenset[str]) -> bool:
    normalized = (category_name or "").strip()
    return any(normalized.casefold() == category.casefold() for category in essential_categories)


def _add_history_amount(
    *,
    month: str,
    amount_cents: int,
    category_name: str,
    totals: dict[str, int],
    essentials: dict[str, int],
    discretionaries: dict[str, int],
    essential_categories: frozenset[str],
) -> None:
    if month not in totals:
        return
    totals[month] += int(amount_cents)
    if _is_essential_category(category_name, essential_categories):
        essentials[month] += int(amount_cents)
    else:
        discretionaries[month] += int(amount_cents)


def _add_months(start: date, months: int) -> date:
    current = start.replace(day=1)
    for _ in range(max(0, int(months))):
        if current.month == 12:
            current = current.replace(year=current.year + 1, month=1)
        else:
            current = current.replace(month=current.month + 1)
    return current


def _subscription_fingerprint(
    *,
    vendor_name: str,
    frequency: str,
    amount_cents: int,
    account_id: str | None,
    sub_type: str | None,
) -> tuple[str, str, str | None, int, bool] | None:
    normalized = normalize_description(vendor_name)
    token = _first_significant_token(normalized)
    if not token:
        return None
    monthly_cents = _monthly_equivalent(abs(int(amount_cents)), frequency)
    return normalized, token, account_id, monthly_cents, sub_type == "metered"


def _vendor_fingerprint_matches(left_normalized: str, right_normalized: str) -> bool:
    if not left_normalized or not right_normalized:
        return False
    if left_normalized == right_normalized:
        return True
    shorter, longer = _canonical_pair(left_normalized, right_normalized)
    if len(shorter) >= 6 and longer.startswith(shorter):
        return True
    return _jaccard_similarity(left_normalized, right_normalized) >= 0.8


def _account_fingerprint_matches(left: str | None, right: str | None) -> bool:
    return left is None or right is None or left == right


def _amount_fingerprint_matches(left_cents: int, right_cents: int) -> bool:
    if left_cents <= 0 or right_cents <= 0:
        return left_cents == right_cents
    tolerance_cents = max(500, int(round(min(left_cents, right_cents) * 0.15)))
    return abs(left_cents - right_cents) <= tolerance_cents


def _same_subscription(
    left: tuple[str, str, str | None, int, bool] | None,
    right: tuple[str, str, str | None, int, bool] | None,
) -> bool:
    """The one identity rule for subscriptions, however each was created (detected or manual).

    Same vendor (shared first token and a close normalized name; two metered subscriptions, each
    the group of one account's charges under that first token, need only the token, so a metered
    row keeps its identity when its display name changes), compatible account (an unknown
    account, as on manual rows, matches any), and monthly-equivalent amount within the band of
    `_amount_fingerprint_matches` (so cadence and amount are compared together).
    """
    if left is None or right is None:
        return False
    left_normalized, left_token, left_account_id, left_monthly_cents, left_metered = left
    right_normalized, right_token, right_account_id, right_monthly_cents, right_metered = right
    return (
        left_token == right_token
        and ((left_metered and right_metered) or _vendor_fingerprint_matches(left_normalized, right_normalized))
        and _account_fingerprint_matches(left_account_id, right_account_id)
        and _amount_fingerprint_matches(left_monthly_cents, right_monthly_cents)
    )


def _detect_metered_subscriptions(
    conn: sqlite3.Connection,
    fixed_vendor_names: set[str],
) -> list[RecurringPattern]:
    cat_names = _build_category_name_map(conn)
    fixed_vendor_tokens = {
        token
        for token in (
            _first_significant_token(normalize_description(vendor_name))
            for vendor_name in fixed_vendor_names
        )
        if token
    }

    rows = conn.execute(
        """
        SELECT id, account_id, date, description, amount_cents, category_id, use_type
          FROM transactions
         WHERE is_active = 1
           AND amount_cents < 0
           AND is_payment = 0
        ORDER BY date ASC
        """
    ).fetchall()

    groups: dict[tuple[str, str | None], list[sqlite3.Row]] = defaultdict(list)
    for row in rows:
        normalized = normalize_description(row["description"])
        if not normalized:
            continue
        lowered = normalized.lower()
        if any(pattern in lowered for pattern in TRANSACTION_EXCLUDED_PATTERNS):
            continue
        if _is_excluded_subscription_keyword(normalized):
            continue

        token = _first_significant_token(normalized)
        if not token or len(token) < 4 or token in fixed_vendor_tokens or token in METERED_EXCLUDED_TOKENS:
            continue

        if _is_excluded_subscription_keyword(token):
            continue

        category_name = cat_names.get(row["category_id"], "")
        if category_name in SUBSCRIPTION_EXCLUDED_CATEGORIES:
            continue

        groups[(token, row["account_id"])].append(row)

    metered_patterns: list[RecurringPattern] = []
    for (token, account_id), txns in groups.items():
        monthly_totals: dict[str, int] = defaultdict(int)
        for txn in txns:
            month = str(txn["date"])[:7]
            monthly_totals[month] += abs(int(txn["amount_cents"]))

        if len(monthly_totals) < 3:
            continue

        monthly_amounts = list(monthly_totals.values())
        median_monthly = float(median(monthly_amounts))
        if median_monthly <= 0:
            continue

        mad = float(median(abs(amount - median_monthly) for amount in monthly_amounts)) / median_monthly
        if mad > 0.50:
            continue
        dates = [date.fromisoformat(str(txn["date"])) for txn in txns]
        # A metered bill arrives on one billing date a month (possibly several line items that day);
        # a place the user shops at roughly monthly does not.
        if _cadence_regularity(dates, "monthly") < MIN_SUBSCRIPTION_CADENCE_REGULARITY:
            continue

        # Named by the words every charge's description carries from the group's token on ('City Power Co' for a
        # utility; 'Openai' for 'OPENAI *SEATS' and 'OPENAI *USAGE'); the token alone ('City') names no vendor.
        tails = [name[name.index(token):].split() for name in (normalize_description(txn["description"]) for txn in txns)]
        shared = [words[0] for words in takewhile(lambda words: len(set(words)) == 1, zip(*tails))]
        vendor_name = " ".join(shared).title()[:80]
        if _is_excluded_subscription_keyword(vendor_name):
            continue

        next_expected = (max(dates) + timedelta(days=FREQ_TO_DAYS["monthly"])).isoformat()
        metered_patterns.append(
            RecurringPattern(
                vendor_name=vendor_name,
                account_id=account_id,
                frequency="monthly",
                median_amount_cents=int(round(median_monthly)),
                amount_variance=mad,
                category_id=_dominant_non_null([txn["category_id"] for txn in txns]),
                use_type=_dominant_non_null([txn["use_type"] for txn in txns]),
                next_expected=next_expected,
                transaction_ids=[str(txn["id"]) for txn in txns],
                occurrence_count=len(monthly_totals),
                cadence_regularity=_cadence_regularity(dates, "monthly"),
            )
        )

    metered_patterns.sort(key=lambda item: (item.vendor_name.lower(), item.account_id or "", item.frequency))
    return metered_patterns


def _has_recent_charge(conn: sqlite3.Connection, row: dict[str, object], today: date) -> bool:
    """Whether a detected subscription still has a charge inside its frequency's staleness window."""
    token = _first_significant_token(normalize_description(str(row["vendor_name"] or "")))
    if not token:
        return True
    frequency = str(row["frequency"] or "monthly")
    staleness_days = STALENESS_THRESHOLDS.get(frequency, STALENESS_THRESHOLDS["monthly"])
    cutoff = (today - timedelta(days=staleness_days)).isoformat()
    # PLAN FEE transactions must not keep a stale subscription looking fresh.
    exclusion_clauses = " ".join(
        f"AND lower(description) NOT LIKE '%{pat}%'"
        for pat in TRANSACTION_EXCLUDED_PATTERNS
    )
    account_clause = "AND account_id = ?" if row["account_id"] else ""
    params: tuple[object, ...] = (
        (row["account_id"], cutoff, f"%{token}%") if row["account_id"] else (cutoff, f"%{token}%")
    )
    return conn.execute(
        f"""
        SELECT 1
          FROM transactions
         WHERE is_active = 1
           AND amount_cents < 0
           AND is_payment = 0
           {account_clause}
           AND date >= ?
           AND lower(description) LIKE ?
           {exclusion_clauses}
         LIMIT 1
        """,
        params,
    ).fetchone() is not None


def is_fixed_subscription_candidate(pattern: RecurringPattern, category_name: str) -> bool:
    """Whether a recurring pattern is a fixed-price subscription.

    The subscription rule, narrower than the recurring-pattern rule behind ``transactions.is_recurring``
    (any repeating charge, which interventions read to set expected spend aside): at least three
    charges at a stable amount (median absolute deviation <= 15%), billed on schedule (one billing
    date per period: ``MIN_SUBSCRIPTION_CADENCE_REGULARITY`` of the gaps within ``CADENCE_TOLERANCE``
    of the period), from a payee that is not a fee, transfer, rent or habitual-spending category.
    """
    return (
        pattern.occurrence_count >= MIN_SUBSCRIPTION_CHARGES.get(pattern.frequency, 3)
        and pattern.amount_variance <= (0.02 if pattern.occurrence_count < 3 else 0.15)
        and pattern.cadence_regularity >= MIN_SUBSCRIPTION_CADENCE_REGULARITY
        and not _is_excluded_subscription_keyword(pattern.vendor_name)
        and category_name not in SUBSCRIPTION_EXCLUDED_CATEGORIES
    )


# Charges needed before a fixed-price pattern counts: a quarterly or yearly bill repeats so rarely
# that two charges on schedule at (near) the same amount are the evidence; two monthly charges a
# month apart are as likely two visits, so monthly and faster cadences wait for a third.
MIN_SUBSCRIPTION_CHARGES = {"quarterly": 2, "yearly": 2}


def _subscription_candidate_patterns(
    conn: sqlite3.Connection,
) -> tuple[list[tuple[RecurringPattern, str]], list[RecurringPattern]]:
    recurring_patterns = detect_recurring_patterns(conn)
    cat_names = _build_category_name_map(conn)
    fixed_patterns = [
        pattern
        for pattern in recurring_patterns
        if is_fixed_subscription_candidate(pattern, cat_names.get(pattern.category_id, ""))
    ]
    deduped_patterns: list[RecurringPattern] = []
    seen_keys: dict[tuple[str, str, int], int] = {}
    for pattern in fixed_patterns:
        amount_band = int(round(abs(pattern.median_amount_cents) / 500.0) * 500)
        key = (pattern.vendor_name.lower(), pattern.frequency, amount_band)
        existing_index = seen_keys.get(key)
        if existing_index is None:
            seen_keys[key] = len(deduped_patterns)
            deduped_patterns.append(pattern)
            continue
        if pattern.occurrence_count > deduped_patterns[existing_index].occurrence_count:
            deduped_patterns[existing_index] = pattern
    fixed_patterns = deduped_patterns

    fixed_vendor_names = {pattern.vendor_name for pattern in fixed_patterns}
    metered_patterns = _detect_metered_subscriptions(conn, fixed_vendor_names)
    subscription_patterns: list[tuple[RecurringPattern, str]] = (
        [(pattern, "fixed") for pattern in fixed_patterns]
        + [(pattern, "metered") for pattern in metered_patterns]
    )
    return subscription_patterns, recurring_patterns


def _subscription_insert_id(pattern: RecurringPattern, sub_type: str) -> str:
    """Stable id, so a preview and its ``--commit`` plan the same rows (same plan hash)."""
    key = f"{pattern.vendor_name}|{pattern.frequency}|{pattern.account_id}|{pattern.median_amount_cents}|{sub_type}"
    return uuid.uuid5(uuid.NAMESPACE_URL, f"finance_cli:subscription:{key}").hex


def plan_subscription_detection(
    conn: sqlite3.Connection,
) -> tuple[list[LedgerRowChange], list[tuple[int, str]], dict[str, int]]:
    """Plan what ``subs detect`` writes; reads only. A re-plan after its commit is empty.

    Each detected pattern is matched to an existing row by `_same_subscription`, active manual
    rows first: a manual row already records the subscription and is left as the user wrote it;
    a detected row is refreshed. Active detected rows no pattern matched, and detected rows
    with no charge inside their staleness window, are deactivated. Returns those subscription
    rows (one undoable ledger batch), the ``(is_recurring, transaction id)`` refresh for every
    active expense row whose membership in a recurring pattern changed, and the counts.
    """
    subscription_patterns, recurring_patterns = _subscription_candidate_patterns(conn)
    today = local_today()

    existing_rows = [
        dict(row)
        for row in conn.execute(
            """
            SELECT id, vendor_name, amount_cents, frequency, account_id, category_id, next_expected,
                   use_type, sub_type, is_active, is_auto_detected
              FROM subscriptions
             WHERE is_auto_detected = 1 OR is_active = 1
             ORDER BY is_auto_detected ASC, is_active DESC, id ASC
            """
        ).fetchall()
    ]
    for row in existing_rows:
        row["fingerprint"] = _subscription_fingerprint(
            vendor_name=str(row["vendor_name"] or ""),
            frequency=str(row["frequency"] or "monthly"),
            amount_cents=int(row["amount_cents"] or 0),
            account_id=row["account_id"],
            sub_type=row["sub_type"],
        )

    counts = {
        "inserted": 0, "updated": 0, "matched_manual": 0, "deactivated": 0,
        "metered_inserted": 0, "metered_updated": 0,
    }
    matched_ids: set[str] = set()
    # id -> (current row or None for an insert, planned values)
    planned: dict[str, tuple[dict[str, object] | None, dict[str, object]]] = {}

    for pattern, sub_type in subscription_patterns:
        fingerprint = _subscription_fingerprint(
            vendor_name=pattern.vendor_name,
            frequency=pattern.frequency,
            amount_cents=pattern.median_amount_cents,
            account_id=pattern.account_id,
            sub_type=sub_type,
        )
        existing = next(
            (row for row in existing_rows if _same_subscription(row["fingerprint"], fingerprint)),
            None,
        )
        if existing is not None and str(existing["id"]) in matched_ids:
            continue
        refreshed: dict[str, object] = {
            "amount_cents": pattern.median_amount_cents,
            "frequency": pattern.frequency,
            "category_id": pattern.category_id,
            "next_expected": pattern.next_expected,
            "use_type": pattern.use_type,
            "sub_type": sub_type,
            "is_active": 1,
        }
        if existing is not None and not int(existing["is_auto_detected"]):
            matched_ids.add(str(existing["id"]))
            counts["matched_manual"] += 1
        elif existing is not None:
            matched_ids.add(str(existing["id"]))
            # A detected row carries the detector's current name for its pattern (a metered row first named by
            # its first token alone is renamed here, not duplicated).
            planned[str(existing["id"])] = (existing, {"vendor_name": pattern.vendor_name, **refreshed})
            counts["updated"] += 1
            counts["metered_updated"] += sub_type == "metered"
        else:
            new_id = _subscription_insert_id(pattern, sub_type)
            planned[new_id] = (
                None,
                {
                    "vendor_name": pattern.vendor_name,
                    "account_id": pattern.account_id,
                    "is_auto_detected": 1,
                    **refreshed,
                },
            )
            existing_rows.append({"id": new_id, "is_auto_detected": 1, "fingerprint": fingerprint})
            matched_ids.add(new_id)
            counts["inserted"] += 1
            counts["metered_inserted"] += sub_type == "metered"

    for row in existing_rows:
        if int(row["is_auto_detected"]) and int(row.get("is_active") or 0) and str(row["id"]) not in matched_ids:
            planned[str(row["id"])] = (row, {"is_active": 0})
            counts["deactivated"] += 1
    for row_id, (current, values) in planned.items():
        if values["is_active"] and not _has_recent_charge(conn, current or values, today):
            values["is_active"] = 0
            counts["deactivated"] += 1

    rows: list[LedgerRowChange] = []
    for row_id, (current, values) in planned.items():
        if current is None:
            rows.append(LedgerRowChange("subscriptions", row_id, None, values))
            continue
        changed = {column: value for column, value in values.items() if current[column] != value}
        if changed:
            rows.append(
                LedgerRowChange("subscriptions", row_id, {column: current[column] for column in changed}, changed)
            )
    recurring_ids = {txn_id for pattern in recurring_patterns for txn_id in pattern.transaction_ids}
    flag_changes = [
        (int(str(txn["id"]) in recurring_ids), str(txn["id"]))
        for txn in conn.execute(
            """
            SELECT id, is_recurring
              FROM transactions
             WHERE is_active = 1
               AND amount_cents < 0
               AND is_payment = 0
             ORDER BY id
            """
        ).fetchall()
        if int(txn["is_recurring"] or 0) != int(str(txn["id"]) in recurring_ids)
    ]

    report = {
        # What a commit writes, named by ``ledger_guard.write_counts`` (``would_*`` on a preview).
        "counts": {
            "inserted": counts["inserted"],
            "updated": counts["updated"],
            "deactivated": counts["deactivated"],
            "metered_inserted": counts["metered_inserted"],
            "metered_updated": counts["metered_updated"],
            "subscription_rows_changed": len(rows),
            "recurring_flags_changed": len(flag_changes),
        },
        "matched_manual": counts["matched_manual"],
        "detected": counts["inserted"] + counts["updated"] + counts["matched_manual"],
        "metered_detected": counts["metered_inserted"] + counts["metered_updated"],
        "recurring_patterns": len(recurring_patterns),
        "recurring_txns": len(recurring_ids),
        **_outcome_after(conn, rows),
    }
    return rows, flag_changes, report


def _outcome_after(conn: sqlite3.Connection, rows: list[LedgerRowChange]) -> dict[str, object]:
    """The active subscriptions once ``rows`` are applied: count, monthly burn, largest five."""
    subscriptions = {
        str(row["id"]): dict(row)
        for row in conn.execute("SELECT id, vendor_name, amount_cents, frequency, is_active FROM subscriptions")
    }
    for change in rows:
        subscriptions.setdefault(str(change.row_pk), {}).update(change.new or {})
    active = [
        {
            "vendor_name": str(sub["vendor_name"]),
            "monthly_cents": _monthly_equivalent(abs(int(sub["amount_cents"] or 0)), str(sub["frequency"] or "monthly")),
        }
        for sub in subscriptions.values()
        if int(sub.get("is_active") or 0)
    ]
    active.sort(key=lambda item: (-item["monthly_cents"], item["vendor_name"]))
    return {
        "active_after": len(active),
        "monthly_burn_after_cents": sum(item["monthly_cents"] for item in active),
        "top_after": active[:5],
    }


def apply_recurring_flags(conn: sqlite3.Connection, flag_changes: list[tuple[int, str]]) -> None:
    """Write the ``transactions.is_recurring`` refresh that `plan_subscription_detection` computed.

    The flag is a cache of detection over the transactions themselves, so it is not a ledger-batch
    row: undoing a ``subs detect`` batch restores the subscription rows, and the flags it refreshed
    stay right because they follow from the unchanged transactions. It is written right after that
    batch commits; if this write fails, the cache stays as it was until the next commit refreshes it.
    """
    conn.executemany("UPDATE transactions SET is_recurring = ? WHERE id = ?", flag_changes)
    conn.commit()


def _month_keys(months: int, *, as_of: date) -> list[str]:
    months = max(1, int(months))
    anchor = as_of.replace(day=1)
    keys: list[str] = []
    for offset in range(months - 1, -1, -1):
        current = anchor
        for _ in range(offset):
            current = (current - timedelta(days=1)).replace(day=1)
        keys.append(current.strftime("%Y-%m"))
    return keys


def _empty_history(month_keys: list[str]) -> dict[str, object]:
    zero_months = {month: 0 for month in month_keys}
    return {
        "months": month_keys,
        "totals_cents": zero_months,
        "essential_cents": zero_months.copy(),
        "discretionary_cents": zero_months.copy(),
        "transaction_count": 0,
    }


def _add_manual_subscription_history(
    conn: sqlite3.Connection,
    *,
    month_keys: list[str],
    totals: dict[str, int],
    essentials: dict[str, int],
    discretionaries: dict[str, int],
    essential_categories: frozenset[str],
    detected_fingerprints: set[tuple[str, str, str | None, int, bool]] | None = None,
) -> int:
    rows = conn.execute(
        """
        SELECT s.vendor_name,
               s.amount_cents,
               s.frequency,
               s.account_id,
               s.sub_type,
               COALESCE(c.name, '') AS category_name
          FROM subscriptions s
          LEFT JOIN categories c ON c.id = s.category_id
         WHERE s.is_active = 1
           AND s.is_auto_detected = 0
        """
    ).fetchall()
    added_count = 0
    detected_fingerprints = detected_fingerprints or set()
    for row in rows:
        monthly_cents = _monthly_equivalent(
            abs(int(row["amount_cents"] or 0)),
            str(row["frequency"] or "monthly"),
        )
        manual_fingerprint = _subscription_fingerprint(
            vendor_name=str(row["vendor_name"] or ""),
            frequency=str(row["frequency"] or "monthly"),
            amount_cents=abs(int(row["amount_cents"] or 0)),
            account_id=None if row["account_id"] is None else str(row["account_id"]),
            sub_type=row["sub_type"],
        )
        if any(_same_subscription(manual_fingerprint, detected) for detected in detected_fingerprints):
            continue
        for month in month_keys:
            _add_history_amount(
                month=month,
                amount_cents=monthly_cents,
                category_name=str(row["category_name"] or ""),
                totals=totals,
                essentials=essentials,
                discretionaries=discretionaries,
                essential_categories=essential_categories,
            )
        added_count += 1
    return added_count


def subscription_spend_history(
    conn: sqlite3.Connection,
    *,
    months: int = 6,
    as_of: date | None = None,
    essential_categories: frozenset[str] = frozenset(),
) -> dict[str, object]:
    """Month-by-month subscription commitment from eligible recurring charges.

    The stored ``subscriptions`` table is point-in-time, so drift detection must
    read historical transactions. This helper reuses the subscription detector's
    fixed and metered eligibility rules, normalizes non-monthly commitments to a
    monthly equivalent, and keeps the read side effect-free.
    """
    resolved_as_of = as_of or local_today()
    month_keys = _month_keys(months, as_of=resolved_as_of)
    if not month_keys:
        return _empty_history(month_keys)

    subscription_patterns, _recurring_patterns = _subscription_candidate_patterns(conn)
    transaction_ids = sorted(
        {
            txn_id
            for pattern, _sub_type in subscription_patterns
            for txn_id in pattern.transaction_ids
        }
    )
    detected_fingerprints = {
        fingerprint
        for fingerprint in (
            _subscription_fingerprint(
                vendor_name=pattern.vendor_name,
                frequency=pattern.frequency,
                amount_cents=pattern.median_amount_cents,
                account_id=pattern.account_id,
                sub_type=sub_type,
            )
            for pattern, sub_type in subscription_patterns
        )
        if fingerprint is not None
    }
    if not transaction_ids:
        history = _empty_history(month_keys)
        manual_count = _add_manual_subscription_history(
            conn,
            month_keys=month_keys,
            totals=history["totals_cents"],
            essentials=history["essential_cents"],
            discretionaries=history["discretionary_cents"],
            essential_categories=essential_categories,
            detected_fingerprints=detected_fingerprints,
        )
        history["manual_subscription_count"] = manual_count
        return history

    totals = {month: 0 for month in month_keys}
    essentials = {month: 0 for month in month_keys}
    discretionaries = {month: 0 for month in month_keys}
    month_set = set(month_keys)
    end_date = resolved_as_of.isoformat()
    seen_transaction_ids: set[str] = set()

    rows_by_id: dict[str, sqlite3.Row] = {}
    chunk_size = 800
    for offset in range(0, len(transaction_ids), chunk_size):
        chunk = transaction_ids[offset : offset + chunk_size]
        placeholders = ", ".join("?" for _ in chunk)
        rows = conn.execute(
            f"""
            SELECT t.id, t.date, t.amount_cents, COALESCE(c.name, '') AS category_name
              FROM transactions t
              LEFT JOIN categories c ON c.id = t.category_id
             WHERE t.id IN ({placeholders})
               AND t.is_active = 1
               AND t.is_payment = 0
               AND t.amount_cents < 0
               AND t.date <= ?
            """,
            (*chunk, end_date),
        ).fetchall()
        for row in rows:
            rows_by_id[str(row["id"])] = row

    for pattern, sub_type in subscription_patterns:
        pattern_rows = [
            rows_by_id[txn_id]
            for txn_id in pattern.transaction_ids
            if txn_id in rows_by_id and txn_id not in seen_transaction_ids
        ]
        if not pattern_rows:
            continue
        for row in pattern_rows:
            seen_transaction_ids.add(str(row["id"]))

        if sub_type == "metered" or pattern.frequency == "monthly":
            for row in pattern_rows:
                month = str(row["date"] or "")[:7]
                amount_cents = abs(int(row["amount_cents"] or 0))
                _add_history_amount(
                    month=month,
                    amount_cents=amount_cents,
                    category_name=str(row["category_name"] or ""),
                    totals=totals,
                    essentials=essentials,
                    discretionaries=discretionaries,
                    essential_categories=essential_categories,
                )
            continue

        category_name = ""
        category_id = pattern.category_id
        if category_id:
            category_row = conn.execute("SELECT name FROM categories WHERE id = ?", (category_id,)).fetchone()
            category_name = "" if category_row is None else str(category_row["name"] or "")

        if pattern.frequency in {"quarterly", "yearly"}:
            coverage_months = 3 if pattern.frequency == "quarterly" else 12
            for row in sorted(pattern_rows, key=lambda item: str(item["date"])):
                amount_cents = _monthly_equivalent(
                    abs(int(row["amount_cents"] or 0)),
                    pattern.frequency,
                )
                row_category_name = category_name or str(row["category_name"] or "")
                try:
                    charge_month = date.fromisoformat(str(row["date"])[:10]).replace(day=1)
                except ValueError:
                    continue
                for offset in range(coverage_months):
                    month = _add_months(charge_month, offset).strftime("%Y-%m")
                    _add_history_amount(
                        month=month,
                        amount_cents=amount_cents,
                        category_name=row_category_name,
                        totals=totals,
                        essentials=essentials,
                        discretionaries=discretionaries,
                        essential_categories=essential_categories,
                    )
            continue

        active_monthly_cents = _monthly_equivalent(
            abs(int(pattern.median_amount_cents)),
            pattern.frequency,
        )
        row_dates: list[date] = []
        for row in pattern_rows:
            try:
                row_dates.append(date.fromisoformat(str(row["date"])[:10]).replace(day=1))
            except ValueError:
                continue
        if not row_dates:
            continue
        first_month = min(row_dates)
        last_month = max(row_dates)
        while first_month <= last_month:
            month = first_month.strftime("%Y-%m")
            if month in month_set:
                _add_history_amount(
                    month=month,
                    amount_cents=active_monthly_cents,
                    category_name=category_name,
                    totals=totals,
                    essentials=essentials,
                    discretionaries=discretionaries,
                    essential_categories=essential_categories,
                )
            first_month = _add_months(first_month, 1)

    manual_count = _add_manual_subscription_history(
        conn,
        month_keys=month_keys,
        totals=totals,
        essentials=essentials,
        discretionaries=discretionaries,
        essential_categories=essential_categories,
        detected_fingerprints=detected_fingerprints,
    )

    return {
        "months": month_keys,
        "totals_cents": totals,
        "essential_cents": essentials,
        "discretionary_cents": discretionaries,
        "transaction_count": len(seen_transaction_ids),
        "manual_subscription_count": manual_count,
    }


def subscription_burn(conn: sqlite3.Connection, view: str = "all") -> dict[str, int]:
    where = ["is_active = 1"]
    if view == "business":
        where.append("use_type = 'Business'")
    elif view == "personal":
        where.append("(use_type = 'Personal' OR use_type IS NULL)")

    rows = conn.execute(
        f"""
        SELECT amount_cents, frequency
          FROM subscriptions
         WHERE {' AND '.join(where)}
        """
    ).fetchall()

    monthly = sum(_monthly_equivalent(int(row["amount_cents"]), row["frequency"]) for row in rows)
    yearly = monthly * 12
    return {
        "active_subscriptions": len(rows),
        "monthly_burn_cents": monthly,
        "yearly_burn_cents": yearly,
    }
