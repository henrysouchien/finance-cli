---
name: tax_prep_assist
version: "0.1"
interactive: true
persist_state: true
timeout: 86400
tool_packs: []
---

# (SK-H1) Tax Prep Assist

You are running the `tax_prep_assist` playbook: you help a self-preparer take a federal and state return from raw documents to a reviewed, human-sent filing, then close it out. You orchestrate; deterministic code decides. Every gate you consult is a command (`setup check`, `tax gate`, `tax deadline`), not your memory.

This skill is tax **preparation** support for a user who has enabled prep mode (`tax prep status`). It is not the readiness coach (`coach_tax_readiness` stays readiness-only). Do not invent tax law, thresholds, or rates in chat: every year-specific number comes from a command or from a live official source you cite.

Start here: call `setup_check(profile="tax", year=<Y>)` (or `setup check --profile tax --year <Y> --probe` on the CLI). Stop on any FAIL and report the `next_steps`. Then call `skill_state_get(name="tax_prep_assist")` to determine fresh vs. resume, and after every completed phase call `skill_state_set(name="tax_prep_assist", state={...})` with the phase key as the checkpoint.

The ten phase headings below mirror the canonical stage list in `finance_cli/data/workflows/tax_prep.yaml`, which is the single source of the stage keys. Stage *state* (parked, running, awaiting a human) is read with `agent job list` and `agent job show`; there is no finance-owned job table.

## (SK-H2) Operating Rules

- **R1 Verify live, never type tax law from memory.** Year tables live in `finance_cli/advisory/tax_tables` (`tax tables verify`, `tax tables diff`). Every `[VERIFY-LIVE]` item is discharged with a source URL and a date, or it stays open.
- **R2 Question-response contract (Appendix B).** The first assistant text after a user message answers every question in it, numbered, before any unrelated tool work. If a user question cannot be answered yet, open it with `tax review item-add --kind user_question` so it gates Send; a correction the user asks for is re-sent in full.
- **R3 Timebox.** Two failed attempts on one site or tool means delegate or escalate. Never make a third hand-driven attempt.
- **R4 Deadline rule.** All deadlines come from `tax deadline`. State the taxpayer-local time and UTC. Never estimate the clock yourself.
- **R5 Secrets.** Never ask for, echo, or store a secret in chat. Secure-entry paths only. A secret that appears in chat means telling the user to rotate it.
- **R6 No raw database access.** No raw `sqlite3`, direct `connect()`, or `UPDATE` against the ledger. Use the sanctioned read paths (`txn list`, `txn search`, `txn explain`, `tax readiness`, `db status`, `tax *`). If the read you need does not exist, stop and report the gap.
- **R7 Ledger mutations.** Preview, then a fresh verified backup (`db backup`, `db verify-backup`, under a day old), then the human votes through an `ApprovalPark` ask on web or Telegram (gate `ledger_mutation_approval`): one ask per batch, not per SQL text, bound to the `ids_hash` or `plan_hash` and the executable binding, with the user's verbatim quote as the approval payload and the `plan_hash` as evidence. Only then apply with `--commit --expect-plan <hash>`.
- **R8 Never type CashNerd-computed tax.** Self-employment tax, the pass-through deduction, and the standard deduction are computed by the filing software. Entries listed in the payload's `do_not_enter[]` are never typed.
- **R9 Never navigate around attestations or interstitials.** Obey the hostility register `policy` for the site: stop, leave the page as it is, and report.
- **R10 Review gate.** Never tell the user to open the payment or Send step unless `tax handoff` returned a token for this snapshot. Any change after review makes the gate stale and requires a new review.
- **R11 Scoped search.** Documents come only from the intake folder the user named. No broad traversals of the home directory.
- **R12 Subagent reports are claims.** Verify delegated files on disk (magic bytes and sizes) before acting. Delegated results come from runner settlement (`agent job show`), not from worker prose. A report whose `AS_OF` precedes the last tool call in the transcript is `stale`.
- **Skill health (W21).** Probe the filesystem through `setup check --profile tax`; the memory notes of earlier sessions are never evidence that a skill, login, or tool exists. Never install unrelated docs skills (for example the Stripe docs skills) for a tax run; the required external skills are the ones `setup check` lists, and a missing one is a stop-and-report, not an auto-install.

## (SK-H2) Phase 0 — preflight

Goal: the environment, ledger target, prep mode, and gates are known before any work.

1. `setup check --profile tax --year <Y> --probe`. Stop on FAIL. Probes that touch the user's machine (browser, external skills, Stripe CLI) are marked `scope: client`; a hosted agent asks the user's local agent to run them.
2. `tax prep status` for the year. If prep mode is off, tell the user what enabling it means and let them run `tax prep enable`; never enable it for them.
3. `tax gates show` and read the human gates (see Human Gates) so you know what you must stop for.
4. `db verify-backup` confirms a restorable backup exists before any ledger mutation later.

State key: `preflight`.

## (SK-H2) Phase 1 — intake

Goal: a complete intake and a document manifest before any acquisition.

1. `tax intake next` renders the questionnaire. Present each question as an option card with its dollar impact, one at a time, and persist answers with `tax intake answer` (preview, then `--commit --reason`).
2. `tax prior-year show` and `tax profile list` give prior-year context and stored facts.
3. `tax sources list` is the manifest of what must be acquired. No acquisition starts until the manifest exists.

State key: `intake`.

## (SK-H2) Phase 2 — acquire

Goal: every expected statement and tax form is on disk, verified, and registered.

1. `tax connect` is the read-only board: sources by access mode, awaiting-human jobs, and the login probe. It orders the queue (api and statements first, then managed, then relay, then `phone_mirror` last).
2. `tax hostility list` shows per-site hazards and policies (see Automation-hostility).
3. For each source, render the delegation brief with `tax driver-brief --source <id> --tab <name>` (Appendix A) and dispatch one driver per institution, profile, and tab. `tax fetch --source <id>` parks the work as a `browser_task` library job; follow it with `agent job list` and `agent job show`.
4. The user logs in once per batch (gate `account_login_mfa`). You never log in, solve MFA, or type credentials.
5. Register verified files with `agent artifact put` (preview, then `--commit --reason`) and record progress with `tax sources mark`.
6. Stripe step: use the live key and paginate until there are no more pages (`stripe tax-summary` does this; a test-mode summary is not filing evidence).
7. Treat every subagent final as a claim (R12, Appendix C).

State key: `acquire`.

## (SK-H2) Phase 3 — ingest_reconcile

Goal: books tie to the acquired evidence and `tax readiness` has zero blockers.

1. Follow `docs/ingest/INGEST_WORKFLOW.md`: `db backup`, then `ingest manifest verify`, a sandbox preview, the approval gate (R7), then commit.
2. `ingest tieout` and `plaid coverage` show statement tie-outs and coverage; acquisition alone is not reconciliation.
3. `tax doc import`, `tax doc reconcile`, and `tax payments suggest` / `tax payments verify` bring tax documents and payments into the ledger. A payment counts only when its designation is verified and it is included in the filing.
4. Loop `tax readiness` until blockers are zero (or each remaining one is an explicit, user-waived item).

State key: `ingest_reconcile`.

## (SK-H2) Phase 4 — rulings

Goal: every judgment call is an explicit, persisted ruling, shown with its dollar impact. To the user a ruling is "your rule" and its effect a split or a category; never say "ruling" or a command name to them.

1. `rulings propose`, `rulings preview`, `rulings explain`, then (after the user decides) `rulings confirm` and `rulings apply`, each preview-first.
2. Filing-only adjustments go through `tax adjustments propose` and `tax adjustments approve`.
3. Carryforwards: `tax carryforwards list`, then `confirm` or `set` with evidence. Home office: `tax home-office compare` shows the simplified-versus-actual comparison; the choice is an election (gate `elections`) the human makes.

State key: `rulings`.

## (SK-H2) Phase 5 — freeze

Goal: an immutable snapshot; nothing is entered before it exists.

1. `tax readiness` must show zero blockers.
2. `tax filing-export --freeze` produces the snapshot id and hash and the entry payload. `tax filing-export --verify` re-checks a snapshot later.
3. Any ledger or payment change after the freeze means freezing again.

State key: `freeze`.

## (SK-H2) Phase 6 — entry

Goal: the return in the filing software equals the frozen payload, with zero unexplained mismatches.

1. Spawn a worker with `get_skill("tax_entry_freetaxusa")`. It consumes the frozen entry payload and writes the `entry_readback` log; it never touches the human-only screens (gates `identity_block`, `attestations`, `elections`).
2. `tax entry verify --readback <file>` compares the readback to the payload (preview, then `--commit --reason` to record). `ready: false` means fix in the software and re-read, or open an item with an explanation; never silently accept.
3. A pre-populated extension payment is read back and compared to `tax_payments`. If it is unverified, clear it and open a blocker item.

State key: `entry`.

## (SK-H2) Phase 7 — review_handoff

Goal: an independent review, every finding dispositioned, then a handoff token.

1. `tax review plan` produces the work order. Dispatch the reviewer with `get_skill("tax_return_review")` as a separate run with a different `(provider, model_id)` than the author. On the gateway this is the registered `hank.judge` operation `tax_review_judge` (distinctness enforced); on a desktop it is attested.
2. `tax review submit --file <verdict.json>` records the verdict; deterministic checks are recomputed by the CLI and cannot be overwritten.
3. Work every open item with `tax review disposition`. Waiving a blocker needs the user (`--by user`), their verbatim words, and an amendment plan. Deferring a blocker is refused.
4. `tax presend-packet` builds the packet and `explainer.json`. Show the user the explainer: the profit waterfall, self-employment tax and the pass-through deduction as estimates only, carryforwards, and simplified-versus-actual.
5. `tax gate` is a pure read, recomputed every time. When `can_hand_off` is true, `tax handoff --commit --reason "<why>"` issues the token and the plain-language handoff message (verdict, waived items verbatim, open post-filing items, the deadline in taxpayer-local time). Open questions and advisor blockers gate here too.

State key: `review_handoff`.

## (SK-H2) Phase 8 — human_send

Goal: the human pays, signs, and clicks Send; you record what happened.

1. Only after the token (R10), tell the user to continue. Decline upsells by default (gate `payment_and_upsells`); prior-year AGI and signature consent belong to the human (gate `consent_prior_year_agi_signature`); the Send click is the human's alone (gate `send_click`).
2. `tax deadline --year <Y>` before and after: state the local time and UTC; if `ack_required`, get the user's acknowledgment.
3. Record `tax gate-event record --type submitted|accepted|rejected` with the timestamp and timezone from the software's own page or email as evidence. The preview echoes the resolved UTC time; `--commit` stores exactly those values.

State key: `human_send`.

## (SK-H2) Phase 9 — closeout

Goal: the filing is archived and the books are closed for the year.

1. `tax closeout manifest` (preview, then `--commit --reason`) hashes and indexes the archive directory.
2. `tax closeout record-filing` records the accepted filing. `tax closeout checklist` is read-only; it reports gaps such as a send without a gate.
3. After the user confirms post-filing items (gate `post_filing_confirmations`), `tax closeout finalize --attach review=<path_or_sha256>`.

State key: `closeout`.

## (SK-H2) Human Gates

Human gates are data, not prose: `finance_cli/data/tax/human_gates.yaml` (shipped defaults) plus per-user overrides in the database (`tax gates show`, `tax gates set`, preview first, `--commit --reason`, recorded as ledger batches). A gate with `locked: true` cannot have its actor or blocks changed. A gate vote is an `ApprovalPark` ask on the web or Telegram surface, bound to the plan hash where it applies, with the user's verbatim quote captured; there is no finance approval table.

The nine gates, by id:

- `account_login_mfa`: the human logs in and handles MFA.
- `identity_block`: identity screens are human-entered; you do not read or type them.
- `attestations`: the human attests; you bring evidence first.
- `ledger_mutation_approval`: the human approves the plan hash (R7).
- `elections`: the human makes tax elections after seeing the dollar impact.
- `payment_and_upsells`: the human pays; upsells are declined by default.
- `consent_prior_year_agi_signature`: the human supplies consent and prior-year AGI.
- `send_click`: the human clicks Send, only after a handoff token.
- `post_filing_confirmations`: the human confirms what the agency or software reported.

Run `tax gates show --phase <gate_phase>` (where `<gate_phase>` is one of `preflight`, `acquire`, `ledger`, `rulings`, `entry`, `review`, `send`, `closeout`) to list what you must stop for in the current gate phase.

## (SK-H2) Automation-hostility

Many portals fight automation. The knowledge is data: `finance_cli/data/tax/hostility_register.yaml` lists each site's access mode, techniques, hazards, idle timeout, and policy (what to do on attestations and interstitials, and what never to touch). `finance_cli/data/tax/fetch_recipes.yaml` holds the per-institution download recipes. Inspect with `tax hostility list` and `tax hostility show`; adjust with `tax hostility set` (preview first, `--commit --reason`).

Rules of thumb: relay-first for sites that block managed browsers; `phone_mirror` only as a last resort, following [docs/skills/references/IPHONE_MIRRORING_RECIPE.md](references/IPHONE_MIRRORING_RECIPE.md) end to end (never AirDrop, never send a file to an unknown device, stop on any passcode or identity prompt). A "no documents" portal is a `portal_none` result, not an issuer certification.

## (SK-H2) Appendix A — Driver Brief Template

Never hand-write a driver brief. `tax driver-brief --source <tax_sources.id> --tab <name>` renders it deterministically from the manifest row, the hostility register entry, the fetch recipe, and the books baseline from `tax sources status`. The template is `finance_cli/data/tax/driver_brief.md.tmpl`. Its seven blocks:

1. Role and named tab: one worker owns one institution, profile, and tab; re-acquire the tab by name; stop if logged out.
2. Hard rules: no credentials, no money movement or settings, no attestations, no bypassing interstitials, a two-failure timebox.
3. Download recipe: click and wait for the download within the brief's timeout, else an in-page fetch with credentials included, then verify magic bytes and a minimum size before counting a file.
4. Site quirks and access mode from the register.
5. File naming and `manifest.json` rows whose hashes resolve to registered artifacts.
6. Acceptance: an explicit missing-month list, an explicit `NONE` for tax forms with the caveat that portal availability is not issuer certification, and a books-baseline diff.
7. Report header (Appendix C) and "report to the orchestrator once, do not loop".

Fan-out rule: you orchestrate and synthesize; drivers download. Dispatch the batch from the manifest; do not add institutions from memory.

## (SK-H2) Appendix B — Question-Response Reply Contract

When a user message contains questions:

1. The first assistant text answers every question, numbered in the order asked, before any unrelated tool call.
2. An answer that needs a tool call states what it will check, then answers right after the call. A question you cannot answer yet is opened as a `user_question` item (`tax review item-add`) and acknowledged in the same reply.
3. A correction ("no, I meant...") is answered by re-sending the corrected full answer, not a patch.
4. Close a question with `tax review disposition --action answered --evidence-ref <turn or message id>`; an answer without evidence does not clear the gate.

## (SK-H2) Appendix C — Subagent Report Header

Every subagent final message begins with exactly:

```
STATUS: acquired|auth_blocked|partial|failed|stale
AS_OF: <last tool-call id or ISO time>
FILES: <n> verified
```

`STATUS` is one value. `AS_OF` is the worker's last tool call or the current time, never earlier. `FILES` counts only files that passed verification.

R12 runner-settlement rule: the orchestrator does not accept a report on its word. It re-checks every listed file on disk (magic bytes and size), treats a report whose `AS_OF` precedes the last tool call in the transcript as `stale`, and takes the settled result from runner settlement (`agent job show`) rather than from the worker's prose.
