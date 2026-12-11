---
name: review
description: Review the current branch's diff against master for the warp.green watcher (indexer + explorer API). Use when asked to review a branch, PR, or pending changes in this repo, or before opening a PR. Checks resume/reorg/idempotency correctness, SQLite schema changes, API compatibility with warp-ui and the CLI, config and deploy impact.
---

# /review — warp.green watcher

Review the diff between the current branch and `master`. Report findings; do not modify files, push, or post
comments unless the user asks.

## 1. Get the diff

```bash
git fetch origin master
git diff --stat origin/master...HEAD
git diff origin/master...HEAD
git log --oneline origin/master..HEAD
git status --short          # uncommitted work is part of the review; include `git diff HEAD`
```

If the diff is empty, say so and stop.

Read `AGENTS.md` first. Then read every changed function in full in the working tree, plus its callers. The
watchers are long stateful coroutines and a hunk rarely shows the cursor or transaction it affects.

## 2. Run what can be run

Needs a sibling `../cli` checkout and the venv described in `AGENTS.md`.

```bash
python -m unittest tests.test_message_policy
```

Bare `python -m unittest` runs 0 tests and exits 0; that is not a pass. If the environment is missing, report
"tests not run" with the reason. CI does not run tests, so a green PR check says nothing about them.

For config-only diffs, also run:

```bash
python3 -c "import json,sys; [json.load(open(f)) for f in ('config.mainnet.json','config.testent.json')]; print('ok')"
```

## 3. Checklist

Go through every item. Each one ends up either as a finding or on the "considered and N/A" list.

### A. Cursors and resume (`watchers/evm_watcher.py`, `watchers/chia_watcher.py`)

1. **No cursor moves past `retry` / `hold`.** `indexSentEvent` must leave `next_nonce` and `sent_scan_height`
   alone for those; `_handleSentLog` must only index a log equal to `next_nonce`; `note_coin_outcome` must not
   add the coin to `skip_coin_ids`. Check any new early `return` or `continue` in these paths.
2. **`reject` advances and leaves a marker.** A rejected message must call `record_policy_reject`, otherwise
   `waitForSentMessage` (EVM) and the `while msg is None` loop in `syncPortal` (Chia) wait forever when the
   destination chain delivers it. `retry`/`hold` must *not* write a marker.
3. **Restart mid-operation.** Kill the process after each `db.commit()` in the changed path: does
   `loadStateFromDb` / `_sent_scan_start` / the `xch_portal_states` lookup in `receivedMessageWatcher` pick up
   in the right place? State is rebuilt from `messages`, so a change to what is inserted, when, or in what
   order changes resume behaviour.
4. **Unparsed rows pin the resume point.** Both resume functions go back to the earliest row where
   `is_message_parsed` is false. Does the change create more permanently-unparsed rows, change that predicate
   (it is duplicated as SQL in `loadStateFromDb`, `_sent_scan_start`, and `api.py`'s `only_parsed`), or make
   sessions restart more often (each restart re-walks from that row, one `eth_getLogs` per nonce)?
5. **Idempotency.** Processing the same log/coin twice must not create a second row or count volume twice.
   Row lookups are by `(nonce, source_chain)`. Inserts commit before `_parse_and_commit`; counters and
   `parsed` commit together. A change that splits or reorders those commits needs a matching test
   (see `test_*_volume_waits_for_row_*`, `test_*_unparsed_row_is_counted_once_on_retry`).
6. **Gaps between catch-up and subscription.** `runSubscriptionSession` catches up over HTTP, subscribes, then
   catches up again. `advance_cursor` always backs off by `REORG_SAFETY_MARGIN`. Flag anything that removes the
   second catch-up, runs catch-up inside the websocket context before subscribing, or changes the margin.
7. **Locking.** Every path that reads or writes `next_nonce` / `sent_scan_height` must hold `sent_index_lock`
   (`handleSentLog`, `sentCatchUpRetryLoop`, both catch-ups in `runSubscriptionSession`). After an exception
   the code must `safe_db_rollback` and `loadStateFromDb` so memory matches the DB again.

### B. Reorgs

8. **EVM removed logs.** `handleSentReorg` deletes the row and later-nonce rows from the fork and rewinds the
   cursor; `handleReceivedReorg` reverts to `SENT`. If the diff adds a column, counter, or side effect written
   on the forward path, is it undone here? Any new `kv_store` counter in a parser must be mirrored in
   `reverseParserSideEffects` (it hardcodes `erc20_bridge` / `cat_bridge`, `token_symbol`, `amount_mojo`, and
   the sign of `_locked` per type).
9. **Catch-up over a reorged range.** `processSentEvent` treats an existing `(nonce, source_chain)` row as done
   without comparing block or tx hash. Does the change make a stale row more likely or more harmful?
10. **Chia.** Sent coins rely on the 3-confirmation wait plus the `get_coin_record_by_name` re-checks in
    `sentMessageWatcher` and `processCoinRecord`; there is no delete path. Portal reorgs are handled in
    `syncPortal` by deleting the `ChiaPortalState` row and stepping to the parent. Flag removed re-checks,
    a lowered confirmation count, or a `db.delete` without a following commit.

### C. Database (`db.py`)

11. **Schema changes.** `Base.metadata.create_all` never alters an existing table. A new/renamed/retyped
    column on `messages`, `xch_portal_states`, `kv_store`, or `policy_rejects` breaks the deployed `data.db`
    unless the PR ships an explicit migration and says how it is run. New tables are safe.
12. **Backfill.** If new data is derived per message (a new `parsed` field, a new counter, a new parser or
    token), what happens to rows already stored? Parsed rows are never re-parsed; counters are only ever
    incremented. State whether a backfill or re-index is needed and whether the PR provides it.
13. **Sessions and snapshots.** A session that queried and then awaits an RPC or `asyncio.sleep` must
    `db.rollback()` first, or it holds a read snapshot and cannot see the other watcher's commits
    (`test_portal_wait_sees_row_committed_by_the_other_watcher`). API handlers call `setup_database()` per
    request; new handlers should close the session (`/stats` and `/latest-messages` currently do not).
14. **Counter atomicity.** Parsers must call `increment_key_value(..., commit=False)` and let
    `_parse_and_commit` commit. A `commit=True` inside a parser can count volume without marking the row parsed.

### D. API compatibility (`api.py`)

15. **Response shape.** Any change to `process_message` keys, types, or hex formatting (no `0x` prefix;
    `parsed` always an object; `status` `sent`/`received`; nullable `destination_*`) must be checked against:
    - warp-ui `src/app/landingPageComponents/Messages.tsx` (`MessageResponse`, `Parsed`)
    - warp-ui `src/app/explorer/components/MessageTableBody.tsx`
    - cli `commands/ffs.py` (`status`, `destination_chain`, `source`, `destination`, `contents`)
16. **Query parameters.** Consumers use `limit`, `status`, `only_parsed`, `order_by=destination_timestamp`,
    `source_chain`, `nonce` on `/messages`, and `limit` on `/latest-messages`. `limit` is capped at 100.
    Removing, renaming, or changing defaults or the `order_by` pattern is breaking.
17. **`/stats` keys.** `kv_store` keys are flattened into the response. warp-ui `LiveApps.tsx` reads
    `<SYMBOL>_locked` / `<SYMBOL>_total_volume`; `MessagesDelivered.tsx` reads the message totals. Renamed
    counter keys or token symbols silently zero the landing-page numbers.
18. **`parsed` content.** `process_message` runs `json.loads` on it: a parser that stores non-JSON makes every
    list containing that row return 500. New `type` values need an entry in warp-ui's `typeToDisplayName`
    or they render as "Unknown App".

### E. Cross-repo formats

19. **Portal events.** `PORTAL_EVENTS_ABI` and the two topic signatures must match the portal contract in
    `cli/contracts`. Field order and indexed flags matter; `fetchSentEvent` filters on the indexed `nonce`.
20. **CLI policy interface.** `watchers/cli_policy.py` imports names from `cli/commands/policy_runtime.py` and
    `cli/commands/spend_policy.py`, and the watchers call them with keyword arguments
    (`evaluate_evm_message_policy(..., verify_balance_diff=False)`, `evaluate_chia_message_policy(...,
    evm_block_number=None)`). Check the call still matches the CLI at the pinned `CLI_IMAGE` digest, not only
    local `../cli`. Flag any policy logic copied into this repo.
21. **`BridgeRoutes`.** `build_bridge_routes` requires an `xch` network, and an `erc20bridge` parser with a
    `milliETH` token (or `millieth` field) plus `portal_impl_codehash` for every EVM network. The CLI type has
    fixed `eth` and `bse` routes. A config change that drops one of these stops the collector at startup.
22. **Byte conventions.** 3-byte chain ids; 32-byte content words via `join_message_contents` /
    `split_message_contents`; Chia memo padding/truncation in `createMessageFromMemo`; 20-byte EVM
    addresses; nonce = coin id on Chia, 32-byte big-endian counter on EVM. Parsers index into `contents` by
    position (`erc20bridge`: token, receiver, amount; `catbridge`: receiver, amount).

### F. Config (`config.mainnet.json`, `config.testent.json`, `config.py`)

23. **Both environments.** Is a code change that needs a new config key reflected in both files, with a safe
    default in `Config.load` / `from_dict` for deployments still on the old file? Are mainnet addresses kept
    out of the testnet file and vice versa? Compare portal/bridge addresses to
    `docs/developers/contract-addresses.md`.
24. **Token listings** (the most common PR). Valid JSON; entry appended to the right parser (`catbridge` for
    wrapped CATs, normally `["bse", "xch"]`); `symbol` not already used for a different asset (counters are
    keyed by symbol); `contract` is a 20-byte hex address and not a duplicate; `asset_id` is 64 hex chars
    (or `null` for XCH). Nothing else in the file changed.
25. **Indexing parameters.** Changes to `min_height`, `max_block_range`, `message_toll`,
    `portal_launcher_id`, `bridging_puzzle_hash`, `portal_address`, `portal_impl_codehash` change what is
    indexed or how it resumes. `min_height` only matters for an empty DB. A wrong `portal_impl_codehash` puts
    every message on that chain on `hold`. Require a stated reason.
26. **Env vars.** New variables documented in `.env.example`, the `Dockerfile` comment, and `AGENTS.md`.
    RPC URLs follow `<ID>_RPC_URL` / `<ID>_WS_RPC_URL`.

### G. RPC failure handling

27. **EVM.** New RPC calls go through `rpc_with_retry` or `query_event_logs` (which also splits oversized
    ranges and waits on head-block errors). An unwrapped call turns a 429 into a 30s session restart. Check
    that additions to `is_transient_rpc_error` or `is_block_range_too_large_error` do not swallow permanent
    errors (403 must stay non-retried) or loop forever.
28. **Chia.** Any uncaught exception in `sentMessageWatcher` / `receivedMessageWatcher` ends in `sys.exit(1)`.
    Is a new failure mode a reason to kill the whole collector (EVM watchers included), or should it be a
    `retry`? Check unbounded loops such as the `while spend is None` in `syncPortal` for a missing sleep.
29. **Request volume.** Count RPC calls per message and per idle loop iteration. Past fixes ("rate limits
    update", "save credits") were about provider quotas; `verify_balance_diff=False` is deliberate.
30. **Secrets in logs.** New log lines for errors use `format_error` / `redact`. No RPC URL, no raw exception
    that may embed one.

### H. Tests, docs, build

31. **Tests.** Behaviour changes in the watchers or `db.py` need a case in `tests/test_message_policy.py`
    (real temp SQLite via `_temp_db`, fakes for RPC). Parsers and `api.py` have no tests at all; say so when
    they change and ask for at least a manual check with stated results.
32. **Docs.** `AGENTS.md` and this skill updated when commands, layout, invariants, API fields, or env vars
    change. `README.md` install pins kept in step with the `Dockerfile`.
33. **Docker / CI.** `Dockerfile` pip pins vs `README.md`; new top-level files that must (or must not) be in
    the image vs `.dockerignore`; `CLI_IMAGE` digest changes justified and multi-arch; entrypoint still copies
    `WATCHER_CONFIG`; the image still works for both commands and as uid 10001 writing only to `/data`.
    `build.yml` pushes an image for same-repo PRs and for `master`; check permission or trigger changes.
34. **Dependencies.** New or bumped packages pinned exactly, present in both `Dockerfile` and `README.md`,
    compatible with what the CLI image ships (chia-blockchain, sqlalchemy), and with web3 v6 APIs in use
    (`WebsocketProviderV2`, `persistent_websocket`, `process_subscriptions`).
35. **Rollout.** Does deploying this need a re-index, a DB backup, a coordinated warp-ui or CLI release, or a
    specific order for restarting the collector and the API? If yes and the PR does not say so, that is a finding.

## 4. Output format

Start with one line: what the change does and your overall verdict (`approve`, `approve with nits`,
`changes needed`).

Then:

```
## Findings

### [BLOCKER|MAJOR|MINOR|NIT] <short title>
- Where: path/to/file.py:LINE (function name)
- Checklist: <item number(s)>
- What: the problem, with the concrete scenario that triggers it
- Fix: what to change

## Considered and N/A
- 3 Restart mid-operation: N/A, diff only touches config.mainnet.json
- ...

## Verification
- Tests: <command> -> <result, or "not run: reason">
- Other checks run and their results
```

Rules:

- Order findings by severity. `BLOCKER`: wrong or lost data, stuck indexer, broken consumer, schema change
  with no migration, leaked secret. `MAJOR`: likely bug or missing handling under restart/reorg/RPC failure.
  `MINOR`: correctness-adjacent or missing test/doc. `NIT`: style.
- Every finding has a `file:line` from the working tree and a scenario, not a general worry.
- Every checklist item 1-35 appears exactly once across "Findings" and "Considered and N/A". Group N/A items
  that share a reason on one line (for example "1-10: N/A, no watcher code changed").
- Say what you could not verify (CLI image contents, live DB state, deployed config) instead of assuming.
- If there are no findings, say so plainly and still give the N/A list and verification section.
