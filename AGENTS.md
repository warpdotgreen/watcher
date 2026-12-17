# AGENTS.md — warp.green watcher

## What this is

The indexer and read-only HTTP API behind the [warp.green](https://warp.green) explorer. warp.green is a
cross-chain messaging protocol between Chia and EVM chains (Ethereum, Base); see the sibling `docs` repo
(`docs/developers/warp.green/`) for the protocol.

This repo is **not** a validator and holds no keys. It only observes chains and serves what it saw:

- `watcher.py` (collector): follows portal messages on every configured chain, runs the CLI's spend policy on
  each one, writes accepted messages to SQLite (`data.db`), and marks them `RECEIVED` when the destination
  chain delivers them.
- `api.py` (explorer API): FastAPI over the same `data.db`. Served at `https://watcher-api.warp.green/`
  (mainnet) and `https://watcher-api.testnet.warp.green/` (testnet) according to `warp-ui/src/app/bridge/config.tsx`.

They are two separate processes sharing one SQLite file in the working directory.

## Commands (verified)

There is no `requirements.txt`, `pyproject.toml`, lint config, formatter config, or type checker. Do not
invent a lint step. Python 3.11 is what the Docker base image uses.

**The watcher cannot be imported without a sibling checkout of `warpdotgreen/cli` at `../cli`**
(`watchers/cli_policy.py` resolves `parents[2] / "cli"`). The README does not mention this.

```bash
# Install (verified on macOS arm64 with Python 3.11; run from the repo root)
python3.11 -m venv venv && . ./venv/bin/activate
pip install --extra-index-url https://pypi.chia.net/simple/ \
  chia-dev-tools==1.2.5 'setuptools<81' \
  python-dotenv==1.0.1 sqlalchemy==2.0.29 web3==6.17.2 \
  fastapi==0.110.2 hypercorn==0.16.0 nostr-sdk==0.32.1
# with uv, add: --index-strategy unsafe-best-match  (chiavdf wheels are on PyPI, not pypi.chia.net)
# 'setuptools<81' is needed because clvm imports pkg_resources.

# Test (26 tests, ~0.3s, no network). Must be this exact form, from the repo root:
python -m unittest tests.test_message_policy
```

- Bare `python -m unittest` exits 0 having run **0 tests** (`tests/` has no `__init__.py`), and
  `unittest discover -s tests` errors. Use the module form above.
- "Warning: Failed to load config.json" during tests comes from the CLI's own config loader and is expected.
- Tests are not run in CI. Run them yourself.

```bash
# Run locally (both read/write ./data.db and need ./config.json in the cwd)
cp config.mainnet.json config.json          # or config.testent.json
cp .env.example .env                        # fill in RPC URLs; load_dotenv() reads it
python3 watcher.py                          # collector: talks to real RPCs
BIND_ADDRESS=127.0.0.1:8000 python3 api.py  # API only; safe offline, creates an empty data.db
```

`api.py` was verified against an empty DB (`/stats`, `/messages`, `/latest-messages`). `watcher.py` was only
verified up to config load and `build_bridge_routes` for both config files; a full run needs live RPCs.
The Docker build was not run locally.

## Layout

| Path | Role |
| --- | --- |
| `watcher.py` | Entry point. Loads config, builds `BridgeRoutes`, starts one watcher per network on one asyncio loop. `parse_message` runs every configured parser over a message. |
| `config.py` | `Config.load()` reads `./config.json`; each network's RPC URL comes from env `<ID>_RPC_URL`. Exits if either is missing. |
| `config.mainnet.json`, `config.testent.json` | Networks (portal addresses, start heights) and parser token lists. `testent` is a typo in the real filename; do not "fix" it without checking deploy config. |
| `db.py` | SQLAlchemy models and `setup_database()` (default `sqlite:///data.db`). Tables: `messages`, `xch_portal_states`, `kv_store`, `policy_rejects`. |
| `watchers/evm_watcher.py` | `EVMWatcher`: HTTP catch-up by nonce, then websocket `eth_subscribe` for `MessageSent` / `MessageReceived`, reorg handling, RPC retry. |
| `watchers/chia_watcher.py` | `ChiaWatcher`: `sentMessageWatcher` (coins at `bridging_puzzle_hash`) and `receivedMessageWatcher` (walks the portal singleton via `syncPortal`). |
| `watchers/cli_policy.py` | Imports `evaluate_chia_message_policy`, `evaluate_evm_message_policy`, `load_block_spends`, `BridgeRoutes`, `PolicyResult` from `../cli/commands`. `build_bridge_routes` maps watcher config to the CLI's route config. |
| `watchers/http_rpc.py` | `ReadingHTTPProvider`: web3 HTTP provider that keeps the error body and raises `RpcHttpError(status, reason, body)`. |
| `parsers/erc20bridge.py`, `parsers/catbridge.py` | Decode bridge messages into `Message.parsed` JSON and update volume/locked counters in `kv_store`. |
| `api.py` | `/stats`, `/messages`, `/latest-messages`; `process_message` is the response shape. |
| `tests/test_message_policy.py` | The only tests. Fakes for nodes/web3/policy; real temp SQLite files. |
| `Dockerfile`, `docker-entrypoint.sh`, `.github/workflows/build.yml` | Image build and publish. |

## How indexing works

**Policy gate.** Every sent message goes through the CLI spend policy, which returns `accept`, `reject`,
`retry`, or `hold`:

- `accept`: insert the `Message` row, then parse it.
- `reject`: no row. A `policy_rejects(source_chain, nonce)` marker is written so the destination-side
  watcher stops waiting for that message. The cursor advances.
- `retry` / `hold`: no row, no marker, **cursor does not advance**. The same message is tried again
  (EVM: `sentCatchUpRetryLoop` every 30s; Chia: next pass, with the rate-limit ladder in `retry_delay_seconds`).

**EVM sent messages** are indexed strictly in nonce order. `next_nonce` and `sent_scan_height` live in memory
and are rebuilt from the DB by `loadStateFromDb` at the start of each session and after any error.
`fetchSentEvent` looks up exactly one nonce with an `argument_filters={"nonce": ...}` log query.
`sent_index_lock` serialises catch-up, the retry timer, and live logs. A live log is only indexed if it is
exactly `next_nonce`.

**EVM received messages** are scanned by block range from `received_scan_height`. `processReceivedEvent`
blocks in `waitForSentMessage` until the source-chain watcher has stored the row (or a reject marker exists).

**Chia sent messages**: `get_coin_records_by_puzzle_hash(bridging_puzzle_hash, start_height=_sent_scan_start())`.
A coin needs 3 confirmations and `amount >= message_toll`. The nonce is the coin id.

**Chia received messages**: `xch_portal_states` stores the chain of portal singleton coins. `syncPortal`
follows the latest one; each spend lists `(source_chain, nonce)` pairs that become `RECEIVED`. If a stored
portal coin disappears or its parent turns out unspent, the row is deleted and the watcher steps back.

**Parse and counters.** The row insert commits first; `_parse_and_commit` then sets `parsed` and updates
`<symbol>_total_volume` / `<symbol>_locked` in one transaction. A row whose `parsed` is `None`, `""`, or `"{}"`
counts as "not yet parsed" (`is_message_parsed`) and is parsed again on the next pass, so counters are added
exactly once per message.

## Hazards and invariants

**Resume position is derived from the `messages` table, not a stored checkpoint.**
- EVM: highest stored nonce + 1, block = that row's block minus `REORG_SAFETY_MARGIN` (64).
- Chia: highest stored `source_block_number` + 1.
- If any row from that chain is unparsed, both watchers resume from the *earliest* unparsed row instead
  (`loadStateFromDb`, `_sent_scan_start`). A message that no parser matches stays unparsed forever, so it
  pins the resume point: Chia re-queries from that height every pass, and EVM re-walks every nonce after it
  (one or more `eth_getLogs` per nonce) on every session start. Keep this in mind before changing parsers,
  `is_message_parsed`, or anything that makes sessions restart more often.
- Deleting or hand-editing rows changes where the watcher resumes.

**Do not advance a cursor past a `retry` or `hold`.** `indexSentEvent`, `_handleSentLog`, and
`note_coin_outcome` all encode this; several tests exist only to hold that line.

**Reorgs.**
- EVM reorgs are only undone when the websocket delivers a `removed: true` log (`handleSentReorg`,
  `handleReceivedReorg`). `handleSentReorg` deletes the row and later-nonce rows from that fork and calls
  `reverseParserSideEffects` to subtract the counters. Any new counter a parser adds must be reversed there too.
- During HTTP catch-up, `processSentEvent` matches an existing row by `(nonce, source_chain)` only and returns
  `accept` without comparing block or tx hash. `processReceivedEvent` does update a `RECEIVED` row to the
  canonical block.
- Chia sent messages have no rollback path once stored; the 3-confirmation wait and the coin-record re-check
  are the only protection.

**SQLite is shared by every watcher task and the API.** Each task has its own session. Call `db.rollback()`
before awaiting an RPC or sleeping while waiting for another task's commit (see the comments in
`processSentEvent`, `waitForSentMessage`, `syncPortal`); a session that keeps its read snapshot will never see
the other watcher's row.

**No migrations.** `Base.metadata.create_all` creates missing tables only. Adding or changing a column on an
existing table does nothing to a deployed `data.db`. New tables are fine (that is how `policy_rejects` arrived).

**Failure behaviour differs by chain.** Any exception in the Chia loops logs and calls `sys.exit(1)`; the
process is expected to be restarted by its supervisor. EVM errors are caught: transient ones are retried in
`rpc_with_retry` (1s doubling to 60s), anything else ends the session and `logSubscriptionWatcher` reconnects
after 30s. `is_transient_rpc_error` treats 408/429/5xx as transient; a 403 is not retried (tested).

**RPC URLs contain API keys.** Log errors through `EVMWatcher.format_error` / `redact`, never raw exceptions
or URLs. `RpcHttpError` deliberately omits the URL.

**Chain ids are 3-byte ASCII** (`xch`, `eth`, `bse`), stored as `BLOB(3)` and used as the config `id`, the env
var prefix, and the API's `source_chain` / `destination_chain`. Mainnet and testnet use the same ids; only
addresses and heights differ. `cli_policy.build_bridge_routes` requires a network with id `xch`, and the
CLI's `BridgeRoutes` has exactly two EVM routes, `eth` and `bse`. A new EVM chain needs a CLI change first.

**Byte formats.** `contents` is 32-byte words concatenated (`join_message_contents` / `split_message_contents`;
the CLI has its own copy in `cli/commands/models.py`). Chia memo atoms are left-padded or truncated to 32
bytes, and the destination is left-padded to 20. EVM nonces are 32-byte big-endian integers starting at 1.
For Chia-source messages `source_transaction_hash` is the coin id, same as the nonce.

**Event ABI.** `PORTAL_EVENTS_ABI`, `MESSAGE_SENT_TOPIC`, and `MESSAGE_RECEIVED_TOPIC` in `evm_watcher.py` are a
hand-copied subset of the portal contract in `cli/contracts`. They must match the deployed portal.

**Policy lives in the CLI.** Do not copy or re-implement it here. Its behaviour changes with whatever `../cli`
(locally) or the pinned `CLI_IMAGE` digest (Docker) contains. It also reads the CLI's compiled
`artifacts/build-info`; the Docker image inherits those from the CLI image. `portal_impl_codehash` is required
per EVM network, and a mismatch makes the policy `hold` every message on that chain.

## API contract

`process_message` in `api.py` is consumed by:

- **warp-ui**: `src/app/landingPageComponents/Messages.tsx` (declares `MessageResponse`; calls
  `latest-messages?limit=`), `src/app/explorer/components/MessageTableBody.tsx`
  (`messages?limit=&status=sent&only_parsed=true` and `messages?limit=&status=received&order_by=destination_timestamp`),
  `LiveApps.tsx` and `MessagesDelivered.tsx` (`stats`).
- **cli**: `commands/ffs.py` calls `messages?source_chain=&nonce=` and reads `status`, `destination_chain`,
  `source`, `destination`, `contents`.

Things those consumers rely on:

- Hex fields have **no `0x` prefix**; the UI adds it.
- `parsed` is always an object (`{}` when unparsed). The UI reads `parsed.type` (`erc20_bridge` / `cat_bridge`),
  `token_symbol`, `amount_mojo`, `receiver`. `process_message` does `json.loads(message.parsed)`, so a parser
  must store a JSON object or leave the column `None`.
- `status` is `sent` / `received`. Timestamps are unix seconds.
- `/stats` flattens every `kv_store` key into the top level next to `total_messages`, `messages_to_chia`,
  `messages_from_chia`. The UI reads `<SYMBOL>_locked` and `<SYMBOL>_total_volume` by token symbol.
  Symbols repeat across chains (`USDC`, `milliETH`, `XCH`), so those counters are summed across chains.
  Renaming a `symbol` in config starts a new counter and orphans the old one.

## Config and environments

- `config.json` in the working directory is the active config; it is git-ignored. Mainnet and testnet are
  selected purely by which file is copied there (`WATCHER_CONFIG` in Docker, default mainnet).
- Env: `XCH_RPC_URL`, `ETH_RPC_URL`, `BSE_RPC_URL` (required; Chia one is an HTTP full-node-style RPC such as
  Coinset), optional `ETH_WS_RPC_URL` / `BSE_WS_RPC_URL` (otherwise derived from the HTTP URL in
  `getWebsocketUrl`), and `BIND_ADDRESS` for the API (default `0.0.0.0:8000`).
- RPC providers: Coinset for `xch`, Alchemy **pay-as-you-go** for `eth`/`bse` (the Free tier caps `eth_getLogs`
  at 10 blocks). An EVM provider needs HTTP plus WebSocket `eth_subscribe`, `eth_getLogs` over `max_block_range`
  blocks, and historical state reads; Coinbase CDP Node and public Base RPC have no WebSocket. See README.
- Most commits are token listings: one entry appended to the `tokens` array of the `["bse", "xch"]`
  `catbridge` parser in `config.mainnet.json`, PR titled `Add [SYMBOL]`
  (process in `docs/users/creating-a-new-wrapped-cat.md`). Token `contract` matching is case-insensitive.
- Portal and bridge addresses in the config files should agree with `docs/developers/contract-addresses.md`.

## Build and deploy

- `Dockerfile` builds `FROM` the CLI image pinned **by digest**, symlinks `/app` to `/srv/cli` so `../cli`
  resolves, and runs as uid 10001 in `/data` (mount a volume there for `data.db`). One image, two commands:
  default `python /srv/watcher/watcher.py`, or `python /srv/watcher/api.py`.
- `docker-entrypoint.sh` overwrites `/data/config.json` from `$WATCHER_CONFIG` on every start.
- Dependencies are pinned in **three** places that can drift: the `pip install` line in `Dockerfile`,
  `README.md`, and whatever the CLI image already ships (chia, sqlalchemy).
- `.github/workflows/build.yml` builds amd64+arm64 on every push to `master` and every PR, and **pushes to
  `ghcr.io/warpdotgreen/watcher`** (tags: branch, `pr-N`, `sha-…`) for same-repo PRs. It runs no tests.
- `.dockerignore` excludes `tests/`, `.env*`, `data.db`, `config.json`.

## Do not

- Do not run `watcher.py` against a production `data.db` copy you care about, or commit `data.db`,
  `config.json`, or `.env*`.
- Do not change column types/names on existing tables without a written migration plan for the live DB.
- Do not rename or remove fields in `process_message`, `/stats` keys, or query parameters without updating
  warp-ui and `cli/commands/ffs.py`.
- Do not bump the `CLI_IMAGE` digest or dependency pins as a drive-by.
- Do not change `min_height`, portal addresses, `portal_launcher_id`, `bridging_puzzle_hash`, or
  `portal_impl_codehash` unless that is the task; they decide what gets indexed.
- Do not add logging that prints RPC URLs.
