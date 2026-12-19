# warp.green Watcher
[warp.green](https://warp.green) cross-chain messaging protocol watcher API (that means no frontend).

## Install & Run

The watcher imports the spend policy from the [warpdotgreen/cli](https://github.com/warpdotgreen/cli) repo, so it needs a checkout of that repo next to this one, at `../cli`:
```bash
git clone https://github.com/warpdotgreen/cli.git ../cli
```

Create a virtual environment (Python 3.11, the version the Docker image uses):
```bash
python3.11 -m venv venv
. ./venv/bin/activate
```

Install dependencies:
```bash
pip install --extra-index-url https://pypi.chia.net/simple/ \
  chia-dev-tools==1.2.5 'setuptools<81' \
  python-dotenv==1.0.1 sqlalchemy==2.0.29 web3==6.17.2 \
  fastapi==0.110.2 hypercorn==0.16.0 nostr-sdk==0.32.1
```
`setuptools<81` is needed because `clvm` imports `pkg_resources`. With `uv pip install`, also pass `--index-strategy unsafe-best-match` (some `chiavdf` wheels are on PyPI, not `pypi.chia.net`).

Run the tests (from the repo root, no network needed):
```bash
python -m unittest
```

Create config (fill in the RPC URLs in `.env`):
```bash
cp config.mainnet.json config.json
cp .env.example .env
```

Run watcher:
```bash
python3 watcher.py
```

Run API:
```bash
python3 api.py
```

## RPC providers

`watcher.py` reads one RPC URL per network from the environment (`.env` is loaded; see `.env.example`):

| Env var | Chain | Provider |
| --- | --- | --- |
| `XCH_RPC_URL` | Chia | [Coinset](https://api.coinset.org) |
| `ETH_RPC_URL` | Ethereum | Alchemy, pay-as-you-go plan (`https://eth-mainnet.g.alchemy.com/v2/<key>`) |
| `BSE_RPC_URL` | Base | Alchemy, pay-as-you-go plan (`https://base-mainnet.g.alchemy.com/v2/<key>`) |
| `ETH_WS_RPC_URL`, `BSE_WS_RPC_URL` | | Optional. If unset, the `wss://` URL is derived from the HTTP URL (works for Alchemy and Infura). |

These URLs contain API keys. Keep them in `.env` or deploy secrets; never commit them.

An EVM provider must support:

- HTTP JSON-RPC **and** WebSocket `eth_subscribe` (`logs`). Without a WebSocket subscription the session fails
  and reconnects every 30 s, re-running catch-up each time.
- `eth_getLogs` over `max_block_range` blocks (10,000 on eth, 1,000 on bse in `config.mainnet.json`). A smaller
  provider limit still works, because the watcher keeps halving the range, but it multiplies the number of calls.
- Historical state reads (`eth_getStorageAt` / `eth_getCode` at a past block), used by the CLI spend policy.

Use Alchemy's pay-as-you-go plan: the Free tier caps `eth_getLogs` at 10 blocks, so the watcher would split every
query into many calls and run out of the free allowance within days.
