# warp.green Watcher
[warp.green](https://warp.green) cross-chain messaging protocol watcher API (that means no frontend).

## Install & Run

Create virtual environment:
```bash
python3 -m venv venv
. ./venv/bin/activate
```

Install dependencies:
```bash
pip install --extra-index-url https://pypi.chia.net/simple/ chia-blockchain==2.2.0
pip install python-dotenv==1.0.1
pip install sqlalchemy==2.0.29
pip install web3==6.17.2
pip install fastapi==0.110.2
pip install hypercorn==0.16.0
pip install nostr-sdk==0.32.1
```

Create config:
```bash
cp config.mainnet.json config.json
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

Why Alchemy pay-as-you-go: the Alchemy Free tier caps `eth_getLogs` at a 10-block range, which turns each
30 s retry pass into ~15 calls and uses up the free allowance within days. On PAYG, expected usage with the
current timings is roughly 19M compute units a month for both chains, about $0–10/month (estimate; almost all
of it is fixed polling, not message traffic).

Not suitable:

- **Coinbase Developer Platform (CDP) Node** for Base: HTTPS works, but it has no WebSocket endpoint and
  `eth_subscribe` is denied.
- **Public Base RPC** (`mainnet.base.org`): no WebSocket, and `eth_getLogs` is rate-limited.

Infura also works, but its free tier (3M credits/day) is below the watcher's fixed polling for eth + bse.
