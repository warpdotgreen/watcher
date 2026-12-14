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
