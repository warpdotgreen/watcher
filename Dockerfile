# warp.green watcher: one image, two processes.
#   collector (default): python /srv/watcher/watcher.py
#   explorer API:        python /srv/watcher/api.py   (BIND_ADDRESS, default 0.0.0.0:8000)
#
# The watcher imports the CLI's spend policy from a sibling `cli` folder
# (watchers/cli_policy.py resolves ../cli) and needs the CLI's compiled
# artifacts, so it builds on the CLI image (/app, `npx hardhat compile` done).
# Pinned to the multi-arch (amd64 + arm64) CLI image built by warpdotgreen/cli#29,
# so this image does not depend on (or change with) cli:master, which validators use.
ARG CLI_IMAGE=ghcr.io/warpdotgreen/cli@sha256:12663bf4b6d10c1321100842e3b4049c1779341ecbbcf326626f24eb04684c1e
FROM ${CLI_IMAGE}

RUN pip install --no-cache-dir \
      python-dotenv==1.0.1 \
      web3==6.17.2 \
      fastapi==0.110.2 \
      hypercorn==0.16.0 \
      nostr-sdk==0.32.1

COPY . /srv/watcher
RUN ln -s /app /srv/cli \
 && chmod +x /srv/watcher/docker-entrypoint.sh \
 && useradd --uid 10001 --create-home warp \
 && mkdir -p /data && chown warp:warp /data

# data.db and the active config.json live in the working directory (mount a volume at /data).
WORKDIR /data
USER 10001

# WATCHER_CONFIG is copied to /data/config.json on every start, so token list
# updates in the image (or a mounted ConfigMap) always apply.
# RPCs: XCH_RPC_URL, ETH_RPC_URL, BSE_RPC_URL (optional ETH_WS_RPC_URL, BSE_WS_RPC_URL).
ENV WATCHER_CONFIG=/srv/watcher/config.mainnet.json \
    BIND_ADDRESS=0.0.0.0:8000 \
    PYTHONUNBUFFERED=1

EXPOSE 8000
ENTRYPOINT ["/srv/watcher/docker-entrypoint.sh"]
CMD ["python", "/srv/watcher/watcher.py"]
