#!/bin/sh
# Refresh the active config from WATCHER_CONFIG, then run the given command in /data.
set -eu
cp "${WATCHER_CONFIG}" ./config.json
exec "$@"
