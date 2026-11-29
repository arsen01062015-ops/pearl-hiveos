#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
source ./h-manifest.conf
exec python3 ./hiveos.py run "$CUSTOM_CONFIG_FILENAME" "$CUSTOM_LOG_BASENAME.log"
