#!/usr/bin/env bash

pearl_hiveos_config() (
    local directory
    directory=$(dirname -- "${BASH_SOURCE[0]}")
    source "$directory/h-manifest.conf"
    CUSTOM_URL="${CUSTOM_URL:-}" CUSTOM_TEMPLATE="${CUSTOM_TEMPLATE:-}" \
        CUSTOM_USER_CONFIG="${CUSTOM_USER_CONFIG:-}" WORKER_NAME="${WORKER_NAME:-}" \
        python3 "$directory/hiveos.py" config "$CUSTOM_CONFIG_FILENAME"
)
pearl_hiveos_config
