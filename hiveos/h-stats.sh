#!/usr/bin/env bash

pearl_hiveos_stats() {
    local directory CUSTOM_NAME CUSTOM_VERSION CUSTOM_CONFIG_FILENAME CUSTOM_LOG_BASENAME
    khs=0
    stats=null
    directory=$(dirname -- "${BASH_SOURCE[0]}")
    source "$directory/h-manifest.conf"
    IFS=$'\t' read -r khs stats < <(
        python3 "$directory/hiveos.py" stats "$CUSTOM_CONFIG_FILENAME" "$CUSTOM_VERSION"
    ) || { khs=0; stats=null; }
}
pearl_hiveos_stats
