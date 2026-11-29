#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
source hiveos/h-manifest.conf
binary=${1:-target/release/bpm}
[[ -x $binary ]] || { echo "Build the bpm binary before packaging" >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
package="$work/$CUSTOM_NAME"

install -d "$package" dist
install -m 755 "$binary" "$package/bpm"
install -m 755 hiveos/h-{config,run,stats}.sh "$package/"
install -m 644 hiveos/h-manifest.conf hiveos/hiveos.py LICENSE THIRD_PARTY_NOTICES.md HIVEOS.md "$package/"
name="$CUSTOM_NAME-$CUSTOM_VERSION.tar.gz"
tar --owner=0 --group=0 -czf "dist/$name" -C "$work" "$CUSTOM_NAME"
(cd dist && sha256sum "$name" > "$name.sha256")
