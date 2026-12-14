#!/usr/bin/env bash
# Prints the spec folder the tests read: $ESDM_EXTENSIONS if set, else a copy (never edited) of the
# esdm-extensions checkout beside this repo at the tag this generator is pinned to, made if missing.
set -euo pipefail
tag=v0.3.1
[ -z "${ESDM_EXTENSIONS:-}" ] || { echo "$ESDM_EXTENSIONS"; exit 0; }
ws="$(cd "$(dirname "$0")/../.." && pwd)"
pin="$ws/esdm-extensions-pin/$tag"
if [ ! -d "$pin/esdm-extensions" ]; then
    mkdir -p "$pin"
    tmp="$(mktemp -d "$pin/.esdm-extensions.XXXXXX")"
    git -C "$ws/esdm-extensions" archive "$tag" | tar -x -C "$tmp"
    chmod -R a+rX "$tmp"
    mv "$tmp" "$pin/esdm-extensions"
fi
# Scenario models are relative to the spec folder's parent; some name a generator's examples.
for sibling in "$ws"/esdm-2-*/; do
    name="$(basename "$sibling")"
    [ -e "$pin/$name" ] || ln -s "../../$name" "$pin/$name"
done
echo "$pin/esdm-extensions"
