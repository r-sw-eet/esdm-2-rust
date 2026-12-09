#!/usr/bin/env bash
# Copies the shared vectors and example models of the family repository into tests/family, byte for byte.
# `check` compares instead. Usage: scripts/family.sh sync|check [path of esdm-extensions]
set -euo pipefail
cd "$(dirname "$0")/.."
from="${2:-${ESDM_EXTENSIONS:-../esdm-extensions}}"
to=crates/esdm2rust/tests/family

case "${1:-}" in
    sync)
        rm -rf "$to"
        mkdir -p "$to/vectors" "$to/examples"
        cp "$from"/blueprint/vectors/*.json "$to/vectors/"
        cp -r "$from"/examples/*/ "$to/examples/"
        ;;
    check)
        diff -r -x README.md "$from/blueprint/vectors" "$to/vectors"
        for example in "$from"/examples/*/; do diff -r "$example" "$to/examples/$(basename "$example")"; done
        ;;
    *) echo "usage: family.sh sync|check [esdm-extensions]" >&2; exit 64 ;;
esac
