#!/usr/bin/env bash
# Runs every test of the workspace against real stores it starts itself: the core tier, with --full both tiers.
# Other arguments go to the app tests only: part of a test name, --target rust-esdb|rust-postgres, --suite <name>, --list.
set -euo pipefail
cd "$(dirname "$0")/.."

export ESDM_EXTENSIONS="$(scripts/spec-pin.sh)"
args=()
for arg in "$@"; do
    if [ "$arg" = --full ]; then export ESDM_TEST_TIER=full; else args+=("$arg"); fi
done

if [ -z "${ESDM_IT_POSTGRES_URL:-}" ]; then
    trap 'scripts/stores.sh down' EXIT
    eval "$(scripts/stores.sh up)"
fi
if [ ${#args[@]} -eq 0 ]; then
    cargo test --workspace
else
    cargo test -p esdm2rust --test apps -- "${args[@]}"
fi
