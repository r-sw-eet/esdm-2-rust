#!/usr/bin/env bash
# C4 conformance: a Rust target (rust-esdb by default, --target rust-postgres) against the golden answers in ../esdm-extensions/conformance.
# Boots the app's compose stack with only the api service published, on host port 1815x
# (rust's slice of the family's port budget; app N of a run gets 18150 + N).
#
#   scripts/conformance.sh --app-dir reference/todo --force todo
#   scripts/conformance.sh --keep --app-dir <generated app> todo   # leave the stack up
#   scripts/conformance.sh --record --app-dir <generated app> users  # observe only, no compare
set -euo pipefail
cd "$(dirname "$0")/.."
export ESDM_EXTENSIONS="$(scripts/spec-pin.sh)"

exec cargo run --quiet --release -p esdm-conformance -- "$@"
