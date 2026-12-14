#!/usr/bin/env bash
# Both conformance levels for this repo's targets: C4 (golden replay, scripts/conformance.sh) per app, then
# level 2 (load conformance, `esdm-bench conform` from ../esdm-bench) per target and app.
#
#   scripts/conformance-full.sh                    # todo directory search library external-systems courses
#   scripts/conformance-full.sh library search     # only these apps
#   L2_ONLY=1 scripts/conformance-full.sh library  # skip C4
#
# Exit 0 when both levels pass, 1 when a check fails, 2 when the bench cannot be built.
set -uo pipefail
cd "$(dirname "$0")/.."
REPO="$(pwd)"
BENCH="${ESDM_BENCH:-$REPO/../esdm-bench}"
export ESDM_EXTENSIONS="$(scripts/spec-pin.sh)"
EXTENSIONS="$ESDM_EXTENSIONS"
TARGETS=(rust-esdb rust-postgres)
APPS=("$@")
[ ${#APPS[@]} -gt 0 ] || APPS=(todo directory search library external-systems courses)
fail=0

# The bench and C4 both run the generator binary from target/debug.
cargo build --quiet -p esdm2rust --bin esdmgen || exit 2
if [ -z "${L2_ONLY:-}" ]; then
  for t in "${TARGETS[@]}"; do
    for app in "${APPS[@]}"; do
      # C4 runs against an app generated from the model the scenario names.
      scenario="$EXTENSIONS/conformance/scenarios/$app.yaml"
      from() { sed -n "s|^$1: *|$EXTENSIONS/../|p" "$scenario"; }
      out="$REPO/target/c4/apps/$app"
      mkdir -p "$out"
      args=(generate "$out" --target "$t" --model "$(from model)" --out "$out")
      wiring="$(from wiring)"
      [ -z "$wiring" ] || args+=(--wiring "$wiring")
      target/debug/esdmgen "${args[@]}" >"$out/$t.log" 2>&1 || { cat "$out/$t.log"; fail=1; continue; }
      scripts/conformance.sh --target "$t" --force --app-dir "$out/$t" "$app" || fail=1
    done
  done
fi

# Level 2 knows these apps; the others have C4 only.
l2=()
for app in "${APPS[@]}"; do
  case "$app" in todo|directory|search|library|external-systems) l2+=("$app") ;; esac
done
if [ ${#l2[@]} -gt 0 ]; then
  [ -x "$BENCH/target/release/esdm-bench" ] || (cd "$BENCH" && cargo build --release) || exit 2
  for t in "${TARGETS[@]}"; do
    (cd "$BENCH" && ./target/release/esdm-bench conform --target "$t" --app "$(IFS=,; echo "${l2[*]}")") || fail=1
  done
fi
exit $fail
