#!/usr/bin/env bash
# Regenerate every T7 table: experiments/local-tiers/run.sh DATA_DIR [STAGE...]
#
# DATA_DIR is a directory outside the repository. The three Mooncake traces
# are downloaded into DATA_DIR/mooncake at the pinned commit if absent, and
# their SHA-256 is checked every run. Converted traces and filter outputs go
# under DATA_DIR; tables go to experiments/local-tiers/results/. With no
# STAGE, every stage runs in order.
set -euo pipefail

MOONCAKE_COMMIT=7edef3e44903c6414ce0ad900871b7caec9c05dd
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
DATA="${1:?usage: run.sh DATA_DIR [STAGE...]}"
shift
STAGES=("$@")
if [ ${#STAGES[@]} -eq 0 ]; then
  STAGES=(prepare examples controls sweep gpu instances a1 a5 a5x diag summary)
fi

case "$(cd "$(dirname "$DATA")" 2>/dev/null && pwd)/" in
  "$ROOT"/*) echo "DATA_DIR must be outside the repository" >&2; exit 1 ;;
esac

mkdir -p "$DATA/mooncake"
while read -r sha name; do
  f="$DATA/mooncake/$name"
  if [ ! -f "$f" ]; then
    curl -sSfL -o "$f" \
      "https://raw.githubusercontent.com/kvcache-ai/Mooncake/$MOONCAKE_COMMIT/FAST25-release/traces/$name"
  fi
  echo "$sha  $f" | shasum -a 256 -c - >/dev/null
done <<'EOF'
b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df conversation_trace.jsonl
48a2db1a13d3bc05e6330140c64f604ba366df20d3c9e128b5c35a01c1fa5f71 toolagent_trace.jsonl
bd070915a98fc0ed264d7cfef2ce746002eb3076a695ec31ba2674c0111ec131 synthetic_trace.jsonl
EOF

export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
(cd "$ROOT" && cargo build --release -q -p cachesim-rs)
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/release/cachesim"

for s in "${STAGES[@]}"; do
  echo "== $s" >&2
  /usr/bin/python3 -I "$HERE/run.py" "$s" "$DATA" "$BIN"
done
