#!/usr/bin/env bash
# Regenerate every local-tier table: experiments/local-tiers/run.sh DATA_DIR [STAGE...]
#
# DATA_DIR is a directory outside the repository. The three Mooncake traces
# are downloaded into DATA_DIR/mooncake at the pinned commit if absent, and
# their SHA-256 is checked every run. Converted traces and filter outputs go
# under DATA_DIR; tables go to experiments/local-tiers/results/. With no
# STAGE, every stage runs in order.
set -euo pipefail

MOONCAKE_COMMIT=7edef3e44903c6414ce0ad900871b7caec9c05dd
BAILIAN_COMMIT=5f7439c51ec248a0c585f7d90a41a6f57773b912
HERE="$(cd "$(dirname "$0")" && pwd -P)"
ROOT="$(cd "$HERE/../.." && pwd -P)"
DATA="${1:?usage: run.sh DATA_DIR [STAGE...]}"
shift
STAGES=("$@")
if [ ${#STAGES[@]} -eq 0 ]; then
  STAGES=(prepare examples controls sweep cpugpu gpu instances perinst a1 a1g a5 a5x a5p
          diag sizes summary a1c stranded session revisit quick)
fi

# The absolute physical path DATA_DIR names, without creating anything: the
# deepest existing ancestor resolved with pwd -P, then the components that do
# not exist yet. A missing component of "." or ".." is refused.
resolve() {
  local p="$1" rest="" b
  case "$p" in /*) ;; *) p="$PWD/$p" ;; esac
  while [ ! -d "$p" ]; do
    b="$(basename "$p")"
    case "$b" in .|..) return 1 ;; esac
    rest="/$b$rest"
    p="$(dirname "$p")"
  done
  p="$(cd "$p" && pwd -P)" || return 1
  printf '%s%s\n' "${p%/}" "$rest"
}
if ! DATA="$(resolve "$DATA")"; then
  echo "DATA_DIR: cannot resolve the path" >&2; exit 1
fi
case "$DATA" in ""|/|//) echo "DATA_DIR must not be /" >&2; exit 1 ;; esac
case "$DATA/" in
  "$ROOT"/*) echo "DATA_DIR must be outside the repository: $DATA" >&2; exit 1 ;;
esac
# On a case-insensitive file system the string test above misses a path that
# differs from ROOT only in letter case, so also compare every existing
# ancestor of DATA_DIR with ROOT by device and inode.
p="$DATA"
while :; do
  if [ -e "$p" ] && [ "$p" -ef "$ROOT" ]; then
    echo "DATA_DIR must be outside the repository: $DATA" >&2; exit 1
  fi
  [ "$p" = "/" ] && break
  p="$(dirname "$p")"
done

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

# The Qwen-Bailian files for the session stage (CACHESIM-78), Git LFS.
BAILIAN_COMMIT=5f7439c51ec248a0c585f7d90a41a6f57773b912
for s in "${STAGES[@]}"; do
  [ "$s" = session ] || continue
  mkdir -p "$DATA/bailian"
  while read -r sha name; do
    f="$DATA/bailian/$name"
    if [ ! -f "$f" ]; then
      curl -sSfL -o "$f" \
        "https://media.githubusercontent.com/media/alibaba-edu/qwen-bailian-usagetraces-anon/$BAILIAN_COMMIT/$name"
    fi
    echo "$sha  $f" | shasum -a 256 -c - >/dev/null
  done <<'EOF'
07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17 qwen_traceA_blksz_16.jsonl
41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906 qwen_thinking_blksz_16.jsonl
3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff qwen_coder_blksz_16.jsonl
EOF
done

for s in "${STAGES[@]}"; do
  echo "== $s" >&2
  if [ "$s" = stranded ]; then
    /usr/bin/python3 -I "$HERE/stranded.py" "$DATA" "$BIN"
  elif [ "$s" = session ]; then
    /usr/bin/python3 -I "$HERE/session_eviction.py" all "$DATA" "$BIN"
  elif [ "$s" = revisit ]; then
    # Qwen-Bailian files (Git LFS) at the pinned commit; revisit.py checks
    # their SHA-256.
    mkdir -p "$DATA/bailian"
    for f in qwen_traceA qwen_traceB qwen_thinking qwen_coder; do
      if [ ! -f "$DATA/bailian/${f}_blksz_16.jsonl" ]; then
        curl -sSfL -o "$DATA/bailian/${f}_blksz_16.jsonl" \
          "https://media.githubusercontent.com/media/alibaba-edu/qwen-bailian-usagetraces-anon/$BAILIAN_COMMIT/${f}_blksz_16.jsonl"
      fi
    done
    /usr/bin/python3 -I "$HERE/revisit.py" "$DATA" "$BIN"
  elif [ "$s" = quick ]; then
    # Qwen-Bailian files (Git LFS) at the pinned commit; quick_demotion.py
    # records their SHA-256 (results/quick-demotion-inputs.csv).
    mkdir -p "$DATA/bailian"
    for f in qwen_traceA qwen_traceB qwen_thinking qwen_coder; do
      if [ ! -f "$DATA/bailian/${f}_blksz_16.jsonl" ]; then
        curl -sSfL -o "$DATA/bailian/${f}_blksz_16.jsonl" \
          "https://media.githubusercontent.com/media/alibaba-edu/qwen-bailian-usagetraces-anon/$BAILIAN_COMMIT/${f}_blksz_16.jsonl"
      fi
    done
    /usr/bin/python3 -I "$HERE/quick_demotion.py" all "$DATA" "$BIN"
    /usr/bin/python3 -I "$HERE/quick_demotion.py" diag "$DATA" "$BIN"
  else
    /usr/bin/python3 -I "$HERE/run.py" "$s" "$DATA" "$BIN"
  fi
done
