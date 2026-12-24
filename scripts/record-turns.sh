#!/bin/sh
# Records whole turns on LobeHub's own agent runtime, for the parity test of
# internal/replay: what replay-turn needs to run them again, the requests that
# were sent and the rows that were left. The models and tools are made up.
# Needs a LobeHub checkout with dependencies installed, and a Redis that may
# be written to in REDIS_URL.
#   scripts/record-turns.sh <lobehub checkout> <output directory> [seed] [random conversations] [only]
# With 0 conversations it runs the list of scenarios for every protocol.
set -eu
cd "$(dirname "$0")/.."
root=$(cd "$1" && pwd)
out=$2
seed=${3:-1}
count=${4:-0}
: "${REDIS_URL:?a Redis for the runtime}"
mkdir -p "$out/blobs"
export TZ=UTC BLOBS="$out/blobs"
export KEY_VAULTS_SECRET=eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHg=
"$root/node_modules/.bin/tsx" --tsconfig "$root/tsconfig.json" scripts/record-turns.cts "$root" "$seed" "$count" ${5:+"$5"} > "$out/$seed-$count.turns.jsonl"
