#!/bin/sh
# Records what the TypeScript runtime sends for generated calls, for
# internal/offline's parity test. Needs a LobeHub checkout with dependencies
# installed, at the revision in scripts/oss-revision.
#   scripts/record-parity.sh <lobehub checkout> [seed] [calls per api type] [output directory]
set -eu
cd "$(dirname "$0")/.."
root=$(cd "$1" && pwd)
seed=${2:-1}
count=${3:-120}
blobs=internal/offline/testdata/blobs
out=${4:-internal/offline/testdata}
tsx() { "$root/node_modules/.bin/tsx" --tsconfig "$root/tsconfig.json" "$@"; }
tsx scripts/export-model-catalog.mts "$root" > internal/provider/catalog.json
vectors=internal/provider/testdata
if [ "$#" -ge 4 ]; then vectors=$out; fi
mkdir -p "$vectors"
tsx scripts/record-vectors.mts "$root" "$seed" "$((count * 5))" > "$vectors/vectors.jsonl"
for api in ${PARITY_APIS:-anthropic}; do
  tsx scripts/generate-calls.mts "$api" "$seed" "$count" "$blobs" > "$out/$api.calls.jsonl"
  tsx scripts/record-requests.mts "$root" "$out/$api.calls.jsonl" "$blobs" > "$out/$api.requests.jsonl"
done
