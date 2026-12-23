#!/bin/sh
# Records what the decision rules of the TypeScript runtime answer, as the
# reference for internal/rules. Needs a LobeHub checkout with dependencies
# installed, at the revision in scripts/oss-revision.
#   scripts/record-rules.sh <lobehub checkout> [seed] [rounds] [output directory]
set -eu
cd "$(dirname "$0")/.."
root=$(cd "$1" && pwd)
seed=${2:-1}
rounds=${3:-20}
out=${4:-internal/rules/testdata}
mkdir -p "$out"
export TZ=UTC LC_ALL=en_US.UTF-8
for area in ${RULE_AREAS:-$(cd scripts/rules && ls record-*.cts | sed 's/record-//; s/\.cts//')}; do
  "$root/node_modules/.bin/tsx" --tsconfig "$root/tsconfig.json" "scripts/rules/record-$area.cts" "$root" "$seed" "$rounds" > "$out/$area.jsonl.gz"
done
