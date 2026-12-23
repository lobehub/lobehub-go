#!/bin/sh
# Records the model messages LobeHub's own context engine builds for random
# conversations, for internal/contextengine's tests. Needs a LobeHub checkout
# with dependencies installed, at the revision in scripts/oss-revision.
#   scripts/record-contexts.sh <lobehub checkout> [seed] [conversations] [output file]
set -eu
cd "$(dirname "$0")/.."
root=$(cd "$1" && pwd)
testdata=internal/contextengine/testdata
# The servers run in UTC.
export TZ=UTC
tsx() { "$root/node_modules/.bin/tsx" --tsconfig "$root/tsconfig.json" "$@"; }
if [ "$#" -lt 4 ]; then
  mkdir -p "$testdata"
  tsx scripts/export-context-texts.mts "$root" > internal/contextengine/texts.json
fi
tsx scripts/record-contexts.mts "$root" "${2:-405}" "${3:-100}" | gzip -9n > "${4:-$testdata/contexts.jsonl.gz}"
