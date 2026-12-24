#!/bin/sh
# Records what the TypeScript runtime sends for generated calls, for
# internal/offline's parity test. Needs a LobeHub checkout with dependencies
# installed, at the revision in scripts/oss-revision.
#   scripts/record-parity.sh <lobehub checkout> [seed] [calls per api type] [output directory]
# Without an output directory it records the committed calls and replies again.
set -eu
cd "$(dirname "$0")/.."
root=$(cd "$1" && pwd)
seed=${2:-1}
count=${3:-60}
blobs=internal/offline/testdata/blobs
out=${4:-internal/offline/testdata}
tsx() { "$root/node_modules/.bin/tsx" --tsconfig "$root/tsconfig.json" "$@"; }
tsx scripts/export-model-catalog.mts "$root" > internal/provider/catalog.json
vectors=internal/provider/testdata
if [ "$#" -ge 4 ]; then vectors=$out; fi
mkdir -p "$vectors"
tsx scripts/export-error-patterns.mts "$root" > internal/provider/error_patterns.json
tsx scripts/record-vectors.mts "$root" "$seed" "$((count * 5))" > "$vectors/vectors.jsonl"
if [ "$#" -lt 4 ]; then
  tsx scripts/record-costs.mts "$root" "$seed" 1 > "$vectors/costs.jsonl"
  tsx scripts/record-signatures.mts "$root" > "$vectors/signatures.jsonl"
  tsx scripts/record-copilot.mts "$root" > "$vectors/copilot.jsonl"
  tsx scripts/record-upstream.mts "$root" > internal/upstream/testdata/upstream.jsonl
  # sharp rounds differently on other machines.
  if [ "$(node -p process.arch)" = x64 ]; then
    tsx scripts/record-images.mts "$root" > internal/picture/testdata/images.jsonl
  else
    echo "Kept the recorded images, which need x86-64" >&2
  fi
else
  EVERY_MODEL=1 tsx scripts/record-costs.mts "$root" "$seed" 12 > "$vectors/costs.jsonl"
fi
record() {
  if [ "$out" != internal/offline/testdata ]; then
    tsx scripts/generate-calls.mts "$1" "$seed" "$count" "$blobs" > "$out/$1.calls.jsonl"
  fi
  tsx scripts/record-requests.mts "$root" "$out/$1.calls.jsonl" "$blobs" > "$out/$1.requests.jsonl"
}
# Four at a time.
running=0
for api in ${PARITY_APIS:-anchoring anthropic bedrock cloudflare azure openai openai-flex azureopenai deepseek moonshot minimax zhipu qwen xai meta volcengine xiaomimimo google vertexai vendors gateways subscriptions opencode others}; do
  record "$api" &
  running=$((running + 1))
  if [ "$running" -eq 4 ]; then wait; running=0; fi
done
wait
# How responses are read.
for api in ${REPLY_SETS:-chat messages long-steps responses google azure bedrock long-steps-aws cloudflare vendors vendor-google vendor-messages vendor-responses ollama huggingface}; do
  if [ "$out" != internal/offline/testdata ]; then
    tsx scripts/generate-replies.mts "$api" "$seed" "$((count * 10))" > "$out/$api.replies.jsonl"
  fi
  tsx scripts/record-replies.mts "$root" "$out/$api.replies.jsonl" > "$out/$api.events.jsonl"
done
