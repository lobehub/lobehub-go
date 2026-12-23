#!/bin/sh
# Generates the protocol and the database queries from LobeHub's sources.
# The public revision and source digests are reviewed together. Regeneration
# never overwrites the digests. A local checkout avoids all source downloads.
set -eu
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
ref=$(cat scripts/oss-revision)
source="${1:-$tmp}"
contract=lobehub/loop/v1
sums=$PWD/scripts/oss-sources.sha256
if [ "$#" = 0 ]; then
  mkdir -p "$tmp/proto/$contract"
  while read -r digest path; do
    curl -fsSL "https://raw.githubusercontent.com/lobehub/lobehub/$ref/proto/$path" -o "$tmp/proto/$path"
  done < "$sums"
fi
(cd "$source/proto" && shasum -a 256 -c "$sums")
export GOBIN="$tmp/bin"
go install "google.golang.org/protobuf/cmd/protoc-gen-go@$(go list -m -f '{{.Version}}' google.golang.org/protobuf)"
go install "connectrpc.com/connect/cmd/protoc-gen-connect-go@$(go list -m -f '{{.Version}}' connectrpc.com/connect)"
export PATH="$GOBIN:$PATH"
module=$(go list -m)
protoc -I "$source/proto" --go_out=. --go_opt=module="$module" \
  --connect-go_out=. --connect-go_opt=module="$module" \
  --descriptor_set_out=gen/loop.pb --include_imports "$source/proto/$contract"/*.proto

# The tables belong to LobeHub. A change of a column that a query reads fails here.
cp "$source/proto/lobehub/loop/schema.sql" internal/store/schema.sql
go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1
sqlc generate
