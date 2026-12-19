#!/bin/sh
# Regenerate bindings from the pinned public contract. No access to a private
# checkout is needed. Pass an OSS checkout when testing coordinated changes.
set -eu
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
ref=$(cat scripts/oss-revision)
path=lobehub/loop/v1/loop.proto
source="${1:-$tmp}"
if [ "$#" = 0 ]; then
  mkdir -p "$tmp/proto/$(dirname "$path")"
  curl -fsSL "https://raw.githubusercontent.com/lobehub/lobehub/$ref/proto/$path" -o "$tmp/proto/$path"
fi
export GOBIN="$tmp/bin"
go install "google.golang.org/protobuf/cmd/protoc-gen-go@$(go list -m -f '{{.Version}}' google.golang.org/protobuf)"
go install "connectrpc.com/connect/cmd/protoc-gen-connect-go@$(go list -m -f '{{.Version}}' connectrpc.com/connect)"
export PATH="$GOBIN:$PATH"
module=$(go list -m)
protoc -I "$source/proto" --go_out=. --go_opt=module="$module" \
  --connect-go_out=. --connect-go_opt=module="$module" "$source/proto/$path"
