#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
go mod verify
unformatted=$(gofmt -l cmd internal)
if [ -n "$unformatted" ]; then
  echo "Run gofmt on these files:" >&2
  echo "$unformatted" >&2
  exit 1
fi
go vet ./...
go test -race ./...
if [ "${1:-}" = "--images" ]; then
  docker build --target worker .
  docker build --target gateway .
fi
