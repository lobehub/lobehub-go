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
# Exercise the Redis implementation even on machines with no system daemon.
# An explicit endpoint must point to an isolated loopback test database.
if [ -z "${LOOP_TEST_REDIS_URL:-}" ] && ! command -v redis-server >/dev/null 2>&1; then
  if ! command -v docker >/dev/null 2>&1; then
    echo "Set LOOP_TEST_REDIS_URL or install redis-server or Docker for the integration suite" >&2
    exit 1
  fi
  id=$(docker run --rm -d -p 127.0.0.1::6379 --tmpfs /data:rw,size=1g \
    "${LOOP_TEST_REDIS_IMAGE:-redis:7-alpine}" redis-server --save "" \
    --appendonly yes --appendfsync always --maxmemory-policy noeviction)
  trap 'docker stop "$id" >/dev/null 2>&1 || true' EXIT
  ready=0
  while [ "$ready" -lt 30 ]; do
    if [ "$(docker exec "$id" redis-cli ping 2>/dev/null || true)" = 'PONG' ]; then break; fi
    ready=$((ready+1))
    sleep 1
  done
  if [ "$ready" -eq 30 ]; then echo "Test Redis unavailable" >&2; exit 1; fi
  LOOP_TEST_REDIS_URL=redis://$(docker port "$id" 6379/tcp)
  export LOOP_TEST_REDIS_URL
fi
go test -race -count=1 ./...
if [ "${1:-}" = "--images" ]; then
  docker build --target worker .
  docker build --target gateway .
fi
