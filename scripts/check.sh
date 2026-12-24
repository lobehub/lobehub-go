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
go vet -tags nodynamic ./...
# Exercise the real Redis and PostgreSQL even on machines that run neither.
# An explicit endpoint must point to an isolated loopback test database.
containers=
trap 'for id in $containers; do docker stop "$id" >/dev/null 2>&1 || true; done' EXIT
need_docker() {
  if ! command -v docker >/dev/null 2>&1; then
    echo "Set $1 or install Docker for the integration suite" >&2
    exit 1
  fi
}
# wait_for <container> <expected output> <command...>
wait_for() {
  container=$1 expected=$2
  shift 2
  ready=0
  while [ "$ready" -lt 30 ]; do
    if [ "$(docker exec "$container" "$@" 2>/dev/null || true)" = "$expected" ]; then return; fi
    ready=$((ready+1))
    sleep 1
  done
  echo "Test service unavailable: $*" >&2
  exit 1
}
if [ -z "${LOOP_TEST_REDIS_URL:-}" ] && ! command -v redis-server >/dev/null 2>&1; then
  need_docker LOOP_TEST_REDIS_URL
  redis=$(docker run --rm -d -p 127.0.0.1::6379 --tmpfs /data:rw,size=1g \
    "${LOOP_TEST_REDIS_IMAGE:-redis:7-alpine}" redis-server --save "" \
    --appendonly yes --appendfsync always --maxmemory-policy noeviction)
  containers="$containers $redis"
  wait_for "$redis" PONG redis-cli ping
  LOOP_TEST_REDIS_URL=redis://$(docker port "$redis" 6379/tcp)
  export LOOP_TEST_REDIS_URL
fi
if [ -z "${LOOP_TEST_DATABASE_URL:-}" ]; then
  need_docker LOOP_TEST_DATABASE_URL
  postgres=$(docker run --rm -d -p 127.0.0.1::5432 --tmpfs /var/lib/postgresql/data:rw,size=1g \
    -e POSTGRES_PASSWORD=test "${LOOP_TEST_POSTGRES_IMAGE:-postgres:17-alpine}")
  containers="$containers $postgres"
  # The image starts once without TCP to create its files.
  wait_for "$postgres" 1 psql -h 127.0.0.1 -U postgres -Atc 'SELECT 1'
  LOOP_TEST_DATABASE_URL=postgres://postgres:test@$(docker port "$postgres" 5432/tcp)/postgres
  export LOOP_TEST_DATABASE_URL
fi
# Two packages at a time: more slow each other down until tests with a time limit fail.
go test -race -p 2 -count=1 -tags nodynamic ./...
# With the large images, which take too long above.
go test -count=1 -tags nodynamic ./internal/picture/
if [ "${1:-}" = "--images" ]; then
  docker build --target worker .
  docker build --target gateway .
  docker build --target watchdog .
fi
