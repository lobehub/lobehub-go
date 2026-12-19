#!/bin/sh
# Real sockets, no access to the host's ephemeral port range, network or secrets.
set -eu
cd "$(dirname "$0")/.."
work=$(mktemp -d /tmp/loop-load.XXXXXX)
trap 'rm -f "$work/gateway.test"; rmdir "$work"' EXIT
case "$(docker info --format '{{.Architecture}}')" in
  aarch64|arm64) arch=arm64 ;;
  x86_64|amd64) arch=amd64 ;;
  *) echo "Unsupported container architecture" >&2; exit 2 ;;
esac
CGO_ENABLED=0 GOOS=linux GOARCH=$arch go test -c -o "$work/gateway.test" ./internal/gateway
docker run --rm --network=none --read-only --tmpfs /tmp:rw,size=256m --memory=4g --cpus=4 \
  --pids-limit=512 --ulimit nofile=65536:65536 --cap-drop ALL --security-opt=no-new-privileges \
  --mount "type=bind,source=$work/gateway.test,target=/gateway.test,readonly" \
  -e GOMAXPROCS=4 -e LOOP_LOAD_ISOLATED=1 -e LOOP_GATEWAY_LOAD="${LOOP_GATEWAY_LOAD:-10000}" \
  -e LOOP_GATEWAY_LOAD_CYCLE="${LOOP_GATEWAY_LOAD_CYCLE:-30s}" \
  --entrypoint /gateway.test "${LOOP_LOAD_IMAGE:-alpine:3.22}" \
  -test.timeout=9m -test.v -test.run='^TestGatewayIdleScale$'
