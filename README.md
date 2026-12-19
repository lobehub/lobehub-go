# LobeHub Go

Standalone execution worker and Agent Gateway for the native loop. This first
slice handles a single text model stream. The host owns history, permissions,
accounting and turn settlement. No Cloudflare account or database credential
is needed by either binary.

## Run locally

Use Go 1.26 or the two targets in the Dockerfile. Use a compatible LobeHub
checkout with its server and model adapter enabled. The public schema revision
in [scripts/oss-revision](scripts/oss-revision) pins the wire types only.
Existing conversations continue using the original gateway. Expose only the
browser route through the public ingress, over WSS. Protect internal RPCs and
the publisher with a private network and TLS outside a local machine.

Generate three independent random secrets of at least 32 bytes. Configure
each process with only its own secrets. Never expose them in client config.

| Variable | Used by | Meaning |
| --- | --- | --- |
| `LOOP_SERVICE_TOKEN` | Host, adapter, worker | Authorization for internal Connect calls |
| `LOOP_GATEWAY_SERVICE_TOKEN` | Worker, gateway | Publish to this gateway only |
| `LOOP_GATEWAY_JWT_SECRET` | Host, gateway | Short-lived browser tickets |
| `LOOP_HOST_URL` | Worker | Host base URL, e.g. `http://127.0.0.1:3010` |
| `LOOP_ADAPTER_URL` | Worker | Adapter base URL, defaults to the host |
| `LOOP_GATEWAY_INTERNAL_URL` | Worker | Private gateway HTTP(S) base, e.g. `http://127.0.0.1:8081` |
| `LOOP_WORKER_ADDR` | Worker | Listen address, defaults to `:8080` |
| `LOOP_JOURNAL` | Worker | Private writable file, defaults to `data/dispatch.db` or `/journal/dispatch.db` in Docker |
| `LOOP_CONCURRENCY` | Worker | Concurrent turns, defaults to 8 |
| `LOOP_GATEWAY_ADDR` | Gateway | Listen address, defaults to `:8081` |
| `LOOP_GATEWAY_ALLOWED_ORIGINS` | Gateway | Comma-separated exact browser origins including scheme and port |
| `LOOP_GATEWAY_URL` | Host | Browser-facing gateway base used by the v2 mux |
| `LOOP_WORKER_URL` | Host | Worker base URL |

Configure the host's deployment identifier and test user and agent allowlists
before sending a new conversation. Use a separate terminal for each service.

```sh
go run ./cmd/gateway
go run ./cmd/worker
```

Each service exposes `GET /healthz` and `GET /readyz`. The worker accepts
`POST /lobehub.loop.v1.DispatchService/Wake` privately. The gateway accepts
browser subscriptions on `/v2/ws` and authenticated worker connections on
`/internal/v1/publish`. Do not log request queries containing tickets.

```sh
docker build --target gateway -t loop-gateway .
docker build --target worker -t loop-worker .
```

Run a single worker per private persistent journal volume. The image runs as
UID 65532. Mount a writable volume at `/journal` and protect it as sensitive
data. The journal can contain uncommitted model output. Do not put it on an
ephemeral container filesystem for a deployment. A wake is acknowledged after
the job is durable. A lost commit response retries the same commit. Recovery
from an uncertain model dispatch reports interruption rather than duplicating
the call. A terminal gateway event follows host acknowledgement. The separate
gateway keeps a bounded, in-memory replay window. After a gap or restart, the
client must use the host's persisted conversation.

## Verify

```sh
go test -race ./...
go vet ./...
# Optional product-client test with Bun and an installed, compatible checkout
LOBEHUB_CHECKOUT="$PWD/../lobehub" go test ./internal/gateway -run TestProductMux -count=1
```

To regenerate Go bindings, install protoc and run
`scripts/generate-proto.sh`. For a coordinated protocol change pass a
local checkout as its first argument and update `scripts/oss-revision` to
the public commit containing the matching schema. The generator installs
pinned Go plugins in a temporary directory.
