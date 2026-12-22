# LobeHub Go

The standalone worker, Agent Gateway and Device Hub run the native agent loop.
The host owns conversation history, permissions, accounting, object storage
and settlement. A worker negotiates capabilities before processing an execution
plan. The original single-stream protocol remains available for older hosts.
Neither binary requires Cloudflare or direct database credentials.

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
| `LOOP_WORKER_METRICS_TOKEN` | Worker, monitoring | Optional dedicated read-only credential for private metrics |
| `LOOP_GATEWAY_ADDR` | Gateway | Listen address, defaults to `:8081` |
| `LOOP_GATEWAY_ALLOWED_ORIGINS` | Gateway | Comma-separated exact browser origins including scheme and port |
| `LOOP_GATEWAY_URL` | Host | Browser-facing gateway base used by the v2 mux |
| `LOOP_WORKER_URL` | Host | Worker base URL |
| `LOOP_DEPLOYMENT_ID` | Host, participating workers and replicated gateways | Stable deployment identity for pending work |
| `LOOP_CHECKPOINT_REDIS_URL` | Worker | Durable execution Redis required for new turns, [cross-worker recovery](docs/worker.md#cross-worker-recovery), private Redis over TLS |
| `LOOP_ENABLED_USERS`, `LOOP_ENABLED_AGENTS` | Host | Comma-separated rollout lists for enabling the settings |
| `LOOP_GATEWAY_ADMIN_TOKEN` | Gateway, operator | Optional private admin credential |
| `LOOP_ADMIN_TOKEN` | Host, operator | Separate credential for persistent administrative commands |
| `LOOP_DEVICE_GATEWAY_URL` | Host | Device-facing base for the new route |
| `LOOP_DEVICE_JOURNAL` | Gateway | Private device journal, e.g. `/journal/devices.db` |
| `LOOP_DEVICE_RECEIPT_TOKEN` | Host, standalone gateway | Authenticated asynchronous device receipts |
| `LOOP_DEVICE_GRANT_TOKEN` | Host, device gateway | Optional independent credential to check shared Workspace terminal grants |

Configure the host's deployment identifier and test user and agent allowlists
before sending a new conversation. With the current v1 host, explicitly
setting either list to the empty string disables new configuration selections
and keeps the gateway available to existing bindings. Previously selected
Agent defaults still apply. Use a separate terminal for each service.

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

Run one worker per private persistent journal volume. To transfer work
between workers, give each process a separate journal and configure the
same checkpoint deployment and endpoint on every participating worker. The image runs as
UID 65532. Mount a writable volume at `/journal` and protect it as sensitive
data. The journal can contain uncommitted model output. Do not put it on an
ephemeral container filesystem for a deployment. A wake is acknowledged after
the job is durable. A lost commit response retries the same commit. Recovery
from an uncertain model dispatch reports interruption rather than duplicating
the call. A terminal gateway event follows host acknowledgement. The separate
gateway keeps a bounded, in-memory replay window. After a gap or restart, the
client must use the host's persisted conversation.

## Durable control and temporary projections

Use a dedicated, private Redis 7+ with durable writes, no eviction and enough
headroom for concurrent working sets. Use `rediss://` outside loopback. Keep
it separate from the legacy Upstash service. For a disposable local test:

```sh
docker run --rm -p 127.0.0.1:16388:6379 redis:7-alpine \
  redis-server --appendonly yes --appendfsync always --maxmemory-policy noeviction
export LOOP_CHECKPOINT_REDIS_URL=redis://127.0.0.1:16388/0
export LOOP_DEPLOYMENT_ID=local
```

On a new turn the host requires `control.redis.v1`. The worker stores a
ten-minute preparation with a scoped request digest. The host then commits
the input, cursor and delivery together in Postgres. Only a matching delivery
can advance the signed Redis head. A lost response retries that delivery.
An expired preparation can be restored only from the current business head.
The legacy single-stream protocol still works with Redis disabled.

The worker reads at most 32 consecutive signed commands on an inbox wake.
Sync checks the exact generation, epoch, revision and sequence before using
them. Missing commands, tool receipts and stale projections use the host
read path. Park and Commit release the command copy. Control state expires
after 30 minutes idle or 24 hours absolute. Neither this copy nor a debug
trace is required for a user to see their messages or resolve an approval.
Use `LOOP_TEST_REDIS_URL` with a disposable loopback database to include
concurrency, isolation, crash recovery and cleanup tests in `scripts/check.sh`.

## Tool execution and recovery

Configure `LOOP_DEVICE_JOURNAL`, `LOOP_DEVICE_RECEIPT_TOKEN` and `LOOP_HOST_URL`
on the gateway together to run the standalone device authority. Use a second
persistent volume for the device journal. A connected device does not allocate
a worker slot. The host issues short-lived device and terminal tickets. Publish
the device routes only on the device-facing ingress. Keep `/internal/` private.

The host records proposals, claims, approval decisions and receipts. A parked
operation drops its publisher and yields its worker slot. Wake targets survive
a race with park. Commands arriving before settlement are reconciled against
the original history revision and accepted sequence. A grant stays inside the
executor path. Restricted views receive only status and revision notifications
and must reauthorize through the host to fetch persisted content.

For full diagnostics enable tracing and private object storage on the host.
The worker journals step records independently of the provider requests, then
ships them to `TraceService`. Trace gaps remain explicit. No historical trace
is read to resume a turn. Protect both journals as sensitive application data.
See [worker metrics and trace profiling](docs/worker.md) for a local test,
duration boundaries and backlog behavior.

Within a turn, `iterationNo` starts at 1. Trace JSON records the iteration
in `loop.iterationNo` and the request identity in `loop.attemptId`. A model
call, its tool call and the next model call have `stepIndex` values 0, 1, 2
and iteration numbers 1, 1, 2.

## Optional bridge routes

Omit all bridge settings for a standalone installation. Either role can instead
use a WebSocket peer. Provide each configured role with its own secret of at
least 32 bytes and a route version matching the peer. Non-local URLs require
WSS. The connection opens on demand and closes after the last active stream
and the short idle grace period.

| Role | URL | Secret | Version (default 1) |
| --- | --- | --- | --- |
| Agent | `LOOP_AGENT_BRIDGE_URL` | `LOOP_AGENT_BRIDGE_TOKEN` | `LOOP_AGENT_BRIDGE_VERSION` |
| Device | `LOOP_DEVICE_BRIDGE_URL` | `LOOP_DEVICE_BRIDGE_TOKEN` | `LOOP_DEVICE_BRIDGE_VERSION` |

Point clients at the selected authority for each role. A device bridge owns
device delivery, so leave the local device journal and receipt credential off
the Go gateway in that mode. A disconnected peer cannot switch a turn to a
different authority. Keep the legacy gateway address unchanged.

The optional `/internal/v1/admin` routes expose stats, metrics, operation and
device lists, events and short-lived operation tickets. Stopping an operation
uses the host's durable command endpoint. Dropping a socket only disconnects
that session.
See [gateway deployment and routing](docs/gateway.md) for peer negotiation,
authorization, relay draining and connection limits.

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
