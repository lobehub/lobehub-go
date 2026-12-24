# LobeHub Go

The standalone worker, Agent Gateway and Device Hub run the native agent loop.
The host owns conversation history, permissions, accounting, object storage
and settlement. Workers share a private Redis deployment for execution
state. Run the host, worker and adapter with compatible protocol versions.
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
| `LOOP_SERVICE_TOKEN_PREVIOUS` | Worker | Comma-separated service tokens replaced by a rotation. They only verify running and parked turns saved earlier. Keep them for at least the 24 hours a turn can wait for approval |
| `LOOP_GATEWAY_SERVICE_TOKEN` | Worker, gateway | Publish to this gateway only |
| `LOOP_GATEWAY_JWT_SECRET` | Host, gateway | Short-lived browser tickets |
| `LOOP_HOST_URL` | Worker, local device gateway | Host base URL, e.g. `http://127.0.0.1:3010` |
| `LOOP_ADAPTER_URL` | Worker | Adapter base URL, defaults to the host |
| `LOOP_GATEWAY_INTERNAL_URL` | Worker | Private gateway HTTP(S) base, e.g. `http://127.0.0.1:8081` |
| `LOOP_WORKER_ADDR` | Worker | Listen address, defaults to `:8080` |
| `LOOP_CONCURRENCY` | Worker | Concurrent turns, defaults to 8 |
| `LOOP_SHUTDOWN_GRACE` | Worker | How long answers and tools in flight may finish after SIGTERM, defaults to `10m`. The platform's own termination grace period must be longer |
| `LOOP_WORKER_METRICS_TOKEN` | Worker, monitoring | Optional dedicated read-only credential for private metrics |
| `LOOP_GATEWAY_ADDR` | Gateway | Listen address, defaults to `:8081` |
| `LOOP_GATEWAY_ALLOWED_ORIGINS` | Gateway | Comma-separated exact browser origins including scheme and port |
| `LOOP_GATEWAY_URL` | Host | Browser-facing gateway base used by the v2 mux |
| `LOOP_WORKER_URL` | Host | Worker base URL |
| `LOOP_DEPLOYMENT_ID` | Host, workers, device gateways | Stable execution namespace shared by all replicas |
| `LOOP_CHECKPOINT_REDIS_URL` | Workers, local device gateways | Required private durable Redis endpoint, TLS outside loopback |
| `LOOP_ENABLED_USERS`, `LOOP_ENABLED_AGENTS` | Host | Comma-separated rollout lists for enabling the settings |
| `LOOP_GATEWAY_ADMIN_TOKEN` | Gateway, operator | Optional private admin credential |
| `LOOP_ADMIN_TOKEN` | Host, operator | Separate credential for persistent administrative commands |
| `LOOP_DEVICE_GATEWAY_INTERNAL_URL` | Worker | Private base of the gateway that serves devices. Without it the host makes the calls of devices |
| `LOOP_DEVICE_GATEWAY_URL` | Host | Device-facing base for the new route |
| `LOOP_DEVICE_RECEIPT_TOKEN` | Host, standalone gateway | Authenticated asynchronous device receipts |

`internal/upstream` sends the model requests and reads variables of the
LobeHub server. Give the worker the values the host has:

| Variable | Meaning |
| --- | --- |
| `KEY_VAULTS_SECRET`, `KEY_VAULTS_FALLBACK_SECRET` | Open the sealed credentials of a route |
| `SSRF_ALLOW_PRIVATE_IP_ADDRESS`, `SSRF_ALLOW_IP_ADDRESS_LIST` | Private addresses that endpoints and links typed by users may reach |
| `NODE_USE_ENV_PROXY`, `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY` | HTTP proxy. Most providers use it only when the first one is `1` or `NODE_ENV` is `development` |
| `API_KEY_SELECT_MODE` | How one of several comma-separated keys is chosen |
| `ANTHROPIC_CLIENT_TIMEOUT` | How long an Anthropic endpoint may take to start its answer |

Configure the host's deployment identifier and test user and agent allowlists
before sending a new conversation. Use a separate terminal for each service.

```sh
go run ./cmd/gateway
go run ./cmd/worker
```

Each service exposes `GET /healthz` and `GET /readyz`. Restrict worker
Connect RPCs to the private network. The gateway accepts
browser subscriptions on `/v2/ws` and authenticated worker connections on
`/internal/v1/publish`. Do not log request queries containing tickets.

```sh
docker build --target gateway -t loop-gateway .
docker build --target worker -t loop-worker .
```

The images run as UID 65532 with no writable volume. Protect the Redis
database and backups as sensitive application data. They can contain
uncommitted messages and tool results. A worker publishes a terminal event
after the host acknowledges settlement. The separate gateway keeps a
bounded replay window. A gap requires a fresh authorized host view.

## The engine with its own database access

`cmd/engine` will replace `cmd/worker` and the adapter. It asks the models
itself and writes conversations to LobeHub's PostgreSQL. LobeHub Server keeps
the input of a turn and the tools. The variables above apply, except for the
ones of the adapter, `LOOP_SERVICE_TOKEN_PREVIOUS` and `LOOP_SHUTDOWN_GRACE`:
after SIGTERM answers are finished however long they take, and tools get 10
minutes. In addition there are:

| Variable | Used by | Meaning |
| --- | --- | --- |
| `LOOP_DATABASE_URL`, else `DATABASE_URL` | Engine, watchdog | LobeHub's database. Use an account of its own with the rights in [grants.sql](internal/store/grants.sql) |
| `LOOP_RELEASE` | Engine | Equal for all replicas of one rollout. Turns that a replica leaves behind avoid its release for a while |
| `LOOP_LOBEHUB_VERSION` | Engine | Version of LobeHub Server, which some providers are told |
| `LOOP_HOSTED` | Engine | `1` for a deployment that serves strangers |
| `LOOP_TRACE_S3_*` | Engine | Private bucket for the recordings of running turns: `ENDPOINT`, `REGION`, `BUCKET`, `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY` and optionally `ENABLE_PATH_STYLE`. Recordings expire, so the bucket must hold nothing else |
| `LOOP_TRACE_R2_*` | Engine | The same settings for the bucket where LobeHub has always kept its traces. Finished ones are written there and never removed |
| `LOOP_WATCHDOG_ADDR` | Watchdog | Listen address, defaults to `:8082` |
| `LOOP_WATCHDOG_METRICS_TOKEN` | Watchdog, monitoring | Optional read-only credential for its metrics |

Without both trace buckets nothing is recorded, and one alone fails the start.
`cmd/watchdog` puts turns that nobody works on back into the queue, ends those
that cannot go on, and logs an alert for every condition that needs a person.
Run at least two replicas of it.

## Durable execution

Use a dedicated, private Redis 7+ with durable writes, no eviction and enough
headroom for concurrent working sets. Use `rediss://` outside loopback. Keep
it separate from the legacy Upstash service. For a disposable local test:

```sh
docker run --rm -p 127.0.0.1:16388:6379 redis:7-alpine \
  redis-server --appendonly yes --appendfsync always --maxmemory-policy noeviction
export LOOP_CHECKPOINT_REDIS_URL=redis://127.0.0.1:16388/0
export LOOP_DEPLOYMENT_ID=local
```

The host checks `execution.redis.v1` and calls `DispatchService.Start` with the
plan, generation and request digest. The worker acknowledges after Redis
records the turn and schedules it. A retry with the same identity returns
the recorded acceptance. `Append` assigns command sequence numbers, `Inspect`
exposes the lease, inbox cursor and accepted stop flag, and `Wake` hints at
pending work.
Every replica can find due jobs without a notification. Keep the deployment
identity and Redis endpoint stable across restarts. The service fails closed
when the store is unavailable. A lost Commit response retries the immutable
request. An uncertain model dispatch ends in interruption without another
provider call.

For tests, set `LOOP_TEST_REDIS_URL` and `LOOP_TEST_DATABASE_URL` to disposable
loopback databases. Tests that need a missing one are skipped.
The test harness can also launch a temporary local `redis-server`.
`scripts/check.sh` runs the integration suite against an isolated PostgreSQL 17 and Redis 7
container when neither the endpoint nor a local server executable is present.
Use `LOOP_TEST_TRACE_OSS` to point at a compatible host checkout with its
dependencies installed. The trace fixture then opens Go-generated archives
with that checkout's TypeScript reader, including sparse model timing pages.

The following opt-in checks run real process crashes with disposable Docker
Redis instances or collect local synthetic timings. The timing fixture uses
the same isolated Redis endpoint as the ordinary integration suite.

```sh
LOOP_TEST_REDIS_RESTART=1 go test -race -count=1 -v ./internal/worker ./internal/device \
  -run '^(TestRedisDoubleRestart|TestGatewayProcessAndRedisRestart)$'
LOOP_TEST_TOOL_TIMING=1 go test -count=1 -v ./internal/worker -run '^TestSequentialToolLatency$'
```

## Tool execution and recovery

For the standalone device authority, set `LOOP_DEVICE_RECEIPT_TOKEN`,
`LOOP_HOST_URL`, `LOOP_DEPLOYMENT_ID` and `LOOP_CHECKPOINT_REDIS_URL` on the
gateway. Redis records session epochs, dispatch identities and pending
callbacks. A connected device does not allocate a worker slot. The host
issues short-lived device and terminal tickets. Publish device routes only
on the device-facing ingress. Keep `/internal/` private.

The host records proposals, claims, approval decisions and receipts. A parked
operation drops its publisher and yields its worker slot. Wake targets survive
a race with park. Commands arriving before settlement are reconciled against
the original history revision and accepted sequence. A grant stays inside the
executor path. Restricted views receive only status and revision notifications
and must reauthorize through the host to fetch persisted content.

The worker keeps diagnostics separate from execution recovery. A missing
trace cannot cause a provider request or tool write to run again.

Within a turn, `iterationNo` starts at 1. Trace JSON records the iteration
in `loop.iterationNo` and the request identity in `loop.attemptId`. A model
call, its tool call and the next model call have `stepIndex` values 0, 1, 2
and iteration numbers 1, 1, 2.

## Private trace storage

Set these variables only on workers that participate in recording. An empty
configuration disables recording. A partial configuration fails startup.
Check the startup log or `loop_worker_trace_configured` on the private metrics
endpoint to confirm the selected mode.

| Worker environment | Value |
| --- | --- |
| `LOOP_TRACE_S3_ENDPOINT` | S3-compatible HTTPS origin. HTTP is limited to loopback. |
| `LOOP_TRACE_S3_REGION` | Signing region |
| `LOOP_TRACE_S3_BUCKET` | Private bucket also used by the host trace reader |
| `LOOP_TRACE_S3_ACCESS_KEY_ID`, `LOOP_TRACE_S3_SECRET_ACCESS_KEY` | Dedicated worker credentials |
| `LOOP_TRACE_S3_ENABLE_PATH_STYLE` | Optional. Set to `true` for stores that require path-style addressing. |

Limit list, read, conditional write and delete privileges to
`agent-traces/v1/`. Reusing broad host credentials also grants access to
unrelated user files. Rotate credentials by granting both sets, restarting
the workers and then revoking the old set. Configure lifecycle expiry as a
backstop. Use a store with atomic `If-None-Match: *` writes and SHA-256
checksums. Temporary storage failures delay archive delivery while turns
continue running.

The optional `TestTraceStorageLocalS3` integration test uses
`LOOP_TEST_TRACE_S3_ENDPOINT`, `LOOP_TEST_TRACE_S3_ACCESS_KEY_ID` and
`LOOP_TEST_TRACE_S3_SECRET_ACCESS_KEY` on a disposable loopback endpoint.
The test creates and removes a random bucket, so its isolated test account
needs bucket administration permissions in addition to object permissions.
On that same disposable service, enable `LOOP_TEST_TRACE_PROCESS=1` and run
`TestTraceProcessRecovery` to kill an uploader after a successful object
write and exercise another worker's two-minute lease takeover.

The first complete terminal export uses `snapshot.json.zst` within the
operation prefix. Waiting states and subsequent signal revisions use
`snapshot-<revision>.json.zst`. Retries verify the immutable object's bytes.
The format-2 manifest indexes model attempts in pages of 128. Only timing
observations, model identity and attempt status enter these pages. A missing
observation leaves its original position empty.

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
device delivery, so leave the local device receipt credential off
the Go gateway in that mode. A disconnected peer cannot switch a turn to a
different authority. Keep the legacy gateway address unchanged.

The optional `/internal/v1/admin` routes expose stats, metrics, operation and
device lists, events and short-lived operation tickets. Stopping an operation
uses the host's durable command endpoint. Dropping a socket only disconnects
that session.

The host asks a gateway that serves devices itself which ones are connected.
The request carries `LOOP_DEVICE_RECEIPT_TOKEN` and names up to 64 devices that
one user enrolled, either as personal ones or in the given workspace. The host
checks who may see them.

```sh
curl -X POST "$GATEWAY/internal/v1/devices/presence" \
  -H "Authorization: Bearer $LOOP_DEVICE_RECEIPT_TOKEN" \
  -d '{"userId":"user","workspaceId":"","deviceIds":["laptop","studio"]}'
# {"devices":[{"deviceId":"laptop","authority":"go","routeVersion":1,"sessionEpoch":7,"platform":"darwin","capabilities":{"loopMcpV1":true}}]}
```

Devices that are not listed are offline. A status of 503 means that the gateway
could not find out, for example without Redis. Wait 3.5 seconds at most. A
gateway with a device bridge does not have this route.

## Verify

```sh
# The tag leaves out the lookup of a system libwebp. The images are built with
# it, and a Linux build of the worker without cgo fails when it is missing.
go test -race -tags nodynamic ./...
go vet -tags nodynamic ./...
# Optional product-client test with Bun and an installed, compatible checkout
LOBEHUB_CHECKOUT="$PWD/../lobehub" go test ./internal/gateway -run TestProductMux -count=1
```

To regenerate Go bindings, install protoc and run
`scripts/generate-proto.sh`. For a coordinated protocol change pass a
local checkout as its first argument and update `scripts/oss-revision` to
the public commit containing the matching schema. The generator installs
pinned Go plugins in a temporary directory.

## Compare model requests

`internal/provider` turns a model call into the upstream HTTP request and must
send the same bytes as LobeHub's TypeScript runtime. `render-request` replays
recorded calls and sends the requests to a capture service, which records them
and answers 400. It connects to no other host and uses a fake credential.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -tags nodynamic -trimpath -o render-request ./cmd/render-request
./render-request -capture https://127.0.0.1:8443 -ca capture-ca.pem -in calls.jsonl -out results.jsonl
```

A request for `https://api.example.com/v1/messages` arrives at
`https://<capture>/go/<op>.<seq>.<call>/api.example.com/v1/messages`. Settings
that depend on the vendor's own address still use the original one.

| Option | Meaning |
| --- | --- |
| `-capture` | Capture service, required |
| `-ca` | PEM certificate that signs the capture service |
| `-in`, `-out` | JSONL files, standard input and output by default |
| `-blobs` | Directory with `<sha256>` files for `assets`, by default `blobs` next to the input |
| `-catalog` | Output of `scripts/export-model-catalog.mts`, for deployments with their own models |
| `-lobehub-version` | Version for lines without a `version` field |
| `-pictures` | `recorded` (default) or `own`, see below |
| `-concurrency` | Calls in flight, 8 by default |

Each output line has a `status`: `sent`, `refused` (LobeHub refuses the call
too), `missing` (lists the absent inputs), `unsupported` or `failed`. One call
never stops the others. The exit code is 1 when a call failed or is
unsupported, otherwise 2 when inputs are missing, otherwise 0.

Images over the size limits are encoded again, and two image libraries do not
write the same bytes. So such calls are compared in two runs:

- `-pictures recorded` sends the bytes LobeHub sent, which the input has to name
  as `sent`. The whole request has to be the same.
- `-pictures own` ignores `sent` and encodes the images like the worker does. The
  op gets the suffix `-own` in the capture address. The result has `pictures`: `onlyDifference` says that the request differs from the one of
  the first run in nothing but the data and type of these images, otherwise
  `difference` is the first other place. For each image it lists type, size,
  bytes and `steps` of both versions. Step 0 keeps the format, 1 to 5 are the
  smaller WebP versions for an image that is still too large. When both stop at
  step 0, `sameShape` has to be true. Without `sent` the request is still sent,
  and `onlyDifference` is absent. `error` names an image that this process
  cannot read (AVIF, HEIC, SVG) and sends as it is.

`apiType` is one of LobeHub's channel types or,
for a user's own key, the id of the provider's runtime. Providers without a chat
runtime are `refused`.

- `route.routerId` and `route.channelId` decide whether a stored reasoning
  signature is sent back, so include them when the call had them.
- `bedrock` takes `route.options.region`, `us-east-1` by default. The rendered
  request carries a bearer token; an AWS signature is added when it is sent.
- `cloudflare` needs `route.options.baseURLOrAccountID`.
- `vertexai` needs `route.options.project`, and `location` unless it is `global`.
- `chatgpt` needs the random session id of the call as `options.sessionId`.
  `opencodecodingplan` takes `options.metadata.topicId` and `taskId` before it.
- `opencodecodingplan` chooses a protocol from what models.dev says about the
  model. `modelsDev` holds the models of that answer by id; without it the call
  is rendered as if models.dev was unreachable.
- Gemini 3 and later get a link instead of the content when a `HEAD` request
  for the file succeeds. Such an asset needs `head`: `{"mimeType": "image/png",
  "bytes": 123}` with the response headers, or `null` when the request failed.

### Replay whole turns

`replay-turn` runs a recorded turn through the engine itself: the same Lua on a
Redis inside the process, with recorded answers, tool results and times. It
reports what the engine passes to the conversion, and with `-capture` it also
converts and sends every request like `render-request`.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -tags nodynamic -trimpath -o replay-turn ./cmd/replay-turn
./replay-turn -in cmd/replay-turn/testdata/turn.jsonl -out results.jsonl
```

It takes the options above; without `-capture` nothing is sent, and `-pictures own`
is refused. `-payloads
calls.jsonl` also writes the requests as input for `render-request`.

One line of input is one turn. `cmd/replay-turn/testdata/turn.jsonl` is a small
example. Fields that are not listed are refused, and so are credentials.

| Field | Required | Content |
| --- | --- | --- |
| `v`, `op` | yes | `1`, and the operation; it is also the turn's ID |
| `commit`, `version`, `env`, `assets`, `modelsDev` | no | Passed on to the conversion, as for `render-request`. `env.TOOL_NAME_MAX_LENGTH` also counts for the engine |
| `start` | yes | `StartRequest` in protobuf JSON, without credentials. Fields that end in `Json` may hold plain JSON instead of text. `context.firstMessagesJson` is not used; when the first request differs from it, that is a warning |
| `snapshots` | for answers in the history | Context snapshots by message ID. `null` says that there is none; an answer that is not mentioned counts as missing |
| `iterations` | yes | One entry for each step that asks a model |
| `toolResults` | with `start.cause` | Results of calls that the history already holds |
| `interrupted` | no | `true` when the recording ends before the turn did |

An iteration:

| Field | Required | Content |
| --- | --- | --- |
| `at` | yes | Time at which the context was built, in milliseconds |
| `calls` | yes, the last one may have none | Requests of this step in order, each with `answer` or `error` |
| `assistantMessageId` | unless it is a summary | ID of the answer |
| `kind` | for a summary | `summary`; `turn` and `closing` are only checked |
| `step` | no | Compared with the engine's; a difference is a warning |
| `before` | no | Signals (`SignalRequest`) that arrived after the previous step, in order. `turnId`, `signalId` and `sentAtMs` may be left out, `steer.sentAtMs` not |
| `toolResults` | for calls that ran | Results in the order in which the calls ended |
| `revokedSources` | no | Context sources that could not be read any more; none when it is absent |
| `userMessageId`, `messageGroupId` | no | IDs of the message made from steers, and of the summary |

- `calls[].answer` needs `content`, `reasoning`, `toolCalls`, `finishReason` and
  `usage`; `null` is fine. `toolCalls` are the ones the model sent: `id`, `type`,
  `function.name`, `function.arguments`. Optional: `thinking`, `contentParts`,
  `reasoningParts`, `speed`, `grounding`, `cacheTtlSeconds`, `answerFromThinking`.
- `calls[].error` is the value the model runtime threw. Without `errorType` it
  needs `name`. With an `answer` beside it, the reply broke off.
- `calls[].route` is the channel in the format of `render-request`, by default
  the one in `start.route` or the last `switchModel`. `calls[].sessionId` is
  passed on.
- `toolResults[]` has `toolCallId`, `messageId`, `content` and `success`, and
  optionally `pluginState`, `error`, `stop`, `metadata` and `contextChanges`, the
  changed materials by name. `toolCallId` is the one the model gave, even when a
  request had to rename a repeated one. A call that waits has `deferred` instead of a
  result, which then arrives in `before` as `toolResult` with the `dispatchId`
  `<assistantMessageId>/<number of the call, from 0>`. When the tool is asked
  again after `toolInput`, a second entry holds what it said then. A call that the engine
  answers itself, for example after a refusal, needs no `success`; its
  `content` is compared.
- Large values can be `{"blob": "<sha256>"}` for the text of a file in `-blobs`,
  or `{"blob": "<sha256>", "json": true}` for its JSON.

The output has a line with `"record": "request"` for each request, and then one
with `"record": "turn"`. Requests hold `seq`, `step`, `call`, `kind`, `messages`
and `tools`. Their `status` is `built` without a capture service, otherwise one
of `render-request`. The turn's is:

| `status` | Meaning |
| --- | --- |
| `replayed` | The recording was used up, exactly |
| `mismatch` | `problems` says what the engine asked for beyond the recording, or what it left |
| `missing` | `missing` lists absent inputs. The requests before that are still reported |
| `unsupported` | The recording holds something that cannot be replayed |
| `failed` | Bad input, or an error of the command |

The exit code is 1 when a turn or request is `mismatch`, `unsupported` or
`failed`, otherwise 2 when one is `missing`, otherwise 0.

How responses are read is compared the same way, with recorded answers instead
of a network. After a change of the OSS revision, record the references and
contexts again:

```sh
scripts/record-parity.sh <LobeHub checkout at scripts/oss-revision>
scripts/record-contexts.sh <LobeHub checkout at scripts/oss-revision>
```
