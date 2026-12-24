# LobeHub Go

The worker runs the agent loop of LobeHub: it asks the models, writes the
conversations to LobeHub's PostgreSQL and keeps running turns in a Redis of
its own. LobeHub Server assembles a turn and executes its tools. The Agent
Gateway and Device Hub carry events to clients and calls to devices, and the
watchdog looks after turns that nobody works on. None of them needs
Cloudflare. Run compatible versions of LobeHub Server and these services.

## Run locally

Use Go 1.26 or the targets in the Dockerfile, and a compatible LobeHub
checkout. The public schema revision
in [scripts/oss-revision](scripts/oss-revision) pins the wire types only.
Existing conversations continue using the original gateway. Expose only the
browser route through the public ingress, over WSS. Protect internal RPCs and
the publisher with a private network and TLS outside a local machine.

Generate three independent random secrets of at least 32 bytes. Configure
each process with only its own secrets. Never expose them in client config.

| Variable | Used by | Meaning |
| --- | --- | --- |
| `LOOP_SERVICE_TOKEN` | Host, worker | Authorization for internal Connect calls |
| `LOOP_GATEWAY_SERVICE_TOKEN` | Worker, gateway | Publish to this gateway only |
| `LOOP_GATEWAY_JWT_SECRET` | Host, gateway | Short-lived browser tickets |
| `LOOP_HOST_URL` | Worker, local device gateway | Host base URL, e.g. `http://127.0.0.1:3010` |
| `LOOP_GATEWAY_INTERNAL_URL` | Worker | Private gateway HTTP(S) base, e.g. `http://127.0.0.1:8081` |
| `LOOP_WORKER_ADDR` | Worker | Listen address, defaults to `:8080` |
| `LOOP_CONCURRENCY` | Worker | Concurrent turns, defaults to 8 |
| `LOOP_WORKER_METRICS_TOKEN` | Worker, monitoring | Optional dedicated read-only credential for private metrics |
| `LOOP_DATABASE_URL`, else `DATABASE_URL` | Worker, watchdog | LobeHub's database. Use an account of its own with the rights in [grants.sql](internal/store/grants.sql) |
| `LOOP_RELEASE` | Worker | Equal for all replicas of one rollout. Turns that a replica leaves behind avoid its release for a while |
| `LOOP_LOBEHUB_VERSION` | Worker | Version of LobeHub Server, which some providers are told |
| `LOOP_HOSTED` | Worker | `1` for a deployment that serves strangers |
| `LOOP_TRACE_S3_*` | Worker | Private bucket for the recordings of running turns: `ENDPOINT`, `REGION`, `BUCKET`, `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY` and optionally `ENABLE_PATH_STYLE`. Recordings expire, so the bucket must hold nothing else |
| `LOOP_TRACE_R2_*` | Worker | The same settings for the bucket where LobeHub has always kept its traces. Finished ones are written there and never removed |
| `LOOP_WATCHDOG_ADDR` | Watchdog | Listen address, defaults to `:8082` |
| `LOOP_WATCHDOG_METRICS_TOKEN` | Watchdog, monitoring | Optional read-only credential for its metrics |
| `LOOP_GATEWAY_ADDR` | Gateway | Listen address, defaults to `:8081` |
| `LOOP_GATEWAY_ALLOWED_ORIGINS` | Gateway | Comma-separated exact browser origins including scheme and port |
| `LOOP_GATEWAY_URL` | Host | Browser-facing gateway base used by the v2 mux |
| `LOOP_WORKER_URL` | Host | Worker base URL |
| `LOOP_DEPLOYMENT_ID` | Host, workers, watchdog, device gateways | Stable execution namespace shared by all replicas |
| `LOOP_CHECKPOINT_REDIS_URL` | Workers, watchdog, local device gateways | Required private durable Redis endpoint, TLS outside loopback |
| `LOOP_ENABLED_USERS`, `LOOP_ENABLED_AGENTS` | Host | Comma-separated rollout lists for enabling the settings |
| `LOOP_GATEWAY_ADMIN_TOKEN` | Gateway, operator | Optional private admin credential |
| `LOOP_ADMIN_TOKEN` | Host, operator | Separate credential for persistent administrative commands |
| `LOOP_DEVICE_GATEWAY_INTERNAL_URL` | Worker | Private base of the gateway that serves devices. Without it the host makes the calls of devices |
| `LOOP_DEVICE_GATEWAY_URL` | Host | Device-facing base for the new route |
| `LOOP_DEVICE_RECEIPT_TOKEN` | Host, standalone gateway | Authenticated asynchronous device receipts |
| `LOOP_DEVICE_GRANT_TOKEN` | Host, device gateway | Optional independent credential to check shared Workspace terminal grants |

Without both trace buckets nothing is recorded, and one alone fails the start.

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
before sending a new conversation. With the current v1 host, explicitly
setting either list to the empty string disables new configuration selections
and keeps the gateway available to existing bindings. Previously selected
Agent defaults still apply. Use a separate terminal for each service.

```sh
go run ./cmd/gateway
go run ./cmd/worker
go run ./cmd/watchdog
```

After SIGTERM a worker takes no more turns. Answers of models are finished
however long they take, and tools get 10 minutes. The termination grace period
of the platform should allow for that; a turn that is cut off goes on
elsewhere. The watchdog puts turns that nobody works on back into the queue,
ends those that cannot go on, and logs an alert for every condition that needs
a person. Run at least two replicas of it.

Each service exposes `GET /healthz` and `GET /readyz`. Restrict worker
Connect RPCs to the private network. The gateway accepts
browser subscriptions on `/v2/ws` and authenticated worker connections on
`/internal/v1/publish`. Do not log request queries containing tickets.

```sh
docker build --target gateway -t loop-gateway .
docker build --target worker -t loop-worker .
docker build --target watchdog -t loop-watchdog .
```

The images run as UID 65532 with no writable volume. Protect the Redis
database and backups as sensitive application data. They can contain
messages and tool results. A worker publishes a terminal event after the end
of the turn is stored. The separate gateway keeps a
bounded replay window. A gap requires a fresh authorized host view.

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

LobeHub Server calls `TurnService.Start` with everything the turn needs. The
worker acknowledges after Redis records the turn and schedules it. Only the
first `Start` of a turn counts, and a retry returns the recorded acceptance.
`Signal` adds what users and tools send while it runs. Every replica can find
due turns without a notification. Keep the deployment identity and Redis
endpoint stable across restarts. The service fails closed when the store is
unavailable. When a worker dies, another one continues from the last recorded
step and asks the model again for an answer that was not finished.

For tests, set `LOOP_TEST_REDIS_URL` and `LOOP_TEST_DATABASE_URL` to disposable
loopback databases. Tests that need a missing one are skipped.
`scripts/check.sh` runs the integration suite against an isolated PostgreSQL 17 and Redis 7
container when neither the endpoint nor a local server executable is present.

The following opt-in check runs real process crashes with disposable Docker
Redis instances.

```sh
LOOP_TEST_REDIS_RESTART=1 go test -race -count=1 -v ./internal/device \
  -run '^TestGatewayProcessAndRedisRestart$'
```

## Tool execution and recovery

For the standalone device authority, set `LOOP_DEVICE_RECEIPT_TOKEN`,
`LOOP_HOST_URL`, `LOOP_DEPLOYMENT_ID` and `LOOP_CHECKPOINT_REDIS_URL` on the
gateway. Redis records session epochs, dispatch identities and pending
callbacks. A connected device does not allocate a worker slot. The host
issues short-lived device and terminal tickets. Publish device routes only
on the device-facing ingress. Keep `/internal/` private.

A turn that waits for a person keeps no worker slot and no connection to the
gateway. Restricted views receive only status and revision notifications and
must reauthorize through the host to fetch persisted content.

Recording a trace is separate from recovery. A missing trace cannot cause a
model request or tool write to run again.

## Trace storage

The worker records running turns in the bucket of `LOOP_TRACE_S3_*` under
`agent-traces/v1/`, and writes finished ones to the bucket of `LOOP_TRACE_R2_*`
in the format and place LobeHub has always used. Endpoints need HTTPS outside
loopback. Limit the credentials of the first bucket to that prefix. Use a store
with atomic `If-None-Match: *` writes and SHA-256 checksums, and configure
lifecycle expiry as a backstop. Temporary storage failures delay the recording
while turns continue running.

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
See [gateway deployment and routing](docs/gateway.md) for peer negotiation,
authorization, relay draining and connection limits.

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

Images over the size limits are encoded again. The worker repeats the numbers of
sharp 0.34.5 on x86-64, so PNG, GIF, TIFF and lossless WebP images get the same
bytes as in LobeHub, unless they have a rare color profile (one with tables, for
gray, for 16 bits or in a TIFF file). The bytes still differ for JPEG images,
which Go decodes with other rounding, and for lossy WebP images that shrink below
three quarters. Their size is mostly within a few percent. So such calls are
compared in two runs:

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
| `start` | yes | `StartRequest` in protobuf JSON, without credentials. Fields that end in `Json` may hold plain JSON instead of text. `context.firstMessagesJson` is not used; when the first request differs from it, that is a warning. Tools that the history had activated come in `context.materialsJson.activatedStepTools`, each with `id`, `activatedAtStep`, `source` and `afterToolCallId`; without it they count as not activated |
| `snapshots` | for answers in the history | Context snapshots by message ID. `null` says that there is none; an answer that is not mentioned counts as missing |
| `iterations` | yes | One entry for each step that asks a model |
| `toolResults` | with `start.cause` | Results of calls that the history already holds |
| `interrupted` | no | `true` when the recording ends before the turn did |

An iteration:

| Field | Required | Content |
| --- | --- | --- |
| `at` | yes | Time at which the context was built, in milliseconds |
| `calls` | yes, unless `before` brings signals that no request followed | Requests of this step in order, each with `answer` or `error` |
| `assistantMessageId` | with `calls`, unless it is a summary | ID of the answer. Without `calls` it is that of an answer nobody wrote, because the user stopped after a compression |
| `kind` | for a summary | `summary`; `turn` and `closing` are only checked |
| `step` | no | Compared with the engine's; a difference is a warning |
| `before` | no | Signals (`SignalRequest`) that arrived after the previous step, in order. `turnId`, `signalId` and `sentAtMs` may be left out, `steer.sentAtMs` not |
| `toolResults` | for calls that ran | Results in the order in which the calls ended |
| `contextChanges` | when several results of the step have it | The changes as the host merged them |
| `revokedSources` | no | Context sources that could not be read any more; none when it is absent |
| `userMessageId`, `messageGroupId` | no | IDs of the message made from steers that this request is the first to show, and of the summary |

- `calls[].answer` needs `content`, `reasoning`, `toolCalls`, `finishReason` and
  `usage`; `null` is fine. `toolCalls` are the ones the model sent: `id`, `type`,
  `function.name`, `function.arguments`. Optional: `thinking`, `contentParts`,
  `reasoningParts`, `speed`, `grounding`, `cacheTtlSeconds`, `answerFromThinking`.
- `calls[].error` is the value the model runtime threw. Without `errorType` it
  needs `name`. Only an `Error` that was thrown while the reply was read has a
  `name`. With an `answer` beside it, the reply broke off.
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
of `render-request`. The turn also holds what it left in the database: `rows`
are the messages it wrote or changed, with the columns of the call under
`plugin`, and `groups` the summaries. Its `status` is:

| `status` | Meaning |
| --- | --- |
| `replayed` | The recording was used up, exactly |
| `mismatch` | `problems` says what the engine asked for beyond the recording, or what it left |
| `missing` | `missing` lists absent inputs. The requests before that are still reported |
| `unsupported` | The recording holds something that cannot be replayed |
| `failed` | Bad input, or an error of the command |

The exit code is 1 when a turn or request is `mismatch`, `unsupported` or
`failed`, otherwise 2 when one is `missing`, otherwise 0.

The tests of `internal/replay` compare turns that LobeHub's own runtime ran with
made-up models and tools: every request byte for byte, and the rows. A larger
random set is recorded and compared with

```sh
REDIS_URL=redis://127.0.0.1:6379/9 scripts/record-turns.sh <LobeHub checkout> /tmp/turns 101 20
LOOP_TURNS_DIR=/tmp/turns go test -tags nodynamic -run TurnsMatch ./internal/replay
```

for 20 conversations with the seed 101. With 0 conversations it records the list
of scenarios. The Redis only keeps the runtime's own state. The recordings in
`internal/replay/testdata` are the scenarios (`1 0`) and two random sets
(`520 40` and `603 40`), packed with `zstd -19 --long=25`, with the blobs they
name. The test reads packed and plain files.

How responses are read is compared the same way, with recorded answers instead
of a network. After a change of the OSS revision, record the references and
contexts again:

```sh
scripts/record-parity.sh <LobeHub checkout at scripts/oss-revision>
scripts/record-contexts.sh <LobeHub checkout at scripts/oss-revision>
```
