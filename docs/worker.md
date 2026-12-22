# Worker monitoring and trace delivery

## Checkpoints and delivery timing

When a model response can finish its turn, the Worker saves the response,
trace delta and exact Commit request in one journal transaction. A crash
before the host acknowledges that request resumes the same Commit. A newly
accepted command still causes the host to return `INBOX_AHEAD`.

An empty diagnostic queue starts a ten-second gathering window with the first
new record for an operation. Later steps cannot extend that deadline. Park,
Commit and the terminal record shorten a partial window to 250 ms, leaving
room for the foreground acknowledgement. Once a batch is due, the sender
drains the backlog without a new window between batches. Retry delays are
preserved and a restart reuses the durable due key. Neither settlement nor
history reads wait for this queue.

## Cross-worker recovery

New turns require a durable Redis 7+ instance for the control receipts.
Set `LOOP_CHECKPOINT_REDIS_URL` on every worker and `LOOP_DEPLOYMENT_ID` to the
host's identifier. These workers advertise `control.redis.v1` and
`checkpoint.redis.v1`. Local journal replay still works after a restart.
Use a separate instance from the legacy Upstash Redis. Use `rediss://`
outside loopback, protect stored data, require private access, use a
primary endpoint, and provision persistence and memory without eviction.
Each worker still needs its own bbolt volume. Tokens must match across
workers in this deployment. Drain existing claims and diagnostic queues
before rotating the service token used to authenticate shared records.
The gateway replay store and the worker journal can be configured independently.

1. The host records the store, claim and worker identifiers in the existing
   operation. Shared claims expire after 120 seconds. A heartbeat normally
   runs at 90 seconds, with an earlier check near the deadline. It also
   renews the run slot. The host schedules expiry and Wake in its outbox.
   After three abandoned attempts the operation is interrupted. Park
   transfers the wait to the host and retires the active lease.
2. The worker saves changed business segments to its journal, then mirrors
   the changed iteration records and cursor under a revision check before
   issuing the next effect. The signed head commits to the ordered iteration
   hashes, inbox cursor, subject, history revision, claim, prior dispatch
   and action versions. Each action part contains IDs, status, version and digests.
   The host supplies current decisions, private arguments and receipts.
   A live, unexpired owner can rebuild a missing, rolled-back or truncated
   mirror from verified local segments. Check
   `loop_worker_checkpoint_repair_total` for this slow path. If the owner
   is already gone, recovery can try the last verified private object.
   Host authorization and accounting remain mandatory. Redis hints carry
   only a job key and accepted sequence. One process subscription covers
   all active turns, and a missed hint is resolved by Sync or seal conflict.
3. When a lease expires, the host moves the operation back to queued under
   lock. The next owner claims a new epoch and freezes the prior one. It
   loads a fresh authorized plan, graph history, actions and later commands.
   Only the named previous checkpoint can supply completed iterations. If
   the verified prefix of iteration records is unchanged, the first write
   uses a same-slot Redis `COPY`. This avoids re-uploading that prefix and
   retains the source until acknowledgement. Plan for both copies in Redis
   during transfer.
   A denied or unavailable `COPY` falls back to the verified journal
   under the same fence. See `loop_worker_checkpoint_adopt_total`. A Sync
   receipt must be recorded before effects resume. If the destination dies
   before receipt, the next owner imports the original source.
4. A dispatch intent is persisted before sending a model request. After
   fencing the old epoch, a host watermark matching the signed last
   completed iteration proves a distinct next intent never reached admission.
   The new owner can continue that input under a fresh attempt ID and
   retains the consumed dispatch sequence. A missing watermark cannot
   prove this. If an admitted attempt has no confirmed result, the worker
   preserves an authenticated draft when available and interrupts. Up to 64 KiB of
   visible UTF-8 text is retained, excluding tool arguments, signatures and
   reasoning. Draft writes are asynchronous, bounded and may drop under
   load. A lost or inconsistent checkpoint allows an interrupted outcome
   only. Check the host attempt ledger before considering a manual retry.
5. On Redis loss or corruption **after fencing**, the replacement worker
   can ask the host for a private recovery object. The host checks the new
   lease and selects the prior claim. The worker verifies the deployment,
   turn, epoch, generation, claim, revision, scope, command/trace cursors,
   iteration hashes and actions. An older object cannot authorize another
   call when the recorded dispatch is newer. No diagnostic trace is loaded.
   A live Redis fence remains required, including on this fallback path.
6. Park, Commit and acknowledged transfers retire the old checkpoints.
   Mirror data expires after 30 minutes idle and at most 24 hours per
   generation. Partial drafts inherit the remaining lifetime. The epoch
   fence expires after 24 hours. Use a private bucket and include both
   stores in deletion procedures.

### Private recovery objects

The host controls storage credentials. The worker uses the authenticated
`RecoveryObjectService` only. Snapshots are offered after the first iteration,
then on doubling the completed count or after five minutes of progress.
Two slots bound queued and in-flight work together. Copies use at most
12 MiB of input, 18 MiB of serialized data and 6 MiB of compressed,
AES-GCM encrypted output. The service token derives the encryption key.
Do not rotate it during an active handoff. The host checks the uploaded
digest and registers a one-hour expiry. A later snapshot replaces the
former one. Failed uploads and a full queue never block dispatch.
The host stores these objects under the private prefix `agent-recovery/v1/`.
It revokes a superseded read before deleting the object and retries cleanup
of interrupted writes. Configure a one-day expiry on this prefix as a
backstop, including noncurrent versions and unfinished uploads. Trace
recordings have their own independent retention policy.

Monitor `loop_worker_snapshot_saved_total`, `loop_worker_snapshot_dropped_total`,
`loop_worker_snapshot_recovered_total` and `loop_worker_snapshot_miss_total`.
The counters describe recovery only. The foreground UI reads live views.

A foreground snapshot may reach a different replica from the one holding
the turn. The host sends the current worker ID after authorizing the
viewer. A shared replica can ask that peer over two dedicated channels on
its existing Redis subscription. No channel is allocated per user.
Restrict Redis Pub/Sub access to the deployment. Replies may contain
private text. The channel-specific MAC authenticates records but does
not encrypt them. Requests expire after 600 ms, with at most 16 pending
reads and eight concurrent replies per process. Replies over 1 MiB,
stale or inconsistent revisions and missing peers invalidate the live
view. The caller then uses committed history. A successful read requires
another host scope and lease check. Workspace and visitor replies carry
only public status and version fields. Monitor
`loop_worker_snapshot_peer_request_total`, `loop_worker_snapshot_peer_served_total`
and `loop_worker_snapshot_peer_miss_total`. There is no Redis snapshot cache.

The local diagnostic sender remains active. Each checkpoint also offers
new step records to an independently bounded fallback queue. Eight
partitions each allow 16 MiB of signed payloads and 16,384 entries. A
host acknowledgement retires the copy. After 30 seconds any worker may
submit an unacknowledged original. The fallback never reconstructs or
seals an operation from missing records. Loss or a missing terminal
remains visible through host reconciliation. Pending data expires in
24 hours. Recovery of business state never reads the diagnostic queue.
Track `loop_worker_trace_fallback_gap_total`,
`loop_worker_trace_fallback_recovered_total`, `loop_worker_draft_queue`
and `loop_worker_draft_dropped_total`. Gaps in this backup can still be
covered by the original sender.

Exercise takeover with a dedicated local Redis database. Tests use
random deployment names and synthetic credentials.

```sh
LOOP_TEST_REDIS_URL=redis://127.0.0.1:6379/12 go test -race -count=1 ./internal/worker -run 'TestShared|TestFairQueue'
```

## Private scrape

Set `LOOP_WORKER_METRICS_TOKEN` to its own random value of at least 32 bytes
and scrape `GET /internal/v1/metrics` over a private connection with a bearer
token. The endpoint is disabled by default. It rejects browser origins and
the dispatch and gateway credentials. A scrape token grants no execution
access. Readiness and process liveness remain on `/readyz` and `/healthz`.

`loop_worker_phase_seconds` is a histogram. Use `phase` to select one interval.
Do not add nested durations or use a scrape to infer an individual operation.
IDs and message data never appear in labels.

| Phase | Measured interval |
| --- | --- |
| `wake.persist`, `ready.claim` | Enqueue transaction and time from due date to the worker goroutine starting. Due time includes enqueue persistence for a fresh job. Deliberate retry backoff is excluded. |
| `host.acquire`, `restore`, `gateway.open` | Host call, restoration of the portable cursor and local state, publisher connection |
| `context.compile`, `model.dispatch` | Input compilation, then local preparation including the dispatch checkpoint and start event |
| `model.first_token`, `model.first_visible` | Time from starting the adapter call to the first useful chunk and to the first text observed by the worker. Neither measures browser paint. Missing observations are skipped. |
| `model.total`, `model.tail` | Adapter round trip including delivery and stream drain, and its tail from the last useful chunk |
| `tool.batch`, `host.sync` | Concurrent action batch wall time and individual host sync calls |
| `checkpoint`, `trace.capture` | Shared journal transaction including incremental recovery writes, and CPU plus scheduling time to encode a diagnostic step |
| `host.park`, `host.commit`, `gateway.terminal` | Host handoff, host settlement and terminal publication |
| `trace.append`, `trace.seal`, `trace.confirm` | Background delivery to the archive, finalization and local durable acknowledgement or retry scheduling |

Investigate a rising `loop_worker_trace_backlog_bytes` with
`loop_worker_trace_overdue_seconds` (earliest due delivery), delivery errors
and acknowledged steps. The data allowance is `loop_worker_trace_capacity_bytes`.
An additional 1 MiB is reserved for control records. Inspect
`loop_worker_trace_lost_records_total` for permanent rejections or exhaustion.
Reconcile incomplete and pending seals against the archive. A pending seal can
become complete once a previous owner uploads its outstanding steps.
The backlog, loss count and journal rejection counter survive restart. Delivery
and phase counters are process-local. Job count includes active jobs.
Scheduler and GC histograms use Go runtime buckets and expose counts only.

## Model usage

The worker counts a sent physical attempt once after its final cumulative
usage frame. Rejections before acceptance and ambiguous transport failures
without usage or output do not enter this population. Tool outcomes and
replayed traces do not increment these process-local counters.

The `loop_worker_usage_` series have bounded `provider`, `protocol` and
`position` labels. `first` marks the start of a contiguous execution on
the same route, including a resumed worker or changed authority. It does
not establish an upstream cache miss. `continued` marks later attempts in
that execution. The provider and protocol allowlists group custom names
under `other`. Private op evidence holds the exact route identity.

Use this PromQL expression for the weighted read hit ratio over 15 minutes.
Omit a ratio where the denominator is zero.

```promql
sum by (provider, protocol, position) (increase(loop_worker_usage_cache_read_tokens_total[15m]))
/
(sum by (provider, protocol, position) (increase(loop_worker_usage_cache_read_input_tokens_total[15m])) > 0)
```

The numerator and denominator include only calls reporting both cache read
and full input. A reported zero counts toward coverage. For the fraction of
requests lacking this pair, use the following query.

```promql
1 - (
  sum by (provider, protocol, position) (increase(loop_worker_usage_cache_read_reports_total[15m]))
  /
  (sum by (provider, protocol, position) (increase(loop_worker_usage_requests_total[15m])) > 0)
)
```

Check write, cost, input and output totals against their respective
`*_reports_total` counters. Cache reads and writes are input subcounts.
`cache_read_unpaired_reports_total` and `cache_read_unpaired_tokens_total`
track reported reads without a full input count. Exclude both from hit
ratios. `estimated_output_tokens_total` covers observed output blocks on
requests with no output count, with coverage in `estimated_output_reports_total`.
This estimate excludes unobserved generation. The host only accounts for
provider reports.
`estimated_input_tokens_total` covers requests missing full input. Compare
`prediction_absolute_error_tokens_total` against `prediction_samples_total`
to recover mean absolute error on comparable reported calls. These metrics
serve diagnostics. Use the host ledger for reconciliation and billing.

The owner context panel keeps the raw estimate and the prediction made
before the current measurement. After four positive, comparable pure-text
samples it uses the median observed ratio from up to 32 prior samples.
Ratios outside 0.25 to 4 keep the fallback estimate. Reported zeros have
their own absolute error. A media, tool, compressed or failed call clears
the calibration window. The window never crosses an authorized plan,
model, protocol, estimator or worker transition. It cannot raise a budget.

## Local paired profile

Run on an otherwise idle machine with room for multiple temporary journals.

```sh
LOOP_TRACE_PROFILE=1 LOOP_PROFILE_REPEATS=3 go test -timeout=45m -count=1 -run '^TestTraceProfile$' -v ./internal/worker
```

Set `LOOP_PROFILE_STEPS=816` to select the handoff case. Each of 14 independent
processes starts with a new journal. Only a portable recovery message crosses
a process boundary. Each step adds a distinct 4096-byte response. The archive
is unavailable until each slice ends. The test drops the finished business job,
drains the queue to an in-process sink and checks sequence, parent reference,
digest and terminal coverage. No model or network access is required.

Each `TRACE_PROFILE` row represents one operation. `captureMs` measures the
Go recorder, `checkpointMs` includes the business checkpoint and `totalMs`
sums those two per step. `simulatedAdapterMs` times the fixture's prefix checks
and JSON encoding separately. `combinedMs` includes all three. `drainMs`
covers the local sink only. `bytes` counts encoded step records before
compression, excluding seal records, keys and filesystem overhead. Use paired
runs for the effect on checkpoints. These synthetic samples cannot establish
provider latency, UI latency, real adapter CPU, archive network cost or
production capacity.

### Paired Redis measurements

Use an otherwise idle loopback instance and a dedicated test database.

```sh
LOOP_PROFILE_SHARED=1 LOOP_TEST_REDIS_URL=redis://127.0.0.1:6379/12 LOOP_TRACE_PROFILE=1 LOOP_PROFILE_STEPS=816 LOOP_PROFILE_REPEATS=3 go test -timeout=45m -count=1 -run '^TestTraceProfile$' -v ./internal/worker
```

This variant checkpoints twice per step, before dispatch and after the
response. `totalMs` includes both and capture. `mirror.dispatchMs` and
`checkpointMs` isolate them. `mirror.steps` counts RESP commands and bytes
at the client socket. `mirror.import` covers the freeze and business hash
read, `mirror.setup` covers the initial copy to a new journal and retirement
of the previous epoch, and `mirror.drain` covers diagnostic backup retirement.
The handshake, test assertions and final cleanup are excluded. Simulated
provider JSON and host receipts have no network traffic in this test.

Each subprocess has a fresh directory and a new claim. The test passes only
synthetic coordinates to the next process. An allowlist rejects diagnostic
reads during recovery. The 816-step case switches processes 13 times to
stress the storage path, bypassing the host's three-loss limit and lease
wait. It measures recovery cost, not takeover latency or tolerated failures.

To test the host's object storage with these same synthetic inputs, set
`LOOP_PROFILE_BATCH_DIR` to an empty temporary directory. On the first
enabled pass the sender writes one file per actual TraceBatch and the
final TraceSeal in a new subdirectory named for the step count. Existing
directories are never overwritten. The files contain only this test's
generated data. Leave this option unset when measuring queue drain time
because the extra local file writes are then included.

Set `LOOP_PROFILE_TEXT=varied` for deterministic 64-symbol pseudo-random
answers of the same length. This is a sensitivity test for compression.
Do not infer a production compression ratio from either synthetic input.
