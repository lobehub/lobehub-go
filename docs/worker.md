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
