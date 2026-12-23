# Worker monitoring and trace delivery

## Cross-worker recovery

Every replica requires the same durable Redis endpoint, deployment identity
and service credentials. Use private Redis 7+ with AOF, synchronous fsync,
no eviction and dedicated capacity. Configure TLS outside loopback. Grant
access only to the execution services. Redis may contain private prompts,
messages, tool results and provider state. The worker has no persistent
local files. The optional gateway replay Redis is a separate service.

1. `DispatchService.Start` records the immutable input and first command and
   schedules the turn in one Redis transaction. `Append` atomically deduplicates
   commands and assigns sequence numbers. Workers scan due jobs in 16
   partitions, including expired leases. A missed `Wake` cannot strand a job.
2. A worker claims a turn with a new token and records the owner and epoch
   before calling the host's `Acquire`. Mutations require a current lease
   and matching token. A newer owner fences every earlier writer. The worker
   stops executing when it cannot renew the lease.
3. Each checkpoint writes a manifest and changed segments in the same slot.
   A replacement worker verifies the manifest and segment digests before
   resuming. Stale owners and inconsistent data cannot authorize a new
   request. A provider request marked dispatched without a recorded result
   ends in interruption. A claimed device action uses its original dispatch,
   session and route binding for a read-only probe.
4. Ordinary boundaries read the Redis inbox. A changed plan, missing
   decision or heartbeat can trigger host `Sync`. A queued follow-up carries
   only a notification. At a model boundary the worker calls
   `AdoptFollowUps` using the same iteration and command cursor on retry.
   A notification alone never wakes a parked approval.
   The adapter can hand a model step back with `compaction_required`. The
   worker then sends the same input with `purpose=compaction`. The host
   shortens the history, stores the summary and reports the new baseline
   through `Sync` or `Acquire`. The step is dispatched again on that history.
   A summary counts towards usage and never becomes an answer. The worker
   neither shortens a history itself nor resends a request the provider
   refused as too long.
5. `SaveProgress` hands the host each assistant result that needs a durable
   intermediate business record, including its proposals. Completed tool
   results reach Redis before the host receipt call. A failed callback
   resumes from that evidence. The host decides approval for the actual call.
6. Park and Commit freeze their exact requests before network delivery.
   A crash retries the frozen request, including its original business epoch.
   New commands racing settlement require reconciliation. A parked turn
   releases the worker slot but retains its complete Redis checkpoint.
   The host receives a compact view for reconnects. Cleanup of a completed
   turn waits for outstanding obligations.

Set `LOOP_TEST_REDIS_URL` to an isolated loopback Redis database to exercise
claims, command races, immutable boundaries and cross-worker recovery.

```sh
go test -race -count=1 ./internal/worker -run 'TestStartAppend|TestIncrementalCheckpoint|TestImmutableBoundary|TestParkKeeps|TestNoReplay'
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
| `checkpoint`, `trace.capture` | Redis transaction including incremental recovery writes, and CPU plus scheduling time to encode a diagnostic step |
| `host.park`, `host.commit`, `gateway.terminal` | Host handoff, host settlement and terminal publication |
| `trace.append`, `trace.seal`, `trace.confirm` | Background delivery to the archive, finalization and local durable acknowledgement or retry scheduling |

Investigate a rising `loop_worker_trace_backlog_bytes` with
`loop_worker_trace_overdue_seconds` (earliest due delivery), delivery errors
and acknowledged steps. The data allowance is `loop_worker_trace_capacity_bytes`.
An additional 1 MiB is reserved for control records. Inspect
`loop_worker_trace_lost_records_total` for permanent rejections or exhaustion.
Reconcile incomplete and pending seals against the archive. A pending seal can
become complete once a previous owner uploads its outstanding steps.
The backlog and loss count survive restart. Delivery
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
