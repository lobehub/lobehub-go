package worker

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
)

//go:embed trace_claim.lua
var claimTraceSource string

//go:embed trace_publish.lua
var publishTraceSource string

var claimTrace = redis.NewScript(claimTraceSource)
var publishTrace = redis.NewScript(publishTraceSource)

var retryTrace = redis.NewScript(`
if redis.call('HGET',KEYS[1],'token')~=ARGV[2] then return 0 end
local failures=redis.call('HINCRBY',KEYS[1],'failures',1)
local now=redis.call('TIME')
local next=now[1]*1000+math.floor(now[2]/1000)+math.min(120000,500*2^math.min(8,failures))
redis.call('HDEL',KEYS[1],'token','leaseUntil')
redis.call('ZADD',KEYS[4],next,ARGV[1])
if redis.call('HEXISTS',KEYS[1],'retired')==1 then redis.call('ZADD',KEYS[5],next,ARGV[1]) end
return failures
`)

func (d *diagnostics) keys(op string) []string {
	keys := diagnosticKeys(d.service.cfg.DeploymentID, op)
	feed := d.feed(durable.Partition(op))
	return append(keys, feed, keys[0]+":events", feed+":watermark", feed+":tombstones")
}
func (d *diagnostics) feed(partition int) string {
	return durable.Prefix(d.service.cfg.DeploymentID, partition) + "traceFeed"
}

// An op-specific, time-limited lease fences uploads as well as publication.
// A revoked or superseded uploader cannot keep adding objects to the prefix.
var writableTrace = redis.NewScript(`
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local values=redis.call('HMGET',KEYS[1],'token','retired','expires','leaseUntil')
if values[1]~=ARGV[1] or values[2] or tonumber(values[3] or 0)<=now or tonumber(values[4] or 0)<=now then return 0 end
return 1
`)

type claimedArchive struct {
	traceArchive
	db    *redis.Client
	key   string
	token string
}

func (a claimedArchive) Put(ctx context.Context, key string, body []byte) error {
	ok, err := writableTrace.Run(ctx, a.db, []string{a.key}, a.token).Int()
	if err != nil {
		return errTraceObjectUnavailable
	}
	if ok != 1 {
		return errSuperseded
	}
	return a.traceArchive.Put(ctx, key, body)
}
func (a claimedArchive) verifiesWrites() bool { return traceStorageVerified(a.traceArchive) }

// Merge work from all shards into a small worker pool. Slow object storage
// for one turn cannot monopolize that partition or the execution scheduler.
func (s *Service) startDiagnostics(ctx context.Context) {
	d := s.diagnostics
	if d == nil || d.archive == nil {
		return
	}
	s.wg.Go(func() {
		run, cancel := context.WithCancel(ctx)
		var workers sync.WaitGroup
		defer workers.Wait()
		defer cancel()
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		done := make(chan string, traceWorkers)
		active := map[string]bool{}
		next := 0
		for {
			select {
			case <-s.stop:
				return
			case <-run.Done():
				return
			case op := <-done:
				delete(active, op)
			case <-tick.C:
				if len(active) >= traceWorkers {
					continue
				}
				work, err := d.due(run, next)
				next = (next + 1) % durable.Partitions
				if err != nil {
					if run.Err() == nil {
						s.metrics.uploadErrors.Add(1)
					}
					continue
				}
				for _, op := range work {
					if len(active) >= traceWorkers {
						break
					}
					if active[op] {
						continue
					}
					active[op] = true
					workers.Go(func() {
						if err := d.ship(run, op); err != nil && run.Err() == nil {
							s.metrics.uploadErrors.Add(1)
						}
						done <- op
					})
				}
			}
		}
	})
}

var dueTrace = redis.NewScript(`
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local old=redis.call('ZRANGEBYSCORE',KEYS[4],'-inf',now,'LIMIT',0,256)
if #old>0 then
  redis.call('XDEL',KEYS[3],unpack(old))
  redis.call('ZREM',KEYS[4],unpack(old))
end
local ops=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now,'LIMIT',0,8)
for _,op in ipairs(redis.call('ZRANGEBYSCORE',KEYS[2],'-inf',now,'LIMIT',0,8)) do table.insert(ops,op) end
return ops
`)

// Send only the script digest on normal polling and page reads. After a
// Redis restart, repopulate its script cache and repeat the idempotent scan.
func (d *diagnostics) readTraceShards(ctx context.Context, script *redis.Script, query func(int) ([]string, []any)) ([]*redis.Cmd, error) {
	db := d.service.store.db
	cmds := make([]*redis.Cmd, durable.Partitions)
	for attempt := 0; ; attempt++ {
		pipe := db.Pipeline()
		for i := range cmds {
			keys, args := query(i)
			cmds[i] = script.EvalSha(ctx, pipe, keys, args...)
		}
		_, err := pipe.Exec(ctx)
		if err == nil {
			return cmds, nil
		}
		if attempt != 0 || !redis.HasErrorPrefix(err, "NOSCRIPT") {
			return nil, err
		}
		if err := script.Load(ctx, db).Err(); err != nil {
			return nil, err
		}
	}
}

func (d *diagnostics) due(ctx context.Context, start int) ([]string, error) {
	jobs, err := d.readTraceShards(ctx, dueTrace, func(i int) ([]string, []any) {
		p := (i + start) % durable.Partitions
		prefix := durable.Prefix(d.service.cfg.DeploymentID, p)
		feed := d.feed(p)
		return []string{prefix + "traceExpiry", prefix + "traceDue", feed, feed + ":tombstones"}, nil
	})
	if err != nil {
		return nil, err
	}
	var ready []string
	for _, page := range jobs {
		ops, err := page.StringSlice()
		if err != nil {
			return nil, err
		}
		ready = append(ready, ops...)
	}
	return ready, nil
}

func (d *diagnostics) decodeUpdate(op string, raw []string, u *archiveUpdate) error {
	epoch, err := strconv.ParseUint(raw[2], 10, 64)
	if err != nil || len(raw) < 9 || epoch == 0 {
		return errTraceObjectCorrupt
	}
	u.Epoch, u.Loss = epoch, raw[5] != ""
	u.Summary, u.Signals = json.RawMessage(raw[8]), json.RawMessage(raw[7])
	if raw[6] != "" {
		u.Seal = &v1.TraceSeal{}
		if proto.Unmarshal([]byte(raw[6]), u.Seal) != nil || u.Seal.OperationId != op {
			return errTraceObjectCorrupt
		}
	}
	for _, data := range raw[9:] {
		if len(data) > 1 && data[0] == 3 {
			if u.Seal != nil || u.Parked || !traceSafe([]byte(data[1:])) {
				return errTraceObjectCorrupt
			}
			u.Parked = true
			u.Summary = json.RawMessage(data[1:])
			continue
		}
		data, metadata := splitTraceTiming(data)
		batch := &v1.TraceBatch{}
		if len(data) < 2 || data[0] != 1 || u.Parked || proto.Unmarshal([]byte(data[1:]), batch) != nil || batch.OperationId != op ||
			batch.TurnId != op || batch.Epoch == 0 || batch.Epoch > epoch || len(batch.Steps) != 1 {
			return errTraceObjectCorrupt
		}
		u.Batches = append(u.Batches, batch)
		u.readTiming(batch, metadata)
	}
	return nil
}

func traceDisputed(err error) bool {
	return errors.Is(err, errTraceObjectConflict) || errors.Is(err, errUnsafeTrace) || errors.Is(err, errTraceContext) ||
		errors.Is(err, errTraceObjectCorrupt) || errors.Is(err, errTraceObjectInvalid)
}

func (d *diagnostics) ship(ctx context.Context, op string) error {
	token := newID()
	keys := d.keys(op)
	db := d.service.store.db
	call, cancel := context.WithTimeout(ctx, traceLease-5*time.Second)
	defer cancel()
	raw, err := claimTrace.Run(call, db, keys, op, token, traceLease.Milliseconds()).StringSlice()
	if err != nil || len(raw) == 0 {
		return err
	}
	retry := func(cause error) error {
		release, stop := context.WithTimeout(context.WithoutCancel(ctx), durable.Timeout)
		defer stop()
		count, _ := retryTrace.Run(release, db, keys[:5], op, token).Int()
		if count == 1 || count%10 == 0 {
			slog.Warn("trace publication deferred", "attempt", count, "operation", fingerprint([]byte(op))[:12], "integrity", traceDisputed(cause))
		}
		return cause
	}
	if len(raw) < 5 || !traceObjectScope.MatchString(raw[1]) || !strings.HasSuffix(raw[1], "/"+fingerprint([]byte(op))+"/") {
		return retry(errTraceObjectInvalid)
	}
	var previous *v1.TracePublication
	// Expiry and revocation must reclaim a scoped prefix even if an
	// earlier publication body was damaged. Revisions are also in the
	// independently stored index, committed with the feed append.
	if raw[3] != "" && raw[0] == "publish" {
		previous = &v1.TracePublication{}
		if proto.Unmarshal([]byte(raw[3]), previous) != nil || previous.OperationId != op || previous.Root != raw[1] {
			return retry(errTraceObjectCorrupt)
		}
	}
	expires, err := strconv.ParseInt(raw[4], 10, 64)
	if err != nil {
		return retry(errTraceObjectCorrupt)
	}
	var pub *v1.TracePublication
	var count uint64
	action := raw[0]
	switch action {
	case "delete", "sweep":
		if err = d.archive.Delete(call, raw[1]); err != nil {
			return retry(err)
		}
		var revision uint64
		if action == "delete" {
			if len(raw) != 6 {
				return retry(errTraceObjectCorrupt)
			}
			revision, err = strconv.ParseUint(raw[5], 10, 64)
			if err != nil {
				return retry(errTraceObjectCorrupt)
			}
		}
		pub = &v1.TracePublication{OperationId: op, State: raw[2], Revision: revision + 1, ExpiresAtMs: expires}
	case "publish":
		u := archiveUpdate{Operation: op, Deployment: d.service.cfg.DeploymentID, Root: raw[1], Previous: previous, ExpiresAtMs: expires}
		objects := claimedArchive{d.archive, db, keys[0], token}
		started := time.Now()
		if err = d.decodeUpdate(op, raw, &u); err == nil {
			pub, err = writeTraceRevision(call, objects, u)
		}
		d.service.elapsed(mAppend, started)
		if traceDisputed(err) && u.Epoch > 0 {
			// Only publish an independently verified incomplete revision. Keep the
			// disputed producer bytes under retention and block this op's retries.
			action = "quarantine"
			pub, err = writeTraceRevision(call, objects, archiveUpdate{Operation: op, Deployment: u.Deployment, Root: u.Root,
				Epoch: u.Epoch, ExpiresAtMs: expires, Previous: previous, Loss: true})
		} else {
			count = uint64(len(u.Batches))
		}
		if err != nil {
			return retry(err)
		}
		if pub == nil || pub.OperationId != op || pub.Root != u.Root || pub.Revision != previous.GetRevision()+1 ||
			pub.ExpiresAtMs != expires || pub.Ref == "" || pub.Version != pub.Ref {
			return retry(errTraceObjectInvalid)
		}
	default:
		return retry(errTraceObjectInvalid)
	}
	body, err := wire.Marshal(pub)
	if err != nil {
		return retry(err)
	}
	started := time.Now()
	done, err := publishTrace.Run(call, db, keys, op, token, body, action, raw[3]).Int()
	d.service.elapsed(mConfirm, started)
	if err != nil {
		return retry(err)
	}
	if done < 0 {
		return retry(errTraceObjectCorrupt)
	}
	if done == 1 {
		d.service.metrics.acknowledgedSteps.Add(count)
		switch pub.State {
		case "ready":
			d.service.metrics.sealReady.Add(1)
		case "incomplete":
			d.service.metrics.sealIncomplete.Add(1)
			slog.Warn("incomplete trace", "operation", fingerprint([]byte(op))[:12], "quarantine", action == "quarantine")
		case "pending":
			d.service.metrics.sealPending.Add(1)
		}
	}
	return nil
}
