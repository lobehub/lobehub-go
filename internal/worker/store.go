// Package worker runs claimed turns. The scheduler and checkpoints have a
// single authority in Redis. Only the host writes business records.
package worker

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/redis/go-redis/v9"
)

//go:embed scheduler.lua
var schedulerSource string

var (
	scheduler     = redis.NewScript(schedulerSource)
	errFull       = errors.New("execution queue full")
	errMismatch   = errors.New("execution identity or payload conflict")
	errInboxAhead = errors.New("INBOX_AHEAD")
	errAbsent     = errors.New("execution missing")
	errCorrupt    = errors.New("inconsistent durable checkpoint")
	errSuperseded = errors.New("execution lease superseded")
	errHandover   = errors.New("worker draining")
	errBusy       = errors.New("execution already held")
)

const (
	executionLease = 20 * time.Second
	leaseTick      = time.Second
)

type phase string

const (
	claim      phase = "claim"
	dispatched phase = "dispatched"
	committing phase = "committing"
	notifying  phase = "notifying"
	running    phase = "running"
	parking    phase = "parking"
	parked     phase = "parked"
)

type job struct {
	SharedID                                   string `json:",omitempty"`
	MissingCheckpoint                          bool   `json:",omitempty"`
	DeviceAuthority, AgentAuthority            string
	Turn, ClaimID                              string
	Generation, Seen                           uint64
	Phase                                      phase
	Epoch, Revision                            uint64
	Operation, User, Topic, Agent, Attempt     string
	Commit, Park                               []byte `json:",omitempty"`
	CommitID, SummaryJSON                      string `json:",omitempty"`
	DeadlineMS                                 int64  `json:",omitempty"`
	FinalID, Reason                            string
	EventTime                                  int64
	Retries                                    uint32
	Due                                        int64
	WorkspaceKey, Workspace, Assistant, Source string
	Viewer, Scope, OriginActionID              string
	PublicSeq                                  uint64
	RouteVersion, ViewSeq, TraceSeq, Pending   uint64
	Extended                                   bool
	FinalRevision                              uint64
	TraceIncomplete                            bool
	RecordRevision                             uint64
	Reconcile                                  bool            `json:",omitempty"`
	FollowUpSeq                                uint64          `json:",omitempty"`
	AdoptedIDs                                 map[string]bool `json:",omitempty"`
	FollowUps                                  bool            `json:",omitempty"`
	AdoptIteration                             uint32          `json:",omitempty"`
	AdoptSeq                                   uint64          `json:",omitempty"`
	AdoptedThrough                             uint32          `json:",omitempty"`
	ProgressThrough                            uint32          `json:",omitempty"`
	Closed                                     bool            `json:",omitempty"`
	AttemptDigest                              string          `json:",omitempty"`
	attemptResult                              []byte
	TracePrefix                                string `json:",omitempty"`
	parkSummary                                string
	TraceExpiry                                int64 `json:",omitempty"`
	traceRecords                               []traceRecord
	writes                                     *changes
	token                                      string
	acquire                                    bool
	priorEpoch                                 uint64
	priorClaim                                 string
	leased                                     time.Time
}

type journal struct {
	db                   *redis.Client
	workerID, deployment string
	capacity             int
	service              *Service
}

func newID() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(id[:])
}

func openJournal(shared *sharedJournal, capacity int) *journal {
	return &journal{db: shared.db, workerID: "worker-" + newID(), deployment: shared.deployment, capacity: capacity}
}

func (j *job) key() []byte { return []byte(fmt.Sprintf("%d/%s", j.Generation, j.Turn)) }

func (s *journal) keys(turn string) []string {
	key := durable.TurnKey(s.deployment, turn)
	prefix := durable.Prefix(s.deployment, durable.Partition(turn))
	return []string{key, prefix + "runnable", key + ":parts", key + ":commands", prefix + "retire", prefix + "scopes"}
}

func (s *journal) execute(ctx context.Context, turn string, args ...any) ([]any, error) {
	ctx, cancel := context.WithTimeout(ctx, durable.Timeout)
	defer cancel()
	keys := s.keys(turn)
	if len(args) > 0 && (args[0] == "save" || args[0] == "finish") {
		keys = append(keys, diagnosticKeys(s.deployment, turn)...)
		if args[0] == "save" {
			keys = append(keys, keys[0]+":records", keys[0]+":draft")
		}
	}
	result, err := scheduler.Run(ctx, s.db, keys, args...).Slice()
	if err != nil {
		return nil, unavailable()
	}
	if len(result) == 0 {
		return nil, errCorrupt
	}
	switch result[0] {
	case "ok", "duplicate", "sealed":
		return result, nil
	case "conflict":
		return nil, errMismatch
	case "stale":
		return nil, errSuperseded
	case "missing":
		return nil, errAbsent
	case "full":
		return nil, errFull
	case "ahead":
		return nil, errInboxAhead
	case "busy":
		return nil, errBusy
	default:
		return nil, errCorrupt
	}
}

// Re-read the durable cursor even when the optional notification arrived on
// another replica. Force a synchronous check on a read failure.
func (s *journal) target(j *job) uint64 {
	if s == nil || s.db == nil {
		return j.Seen
	}
	n, err := s.db.HGet(context.Background(), durable.TurnKey(s.deployment, j.Turn), "acceptedSeq").Uint64()
	if err != nil {
		return math.MaxUint64
	}
	return n
}

type runnableJob struct {
	turn, group string
	due         float64
}

// Bound each lookup by the partition count and at most one window of ready
// jobs per partition. Never read large checkpoints or commit bodies to rank
// workspaces. Claim rechecks eligibility using Redis TIME.
const dueWindow = `
local t=redis.call("TIME")
local window=redis.call("ZRANGEBYSCORE",KEYS[1],"-inf",t[1]*1000+math.floor(t[2]/1000)+0.999,"WITHSCORES","LIMIT",0,128)
local entries={}
for i=1,#window,2 do
  table.insert(entries,window[i])
  table.insert(entries,window[i+1])
  table.insert(entries,redis.call("HGET",KEYS[2],window[i]) or "")
end
return entries
`

func (s *journal) ready(ctx context.Context, active map[string]bool, counts map[string]int, last string) ([]runnableJob, error) {
	checks := make([]*redis.Cmd, durable.Partitions)
	_, err := s.db.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i := range checks {
			prefix := durable.Prefix(s.deployment, i)
			checks[i] = pipe.Eval(ctx, dueWindow, []string{prefix + "runnable", prefix + "scopes"})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var list []runnableJob
	for _, cmd := range checks {
		row, err := cmd.Slice()
		if err != nil || len(row)%3 != 0 {
			return nil, errCorrupt
		}
		for i := 0; i < len(row); i += 3 {
			id := row[i].(string)
			if active[id] {
				continue
			}
			due, err := strconv.ParseFloat(row[i+1].(string), 64)
			if err != nil {
				return nil, errCorrupt
			}
			list = append(list, runnableJob{turn: id, due: due, group: row[i+2].(string)})
		}
	}
	slices.SortStableFunc(list, func(a, b runnableJob) int {
		if n := counts[a.group] - counts[b.group]; n != 0 {
			return n
		}
		if last != "" && a.group != b.group {
			if (a.group > last) == (b.group > last) && a.group < b.group || a.group > last && b.group <= last {
				return -1
			}
			return 1
		}
		if a.due < b.due {
			return -1
		}
		if a.due > b.due {
			return 1
		}
		return 0
	})
	return list, nil
}

func (s *journal) next(active map[string]bool) (*job, error) { return s.nextFair(active, nil, "") }

func (s *journal) nextFair(active map[string]bool, counts map[string]int, last string) (*job, error) {
	ctx, cancel := context.WithTimeout(context.Background(), durable.Timeout)
	defer cancel()
	ready, err := s.ready(ctx, active, counts, last)
	if err != nil {
		return nil, err
	}
	for _, candidate := range ready {
		token, leased := newID(), time.Now()
		res, err := s.execute(ctx, candidate.turn, "claim", candidate.turn, newID(), s.workerID, token, executionLease.Milliseconds())
		if errors.Is(err, errBusy) || errors.Is(err, errAbsent) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var j job
		if len(res) != 9 || json.Unmarshal([]byte(res[1].(string)), &j) != nil || j.Turn != candidate.turn || j.WorkspaceKey != candidate.group || j.RecordRevision != uint64(res[5].(int64)) {
			return nil, errCorrupt
		}
		j.token, j.leased = token, leased
		j.Due = int64(candidate.due * 1e6)
		j.priorEpoch, j.priorClaim = j.Epoch, j.ClaimID
		j.Epoch, j.ClaimID = uint64(res[3].(int64)), res[4].(string)
		j.Retries = uint32(res[7].(int64))
		j.acquire = j.Phase != parking && j.Phase != committing && j.Phase != notifying
		if j.Phase == parked || res[2] == "parked" {
			j.acquire = true
			j.Phase = running
			j.Park = nil
			j.DeadlineMS = 0
		}
		return &j, nil
	}
	return nil, nil
}

// Renew only the scheduler token. No host round trip or business write is
// needed for a Redis heartbeat. A failed renewal does not end the lease that
// Redis already granted, so keep working and retrying until shortly before it
// expires. Losing the token to another owner cancels in-flight RPCs at once.
func (s *journal) keepLease(ctx context.Context, cancel context.CancelFunc, j *job, done chan<- struct{}) {
	defer close(done)
	tick := time.NewTicker(leaseTick)
	defer tick.Stop()
	turn, token, epoch := j.Turn, j.token, j.Epoch
	key := string(j.key())
	expires := j.leased.Add(executionLease)
	var known uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			started := time.Now()
			attempt, release := context.WithDeadline(ctx, expires.Add(-leaseTick))
			page, err := s.execute(attempt, turn, "renew", token, epoch, executionLease.Milliseconds())
			release()
			if err != nil {
				if connect.CodeOf(err) != connect.CodeUnavailable || !time.Now().Add(2*leaseTick).Before(expires) {
					cancel()
					return
				}
				continue
			}
			expires = started.Add(executionLease)
			seq := uint64(page[1].(int64))
			if seq > known && s.service != nil && s.service.signalOwner(key) {
				known = seq
			}
		}
	}
}

func (s *journal) update(j *job, delay time.Duration) error {
	if delay != 0 {
		return s.retry(j, delay)
	}
	snapshot := *j
	var head, plan []byte
	if w := j.writes; w != nil {
		if w.head.Revision != j.RecordRevision+1 || w.head.Claim != j.ClaimID {
			return errSuperseded
		}
		snapshot.RecordRevision = w.head.Revision
		var err error
		head, err = json.Marshal(w.head)
		if err != nil {
			return err
		}
		head = s.service.shared.signed(s.keys(j.Turn)[2], head)
		plan = w.plan
	}
	raw, err := json.Marshal(&snapshot)
	if err != nil {
		return err
	}
	attempt := ""
	if j.Phase == dispatched {
		attempt = j.Attempt
	}
	args := []any{"save", j.token, j.Epoch, j.RecordRevision, string(j.Phase), j.Seen, raw, j.CommitID, j.DeadlineMS, j.Reason, j.SummaryJSON, j.TraceSeq, plan, head, attempt, j.AttemptDigest, j.Attempt, j.attemptResult}
	args = s.traceArgs(j, args)
	if j.writes != nil {
		for _, part := range j.writes.parts {
			args = append(args, part.key, part.value)
		}
	}
	res, err := s.save(j.Turn, args)
	if err != nil {
		return err
	}
	j.RecordRevision = uint64(res[1].(int64))
	j.writes, j.attemptResult = nil, nil
	j.traceRecords = nil
	return nil
}

// save repeats a checkpoint that Redis did not acknowledge. What it holds, such
// as a finished answer, exists nowhere else, and the lease makes a repeat safe:
// the script recognizes an applied save and refuses a former owner.
func (s *journal) save(turn string, args []any) ([]any, error) {
	end, pause := time.Now().Add(executionLease), 50*time.Millisecond
	for {
		res, err := s.execute(context.Background(), turn, args...)
		if connect.CodeOf(err) != connect.CodeUnavailable || !time.Now().Add(pause).Before(end) {
			return res, err
		}
		time.Sleep(pause)
		pause = min(2*pause, leaseTick)
	}
}

func (s *journal) retry(j *job, delay time.Duration) error {
	_, err := s.execute(context.Background(), j.Turn, "retry", j.token, j.Epoch, delay.Milliseconds(), j.Retries)
	return err
}

func (s *journal) remove(j *job, reason string) error {
	var snapshot []byte
	if j.Phase == parked && reason == "" {
		j.Park = nil
		var err error
		snapshot, err = json.Marshal(j)
		if err != nil {
			return err
		}
	}
	var seal []byte
	if reason != "" && j.TracePrefix != "" {
		// Steps of the refused boundary never reached the recording.
		var err error
		if seal, err = j.traceSeal("interrupted", len(j.traceRecords) > 0); err != nil {
			return err
		}
	}
	_, err := s.execute(context.Background(), j.Turn, "finish", j.token, j.Epoch, string(j.Phase), reason, snapshot, j.parkSummary, seal, j.TraceSeq)
	return err
}

func (s *journal) reserve(ctx context.Context, j *job, action *v1.Action) error {
	p := action.Proposal
	payload, err := wire.Marshal(action)
	if err != nil {
		return err
	}
	_, err = s.execute(ctx, j.Turn, "reserve", j.token, j.Epoch, "dispatch:"+p.DispatchId, payload)
	return err
}
