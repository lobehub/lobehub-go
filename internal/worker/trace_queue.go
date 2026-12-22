package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"sync/atomic"
	"time"
	"unicode/utf8"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
)

const (
	traceBatchSteps   = 64
	traceBatchBytes   = 1 << 20
	traceGatherWindow = 10 * time.Second
	traceWorkers      = 4
	traceLease        = 2 * time.Minute
)

type archiveUpdate struct {
	Deployment  string
	Operation   string
	Root        string
	ExpiresAtMs int64
	Epoch       uint64
	Previous    *v1.TracePublication
	Batches     []*v1.TraceBatch
	Timings     map[uint64]traceTiming // newly staged model attempts, keyed by Trace step
	Seal        *v1.TraceSeal
	Signals     json.RawMessage
	Summary     json.RawMessage
	Parked      bool
	Loss        bool
}

type traceRecord struct {
	seq     uint64
	data    []byte
	attempt string
}

type diagnostics struct {
	service *Service
	archive traceArchive
	enabled atomic.Bool
}

func newDiagnostics(s *Service, archive traceArchive) *diagnostics {
	d := &diagnostics{service: s, archive: archive}
	d.enabled.Store(archive != nil)
	return d
}

func traceRoot(workspace, user, op string) string {
	name := []byte{'['}
	if workspace == "" {
		name = append(name, "null"...)
	} else {
		name = appendJSString(name, workspace)
	}
	name = appendJSString(append(name, ','), user)
	name = append(name, ']')
	return "agent-traces/v1/" + fingerprint(name) + "/" + fingerprint([]byte(op)) + "/"
}

// A plan only names its own immutable tenant and operation. Do not let
// diagnostic configuration or expiry break an otherwise valid execution.
func (s *Service) bindTrace(j *job, p *v1.Plan) {
	j.TracePrefix, j.TraceExpiry = "", 0
	if p.GetTracePolicy() != "full" || s.diagnostics == nil || !s.diagnostics.enabled.Load() {
		return
	}
	if p.TracePrefix != traceRoot(j.Workspace, j.User, j.Operation) || j.Turn != j.Operation || j.User == "" ||
		p.TraceExpiresAtMs <= time.Now().UnixMilli() || p.TraceExpiresAtMs > time.Now().Add(3651*24*time.Hour).UnixMilli() {
		j.TraceIncomplete = true
		return
	}
	j.TracePrefix, j.TraceExpiry = p.TracePrefix, p.TraceExpiresAtMs
}

var forbiddenTraceKey = regexp.MustCompile("(?i)^(authorization|proxy-authorization|cookie|set-cookie|api[-_]?key|access[-_]?token|refresh[-_]?token|client[-_]?secret|private[-_]?key|grant|credential|authorizationRef)$")
var errUnsafeTrace = errors.New("sensitive or malformed trace envelope")

// Check structured keys, including escaped JSON keys. A quoted prompt or
// tool argument that happens to contain header names remains plain text.
func traceSafe(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if !safeTraceValue(d, 0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

// Walk tokens directly. Decoding into a map first could discard an earlier
// credential envelope hidden by a repeated parent field in a raw extension.
func safeTraceValue(d *json.Decoder, depth int) bool {
	if depth > 80 {
		return false
	}
	tok, err := d.Token()
	if err != nil {
		return false
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return true
	}
	if delim != '[' && delim != '{' {
		return false
	}
	for d.More() {
		if delim == '{' {
			k, err := d.Token()
			key, ok := k.(string)
			if err != nil || !ok || forbiddenTraceKey.MatchString(key) {
				return false
			}
		}
		if !safeTraceValue(d, depth+1) {
			return false
		}
	}
	last, err := d.Token()
	return err == nil && (delim == '[' && last == json.Delim(']') || delim == '{' && last == json.Delim('}'))
}

func diagnosticKeys(deployment, op string) []string {
	root := durable.TurnKey(deployment, op) + ":trace"
	prefix := durable.Prefix(deployment, durable.Partition(op))
	return []string{root, root + ":queue", prefix + "traceStats", prefix + "traceDue", prefix + "traceExpiry"}
}

// The business CAS in scheduler.lua also stages every newly captured byte.
// A full spool records the gap without refusing a checkpoint. There is no
// extra network hop, and uploads never run on the execution goroutine.
func (s *journal) traceArgs(j *job, args []any) []any {
	if j.TracePrefix == "" || len(j.traceRecords) == 0 && j.Phase != parking && !j.TraceIncomplete {
		return append(args, "", 0, 0, false)
	}
	args = append(args, j.TracePrefix, j.TraceExpiry, len(j.traceRecords), j.TraceIncomplete)
	for _, r := range j.traceRecords {
		args = append(args, r.seq, r.data, r.attempt)
	}
	return args
}
