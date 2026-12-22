package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// Keep these in sync with MODEL_GENERATION_KEYS in @lobechat/agent-tracing.
// The legacy reader inherits the last tools list but reads generation
// parameters from the current step's context.payload.
var traceGenerationKeys = []string{
	"effort", "frequency_penalty", "max_tokens", "max_completion_tokens",
	"parallel_tool_calls", "presence_penalty", "reasoning", "reasoning_effort",
	"response_format", "seed", "stop", "temperature", "thinking", "thinkingBudget",
	"thinkingLevel", "tool_choice", "top_k", "top_p", "tools",
}

var errTraceSnapshotTooLarge = errors.New("compatibility export exceeds storage limit")

type snapshotBuffer struct {
	compressed bytes.Buffer
	limit      int64
}

func (b *snapshotBuffer) Write(p []byte) (int, error) {
	if int64(b.compressed.Len())+int64(len(p)) > b.limit {
		return 0, errTraceSnapshotTooLarge
	}
	return b.compressed.Write(p)
}

// Keep a single decompressed segment and the last model's referenced
// parameters. Earlier values are loaded by their original owner on demand.
type traceSnapshot struct {
	writer     *traceWriter
	pool       *tracePool
	key        string
	data       []byte
	parameters map[string]json.RawMessage
	tools      string
}
type traceObject map[string]json.RawMessage

func (s *traceSnapshot) step(e traceEntry, retain bool) ([]byte, error) {
	data := s.data
	if e.Key != s.key {
		hash := strings.TrimSuffix(strings.TrimPrefix(e.Key, s.writer.root), ".zst")
		raw, err := s.writer.get(e.Key, hash, traceSegmentBytes)
		if err != nil {
			return nil, err
		}
		data = raw
		if retain {
			s.key, s.data = e.Key, raw
		}
	}
	if e.Size <= 0 || e.Offset < 0 || e.Offset > len(data)-e.Size {
		return nil, errTraceObjectCorrupt
	}
	raw := data[e.Offset : e.Offset+e.Size]
	if fingerprint(raw) != e.Digest {
		return nil, errTraceObjectCorrupt
	}
	var header struct {
		Index *uint64 `json:"stepIndex"`
	}
	if json.Unmarshal(raw, &header) != nil || header.Index == nil || *header.Index != e.Seq-1 {
		return nil, errTraceObjectCorrupt
	}
	return raw, nil
}

func (s *traceSnapshot) parameter(ce *traceContext, id string) (json.RawMessage, error) {
	if raw, ok := s.parameters[id]; ok {
		return raw, nil
	}
	owner, ok := s.pool.owners[fingerprint([]byte(id))]
	if !ok {
		return nil, errTraceContext
	}
	raw, ok := ce.Pool[id]
	if !ok {
		leaf, err := s.writer.leaf(owner.seq)
		if err != nil {
			return nil, err
		}
		e, ok := leaf[owner.seq]
		if !ok {
			return nil, errTraceContext
		}
		data, err := s.step(e, false)
		if err != nil {
			return nil, err
		}
		var step struct {
			Context traceContext `json:"contextEngine"`
		}
		if json.Unmarshal(data, &step) != nil {
			return nil, errTraceContext
		}
		raw = step.Context.Pool[id]
	}
	digest, err := traceValueHash(raw)
	if err != nil || digest != owner.digest {
		return nil, errTraceContext
	}
	return raw, nil
}

func (s *traceSnapshot) restore(step traceObject, kind string, ce *traceContext) error {
	if ce == nil || ce.InputRefs == nil {
		return nil
	}
	context := traceObject{}
	if raw := step["context"]; len(raw) > 0 && string(raw) != "null" {
		if json.Unmarshal(raw, &context) != nil {
			return errTraceContext
		}
	} else {
		context["phase"], _ = json.Marshal(kind)
	}
	payload := traceObject{}
	if raw := context["payload"]; len(raw) > 0 && raw[0] == '{' {
		if json.Unmarshal(raw, &payload) != nil {
			return errTraceContext
		}
	}
	next := map[string]json.RawMessage{}
	for _, name := range traceGenerationKeys {
		id, ok := ce.InputRefs[name]
		if !ok {
			continue
		}
		raw, err := s.parameter(ce, id)
		if err != nil {
			return err
		}
		next[id] = raw
		if name == "tools" {
			if len(raw) == 0 || raw[0] != '[' {
				return errTraceContext
			}
			if id == s.tools {
				continue
			}
		}
		payload[name] = raw
	}
	if s.tools != "" && ce.InputRefs["tools"] == "" {
		payload["tools"] = json.RawMessage("[]")
	}
	s.tools, s.parameters = ce.InputRefs["tools"], next
	context["payload"], _ = json.Marshal(payload)
	step["context"], _ = json.Marshal(context)
	return nil
}

func (s *traceSnapshot) emit(out io.Writer, e traceEntry) error {
	raw, err := s.step(e, true)
	if err != nil {
		return err
	}
	completion := s.writer.doc.Completion
	attach := completion != nil && completion.Seq == e.Seq
	if e.Pool != nil || attach {
		var step traceObject
		if json.Unmarshal(raw, &step) != nil {
			return errTraceObjectCorrupt
		}
		if e.Pool != nil {
			var ce traceContext
			if json.Unmarshal(step["contextEngine"], &ce) != nil {
				return errTraceContext
			}
			if err = s.restore(step, e.StepType, &ce); err != nil {
				return err
			}
		}
		if attach {
			var events []json.RawMessage
			if current := step["events"]; len(current) > 0 && json.Unmarshal(current, &events) != nil {
				return errTraceObjectCorrupt
			}
			step["events"], err = json.Marshal(append(events, completion.Events...))
			if err != nil {
				return errTraceObjectCorrupt
			}
		}
		raw, err = json.Marshal(step)
		if err != nil {
			return errTraceObjectCorrupt
		}
	}
	if e.Seq > 1 {
		if _, err = io.WriteString(out, ","); err != nil {
			return err
		}
	}
	_, err = out.Write(raw)
	return err
}

func (h *traceHeader) snapshotMetadata(summary json.RawMessage) ([]byte, error) {
	fields := traceObject{}
	if len(summary) > 0 && (!traceSafe(summary) || json.Unmarshal(summary, &fields) != nil || fields == nil) {
		return nil, errUnsafeTrace
	}
	metadata := map[string]any{}
	for _, key := range []string{"agentId", "completedAt", "completionReason", "error", "model", "provider", "startedAt", "topicId", "totalCost", "totalTokens", "userId"} {
		if v := fields[key]; len(v) > 0 && string(v) != "null" {
			metadata[key] = v
		}
	}
	for _, key := range []string{"operationId", "traceId"} {
		if raw := fields[key]; len(raw) > 0 {
			var id string
			if json.Unmarshal(raw, &id) != nil || id != h.Operation {
				return nil, errTraceObjectConflict
			}
		}
		metadata[key] = h.Operation
	}
	if h.State == "recording" {
		delete(metadata, "completedAt")
		switch string(fields["completionReason"]) {
		case `"waiting_for_human"`, `"waiting_for_async_tool"`, `"waiting_for_client"`:
		default:
			metadata["completionReason"] = "waiting_for_human"
		}
	} else if _, ok := metadata["completionReason"]; !ok {
		metadata["completionReason"] = traceString(h.Cause)
	}
	metadata["totalSteps"] = h.Covered
	metadata["loop"] = map[string]any{"engine": "go-v1", "state": h.State, "version": h.Revision, "covered": h.Covered}
	raw, err := json.Marshal(metadata)
	if err != nil {
		return nil, errUnsafeTrace
	}
	return append(raw[:len(raw)-1], `,"steps":[`...), nil
}

// Recording revisions never walk the previous pages. On seal only, validate
// ordered context references and stream a compatibility snapshot. The current
// leaf, link page and compressed upload stay bounded independently of history.
func (w *traceWriter) writeSnapshot(key string, summary json.RawMessage) error {
	h := &w.doc.Archive
	header, err := h.snapshotMetadata(summary)
	if err != nil {
		return err
	}
	dst := &snapshotBuffer{limit: traceObjectLimit(key)}
	z, err := zstd.NewWriter(dst, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return err
	}
	if _, err = z.Write(header); err != nil {
		return err
	}
	s := traceSnapshot{writer: w, pool: newTracePool()}
	buildLinks := h.Covered > traceDirectoryWidth
	links := map[uint64]traceLink{}
	for start := uint64(1); start <= h.Covered; start += traceLeafWidth {
		leaf, err := w.leaf(start)
		if err != nil {
			return err
		}
		for seq := start; seq <= h.Covered && seq < start+traceLeafWidth; seq++ {
			if err = w.ctx.Err(); err != nil {
				return err
			}
			e, ok := leaf[seq]
			if !ok {
				return errTraceObjectCorrupt
			}
			if e.Pool != nil {
				link, err := s.pool.add(seq, e.Pool)
				if err != nil {
					return err
				}
				if buildLinks {
					links[seq] = link
				}
			}
			if err = s.emit(z, e); err != nil {
				return err
			}
			if len(links) > 0 && (seq%traceDirectoryWidth == 0 || seq == h.Covered) {
				base := tracePageStart(seq, traceDirectoryWidth)
				data, err := json.Marshal(links)
				if err != nil || len(data) > traceDirectoryBytes {
					return errTraceContext
				}
				ref := fingerprint(data)
				if w.doc.Links[base] != ref {
					if err = w.putVerified(w.directory(ref), w.enc.EncodeAll(data, nil)); err != nil {
						return err
					}
					w.doc.Links[base] = ref
				}
				clear(links)
			}
		}
	}
	if _, err = io.WriteString(z, "]}"); err != nil {
		return err
	}
	if err = z.Close(); err != nil {
		return err
	}
	return w.putVerified(key, dst.compressed.Bytes())
}
