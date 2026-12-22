package worker

import (
	"encoding/json"
	"strings"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// This page is read after ordinary execution records have been collected.
// It deliberately carries neither model input nor provider usage or IDs.
type traceTiming struct {
	Attempt   string           `json:"attemptId"`
	Epoch     uint64           `json:"epoch"`
	Iteration uint32           `json:"iterationNo"`
	Model     string           `json:"model"`
	Provider  string           `json:"provider"`
	Status    string           `json:"status"`
	Reserved  int64            `json:"reservedAtMs"`
	Completed int64            `json:"completedAtMs,omitempty"`
	Timing    map[string]int64 `json:"timing,omitempty"`
}

// A plain record starts with 1. A record with observations has a type-4
// prefix followed by one JSON line, then the original plain record. A
// damaged optional observation must not prevent reading the model step.
func splitTraceTiming(data string) (string, string) {
	if len(data) > 0 && data[0] == 4 {
		metadata, raw, ok := strings.Cut(data[1:], "\n")
		if ok {
			return raw, metadata
		}
	}
	return data, ""
}

func (u *archiveUpdate) readTiming(b *v1.TraceBatch, metadata string) {
	if metadata == "" || len(metadata) > 16<<10 || !traceSafe([]byte(metadata)) {
		return
	}
	var entry struct {
		traceTiming
		CreatedAt   *time.Time `json:"createdAt"`
		CompletedAt *time.Time `json:"completedAt"`
	}
	step := b.Steps[0]
	if json.Unmarshal([]byte(metadata), &entry) != nil || step.Type != "call_llm" || step.AttemptId == "" ||
		step.AttemptId != entry.Attempt || entry.Iteration != step.IterationNo || entry.Epoch == 0 || entry.Epoch > b.Epoch ||
		entry.Provider == "" || entry.Model == "" {
		return
	}
	switch entry.Status {
	case "dispatched", "completed", "failed", "unknown":
	default:
		return
	}
	if entry.CreatedAt != nil {
		entry.Reserved = entry.CreatedAt.UnixMilli()
	}
	if entry.Reserved <= 0 || entry.Reserved > maxSequence {
		return
	}
	if entry.CompletedAt != nil {
		entry.Completed = max(0, entry.CompletedAt.UnixMilli())
	}
	if u.Timings == nil {
		u.Timings = map[uint64]traceTiming{}
	}
	u.Timings[step.Seq] = entry.traceTiming
}

// Count model attempts (including retries), not steps or successfully read
// timestamps. A missing observation leaves an empty slot, so later pages
// retain their absolute positions without scanning the original steps.
func (w *traceWriter) appendTimings(u archiveUpdate) error {
	prior := u.Previous.GetAcceptedSeq()
	pages := map[uint64]map[uint64]traceTiming{}
	for _, b := range u.Batches {
		for _, step := range b.Steps {
			if step.Type != "call_llm" || step.Seq <= prior || step.Seq > w.doc.Archive.Covered {
				continue
			}
			w.doc.AttemptCount++
			row, ok := u.Timings[step.Seq]
			if !ok {
				continue
			}
			position := w.doc.AttemptCount
			base := tracePageStart(position, traceDirectoryWidth)
			page := pages[base]
			if page == nil {
				page = map[uint64]traceTiming{}
				if old := w.doc.AttemptPages[base]; old != "" {
					if err := w.readDirectory(old, &page); err != nil {
						return err
					}
				}
				pages[base] = page
			}
			page[position] = row
		}
	}
	for base, page := range pages {
		ref, err := w.writeDirectory(page)
		if err != nil {
			return err
		}
		if w.doc.AttemptPages == nil {
			w.doc.AttemptPages = traceHashes{}
		}
		w.doc.AttemptPages[base] = ref
	}
	return nil
}
