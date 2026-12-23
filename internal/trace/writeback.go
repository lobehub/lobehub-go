package trace

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

// writeBack writes the finished trace where the previous engine put it. This
// has its own workers and lease: an outage of that bucket delays neither the
// recordings of other turns nor the end of a turn. A repeat after a crash
// replaces the file with the same one.
func (s *Service) writeBack(ctx context.Context, turn string) error {
	token := rand.Text()
	raw, err := s.run(ctx, writeScript, turn, token, s.writeLease.Milliseconds()).StringSlice()
	if err != nil || len(raw) == 0 {
		return err
	}
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	go s.hold(work, cancel, turn, token)
	if err = s.final(work, turn, token, raw); err != nil && !errors.Is(err, errLost) {
		s.retry(ctx, turn, token, "final", err)
	}
	return err
}

func (s *Service) final(ctx context.Context, turn, token string, raw []string) error {
	src := source{about: &about{}, end: &ending{}}
	if json.Unmarshal([]byte(raw[0]), src.about) != nil || raw[1] != "" && json.Unmarshal([]byte(raw[1]), &src.newest) != nil || json.Unmarshal([]byte(raw[2]), src.end) != nil {
		return errCorrupt
	}
	src.received, _ = strconv.ParseUint(raw[4], 10, 64)
	now, _ := strconv.ParseInt(raw[5], 10, 64)
	again, retired := raw[6] != "", raw[7] != ""
	for i := 8; i < len(raw); i += 2 {
		events, err := eventsOf([]byte(raw[i+1]))
		if err != nil {
			return err
		}
		src.results = append(src.results, result{raw[i], events})
	}
	// Without a single step there is nothing to read, and the turn has no path to
	// a trace.
	if src.received > 0 {
		var err error
		if again {
			err = s.addResults(ctx, turn, &src)
		} else {
			err = s.create(ctx, turn, &src)
		}
		if err != nil {
			return err
		}
		if err = s.tell(ctx, turn, token, &src, now, retired); err != nil {
			return err
		}
	}
	call, cancel := short(ctx)
	defer cancel()
	if ok, err := s.run(call, finishScript, turn, token, len(src.results), src.about.Days).Int(); err != nil {
		return err
	} else if ok != 1 {
		return errLost
	}
	return nil
}

func (s *Service) create(ctx context.Context, turn string, src *source) error {
	out, err := s.snapshots.Create(ctx, src.about.Path)
	if err != nil {
		return err
	}
	defer out.Abort()
	gaps, err := writeSnapshot(ctx, s.recordings, src, out)
	if err != nil {
		return err
	}
	if err = out.Commit(); err != nil {
		return err
	}
	if gaps > 0 {
		s.log.Warn("a finished trace has gaps", "turn", turn, "missing", gaps, "steps", src.received)
	}
	return nil
}

// addResults adds what arrived after the first write to the file that is there.
// The recording may be gone by now, or a part of it: the file is worth more than
// what could be put together again.
func (s *Service) addResults(ctx context.Context, turn string, src *source) error {
	in, tag, err := s.snapshots.Open(ctx, src.about.Path)
	if errors.Is(err, errMissing) {
		s.log.Warn("a finished trace was deleted, and is written once more", "turn", turn)
		return s.create(ctx, turn, src)
	}
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := s.snapshots.Replace(ctx, src.about.Path, tag)
	if err != nil {
		return err
	}
	defer out.Abort()
	var revision uint64
	if src.newest != nil {
		revision = src.newest.Revision
	}
	if changed, err := amend(in, src.results, revision, out); err != nil || !changed {
		return err
	}
	return out.Commit()
}

// tell lets readers know that the snapshot is there.
func (s *Service) tell(ctx context.Context, turn, token string, src *source, now int64, retired bool) error {
	file := written{Key: src.about.Path, WrittenAt: dateOf(now)}
	if src.newest != nil {
		file.Revision = src.newest.Revision
	}
	if !retired {
		hour := time.UnixMilli(now).UTC().Format("2006010215")
		state, err := s.run(ctx, indexScript, turn, token, hour).Int()
		if err != nil {
			return err
		}
		if state < 0 {
			return errLost
		}
		if state > 0 {
			body := encode(indexed{Operation: turn, CompletedAt: dateOf(src.end.CompletedAt), SnapshotKey: file.Key, Revision: file.Revision})
			if err = s.recordings.PutIndex(ctx, indexKey(hour, turn), body); err != nil {
				return err
			}
		}
	}
	// When someone emptied the bucket, readers find the snapshot without it.
	return updateLatest(ctx, s.recordings, src.about.Root, func(doc *latest) bool {
		if doc.Revision == 0 {
			return false
		}
		doc.Snapshot = &file
		return true
	})
}

// hold renews the lease, because a long trace takes longer. Losing it stops the
// work.
func (s *Service) hold(ctx context.Context, cancel context.CancelFunc, turn, token string) {
	tick := time.NewTicker(s.writeLease / 4)
	defer tick.Stop()
	for last := time.Now(); ; {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		asked := time.Now()
		call, stop := context.WithTimeout(ctx, s.writeLease/4)
		held, err := s.run(call, renewScript, turn, token, s.writeLease.Milliseconds()).Int()
		stop()
		if err == nil && held == 1 {
			last = asked
		} else if err == nil || time.Since(last) > s.writeLease*3/4 {
			cancel()
			return
		}
	}
}
