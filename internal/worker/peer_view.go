package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

// Reuse the deployment's existing hint socket. No viewer subscribes,
// allocates a Redis key or leaves behind a cached copy of the response.
const (
	peerViewLimit = 1 << 20
	peerViewWait  = 600 * time.Millisecond
	peerNonceSize = 32
)

type peerViews struct {
	reading, responding       atomic.Int32
	requested, served, missed atomic.Uint64
	pending                   sync.Map // one random correlation ID -> one buffered response
}

type viewQuery struct {
	ID, Sender string
	Deadline   int64
	Input      []byte
}

func (c *sharedJournal) peerChannel(worker string, reply bool) string {
	label := ":read"
	if reply {
		label = ":reply"
	}
	return c.prefix + "view:" + fingerprint([]byte(worker)) + label
}

// Only a host-supplied destination is eligible. A missing or stale peer
// returns invalidated so that the host can serve its durable projection.
func (s *Service) requestPeerView(parent context.Context, q *v1.SnapshotRequest) (result *v1.SnapshotResponse) {
	c := s.shared
	if parent.Err() != nil || c == nil || s.store == nil || q.WorkerId == "" || len(q.WorkerId) > 128 || q.Epoch == 0 || q.HistoryRev == 0 || q.Generation == 0 || proto.Size(q) > 2048 {
		return nil
	}
	v := &c.peers
	v.requested.Add(1)
	defer func() {
		if result == nil || result.Invalidated {
			v.missed.Add(1)
		}
	}()
	defer v.reading.Add(-1)
	if v.reading.Add(1) > 16 {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, peerViewWait)
	defer cancel()
	deadline, _ := ctx.Deadline()
	input, err := wire.Marshal(q)
	if err != nil {
		return nil
	}
	id := newID()
	body, err := json.Marshal(viewQuery{ID: id, Sender: s.store.workerID, Deadline: deadline.UnixMilli(), Input: input})
	if err != nil {
		return nil
	}
	ch := make(chan []byte, 1)
	v.pending.Store(id, ch)
	defer v.pending.Delete(id)
	dest := c.peerChannel(q.WorkerId, false)
	n, err := c.db.Publish(ctx, dest, c.signed(dest, body)).Result()
	if err != nil || n != 1 {
		return nil
	}
	select {
	case <-s.stop:
		return nil
	case <-ctx.Done():
		return nil
	case raw := <-ch:
		out := new(v1.SnapshotResponse)
		if ctx.Err() != nil || proto.Unmarshal(raw, out) != nil || out.Invalidated || out.OperationId != q.OperationId || out.Scope != q.Scope ||
			out.Generation != q.Generation || out.HistoryRev != q.HistoryRev || out.Epoch != q.Epoch || out.ViewSeq < q.ViewSeq {
			return nil
		}
		if q.Scope != "owner" {
			return &v1.SnapshotResponse{OperationId: out.OperationId, Scope: out.Scope, Generation: out.Generation, Epoch: out.Epoch, HistoryRev: out.HistoryRev, ViewSeq: out.ViewSeq, Status: out.Status}
		}
		return out
	}
}

func (c *sharedJournal) receivePeerView(channel, raw string) {
	if len(raw) > peerViewLimit+peerNonceSize+sha256.Size {
		return
	}
	b, ok := c.verify(channel, []byte(raw))
	if !ok || len(b) <= peerNonceSize {
		return
	}
	if dest, ok := c.peers.pending.LoadAndDelete(string(b[:peerNonceSize])); ok {
		dest.(chan []byte) <- b[peerNonceSize:]
	}
}

func (s *Service) servePeerView(ctx context.Context, channel, raw string) {
	if len(raw) > 4096 {
		return
	}
	c := s.shared
	data, ok := c.verify(channel, []byte(raw))
	if !ok {
		return
	}
	var call viewQuery
	var q v1.SnapshotRequest
	if json.Unmarshal(data, &call) != nil || len(call.ID) != peerNonceSize || call.Sender == "" || len(call.Sender) > 128 ||
		proto.Unmarshal(call.Input, &q) != nil || q.WorkerId != s.store.workerID || q.OperationId == "" || q.UserId == "" || q.Scope == "" {
		return
	}
	until := time.UnixMilli(call.Deadline)
	if wait := time.Until(until); wait <= 0 || wait > 2*peerViewWait {
		return
	}
	if c.peers.responding.Add(1) > 8 {
		c.peers.responding.Add(-1)
		return
	}
	// Never block command delivery behind a slow subscriber or a large view.
	s.wg.Go(func() {
		defer c.peers.responding.Add(-1)
		request, cancel := context.WithDeadline(ctx, until)
		defer cancel()
		out := s.localView(&q, peerViewLimit)
		if proto.Size(out) > peerViewLimit {
			out = unavailableView(&q)
		}
		body, err := wire.MarshalAppend([]byte(call.ID), out)
		if err != nil || request.Err() != nil {
			return
		}
		reply := c.peerChannel(call.Sender, true)
		if n, err := c.db.Publish(request, reply, c.signed(reply, body)).Result(); err == nil && n == 1 && !out.Invalidated {
			c.peers.served.Add(1)
		}
	})
}
