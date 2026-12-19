package gateway

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
)

// The admin API observes the gateway's bounded cache. It cannot settle or
// interrupt a turn. An absent operation must be looked up with the host.
type opInfo struct {
	OperationID string `json:"operationId"`
	UserID      string `json:"userId"`
	TopicID     string `json:"topicId"`
	AgentID     string `json:"agentId"`
	Status      string `json:"status"`
	Epoch       uint64 `json:"epoch"`
	LastEventID string `json:"lastEventId"`
	Subscribers int    `json:"subscribers"`
	Publishing  bool   `json:"publishing"`
}

func (s *Server) wireAdmin() {
	if s.cfg.AdminToken == "" {
		return
	}
	admin := http.NewServeMux()
	admin.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		values := s.stats()
		response := map[string]any{"engine": "go-v1", "startedAt": s.startedAt}
		for k, v := range values {
			response[k] = v
		}
		reply(w, response)
	})
	admin.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		values := s.stats()
		for _, k := range []string{"users", "connections", "subscriptions", "running", "retained", "publishers", "devices", "terminals", "dispatches", "receipts", "bridges", "forwarded"} {
			typ, suffix := "gauge", ""
			if k == "dispatches" || k == "receipts" || k == "forwarded" {
				typ, suffix = "counter", "_total"
			}
			fmt.Fprintf(w, "# TYPE loop_gateway_%s%s %s\nloop_gateway_%s%s %d\n", k, suffix, typ, k, suffix, values[k])
		}
	})
	admin.HandleFunc("GET /operations", s.operations)
	admin.HandleFunc("GET /operations/{id}", s.operations)
	admin.HandleFunc("GET /operations/{id}/events", s.events)
	admin.HandleFunc("GET /devices", func(w http.ResponseWriter, _ *http.Request) {
		if s.devices == nil {
			http.Error(w, "device gateway disabled", http.StatusServiceUnavailable)
			return
		}
		reply(w, map[string]any{"devices": s.devices.Devices()})
	})
	const prefix = "/internal/v1/admin"
	handler := http.StripPrefix(prefix, admin)
	s.mux.HandleFunc(prefix+"/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Origin") != "" || subtle.ConstantTimeCompare([]byte("Bearer "+s.cfg.AdminToken), []byte(r.Header.Get("Authorization"))) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		handler.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) stats() map[string]uint64 {
	n := map[string]uint64{"connections": 0, "subscriptions": 0, "running": 0, "publishers": 0, "devices": 0, "terminals": 0, "dispatches": 0, "receipts": 0, "bridges": 0, "forwarded": 0}
	s.mu.Lock()
	n["users"] = uint64(len(s.users))
	n["retained"] = uint64(len(s.ops))
	for _, bs := range s.users {
		n["connections"] += uint64(len(bs))
	}
	for _, subs := range s.subscribers {
		n["subscriptions"] += uint64(len(subs))
	}
	for _, op := range s.ops {
		if op.status == "running" {
			n["running"]++
		}
		if op.publisher != nil {
			n["publishers"]++
		}
	}
	s.mu.Unlock()
	if s.devices != nil {
		stats := s.devices.Stats()
		n["devices"], n["terminals"], n["dispatches"], n["receipts"] = stats.Devices, stats.Terminals, stats.Dispatches, stats.Receipts
	}
	return n
}

func (s *Server) info(op *operation) opInfo {
	return opInfo{op.OperationID, op.UserID, op.TopicID, op.AgentID, op.status, op.Epoch, strconv.FormatUint(op.seq, 10), len(s.subscribers[op.OperationID]), op.publisher != nil}
}

func (s *Server) operations(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if id := r.PathValue("id"); id != "" {
		op := s.ops[id]
		if op == nil {
			s.mu.Unlock()
			http.NotFound(w, r)
			return
		}
		info := s.info(op)
		s.mu.Unlock()
		reply(w, info)
		return
	}
	ops := make([]opInfo, 0, len(s.ops))
	for _, op := range s.ops {
		ops = append(ops, s.info(op))
	}
	s.mu.Unlock()
	sort.Slice(ops, func(i, j int) bool { return ops[i].OperationID < ops[j].OperationID })
	reply(w, map[string]any{"operations": ops})
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	var cursor uint64
	if raw := r.URL.Query().Get("after"); raw != "" {
		var err error
		cursor, err = strconv.ParseUint(raw, 10, 53)
		if err != nil {
			http.Error(w, "invalid cursor", http.StatusBadRequest)
			return
		}
	}
	s.mu.Lock()
	op := s.ops[r.PathValue("id")]
	if op == nil {
		s.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	frames, gap := op.since(cursor)
	projected := make([]json.RawMessage, len(frames))
	for i := range frames {
		projected[i] = frames[i]
	}
	result := map[string]any{"events": projected, "gap": gap, "lastEventId": strconv.FormatUint(op.seq, 10), "status": op.status}
	s.mu.Unlock()
	reply(w, result)
}
