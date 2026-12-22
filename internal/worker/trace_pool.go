package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf16"
)

// The host verifies a private value with SHA256(JSON.stringify(value)).
// Go maps reorder object properties and json.Marshal escapes HTML. Keep the
// provider's property order, moving only array-index names to the front as
// ECMAScript does. Number spelling uses the same binary64 value as the reader.
var errTraceContext = errors.New("incomplete context references")

func traceValueHash(raw json.RawMessage) (string, error) {
	body, err := jsValue(raw, false)
	if err != nil {
		return "", errTraceContext
	}
	return fingerprint(body), nil
}

type traceContext struct {
	Pool      map[string]json.RawMessage `json:"pool"`
	InputRefs map[string]string          `json:"inputRefs"`
	OutputRef string                     `json:"outputRef"`
}
type traceList struct {
	Base string   `json:"base,omitempty"`
	Refs []string `json:"refs"`
}
type tracePoolIndex struct {
	Entries [][2]string `json:"entries"`
	Inputs  []string    `json:"inputs"`
	List    *traceList  `json:"list,omitempty"`
	Output  string      `json:"output,omitempty"`
	Version int         `json:"version"`
}

func traceRef(s string) bool {
	if s == "" || len(s) > 1024 {
		return false
	}
	length := 0
	for _, r := range s {
		length += utf16.RuneLen(r)
	}
	return length <= 256
}

// Index metadata alone is sufficient for resolving value ownership and list
// ancestry. Private messages and definitions remain in the original segment.
func indexTraceContext(ce *traceContext) (*tracePoolIndex, error) {
	if ce == nil || ce.Pool == nil && ce.InputRefs == nil && ce.OutputRef == "" {
		return nil, nil
	}
	if len(ce.Pool) > 65536 || len(ce.InputRefs) > 1024 {
		return nil, errTraceContext
	}
	idx := &tracePoolIndex{Version: 1, Entries: make([][2]string, 0, len(ce.Pool)), Inputs: make([]string, 0, len(ce.InputRefs))}
	for k, raw := range ce.Pool {
		if !traceRef(k) {
			return nil, errTraceContext
		}
		h, err := traceValueHash(raw)
		if err != nil {
			return nil, err
		}
		idx.Entries = append(idx.Entries, [2]string{fingerprint([]byte(k)), h})
	}
	slices.SortFunc(idx.Entries, func(a, b [2]string) int { return bytes.Compare([]byte(a[0]), []byte(b[0])) })
	for name, id := range ce.InputRefs {
		if !traceRef(name) || !traceRef(id) {
			return nil, errTraceContext
		}
		idx.Inputs = append(idx.Inputs, fingerprint([]byte(id)))
	}
	slices.Sort(idx.Inputs)
	if ce.OutputRef != "" {
		if !traceRef(ce.OutputRef) {
			return nil, errTraceContext
		}
		idx.Output = fingerprint([]byte(ce.OutputRef))
		if raw, ok := ce.Pool[ce.OutputRef]; ok {
			var list traceList
			if json.Unmarshal(raw, &list) != nil || list.Refs == nil || len(list.Refs) > 65536 {
				return nil, errTraceContext
			}
			if list.Base != "" {
				if !traceRef(list.Base) || list.Base == ce.OutputRef {
					return nil, errTraceContext
				}
				list.Base = fingerprint([]byte(list.Base))
			}
			for i, id := range list.Refs {
				if !traceRef(id) {
					return nil, errTraceContext
				}
				list.Refs[i] = fingerprint([]byte(id))
			}
			idx.List = &list
		}
	}
	return idx, nil
}

// Each link is [start, parent, value owners, input owners]. Consecutive
// local message lists collapse into a range, so a point lookup never has
// to expand the full history or fetch unrelated provider parameters.
type traceLink struct {
	Start, Parent  uint64
	Values, Inputs []uint64
}

func (l traceLink) MarshalJSON() ([]byte, error) {
	return json.Marshal([4]any{l.Start, l.Parent, l.Values, l.Inputs})
}

type traceValueOwner struct {
	digest string
	seq    uint64
}
type traceListOwner struct {
	seq  uint64
	link traceLink
}
type tracePool struct {
	owners map[string]traceValueOwner
	lists  map[string]traceListOwner
}

func newTracePool() *tracePool {
	return &tracePool{owners: map[string]traceValueOwner{}, lists: map[string]traceListOwner{}}
}

func (p *tracePool) sources(keys []string, seq uint64) ([]uint64, error) {
	ids := []uint64{}
	seen := map[uint64]bool{}
	for _, id := range keys {
		owner, ok := p.owners[id]
		if !ok || owner.seq > seq {
			return nil, errTraceContext
		}
		if owner.seq != seq && !seen[owner.seq] {
			ids = append(ids, owner.seq)
			seen[owner.seq] = true
		}
	}
	return ids, nil
}
func (p *tracePool) add(seq uint64, idx *tracePoolIndex) (traceLink, error) {
	link := traceLink{Start: seq, Values: []uint64{}, Inputs: []uint64{}}
	if idx == nil || idx.Version != 1 || idx.Entries == nil || idx.Inputs == nil {
		return link, errTraceContext
	}
	for _, entry := range idx.Entries {
		id, h := entry[0], entry[1]
		if !traceDigestPattern.MatchString(id) || !traceDigestPattern.MatchString(h) {
			return link, errTraceContext
		}
		prev, ok := p.owners[id]
		if ok && prev.digest != h {
			return link, errTraceContext
		}
		if !ok {
			p.owners[id] = traceValueOwner{h, seq}
		}
	}
	var err error
	link.Inputs, err = p.sources(idx.Inputs, seq)
	if err != nil {
		return link, err
	}
	if list := idx.List; list != nil {
		if _, ok := p.owners[idx.Output]; !ok {
			return link, errTraceContext
		}
		link.Values, err = p.sources(list.Refs, seq)
		if err != nil {
			return link, err
		}
		if list.Base != "" {
			parent, ok := p.lists[list.Base]
			if !ok || list.Base == idx.Output || parent.seq >= seq {
				return link, errTraceContext
			}
			if len(link.Values) == 0 && len(parent.link.Values) == 0 && parent.seq == seq-1 {
				link.Start, link.Parent = parent.link.Start, parent.link.Parent
			} else {
				link.Parent = parent.seq
			}
		}
		p.lists[idx.Output] = traceListOwner{seq, link}
	} else if idx.Output != "" {
		src, ok := p.lists[idx.Output]
		if !ok || src.seq >= seq {
			return link, errTraceContext
		}
		link.Parent = src.seq
	}
	return link, nil
}
