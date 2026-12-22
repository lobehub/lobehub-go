package worker

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestTracePoolMatchesJSONSerialization(t *testing.T) {
	// SHA256(JSON.stringify(JSON.parse(raw))) from the host's Node reader.
	// Order, escaped HTML, control characters, negative zero and numeric
	// property names all affect the bytes used to verify the pool.
	raw := json.RawMessage(`{"z":"\u003c\u0026\u003e\u2028\u2029\b\f\t\n\r\u0000\\\"","1":true,"4":{"4":4,"0":"😅"},"a":1e+21,"__proto__":[-0,1e-7,1e-6,9007199254740993,0.0015000]}`)
	digest, err := traceValueHash(raw)
	if err != nil || digest != "6b4394a9c7a7927910d63cb37dcb7714d119d1ee01061987ee47bbcc4394e145" {
		t.Fatal("incompatible context digest", err, digest)
	}
	for _, bad := range []string{`{"key":false,"key":true}`, `{}[]`, `[1,]`} {
		if _, err = traceValueHash(json.RawMessage(bad)); err == nil {
			t.Fatal("ambiguous context accepted")
		}
	}
}

func TestTracePoolRejectsInconsistentReferences(t *testing.T) {
	pool := newTracePool()
	for i, check := range []struct {
		ce  string
		bad bool
	}{
		{`{"pool":{"message":{"role":"user"},"node":{"refs":["message"]}},"outputRef":"node"}`, false},
		{`{"inputRefs":{"p":"message"},"pool":{"another":{"refs":[],"base":"node"}},"outputRef":"another"}`, false},
		{`{"pool":{"message":{"role":"assistant"}}}`, true},
		{`{"inputRefs":{"tools":"absent"}}`, true},
		{`{"pool":{"list":{"base":"list","refs":[]}},"outputRef":"list"}`, true},
		{`{"pool":{"a":{"base":"absent","refs":[]}},"outputRef":"a"}`, true},
		{`{"pool":{"b":{"refs":["other"]}},"outputRef":"b"}`, true},
	} {
		var ce traceContext
		if err := json.Unmarshal([]byte(check.ce), &ce); err != nil {
			t.Fatal(err)
		}
		idx, err := indexTraceContext(&ce)
		var link traceLink
		if err == nil {
			link, err = pool.add(uint64(i+1), idx)
		}
		if errors.Is(err, errTraceContext) != check.bad {
			t.Fatal(i, err)
		}
		if i == 1 && (link.Start != 1 || link.Parent != 0 || len(link.Inputs) != 1 || link.Inputs[0] != 1) {
			t.Fatal("incorrect context link", link)
		}
	}
}
