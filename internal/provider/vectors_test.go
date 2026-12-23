package provider

import (
	"encoding/base64"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
)

// TestVectors compares small values with what JavaScript and LobeHub's helpers
// return. scripts/record-parity.sh writes the file; LOOP_VECTORS points the
// test at a larger one.
func TestVectors(t *testing.T) {
	name := "testdata/vectors.jsonl"
	if other := os.Getenv("LOOP_VECTORS"); other != "" {
		name = other
	}
	content, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	failed, seen := 0, map[string]int{}
	for line := range strings.Lines(string(content)) {
		value, err := js.Parse(line)
		if err != nil {
			t.Fatal(err)
		}
		vector := js.AsObject(value)
		kind := js.AsString(vector.Get("kind"))
		seen[kind]++
		if got, want := runVector(kind, vector.Get("input")), vector.Get("output"); !reflect.DeepEqual(got, want) {
			if failed++; failed <= 20 {
				t.Errorf("%s %.300s\n  go: %v\nwant: %v", kind, js.Stringify(vector.Get("input")), got, want)
			}
		}
	}
	for _, kind := range []string{"json", "bytes", "base64", "omit", "tokens"} {
		if seen[kind] == 0 {
			t.Errorf("no %s vectors", kind)
		}
	}
}

func runVector(kind string, input any) any {
	record := js.AsObject(input)
	switch kind {
	case "json":
		value, err := js.Parse(js.AsString(input))
		if err != nil {
			return nil
		}
		return string(js.Stringify(value))
	case "bytes":
		data, _ := base64.StdEncoding.DecodeString(js.AsString(record.Get("data")))
		return resolveBytesType(js.AsString(record.Get("mime")), data)
	case "base64":
		if mime := resolveBase64ImageType(js.AsString(record.Get("mime")), js.AsString(record.Get("data"))); mime != "" {
			return mime
		}
		return nil
	case "tokens":
		return float64(textTokens(js.AsString(input)))
	case "omit":
		var slots []imageSlot
		var users []int
		number := func(value any) int { n, _ := value.(float64); return int(n) }
		items, _ := js.AsArray(record.Get("slots"))
		for _, item := range items {
			slot := js.AsObject(item)
			slots = append(slots, imageSlot{
				number(slot.Get("bytes")), number(slot.Get("messageIndex")), number(slot.Get("userAnchorIndex")),
			})
		}
		items, _ = js.AsArray(record.Get("users"))
		for _, item := range items {
			users = append(users, number(item))
		}
		var omitted []int
		for i := range planImageOmissions(slots, users, imageBudget{lowWatermark: 0.6, total: 100}) {
			omitted = append(omitted, i)
		}
		slices.Sort(omitted)
		out := []any{}
		for _, i := range omitted {
			out = append(out, float64(i))
		}
		return out
	}
	return nil
}
