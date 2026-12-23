package transcript

import (
	"bufio"
	"compress/gzip"
	"os"
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
)

// The cases come from scripts/record-transcript.cts: parse() of LobeHub on random
// conversations.
func TestAConversationReadsAsLobeHubStoresIt(t *testing.T) {
	path := "testdata/transcript.jsonl.gz"
	if other := os.Getenv("LOOP_VECTORS"); other != "" {
		path = other
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	unzipped, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(unzipped)
	lines.Buffer(nil, 64<<20)
	count, failed := 0, 0
	for lines.Scan() && failed < 3 {
		count++
		parsed, err := js.Parse(string(lines.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		c := js.AsObject(parsed)
		conversation := &Transcript{Base: list(c.Get("base"))}
		before := string(js.Stringify(conversation.Base))
		if change := obj(c.Get("change")); change != nil {
			conversation.Settle(change.Get("id").(string), obj(change.Get("change")))
		}
		for _, row := range list(c.Get("rows")) {
			conversation.Put(obj(row))
		}
		if got, want := string(js.Stringify(conversation.Messages())), string(js.Stringify(c.Get("want"))); got != want {
			failed++
			from := 0
			for from < len(got) && from < len(want) && got[from] == want[from] {
				from++
			}
			from = max(0, from-80)
			t.Errorf("case %d\n got …%.400s\nwant …%.400s", count, got[from:], want[from:])
		}
		if after := string(js.Stringify(list(c.Get("base")))); after != before {
			t.Errorf("case %d changed the history in place", count)
		}
		flat, stored := conversation.Flat(), list(c.Get("stored"))
		if len(flat) != len(stored) {
			t.Fatalf("case %d: %d rows, want %d", count, len(flat), len(stored))
		}
		for i := range flat {
			for _, key := range []string{"id", "role", "parentId", "tool_call_id", "content"} {
				got, want := string(js.Stringify(obj(flat[i]).Get(key))), string(js.Stringify(obj(stored[i]).Get(key)))
				if key == "content" && want == "null" {
					want = `""`
				}
				if got != want && !(key == "content" && got == "null") {
					failed++
					t.Errorf("case %d row %d: %s is %s, want %s", count, i, key, got, want)
				}
			}
		}
	}
	if err := lines.Err(); err != nil || count == 0 {
		t.Fatal(count, err)
	}
}
