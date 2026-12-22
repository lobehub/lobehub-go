package worker

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func fixtureContext(n int) map[string]any {
	id, list := fmt.Sprint("m-", n), fmt.Sprint("l-", n)
	node := map[string]any{"refs": []string{id}}
	if n > 1 {
		node["base"] = fmt.Sprint("l-", n-1)
	}
	refs := map[string]string{"temperature": "temp"}
	if n <= 128 {
		refs["tools"] = "defs"
	}
	if n > 1 {
		refs["tool_choice"] = "choice"
	}
	pool := map[string]any{
		id:   map[string]any{"role": "user", "content": fmt.Sprintf("message %d <tag> & 🙂", n)},
		list: node,
	}
	if n == 1 {
		pool["temp"] = 0
		pool["defs"] = []any{map[string]string{"name": "lookup"}}
		pool["choice"] = "auto"
	}
	return map[string]any{"inputRefs": refs, "outputRef": list, "pool": pool}
}

func writeContextFixture(t *testing.T, a traceArchive, u archiveUpdate, count int) *v1.TracePublication {
	t.Helper()
	for i := 1; i <= count; i++ {
		u.Batches = append(u.Batches, traceFixtureBatch(t, u, i, fixtureContext(i)))
		if i%64 == 0 || i == count {
			if i == count {
				u.Seal = fixtureSeal(u, uint64(count))
			}
			u.Previous = writeFixture(t, a, u)
			u.Batches = nil
		}
	}
	return u.Previous
}

func TestTraceExportFrozenCallsAndLateSignals(t *testing.T) {
	a, u := manifestFixture()
	u.Timings = map[uint64]traceTiming{}
	for _, n := range []uint64{1, 3, 101, 129} {
		u.Timings[n] = traceTiming{Attempt: fmt.Sprint("a-", n), Epoch: u.Epoch, Iteration: uint32(n), Model: "m", Provider: "p", Status: "failed", Reserved: 100, Timing: map[string]int64{"providerSentAtMs": 101}}
	}
	last := writeContextFixture(t, a, u, 129)
	if last.State != "ready" || last.Revision != 3 || last.CoveredSeq != 129 {
		t.Fatal("invalid export", last)
	}
	doc := a.manifest(t, last)
	if len(doc.Links) != 2 || len(doc.Pages) != 5 {
		t.Fatal("missing directory pages")
	}
	var links map[uint64][]json.RawMessage
	a.decode(t, u.Root+"directory-"+doc.Links[129]+".json.zst", &links)
	if len(links[129]) != 4 || string(links[129][0]) != "1" || string(links[129][3]) != "[1]" {
		t.Fatal("incompatible list backlinks")
	}
	type legacyStep struct {
		Context struct {
			Payload map[string]json.RawMessage `json:"payload"`
		} `json:"context"`
		Engine *traceContext     `json:"contextEngine"`
		Events []json.RawMessage `json:"events"`
	}
	var snapshot struct {
		Operation string       `json:"operationId"`
		Cost      float64      `json:"totalCost"`
		Total     int          `json:"totalSteps"`
		Steps     []legacyStep `json:"steps"`
	}
	a.decode(t, last.ExportKey, &snapshot)
	if snapshot.Operation != u.Operation || snapshot.Cost != 0.34 || snapshot.Total != 129 || len(snapshot.Steps) != 129 {
		t.Fatal("wrong summary")
	}
	for i, step := range snapshot.Steps {
		payload := step.Context.Payload
		if step.Engine == nil || len(step.Engine.Pool) == 0 || string(payload["temperature"]) != "0" ||
			string(payload["model"]) != `"fixture"` || i > 0 && string(payload["tool_choice"]) != `"auto"` {
			t.Fatal("unrestored input", i)
		}
		expected := ""
		if i == 0 {
			expected = `[{"name":"lookup"}]`
		}
		if i == 128 {
			expected = "[]"
		}
		if string(payload["tools"]) != expected {
			t.Fatal("lost tool inheritance or reset", i)
		}
		if len(step.Events) > 0 {
			t.Fatal("speculative signal")
		}
	}
	u.Previous = last
	u.Signals = json.RawMessage(`[{"type":"loop.signal.unknown","data":{},"timestamp":1000}]`)
	u.Seal = fixtureSeal(u, 129)
	next := writeFixture(t, a, u)
	if next.ExportKey == last.ExportKey || next.Version == last.Version || next.State != "ready" {
		t.Fatal("lost signal publication")
	}
	var changed struct {
		Steps []legacyStep `json:"steps"`
	}
	a.decode(t, next.ExportKey, &changed)
	if len(changed.Steps[128].Events) != 1 || len(changed.Steps[127].Events) != 0 {
		t.Fatal("signal on wrong step")
	}
	frozen := a.manifest(t, last)
	if frozen.Completion != nil || a.manifest(t, next).Completion == nil {
		t.Fatal("unfrozen history")
	}
	testHostTraceReader(t, a, next)
}

// Exercise the existing TypeScript reader, including archived value hashes,
// without rewriting the host checkout or starting an application server.
func testHostTraceReader(t *testing.T, a *recordingStore, p *v1.TracePublication) {
	t.Helper()
	dir := os.Getenv("LOOP_TEST_TRACE_OSS")
	if dir == "" {
		return
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	temp := t.TempDir()
	for key, body := range a.objects {
		if !strings.HasPrefix(key, p.Root) || traceObjectLimit(key) == 0 {
			t.Fatal("unexpected trace key")
		}
		if err = os.WriteFile(filepath.Join(temp, filepath.Base(key)), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	const script = `
  import { readFile } from 'node:fs/promises';
  import { join, basename } from 'node:path';
  import { strict as assert } from 'node:assert';
  import { TraceManifest } from './apps/server/src/services/agentLoop/traceArchive/manifest.ts';
  import { indexedPool } from './apps/server/src/services/agentLoop/traceArchive/directory.ts';
  import { readSegment, selectStep } from './apps/server/src/services/agentLoop/traceArchive/codec.ts';
  import { digest, expandStep } from './apps/server/src/services/agentLoop/traceArchive/pool.ts';
  async function verify(){
    const { ROOT, REF, OBJECTS } = process.env;
    const storage = { async getFileByteArray(key){
      assert.ok(key.startsWith(ROOT));
      return readFile(join(OBJECTS,basename(key)));
    }};
    const index = await TraceManifest.open(storage, ROOT, REF, 'op-compat', 4);
    assert.equal(index.archive.state,'ready');
    assert.equal((await index.at(1)).archive.coveredSeq,64);
    const first = await index.attemptPage(0,100);
    assert.equal(first.nextOffset,100);
    assert.deepEqual(first.rows.map(r=>r.attemptId),['a-1','a-3']);
    assert.deepEqual((await index.attemptPage(1,1)).rows,[]);
    const tail = await index.attemptPage(100,100);
    assert.equal(tail.nextOffset,undefined);
    assert.deepEqual(tail.rows.map(r=>r.attemptId),['a-101','a-129']);
    assert.equal(tail.rows[1].timing.providerSentAtMs,101);
    assert.deepEqual((await (await index.at(1)).attemptPage(0,100)).rows,first.rows);
    const selection = await index.selection([1,129]);
    const load = async e => selectStep(e,await readSegment(storage,e.objectKey, ROOT));
    const target = index.withCompletion(await load(selection[1]));
    assert.equal(target.events.at(-1).type,'loop.signal.unknown');
    assert.equal((await index.at(3)).withCompletion(await load(selection[1])).events,undefined);
    const pool = await indexedPool(index,[129]);
    const plan = pool.plan(target.contextEngine);
    const values = new Map();
    for(const row of await index.range(1,129)){
      const step = await load(row);
      for(const [key,value] of Object.entries(step.contextEngine.pool)){
        const id = digest(key);
        assert.equal(pool.owner(id).digest,digest(JSON.stringify(value)));
        values.set(id,value);
      }
    }
    const step = expandStep(target,plan,values);
    assert.equal(step.contextEngine.output.length,129);
    assert.equal(step.contextEngine.output[128].content,'message 129 <tag> & 🙂');
    assert.equal(step.context.payload.temperature,0);
    assert.equal(step.context.payload.tool_choice,'auto');
  }
  verify().catch(e=>{ console.error(e);process.exitCode=1 });
  `
	cmd := exec.CommandContext(t.Context(), filepath.Join(abs, "node_modules/.bin/tsx"), "-e", script)
	cmd.Dir = abs
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "REF=" + p.Ref, "ROOT=" + p.Root, "OBJECTS=" + temp}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("host trace reader failed: %v\n%.2048s", err, out)
	}
	t.Log("verified host TraceManifest, sparse model attempts, frozen revisions, readSegment, indexedPool and expandStep")
}

func TestTraceExportOnlyAtParkOrSeal(t *testing.T) {
	for _, reason := range []string{"waiting_for_human", "waiting_for_async_tool", "waiting_for_client"} {
		t.Run(reason, func(t *testing.T) {
			a, u := manifestFixture()
			u.Batches = []*v1.TraceBatch{traceFixtureBatch(t, u, 1, fixtureContext(1))}
			first := writeFixture(t, a, u)
			if first.ExportKey != "" {
				t.Fatal("routine append generated an export")
			}
			u.Previous = first
			u.Batches = nil
			u.Parked = true
			u.Summary = json.RawMessage(fmt.Sprintf(`{"operationId":"op-compat","completionReason":%q,"userId":"test-user"}`, reason))
			waiting := writeFixture(t, a, u)
			if waiting.State != "recording" || waiting.ExpectedSeq != 0 || waiting.ExportKey == "" || waiting.CoveredSeq != 1 {
				t.Fatal("lost parked snapshot")
			}
			var stage map[string]json.RawMessage
			a.decode(t, waiting.ExportKey, &stage)
			if string(stage["completionReason"]) != fmt.Sprintf("%q", reason) || stage["completedAt"] != nil {
				t.Fatal("waiting snapshot looks terminal")
			}
			if next := writeFixture(t, a, u); next.ExportKey != waiting.ExportKey || next.Ref != waiting.Ref {
				t.Fatal("non-idempotent waiting export")
			}
			u.Previous = waiting
			u.Epoch++
			u.Parked = false
			u.Batches = []*v1.TraceBatch{traceFixtureBatch(t, u, 2, fixtureContext(2))}
			resumed := writeFixture(t, a, u)
			if resumed.State != "recording" || resumed.ExportKey != "" {
				t.Fatal("resumed iteration repeated full export")
			}
			u.Previous = resumed
			u.Seal = fixtureSeal(u, 2)
			u.Batches = nil
			u.Summary = json.RawMessage(`{"completionReason":"done","completedAt":200,"userId":"test-user"}`)
			final := writeFixture(t, a, u)
			if final.State != "ready" || final.ExportKey == waiting.ExportKey || final.ExportKey == "" {
				t.Fatal("no terminal snapshot")
			}
		})
	}
}

func TestTraceExportLongProfile(t *testing.T) {
	a, u := manifestFixture()
	current := writeContextFixture(t, a, u, 816)
	doc := a.manifest(t, current)
	if current.CoveredSeq != 816 || current.Revision != 13 || current.State != "ready" || len(doc.Pages) != 26 || len(doc.Links) != 7 {
		t.Fatal("incorrect 816-step directory", current)
	}
	var snapshot struct {
		Steps []json.RawMessage `json:"steps"`
	}
	a.decode(t, current.ExportKey, &snapshot)
	if len(snapshot.Steps) != 816 {
		t.Fatal("truncated export")
	}
	bytes := 0
	for _, v := range a.objects {
		bytes += len(v)
	}
	t.Logf("steps=816 revisions=%d leaves=%d links=%d objects=%d compressedBytes=%d exportBytes=%d", current.Revision, len(doc.Pages), len(doc.Links), len(a.objects), bytes, len(a.objects[current.ExportKey]))
}
