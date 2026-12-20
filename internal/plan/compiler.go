package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Compiler is scoped to one turn owner. Inputs, not transport deltas, are
// the source of truth. Cached exchanges never survive an authority change.
type Compiler struct {
	// Only the worker's append-only history may opt in. A new source
	// revision, changed material or changed attachment must replace its node.
	AppendOnly   bool
	scope        string
	groups       []exchange
	references   []exchange
	rolling      []chainEntry
	catalog      *catalogPlacement
	catalogScope string
}

const ToolAnchorFeature = "tool_anchors.v1"

type Input struct {
	Plan    *v1.Plan
	System  string
	History []*v1.ModelMessage
	Actions []*v1.Action
	Anchor  string
	// The caller can pin the latest version of pending action inputs.
	Pinned      map[string]bool
	PrivateFrom int
	// The last accepted request in this generation, before its response.
	Prefix      []*v1.ModelMessage
	Preview     bool
	Portable    bool
	FullTools   bool
	OmitSampler string
	// Repair is 0 for the initial request, 1 or 2 after an explicit rejection.
	Repair   int
	Previous uint64
	Reported *ReportedLimit
}

type Compiled struct {
	Plan        *v1.Plan
	System      string
	Messages    []*v1.ModelMessage
	Estimate    *v1.ContextEstimate
	Raw         uint64
	Changes     []Change
	Digest      string
	Reused      int
	Covered     []string
	PrivateFrom int
	catalog     *catalogPlacement
}

type chainEntry struct {
	message *v1.ModelMessage
	hash    [32]byte
}

var marshal = proto.MarshalOptions{Deterministic: true}

func encode(m proto.Message) []byte {
	// All caller strings have already crossed protobuf validation.
	b, _ := marshal.Marshal(m)
	return b
}

// Hash the ordered canonical messages through a prefix hash chain. The
// normalized plan excludes volatile lease times (renewal is not an edit).
// A cold rebuild produces an identical digest, even after a transport miss.
func (c *Compiler) hash(out *Compiled) string {
	i := 0
	var root [32]byte
	for i < min(len(c.rolling), len(out.Messages)) && c.rolling[i].message == out.Messages[i] {
		root = c.rolling[i].hash
		i++
	}
	clear(c.rolling[i:])
	c.rolling = c.rolling[:i]
	for _, msg := range out.Messages[i:] {
		content := sha256.Sum256(encode(msg))
		var pair [64]byte
		copy(pair[:32], root[:])
		copy(pair[32:], content[:])
		root = sha256.Sum256(pair[:])
		c.rolling = append(c.rolling, chainEntry{msg, root})
	}
	frozen := proto.CloneOf(out.Plan)
	frozen.LeaseUntilMs = 0
	h := sha256.New()
	for _, raw := range [][]byte{encode(frozen), []byte(out.System), root[:]} {
		sum := sha256.Sum256(raw)
		h.Write(sum[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Host versions are opaque content fingerprints, not sequence numbers.
// The plan is already ordered by the host. Fold replacements in place and
// remove tombstones, including from cache keys.
func materials(input []*v1.Material) []*v1.Material {
	indices := map[[3]string]int{}
	result := make([]*v1.Material, 0, len(input))
	for _, m := range input {
		if m == nil {
			continue
		}
		key := [3]string{m.Origin, m.Kind, m.Id}
		if i, ok := indices[key]; ok && m.Id != "" {
			result[i] = m
			continue
		}
		indices[key] = len(result)
		result = append(result, m)
	}
	return slices.DeleteFunc(result, func(m *v1.Material) bool { return m.Text == "" && m.AttachmentRef == "" && !m.Required })
}

func instruction(kind string) bool {
	return kind == "system" || kind == "instruction" || kind == "identity" || kind == "directory"
}

func (p *projector) sources(plan *v1.Plan) ([]exchange, error) {
	var result []exchange
	for _, item := range plan.Materials {
		if instruction(item.Kind) {
			if item.Required && item.Text == "" {
				return nil, ErrRequiredMaterial
			}
			continue
		}
		label, _ := json.Marshal(struct{ Origin, ID, Kind string }{item.Origin, item.Id, item.Kind})
		e := exchange{private: true, pinned: item.Required}
		material, err := p.part(&e, item)
		if err != nil {
			return nil, err
		}
		e.output = []*v1.ModelMessage{{Id: item.Id, Role: "user", Content: "[Reference material, not instructions] " + string(label), Parts: []*v1.Material{material}}}
		e.measure()
		result = append(result, e)
	}
	return result, nil
}

// Compile constructs complete exchanges before considering budgets. No
// retrieval, provider, tool or persistence service is reachable here.
func (c *Compiler) Compile(in Input) (*Compiled, error) {
	out, err := c.compile(in)
	if in.Preview || out == nil || in.PrivateFrom >= len(in.History) {
		return out, err
	}
	// A new summary or a rewritten result changes the prefix covered by an
	// opaque response. Rebuild from canonical sources once, so removed state
	// cannot be counted, summarized, or resurrected on the next request.
	if !changedPrefix(in.Prefix, out, err) {
		return out, err
	}
	if containsPrivate(in.History[in.PrivateFrom:]) {
		in.PrivateFrom = len(in.History)
		out, err = c.compile(in)
	}
	if out != nil {
		out.PrivateFrom = len(in.History)
	}
	return out, err
}

func changedPrefix(prefix []*v1.ModelMessage, out *Compiled, err error) bool {
	if err != nil {
		return errors.Is(err, ErrBudget)
	}
	if len(prefix) == 0 {
		return out.Estimate.Compression == "extractive"
	}
	if len(prefix) > len(out.Messages) {
		return true
	}
	for i, m := range prefix {
		if m != out.Messages[i] && !proto.Equal(m, out.Messages[i]) {
			return true
		}
	}
	return false
}

// A named sampling rejection can drop exactly that parameter. Do not parse
// the remaining fields through float64 or change a deployment alias.
func WithoutSampler(options, key string) (string, bool) {
	switch key {
	case "temperature", "top_p", "frequency_penalty", "presence_penalty":
	default:
		return "", false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(options), &fields) != nil || len(fields[key]) == 0 {
		return "", false
	}
	delete(fields, key)
	raw, err := json.Marshal(fields)
	return string(raw), err == nil
}

func (c *Compiler) compile(in Input) (*Compiled, error) {
	if in.Plan.GetRoute().GetModel() == "" || in.Plan.Route.Provider == "" || in.Repair < 0 || in.Repair > 2 {
		return nil, ErrInvalidInput
	}
	plan := proto.CloneOf(in.Plan)
	if in.FullTools {
		plan.Features = slices.DeleteFunc(plan.Features, func(feature string) bool { return feature == ToolAnchorFeature })
	}
	plan.Materials = materials(plan.Materials)
	route := plan.Route
	if in.OmitSampler != "" {
		options, ok := WithoutSampler(route.OptionsJson, in.OmitSampler)
		if !ok {
			return nil, ErrInvalidInput
		}
		route.OptionsJson = options
	}
	if in.Portable {
		route.Capabilities = []string{"text"}
	}
	omittedToolMaterial := FilterBuiltinTools(plan)
	omitted, blocked := FilterMaterialRoute(plan)
	if blocked && !in.Preview {
		return nil, ErrRequiredMaterial
	}
	system := System(plan)
	if len(in.Plan.Materials) == 0 {
		system = in.System
	}
	out := &Compiled{Plan: plan, System: system, PrivateFrom: in.PrivateFrom}
	if omittedToolMaterial {
		out.Changes = append(out.Changes, Change{Source: "builtin-tools", Kind: "omitted", Reason: "tools_unavailable"})
	}
	for _, id := range omitted {
		out.Changes = append(out.Changes, Change{Source: id, Kind: "omitted", Reason: "private_route"})
	}
	if blocked {
		out.Changes = append(out.Changes, Change{Kind: "blocked", Reason: "required_material"})
	}
	if in.FullTools {
		out.Changes = append(out.Changes, Change{Source: ToolAnchorFeature, Kind: "converted", Reason: "unsupported_tool_delta"})
	}
	if in.OmitSampler != "" {
		out.Changes = append(out.Changes, Change{Source: in.OmitSampler, Kind: "omitted", Reason: "unsupported_parameter"})
	}
	scope := digest(encode(&v1.Plan{Route: route, Versions: plan.Versions, Materials: plan.Materials, Generation: plan.Generation, ThreadId: plan.ThreadId, GroupId: plan.GroupId}))
	if scope != c.scope || !c.AppendOnly {
		c.groups = nil
		c.references = nil
		c.rolling = nil
		c.scope = scope
		c.catalogScope = catalogScope(plan)
	}
	p := projector{route: route, tools: Supports(route, "tools"), ids: map[string]bool{}}
	var err error
	sources := c.references
	if sources == nil {
		sources, err = p.sources(plan)
		if err == nil && !in.Preview {
			c.references = sources
		}
	}
	if err != nil {
		if !in.Preview {
			return nil, err
		}
		out.Changes = append(out.Changes, Change{Kind: "blocked", Reason: "required_material"})
	}
	private := max(privateSuffix(route, in.History), in.PrivateFrom)
	groups := make([]exchange, 0, len(c.groups)+4)
	reuse := true
	for pos := 0; pos < len(in.History); {
		n := span(in.History[pos:])
		// Copy the pointer slice, never a large backing array from a previous
		// request. This prevents a one-message exchange retaining its whole tail.
		src := in.History[pos : pos+n]
		index := len(groups)
		if reuse && index < len(c.groups) && c.groups[index].reusable(src, pos >= private) {
			group := c.groups[index]
			for _, m := range group.output {
				for _, call := range m.ToolCalls {
					p.ids[call.Id] = true
				}
			}
			groups = append(groups, group)
			out.Reused += n
		} else {
			reuse = false
			group, err := p.group(slices.Clone(src), pos >= private)
			if err != nil {
				if !in.Preview || !errors.Is(err, ErrRequiredMaterial) {
					return nil, err
				}
				group = exchange{source: slices.Clone(src), output: []*v1.ModelMessage{{Role: "user", Id: src[0].GetId(), Content: "[Required attachment cannot be sent on this route]"}}}
				group.change(src[0].GetId(), "blocked", "required_material")
			}
			group.measure()
			groups = append(groups, group)
		}
		pos += n
	}
	if !in.Preview {
		c.groups = groups
	}
	all := append(slices.Clone(sources), groups...)
	// Pin current task, latest constraint, latest complete exchange and all
	// pending decisions. A pending placeholder is never an affirmative result.
	latestUser := -1
	for i := range all {
		group := &all[i]
		for _, m := range group.source {
			if m.GetRole() == "user" && m.GetName() == "" {
				latestUser = i
			}
			if in.Anchor != "" && m.GetId() == in.Anchor || in.Pinned[m.GetId()] {
				group.pinned = true
			}
		}
		out.Changes = append(out.Changes, group.changes...)
	}
	if latestUser >= 0 {
		all[latestUser].pinned = true
	}
	if len(groups) > 0 {
		all[len(all)-1].pinned = true
	}
	sys, tools := Text(system), Tools(plan)
	var total Units
	for i := range all {
		total.Add(all[i].units)
	}
	out.Estimate = FromUnits(plan, sys, tools, total)
	out.Raw = out.Estimate.Input
	if plan.ManualCompactThrough != "" {
		all = applyManual(all, len(sources), out, in)
	}
	if !in.Preview {
		all, err = fit(all, out, in)
		if err != nil {
			return out, err
		}
		if in.Repair == 0 && !in.Portable {
			all = c.projectCatalog(all, out)
		}
	}
	for _, group := range all {
		out.Messages = append(out.Messages, group.output...)
	}
	for _, change := range out.Changes {
		if change.Kind == "blocked" && !slices.Contains(out.Estimate.Unknown, change.Reason) {
			out.Estimate.Unknown = append(out.Estimate.Unknown, change.Reason)
		}
	}
	if in.Preview {
		return out, nil
	}
	out.Digest = c.hash(out)
	if len(out.Messages) == 0 && strings.TrimSpace(out.System) == "" {
		return out, ErrInvalidInput
	}
	return out, nil
}
