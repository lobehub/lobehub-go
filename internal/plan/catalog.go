package plan

import (
	"encoding/json"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Keep placement, not data or authorization. The current host projection is
// always the only source of directory entries, even when a prior request was
// accepted. A cold owner sends one current catalog with no notices.
type catalogPlacement struct {
	scope, attempt, revision string
	batches                  []catalogBatch
}

type catalogBatch struct {
	after   string
	rows    []string // hashes of authorized directory lines in their original order
	version uint64
}

func (c *Compiler) AcceptCatalog(out *Compiled, attempt string) {
	c.catalog = nil
	if out != nil && out.catalog != nil && attempt != "" {
		accepted := *out.catalog
		accepted.attempt = attempt
		c.catalog = &accepted
	}
}

// Scope comparison includes non-directory materials (especially trusted
// identity and rules). Avoid hashing large bodies again for every request.
func catalogScope(p *v1.Plan) string {
	s := &v1.Plan{Route: p.Route, Generation: p.Generation, ThreadId: p.ThreadId, GroupId: p.GroupId}
	for _, m := range p.Materials {
		if m.Kind == "catalog" && m.Id == "documents" {
			continue
		}
		ref := &v1.Material{Id: m.Id, Kind: m.Kind, Origin: m.Origin, Version: m.Version}
		if m.Version == 0 {
			ref.Text = m.Text
		}
		s.Materials = append(s.Materials, ref)
	}
	return digest(encode(s))
}

func catalogRows(m *v1.Material) ([]string, map[string]string) {
	rows := strings.Split(m.Text, "\n")
	if len(rows) > 2048 {
		return nil, nil
	}
	names := map[string]bool{}
	contents := make(map[string]string, len(rows))
	for i, line := range rows {
		var entry struct {
			ID string `json:"id"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil || !strings.HasPrefix(entry.ID, "document:") || names[entry.ID] {
			return nil, nil
		}
		names[entry.ID] = true
		hash := digest([]byte(line))
		contents[hash] = line
		rows[i] = hash
	}
	return rows, contents
}

func completeExchange(group exchange) bool {
	if len(group.output) == 0 || len(group.source) != len(group.output) {
		return false
	}
	lead := group.output[0]
	if lead.Role != "assistant" || len(lead.ToolCalls)+1 != len(group.output) || lead.Version != "" {
		return false
	}
	if len(lead.ToolCalls) == 0 {
		return lead.Content != ""
	}
	for i, call := range lead.ToolCalls {
		result := group.output[i+1]
		if result.Role != "tool" || result.Version != "" || result.Id == "" || result.ParentId != lead.Id ||
			result.ToolCallId != call.Id || result.Content == "" || strings.Contains(result.Content, `"executed":false`) ||
			strings.Contains(result.Content, `"state":"running"`) || strings.Contains(result.Content, `"pending_approval"`) {
			return false
		}
	}
	return true
}

// Place an on-demand catalog addition only after the previous complete
// assistant exchange. Never move instructions, split a result batch or
// manufacture a tool response. A mismatched line, missing anchor, route
// change or tighter budget folds everything back into the ordinary input.
func (c *Compiler) projectCatalog(all []exchange, out *Compiled) []exchange {
	if out.Estimate.Compression != "none" || out.Plan.Route.RouteRef == "" {
		return all
	}
	prior := c.catalog
	// With no prior additions the unchanged catalog is already projected
	// in full. The compiler revision covers the exact material bytes.
	if prior != nil && prior.revision == c.scope && (len(prior.batches) == 0 || len(prior.batches) == 1 && prior.batches[0].after == "") {
		out.catalog = prior
		return all
	}
	next := &catalogPlacement{scope: c.catalogScope, revision: c.scope}
	out.catalog = next
	index := -1
	var doc *v1.Material
	for i, g := range all {
		if len(g.source) > 0 {
			break
		}
		if len(g.output) != 1 || g.output[0].Id != "documents" || len(g.output[0].Parts) != 1 {
			continue
		}
		part := g.output[0].Parts[0]
		if doc != nil || part.Kind != "catalog" || part.Id != "documents" || !strings.HasPrefix(part.Origin, "agent:") || part.Required || part.AttachmentRef != "" {
			out.catalog = nil
			return all
		}
		index, doc = i, part
	}
	if doc == nil {
		return all
	}
	rows, current := catalogRows(doc)
	if len(rows) == 0 {
		out.catalog = nil
		return all
	}
	next.batches = []catalogBatch{{rows: rows, version: doc.Version}}
	if prior == nil || prior.scope != next.scope {
		return all
	}
	retained := map[string]bool{}
	for _, b := range prior.batches {
		for _, key := range b.rows {
			if _, ok := current[key]; !ok || retained[key] {
				return all
			}
			retained[key] = true
		}
	}
	added := slices.DeleteFunc(slices.Clone(rows), func(key string) bool { return retained[key] })
	batches := slices.Clone(prior.batches)
	if len(added) > 0 {
		batches = append(batches, catalogBatch{after: prior.attempt, rows: added, version: doc.Version})
	}
	if len(batches) == 0 || len(batches) > 16 || (len(batches) == 1 && batches[0].after == "") {
		return all
	}
	// Render each line once, from the current projection only.
	insert := map[string]exchange{}
	var base *exchange
	for _, b := range batches {
		lines := make([]string, 0, len(b.rows))
		for _, h := range b.rows {
			lines = append(lines, current[h])
		}
		part := proto.CloneOf(doc)
		part.Text, part.Version = strings.Join(lines, "\n"), b.version
		if b.after != "" {
			part.Id = "documents-update-" + digest([]byte(b.after))[:16]
		}
		p := projector{route: out.Plan.Route}
		group, err := p.sources(&v1.Plan{Materials: []*v1.Material{part}})
		if err != nil || len(group) != 1 {
			return all
		}
		if b.after == "" {
			base = &group[0]
		} else {
			if _, exists := insert[b.after]; exists {
				return all
			}
			insert[b.after] = group[0]
		}
	}
	result := make([]exchange, 0, len(all)+len(insert))
	placed := map[string]bool{}
	for i, g := range all {
		if i == index {
			if base != nil {
				result = append(result, *base)
			}
			continue
		}
		result = append(result, g)
		if len(g.output) == 0 {
			continue
		}
		key := g.output[0].Id
		if placed[key] {
			return all
		}
		if update, ok := insert[key]; ok {
			if !completeExchange(g) {
				return all
			}
			result = append(result, update)
			placed[key] = true
			delete(insert, key)
		}
	}
	if len(insert) > 0 {
		return all
	}
	estimate := countGroups(result, out.Plan, out.System)
	limit, known := Budget(out.Plan.Route)
	if known && estimate.Input > limit || out.Plan.Route.CompressionThreshold != nil && estimate.Input > out.Plan.Route.GetCompressionThreshold() {
		return all
	}
	next.batches = batches
	out.Estimate, out.Raw = estimate, estimate.Input
	out.Changes = append(out.Changes, Change{Source: "documents", Kind: "converted", Reason: "catalog_after_exchange"})
	return result
}
