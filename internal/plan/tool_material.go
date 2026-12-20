package plan

import (
	"slices"
	"strings"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// FilterBuiltinTools applies the effective route to an attempt-owned copy.
// The host rebuilds builtin-tools material from the authorized definitions on
// each grant change. If none can be sent, the associated instructions and
// catalog must leave together, even if marked required. The result reports
// whether any material was omitted.
func FilterBuiltinTools(p *v1.Plan) bool {
	if !Supports(p.Route, "tools") {
		p.Tools = nil
	} else {
		p.Tools = slices.DeleteFunc(p.Tools, func(t *v1.ToolDefinition) bool {
			return strings.TrimSpace(t.GetName()) == ""
		})
	}
	if len(p.Tools) != 0 {
		return false
	}
	n := len(p.Materials)
	p.Materials = slices.DeleteFunc(p.Materials, func(m *v1.Material) bool {
		return m.GetOrigin() == "builtin-tools"
	})
	return n != len(p.Materials)
}
