package plan

import (
	"slices"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// FilterMaterialRoute edits only a private copy of the effective plan, before
// constructing the system role or referencing any catalog. A partial binding
// must never be interpreted as a portable material.
func FilterMaterialRoute(p *v1.Plan) (omitted []string, blocked bool) {
	p.Materials = slices.DeleteFunc(p.Materials, func(m *v1.Material) bool {
		if m == nil {
			return true
		}
		if m.Provider == "" && m.RouteRef == "" {
			return false
		}
		if m.Provider != "" && m.Provider == p.Route.GetProvider() && m.RouteRef != "" && m.RouteRef == p.Route.GetRouteRef() {
			return false
		}
		if m.Required {
			blocked = true
		} else {
			omitted = append(omitted, m.Id)
		}
		return true
	})
	return omitted, blocked
}
