package plan

import (
	"errors"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The legacy runtime answers a message whose attachment the model cannot read.
// It says so in the message instead of failing the run.
func TestUnsupportedMediaIsReplaced(t *testing.T) {
	const legacy = "[image omitted: native vision is not supported. Do not infer or describe the image. If the request depends on it, use an available visual-analysis tool before answering; otherwise state that the image cannot be inspected.]"
	p := projector{route: &v1.Route{Provider: "p", RouteRef: "r", Capabilities: []string{"text"}}, ids: map[string]bool{}}
	for _, test := range []struct{ kind, media, want string }{
		{"image", "", legacy},
		{"file", "image/png", legacy},
		{"video", "video/mp4", "[video omitted: "},
		{"file", "application/pdf", "[file omitted: "},
	} {
		for _, required := range []bool{true, false} {
			var e exchange
			out, err := p.part(&e, &v1.Material{Id: "a", Kind: test.kind, MediaType: test.media, AttachmentRef: "private", Required: required})
			if err != nil {
				t.Errorf("%+v required=%v: %v", test, required, err)
				continue
			}
			if out.Kind != "text" || !strings.HasPrefix(out.Text, test.want) || out.AttachmentRef != "" || len(e.changes) != 1 || e.changes[0].Reason != "unsupported_media" {
				t.Errorf("%+v required=%v: %v %v", test, required, out, e.changes)
			}
		}
	}
	// Content that is missing or belongs to another route is a different problem.
	for _, part := range []*v1.Material{{Id: "a", Required: true}, {Id: "a", Required: true, AttachmentRef: "x", Kind: "image", Provider: "other", RouteRef: "o"}} {
		if _, err := p.part(&exchange{}, part); !errors.Is(err, ErrRequiredMaterial) {
			t.Error("accepted unusable material", part, err)
		}
	}
}
