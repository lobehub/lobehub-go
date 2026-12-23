package rules

import (
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
)

func TestStoredErrors(t *testing.T) {
	compare(t, "stored", map[string]answer{
		"stored":  func(in *js.Object) (any, error) { return StoredError(revive(in.Get("error"))), nil },
		"message": func(in *js.Object) (any, error) { return MessageError(revive(in.Get("error"))), nil },
		"text":    func(in *js.Object) (any, error) { return ErrorText(revive(in.Get("error"))), nil },
		"thread": func(in *js.Object) (any, error) {
			if kept := ThreadError(revive(in.Get("error"))); kept != nil {
				return kept, nil
			}
			return js.Undefined, nil
		},
		"visitor": func(in *js.Object) (any, error) {
			if known := VisitorError(js.AsObject(in.Get("error"))); known != nil {
				return known, nil
			}
			return nil, nil
		},
	})
}
