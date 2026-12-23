package provider

import (
	"errors"
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
)

type heldAssets map[Use]Asset

func (h heldAssets) Asset(_ string, use Use) (Asset, bool) { asset, ok := h[use]; return asset, ok }
func (h heldAssets) Inline(string, []byte) (Asset, bool)   { return Asset{}, false }

func mediaCall(apiType, model, kind string, assets Assets) *Call {
	part := js.Obj("type", kind, kind, js.Obj("url", "https://files.example/a"))
	return &Call{
		Payload: js.Obj("model", model, "messages", []any{js.Obj("role", "user", "content", []any{part})}),
		Route:   Route{Provider: apiType, APIType: apiType, APIKey: "k", Options: js.Obj()},
		Env:     func(string) (*string, bool) { return nil, true },
		Assets:  assets, Version: "1",
	}
}

// A file that did not arrive is the error the TypeScript runtime names it.
func TestFileErrors(t *testing.T) {
	failed := heldAssets{Content: {Err: errors.New("Fetch failed: gone")}, Picture: {Err: errors.New("Fetch failed: gone")}, Headers: {Head: &Head{}}}
	large := heldAssets{Content: {Err: ErrTooLarge}, Picture: {Err: ErrTooLarge}, Headers: {Head: &Head{}}}
	long := heldAssets{Content: {Source: &Media{Data: make([]byte, 20*megabyte+1)}}}
	limit := "Remote binary exceeds the 104857600-byte download limit"
	for _, test := range []struct {
		api, model, kind string
		assets           Assets
		kindOf, message  string
	}{
		{"anthropic", "claude-sonnet-4-5", "image_url", failed, "ProviderBizError", "Fetch failed: gone"},
		{"anthropic", "claude-sonnet-4-5", "image_url", large, "InputFileTooLarge", limit},
		{"bedrock", "claude-sonnet-4-5", "image_url", large, "Error", limit},
		{"google", "gemini-3-pro", "image_url", failed, "ProviderBizError", "Fetch failed: gone"},
		{"openai", "gpt-4o", "audio_url", failed, "AgentRuntimeError", "Fetch failed: gone"},
		{"openai", "gpt-4o", "audio_url", long, "InputFileTooLarge", "Remote binary exceeds the 20971520-byte download limit"},
	} {
		_, err := Convert(mediaCall(test.api, test.model, test.kind, test.assets))
		var refused *RefusedError
		if !errors.As(err, &refused) || refused.Type != test.kindOf || refused.Message != test.message {
			t.Errorf("%s %s: got %v", test.api, test.kind, err)
		}
	}
}

// Gemini may take the link, so the file itself is not asked for until its
// headers are known.
func TestLinkBeforeContent(t *testing.T) {
	_, err := Convert(mediaCall("google", "gemini-3-pro", "image_url", heldAssets{}))
	var missing *MissingError
	if !errors.As(err, &missing) || len(missing.Inputs) != 1 || missing.Inputs[0] != "assets[https://files.example/a].head" {
		t.Fatalf("got %v", err)
	}
}
