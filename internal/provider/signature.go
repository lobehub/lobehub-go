package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/lobehub/lobehub-go/internal/js"
)

// Port of utils/signatureScope.ts. Opaque vendor state is stored with the
// fingerprint of the channel and model it came from, and only replayed there.

const (
	scopedSignature   = "lobe-scoped-state-v1:"
	fingerprintLength = 32
)

// signatureScope returns "" when the channel is unknown, which replays nothing.
func (c *conversion) signatureScope(kind, model, protocol string) string {
	if c.Route.ChannelID == "" || c.nested {
		return ""
	}
	router := c.Route.RouterID
	if router == "" {
		router = c.Route.Provider
	}
	digest := sha256.Sum256(js.Stringify([]any{
		"scope", kind, c.Route.Provider, model, c.Route.APIType, protocol, router, c.Route.ChannelID,
	}))
	return hex.EncodeToString(digest[:])[:fingerprintLength]
}

func resolveSignature(value any, scope, kind string) string {
	if scope == "" {
		return ""
	}
	signature, ok := strings.CutPrefix(js.AsString(value), scopedSignature+kind+":"+scope+":")
	if !ok {
		return ""
	}
	return signature
}
