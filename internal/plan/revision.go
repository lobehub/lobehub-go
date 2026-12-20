package plan

import (
	"crypto/sha256"
	"encoding/hex"
)

// Keep a compact proof of the complete authorized input to every extract.
// Two projections with identical visible excerpts can still cover different
// edits in their omitted middle. A changed proof invalidates signed continuity
// without sending a fingerprint to the model or changing the original rows.
func coverageVersion(groups []exchange) string {
	h := sha256.New()
	for i := range groups {
		g := &groups[i]
		if g.revision == nil {
			g.revision = new([sha256.Size]byte)
		}
		if *g.revision == ([sha256.Size]byte{}) {
			block := sha256.New()
			for _, m := range g.output {
				sum := sha256.Sum256(encode(m))
				block.Write(sum[:])
			}
			copy(g.revision[:], block.Sum(nil))
		}
		h.Write(g.revision[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}
