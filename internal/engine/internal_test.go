package engine

import (
	"context"
	"testing"

	"github.com/lobehub/lobehub-go/internal/provider"
)

func TestImagesOfAReplyBecomeFiles(t *testing.T) {
	for name, stored := range map[string]bool{"stored": true, "no storage": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.noFiles = !stored
			w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
				out, err := says("look")(ctx, r)
				out.ContentParts = []provider.Part{{Text: "look"}, {Image: "data:image/webp;base64,QUJD"}, {Image: "https://elsewhere/x.png"}}
				return out, err
			}}
			w.start(w.request())
			w.engine()
			w.finished("done", "done")
			image := `https://files/QUJD`
			if stored {
				w.equal(len(w.images), 1)
				w.equal(w.images[0], "image/webp QUJD")
			} else {
				image = `data:image/webp;base64,QUJD`
			}
			w.is(`true`, `SELECT content LIKE '%"image":"`+image+`"%' AND content LIKE '%elsewhere/x.png%' FROM messages WHERE id = 'a1'`)
		})
	}
}
