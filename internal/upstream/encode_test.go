package upstream

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/png"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/provider"
)

func number(value any) int { n, _ := value.(float64); return int(n) }

func TestImagesLikeSharp(t *testing.T) {
	recorded(t, "image", func(t *testing.T, _ string, row *js.Object) {
		name, want := js.AsString(row.Get("name")), js.AsObject(row.Get("out"))
		data, err := base64.StdEncoding.DecodeString(js.AsString(row.Get("source")))
		if err != nil {
			t.Fatal(err)
		}
		source := provider.Media{MIME: js.AsString(row.Get("mime")), Data: data}
		out, err := normalize(source, number(row.Get("maxLongEdge")), number(row.Get("maxBase64Bytes")))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			return
		}
		again, _ := normalize(source, number(row.Get("maxLongEdge")), number(row.Get("maxBase64Bytes")))
		if !bytes.Equal(again.Data, out.Data) {
			t.Errorf("%s: two results", name)
		}
		m, err := decode(out.Data)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			return
		}
		size := m.Bounds().Size()
		if out.MIME != want.Get("mime") || size != image.Pt(number(want.Get("width")), number(want.Get("height"))) || bytes.Equal(out.Data, data) != want.Get("same") {
			t.Errorf("%s: %s %v, not %s %v×%v", name, out.MIME, size, want.Get("mime"), want.Get("width"), want.Get("height"))
		}
		if strings.Contains(name, "step") || strings.Contains(name, "ladder") || strings.Contains(name, "too many") {
			return // noise
		}
		colors, _ := js.AsArray(want.Get("colors"))
		for i, at := range [][2]float64{{0.25, 0.25}, {0.75, 0.25}, {0.25, 0.75}, {0.75, 0.75}} {
			got := color.NRGBAModel.Convert(m.At(m.Bounds().Min.X+int(float64(size.X)*at[0]), m.Bounds().Min.Y+int(float64(size.Y)*at[1]))).(color.NRGBA)
			expected, _ := js.AsArray(colors[i])
			for k, value := range []uint8{got.R, got.G, got.B, got.A} {
				if difference := int(value) - number(expected[k]); difference < -5 || difference > 5 {
					t.Errorf("%s: quarter %d is %v, not %v", name, i, got, expected)
					break
				}
			}
		}
	})
}

func TestBrokenImages(t *testing.T) {
	var small bytes.Buffer
	if err := png.Encode(&small, image.NewGray(image.Rect(0, 0, 3000, 2))); err != nil {
		t.Fatal(err)
	}
	whole := small.Bytes()
	huge := bytes.Clone(whole)
	binary.BigEndian.PutUint32(huge[16:], 60_000)
	binary.BigEndian.PutUint32(huge[20:], 60_000)
	binary.BigEndian.PutUint32(huge[29:], crc32.ChecksumIEEE(huge[12:29]))
	for name, data := range map[string][]byte{
		"nothing": nil, "text": []byte("hello"), "svg": []byte("<svg/>"), "cut": whole[:len(whole)/2], "huge": huge, "avif": []byte("\x00\x00\x00\x20ftypavif\x00\x00\x00\x00"),
		"webp": []byte("RIFF\x10\x00\x00\x00WEBPVP8X\xff\xff\xff\xff"),
	} {
		source := provider.Media{MIME: "image/png", Data: data}
		if out, err := normalize(source, 100, 100); err == nil || !bytes.Equal(out.Data, data) || out.MIME != "image/png" {
			t.Errorf("%s: %v", name, err)
		} else if errors.Is(err, errPixels) != (name == "huge") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Nothing in a file may take the worker down.
	recorded(t, "image", func(t *testing.T, _ string, row *js.Object) {
		data, _ := base64.StdEncoding.DecodeString(js.AsString(row.Get("source")))
		if len(data) > 20_000 {
			return
		}
		random := rand.New(rand.NewPCG(1, uint64(len(data))))
		for range 40 {
			broken := bytes.Clone(data)
			for range 1 + random.IntN(8) {
				broken[random.IntN(min(len(broken), 400))] = byte(random.Uint32())
			}
			orientation(broken)
			_, _ = decodeSmall(broken)
		}
	})
}

// decodeSmall decodes a file unless it became a big one.
func decodeSmall(data []byte) (image.Image, error) {
	if config, _, err := image.DecodeConfig(bytes.NewReader(data)); err != nil || config.Width*config.Height > 1_000_000 {
		return nil, err
	}
	return decode(data)
}
