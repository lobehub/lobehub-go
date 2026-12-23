package picture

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
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/gen2brain/webp"

	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/provider"
)

func number(value any) int { n, _ := value.(float64); return int(n) }

// recorded calls check with every line that scripts/record-images.mts wrote.
func recorded(t *testing.T, check func(row *js.Object)) {
	t.Helper()
	text, err := os.ReadFile("testdata/images.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(text)) {
		row, err := js.Parse(line)
		if err != nil {
			t.Fatal(err)
		}
		check(js.AsObject(row))
	}
}

func TestImagesLikeSharp(t *testing.T) {
	recorded(t, func(row *js.Object) {
		name, want := js.AsString(row.Get("name")), js.AsObject(row.Get("out"))
		data, err := base64.StdEncoding.DecodeString(js.AsString(row.Get("source")))
		if err != nil {
			t.Fatal(err)
		}
		source := provider.Media{MIME: js.AsString(row.Get("mime")), Data: data}
		out, step, err := Fit(source, number(row.Get("maxLongEdge")), number(row.Get("maxBase64Bytes")))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			return
		}
		again, _, _ := Fit(source, number(row.Get("maxLongEdge")), number(row.Get("maxBase64Bytes")))
		if !bytes.Equal(again.Data, out.Data) {
			t.Errorf("%s: two results", name)
		}
		m, err := Decode(out.Data)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			return
		}
		size := m.Bounds().Size()
		if out.MIME != want.Get("mime") || size != image.Pt(number(want.Get("width")), number(want.Get("height"))) || bytes.Equal(out.Data, data) != want.Get("same") {
			t.Errorf("%s: %s %v, not %s %v×%v", name, out.MIME, size, want.Get("mime"), want.Get("width"), want.Get("height"))
		}
		// The size of the recorded image gives away the step sharp stopped at.
		if steps := Steps(source, number(row.Get("maxLongEdge")), js.AsString(want.Get("mime")), size); want.Get("same") != (step == Untouched) || step != Untouched && !slices.Contains(steps, step) {
			t.Errorf("%s: step %d, not one of %v", name, step, steps)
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

// moving is an animation with one frame, a whole WebP file.
func moving(width, height, x int, frame []byte) []byte {
	three := func(n int) []byte { return []byte{byte(n), byte(n >> 8), byte(n >> 16)} }
	m, _ := Decode(frame)
	size := m.Bounds().Size()
	out := append([]byte("RIFF\x00\x00\x00\x00WEBPVP8X\x0a\x00\x00\x00\x02\x00\x00\x00"), append(three(width-1), three(height-1)...)...)
	out = binary.LittleEndian.AppendUint32(append(out, "ANMF"...), uint32(16+len(frame)-12))
	out = append(append(out, three(x/2)...), three(0)...)
	out = append(append(append(out, three(size.X-1)...), three(size.Y-1)...), 0, 0, 0, 0)
	out = append(out, frame[12:]...)
	binary.LittleEndian.PutUint32(out[4:], uint32(len(out)-8))
	return out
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
	var still bytes.Buffer
	if err := webp.Encode(&still, image.NewNRGBA(image.Rect(0, 0, 8, 8)), webp.Options{Lossless: true}); err != nil {
		t.Fatal(err)
	}
	frame := still.Bytes()
	if m, err := Decode(moving(20, 10, 4, frame)); err != nil || m.Bounds().Size() != image.Pt(20, 10) {
		t.Fatal(err)
	}
	// Only the first header was checked, so a second one has no say.
	if m, err := Decode(append(moving(8, 8, 0, frame)[:30], moving(1<<24, 1<<24, 0, frame)[12:]...)); err != nil || m.Bounds().Size() != image.Pt(8, 8) {
		t.Error(err)
	}
	for name, data := range map[string][]byte{
		"nothing": nil, "text": []byte("hello"), "svg": []byte("<svg/>"), "cut": whole[:len(whole)/2], "huge": huge, "avif": []byte("\x00\x00\x00\x20ftypavif\x00\x00\x00\x00"),
		"huge moving": moving(60_000, 60_000, 0, frame), "beyond the format": moving(1<<24, 1<<24, 0, frame), "frame outside": moving(8, 8, 4, frame),
		"webp": []byte("RIFF\x10\x00\x00\x00WEBPVP8X\xff\xff\xff\xff"),
	} {
		source := provider.Media{MIME: "image/png", Data: data}
		if out, step, err := Fit(source, 100, 100); err == nil || step != Untouched || !bytes.Equal(out.Data, data) || out.MIME != "image/png" {
			t.Errorf("%s: %v", name, err)
		} else if errors.Is(err, errPixels) != strings.HasPrefix(name, "huge") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Nothing in a file may take the worker down.
	recorded(t, func(row *js.Object) {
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
	return Decode(data)
}
