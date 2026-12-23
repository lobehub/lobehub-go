// Package picture makes images fit the limits of a provider like the
// TypeScript runtime does with sharp.
package picture

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/draw"
	"image/gif"
	"image/jpeg"
	"image/png"
	"math"

	encoder "github.com/gen2brain/webp"
	resize "golang.org/x/image/draw"
	"golang.org/x/image/tiff"
	"golang.org/x/image/webp"

	"github.com/lobehub/lobehub-go/internal/provider"
)

// Port of inlineImageNormalizer.ts. sharp and this package both write WebP
// with libwebp. JPEG and PNG come from Go's own encoders, so their bytes
// differ, but not their size, turn and quality.

// mostPixels is what one image may have. sharp takes 268 million, which would
// be a gigabyte here.
const mostPixels = 100_000_000

var errPixels = errors.New("the image has too many pixels")

// ladder are the WebP fallbacks for an image that is still too large, best
// first. The steps are fixed, so that a source always gives the same bytes.
var ladder = []rung{{1, 85}, {1, 70}, {0.75, 70}, {0.5, 65}, {0.35, 60}}

type rung struct{ scale, quality float64 }

func (r rung) edge(fit int) int { return int(math.Floor(float64(fit)*r.scale + 0.5)) }

// Untouched is the step of an image that is within the limits.
const Untouched = -1

// Fit encodes an image so that it fits an edge and a size in base64. The step
// says how: 0 keeps the format, the others are those of the ladder. An image
// that fails comes back as it was.
func Fit(source provider.Media, maxEdge, maxBase64 int) (out provider.Media, step int, err error) {
	// A decoder that gives up on a broken file must not take the worker along.
	defer func() {
		if broken := recover(); broken != nil {
			out, step, err = source, Untouched, fmt.Errorf("decoding failed: %v", broken)
		}
	}()
	decoded, err := Decode(source.Data)
	if err != nil {
		return source, Untouched, err
	}
	size := decoded.Bounds().Size()
	long := max(size.X, size.Y)
	if long <= maxEdge && base64.StdEncoding.EncodedLen(len(source.Data)) <= maxBase64 {
		return source, Untouched, nil
	}
	turn, fit := orientation(source.Data), min(long, maxEdge)
	format := keptFormat(source.MIME)
	data, err := encode(turned(shrunk(decoded, fit), turn), format, 80)
	for i, rung := range ladder {
		if err != nil || base64.StdEncoding.EncodedLen(len(data)) <= maxBase64 {
			break
		}
		format, step = "webp", i+1
		data, err = encode(turned(shrunk(decoded, rung.edge(fit)), turn), format, int(rung.quality))
	}
	if err != nil {
		return source, Untouched, err
	}
	return provider.Media{MIME: "image/" + format, Data: data}, step, nil
}

func keptFormat(mime string) string {
	switch mime {
	case "image/jpeg":
		return "jpeg"
	case "image/webp":
		return "webp"
	}
	return "png"
}

// Steps lists the steps that give an image of this type and size. Steps with
// the same scale cannot be told apart.
func Steps(source provider.Media, maxEdge int, mime string, size image.Point) []int {
	config, _, err := image.DecodeConfig(bytes.NewReader(source.Data))
	if err != nil {
		return nil
	}
	whole, turn := image.Pt(config.Width, config.Height), orientation(source.Data)
	fit := min(max(whole.X, whole.Y), maxEdge)
	matches := func(format string, edge int) bool {
		out := scaled(whole, edge)
		if turn >= 5 && turn <= 8 {
			out.X, out.Y = out.Y, out.X
		}
		return mime == "image/"+format && size == out
	}
	var steps []int
	if matches(keptFormat(source.MIME), fit) {
		steps = append(steps, 0)
	}
	for i, rung := range ladder {
		if matches("webp", rung.edge(fit)) {
			steps = append(steps, i+1)
		}
	}
	return steps
}

func encode(m *image.RGBA, format string, quality int) ([]byte, error) {
	var out bytes.Buffer
	if format == "jpeg" {
		// Premultiplied colors put a transparent image on black, like sharp.
		err := jpeg.Encode(&out, m, &jpeg.Options{Quality: quality})
		return out.Bytes(), err
	}
	plain := image.NewNRGBA(m.Rect)
	draw.Draw(plain, plain.Rect, m, m.Rect.Min, draw.Src)
	if format == "webp" {
		err := encoder.Encode(&out, plain, encoder.Options{Quality: quality, Method: encoder.DefaultMethod})
		return out.Bytes(), err
	}
	err := png.Encode(&out, plain)
	return out.Bytes(), err
}

// lanczos is sharp's default kernel.
var lanczos = &resize.Kernel{Support: 3, At: func(t float64) float64 {
	if t == 0 {
		return 1
	}
	x := math.Pi * t
	return 3 * math.Sin(x) * math.Sin(x/3) / (x * x)
}}

func scaled(size image.Point, edge int) image.Point {
	long := max(size.X, size.Y)
	if long <= edge {
		return size
	}
	factor := float64(long) / float64(edge)
	scale := func(n int) int { return max(1, int(math.Round(float64(n)/factor))) }
	return image.Pt(scale(size.X), scale(size.Y))
}

// shrunk scales an image so that its long edge is at most edge.
func shrunk(m image.Image, edge int) *image.RGBA {
	size := scaled(m.Bounds().Size(), edge)
	out := image.NewRGBA(image.Rectangle{Max: size})
	if size == m.Bounds().Size() {
		draw.Draw(out, out.Rect, m, m.Bounds().Min, draw.Src)
	} else {
		lanczos.Scale(out, out.Rect, m, m.Bounds(), draw.Src, nil)
	}
	return out
}

// turned applies an EXIF orientation.
func turned(m *image.RGBA, how int) *image.RGBA {
	if how < 2 || how > 8 {
		return m
	}
	w, h := m.Rect.Dx(), m.Rect.Dy()
	size := image.Rect(0, 0, w, h)
	if how >= 5 {
		size = image.Rect(0, 0, h, w)
	}
	out := image.NewRGBA(size)
	for y := range h {
		for x := range w {
			a, b := x, y
			switch how {
			case 2:
				a = w - 1 - x
			case 3:
				a, b = w-1-x, h-1-y
			case 4:
				b = h - 1 - y
			case 5:
				a, b = y, x
			case 6:
				a, b = h-1-y, x
			case 7:
				a, b = h-1-y, w-1-x
			case 8:
				a, b = y, w-1-x
			}
			copy(out.Pix[out.PixOffset(a, b):][:4], m.Pix[m.PixOffset(x, y):][:4])
		}
	}
	return out
}

// Decode reads the formats Go and sharp have in common. An animation gives
// its first picture.
func Decode(data []byte) (image.Image, error) {
	config, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if config.Width*config.Height > mostPixels {
		return nil, errPixels
	}
	switch format {
	case "jpeg":
		return jpeg.Decode(bytes.NewReader(data))
	case "png":
		return png.Decode(bytes.NewReader(data))
	case "tiff":
		return tiff.Decode(bytes.NewReader(data))
	case "gif":
		first, err := gif.Decode(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		return placed(first, first.Bounds().Min, config.Width, config.Height), nil
	case "webp":
		return decodeWebP(data, config.Width, config.Height)
	}
	return nil, fmt.Errorf("%s images are not resized", format)
}

func placed(m image.Image, at image.Point, width, height int) image.Image {
	canvas := image.Rect(0, 0, width, height)
	if m.Bounds() == canvas {
		return m
	}
	out := image.NewNRGBA(canvas)
	draw.Draw(out, m.Bounds().Sub(m.Bounds().Min).Add(at), m, m.Bounds().Min, draw.Src)
	return out
}

// decodeWebP reads a picture, or the first one of an animation. The size is the
// one that was checked, because a file may have a second header.
func decodeWebP(data []byte, width, height int) (image.Image, error) {
	moving, at := false, image.Point{}
	for name, chunk := range webPChunks(data) {
		if name == "VP8X" && len(chunk) >= 10 {
			moving = moving || chunk[0]&2 != 0
		}
		if name != "ANMF" || len(chunk) <= 16 || !moving {
			continue
		}
		// The decoder reads single pictures, so the first one gets a file of its own.
		at = image.Pt(2*uint24(chunk), 2*uint24(chunk[3:]))
		if at.X+1+uint24(chunk[6:]) > width || at.Y+1+uint24(chunk[9:]) > height {
			return nil, errors.New("a frame is outside of the image")
		}
		head := append([]byte("VP8X\x0a\x00\x00\x00\x00\x00\x00\x00"), chunk[6:12]...)
		if bytes.HasPrefix(chunk[16:], []byte("ALPH")) {
			head[8] = 0x10
		}
		body := append([]byte("WEBP"), append(head, chunk[16:]...)...)
		data = append(binary.LittleEndian.AppendUint32([]byte("RIFF"), uint32(len(body))), body...)
		break
	}
	m, err := webp.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if m = fullRange(m); moving {
		m = placed(m, at, width, height)
	}
	return m, nil
}

func uint24(b []byte) int { return int(b[0]) | int(b[1])<<8 | int(b[2])<<16 }

// webPChunks walks the chunks of a RIFF file.
func webPChunks(data []byte) func(yield func(string, []byte) bool) {
	return func(yield func(string, []byte) bool) {
		if len(data) < 12 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
			return
		}
		for rest := data[12:]; len(rest) >= 8; {
			size := int(binary.LittleEndian.Uint32(rest[4:]))
			if size > len(rest)-8 || !yield(string(rest[:4]), rest[8:8+size]) {
				return
			}
			rest = rest[min(len(rest), 8+size+size&1):]
		}
	}
}

// fullRange repairs the colors of a lossy WebP. Its samples use the range of
// video, and Go reads them like those of a JPEG.
func fullRange(m image.Image) image.Image {
	var planes *image.YCbCr
	var alpha func(x, y int) uint8
	switch m := m.(type) {
	case *image.YCbCr:
		planes, alpha = m, func(int, int) uint8 { return 255 }
	case *image.NYCbCrA:
		planes, alpha = &m.YCbCr, func(x, y int) uint8 { return m.A[m.AOffset(x, y)] }
	default:
		return m
	}
	out := image.NewNRGBA(planes.Rect)
	clip := func(n int) uint8 { return uint8(min(max(n>>6, 0), 255)) }
	for y := planes.Rect.Min.Y; y < planes.Rect.Max.Y; y++ {
		for x := planes.Rect.Min.X; x < planes.Rect.Max.X; x++ {
			c := planes.COffset(x, y)
			l, u, v := int(planes.Y[planes.YOffset(x, y)])*19077>>8, int(planes.Cb[c]), int(planes.Cr[c])
			copy(out.Pix[out.PixOffset(x, y):], []uint8{
				clip(l + v*26149>>8 - 14234), clip(l - u*6419>>8 - v*13320>>8 + 8708), clip(l + u*33050>>8 - 17685), alpha(x, y),
			})
		}
	}
	return out
}

// orientation reads how a picture has to be turned, 1 when nothing says so.
func orientation(data []byte) int {
	block := exifOf(data)
	if len(block) < 8 {
		return 1
	}
	var order binary.ByteOrder = binary.LittleEndian
	if block[0] == 'M' {
		order = binary.BigEndian
	}
	at := int(order.Uint32(block[4:]))
	if at < 8 || at+2 > len(block) {
		return 1
	}
	entries := block[at+2:]
	for range order.Uint16(block[at:]) {
		if len(entries) < 12 {
			return 1
		}
		if order.Uint16(entries) == 0x0112 {
			return int(order.Uint16(entries[8:]))
		}
		entries = entries[12:]
	}
	return 1
}

// exifOf finds the TIFF block with the EXIF data of a file.
func exifOf(data []byte) []byte {
	switch {
	case bytes.HasPrefix(data, []byte("II*\x00")), bytes.HasPrefix(data, []byte("MM\x00*")):
		return data
	case bytes.HasPrefix(data, []byte("\xff\xd8")):
		for rest := data[2:]; len(rest) >= 4 && rest[0] == 0xff && rest[1] != 0xda; {
			size := int(binary.BigEndian.Uint16(rest[2:]))
			if size < 2 || size+2 > len(rest) {
				return nil
			}
			if block, found := bytes.CutPrefix(rest[4:2+size], []byte("Exif\x00\x00")); found && rest[1] == 0xe1 {
				return block
			}
			rest = rest[2+size:]
		}
	case bytes.HasPrefix(data, []byte("\x89PNG\r\n\x1a\n")):
		for rest := data[8:]; len(rest) >= 12; {
			size := int(binary.BigEndian.Uint32(rest))
			if size > len(rest)-12 {
				return nil
			}
			if string(rest[4:8]) == "eXIf" {
				return rest[8 : 8+size]
			}
			rest = rest[12+size:]
		}
	default:
		for name, chunk := range webPChunks(data) {
			if name == "EXIF" {
				return bytes.TrimPrefix(chunk, []byte("Exif\x00\x00"))
			}
		}
	}
	return nil
}
