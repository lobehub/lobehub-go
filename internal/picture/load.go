package picture

import (
	"encoding/binary"
	"image"
	"image/color"
	"image/draw"
)

// loaded is a decoded image with 8 or 16 bits a sample. It has one band when it
// is gray, three with colors, and four when the file has an alpha channel, even
// one that hides nothing.
type loaded struct {
	narrow raster[uint8]
	wide   raster[uint16]
}

// fit makes the image smaller, so that its long edge is at most edge.
func (l *loaded) fit(edge int) *pixels {
	if l.wide.row != nil {
		return fit(l.wide, edge)
	}
	return fit(l.narrow, edge)
}

func fit[T sample](source raster[T], edge int) *pixels {
	bands := source.bands
	across, down := shrinkOf(source.width, source.height, edge)
	x, y := newAxis(source.width, across), newAxis(source.height, down)
	out := &pixels{x.out, y.out, max(bands, 3), make([]byte, x.out*y.out*max(bands, 3))}
	clear := bands == 4 && (across > 1 || down > 1)
	if clear {
		source = premultiplied(source)
	}
	resample(source, y, x, func(y int, row []T) {
		if clear {
			divide(row, bands)
		}
		to := out.row(y)
		if bands == 1 {
			for i, v := range row {
				b := byteOf(v)
				to[3*i], to[3*i+1], to[3*i+2] = b, b, b
			}
			return
		}
		if row, ok := any(row).([]uint8); ok {
			copy(to, row)
			return
		}
		for i, v := range row {
			to[i] = byteOf(v)
		}
	})
	return out
}

func byteOf[T sample](v T) uint8 {
	if ^T(0) == 255 {
		return uint8(v)
	}
	return uint8(uint16(v) >> 8)
}

func load(m image.Image, alpha bool) *loaded {
	b := m.Bounds()
	narrow := raster[uint8]{width: b.Dx(), height: b.Dy(), bands: 3}
	wide := raster[uint16]{width: b.Dx(), height: b.Dy(), bands: 3}
	switch m := m.(type) {
	case *image.YCbCr:
		narrow.row = colorRows(m)
		return &loaded{narrow: narrow}
	case *image.Gray:
		narrow.bands = 1
		narrow.row = func(y int, out []uint8) { copy(out, m.Pix[y*m.Stride:]) }
		return &loaded{narrow: narrow}
	case *image.Gray16:
		wide.bands = 1
		wide.row = func(y int, out []uint16) { unpack(out, m.Pix[y*m.Stride:], 2, 1) }
		return &loaded{wide: wide}
	case *image.RGBA64:
		if !alpha {
			wide.row = func(y int, out []uint16) { unpack(out, m.Pix[y*m.Stride:], 8, 3) }
			return &loaded{wide: wide}
		}
	case *image.NRGBA64:
		wide.bands = 4
		wide.row = func(y int, out []uint16) { unpack(out, m.Pix[y*m.Stride:], 8, 4) }
		return &loaded{wide: wide}
	case *image.Paletted:
		var colors [256][4]uint8
		for i, c := range m.Palette {
			n := color.NRGBAModel.Convert(c).(color.NRGBA)
			colors[i] = [4]uint8{n.R, n.G, n.B, n.A}
		}
		if alpha {
			narrow.bands = 4
		}
		narrow.row = func(y int, out []uint8) {
			for x, i := range m.Pix[y*m.Stride:][:b.Dx()] {
				copy(out[x*narrow.bands:][:narrow.bands], colors[i][:])
			}
		}
		return &loaded{narrow: narrow}
	case *image.RGBA:
		if !alpha {
			narrow.row = func(y int, out []uint8) { opaque(out, m.Pix[y*m.Stride:]) }
			return &loaded{narrow: narrow}
		}
	case *image.NRGBA:
		if alpha {
			narrow.bands = 4
			narrow.row = func(y int, out []uint8) { copy(out, m.Pix[y*m.Stride:]) }
		} else {
			narrow.row = func(y int, out []uint8) { opaque(out, m.Pix[y*m.Stride:]) }
		}
		return &loaded{narrow: narrow}
	}
	plain := image.NewNRGBA(image.Rect(0, 0, b.Dx(), b.Dy()))
	draw.Draw(plain, plain.Rect, m, b.Min, draw.Src)
	return load(plain, alpha)
}

// unpack reads samples of two bytes from pixels of size bytes.
func unpack(out []uint16, data []uint8, size, bands int) {
	for i := 0; i < len(out); i += bands {
		for band := range bands {
			out[i+band] = uint16(data[2*band])<<8 | uint16(data[2*band+1])
		}
		data = data[size:]
	}
}

func opaque(out, data []uint8) {
	n := len(out) / 3
	data = data[:4*n]
	for i := range n {
		to, from := out[3*i:][:3], data[4*i:][:3]
		to[0], to[1], to[2] = from[0], from[1], from[2]
	}
}

// colorRows converts the planes of a JPEG with the numbers of libjpeg.
func colorRows(m *image.YCbCr) func(y int, out []uint8) {
	width := m.Rect.Dx()
	cb, cr := make([]uint8, width+1), make([]uint8, width+1)
	kept := -1
	return func(y int, out []uint8) {
		if kept != y {
			kept = y
			colorRow(m, m.Cb, y, cb)
			colorRow(m, m.Cr, y, cr)
		}
		out = out[:3*width]
		for x, l := range m.Y[y*m.YStride:][:width] {
			l, u, v := int32(l)<<16+1<<15, int32(cb[x])-128, int32(cr[x])-128
			to := out[3*x:][:3]
			to[0] = limited(l + 91881*v)
			to[1] = limited(l - 22554*u - 46802*v)
			to[2] = limited(l + 116130*u)
		}
	}
}

func limited(v int32) uint8 { return uint8(min(max(v>>16, 0), 255)) }

// colorRow gives a row of a color plane its full width. Between two samples
// the nearer one counts three times, like in libjpeg.
func colorRow(m *image.YCbCr, plane []uint8, y int, out []uint8) {
	halfWidth, halfHeight := false, false
	switch m.SubsampleRatio {
	case image.YCbCrSubsampleRatio444:
	case image.YCbCrSubsampleRatio422:
		halfWidth = true
	case image.YCbCrSubsampleRatio420:
		halfWidth, halfHeight = true, true
	case image.YCbCrSubsampleRatio440:
		halfHeight = true
	default:
		for x := range m.Rect.Dx() {
			out[x] = plane[m.COffset(x, y)]
		}
		return
	}
	width, height := m.Rect.Dx(), m.Rect.Dy()
	if halfWidth {
		width = (width + 1) / 2
	}
	if !halfHeight {
		near := plane[y*m.CStride:][:width]
		switch {
		case !halfWidth:
			copy(out, near)
		case width <= 2:
			for x := range out[:2*width] {
				out[x] = near[x/2]
			}
		default:
			for x, v := range near {
				v := int(v) * 3
				out[2*x] = uint8((v + int(near[max(x-1, 0)]) + 1) >> 2)
				out[2*x+1] = uint8((v + int(near[min(x+1, width-1)]) + 2) >> 2)
			}
		}
		return
	}
	last := (height+1)/2 - 1
	near, bias := y/2, 1
	far := max(near-1, 0)
	if y&1 == 1 {
		far, bias = min(near+1, last), 2
	}
	a, b := plane[near*m.CStride:][:width], plane[far*m.CStride:][:width]
	switch {
	case !halfWidth:
		for x := range a {
			out[x] = uint8((int(a[x])*3 + int(b[x]) + bias) >> 2)
		}
	case width <= 2:
		for x := range out[:2*width] {
			out[x] = a[x/2]
		}
	default:
		before, here := 0, int(a[0])*3+int(b[0])
		before = here
		for x := range a {
			after := here
			if x+1 < width {
				after = int(a[x+1])*3 + int(b[x+1])
			}
			out[2*x] = uint8((here*3 + before + 8) >> 4)
			out[2*x+1] = uint8((here*3 + after + 7) >> 4)
			before, here = here, after
		}
	}
}

// hasAlpha tells whether a file says that it has an alpha channel.
func hasAlpha(data []byte, format string, m image.Image) bool {
	switch format {
	case "jpeg":
		return false
	case "tiff":
		m, ok := m.(interface{ Opaque() bool })
		return !ok || !m.Opaque()
	case "gif":
		return gifHasAlpha(data)
	case "png":
		if len(data) > 25 && data[25]&4 != 0 {
			return true
		}
		for name := range pngChunks(data) {
			if name == "tRNS" {
				return true
			}
			if name == "IDAT" {
				return false
			}
		}
		return false
	case "webp":
		for name, chunk := range webPChunks(data) {
			switch {
			case name == "VP8X" && len(chunk) > 0:
				return chunk[0]&0x10 != 0
			case name == "VP8L" && len(chunk) > 4:
				return chunk[4]&0x10 != 0
			case name == "VP8 ":
				return false
			}
		}
	}
	return true
}

// gifHasAlpha tells whether any picture of a GIF has a transparent color.
func gifHasAlpha(data []byte) bool {
	skip := func(n int) { data = data[min(n, len(data)):] }
	table := func(flags byte) {
		if flags&0x80 != 0 {
			skip(3 << (flags&7 + 1))
		}
	}
	if len(data) < 13 {
		return false
	}
	flags := data[10]
	skip(13)
	table(flags)
	for len(data) > 10 {
		switch data[0] {
		case 0x21:
			if data[1] == 0xf9 && data[3]&1 != 0 {
				return true
			}
			skip(2)
		case 0x2c:
			flags := data[9]
			skip(10)
			table(flags)
			skip(1)
		default:
			return false
		}
		for len(data) > 0 && data[0] != 0 {
			skip(1 + int(data[0]))
		}
		skip(1)
	}
	return false
}

// density is the resolution of a file for the pHYs chunk of a PNG.
func density(data []byte) uint32 {
	for name, chunk := range pngChunks(data) {
		if name == "pHYs" && len(chunk) == 9 {
			value := binary.BigEndian.Uint32(chunk)
			if chunk[8] != 1 {
				value *= 1000
			}
			return value
		}
	}
	return 1000
}
