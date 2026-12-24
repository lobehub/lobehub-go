package picture

import (
	"math"
	"math/bits"
)

// Scaling with the numbers of libvips, which is behind sharp: Lanczos weights
// in fixed point for 64 positions between two samples, first down, then across.

const (
	phases     = 64
	weightBits = 12
)

type sample interface{ uint8 | uint16 }

// raster gives rows of samples without padding. A row may be asked for again.
type raster[T sample] struct {
	width, height, bands int
	row                  func(y int, out []T)
}

// pixels are rows of bytes without padding.
type pixels struct {
	width, height, bands int
	data                 []byte
}

func (p *pixels) row(y int) []byte {
	stride := p.width * p.bands
	return p.data[y*stride:][:stride:stride]
}

// flat puts an image with an alpha channel on black.
func (p *pixels) flat() *pixels {
	if p.bands != 4 {
		return p
	}
	out := &pixels{p.width, p.height, 3, make([]byte, p.width*p.height*3)}
	for i, k := 0, 0; i < len(p.data); i, k = i+4, k+3 {
		alpha := int(p.data[i+3])
		for band := range 3 {
			out.data[k+band] = uint8(int(p.data[i+band]) * alpha / 255)
		}
	}
	return out
}

// turned applies an EXIF orientation.
func (p *pixels) turned(how int) *pixels {
	if how < 2 || how > 8 {
		return p
	}
	w, h := p.width, p.height
	out := &pixels{w, h, p.bands, make([]byte, len(p.data))}
	if how >= 5 {
		out.width, out.height = h, w
	}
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
			copy(out.data[(b*out.width+a)*p.bands:][:p.bands], p.data[(y*w+x)*p.bands:])
		}
	}
	return out
}

// axis is how one direction becomes smaller: runs of box samples become their
// mean, and the weights do the rest.
type axis struct {
	in, out, box int
	points       int // 0 without weights
	step, offset float64
	weights      [phases + 1][]int32
}

// shrinkOf is by how much both sides become smaller.
func shrinkOf(width, height, edge int) (across, down float64) {
	shrink := max(1, float64(max(width, height))/float64(edge))
	return min(shrink, float64(width)), min(shrink, float64(height))
}

func newSize(n int, shrink float64) int { return int(float64(n)/shrink + 0.5) }

func newAxis(n int, shrink float64) *axis {
	// The reciprocal is what libvips is given.
	shrink = 1 / max(1/shrink, 1/float64(n))
	a := &axis{in: n, out: n, box: 1}
	if shrink <= 1 {
		return a
	}
	a.out = newSize(n, shrink)
	a.box = max(1, int(float64(n)/float64(a.out)/2))
	a.step = shrink / float64(a.box)
	if a.step == 1 {
		return a
	}
	extra := multiplyAdd(float64(a.out), shrink, -float64(n)) / float64(a.box)
	a.points = 2*int(math.RoundToEven(3*a.step)) + 1
	a.offset = (1+extra)/2 - 1
	table := make([]int32, (phases+1)*a.points)
	values := make([]float64, a.points)
	for phase := range a.weights {
		half := float64(phase)/phases + float64(a.points)/2 - 1
		sum := 0.0
		for i := range values {
			values[i] = lanczos((float64(i) - half) / a.step)
			sum += values[i]
		}
		a.weights[phase] = table[phase*a.points:][:a.points]
		for i, v := range values {
			a.weights[phase][i] = int32(v / sum * (1 << weightBits))
		}
	}
	return a
}

// arm is set by tests with images from an arm64 machine. LobeHub runs on
// x86-64, and that is what the code repeats everywhere. On arm64 libvips rounds
// a product and a sum only once, which moves a sample that lies exactly between
// two phases, and libwebp scales with 31 bits instead of 32.
var arm = false

func multiplyAdd(a, b, c float64) float64 {
	if arm {
		return math.FMA(a, b, c)
	}
	// The conversion keeps the compiler from doing the same on arm64.
	return float64(a*b) + c
}

// lanczos is sharp's default kernel.
func lanczos(x float64) float64 {
	if x < -3 || x > 3 {
		return 0
	}
	return sinc(x) * sinc(x/3)
}

func sinc(x float64) float64 {
	if x == 0 {
		return 1
	}
	x *= math.Pi
	return math.Sin(x) / x
}

// start is the position of a sample in the source.
func (a *axis) start(i int) float64 {
	return multiplyAdd(float64(i)+0.5, a.step, -0.5) - a.offset
}

// at gives the first sample to weigh, which may be outside, and the weights.
func (a *axis) at(position float64) (first int, weights []int32) {
	phase := int(position*phases*2) & (phases*2 - 1)
	return int(position) - a.points/2, a.weights[(phase+1)>>1]
}

// boxed is the number of samples after the means.
func (a *axis) boxed() int { return (a.in + a.box - 1) / a.box }

// mean divides a sum of box samples.
func mean[T sample](sum uint32, box int) T {
	sum += uint32(box / 2)
	if full := ^T(0); full == 255 {
		return T(uint64(sum) * uint64(1<<24/box) >> 24)
	}
	return T(sum / uint32(box))
}

func clip[T sample](sum int32) T {
	return T(min(max((sum+1<<(weightBits-1))>>weightBits, 0), int32(^T(0))))
}

// strip is how many rows libvips makes at once. It adds up the positions of
// the rows inside of one.
const strip = 10

// resample makes the rows of a smaller image, from top to bottom.
func resample[T sample](source raster[T], down, across *axis, use func(y int, row []T)) {
	stride := source.width * source.bands
	lines := newLines(source, down)
	line, sums := make([]T, stride), make([]int32, stride)
	out := make([]T, across.out*source.bands)
	narrow := newNarrower[T](across, source.bands)
	position := 0.0
	for y := range down.out {
		row := line
		if down.points == 0 {
			row = lines.get(y)
		} else {
			if y%strip == 0 {
				position = down.start(y)
			}
			first, weights := down.at(position)
			position += down.step
			clear(sums)
			for i := 0; i < len(weights); i += 4 {
				weigh(sums, weights[i:min(i+4, len(weights))], lines, first+i)
			}
			for i, sum := range sums {
				row[i] = clip[T](sum)
			}
		}
		if across.step != 0 {
			narrow.row(row, out)
			row = out
		}
		use(y, row)
	}
}

// weigh adds up to four rows, each with its own weight.
func weigh[T sample](sums []int32, weights []int32, lines *lines[T], first int) {
	a := lines.get(first)[:len(sums)]
	if len(weights) < 4 {
		for i, w := range weights {
			for k, v := range lines.get(first + i)[:len(sums)] {
				sums[k] += w * int32(v)
			}
		}
		return
	}
	b, c, d := lines.get(first + 1)[:len(sums)], lines.get(first + 2)[:len(sums)], lines.get(first + 3)[:len(sums)]
	wa, wb, wc, wd := weights[0], weights[1], weights[2], weights[3]
	for k := range sums {
		sums[k] += wa*int32(a[k]) + wb*int32(b[k]) + wc*int32(c[k]) + wd*int32(d[k])
	}
}

// lines keeps the last rows of a source after the means.
type lines[T sample] struct {
	source raster[T]
	axis   *axis
	size   int
	kept   [][]T
	number []int
	sums   []uint32
}

func newLines[T sample](source raster[T], a *axis) *lines[T] {
	l := &lines[T]{source: source, axis: a, size: a.boxed()}
	// A power of two makes the place of a row cheap to find.
	count := 1 << bits.Len(uint(max(a.points, 1)))
	l.kept, l.number = make([][]T, count), make([]int, count)
	stride := source.width * source.bands
	all := make([]T, count*stride)
	for i := range l.kept {
		l.kept[i], l.number[i] = all[i*stride:][:stride:stride], -1
	}
	if a.box > 1 {
		l.sums = make([]uint32, stride)
	}
	return l
}

// get gives a row. The first and the last one go on outside of the image.
func (l *lines[T]) get(y int) []T {
	y = min(max(y, 0), l.size-1)
	place := y & (len(l.kept) - 1)
	row := l.kept[place]
	if l.number[place] == y {
		return row
	}
	l.number[place] = y
	box := l.axis.box
	if box == 1 {
		l.source.row(y, row)
		return row
	}
	clear(l.sums)
	for i := range box {
		l.source.row(min(y*box+i, l.source.height-1), row)
		for k, v := range row {
			l.sums[k] += uint32(v)
		}
	}
	for k, sum := range l.sums {
		row[k] = mean[T](sum, box)
	}
	return row
}

// narrower makes rows shorter.
type narrower[T sample] struct {
	*axis
	bands   int
	first   []int
	weights [][]int32
	padded  []T // the row with the samples that are missing at its ends
	lead    int
}

func newNarrower[T sample](a *axis, bands int) *narrower[T] {
	n := &narrower[T]{axis: a, bands: bands, lead: a.points}
	n.padded = make([]T, (a.boxed()+2*n.lead)*bands)
	if a.points == 0 {
		return n
	}
	n.first, n.weights = make([]int, a.out), make([][]int32, a.out)
	position := a.start(0)
	for x := range a.out {
		first, weights := a.at(position)
		n.first[x], n.weights[x] = (first+n.lead)*bands, weights
		position += a.step
	}
	return n
}

func (n *narrower[T]) row(in, out []T) {
	bands := n.bands
	inside := n.padded[n.lead*bands:][:n.boxed()*bands]
	if n.box == 1 {
		copy(inside, in)
	} else {
		for x := range n.boxed() {
			for band := range bands {
				sum := uint32(0)
				for i := range n.box {
					sum += uint32(in[min(x*n.box+i, n.in-1)*bands+band])
				}
				inside[x*bands+band] = mean[T](sum, n.box)
			}
		}
	}
	if n.points == 0 {
		copy(out, inside)
		return
	}
	last := len(n.padded) - n.lead*bands
	for i := range n.lead * bands {
		n.padded[i] = inside[i%bands]
		n.padded[last+i] = inside[len(inside)-bands+i%bands]
	}
	switch bands {
	case 3:
		for x, first := range n.first {
			var a, b, c int32
			weights := n.weights[x]
			samples := n.padded[first:][:3*len(weights)]
			for _, w := range weights {
				a += w * int32(samples[0])
				b += w * int32(samples[1])
				c += w * int32(samples[2])
				samples = samples[3:]
			}
			to := out[3*x:][:3]
			to[0], to[1], to[2] = clip[T](a), clip[T](b), clip[T](c)
		}
	case 4:
		for x, first := range n.first {
			var a, b, c, d int32
			weights := n.weights[x]
			samples := n.padded[first:][:4*len(weights)]
			for _, w := range weights {
				a += w * int32(samples[0])
				b += w * int32(samples[1])
				c += w * int32(samples[2])
				d += w * int32(samples[3])
				samples = samples[4:]
			}
			to := out[4*x:][:4]
			to[0], to[1], to[2], to[3] = clip[T](a), clip[T](b), clip[T](c), clip[T](d)
		}
	default:
		for x, first := range n.first {
			for band := range bands {
				sum := int32(0)
				for i, w := range n.weights[x] {
					sum += w * int32(n.padded[first+i*bands+band])
				}
				out[x*bands+band] = clip[T](sum)
			}
		}
	}
}

// premultiplied makes clear pixels weigh less. The last band is the alpha.
func premultiplied[T sample](source raster[T]) raster[T] {
	full, row, bands := float64(^T(0)), source.row, source.bands
	source.row = func(y int, out []T) {
		row(y, out)
		for ; len(out) >= bands; out = out[bands:] {
			alpha := out[bands-1]
			if alpha == ^T(0) {
				continue
			}
			factor := float32(float64(alpha) / full)
			for i, v := range out[:bands-1] {
				out[i] = T(float32(v) * factor)
			}
		}
	}
	return source
}

// divide undoes premultiplied for a row.
func divide[T sample](row []T, bands int) {
	full := float64(^T(0))
	for ; len(row) >= bands; row = row[bands:] {
		alpha := row[bands-1]
		if alpha == ^T(0) {
			continue
		}
		factor := float32(0)
		if alpha != 0 {
			factor = float32(full / float64(alpha))
		}
		for i, v := range row[:bands-1] {
			row[i] = T(min(factor*float32(v), float32(^T(0))))
		}
	}
}
