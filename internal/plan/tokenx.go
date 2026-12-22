package plan

import (
	"math"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Token counts for stored message metadata follow the tokenx 1.6.0 segment
// rules used by the host. The model budget and billing use their own units.
// See tokenx.LICENSE for the upstream license.
func estimateTokens(text string) int {
	start, prior, total := 0, 0, 0
	for i, r := range text {
		kind := 0
		switch {
		case unicode.IsSpace(r) || r == '\ufeff':
			kind = 1
		case r < 128 && strings.ContainsRune(".,!?;(){}[]<>:/\\|@#$%^&*+=\x60~_\"-", r):
			kind = 2
		}
		if kind == prior {
			continue
		}
		total += estimateSegment(text[start:i], prior)
		start, prior = i, kind
	}
	return total + estimateSegment(text[start:], prior)
}

func estimateSegment(segment string, kind int) int {
	if segment == "" {
		return 0
	}
	if kind == 1 {
		if strings.ContainsRune(segment[:len(segment)-1], '\n') {
			return 1
		}
		return 0
	}
	if kind == 2 {
		if len(segment) <= 3 {
			return 1
		}
		return (len(segment) + 1) / 2
	}
	digits, cjk, pictographs := true, false, true
	var script uint8
	width, kana, count := 0, 0, 0
	for _, r := range segment {
		count++
		width++
		digits = digits && r >= '0' && r <= '9'
		if r < utf8.RuneSelf {
			pictographs = false
			continue
		}
		if r > 0xffff {
			width++
		}
		if r >= 0x3040 && r <= 0x30ff {
			kana++
		}
		cjk = cjk || cjkRune(r)
		pictographs = pictographs && (emojiRune(r) || count > 1 && (r == 0x200d || r == 0xfe0f || r >= 0xe0020 && r <= 0xe007f))
		r = unicode.ToLower(r)
		switch {
		case strings.ContainsRune("äöüß", r):
			script |= 1
		case strings.ContainsRune("éèêëàâîïôûùÿçœæáíóúñ", r):
			script |= 2
		case strings.ContainsRune("ąćęłńśźżěščřžýůďťň", r):
			script |= 4
		case r >= 'а' && r <= 'я' || r == 'ё':
			script |= 8
		case r >= 0x3ac && r <= 0x3ce:
			script |= 16
		}
	}
	for i, average := range [...]float64{2.6, 3, 2.5, 4, 2.75} {
		if script&(1<<i) != 0 {
			return int(math.Ceil(float64(count) / average))
		}
	}
	switch {
	case pictographs:
		return (4*count + 2) / 3
	case cjk:
		return count - kana + int(math.Ceil(float64(kana)/1.35))
	case digits:
		return (width + 2) / 3
	default:
		return (width + 5) / 6
	}
}

func cjkRune(r rune) bool {
	return r >= 0x3400 && r <= 0x4dbf || r >= 0x4e00 && r <= 0x9fff || r >= 0x3000 && r <= 0x30ff ||
		r >= 0xff00 && r <= 0xffef || r >= 0x2e80 && r <= 0x2eff || r >= 0x31c0 && r <= 0x31ef ||
		r >= 0x3200 && r <= 0x33ff || r >= 0xac00 && r <= 0xd7af || r >= 0x1100 && r <= 0x11ff ||
		r >= 0x3130 && r <= 0x318f || r >= 0xa960 && r <= 0xa97f || r >= 0xd7b0 && r <= 0xd7ff
}

func emojiRune(r rune) bool {
	return r >= 0x1f300 && r <= 0x1faff || r >= 0x2600 && r <= 0x27bf || r == 0x00a9 || r == 0x00ae || r == 0x2122 || r == 0x3030 || r == 0x303d || r == 0x3297 || r == 0x3299
}
