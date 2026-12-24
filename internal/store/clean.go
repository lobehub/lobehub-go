package store

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lobehub/lobehub-go/internal/js"
)

// PostgreSQL stores no U+0000. A NUL followed by two hex digits is a character
// that was decoded twice, so it becomes that character again. This follows
// sanitizeNullBytes of LobeHub.
var brokenEscape = regexp.MustCompile("\x00([0-9a-fA-F]{2})")

func clean(s string) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if !strings.Contains(s, "\x00") {
		return s
	}
	s = brokenEscape.ReplaceAllStringFunc(s, func(m string) string {
		n, _ := strconv.ParseUint(m[1:], 16, 8)
		return string(rune(n))
	})
	return strings.ReplaceAll(s, "\x00", "")
}

// Kept is a value as the database gives it back. Raw is the JSON of it.
func Kept(value any, raw []byte) any {
	if !bytes.Contains(raw, []byte(`\u0000`)) && !loneSurrogate(raw) {
		return value
	}
	return kept(value)
}

func kept(value any) any {
	if items, ok := js.AsArray(value); ok {
		out := make([]any, len(items))
		for i, item := range items {
			out[i] = kept(item)
		}
		return out
	}
	switch value := value.(type) {
	case string:
		return clean(value)
	case *js.Object:
		out := js.Obj()
		for key, field := range value.All() {
			out.Set(clean(key), kept(field))
		}
		return out
	}
	return value
}

func cleanJSON(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	if !bytes.Contains(raw, []byte(`\u0000`)) && !loneSurrogate(raw) {
		return raw, nil
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	return json.Marshal(cleanValue(v))
}

// jsonb also rejects half of a surrogate pair, which a cut string can end with.
func loneSurrogate(raw []byte) bool {
	return bytes.Contains(raw, []byte(`\ud`)) || bytes.Contains(raw, []byte(`\uD`))
}

func cleanValue(v any) any {
	switch v := v.(type) {
	case string:
		return clean(v)
	case []any:
		for i := range v {
			v[i] = cleanValue(v[i])
		}
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, x := range v {
			out[clean(k)] = cleanValue(x)
		}
		return out
	}
	return v
}
