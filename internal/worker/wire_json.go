package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

var errJSONValue = errors.New("invalid structured JSON value")

// JS orders strings by UTF-16 code units. UTF-8 strings give the same
// ordering except when supplementary and high BMP keys are compared.
func compareJSKeys(a, b string) int {
	if len(a) > 0 && len(b) > 0 && a[0] != b[0] && (a[0] < 0xe0 || b[0] < 0xe0) {
		return int(a[0]) - int(b[0])
	}
	return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
}

// Match JSON.stringify on parsed values. Numeric index keys come first,
// followed by either the original order (trace context) or recursively
// sorted keys (device effects), including nested objects in arrays.
func jsValue(raw json.RawMessage, sortKeys bool) ([]byte, error) {
	if !utf8.Valid(raw) {
		return nil, errJSONValue
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	b, err := appendJSValue(nil, dec, 0, sortKeys)
	if err != nil {
		return nil, errJSONValue
	}
	if _, err = dec.Token(); err != io.EOF {
		return nil, errJSONValue
	}
	return b, nil
}

func appendJSString(b []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		case '\b':
			b = append(b, '\\', 'b')
		case '\f':
			b = append(b, '\\', 'f')
		default:
			if c < 32 {
				b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&15])
			} else {
				b = append(b, c)
			}
		}
	}
	return append(b, '"')
}

func jsPropertyIndex(key string) uint64 {
	if n, err := strconv.ParseUint(key, 10, 32); err == nil && strconv.FormatUint(n, 10) == key {
		return n
	}
	return 1<<32 - 1
}

func appendJSValue(b []byte, d *json.Decoder, depth int, sortKeys bool) ([]byte, error) {
	if depth > 80 {
		return nil, errJSONValue
	}
	token, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch v := token.(type) {
	case nil:
		return append(b, "null"...), nil
	case string:
		return appendJSString(b, v), nil
	case bool:
		return strconv.AppendBool(b, v), nil
	case float64:
		if v == 0 {
			return append(b, '0'), nil
		}
		n, err := json.Marshal(v)
		return append(b, n...), err
	case json.Delim:
		switch v {
		case '[':
			b = append(b, '[')
			for first := true; d.More(); first = false {
				if !first {
					b = append(b, ',')
				}
				b, err = appendJSValue(b, d, depth+1, sortKeys)
				if err != nil {
					return nil, err
				}
			}
			if end, e := d.Token(); e != nil || end != json.Delim(']') {
				return nil, errJSONValue
			}
			return append(b, ']'), nil
		case '{':
			type member struct {
				index      uint64
				key        string
				start, end int
			}
			var fields []member
			seen := map[string]bool{}
			b = append(b, '{')
			base := len(b)
			ordered := !sortKeys
			for d.More() {
				t, e := d.Token()
				key, ok := t.(string)
				if e != nil || !ok || seen[key] {
					return nil, errJSONValue
				}
				seen[key] = true
				if len(fields) > 0 {
					b = append(b, ',')
				}
				start := len(b)
				b, err = appendJSValue(append(appendJSString(b, key), ':'), d, depth+1, sortKeys)
				if err != nil {
					return nil, err
				}
				index := jsPropertyIndex(key)
				if len(fields) > 0 && index < fields[len(fields)-1].index {
					ordered = false
				}
				fields = append(fields, member{index, key, start, len(b)})
			}
			if end, e := d.Token(); e != nil || end != json.Delim('}') {
				return nil, errJSONValue
			}
			if !ordered {
				slices.SortStableFunc(fields, func(a, b member) int {
					if a.index < b.index {
						return -1
					}
					if a.index > b.index {
						return 1
					}
					if sortKeys {
						return compareJSKeys(a.key, b.key)
					}
					return 0
				})
				original := bytes.Clone(b[base:])
				b = b[:base]
				for i, f := range fields {
					if i > 0 {
						b = append(b, ',')
					}
					b = append(b, original[f.start-base:f.end-base]...)
				}
			}
			return append(b, '}'), nil
		}
	}
	return nil, errJSONValue
}
