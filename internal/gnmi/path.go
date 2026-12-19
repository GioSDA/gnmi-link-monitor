package gnmi

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	gnmipb "github.com/openconfig/gnmi/proto/gnmi"
)

// ParsePath converts a gNMI XPath-like string (e.g. "/interface[name=ethernet-1/1]/oper-state")
// into a structured gNMI Path. Slashes inside [...] key selectors are preserved.
func ParsePath(raw string) (*gnmipb.Path, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return nil, errors.New("gNMI path must not be empty")
	}

	segments, err := splitPathSegments(trimmed)
	if err != nil {
		return nil, err
	}
	if len(segments) == 0 {
		return nil, fmt.Errorf("invalid gNMI path %q", raw)
	}

	elems := make([]*gnmipb.PathElem, 0, len(segments))
	for _, seg := range segments {
		elem, err := parsePathElem(seg)
		if err != nil {
			return nil, fmt.Errorf("parse path %q: %w", raw, err)
		}
		elems = append(elems, elem)
	}

	return &gnmipb.Path{Elem: elems}, nil
}

func splitPathSegments(raw string) ([]string, error) {
	var segments []string
	var cur strings.Builder
	inBrackets := false

	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		switch ch {
		case '[':
			if inBrackets {
				return nil, fmt.Errorf("nested '[' in path %q", raw)
			}
			inBrackets = true
			cur.WriteByte(ch)
		case ']':
			if !inBrackets {
				return nil, fmt.Errorf("unmatched ']' in path %q", raw)
			}
			inBrackets = false
			cur.WriteByte(ch)
		case '/':
			if inBrackets {
				cur.WriteByte(ch)
				continue
			}
			if cur.Len() > 0 {
				segments = append(segments, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteByte(ch)
		}
	}

	if inBrackets {
		return nil, fmt.Errorf("unclosed '[' in path %q", raw)
	}
	if cur.Len() > 0 {
		segments = append(segments, cur.String())
	}
	return segments, nil
}

func parsePathElem(seg string) (*gnmipb.PathElem, error) {
	idx := strings.IndexByte(seg, '[')
	if idx == -1 {
		return &gnmipb.PathElem{Name: seg}, nil
	}

	name := seg[:idx]
	if name == "" {
		return nil, fmt.Errorf("missing element name in %q", seg)
	}

	rest := seg[idx:]
	keys := make(map[string]string)

	for len(rest) > 0 {
		if rest[0] != '[' {
			return nil, fmt.Errorf("unexpected trailing characters in %q", seg)
		}
		end := strings.IndexByte(rest, ']')
		if end == -1 {
			return nil, fmt.Errorf("unclosed '[' in %q", seg)
		}

		body := rest[1:end]
		k, v, ok := strings.Cut(body, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		v = strings.Trim(v, `"'`)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("invalid key selector [%s] in %q", body, seg)
		}
		keys[k] = v
		rest = rest[end+1:]
	}

	return &gnmipb.PathElem{Name: name, Key: keys}, nil
}

// FormatPath joins prefix and path into a canonical string and extracts all element keys.
func FormatPath(prefix, path *gnmipb.Path) (string, map[string]string) {
	var elems []*gnmipb.PathElem
	if prefix != nil {
		elems = append(elems, prefix.GetElem()...)
	}
	if path != nil {
		elems = append(elems, path.GetElem()...)
	}
	if len(elems) == 0 {
		return "/", nil
	}

	var b strings.Builder
	var keys map[string]string

	for _, elem := range elems {
		b.WriteByte('/')
		b.WriteString(elem.GetName())
		elemKeys := elem.GetKey()
		if len(elemKeys) == 0 {
			continue
		}
		names := make([]string, 0, len(elemKeys))
		for k := range elemKeys {
			names = append(names, k)
		}
		slices.Sort(names)
		for _, k := range names {
			v := elemKeys[k]
			if keys == nil {
				keys = make(map[string]string)
			}
			keys[k] = v
			b.WriteByte('[')
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(v)
			b.WriteByte(']')
		}
	}

	return b.String(), keys
}

// DecodeTypedValue extracts a Go value from a gNMI TypedValue.
func DecodeTypedValue(tv *gnmipb.TypedValue) any {
	if tv == nil {
		return nil
	}

	switch v := tv.GetValue().(type) {
	case *gnmipb.TypedValue_StringVal:
		return v.StringVal
	case *gnmipb.TypedValue_IntVal:
		return v.IntVal
	case *gnmipb.TypedValue_UintVal:
		return v.UintVal
	case *gnmipb.TypedValue_BoolVal:
		return v.BoolVal
	case *gnmipb.TypedValue_DoubleVal:
		return v.DoubleVal
	case *gnmipb.TypedValue_AsciiVal:
		return v.AsciiVal
	case *gnmipb.TypedValue_BytesVal:
		return v.BytesVal
	case *gnmipb.TypedValue_JsonIetfVal:
		return decodeJSONBytes(v.JsonIetfVal)
	case *gnmipb.TypedValue_JsonVal:
		return decodeJSONBytes(v.JsonVal)
	default:
		return tv.String()
	}
}

func decodeJSONBytes(raw []byte) any {
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err == nil {
		return parsed
	}
	return string(raw)
}

type leafValue struct {
	path  string
	value any
}

// expandLeafValues flattens JSON object payloads (as emitted by Nokia SR Linux
// with Encoding_JSON_IETF on parent container paths) into deterministic leaf
// path/value pairs. Non-object values and empty objects are returned unchanged.
func expandLeafValues(basePath string, value any) []leafValue {
	obj, ok := value.(map[string]any)
	if !ok || len(obj) == 0 {
		return []leafValue{{path: basePath, value: value}}
	}

	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	// Sorting ensures deterministic emission order (e.g. admin-state before oper-state).
	slices.Sort(keys)

	var out []leafValue
	for _, k := range keys {
		childPath := joinChildPath(basePath, k)
		out = append(out, expandLeafValues(childPath, obj[k])...)
	}
	return out
}

func joinChildPath(basePath, child string) string {
	if basePath == "" || basePath == "/" {
		return "/" + child
	}
	return basePath + "/" + child
}
