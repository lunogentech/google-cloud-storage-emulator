package server

import (
	"encoding/binary"
	"strings"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
)

func appendUvarint(b []byte, v uint64) []byte { return binary.AppendUvarint(b, v) }
func uvarint(b []byte) (uint64, int)          { return binary.Uvarint(b) }

// fieldMask is a parsed partial-response selector. A nil value selects the
// whole subtree.
type fieldMask map[string]fieldMask

// parseFields parses "a,b/c,d(e,f/g)". ok is false on syntax errors.
func parseFields(s string) (fieldMask, bool) {
	m, rest, ok := parseMask(s)
	return m, ok && rest == ""
}

func parseMask(s string) (fieldMask, string, bool) {
	m := fieldMask{}
	for {
		var ok bool
		if s, ok = m.parsePath(s); !ok {
			return nil, "", false
		}
		if !strings.HasPrefix(s, ",") {
			return m, s, true
		}
		s = s[1:]
	}
}

func (m fieldMask) parsePath(s string) (string, bool) {
	s = strings.TrimLeft(s, " ")
	i := strings.IndexAny(s, ",/()")
	if i < 0 {
		i = len(s)
	}
	name := strings.TrimSpace(s[:i])
	if name == "" {
		return "", false
	}
	s = s[i:]
	prev, seen := m[name]
	var sub fieldMask
	switch {
	case strings.HasPrefix(s, "/"):
		sub = fieldMask{}
		var ok bool
		if s, ok = sub.parsePath(s[1:]); !ok {
			return "", false
		}
	case strings.HasPrefix(s, "("):
		var ok bool
		if sub, s, ok = parseMask(s[1:]); !ok || !strings.HasPrefix(s, ")") {
			return "", false
		}
		s = s[1:]
	}
	if seen && (prev == nil || sub == nil) {
		m[name] = nil
		return s, true
	}
	for k, v := range prev {
		if _, dup := sub[k]; !dup {
			sub[k] = v
		}
	}
	m[name] = sub
	return s, true
}

func (m fieldMask) apply(v any) any {
	if m == nil {
		return v
	}
	switch t := v.(type) {
	case []any:
		out := make([]any, 0, len(t))
		for _, x := range t {
			if y := m.apply(x); y != nil {
				out = append(out, y)
			}
		}
		return out
	case map[string]any:
		if sub, ok := m["*"]; ok {
			out := map[string]any{}
			for k, x := range t {
				if y := sub.apply(x); y != nil {
					out[k] = y
				}
			}
			return out
		}
		out := map[string]any{}
		for k, sub := range m {
			if x, ok := t[k]; ok {
				if y := sub.apply(x); y != nil {
					out[k] = y
				}
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}
	return nil
}

func (s *Server) checkFields(m *discovery.Method, f string) error {
	if f == "" {
		return nil
	}
	bad := func(name string) error {
		return &discovery.ParamError{Name: "fields", Reason: "invalidParameter", Message: "Invalid field selection " + name}
	}
	mask, ok := parseFields(f)
	if !ok {
		return bad(f)
	}
	schema := s.doc.Schemas[m.Response.Ref]
	if schema == nil {
		return nil
	}
	var check func(fieldMask, *discovery.Schema) error
	check = func(mask fieldMask, sc *discovery.Schema) error {
		for name, sub := range mask {
			if name == "*" {
				continue
			}
			child, ok := s.doc.Child(sc, name)
			if !ok {
				return bad(name)
			}
			if sub != nil {
				if err := check(sub, child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return check(mask, schema)
}
