// Package discovery exposes Google's official Cloud Storage discovery document
// as a route table, parameter validator and schema-aware JSON normalizer.
//
// The document is an unmodified (re-indented) snapshot of
// https://storage.googleapis.com/$discovery/rest?version=v1.
package discovery

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

//go:embed storage-v1.json
var raw []byte

// Schema is the subset of JSON schema used by discovery documents.
type Schema struct {
	Ref                  string             `json:"$ref"`
	Type                 string             `json:"type"`
	Format               string             `json:"format"`
	Properties           map[string]*Schema `json:"properties"`
	AdditionalProperties *Schema            `json:"additionalProperties"`
	Items                *Schema            `json:"items"`
}

// Param describes a path or query parameter.
type Param struct {
	Type     string   `json:"type"`
	Format   string   `json:"format"`
	Location string   `json:"location"`
	Required bool     `json:"required"`
	Repeated bool     `json:"repeated"`
	Enum     []string `json:"enum"`
}

type ref struct {
	Ref string `json:"$ref"`
}

// Method is a single API method.
type Method struct {
	ID         string           `json:"id"`
	HTTPMethod string           `json:"httpMethod"`
	Path       string           `json:"path"`
	Params     map[string]Param `json:"parameters"`
	Request    ref              `json:"request"`
	Response   ref              `json:"response"`

	segments []string
}

type resource struct {
	Methods   map[string]*Method  `json:"methods"`
	Resources map[string]resource `json:"resources"`
}

// Doc is a parsed discovery document.
type Doc struct {
	Revision  string              `json:"revision"`
	Schemas   map[string]*Schema  `json:"schemas"`
	Resources map[string]resource `json:"resources"`
	Methods   []*Method           `json:"-"`
}

// Load parses the embedded document.
func Load() (*Doc, error) {
	d := &Doc{}
	if err := json.Unmarshal(raw, d); err != nil {
		return nil, fmt.Errorf("parse discovery document: %w", err)
	}
	var walk func(map[string]resource)
	walk = func(rs map[string]resource) {
		for _, r := range rs {
			for _, m := range r.Methods {
				m.segments = strings.Split(m.Path, "/")
				d.Methods = append(d.Methods, m)
			}
			walk(r.Resources)
		}
	}
	walk(d.Resources)
	// Literal segments win over parameters (o/bulkRestore before o/{object}).
	slices.SortFunc(d.Methods, func(a, b *Method) int {
		if c := strings.Count(a.Path, "{") - strings.Count(b.Path, "{"); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return d, nil
}

// Match finds the method for an escaped path relative to the service path.
// pathKnown reports whether the path exists for some other HTTP method.
func (d *Doc) Match(httpMethod, escapedPath string) (m *Method, vars map[string]string, pathKnown bool) {
	parts := strings.Split(escapedPath, "/")
	for _, cand := range d.Methods {
		v, ok := cand.match(parts)
		if !ok {
			continue
		}
		pathKnown = true
		if cand.HTTPMethod == httpMethod {
			return cand, v, true
		}
	}
	return nil, nil, pathKnown
}

// Method returns the method with an ID that must exist.
func (d *Doc) Method(id string) *Method {
	return d.Methods[slices.IndexFunc(d.Methods, func(m *Method) bool { return m.ID == id })]
}

func (m *Method) match(parts []string) (map[string]string, bool) {
	if len(parts) != len(m.segments) {
		return nil, false
	}
	vars := map[string]string{}
	for i, seg := range m.segments {
		if strings.HasPrefix(seg, "{") {
			v, err := url.PathUnescape(parts[i])
			if err != nil || v == "" {
				return nil, false
			}
			vars[strings.Trim(seg, "{}")] = v
		} else if seg != parts[i] {
			return nil, false
		}
	}
	return vars, true
}

// ParamError reports an invalid parameter using the wording of the real API.
type ParamError struct{ Name, Reason, Message string }

func (e *ParamError) Error() string { return e.Message }

// parseBool accepts the spellings Cloud Storage does; Python sends "True".
func parseBool(v string) (b, ok bool) {
	switch strings.ToLower(v) {
	case "true", "t", "yes", "y", "1":
		return true, true
	case "false", "f", "no", "n", "0":
		return false, true
	}
	return false, false
}

// CheckQuery validates query parameters and canonicalizes booleans. Unknown parameters are ignored, as
// they are by Cloud Storage.
func (m *Method) CheckQuery(q url.Values) error {
	for name, p := range m.Params {
		if p.Location != "query" {
			continue
		}
		v := q.Get(name)
		if v == "" {
			// SDKs omit the project when talking to an emulator.
			if p.Required && name != "project" {
				return &ParamError{name, "required", "Required parameter: " + name}
			}
			continue
		}
		var msg string
		switch {
		case p.Type == "boolean":
			b, ok := parseBool(v)
			if q.Set(name, strconv.FormatBool(b)); !ok {
				msg = fmt.Sprintf("Invalid boolean value: '%s'.", v)
			}
		case p.Format == "int64":
			if _, err := strconv.ParseInt(v, 10, 64); err != nil {
				msg = fmt.Sprintf("Invalid long value: '%s'.", v)
			}
		case p.Format == "uint32":
			if _, err := strconv.ParseUint(v, 10, 32); err != nil {
				msg = fmt.Sprintf("Invalid unsigned integer value: '%s'.", v)
			}
		case p.Type == "integer":
			if _, err := strconv.ParseInt(v, 10, 32); err != nil {
				msg = fmt.Sprintf("Invalid integer value: '%s'.", v)
			}
		case len(p.Enum) > 0:
			if !slices.ContainsFunc(p.Enum, func(e string) bool { return strings.EqualFold(e, v) }) {
				allowed := make([]string, len(p.Enum))
				for i, e := range p.Enum {
					allowed[i] = strings.ToLower(e)
				}
				msg = fmt.Sprintf("Invalid string value: '%s'. Allowed values: [%s]", v, strings.Join(allowed, ", "))
			}
		}
		if msg != "" {
			return &ParamError{name, "invalidParameter", msg}
		}
	}
	return nil
}

func (d *Doc) resolve(s *Schema) *Schema {
	for s != nil && s.Ref != "" {
		s = d.Schemas[s.Ref]
	}
	return s
}

// Normalize converts a decoded JSON body to its canonical form for the named
// schema: unknown fields are dropped, int64 values become strings and
// timestamps are canonicalized. Nulls are preserved because PATCH needs them.
// The input must have been decoded with json.Number.
func (d *Doc) Normalize(schema string, body map[string]any) (map[string]any, error) {
	s := d.Schemas[schema]
	if s == nil {
		return nil, fmt.Errorf("unknown schema %q", schema)
	}
	v, err := d.normalize(s, body, "")
	if err != nil {
		return nil, err
	}
	return v.(map[string]any), nil
}

func (d *Doc) normalize(s *Schema, v any, path string) (any, error) {
	s = d.resolve(s)
	if v == nil || s == nil {
		return v, nil
	}
	bad := func() (any, error) {
		return nil, fmt.Errorf("Invalid value for field %s: %v", strings.TrimPrefix(path, "."), v)
	}
	switch s.Type {
	case "object":
		// PHP encodes an empty map as []. For a message this clears the field.
		if l, isList := v.([]any); isList && len(l) == 0 {
			if s.AdditionalProperties == nil {
				return nil, nil
			}
			return map[string]any{}, nil
		}
		m, ok := v.(map[string]any)
		if !ok {
			return bad()
		}
		out := make(map[string]any, len(m))
		for k, val := range m {
			ps := s.Properties[k]
			if ps == nil {
				ps = s.AdditionalProperties
			}
			if ps == nil {
				continue
			}
			n, err := d.normalize(ps, val, path+"."+k)
			if err != nil {
				return nil, err
			}
			out[k] = n
		}
		return out, nil
	case "array":
		l, ok := v.([]any)
		if !ok {
			return bad()
		}
		out := make([]any, 0, len(l))
		for i, val := range l {
			n, err := d.normalize(s.Items, val, fmt.Sprintf("%s[%d]", path, i))
			if err != nil {
				return nil, err
			}
			out = append(out, n)
		}
		return out, nil
	case "boolean":
		switch t := v.(type) {
		case bool:
			return t, nil
		case string:
			if t == "true" || t == "false" {
				return t == "true", nil
			}
		}
		return bad()
	case "integer", "number":
		n, err := strconv.ParseFloat(fmt.Sprint(v), 64)
		if err != nil || (s.Type == "integer" && n != math.Trunc(n)) {
			return bad()
		}
		if s.Type == "integer" {
			return int64(n), nil
		}
		return n, nil
	case "string":
		var str string
		switch t := v.(type) {
		case string:
			str = t
		case json.Number:
			str = t.String()
		case bool:
			str = strconv.FormatBool(t)
		default:
			return bad()
		}
		switch s.Format {
		case "int64":
			if _, err := strconv.ParseInt(str, 10, 64); err != nil {
				return bad()
			}
		case "uint64":
			if _, err := strconv.ParseUint(str, 10, 64); err != nil {
				return bad()
			}
		case "date-time":
			t, err := time.Parse(time.RFC3339Nano, str)
			if err != nil {
				return bad()
			}
			return FormatTime(t), nil
		}
		return str, nil
	}
	return v, nil
}

// FormatTime renders a timestamp the way Cloud Storage does.
func FormatTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// Child returns the schema of a property for field-mask validation; arrays are
// transparent. ok is false if the property does not exist.
func (d *Doc) Child(s *Schema, name string) (child *Schema, ok bool) {
	s = d.resolve(s)
	for s != nil && s.Type == "array" {
		s = d.resolve(s.Items)
	}
	if s == nil {
		return nil, false
	}
	if p := s.Properties[name]; p != nil {
		return p, true
	}
	if s.AdditionalProperties != nil {
		return s.AdditionalProperties, true
	}
	return nil, false
}
