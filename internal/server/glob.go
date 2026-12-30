package server

import (
	"regexp"
	"strings"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// compileGlob translates a matchGlob pattern to a predicate, following
// https://cloud.google.com/storage/docs/json_api/v1/objects/list#list-objects-and-prefixes-using-glob
func compileGlob(p string) (func(string) bool, error) {
	if p == "" {
		return nil, nil
	}
	bad := store.Invalid("Invalid glob pattern: %s", p)
	var b strings.Builder
	b.WriteString(`(?s)\A`)
	depth := 0
	rs := []rune(p)
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; c {
		case '?':
			b.WriteString(`[^/]`)
		case '*':
			if i+1 < len(rs) && rs[i+1] == '*' {
				if depth > 0 {
					return nil, bad
				}
				boundary := i == 0 || rs[i-1] == '/'
				i++
				if i+1 < len(rs) && rs[i+1] == '/' {
					i++
					if boundary {
						b.WriteString(`(?:.*/)?`)
					} else {
						b.WriteString(`.*/`)
					}
				} else {
					b.WriteString(`.*`)
				}
			} else {
				b.WriteString(`[^/]*`)
			}
		case '[':
			end := i + 1
			if end < len(rs) && (rs[end] == '!' || rs[end] == '^') {
				end++
			}
			first := end
			for end < len(rs) && (rs[end] != ']' || end == first) {
				if rs[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(rs) {
				return nil, bad
			}
			b.WriteByte('[')
			if first > i+1 {
				b.WriteByte('^')
			}
			for j := first; j < end; j++ {
				if rs[j] == '\\' {
					j++
				}
				if strings.ContainsRune(`[]\^`, rs[j]) {
					b.WriteByte('\\')
				}
				b.WriteRune(rs[j])
			}
			b.WriteByte(']')
			i = end
		case '{':
			depth++
			b.WriteString(`(?:`)
		case '}':
			if depth == 0 {
				return nil, bad
			}
			depth--
			b.WriteByte(')')
		case ',':
			if depth > 0 {
				b.WriteByte('|')
			} else {
				b.WriteByte(',')
			}
		case '\\':
			if i++; i >= len(rs) {
				return nil, bad
			}
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		default:
			if c == '/' && depth > 0 {
				return nil, bad
			}
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	if depth != 0 {
		return nil, bad
	}
	b.WriteString(`\z`)
	re, err := regexp.Compile(b.String())
	if err != nil {
		return nil, bad
	}
	return re.MatchString, nil
}

// compileFilter supports the documented object-context filters:
// contexts."key"="value", contexts."key":* and their negation with "-" or NOT.
var contextFilterRE = regexp.MustCompile(`^(-|NOT )?\s*contexts\."([^"]+)"(?:="([^"]*)"|(:\*))$`)

func compileFilter(f string) (func(*store.Object) bool, error) {
	if f == "" {
		return nil, nil
	}
	m := contextFilterRE.FindStringSubmatch(strings.TrimSpace(f))
	if m == nil {
		return nil, store.Invalid("Invalid filter: %s", f)
	}
	return func(o *store.Object) bool {
		ctx, ok := o.Attrs.Get("contexts", "custom", m[2]).(map[string]any)
		if ok && m[4] == "" {
			ok = ctx["value"] == m[3]
		}
		return ok != (m[1] != "")
	}, nil
}
