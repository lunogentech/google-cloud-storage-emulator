package store

import (
	"slices"
	"sort"
	"strings"
)

// ListQuery selects objects of a bucket.
type ListQuery struct {
	Prefix, Delimiter        string
	StartOffset, EndOffset   string
	AfterName                string // resume after this name or prefix
	AfterGen                 int64  // with Versions: resume within AfterName
	Max                      int
	Versions, SoftDeleted    bool
	IncludeTrailingDelimiter bool
	FoldersAsPrefixes        bool
	Match                    func(name string) bool // glob; nil matches all
	Filter                   func(*Object) bool
}

// ListResult is one page.
type ListResult struct {
	Items    []*Object
	Prefixes []string
	More     bool
	NextName string
	NextGen  int64
}

// skipPrefix returns the index of the first name after i outside prefix p.
func skipPrefix(names []string, i int, p string) int {
	return i + sort.Search(len(names)-i, func(j int) bool { return !strings.HasPrefix(names[i+j], p) })
}

// List returns objects in lexicographic order.
func (s *Store) List(bucket string, q ListQuery) (*ListResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	names := b.names
	if q.FoldersAsPrefixes {
		names = slices.Concat(names, sortedKeys(b.folders), sortedKeys(b.managed))
		slices.Sort(names)
		names = slices.Compact(names)
	}
	// groupOf returns the common prefix a name collapses into, or "".
	groupOf := func(name string) string {
		if q.Delimiter == "" {
			return ""
		}
		if i := strings.Index(name[len(q.Prefix):], q.Delimiter); i >= 0 {
			return name[:len(q.Prefix)+i+len(q.Delimiter)]
		}
		return ""
	}
	start := max(q.Prefix, q.StartOffset)
	i := sort.SearchStrings(names, start)
	if q.AfterName != "" && q.AfterName >= start {
		i = sort.SearchStrings(names, q.AfterName)
		if strings.HasPrefix(q.AfterName, q.Prefix) && groupOf(q.AfterName) == q.AfterName {
			i = skipPrefix(names, i, q.AfterName)
		} else if q.AfterGen == 0 && i < len(names) && names[i] == q.AfterName {
			i++
		}
	}
	res := &ListResult{}
	now := s.now()
	full := func() bool { return len(res.Items)+len(res.Prefixes) >= q.Max }
	for i < len(names) {
		name := names[i]
		if !strings.HasPrefix(name, q.Prefix) || q.EndOffset != "" && name >= q.EndOffset {
			break
		}
		versions := b.visible(name, q, now.UnixNano())
		group := groupOf(name)
		if group == "" {
			i++
			if q.Match != nil && !q.Match(name) {
				continue
			}
			for _, o := range versions {
				if name == q.AfterName && o.Generation <= q.AfterGen {
					continue
				}
				if full() {
					res.More = true
					return res, nil
				}
				res.Items = append(res.Items, o)
				res.NextName, res.NextGen = name, o.Generation
			}
			continue
		}
		end := skipPrefix(names, i, group)
		// The group exists only if it contains something visible.
		show := false
		for j := i; j < end && !show; j++ {
			_, isFolder := b.folders[names[j]]
			_, isManaged := b.managed[names[j]]
			show = q.FoldersAsPrefixes && (isFolder || isManaged) || len(b.visible(names[j], q, now.UnixNano())) > 0
		}
		i = end
		if !show || q.Match != nil && !q.Match(group) {
			continue
		}
		if full() {
			res.More = true
			return res, nil
		}
		res.Prefixes = append(res.Prefixes, group)
		if q.IncludeTrailingDelimiter && name == group {
			res.Items = append(res.Items, versions...)
		}
		res.NextName, res.NextGen = group, 0
	}
	return res, nil
}

func (b *bucketState) visible(name string, q ListQuery, now int64) []*Object {
	e := b.objs[name]
	if e == nil {
		return nil
	}
	var out []*Object
	add := func(o *Object) {
		if q.Filter == nil || q.Filter(o) {
			out = append(out, o)
		}
	}
	if q.SoftDeleted {
		for _, o := range e.soft {
			if o.HardDelete.UnixNano() > now {
				add(o)
			}
		}
		return out
	}
	if q.Versions {
		for _, o := range e.noncurrent {
			add(o)
		}
	}
	if e.live != nil {
		add(e.live)
	}
	return out
}
