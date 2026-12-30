package store

import (
	"encoding/base64"
	"encoding/binary"
	"hash/fnv"
	"maps"
	"slices"
	"time"
)

// Attrs holds the user-writable part of a resource, in JSON API form.
type Attrs map[string]any

// Clone deep-copies attributes.
func (a Attrs) Clone() Attrs {
	if a == nil {
		return Attrs{}
	}
	return Attrs(deepCopy(map[string]any(a)).(map[string]any))
}

func deepCopy(v any) any {
	switch t := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(t))
		for k, x := range t {
			m[k] = deepCopy(x)
		}
		return m
	case []any:
		l := make([]any, len(t))
		for i, x := range t {
			l[i] = deepCopy(x)
		}
		return l
	}
	return v
}

// Get walks nested objects and returns nil if any step is missing.
func (a Attrs) Get(path ...string) any {
	var cur any = map[string]any(a)
	for _, p := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[p]
	}
	return cur
}

func (a Attrs) Str(path ...string) string { s, _ := a.Get(path...).(string); return s }
func (a Attrs) Bool(path ...string) bool  { b, _ := a.Get(path...).(bool); return b }

// Int64 reads an int64 encoded as a JSON string.
func (a Attrs) Int64(path ...string) int64 {
	var n int64
	for _, c := range a.Str(path...) {
		if c < '0' || c > '9' {
			return 0
		}
		n = n*10 + int64(c-'0')
	}
	return n
}

func (a Attrs) Time(path ...string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, a.Str(path...))
	return t
}

// Bucket is an immutable snapshot of bucket metadata.
type Bucket struct {
	Name           string
	Project        string
	Generation     int64
	Metageneration int64
	Created        time.Time
	Updated        time.Time
	SoftDeleted    time.Time
	HardDelete     time.Time
	Attrs          Attrs
	IAM            Attrs
}

func (b *Bucket) clone() *Bucket {
	c := *b
	c.Attrs = b.Attrs.Clone()
	if b.IAM != nil {
		c.IAM = b.IAM.Clone()
	}
	return &c
}

func (b *Bucket) Versioned() bool    { return b.Attrs.Bool("versioning", "enabled") }
func (b *Bucket) Hierarchical() bool { return b.Attrs.Bool("hierarchicalNamespace", "enabled") }

// UniformAccess reports whether ACLs are disabled.
func (b *Bucket) UniformAccess() bool {
	return b.Attrs.Bool("iamConfiguration", "uniformBucketLevelAccess", "enabled")
}
func (b *Bucket) softRetention() time.Duration {
	return time.Duration(b.Attrs.Int64("softDeletePolicy", "retentionDurationSeconds")) * time.Second
}

// Object is an immutable snapshot of one object generation.
type Object struct {
	Bucket              string
	Name                string
	Generation          int64
	Metageneration      int64
	Size                int64
	CRC32C              uint32
	MD5                 []byte // nil for composite objects
	ComponentCount      int
	Created             time.Time
	Updated             time.Time
	StorageClassUpdated time.Time
	Deleted             time.Time // became noncurrent
	SoftDeleted         time.Time
	HardDelete          time.Time
	RestoreToken        string
	KeySHA256           string // customer-supplied encryption key hash
	KMSKey              string
	BlobID              string
	Unfinalized         bool      `json:",omitempty"` // can be appended to
	Finalized           time.Time `json:",omitzero"`  // zero if it was when it was created
	Attrs               Attrs
	IAM                 Attrs
}

func (o *Object) clone() *Object {
	c := *o
	c.Attrs = o.Attrs.Clone()
	if o.IAM != nil {
		c.IAM = o.IAM.Clone()
	}
	return &c
}

// ETag matches the encoding used by Cloud Storage: a protobuf message with
// the generation and metageneration.
func (o *Object) ETag() string {
	b := binary.AppendUvarint([]byte{0x08}, uint64(o.Generation))
	b = binary.AppendUvarint(append(b, 0x10), uint64(o.Metageneration))
	return base64.StdEncoding.EncodeToString(b)
}

// MetaETag is the etag of resources that only have a metageneration.
func MetaETag(metageneration int64) string {
	return base64.StdEncoding.EncodeToString(binary.AppendUvarint([]byte{0x08}, uint64(metageneration)))
}

// RetentionExpiration returns when the bucket retention policy releases o.
func (b *Bucket) RetentionExpiration(o *Object) time.Time {
	secs := b.Attrs.Int64("retentionPolicy", "retentionPeriod")
	if secs == 0 || o.Attrs.Bool("eventBasedHold") {
		return time.Time{}
	}
	start := o.Created
	if t := o.Attrs.Time("_holdReleased"); !t.IsZero() {
		start = t
	}
	return start.Add(time.Duration(secs) * time.Second)
}

// Folder is an HNS folder or a managed folder.
type Folder struct {
	Name           string
	Metageneration int64
	Created        time.Time
	Updated        time.Time
	IAM            Attrs
	Attrs          Attrs
}

// HMACKey is a service account HMAC key.
type HMACKey struct {
	AccessID, Secret, Project, Email, State string
	Created, Updated                        time.Time
	Rev                                     int64
}

// Conds are generation and metageneration preconditions.
type Conds struct {
	GenMatch, GenNotMatch, MetaMatch, MetaNotMatch *int64
}

func (c Conds) check(gen, meta int64) error {
	if c.GenMatch != nil && *c.GenMatch != gen || c.MetaMatch != nil && *c.MetaMatch != meta {
		return PreconditionFailed()
	}
	if c.GenNotMatch != nil && *c.GenNotMatch == gen || c.MetaNotMatch != nil && *c.MetaNotMatch == meta {
		return NotModified
	}
	return nil
}

// ProjectNumber derives a stable 12-digit number from a project ID.
func ProjectNumber(project string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(project))
	return 100_000_000_000 + h.Sum64()%900_000_000_000
}

func sortedKeys[V any](m map[string]V) []string { return slices.Sorted(maps.Keys(m)) }
