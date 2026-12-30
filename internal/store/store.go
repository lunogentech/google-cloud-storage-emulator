// Package store implements Cloud Storage semantics: buckets, generations,
// preconditions, soft delete, retention and hierarchical namespaces.
//
// Published *Bucket and *Object values are immutable; mutations replace them,
// so callers may use them without holding the lock.
package store

import (
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

type entry struct {
	live       *Object
	noncurrent []*Object // ascending generation
	soft       []*Object // ascending generation
}

func (e *entry) empty() bool { return e.live == nil && len(e.noncurrent) == 0 && len(e.soft) == 0 }

type bucketState struct {
	meta    *Bucket
	objs    map[string]*entry
	names   []string // sorted keys of objs
	folders map[string]*Folder
	managed map[string]*Folder
	notifs  map[string]Attrs
	ops     map[string]map[string]any
	nextID  int
}

func newBucketState(b *Bucket) *bucketState {
	return &bucketState{meta: b, objs: map[string]*entry{}, folders: map[string]*Folder{},
		managed: map[string]*Folder{}, notifs: map[string]Attrs{}, ops: map[string]map[string]any{}}
}

// Options configure a Store.
type Options struct {
	Dir string // empty keeps everything in memory
	Now func() time.Time
}

// Store is the emulator's state.
type Store struct {
	mu      sync.RWMutex
	buckets map[string]*bucketState
	deleted []*bucketState // soft-deleted buckets
	hmac    map[string]*HMACKey
	refs    map[string]int // blob reference counts
	blobs   backend
	dir     string
	now     func() time.Time
	lastGen int64
}

// Open creates a store, loading existing data when a directory is set.
func Open(o Options) (*Store, error) {
	s := &Store{dir: o.Dir, now: o.Now}
	if s.now == nil {
		s.now = time.Now
	}
	s.clear()
	if s.dir == "" {
		s.blobs = &memBackend{m: map[string]*memBlob{}}
		return s, nil
	}
	s.blobs = diskBackend{filepath.Join(s.dir, "blobs")}
	for _, d := range []string{"blobs", "buckets"} {
		if err := os.MkdirAll(filepath.Join(s.dir, d), 0o755); err != nil {
			return nil, err
		}
	}
	return s, s.load()
}

func (s *Store) clear() {
	s.buckets, s.deleted = map[string]*bucketState{}, nil
	s.hmac, s.refs = map[string]*HMACKey{}, map[string]int{}
}

// Reset removes all data.
func (s *Store) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.buckets {
		s.dropBucket(b)
	}
	for _, b := range s.deleted {
		s.dropBucket(b)
	}
	s.clear()
	s.saveHMAC()
}

func (s *Store) nextGen() int64 {
	s.lastGen = max(s.now().UnixMicro(), s.lastGen+1)
	return s.lastGen
}

// Now is the store clock.
func (s *Store) Now() time.Time { return s.now() }

// ---- buckets ----

var (
	bucketNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*[a-z0-9]$`)
	ipRE         = regexp.MustCompile(`^\d+\.\d+\.\d+\.\d+$`)
)

func validBucketName(n string) bool {
	if len(n) < 3 || len(n) > 222 || !bucketNameRE.MatchString(n) || ipRE.MatchString(n) || strings.Contains(n, "..") {
		return false
	}
	for _, label := range strings.Split(n, ".") {
		if len(label) > 63 {
			return false
		}
	}
	return !strings.HasPrefix(n, "goog")
}

// CreateBucket stores a new bucket; attrs must already contain defaults.
func (s *Store) CreateBucket(name, project string, attrs Attrs) (*Bucket, error) {
	if !validBucketName(name) {
		e := Invalid("Invalid bucket name: '%s'", name)
		e.XMLCode = "InvalidBucketName"
		return nil, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[name] != nil {
		return nil, Conflict("BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it.")
	}
	now := s.now()
	b := &Bucket{Name: name, Project: project, Generation: s.nextGen(), Metageneration: 1, Created: now, Updated: now, Attrs: attrs}
	st := newBucketState(b)
	s.buckets[name] = st
	s.saveBucket(st)
	return b, nil
}

func (s *Store) bucket(name string) (*bucketState, error) {
	if b := s.buckets[name]; b != nil {
		return b, nil
	}
	return nil, noBucket()
}

// GetBucket returns a live bucket.
func (s *Store) GetBucket(name string, c Conds) (*Bucket, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(name)
	if err != nil {
		return nil, err
	}
	return b.meta, c.check(b.meta.Generation, b.meta.Metageneration)
}

func (s *Store) findDeleted(name string, gen int64) int {
	return slices.IndexFunc(s.deleted, func(b *bucketState) bool {
		return b.meta.Name == name && b.meta.Generation == gen && b.meta.HardDelete.After(s.now())
	})
}

// GetDeletedBucket returns a soft-deleted bucket.
func (s *Store) GetDeletedBucket(name string, gen int64) (*Bucket, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if i := s.findDeleted(name, gen); i >= 0 {
		return s.deleted[i].meta, nil
	}
	return nil, noBucket()
}

// ListBuckets returns buckets sorted by name. An empty project matches all, and
// buckets created without a project belong to every project.
func (s *Store) ListBuckets(project, prefix string, softDeleted bool) []*Bucket {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*Bucket
	add := func(b *Bucket) {
		if strings.HasPrefix(b.Name, prefix) && (project == "" || b.Project == "" || b.Project == project) {
			out = append(out, b)
		}
	}
	if softDeleted {
		for _, b := range s.deleted {
			if b.meta.HardDelete.After(s.now()) {
				add(b.meta)
			}
		}
	} else {
		for _, b := range s.buckets {
			add(b.meta)
		}
	}
	slices.SortFunc(out, func(a, b *Bucket) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return int(a.Generation - b.Generation)
	})
	return out
}

// UpdateBucket applies fn to a copy of the bucket and publishes it.
func (s *Store) UpdateBucket(name string, c Conds, fn func(*Bucket) error) (*Bucket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(name)
	if err != nil {
		return nil, err
	}
	if err := c.check(b.meta.Generation, b.meta.Metageneration); err != nil {
		return nil, err
	}
	n := b.meta.clone()
	if err := fn(n); err != nil {
		return nil, err
	}
	n.Metageneration++
	n.Updated = s.now()
	b.meta = n
	s.saveBucket(b)
	return n, nil
}

// DeleteBucket removes an empty bucket, keeping it restorable if it has a soft
// delete policy.
func (s *Store) DeleteBucket(name string, c Conds) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(name)
	if err != nil {
		return err
	}
	if err := c.check(b.meta.Generation, b.meta.Metageneration); err != nil {
		return err
	}
	for _, e := range b.objs {
		if e.live != nil || len(e.noncurrent) > 0 {
			return Conflict("BucketNotEmpty", "The bucket you tried to delete is not empty.")
		}
	}
	delete(s.buckets, name)
	d := b.meta.softRetention()
	if d == 0 {
		s.dropBucket(b)
		return nil
	}
	n := b.meta.clone()
	n.SoftDeleted = s.now()
	n.HardDelete = n.SoftDeleted.Add(d)
	b.meta = n
	s.deleted = append(s.deleted, b)
	s.saveBucket(b)
	return nil
}

// RestoreBucket undeletes a bucket.
func (s *Store) RestoreBucket(name string, gen int64) (*Bucket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.findDeleted(name, gen)
	if i < 0 {
		return nil, noBucket()
	}
	if s.buckets[name] != nil {
		return nil, Conflict("BucketAlreadyExists", "A live bucket with this name already exists.")
	}
	b := s.deleted[i]
	s.deleted = slices.Delete(s.deleted, i, i+1)
	n := b.meta.clone()
	n.SoftDeleted, n.HardDelete = time.Time{}, time.Time{}
	n.Metageneration++
	n.Updated = s.now()
	b.meta = n
	s.buckets[name] = b
	s.saveBucket(b)
	return n, nil
}

// ---- object index ----

func (s *Store) entryFor(b *bucketState, name string) *entry {
	e := b.objs[name]
	if e == nil {
		e = &entry{}
		b.objs[name] = e
		i, _ := slices.BinarySearch(b.names, name)
		b.names = slices.Insert(b.names, i, name)
	}
	return e
}

func (s *Store) prune(b *bucketState, name string) {
	if e := b.objs[name]; e != nil && e.empty() {
		delete(b.objs, name)
		if i, ok := slices.BinarySearch(b.names, name); ok {
			b.names = slices.Delete(b.names, i, i+1)
		}
	}
}

// destroy permanently removes an object generation already unlinked from its entry.
func (s *Store) destroy(b *bucketState, o *Object) {
	s.removeObjectFile(b, o)
	s.unref(o.BlobID)
}

func (s *Store) unref(blob string) {
	if s.refs[blob]--; s.refs[blob] <= 0 {
		delete(s.refs, blob)
		s.blobs.remove(blob)
	}
}

// retire handles an unlinked generation: soft delete or destroy.
func (s *Store) retire(b *bucketState, e *entry, o *Object) {
	d := b.meta.softRetention()
	if d == 0 {
		s.destroy(b, o)
		return
	}
	n := o.clone()
	n.SoftDeleted = s.now()
	n.HardDelete = n.SoftDeleted.Add(d)
	if b.meta.Hierarchical() {
		n.RestoreToken = RandomHex(16)
	}
	e.soft = append(e.soft, n)
	slices.SortFunc(e.soft, func(a, b *Object) int { return int(a.Generation - b.Generation) })
	s.saveObject(b, n)
}

func (s *Store) protected(b *bucketState, o *Object) error {
	if o.Attrs.Bool("temporaryHold") || o.Attrs.Bool("eventBasedHold") {
		kind := "temporary"
		if o.Attrs.Bool("eventBasedHold") {
			kind = "event-based"
		}
		return Forbidden("objectUnderActiveHold", "Object '%s/%s' is under active %s hold and cannot be deleted, overwritten or archived until hold is removed.", o.Bucket, o.Name, kind)
	}
	until := b.meta.RetentionExpiration(o)
	if t := o.Attrs.Time("retention", "retainUntilTime"); t.After(until) {
		until = t
	}
	if until.After(s.now()) {
		return Forbidden("retentionPolicyNotMet", "Object '%s/%s' is subject to bucket's retention policy or object retention and cannot be deleted or overwritten until %s",
			o.Bucket, o.Name, until.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

// displace makes room for a new live version.
func (s *Store) displace(b *bucketState, e *entry) {
	o := e.live
	if o == nil {
		return
	}
	e.live = nil
	if b.meta.Versioned() {
		n := o.clone()
		n.Deleted = s.now()
		e.noncurrent = append(e.noncurrent, n)
		s.saveObject(b, n)
		return
	}
	s.retire(b, e, o)
}

func (b *bucketState) find(name string, gen int64) *Object {
	e := b.objs[name]
	if e == nil {
		return nil
	}
	if gen == 0 {
		return e.live
	}
	if e.live != nil && e.live.Generation == gen {
		return e.live
	}
	for _, o := range e.noncurrent {
		if o.Generation == gen {
			return o
		}
	}
	return nil
}

// ---- objects ----

// Put describes a new object version. The store takes ownership of the blob.
type Put struct {
	Bucket, Name   string
	Attrs          Attrs
	Blob           *Blob
	ComponentCount int
	KeySHA256      string
	KMSKey         string
	PredefinedACL  string
	Conds          Conds
	Appendable     bool              // the object is unfinalized, see ExtendObject
	Verify         func(*Blob) error // checks the result of Compose, optional
}

// CheckPut validates name and preconditions ahead of an upload.
func (s *Store) CheckPut(p Put) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, err := s.checkPut(p)
	return err
}

func (s *Store) checkPut(p Put) (*bucketState, error) {
	b, err := s.bucket(p.Bucket)
	if err != nil {
		return nil, err
	}
	if p.Name == "" {
		return nil, Required("Required")
	}
	if len(p.Name) > 1024 || p.Name == "." || p.Name == ".." || strings.ContainsAny(p.Name, "\r\n") || strings.HasPrefix(p.Name, ".well-known/acme-challenge/") {
		return nil, Invalid("Disallowed object name '%s'.", p.Name)
	}
	if p.KeySHA256 != "" && p.KMSKey != "" { // an object is encrypted by one method only
		return nil, Invalid("An object cannot be encrypted with both a customer-supplied key and a Cloud KMS key.")
	}
	var gen, meta int64
	live := b.find(p.Name, 0)
	if live != nil {
		gen, meta = live.Generation, live.Metageneration
	}
	if err := p.Conds.check(gen, meta); err != nil {
		return nil, err
	}
	if live != nil && !b.meta.Versioned() {
		if err := s.protected(b, live); err != nil {
			return nil, err
		}
	}
	if _, err := objectACL(b.meta, p.Attrs, p.PredefinedACL); err != nil {
		return nil, err
	}
	return b, nil
}

// PutObject creates a new live version.
func (s *Store) PutObject(p Put) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.put(p)
}

func (s *Store) put(p Put) (*Object, error) {
	b, err := s.checkPut(p)
	if err != nil {
		if s.refs[p.Blob.ID] == 0 {
			s.blobs.remove(p.Blob.ID)
		}
		return nil, err
	}
	now := s.now()
	attrs := p.Attrs.Clone()
	delete(attrs, "acl")
	if acl, _ := objectACL(b.meta, p.Attrs, p.PredefinedACL); acl != nil {
		attrs["acl"] = acl
	}
	if attrs.Str("storageClass") == "" {
		attrs["storageClass"] = b.meta.Attrs.Str("storageClass")
	}
	if b.meta.Attrs.Bool("defaultEventBasedHold") && attrs["eventBasedHold"] == nil {
		attrs["eventBasedHold"] = true
	}
	kms := p.KMSKey
	if kms == "" && p.KeySHA256 == "" {
		kms = b.meta.Attrs.Str("encryption", "defaultKmsKeyName")
	}
	o := &Object{
		Bucket: p.Bucket, Name: p.Name, Generation: s.nextGen(), Metageneration: 1,
		Size: p.Blob.Size, CRC32C: p.Blob.CRC32C, MD5: p.Blob.MD5, ComponentCount: p.ComponentCount,
		Created: now, Updated: now, StorageClassUpdated: now,
		KeySHA256: p.KeySHA256, KMSKey: kms, BlobID: p.Blob.ID, Attrs: attrs, Unfinalized: p.Appendable,
	}
	s.refs[o.BlobID]++
	s.link(b, o)
	return o, nil
}

// link publishes o as the live version, displacing the current one.
func (s *Store) link(b *bucketState, o *Object) {
	e := s.entryFor(b, o.Name)
	s.displace(b, e)
	e.live = o
	if b.meta.Hierarchical() {
		s.ensureFolders(b, o.Name)
	}
	s.saveObject(b, o)
}

// GetObject returns the live version, or a specific generation.
func (s *Store) GetObject(bucket, name string, gen int64, c Conds) (*Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	o := b.find(name, gen)
	if o == nil {
		return nil, noObject(bucket, name)
	}
	return o, c.check(o.Generation, o.Metageneration)
}

// OpenObject returns an object together with its content, atomically.
func (s *Store) OpenObject(bucket, name string, gen int64, c Conds) (*Object, BlobReader, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, nil, err
	}
	o := b.find(name, gen)
	if o == nil {
		return nil, nil, noObject(bucket, name)
	}
	if err := c.check(o.Generation, o.Metageneration); err != nil {
		return o, nil, err
	}
	r, err := s.blobs.open(o.BlobID, o.Size)
	return o, r, err
}

func (b *bucketState) findSoft(name string, gen int64, token string, now time.Time) (int, *Object) {
	if e := b.objs[name]; e != nil {
		for i, o := range e.soft {
			if o.Generation == gen && o.HardDelete.After(now) && (token == "" || token == o.RestoreToken) {
				return i, o
			}
		}
	}
	return -1, nil
}

// GetSoftDeleted returns a soft-deleted generation.
func (s *Store) GetSoftDeleted(bucket, name string, gen int64, token string) (*Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	if _, o := b.findSoft(name, gen, token, s.now()); o != nil {
		return o, nil
	}
	return nil, noObject(bucket, name)
}

// UpdateObject applies fn to a copy of the object and publishes it.
func (s *Store) UpdateObject(bucket, name string, gen int64, c Conds, fn func(*Bucket, *Object) error) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	o := b.find(name, gen)
	if o == nil {
		return nil, noObject(bucket, name)
	}
	if err := c.check(o.Generation, o.Metageneration); err != nil {
		return nil, err
	}
	n := o.clone()
	if err := fn(b.meta, n); err != nil {
		return nil, err
	}
	n.Metageneration++
	n.Updated = s.now()
	if n.Attrs.Str("storageClass") != o.Attrs.Str("storageClass") {
		n.StorageClassUpdated = n.Updated
	}
	if o.Attrs.Bool("eventBasedHold") && !n.Attrs.Bool("eventBasedHold") {
		n.Attrs["_holdReleased"] = n.Updated.UTC().Format(time.RFC3339Nano)
	}
	s.replace(b, o, n)
	return n, nil
}

// replace publishes n in place of o, a live or noncurrent version.
func (s *Store) replace(b *bucketState, o, n *Object) {
	e := b.objs[o.Name]
	if e.live == o {
		e.live = n
	} else {
		e.noncurrent[slices.Index(e.noncurrent, o)] = n
	}
	s.saveObject(b, n)
}

// ExtendObject publishes what was appended to an unfinalized object.
func (s *Store) ExtendObject(o *Object, content *Blob, finalize bool) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(o.Bucket)
	if err != nil {
		return nil, err
	}
	cur := b.find(o.Name, o.Generation)
	if cur == nil {
		return nil, noObject(o.Bucket, o.Name)
	}
	n := cur.clone()
	n.Size, n.CRC32C = content.Size, content.CRC32C
	if finalize {
		n.Unfinalized, n.Finalized = false, s.now()
	}
	s.replace(b, cur, n)
	return n, nil
}

// DeleteObject deletes the live version (archiving it in versioned buckets) or,
// with a generation, that exact version.
func (s *Store) DeleteObject(bucket, name string, gen int64, c Conds) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteObject(bucket, name, gen, c)
}

func (s *Store) deleteObject(bucket, name string, gen int64, c Conds) error {
	b, err := s.bucket(bucket)
	if err != nil {
		return err
	}
	o := b.find(name, gen)
	if o == nil {
		return noObject(bucket, name)
	}
	if err := c.check(o.Generation, o.Metageneration); err != nil {
		return err
	}
	e := b.objs[name]
	if gen == 0 && b.meta.Versioned() {
		s.displace(b, e)
		return nil
	}
	if err := s.protected(b, o); err != nil {
		return err
	}
	if e.live == o {
		e.live = nil
	} else {
		e.noncurrent = slices.DeleteFunc(e.noncurrent, func(x *Object) bool { return x == o })
	}
	s.retire(b, e, o)
	s.prune(b, name)
	return nil
}

// Source identifies the object read by a copy.
type Source struct {
	Bucket, Name string
	Generation   int64
	Conds        Conds
	KeySHA256    string
}

// Copy creates a new object sharing the source's content. build receives the
// source and fills in the destination; it may return done=false to stop without
// writing (multi-call rewrites).
func (s *Store) Copy(src Source, dst Put, build func(*Object, *Put) (done bool, err error)) (from, to *Object, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, err := s.bucket(src.Bucket)
	if err != nil {
		return nil, nil, err
	}
	o := sb.find(src.Name, src.Generation)
	if o == nil {
		return nil, nil, noObject(src.Bucket, src.Name)
	}
	if err := src.Conds.check(o.Generation, o.Metageneration); err != nil {
		return nil, nil, err
	}
	if err := o.CheckKey(src.KeySHA256); err != nil {
		return nil, nil, err
	}
	dst.Blob = &Blob{ID: o.BlobID, Size: o.Size, CRC32C: o.CRC32C, MD5: o.MD5}
	dst.ComponentCount = o.ComponentCount
	if done, err := build(o, &dst); err != nil || !done {
		return o, nil, err
	}
	to, err = s.put(dst)
	return o, to, err
}

// CheckKey verifies a customer-supplied encryption key hash.
func (o *Object) CheckKey(sha string) error {
	switch {
	case o.KeySHA256 == sha:
		return nil
	case o.KeySHA256 == "":
		return &Error{Code: 400, Reason: "resourceNotEncryptedWithCustomerEncryptionKey", XMLCode: "ResourceNotEncryptedWithCustomerEncryptionKey", Message: "The target object is not encrypted by a customer-supplied encryption key."}
	case sha == "":
		return &Error{Code: 400, Reason: "resourceIsEncryptedWithCustomerEncryptionKey", XMLCode: "ResourceIsEncryptedWithCustomerEncryptionKey", Message: "The target object is encrypted by a customer-supplied encryption key."}
	}
	return &Error{Code: 400, Reason: "customerEncryptionKeyIsIncorrect", XMLCode: "CustomerEncryptionKeyIsIncorrect", Message: "The provided encryption key is incorrect."}
}

// Move atomically renames an object within a bucket.
func (s *Store) Move(bucket, from, to string, src, dst Conds) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	o := b.find(from, 0)
	if o == nil {
		return nil, noObject(bucket, from)
	}
	if err := src.check(o.Generation, o.Metageneration); err != nil {
		return nil, err
	}
	if from == to {
		return nil, Invalid("Source and destination object names must be different.")
	}
	if err := s.protected(b, o); err != nil {
		return nil, err
	}
	if _, err := s.checkPut(Put{Bucket: bucket, Name: to, Conds: dst}); err != nil {
		return nil, err
	}
	return s.move(b, o, to), nil
}

func (s *Store) move(b *bucketState, o *Object, to string) *Object {
	n := o.clone()
	n.Name, n.Generation, n.Metageneration = to, s.nextGen(), 1
	n.Created = s.now()
	n.Updated = n.Created
	delete(n.Attrs, "_holdReleased")
	s.refs[n.BlobID]++
	s.link(b, n)
	e := b.objs[o.Name]
	e.live = nil
	s.retire(b, e, o)
	s.prune(b, o.Name)
	return n
}

// ComposeSource is one input of a compose request.
type ComposeSource struct {
	Name       string
	Generation int64
	GenMatch   *int64
}

// Compose concatenates objects into a new one.
func (s *Store) Compose(p Put, srcs []ComposeSource, deleteSources bool) (*Object, error) {
	var opened []*Object
	var readers []io.Reader
	for _, src := range srcs {
		o, r, err := s.OpenObject(p.Bucket, src.Name, src.Generation, Conds{GenMatch: src.GenMatch})
		if err != nil {
			return nil, err
		}
		defer r.Close()
		if err := o.CheckKey(p.KeySHA256); err != nil {
			return nil, err
		}
		opened = append(opened, o)
		readers = append(readers, r)
		p.ComponentCount += max(1, o.ComponentCount)
	}
	w, err := s.NewBlob()
	if err != nil {
		return nil, err
	}
	if _, err := io.Copy(w, io.MultiReader(readers...)); err != nil {
		w.Abort()
		return nil, err
	}
	blob, err := w.Finish()
	if err != nil {
		return nil, err
	}
	blob.MD5 = nil
	if p.Verify != nil {
		if err := p.Verify(blob); err != nil {
			s.Discard(blob)
			return nil, err
		}
	}
	p.Blob = blob
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.put(p)
	if err != nil || !deleteSources {
		return res, err
	}
	for _, o := range opened {
		if o.Name != p.Name && s.buckets[p.Bucket].find(o.Name, o.Generation) != nil {
			if err := s.deleteObject(p.Bucket, o.Name, o.Generation, Conds{}); err != nil {
				return nil, err
			}
		}
	}
	return res, nil
}

// Restore makes a soft-deleted generation live again as a new generation.
func (s *Store) Restore(bucket, name string, gen int64, token string, c Conds, copyACL bool) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restore(bucket, name, gen, token, c, copyACL)
}

func (s *Store) restore(bucket, name string, gen int64, token string, c Conds, copyACL bool) (*Object, error) {
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	if b.meta.softRetention() == 0 {
		return nil, &Error{Code: 412, Reason: "softDeletePolicyNotSet", XMLCode: "PreconditionFailed", Message: "Bucket does not have a soft delete policy."}
	}
	_, o := b.findSoft(name, gen, token, s.now())
	if o == nil {
		return nil, noObject(bucket, name)
	}
	attrs := o.Attrs.Clone()
	if !copyACL {
		delete(attrs, "acl")
	}
	n, err := s.put(Put{Bucket: bucket, Name: name, Attrs: attrs, Conds: c, KeySHA256: o.KeySHA256, KMSKey: o.KMSKey, ComponentCount: o.ComponentCount,
		Blob: &Blob{ID: o.BlobID, Size: o.Size, CRC32C: o.CRC32C, MD5: o.MD5}})
	if err != nil {
		return nil, err
	}
	return n, nil // the soft-deleted version stays until its retention ends
}

// BulkRestore restores the newest matching generation of each object.
func (s *Store) BulkRestore(bucket string, match func(*Object) bool, overwrite, copyACL bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, name := range slices.Clone(b.names) {
		e := b.objs[name]
		if e.live != nil && !overwrite {
			continue
		}
		for _, o := range slices.Backward(slices.Clone(e.soft)) {
			if match(o) {
				if _, err := s.restore(bucket, name, o.Generation, "", Conds{}, copyACL); err != nil {
					return n, err
				}
				n++
				break
			}
		}
	}
	return n, nil
}

// Purge drops soft-deleted data past its retention.
func (s *Store) Purge() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for _, b := range s.buckets {
		for _, name := range slices.Clone(b.names) {
			e := b.objs[name]
			e.soft = slices.DeleteFunc(e.soft, func(o *Object) bool {
				if o.HardDelete.After(now) {
					return false
				}
				s.destroy(b, o)
				return true
			})
			s.prune(b, name)
		}
	}
	s.deleted = slices.DeleteFunc(s.deleted, func(b *bucketState) bool {
		if b.meta.HardDelete.After(now) {
			return false
		}
		s.dropBucket(b)
		return true
	})
}

// ---- HMAC keys ----

// PutHMAC stores a key.
func (s *Store) PutHMAC(k *HMACKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hmac[k.AccessID] = k
	s.saveHMAC()
}

// GetHMAC returns a key or nil.
func (s *Store) GetHMAC(project, id string) *HMACKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if k := s.hmac[id]; k != nil && k.Project == project {
		return k
	}
	return nil
}

// ListHMAC returns keys sorted by access ID.
func (s *Store) ListHMAC(project string) []*HMACKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*HMACKey
	for _, id := range slices.Sorted(maps.Keys(s.hmac)) {
		if s.hmac[id].Project == project {
			out = append(out, s.hmac[id])
		}
	}
	return out
}
