package store

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
)

// On-disk layout:
//
//	blobs/<id>                                         content
//	buckets/<name>@<generation>/bucket.json            bucket, folders, notifications
//	buckets/<name>@<generation>/objects/<hash>-<gen>.json  one object generation
//	hmac.json
//
// Files are replaced atomically, so a crash loses at most the last write.

type bucketFile struct {
	Meta    *Bucket
	Folders map[string]*Folder
	Managed map[string]*Folder
	Notifs  map[string]Attrs
	NextID  int
}

func (s *Store) writeJSON(path string, v any) {
	data, err := json.Marshal(v)
	if err == nil {
		tmp := path + ".tmp"
		if err = os.WriteFile(tmp, data, 0o644); err == nil {
			err = os.Rename(tmp, path)
		}
	}
	if err != nil {
		slog.Error("could not persist metadata", "path", path, "err", err)
	}
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func (s *Store) bucketDir(b *bucketState) string {
	return filepath.Join(s.dir, "buckets", fmt.Sprintf("%s@%d", b.meta.Name, b.meta.Generation))
}

func (s *Store) objectFile(b *bucketState, o *Object) string {
	h := sha256.Sum256([]byte(o.Name))
	return filepath.Join(s.bucketDir(b), "objects", fmt.Sprintf("%x-%d.json", h[:16], o.Generation))
}

func (s *Store) saveBucket(b *bucketState) {
	if s.dir == "" {
		return
	}
	if err := os.MkdirAll(filepath.Join(s.bucketDir(b), "objects"), 0o755); err != nil {
		slog.Error("could not persist bucket", "bucket", b.meta.Name, "err", err)
		return
	}
	s.writeJSON(filepath.Join(s.bucketDir(b), "bucket.json"), bucketFile{b.meta, b.folders, b.managed, b.notifs, b.nextID})
}

func (s *Store) saveObject(b *bucketState, o *Object) {
	if s.dir != "" {
		s.writeJSON(s.objectFile(b, o), o)
	}
}

func (s *Store) removeObjectFile(b *bucketState, o *Object) {
	if s.dir != "" {
		_ = os.Remove(s.objectFile(b, o))
	}
}

func (s *Store) saveHMAC() {
	if s.dir != "" {
		s.writeJSON(filepath.Join(s.dir, "hmac.json"), s.hmac)
	}
}

// dropBucket permanently removes a bucket and everything in it.
func (s *Store) dropBucket(b *bucketState) {
	for _, e := range b.objs {
		for _, o := range slices.Concat(e.noncurrent, e.soft) {
			s.unref(o.BlobID)
		}
		if e.live != nil {
			s.unref(e.live.BlobID)
		}
	}
	if s.dir != "" {
		if err := os.RemoveAll(s.bucketDir(b)); err != nil {
			slog.Error("could not remove bucket", "bucket", b.meta.Name, "err", err)
		}
	}
}

var blobIDRE = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (s *Store) load() error {
	if err := readJSON(filepath.Join(s.dir, "hmac.json"), &s.hmac); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	files, err := filepath.Glob(filepath.Join(s.dir, "buckets", "*", "bucket.json"))
	if err != nil {
		return err
	}
	for _, f := range files {
		var bf bucketFile
		if err := readJSON(f, &bf); err != nil {
			return err
		}
		b := newBucketState(bf.Meta)
		b.nextID = bf.NextID
		if bf.Folders != nil {
			b.folders = bf.Folders
		}
		if bf.Managed != nil {
			b.managed = bf.Managed
		}
		if bf.Notifs != nil {
			b.notifs = bf.Notifs
		}
		if bf.Meta.SoftDeleted.IsZero() {
			s.buckets[bf.Meta.Name] = b
		} else {
			s.deleted = append(s.deleted, b)
		}
		s.lastGen = max(s.lastGen, bf.Meta.Generation)
		objs, err := filepath.Glob(filepath.Join(filepath.Dir(f), "objects", "*.json"))
		if err != nil {
			return err
		}
		for _, of := range objs {
			o := &Object{}
			if err := readJSON(of, o); err != nil {
				return err
			}
			s.adopt(b, o)
		}
		for _, e := range b.objs {
			byGen := func(a, b *Object) int { return int(a.Generation - b.Generation) }
			slices.SortFunc(e.noncurrent, byGen)
			slices.SortFunc(e.soft, byGen)
		}
	}
	// Interrupted uploads leave unreferenced blobs behind.
	blobs, err := os.ReadDir(filepath.Join(s.dir, "blobs"))
	if err != nil {
		return err
	}
	for _, f := range blobs {
		if blobIDRE.MatchString(f.Name()) && s.refs[f.Name()] == 0 {
			s.blobs.remove(f.Name())
		}
	}
	return nil
}

func (s *Store) adopt(b *bucketState, o *Object) {
	e := s.entryFor(b, o.Name)
	switch {
	case !o.SoftDeleted.IsZero():
		e.soft = append(e.soft, o)
	case !o.Deleted.IsZero():
		e.noncurrent = append(e.noncurrent, o)
	case e.live == nil:
		e.live = o
	case e.live.Generation < o.Generation:
		// A crash between writing a new version and retiring the old one.
		s.destroy(b, e.live)
		e.live = o
	default:
		s.destroy(b, o)
		return
	}
	s.refs[o.BlobID]++
	s.lastGen = max(s.lastGen, o.Generation)
}
