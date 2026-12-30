package store

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

func (s *Store) newFolder(name string) *Folder {
	now := s.now()
	return &Folder{Name: name, Metageneration: 1, Created: now, Updated: now}
}

// ensureFolders creates the implicit parent folders of an object or folder.
func (s *Store) ensureFolders(b *bucketState, name string) {
	changed := false
	for i, c := range name {
		if c == '/' && b.folders[name[:i+1]] == nil {
			b.folders[name[:i+1]] = s.newFolder(name[:i+1])
			changed = true
		}
	}
	if changed {
		s.saveBucket(b)
	}
}

func folderName(n string) string {
	if n != "" && !strings.HasSuffix(n, "/") {
		return n + "/"
	}
	return n
}

func noFolder(bucket, name string) *Error {
	return NotFound("The folder %s/%s does not exist.", bucket, name)
}

func (s *Store) folderSet(bucket string, managed bool) (*bucketState, map[string]*Folder, error) {
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, nil, err
	}
	if managed {
		if !b.meta.UniformAccess() {
			return nil, nil, &Error{Code: 412, Reason: "conditionNotMet", XMLCode: "PreconditionFailed", Message: "Managed folders require uniform bucket-level access to be enabled on the bucket."}
		}
		return b, b.managed, nil
	}
	if !b.meta.Hierarchical() {
		return nil, nil, Conflict("Conflict", "The bucket does not support hierarchical namespace.")
	}
	return b, b.folders, nil
}

// CreateFolder creates a folder or managed folder.
func (s *Store) CreateFolder(bucket, name string, managed, recursive bool) (*Folder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, set, err := s.folderSet(bucket, managed)
	if err != nil {
		return nil, err
	}
	name = folderName(name)
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "//") {
		return nil, Invalid("Invalid folder name: '%s'", name)
	}
	if set[name] != nil {
		return nil, Conflict("FolderAlreadyExists", "The folder you tried to create already exists.")
	}
	if !managed {
		if parent := name[:strings.LastIndex(name[:len(name)-1], "/")+1]; parent != "" && set[parent] == nil {
			if !recursive {
				return nil, NotFound("The parent folder does not exist.")
			}
			s.ensureFolders(b, parent)
		}
	}
	f := s.newFolder(name)
	set[name] = f
	s.saveBucket(b)
	return f, nil
}

// GetFolder returns a folder.
func (s *Store) GetFolder(bucket, name string, managed bool, c Conds) (*Folder, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, set, err := s.folderSet(bucket, managed)
	if err != nil {
		return nil, err
	}
	f := set[folderName(name)]
	if f == nil {
		return nil, noFolder(bucket, name)
	}
	return f, c.check(0, f.Metageneration)
}

// UpdateFolder applies fn to a copy of a folder.
func (s *Store) UpdateFolder(bucket, name string, managed bool, c Conds, fn func(*Folder) error) (*Folder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, set, err := s.folderSet(bucket, managed)
	if err != nil {
		return nil, err
	}
	f := set[folderName(name)]
	if f == nil {
		return nil, noFolder(bucket, name)
	}
	if err := c.check(0, f.Metageneration); err != nil {
		return nil, err
	}
	n := *f
	n.Attrs = f.Attrs.Clone()
	if err := fn(&n); err != nil {
		return nil, err
	}
	n.Metageneration++
	n.Updated = s.now()
	set[n.Name] = &n
	s.saveBucket(b)
	return &n, nil
}

// DeleteFolder removes a folder. Non-empty folders need allowNonEmpty; with
// recursive, the content is removed as well.
func (s *Store) DeleteFolder(bucket, name string, managed, allowNonEmpty, recursive bool, c Conds) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, set, err := s.folderSet(bucket, managed)
	if err != nil {
		return err
	}
	name = folderName(name)
	f := set[name]
	if f == nil {
		return noFolder(bucket, name)
	}
	if err := c.check(0, f.Metageneration); err != nil {
		return err
	}
	if recursive {
		for _, n := range slices.Clone(b.names) {
			if strings.HasPrefix(n, name) && b.objs[n].live != nil {
				if err := s.deleteObject(bucket, n, 0, Conds{}); err != nil {
					return err
				}
			}
		}
		for n := range set {
			if strings.HasPrefix(n, name) {
				delete(set, n)
			}
		}
	} else if !allowNonEmpty {
		notEmpty := Conflict("FolderNotEmpty", "The folder you tried to delete is not empty.")
		for n, e := range b.objs {
			if strings.HasPrefix(n, name) && e.live != nil {
				return notEmpty
			}
		}
		for n := range set {
			if n != name && strings.HasPrefix(n, name) {
				return notEmpty
			}
		}
	}
	delete(set, name)
	s.saveBucket(b)
	return nil
}

// ListFolders returns folders sorted by name.
func (s *Store) ListFolders(bucket string, managed bool, prefix string) ([]*Folder, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, set, err := s.folderSet(bucket, managed)
	if err != nil {
		return nil, err
	}
	var out []*Folder
	for _, n := range sortedKeys(set) {
		if strings.HasPrefix(n, prefix) {
			out = append(out, set[n])
		}
	}
	return out, nil
}

// RenameFolder moves a folder with everything below it.
func (s *Store) RenameFolder(bucket, from, to string, c Conds) (*Folder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, set, err := s.folderSet(bucket, false)
	if err != nil {
		return nil, err
	}
	from, to = folderName(from), folderName(to)
	f := set[from]
	if f == nil {
		return nil, noFolder(bucket, from)
	}
	if err := c.check(0, f.Metageneration); err != nil {
		return nil, err
	}
	if set[to] != nil {
		return nil, Conflict("FolderAlreadyExists", "The destination folder already exists.")
	}
	if strings.HasPrefix(to, from) {
		return nil, Invalid("A folder cannot be renamed into itself.")
	}
	if parent := to[:strings.LastIndex(to[:len(to)-1], "/")+1]; parent != "" && set[parent] == nil {
		return nil, NotFound("The parent folder does not exist.")
	}
	var objs []*Object
	for _, n := range b.names {
		if e := b.objs[n]; strings.HasPrefix(n, from) && e.live != nil {
			if err := s.protected(b, e.live); err != nil {
				return nil, err
			}
			objs = append(objs, e.live)
		}
	}
	for _, n := range sortedKeys(set) {
		if strings.HasPrefix(n, from) {
			nf := *set[n]
			nf.Name, nf.Updated = to+n[len(from):], s.now()
			nf.Metageneration++
			delete(set, n)
			set[nf.Name] = &nf
		}
	}
	for _, o := range objs {
		s.move(b, o, to+o.Name[len(from):])
	}
	s.saveBucket(b)
	return set[to], nil
}

// AddOperation records a completed long-running operation.
func (s *Store) AddOperation(bucket string, op map[string]any) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return "", err
	}
	id := RandomHex(12)
	b.ops[id] = op
	return id, nil
}

// Operations returns the operations of a bucket by ID.
func (s *Store) Operations(bucket string) (map[string]map[string]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[string]any, len(b.ops))
	for k, v := range b.ops {
		out[k] = v
	}
	return out, nil
}

// Notifications returns the notification configs of a bucket by ID.
func (s *Store) Notifications(bucket string) (map[string]Attrs, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Attrs, len(b.notifs))
	for k, v := range b.notifs {
		out[k] = v
	}
	return out, nil
}

// AddNotification stores a notification config and returns its ID.
func (s *Store) AddNotification(bucket string, a Attrs) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return "", err
	}
	b.nextID++
	id := strconv.Itoa(b.nextID)
	b.notifs[id] = a
	s.saveBucket(b)
	return id, nil
}

// DeleteNotification removes a notification config.
func (s *Store) DeleteNotification(bucket, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return err
	}
	if b.notifs[id] == nil {
		return NotFound("Notification %s not found", id)
	}
	delete(b.notifs, id)
	s.saveBucket(b)
	return nil
}

// Expired reports whether t is set and in the past.
func (s *Store) Expired(t time.Time) bool { return !t.IsZero() && !t.After(s.now()) }
