package store

import (
	"bytes"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC32C computes the checksum used by Cloud Storage.
func CRC32C(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// BlobReader is a random-access view of immutable content.
type BlobReader interface {
	io.ReadSeeker
	io.Closer
}

type backend interface {
	create(id string) (io.WriteCloser, error)
	// extend continues content after the first size bytes.
	extend(id string, size int64) (io.WriteCloser, error)
	// open reads the first size bytes.
	open(id string, size int64) (BlobReader, error)
	remove(id string)
}

type memBackend struct {
	mu sync.RWMutex
	m  map[string]*memBlob
}

// memBlob only grows, so readers can keep a slice of it.
type memBlob struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *memBlob) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *memBlob) Close() error { return nil }

type memReader struct{ *bytes.Reader }

func (memReader) Close() error { return nil }

func (b *memBackend) create(id string) (io.WriteCloser, error) {
	blob := &memBlob{}
	b.mu.Lock()
	b.m[id] = blob
	b.mu.Unlock()
	return blob, nil
}

func (b *memBackend) get(id string) (*memBlob, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	blob, ok := b.m[id]
	if !ok {
		return nil, fmt.Errorf("blob %s: %w", id, os.ErrNotExist)
	}
	return blob, nil
}

func (b *memBackend) extend(id string, size int64) (io.WriteCloser, error) {
	blob, err := b.get(id)
	if err != nil {
		return nil, err
	}
	blob.mu.Lock()
	defer blob.mu.Unlock()
	blob.buf.Truncate(int(size))
	return blob, nil
}

func (b *memBackend) open(id string, size int64) (BlobReader, error) {
	blob, err := b.get(id)
	if err != nil {
		return nil, err
	}
	blob.mu.Lock()
	defer blob.mu.Unlock()
	return memReader{bytes.NewReader(blob.buf.Bytes()[:size])}, nil
}

func (b *memBackend) remove(id string) {
	b.mu.Lock()
	delete(b.m, id)
	b.mu.Unlock()
}

type diskBackend struct{ dir string }

func (b diskBackend) create(id string) (io.WriteCloser, error) {
	return os.OpenFile(filepath.Join(b.dir, id), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
}

func (b diskBackend) extend(id string, size int64) (io.WriteCloser, error) {
	f, err := os.OpenFile(filepath.Join(b.dir, id), os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if err = f.Truncate(size); err == nil {
		_, err = f.Seek(size, io.SeekStart)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (b diskBackend) open(id string, size int64) (BlobReader, error) {
	f, err := os.Open(filepath.Join(b.dir, id))
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err == nil && st.Size() > size { // being appended to
		return struct {
			*io.SectionReader
			io.Closer
		}{io.NewSectionReader(f, 0, size), f}, nil
	}
	return f, nil
}

func (b diskBackend) remove(id string) { _ = os.Remove(filepath.Join(b.dir, id)) }

// Blob is finished content that is not yet, or already, owned by an object.
type Blob struct {
	ID     string
	Size   int64
	CRC32C uint32
	MD5    []byte
}

// BlobWriter streams new content while hashing it.
type BlobWriter struct {
	s    *Store
	id   string
	w    io.WriteCloser
	md5  hash.Hash // nil for appendable objects, which have no MD5
	crc  uint32
	size int64
}

// NewBlob starts writing content. Call Finish or Abort.
func (s *Store) NewBlob() (*BlobWriter, error) {
	id := RandomHex(16)
	w, err := s.blobs.create(id)
	if err != nil {
		return nil, err
	}
	return &BlobWriter{s: s, id: id, w: w, md5: md5.New()}, nil
}

func (w *BlobWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if w.md5 != nil {
		w.md5.Write(p[:n])
	}
	w.crc = crc32.Update(w.crc, castagnoli, p[:n])
	w.size += int64(n)
	return n, err
}

// Size is the number of bytes written so far.
func (w *BlobWriter) Size() int64 { return w.size }

// CRC32C is the checksum of the bytes written so far.
func (w *BlobWriter) CRC32C() uint32 { return w.crc }

// Snapshot describes the content so far, for appendable objects.
func (w *BlobWriter) Snapshot() *Blob { return &Blob{ID: w.id, Size: w.size, CRC32C: w.crc} }

// Close stops writing to an appendable object.
func (w *BlobWriter) Close() { _ = w.w.Close() }

// AppendBlob continues the content of an unfinalized object.
func (s *Store) AppendBlob(o *Object) (*BlobWriter, error) {
	w, err := s.blobs.extend(o.BlobID, o.Size)
	if err != nil {
		return nil, err
	}
	return &BlobWriter{s: s, id: o.BlobID, w: w, crc: o.CRC32C, size: o.Size}, nil
}

// Finish closes the blob. The caller owns it until it is committed to an
// object or discarded.
func (w *BlobWriter) Finish() (*Blob, error) {
	if err := w.w.Close(); err != nil {
		w.s.blobs.remove(w.id)
		return nil, err
	}
	return &Blob{ID: w.id, Size: w.size, CRC32C: w.crc, MD5: w.md5.Sum(nil)}, nil
}

// Abort drops partially written content.
func (w *BlobWriter) Abort() {
	_ = w.w.Close()
	w.s.blobs.remove(w.id)
}

// Discard drops a finished blob that never became an object.
func (s *Store) Discard(b *Blob) { s.blobs.remove(b.ID) }

// OpenBlob opens finished content.
func (s *Store) OpenBlob(b *Blob) (BlobReader, error) { return s.blobs.open(b.ID, b.Size) }

// RandomHex returns n random bytes, hex encoded.
func RandomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
