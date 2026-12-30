package server

import (
	"errors"
	"io"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// EnsureBucket creates a bucket with default settings unless it exists.
func (s *Server) EnsureBucket(name string) error {
	_, err := s.createBucket("", name, store.Attrs{}, "", "")
	var e *store.Error
	if errors.As(err, &e) && e.Code == 409 {
		return nil
	}
	return err
}

// SeedObject creates an object unless it already exists.
func (s *Server) SeedObject(bucket, name, contentType string, r io.Reader) error {
	if _, err := s.st.GetObject(bucket, name, 0, store.Conds{}); err == nil {
		return nil
	}
	b, err := s.receive(r, checksums{})
	if err != nil {
		return err
	}
	attrs := store.Attrs{}
	if contentType != "" {
		attrs["contentType"] = contentType
	}
	_, err = s.st.PutObject(store.Put{Bucket: bucket, Name: name, Attrs: attrs, Blob: b})
	return err
}
