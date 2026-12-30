package server

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// fault makes matching requests fail, for testing retry behaviour.
type fault struct {
	Method   string `json:"method"`   // empty matches all
	Path     string `json:"path"`     // substring of the escaped path and query, for gRPC see serveGRPC
	Status   int    `json:"status"`   // respond with this error, or
	Truncate int64  `json:"truncate"` // drop the connection after this many body bytes
	Times    int    `json:"times"`    // default 1
}

func (s *Server) addFault(r io.Reader) error {
	var f fault
	if err := json.NewDecoder(r).Decode(&f); err != nil {
		return err
	}
	if (f.Status >= 400) == (f.Truncate > 0) {
		return store.Invalid("a fault needs either a status of 400 or higher, or truncate")
	}
	f.Times = max(1, f.Times)
	s.mu.Lock()
	s.faults = append(s.faults, &f)
	s.mu.Unlock()
	return nil
}

func (s *Server) takeFault(method, target string) *fault {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, f := range s.faults {
		if (f.Method == "" || f.Method == method) && strings.Contains(target, f.Path) {
			hit := *f
			if f.Times--; f.Times == 0 {
				s.faults = slices.Delete(s.faults, i, i+1)
			}
			return &hit
		}
	}
	return nil
}

// truncatedWriter aborts the connection once its budget is used up.
type truncatedWriter struct {
	http.ResponseWriter
	left int64
}

// Flush is needed for gRPC streams.
func (w *truncatedWriter) Flush() { _ = http.NewResponseController(w.ResponseWriter).Flush() }

func (w *truncatedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) < w.left {
		w.left -= int64(len(p))
		return w.ResponseWriter.Write(p)
	}
	_, _ = w.ResponseWriter.Write(p[:w.left])
	w.Flush()
	panic(http.ErrAbortHandler)
}
