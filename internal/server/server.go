// Package server implements the JSON, XML and gRPC APIs of Cloud Storage.
package server

import (
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// Options configure a Server.
type Options struct {
	ExternalURL       string        // base URL in returned links; empty uses the request's Host
	Domain            string        // enables bucket.<Domain> virtual hosting
	DefaultSoftDelete time.Duration // soft delete policy of new buckets
}

// Server is an http.Handler emulating Cloud Storage. gRPC is served on the same port.
type Server struct {
	opts Options
	st   *store.Store
	doc  *discovery.Doc

	mu       sync.Mutex
	sessions map[string]*session
	mpus     map[string]*mpu
	rewrites map[string]*rewrite
	faults   []*fault

	appenders map[string]*appender // by blob ID
	grpc      http.Handler
}

// New creates a server on top of a store.
func New(st *store.Store, o Options) (*Server, error) {
	doc, err := discovery.Load()
	if err != nil {
		return nil, err
	}
	o.ExternalURL = strings.TrimSuffix(o.ExternalURL, "/")
	s := &Server{opts: o, st: st, doc: doc}
	s.clear()
	s.grpc = s.newGRPC()
	return s, nil
}

func (s *Server) clear() {
	s.sessions, s.mpus, s.rewrites = map[string]*session{}, map[string]*mpu{}, map[string]*rewrite{}
	s.faults, s.appenders = nil, map[string]*appender{}
}

// Maintain purges expired data; call it periodically.
func (s *Server) Maintain() {
	s.st.Purge()
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.st.Now().Add(-7 * 24 * time.Hour)
	for id, x := range s.sessions {
		if x.created.Before(cutoff) {
			delete(s.sessions, id)
			go x.abort()
		}
	}
	for id, m := range s.mpus {
		if m.created.Before(cutoff) {
			delete(s.mpus, id)
			go s.discardMPU(m)
		}
	}
	for id, x := range s.rewrites {
		if x.created.Before(cutoff) {
			delete(s.rewrites, id)
		}
	}
}

const (
	noCache      = "no-cache, no-store, max-age=0, must-revalidate"
	privateCache = "private, max-age=0, must-revalidate, no-transform"
)

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if isGRPC(r) {
		s.serveGRPC(w, r)
		return
	}
	h := w.Header()
	// Go drops query parameters with a raw semicolon, which V2 signed URLs contain.
	r.URL.RawQuery = strings.ReplaceAll(r.URL.RawQuery, ";", "%3B")
	h.Set("X-GUploader-UploadID", store.RandomHex(24))
	if t := r.Header.Get("X-Goog-Gcs-Idempotency-Token"); t != "" {
		h.Set("X-Goog-Gcs-Idempotency-Token", t)
	}
	path := "/" + strings.TrimLeft(r.URL.EscapedPath(), "/")
	if strings.HasPrefix(path, "/_emulator/") {
		s.admin(w, r, path)
		return
	}
	if f := s.takeFault(r.Method, r.URL.RequestURI()); f != nil {
		if f.Status != 0 {
			(&call{Server: s, w: w, r: r}).finish(nil, &store.Error{Code: f.Status, Reason: "injectedFault", Message: "Fault injected by a test."})
			return
		}
		w = &truncatedWriter{w, f.Truncate}
	}
	if bucket := s.virtualHost(r.Host); bucket != "" {
		s.serveXML(w, r, bucket, strings.TrimPrefix(path, "/"))
		return
	}
	for _, p := range []string{"/resumable/upload/storage/v1/", "/upload/storage/v1/", "/upload/b/"} {
		if rest, ok := strings.CutPrefix(path, p); ok {
			if p == "/upload/b/" {
				rest = "b/" + rest
			}
			s.serveJSON(w, r, rest, modeUpload)
			return
		}
	}
	if rest, ok := strings.CutPrefix(path, "/download/storage/v1/"); ok {
		s.serveJSON(w, r, rest, modeDownload)
		return
	}
	if rest, ok := strings.CutPrefix(path, "/storage/v1/"); ok {
		s.serveJSON(w, r, rest, modePlain)
		return
	}
	if path == "/batch/storage/v1" || path == "/batch" {
		s.serveBatch(w, r)
		return
	}
	// The Node.js client drops the service path when STORAGE_EMULATOR_HOST is
	// set. "b" is too short to be a bucket name, so this is unambiguous.
	if path == "/b" || strings.HasPrefix(path, "/b/") || isProjectPath(path) {
		s.serveJSON(w, r, path[1:], modePlain)
		return
	}
	bucket, object, _ := strings.Cut(path[1:], "/")
	bucket, _ = url.PathUnescape(bucket)
	s.serveXML(w, r, bucket, object)
}

func isProjectPath(path string) bool {
	p := strings.Split(path, "/")
	return len(p) >= 4 && p[1] == "projects" && (p[3] == "hmacKeys" || p[3] == "serviceAccount")
}

func (s *Server) virtualHost(host string) string {
	if i := strings.LastIndex(host, ":"); i >= 0 {
		host = host[:i]
	}
	for _, d := range []string{"storage.googleapis.com", s.opts.Domain} {
		if d != "" {
			if b, ok := strings.CutSuffix(host, "."+d); ok {
				return b
			}
		}
	}
	return ""
}

func (s *Server) baseURL(r *http.Request) string {
	if s.opts.ExternalURL != "" {
		return s.opts.ExternalURL
	}
	scheme := "http"
	if p := r.Header.Get("X-Forwarded-Proto"); p == "http" || p == "https" {
		scheme = p
	} else if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

// admin serves emulator-specific endpoints. "_emulator" is not a valid bucket
// name, so it cannot shadow user data.
func (s *Server) admin(w http.ResponseWriter, r *http.Request, path string) {
	switch {
	case path == "/_emulator/health" && r.Method == http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"status":"ok","apiRevision":"`+s.doc.Revision+"\"}\n")
	case path == "/_emulator/token" && r.Method == http.MethodPost:
		// Lets clients that insist on real-looking credentials "log in".
		writeJSON(w, http.StatusOK, map[string]any{"access_token": "emulator", "token_type": "Bearer", "expires_in": 3600})
	case path == "/_emulator/faults" && r.Method == http.MethodPost:
		if err := s.addFault(r.Body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case path == "/_emulator/reset" && r.Method == http.MethodPost:
		s.mu.Lock()
		sessions, mpus := s.sessions, s.mpus
		s.clear()
		s.mu.Unlock()
		for _, x := range sessions {
			x.abort()
		}
		for _, m := range mpus {
			s.discardMPU(m)
		}
		s.st.Reset()
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "Not Found", http.StatusNotFound)
	}
}

// ---- JSON API ----

type mode int

const (
	modePlain mode = iota
	modeUpload
	modeDownload
)

// call is one JSON API request.
type call struct {
	*Server
	w    http.ResponseWriter
	r    *http.Request
	m    *discovery.Method
	v    map[string]string // path parameters
	q    url.Values
	mode mode

	clear     [][]string // fields a gRPC update replaces instead of merging
	overwrite bool       // a gRPC rewrite has a resource for the destination
	etag      string     // a gRPC update requires this one; HTTP writes ignore If-Match
}

// written is returned by handlers that produced the whole response themselves.
var written = &struct{ _ int }{}

func (s *Server) serveJSON(w http.ResponseWriter, r *http.Request, path string, md mode) {
	h := w.Header()
	h.Add("Vary", "Origin")
	h.Add("Vary", "X-Origin")
	if o := r.Header.Get("Origin"); o != "" {
		h.Set("Access-Control-Allow-Origin", o)
		h.Set("Access-Control-Allow-Credentials", "true")
		if r.Method == http.MethodOptions {
			if v := r.Header.Get("Access-Control-Request-Headers"); v != "" {
				h.Set("Access-Control-Allow-Headers", v)
			}
			h.Set("Access-Control-Allow-Methods", "DELETE,GET,HEAD,PATCH,POST,PUT")
			h.Set("Access-Control-Max-Age", "3600")
			return
		}
		h.Set("Access-Control-Expose-Headers", "Cache-Control, Content-Length, Content-Range, Content-Type, Date, ETag, Expires, Location, Range, Server, Transfer-Encoding, Vary, X-GUploader-UploadID, X-Goog-Generation, X-Goog-Hash, X-Goog-Metageneration, X-Goog-Stored-Content-Encoding, X-Goog-Stored-Content-Length")
	}
	c := &call{Server: s, w: w, r: r, q: r.URL.Query(), mode: md}
	if md == modeUpload && c.q.Get("upload_id") != "" {
		c.finish(c.resumableChunk())
		return
	}
	method := r.Method
	if o := r.Header.Get("X-HTTP-Method-Override"); o != "" && method == http.MethodPost {
		method = strings.ToUpper(o)
	}
	if method == http.MethodHead {
		method = http.MethodGet
	}
	m, vars, known := s.doc.Match(method, path)
	if m == nil {
		h.Set("Cache-Control", noCache)
		if known {
			c.finish(nil, &store.Error{Code: 405, Reason: "methodNotAllowed", Message: "Method Not Allowed"})
			return
		}
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}
	c.m, c.v = m, vars
	// The Java client compresses JSON bodies. For simple uploads the header
	// describes the object instead, so those stay untouched.
	if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") && c.q.Get("uploadType") != "media" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			c.finish(nil, store.Invalid("The request body is not valid gzip data."))
			return
		}
		r.Body = io.NopCloser(zr)
	}
	if err := m.CheckQuery(c.q); err != nil {
		c.finish(nil, err)
		return
	}
	if md == modeUpload && m.ID != "storage.objects.insert" {
		c.finish(nil, &store.Error{Code: 400, Reason: "notUpload", Message: "Uploads must be sent to the objects collection."})
		return
	}
	if err := s.checkFields(m, c.q.Get("fields")); err != nil {
		c.finish(nil, err)
		return
	}
	fn := handlers[m.ID]
	if fn == nil {
		c.finish(nil, &store.Error{Code: 501, Reason: "notImplemented", Message: m.ID + " is not implemented by this emulator."})
		return
	}
	c.finish(fn(c))
}

func asError(err error) *store.Error {
	var e *store.Error
	if errors.As(err, &e) {
		return e
	}
	var p *discovery.ParamError
	if errors.As(err, &p) {
		return &store.Error{Code: 400, Reason: p.Reason, XMLCode: "InvalidArgument", Message: p.Message, LocationType: "parameter", Location: p.Name}
	}
	var tooBig *http.MaxBytesError
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &tooBig) {
		return store.Invalid("The request body could not be read: %v", err)
	}
	slog.Error("internal error", "err", err)
	return &store.Error{Code: 500, Reason: "internalError", XMLCode: "InternalError", Message: err.Error()}
}

func (c *call) finish(res any, err error) {
	h := c.w.Header()
	if err != nil {
		e := asError(err)
		if e.Code == http.StatusNotModified {
			h.Set("Cache-Control", privateCache)
			c.w.WriteHeader(e.Code)
			return
		}
		h.Set("Cache-Control", noCache)
		if c.isMedia() {
			h.Set("Content-Type", "text/html; charset=UTF-8")
			c.w.WriteHeader(e.Code)
			io.WriteString(c.w, e.Message)
			return
		}
		item := map[string]any{"message": e.Message, "domain": "global", "reason": e.Reason}
		if e.Location != "" {
			item["locationType"], item["location"] = e.LocationType, e.Location
		}
		writeJSON(c.w, e.Code, map[string]any{"error": map[string]any{"code": e.Code, "message": e.Message, "errors": []any{item}}})
		return
	}
	if res == written {
		return
	}
	h.Set("Cache-Control", privateCache)
	if res == nil {
		c.w.WriteHeader(http.StatusNoContent)
		return
	}
	m := res.(map[string]any)
	if etag, ok := m["etag"].(string); ok {
		h.Set("ETag", etag)
	}
	if f := c.q.Get("fields"); f != "" {
		mask, _ := parseFields(f)
		m, _ = mask.apply(m).(map[string]any)
		if m == nil {
			m = map[string]any{}
		}
	}
	writeJSON(c.w, http.StatusOK, m)
}

func (c *call) isMedia() bool {
	return c.m != nil && c.m.ID == "storage.objects.get" && (c.mode == modeDownload || c.q.Get("alt") == "media")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		slog.Error("encode response", "err", err)
	}
	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	w.Header().Set("Content-Length", strconv.Itoa(b.Len()))
	w.WriteHeader(code)
	io.WriteString(w, b.String())
}

const maxJSONBody = 16 << 20

// decodeJSON parses a request body against a discovery schema.
func (s *Server) decodeJSON(r io.Reader, schema string) (map[string]any, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxJSONBody))
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, &store.Error{Code: 400, Reason: "parseError", Message: "Parse Error"}
	}
	if m == nil {
		m = map[string]any{}
	}
	out, err := s.doc.Normalize(schema, m)
	if err != nil {
		return nil, store.Invalid("%s", err)
	}
	return out, nil
}

func (c *call) body() (map[string]any, error) { return c.decodeJSON(c.r.Body, c.m.Request.Ref) }

func (c *call) int64p(name string) *int64 {
	v := c.q.Get(name)
	if v == "" {
		return nil
	}
	n, _ := strconv.ParseInt(v, 10, 64)
	return &n
}

func (c *call) int64(name string) int64 {
	if p := c.int64p(name); p != nil {
		return *p
	}
	return 0
}

// checkETag applies If-Match and If-None-Match to a read. The JSON API compares
// etags verbatim, without the quotes HTTP asks for.
func (c *call) checkETag(etag string) error {
	if v := c.r.Header.Get("If-Match"); v != "" && v != "*" && v != etag {
		return store.PreconditionFailed()
	}
	if v := c.r.Header.Get("If-None-Match"); v != "" && (v == "*" || v == etag) {
		return store.NotModified
	}
	return nil
}

func (c *call) checkUpdate(etag string) error {
	if c.etag != "" && c.etag != etag {
		return store.PreconditionFailed()
	}
	return nil
}

func (c *call) flag(name string) bool { return c.q.Get(name) == "true" }

// conds reads preconditions; prefix is "if" or "ifSource".
func (c *call) conds(prefix string) store.Conds {
	return store.Conds{
		GenMatch: c.int64p(prefix + "GenerationMatch"), GenNotMatch: c.int64p(prefix + "GenerationNotMatch"),
		MetaMatch: c.int64p(prefix + "MetagenerationMatch"), MetaNotMatch: c.int64p(prefix + "MetagenerationNotMatch"),
	}
}

func (c *call) fullProjection() bool { return strings.EqualFold(c.q.Get("projection"), "full") }

// pageSize reads maxResults or pageSize.
func (c *call) pageSize() int {
	for _, n := range []string{"maxResults", "pageSize"} {
		if v, err := strconv.Atoi(c.q.Get(n)); err == nil && v > 0 {
			return min(v, 1000)
		}
	}
	return 1000
}

// Page tokens are protobuf messages with the last name and, for versioned
// listings, its generation.
func encodeToken(name string, gen int64) string {
	b := appendUvarint([]byte{0x0a}, uint64(len(name)))
	b = append(b, name...)
	if gen != 0 {
		b = appendUvarint(append(b, 0x10), uint64(gen))
	}
	return base64.StdEncoding.EncodeToString(b)
}

func decodeToken(tok string) (name string, gen int64, err error) {
	if tok == "" {
		return "", 0, nil
	}
	bad := store.Invalid("Next page token not valid: %s", tok)
	b, err := base64.StdEncoding.DecodeString(tok)
	if err != nil || len(b) < 2 || b[0] != 0x0a {
		return "", 0, bad
	}
	n, l := uvarint(b[1:])
	if l <= 0 || n > uint64(len(b)-1-l) {
		return "", 0, bad
	}
	b = b[1+l:]
	name, b = string(b[:n]), b[n:]
	if len(b) > 0 {
		g, l := uvarint(b[1:])
		if b[0] != 0x10 || l <= 0 {
			return "", 0, bad
		}
		gen = int64(g)
	}
	return name, gen, nil
}

// page cuts one page out of a fully materialized, name-sorted list.
func page[T any](c *call, all []T, name func(T) string, render func(T) map[string]any) (items []any, next string, err error) {
	after, _, err := decodeToken(c.q.Get("pageToken"))
	if err != nil {
		return nil, "", err
	}
	size := c.pageSize()
	last := ""
	for _, x := range all {
		if after != "" && name(x) <= after {
			continue
		}
		if len(items) == size {
			return items, encodeToken(last, 0), nil
		}
		items = append(items, render(x))
		last = name(x)
	}
	return items, "", nil
}

func listResponse(kind string, items []any, next string) map[string]any {
	m := map[string]any{"kind": kind}
	if len(items) > 0 {
		m["items"] = items
	}
	if next != "" {
		m["nextPageToken"] = next
	}
	return m
}
