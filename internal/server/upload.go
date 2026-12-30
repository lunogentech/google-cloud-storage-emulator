package server

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// encryptionKey validates customer-supplied encryption headers and returns the
// key hash. Content is not actually encrypted; the emulator only enforces that
// the same key is presented again.
func encryptionKey(h http.Header, prefix string) (string, error) {
	alg, key, sha := h.Get(prefix+"Encryption-Algorithm"), h.Get(prefix+"Encryption-Key"), h.Get(prefix+"Encryption-Key-Sha256")
	if alg == "" && key == "" && sha == "" {
		return "", nil
	}
	bad := func(reason, msg string) (string, error) {
		return "", &store.Error{Code: 400, Reason: reason, XMLCode: "InvalidArgument", Message: msg}
	}
	if alg != "AES256" {
		return bad("customerEncryptionAlgorithmIsInvalid", "Missing an encryption algorithm, or the provided algorithm is not \"AES256\".")
	}
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(raw) != 32 {
		return bad("customerEncryptionKeyFormatIsInvalid", "Missing an encryption key, or it is not base64 encoded, or it does not meet the required length of the encryption algorithm.")
	}
	sum := sha256.Sum256(raw)
	if want := base64.StdEncoding.EncodeToString(sum[:]); sha != want {
		return bad("customerEncryptionKeySha256IsInvalid", "Missing a SHA256 hash of the encryption key, or it is not base64 encoded, or it does not match the encryption key.")
	}
	return sha, nil
}

// checksums collects the hashes a client expects. Empty means unchecked.
type checksums struct{ crc32c, md5 string }

func (c *checksums) addHeader(h http.Header) {
	for _, line := range h.Values("X-Goog-Hash") {
		for _, p := range strings.Split(line, ",") {
			k, v, _ := strings.Cut(strings.TrimSpace(p), "=")
			switch strings.ToLower(k) {
			case "crc32c":
				c.crc32c = v
			case "md5":
				c.md5 = v
			}
		}
	}
	if v := h.Get("Content-MD5"); v != "" {
		c.md5 = v
	}
}

func (c checksums) verify(b *store.Blob) error {
	fail := func(name, got, want string) error {
		e := store.Invalid("Provided %s \"%s\" doesn't match calculated %s \"%s\".", name, got, name, want)
		e.XMLCode = "BadDigest"
		return e
	}
	if want := crcString(b.CRC32C); c.crc32c != "" && c.crc32c != want {
		return fail("CRC32C", c.crc32c, want)
	}
	if want := base64.StdEncoding.EncodeToString(b.MD5); c.md5 != "" && c.md5 != want {
		return fail("MD5 hash", c.md5, want)
	}
	return nil
}

// receive streams a body to a blob and verifies its checksums.
func (s *Server) receive(r io.Reader, sums checksums) (*store.Blob, error) {
	w, err := s.st.NewBlob()
	if err != nil {
		return nil, err
	}
	if _, err := io.Copy(w, r); err != nil {
		w.Abort()
		return nil, err
	}
	b, err := w.Finish()
	if err != nil {
		return nil, err
	}
	if err := sums.verify(b); err != nil {
		s.st.Discard(b)
		return nil, err
	}
	return b, nil
}

// newObject builds the object description from the request and its metadata.
func (c *call) newObject(meta map[string]any, contentType string) (store.Put, checksums, error) {
	a := store.Attrs(meta)
	sums := checksums{crc32c: a.Str("crc32c"), md5: a.Str("md5Hash")}
	attrs := writableAttrs(meta, "storageClass")
	if attrs.Str("contentType") == "" && contentType != "" {
		attrs["contentType"] = contentType
	}
	if v := c.q.Get("contentEncoding"); v != "" {
		attrs["contentEncoding"] = v
	}
	c.stampContexts(attrs, nil)
	name := c.q.Get("name")
	if name == "" {
		name = a.Str("name")
	}
	p := store.Put{Bucket: c.v["bucket"], Name: name, Attrs: attrs, KMSKey: c.q.Get("kmsKeyName"), PredefinedACL: c.q.Get("predefinedAcl"), Conds: c.conds("if")}
	if p.KMSKey == "" {
		p.KMSKey = a.Str("kmsKeyName")
	}
	var err error
	if p.KeySHA256, err = encryptionKey(c.r.Header, "X-Goog-"); err != nil {
		return p, sums, err
	}
	b, err := c.st.GetBucket(p.Bucket, store.Conds{})
	if err != nil {
		return p, sums, err
	}
	if err := c.checkRetention(b, attrs, nil); err != nil {
		return p, sums, err
	}
	return p, sums, c.st.CheckPut(p)
}

func (c *call) commit(p store.Put, full bool) (any, error) {
	o, err := c.st.PutObject(p)
	if err != nil {
		return nil, err
	}
	return c.object(o, full)
}

func insertObject(c *call) (any, error) {
	if c.mode != modeUpload {
		return nil, &store.Error{Code: 400, Reason: "wrongUrlForUpload", Message: "Upload requests must be uploaded to an URL starting with /upload/..."}
	}
	switch t := c.q.Get("uploadType"); t {
	case "media":
		p, sums, err := c.newObject(nil, c.r.Header.Get("Content-Type"))
		if err != nil {
			return nil, err
		}
		sums.addHeader(c.r.Header)
		if p.Blob, err = c.receive(c.r.Body, sums); err != nil {
			return nil, err
		}
		return c.commit(p, c.fullProjection())
	case "multipart":
		return c.multipartUpload()
	case "resumable":
		return c.startResumable()
	default:
		return nil, store.Invalid("Invalid upload type: '%s'", t)
	}
}

func (c *call) multipartUpload() (any, error) {
	mt, params, err := mime.ParseMediaType(c.r.Header.Get("Content-Type"))
	boundary := strings.Trim(params["boundary"], "'")
	if err != nil || !strings.HasPrefix(mt, "multipart/") || boundary == "" {
		return nil, store.Invalid("Multipart upload requires a multipart/related Content-Type with a boundary.")
	}
	mr := multipart.NewReader(c.r.Body, boundary)
	part, err := mr.NextRawPart()
	if err != nil {
		return nil, store.Invalid("Missing metadata part in multipart upload.")
	}
	meta, err := c.decodeJSON(part, "Object")
	if err != nil {
		return nil, err
	}
	media, err := mr.NextRawPart()
	if err != nil {
		return nil, store.Invalid("Missing media part in multipart upload.")
	}
	p, sums, err := c.newObject(meta, media.Header.Get("Content-Type"))
	if err != nil {
		return nil, err
	}
	if p.Blob, err = c.receive(media, sums); err != nil {
		return nil, err
	}
	var header checksums
	header.addHeader(c.r.Header)
	if err := header.verify(p.Blob); err != nil {
		c.st.Discard(p.Blob)
		return nil, err
	}
	return c.commit(p, c.fullProjection() || meta["acl"] != nil && c.q.Get("projection") == "")
}

// ---- resumable uploads ----

// quantum is the granularity at which Cloud Storage persists upload data.
const quantum = 256 << 10

// session is a resumable upload.
type session struct {
	created time.Time
	put     store.Put
	sums    checksums
	full    bool
	xml     bool
	total   int64 // -1 while unknown

	mu        sync.Mutex
	w         *store.BlobWriter
	cancelled bool
	done      *store.Object
	err       error
}

func (x *session) abort() {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.done == nil && x.err == nil && !x.cancelled {
		x.w.Abort()
		x.cancelled = true
	}
}

func (s *Server) newSession(p store.Put, sums checksums, total int64) (string, *session, error) {
	w, err := s.st.NewBlob()
	if err != nil {
		return "", nil, err
	}
	id := store.RandomHex(32)
	x := &session{created: s.st.Now(), put: p, sums: sums, w: w, total: total}
	s.mu.Lock()
	s.sessions[id] = x
	s.mu.Unlock()
	return id, x, nil
}

func (s *Server) session(id string) (*session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if x := s.sessions[id]; x != nil {
		return x, nil
	}
	e := store.NotFound("No such upload session: %s", id)
	e.XMLCode = "NoSuchUpload"
	return nil, e
}

func (c *call) startResumable() (any, error) {
	meta, err := c.decodeJSON(c.r.Body, "Object")
	if err != nil {
		return nil, err
	}
	p, sums, err := c.newObject(meta, c.r.Header.Get("X-Upload-Content-Type"))
	if err != nil {
		return nil, err
	}
	total := int64(-1)
	if v := c.r.Header.Get("X-Upload-Content-Length"); v != "" {
		if total, err = strconv.ParseInt(v, 10, 64); err != nil || total < 0 {
			return nil, store.Invalid("Invalid X-Upload-Content-Length: %s", v)
		}
		if total == 0 { // the PHP stream wrapper declares its still empty buffer
			total = -1
		}
	}
	id, x, err := c.newSession(p, sums, total)
	if err != nil {
		return nil, err
	}
	x.full = c.fullProjection()
	h := c.w.Header()
	h.Set("Location", c.baseURL(c.r)+"/upload/storage/v1/b/"+escape(p.Bucket)+"/o?uploadType=resumable&name="+escape(p.Name)+"&upload_id="+id)
	h.Set("X-GUploader-UploadID", id)
	h.Set("Cache-Control", noCache)
	h.Set("Content-Length", "0")
	c.w.WriteHeader(http.StatusOK)
	return written, nil
}

func (c *call) resumableChunk() (any, error) {
	x, err := c.session(c.q.Get("upload_id"))
	if err != nil {
		return nil, err
	}
	o, err := c.feed(x, c.w, c.r)
	if err != nil {
		return nil, err
	}
	if o == nil {
		return written, nil
	}
	return c.object(o, x.full)
}

var contentRangeRE = regexp.MustCompile(`^bytes (?:(\d+)-(\d+|\*)|\*)/(\d+|\*)$`)

// feed handles one request of a resumable session. It returns the finished
// object, or nil after writing a 308 response.
func (s *Server) feed(x *session, w http.ResponseWriter, r *http.Request) (*store.Object, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	w.Header().Set("X-GUploader-UploadID", r.URL.Query().Get("upload_id"))
	cancelled := &store.Error{Code: 499, Reason: "clientClosedRequest", XMLCode: "ClientClosedRequest", Message: "The upload session was cancelled."}
	if r.Method == http.MethodDelete {
		if x.done == nil && x.err == nil && !x.cancelled {
			x.w.Abort()
			x.cancelled = true
		}
		return nil, cancelled
	}
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		return nil, &store.Error{Code: 405, Reason: "methodNotAllowed", XMLCode: "MethodNotAllowed", Message: "Method Not Allowed"}
	}
	switch {
	case x.cancelled:
		return nil, cancelled
	case x.err != nil:
		return nil, x.err
	case x.done != nil:
		io.Copy(io.Discard, r.Body)
		return x.done, nil
	}

	// Work out where the body belongs and whether it completes the upload.
	first, end, final := x.w.Size(), int64(-1), true // end is exclusive, -1 when open
	if v := r.Header.Get("Content-Range"); v != "" {
		m := contentRangeRE.FindStringSubmatch(v)
		if m == nil {
			return nil, store.Invalid("Failed to parse Content-Range header.")
		}
		if m[3] != "*" {
			t, _ := strconv.ParseInt(m[3], 10, 64)
			if x.total >= 0 && t != x.total {
				return nil, store.Invalid("Invalid request. The total size %d does not match the declared size %d.", t, x.total)
			}
			x.total = t
		}
		if m[1] == "" { // status query, or completion of data already received
			if x.total < 0 || x.w.Size() != x.total {
				return nil, s.incomplete(x, w, r)
			}
			return s.completeHTTP(x, r)
		}
		first, _ = strconv.ParseInt(m[1], 10, 64)
		if m[2] != "*" {
			last, _ := strconv.ParseInt(m[2], 10, 64)
			end = last + 1
			final = m[3] != "*" && end == x.total
			if last < first || x.total >= 0 && end > x.total {
				return nil, store.Invalid("Invalid Content-Range: %s", v)
			}
		}
	}
	if first > x.w.Size() {
		return nil, store.Invalid("Invalid request.  According to the Content-Range header, the upload offset is %d byte(s), which exceeds already uploaded size of %d byte(s).", first, x.w.Size())
	}
	if !final && end-first < quantum {
		return nil, store.Invalid("Invalid request.  The number of bytes uploaded is required to be equal or greater than %d, except for the final request (it's recommended to be the exact multiple of %d).  The received request contained %d bytes, which does not meet this requirement.", quantum, quantum, end-first)
	}
	// Skip bytes a retry sends again.
	if _, err := io.CopyN(io.Discard, r.Body, x.w.Size()-first); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, s.incomplete(x, w, r)
		}
		return nil, err
	}
	complete, err := x.consume(r.Body, final)
	if err != nil {
		return nil, err
	}
	if !complete || x.total >= 0 && x.w.Size() < x.total {
		return nil, s.incomplete(x, w, r)
	}
	return s.completeHTTP(x, r)
}

// consume appends the body. Like Cloud Storage it persists whole quanta only,
// unless the body ends the object. Data of a broken request beyond the last
// quantum is dropped, so the client can resume from the reported offset.
func (x *session) consume(body io.Reader, final bool) (complete bool, err error) {
	buf := make([]byte, quantum)
	for {
		n, err := io.ReadFull(body, buf[:quantum-x.w.Size()%quantum])
		switch {
		case err == nil:
			if x.total >= 0 && x.w.Size()+int64(n) > x.total {
				return false, store.Invalid("The request body exceeds the declared upload size.")
			}
			if _, err := x.w.Write(buf[:n]); err != nil {
				return false, err
			}
		case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
			// net/http reports a truncated body as ErrUnexpectedEOF too, so
			// probe the reader: a clean end keeps returning io.EOF.
			if _, probe := body.Read(buf[n:min(n+1, quantum)]); n < quantum && probe != io.EOF {
				return false, fmt.Errorf("upload interrupted: %w", io.ErrUnexpectedEOF)
			}
			size := x.w.Size() + int64(n)
			if !final || x.total >= 0 && size < x.total {
				return false, nil
			}
			if x.total >= 0 && size > x.total {
				return false, store.Invalid("The request body exceeds the declared upload size.")
			}
			_, err := x.w.Write(buf[:n])
			return true, err
		default:
			return false, err
		}
	}
}

func (s *Server) incomplete(x *session, w http.ResponseWriter, r *http.Request) error {
	if n := x.w.Size(); n > 0 {
		w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", n-1))
	}
	w.Header().Set("Cache-Control", noCache)
	w.Header().Set("Content-Length", "0")
	// Clients whose HTTP stack treats 308 as a redirect (Go) opt out of it.
	if strings.EqualFold(r.Header.Get("X-GUploader-No-308"), "yes") {
		w.Header().Set("X-Http-Status-Code-Override", "308")
		w.WriteHeader(http.StatusOK)
		return nil
	}
	w.WriteHeader(http.StatusPermanentRedirect)
	return nil
}

func (s *Server) completeHTTP(x *session, r *http.Request) (*store.Object, error) {
	var last checksums
	last.addHeader(r.Header)
	return s.complete(x, last)
}

// complete stores the object. The hashes declared at the start and at the end
// must both hold.
func (s *Server) complete(x *session, last checksums) (*store.Object, error) {
	b, err := x.w.Finish()
	if err != nil {
		x.err = err
		return nil, err
	}
	if err := cmp.Or(x.sums.verify(b), last.verify(b)); err != nil {
		s.st.Discard(b)
		x.err = err
		return nil, err
	}
	x.put.Blob = b
	if x.done, x.err = s.st.PutObject(x.put); x.err != nil {
		return nil, x.err
	}
	return x.done, nil
}

// readAllLimited reads a small request body.
func readAllLimited(r io.Reader) ([]byte, error) {
	var b bytes.Buffer
	_, err := io.Copy(&b, io.LimitReader(r, maxJSONBody))
	return b.Bytes(), err
}
