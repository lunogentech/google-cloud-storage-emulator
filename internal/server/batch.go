package server

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

const maxBatch = 100

// recorder captures the response of a sub-request.
type recorder struct {
	h    http.Header
	code int
	body bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.h }
func (r *recorder) WriteHeader(c int) {
	if r.code == 0 {
		r.code = c
	}
}
func (r *recorder) Write(p []byte) (int, error) { r.WriteHeader(200); return r.body.Write(p) }

// serveBatch executes a multipart/mixed batch of JSON API calls in order.
func (s *Server) serveBatch(w http.ResponseWriter, r *http.Request) {
	c := &call{Server: s, w: w, r: r, q: url.Values{}}
	if r.Method != http.MethodPost {
		c.finish(nil, &store.Error{Code: 405, Reason: "methodNotAllowed", Message: "Method Not Allowed"})
		return
	}
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || params["boundary"] == "" {
		c.finish(nil, store.Invalid("Failed to parse batch request, error: missing multipart boundary"))
		return
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	var out bytes.Buffer
	mw := multipart.NewWriter(&out)
	for n := 0; ; n++ {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err == nil && n >= maxBatch {
			err = fmt.Errorf("a batch may contain at most %d calls", maxBatch)
		}
		var res *recorder
		if err == nil {
			res, err = s.subRequest(r, part)
		}
		if err != nil {
			c.finish(nil, store.Invalid("Failed to parse batch request, error: %v", err))
			return
		}
		ph := textproto.MIMEHeader{"Content-Type": {"application/http"}}
		if id := part.Header.Get("Content-ID"); id != "" {
			ph.Set("Content-ID", "<response-"+strings.Trim(id, "<>")+">")
		}
		pw, _ := mw.CreatePart(ph)
		res.WriteHeader(200)
		fmt.Fprintf(pw, "HTTP/1.1 %d %s\r\n", res.code, http.StatusText(res.code))
		res.h.Del("Vary")
		res.h.Set("Content-Length", fmt.Sprint(res.body.Len()))
		_ = res.h.Write(pw)
		fmt.Fprint(pw, "\r\n")
		_, _ = pw.Write(res.body.Bytes())
	}
	_ = mw.Close()
	w.Header().Set("Content-Type", "multipart/mixed; boundary="+mw.Boundary())
	w.Header().Set("Content-Length", fmt.Sprint(out.Len()))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out.Bytes())
}

func (s *Server) subRequest(outer *http.Request, part io.Reader) (*recorder, error) {
	br := bufio.NewReader(part)
	tp := textproto.NewReader(br)
	line, err := tp.ReadLine()
	if err != nil {
		return nil, err
	}
	f := strings.Fields(line)
	if len(f) < 2 {
		return nil, fmt.Errorf("malformed request line %q", line)
	}
	u, err := url.Parse(f[1])
	if err != nil {
		return nil, err
	}
	h, err := tp.ReadMIMEHeader()
	if err != nil && err != io.EOF {
		return nil, err
	}
	req := (&http.Request{Method: f[0], URL: u, Header: http.Header(h), Host: outer.Host, TLS: outer.TLS, Body: io.NopCloser(br)}).WithContext(outer.Context())
	rec := &recorder{h: http.Header{}}
	path := strings.TrimPrefix("/"+strings.TrimLeft(u.EscapedPath(), "/"), "/storage/v1/")
	s.serveJSON(rec, req, strings.TrimPrefix(path, "/"), modePlain)
	return rec, nil
}
