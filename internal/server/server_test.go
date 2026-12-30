package server

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

type env struct {
	t   *testing.T
	url string
	now time.Time
	mu  sync.Mutex
}

func (e *env) advance(d time.Duration) { e.mu.Lock(); e.now = e.now.Add(d); e.mu.Unlock() }

func start(t *testing.T, dir string) *env {
	t.Helper()
	e := &env{t: t, now: time.Now()}
	st, err := store.Open(store.Options{Dir: dir, Now: func() time.Time { e.mu.Lock(); defer e.mu.Unlock(); return e.now }})
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(st, Options{Domain: "localhost", DefaultSoftDelete: 7 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewUnstartedServer(s)
	hs.Config.Protocols = &http.Protocols{}
	hs.Config.Protocols.SetHTTP1(true)
	hs.Config.Protocols.SetUnencryptedHTTP2(true)
	hs.Start()
	t.Cleanup(hs.Close)
	e.url = hs.URL
	return e
}

type resp struct {
	*http.Response
	body string
	m    map[string]any
}

// do sends a request; hdr is a list of name, value pairs.
func (e *env) do(method, path, body string, hdr ...string) resp {
	e.t.Helper()
	u := path
	if !strings.HasPrefix(path, "http") {
		u = e.url + path
	}
	req, err := http.NewRequest(method, u, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	for i := 0; i < len(hdr); i += 2 {
		if hdr[i] == "Host" {
			req.Host = hdr[i+1]
		} else {
			req.Header.Set(hdr[i], hdr[i+1])
		}
	}
	tr := &http.Transport{DisableCompression: true, DisableKeepAlives: true}
	res, err := tr.RoundTrip(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	r := resp{Response: res, body: string(b)}
	_ = json.Unmarshal(b, &r.m)
	return r
}

func (e *env) want(code int, method, path, body string, hdr ...string) resp {
	e.t.Helper()
	r := e.do(method, path, body, hdr...)
	if r.StatusCode != code {
		e.t.Fatalf("%s %s: got %d, want %d\n%s", method, path, r.StatusCode, code, r.body)
	}
	return r
}

func (e *env) bucket(name, extra string) {
	e.t.Helper()
	if extra != "" {
		extra = "," + extra
	}
	e.want(200, "POST", "/storage/v1/b?project=p", `{"name":"`+name+`"`+extra+`}`)
}

func (e *env) put(bucket, name, body string, query ...string) resp {
	e.t.Helper()
	return e.want(200, "POST", "/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+url.QueryEscape(name)+strings.Join(query, ""), body, "Content-Type", "text/plain")
}

func reason(r resp) string {
	errs := r.m["error"].(map[string]any)["errors"].([]any)
	return errs[0].(map[string]any)["reason"].(string)
}

func names(r resp) (out []string) {
	l, _ := r.m["items"].([]any)
	for _, i := range l {
		out = append(out, i.(map[string]any)["name"].(string))
	}
	return out
}

func eq[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

// Every official method must be handled or be on this explicit list.
func TestAPICoverage(t *testing.T) {
	unsupported := []string{"storage.anywhereCaches.", "storage.rapidCaches.", "storage.buckets.relocate", "storage.buckets.operations.advanceRelocateBucket"}
	doc, err := discovery.Load()
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]bool{}
	for _, m := range doc.Methods {
		known[m.ID] = true
		skip := slices.ContainsFunc(unsupported, func(p string) bool { return strings.HasPrefix(m.ID, p) })
		if (handlers[m.ID] == nil) != skip {
			t.Errorf("%s: handler present=%v, listed as unsupported=%v", m.ID, handlers[m.ID] != nil, skip)
		}
	}
	for id := range handlers {
		if !known[id] {
			t.Errorf("handler for unknown method %s", id)
		}
	}
	e := start(t, "")
	e.bucket("bkt", "")
	e.want(501, "GET", "/storage/v1/b/bkt/rapidCaches", "")
}

func TestErrors(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	r := e.want(404, "GET", "/storage/v1/b/bkt/o/nope", "")
	eq(t, "body", r.body, `{
  "error": {
    "code": 404,
    "errors": [
      {
        "domain": "global",
        "message": "No such object: bkt/nope",
        "reason": "notFound"
      }
    ],
    "message": "No such object: bkt/nope"
  }
}
`)
	eq(t, "media 404", e.want(404, "GET", "/storage/v1/b/bkt/o/nope?alt=media", "").body, "No such object: bkt/nope")
	eq(t, "xml 404", e.want(404, "GET", "/bkt/nope", "").body, `<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Details>No such object: bkt/nope</Details></Error>`)
	for path, msg := range map[string]string{
		"o?maxResults=-1":            "Invalid unsigned integer value: '-1'.",
		"o/x?ifGenerationMatch=abc":  "Invalid long value: 'abc'.",
		"o?versions=maybe":           "Invalid boolean value: 'maybe'.",
		"o?projection=bogus":         "Invalid string value: 'bogus'. Allowed values: [full, noacl]",
		"o?fields=bogus":             "Invalid field selection bogus",
		"o/x?fields=items/name":      "Invalid field selection items",
		"o?pageToken=zzz":            "Next page token not valid: zzz",
		"o?fields=items(name":        "Invalid field selection items(name",
		"o?fields=items/metadata/ok": "",
	} {
		r := e.do("GET", "/storage/v1/b/bkt/"+path, "")
		if msg == "" {
			eq(t, path, r.StatusCode, 200)
			continue
		}
		eq(t, path, r.StatusCode, 400)
		eq(t, path, r.m["error"].(map[string]any)["message"], any(msg))
	}
	e.want(200, "GET", "/storage/v1/b/bkt/o?versions=True", "")
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	io.WriteString(zw, `{"name":"gzipped"}`)
	zw.Close()
	e.want(200, "POST", "/storage/v1/b?project=p", z.String(), "Content-Encoding", "gzip")
	e.want(404, "GET", "/storage/v1/bogus", "")
	e.want(405, "PUT", "/storage/v1/b", "")
	e.want(409, "POST", "/storage/v1/b?project=p", `{"name":"bkt"}`)
	e.want(400, "POST", "/storage/v1/b?project=p", `{"name":"Bad_Name"}`)
	eq(t, "parse error", reason(e.want(400, "POST", "/storage/v1/b?project=p", `{`)), "parseError")
	e.put("bkt", "x", "1")
	e.want(409, "DELETE", "/storage/v1/b/bkt", "")
}

func TestObjectLifecycle(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	o := e.put("bkt", "dir/a b+c%.txt", "hello world").m
	eq(t, "md5", o["md5Hash"], any("XrY7u+Ae7tCTyyK7j1rNww=="))
	eq(t, "crc", o["crc32c"], any("yZRlqg=="))
	eq(t, "size", o["size"], any("11"))
	eq(t, "metageneration", o["metageneration"], any("1"))
	if o["acl"] != nil {
		t.Error("acl must be omitted by default")
	}
	p := "/storage/v1/b/bkt/o/" + escape("dir/a b+c%.txt")
	r := e.want(200, "GET", o["mediaLink"].(string), "")
	eq(t, "content", r.body, "hello world")
	eq(t, "hash", r.Header.Get("X-Goog-Hash"), "crc32c=yZRlqg==,md5=XrY7u+Ae7tCTyyK7j1rNww==")
	eq(t, "type", r.Header.Get("Content-Type"), "text/plain")
	e.want(200, "GET", o["selfLink"].(string), "")

	for rng, want := range map[string]string{"bytes=0-4": "hello", "bytes=6-": "world", "bytes=-3": "rld", "bytes=6-100": "world"} {
		eq(t, rng, e.want(206, "GET", p+"?alt=media", "", "Range", rng).body, want)
	}
	eq(t, "416 range", e.want(416, "GET", p+"?alt=media", "", "Range", "bytes=11-").Header.Get("Content-Range"), "bytes */11")
	eq(t, "malformed range", e.want(200, "GET", p+"?alt=media", "", "Range", "bytes=5-2").body, "hello world")

	r = e.want(200, "PATCH", p, `{"metadata":{"a":"1","b":"2"},"cacheControl":"no-store"}`)
	eq(t, "metageneration", r.m["metageneration"], any("2"))
	r = e.want(200, "PATCH", p, `{"metadata":{"a":null,"c":"3"}}`)
	eq(t, "metadata", r.m["metadata"], any(map[string]any{"b": "2", "c": "3"}))
	eq(t, "cacheControl kept", r.m["cacheControl"], any("no-store"))
	r = e.want(200, "PUT", p, `{"contentType":"a/b"}`)
	eq(t, "put clears", r.m["metadata"], any(nil))

	gen := o["generation"].(string)
	eq(t, "412", reason(e.want(412, "GET", p+"?ifGenerationMatch=1", "")), "conditionNotMet")
	e.want(304, "GET", p+"?ifGenerationNotMatch="+gen, "")
	e.want(412, "POST", "/upload/storage/v1/b/bkt/o?uploadType=media&ifGenerationMatch=0&name="+url.QueryEscape("dir/a b+c%.txt"), "x")
	eq(t, "fields", e.want(200, "GET", p+"?fields=name,metadata/x,size", "").m, map[string]any{"name": "dir/a b+c%.txt", "size": "11"})
	etag := e.want(200, "GET", p, "").Header.Get("ETag")
	for _, q := range []string{"", "?alt=media"} {
		e.want(304, "GET", p+q, "", "If-None-Match", etag)
		e.want(200, "GET", p+q, "", "If-Match", etag)
		e.want(412, "GET", p+q, "", "If-Match", "nope")
	}
	e.want(200, "PATCH", p, "{}", "If-Match", "nope") // only for reads
	e.want(412, "DELETE", p+"?ifMetagenerationMatch=99", "")
	e.want(204, "DELETE", p, "")
	e.want(404, "GET", p, "")
	e.want(404, "DELETE", p, "")
}

func TestListing(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	for _, n := range []string{"a.txt", "b/1.txt", "b/2.jpg", "b/c/3.txt", "b/", "d.txt", "e/x"} {
		e.put("bkt", n, n)
	}
	list := func(q string) resp { t.Helper(); return e.want(200, "GET", "/storage/v1/b/bkt/o?"+q, "") }
	eq(t, "all", names(list("")), []string{"a.txt", "b/", "b/1.txt", "b/2.jpg", "b/c/3.txt", "d.txt", "e/x"})
	r := list("delimiter=/")
	eq(t, "items", names(r), []string{"a.txt", "d.txt"})
	eq(t, "prefixes", r.m["prefixes"], any([]any{"b/", "e/"}))
	eq(t, "trailing", names(list("delimiter=/&includeTrailingDelimiter=true")), []string{"a.txt", "b/", "d.txt"})
	r = list("delimiter=/&prefix=b/")
	eq(t, "nested items", names(r), []string{"b/", "b/1.txt", "b/2.jpg"})
	eq(t, "nested prefixes", r.m["prefixes"], any([]any{"b/c/"}))
	eq(t, "offsets", names(list("startOffset=b/2&endOffset=d.txt")), []string{"b/2.jpg", "b/c/3.txt"})
	eq(t, "glob", names(list("matchGlob="+url.QueryEscape("**/*.txt"))), []string{"a.txt", "b/1.txt", "b/c/3.txt", "d.txt"})
	eq(t, "glob set", names(list("matchGlob="+url.QueryEscape("b/{1,2}.[jt]*"))), []string{"b/1.txt", "b/2.jpg"})
	eq(t, "glob prefixes", list("delimiter=/&matchGlob=" + url.QueryEscape("**/")).m["prefixes"], any([]any{"b/", "e/"}))

	for _, q := range []string{"", "delimiter=/&", "prefix=b/&delimiter=/&", "versions=true&"} {
		for _, size := range []int{1, 2, 3} {
			var got []string
			tok, pages := "", 0
			for {
				r := list(fmt.Sprintf("%smaxResults=%d&pageToken=%s", q, size, url.QueryEscape(tok)))
				page := names(r)
				pre, _ := r.m["prefixes"].([]any)
				for _, p := range pre {
					page = append(page, p.(string)+"*")
				}
				if len(page) > size {
					t.Errorf("%q: page of %d exceeds %d", q, len(page), size)
				}
				got = append(got, page...)
				if tok, _ = r.m["nextPageToken"].(string); tok == "" || pages > 20 {
					break
				}
				pages++
			}
			r := list(q)
			want := names(r)
			pre, _ := r.m["prefixes"].([]any)
			for _, p := range pre {
				want = append(want, p.(string)+"*")
			}
			slices.Sort(got)
			slices.Sort(want)
			eq(t, fmt.Sprintf("paged %q by %d", q, size), got, want)
		}
	}
}

func TestVersioningAndSoftDelete(t *testing.T) {
	e := start(t, "")
	e.bucket("ver", `"versioning":{"enabled":true},"softDeletePolicy":{"retentionDurationSeconds":"0"}`)
	g1 := e.put("ver", "o", "one").m["generation"].(string)
	e.put("ver", "o", "two")
	eq(t, "old content", e.want(200, "GET", "/storage/v1/b/ver/o/o?alt=media&generation="+g1, "").body, "one")
	e.want(204, "DELETE", "/storage/v1/b/ver/o/o", "")
	e.want(404, "GET", "/storage/v1/b/ver/o/o", "")
	r := e.want(200, "GET", "/storage/v1/b/ver/o?versions=true", "")
	eq(t, "versions", len(names(r)), 2)
	if r.m["items"].([]any)[0].(map[string]any)["timeDeleted"] == nil {
		t.Error("noncurrent version lacks timeDeleted")
	}
	e.want(204, "DELETE", "/storage/v1/b/ver/o/o?generation="+g1, "")
	eq(t, "one left", len(names(e.want(200, "GET", "/storage/v1/b/ver/o?versions=true", ""))), 1)

	e.bucket("soft", "")
	g := e.put("soft", "o", "data").m["generation"].(string)
	e.want(204, "DELETE", "/storage/v1/b/soft/o/o", "")
	eq(t, "soft list", names(e.want(200, "GET", "/storage/v1/b/soft/o?softDeleted=true", "")), []string{"o"})
	if e.want(200, "GET", "/storage/v1/b/soft/o/o?softDeleted=true&generation="+g, "").m["hardDeleteTime"] == nil {
		t.Error("missing hardDeleteTime")
	}
	n := e.want(200, "POST", "/storage/v1/b/soft/o/o/restore?generation="+g, "").m["generation"]
	if n == any(g) {
		t.Error("restore must assign a new generation")
	}
	eq(t, "restored", e.want(200, "GET", "/soft/o", "").body, "data")
	eq(t, "restored version stays", names(e.want(200, "GET", "/storage/v1/b/soft/o?softDeleted=true", "")), []string{"o"})
	e.want(200, "POST", "/storage/v1/b/soft/o/o/restore?generation="+g, "")
	e.want(204, "DELETE", "/storage/v1/b/soft/o/o", "")
	e.want(200, "POST", "/storage/v1/b/soft/o/bulkRestore", `{"matchGlobs":["o*"]}`)
	eq(t, "bulk restored", e.want(200, "GET", "/soft/o", "").body, "data")
	e.want(204, "DELETE", "/storage/v1/b/soft/o/o", "")
	e.advance(8 * 24 * time.Hour)
	eq(t, "expired", names(e.want(200, "GET", "/storage/v1/b/soft/o?softDeleted=true", "")), []string(nil))

	bg := e.want(200, "GET", "/storage/v1/b/soft", "").m["generation"].(string)
	e.want(204, "DELETE", "/storage/v1/b/soft", "")
	e.want(404, "GET", "/storage/v1/b/soft", "")
	e.want(200, "GET", "/storage/v1/b/soft?softDeleted=true&generation="+bg, "")
	e.want(200, "POST", "/storage/v1/b/soft/restore?generation="+bg, "")
	e.want(200, "GET", "/storage/v1/b/soft", "")
}

func TestRetentionAndHolds(t *testing.T) {
	e := start(t, "")
	e.bucket("ret", `"retentionPolicy":{"retentionPeriod":"3600"}`)
	if e.put("ret", "o", "x").m["retentionExpirationTime"] == nil {
		t.Error("missing retentionExpirationTime")
	}
	eq(t, "delete", reason(e.want(403, "DELETE", "/storage/v1/b/ret/o/o", "")), "retentionPolicyNotMet")
	e.want(403, "POST", "/upload/storage/v1/b/ret/o?uploadType=media&name=o", "y")
	e.want(400, "POST", "/storage/v1/b/ret/lockRetentionPolicy", "") // precondition is mandatory
	mg := e.want(200, "GET", "/storage/v1/b/ret", "").m["metageneration"].(string)
	e.want(200, "POST", "/storage/v1/b/ret/lockRetentionPolicy?ifMetagenerationMatch="+mg, "")
	e.want(403, "PATCH", "/storage/v1/b/ret", `{"retentionPolicy":null}`)
	e.advance(2 * time.Hour)
	e.want(200, "PATCH", "/storage/v1/b/ret/o/o", `{"temporaryHold":true}`)
	eq(t, "hold", reason(e.want(403, "DELETE", "/storage/v1/b/ret/o/o", "")), "objectUnderActiveHold")
	e.want(200, "PATCH", "/storage/v1/b/ret/o/o", `{"temporaryHold":false}`)
	e.want(204, "DELETE", "/storage/v1/b/ret/o/o", "")

	e.want(200, "POST", "/storage/v1/b?project=p&enableObjectRetention=true", `{"name":"objret"}`)
	e.put("objret", "o", "x")
	until := e.now.Add(time.Hour).UTC().Format(time.RFC3339)
	e.want(200, "PATCH", "/storage/v1/b/objret/o/o", `{"retention":{"mode":"Unlocked","retainUntilTime":"`+until+`"}}`)
	e.want(403, "DELETE", "/storage/v1/b/objret/o/o", "")
	e.want(403, "PATCH", "/storage/v1/b/objret/o/o", `{"retention":null}`)
	e.want(200, "PATCH", "/storage/v1/b/objret/o/o?overrideUnlockedRetention=true", `{"retention":null}`)
	e.want(204, "DELETE", "/storage/v1/b/objret/o/o", "")
}

func related(meta, ct, media string) (body, contentType string) {
	return "--xyz\r\nContent-Type: application/json\r\n\r\n" + meta + "\r\n--xyz\r\nContent-Type: " + ct + "\r\n\r\n" + media + "\r\n--xyz--\r\n", "multipart/related; boundary=xyz"
}

func TestMultipartUpload(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	const up = "/upload/storage/v1/b/bkt/o?uploadType=multipart"
	body, ct := related(`{"name":"m","metadata":{"k":"v"},"crc32c":"yZRlqg=="}`, "text/x", "hello world")
	r := e.want(200, "POST", up, body, "Content-Type", ct)
	eq(t, "contentType", r.m["contentType"], any("text/x"))
	body, ct = related(`{"name":"bad","md5Hash":"AAAAAAAAAAAAAAAAAAAAAA=="}`, "text/x", "hello world")
	e.want(400, "POST", up, body, "Content-Type", ct)
	e.want(404, "GET", "/storage/v1/b/bkt/o/bad", "")
	e.want(400, "POST", up, "junk", "Content-Type", "text/plain")
}

func TestResumableUpload(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	begin := func(name string) string {
		return e.want(200, "POST", "/upload/storage/v1/b/bkt/o?uploadType=resumable&name="+name, `{"contentType":"a/b"}`).Header.Get("Location")
	}
	data := strings.Repeat("0123456789abcdef", (2*quantum+100*16)/16)
	total := len(data)
	cr := func(a, b int, tot string) string { return fmt.Sprintf("bytes %d-%d/%s", a, b, tot) }

	loc := begin("chunks")
	r := e.want(308, "PUT", loc, "", "Content-Range", "bytes */*")
	eq(t, "no range yet", r.Header.Get("Range"), "")
	r = e.want(308, "PUT", loc, data[:quantum], "Content-Range", cr(0, quantum-1, "*"))
	eq(t, "range", r.Header.Get("Range"), fmt.Sprintf("bytes=0-%d", quantum-1))
	e.want(400, "PUT", loc, data[:10], "Content-Range", cr(quantum, quantum+9, "*")) // too small
	e.want(400, "PUT", loc, data[:10], "Content-Range", cr(2*quantum, total-1, fmt.Sprint(total)))
	// A retry that overlaps persisted data; the partial quantum is not persisted.
	r = e.want(308, "PUT", loc, data[:2*quantum+5], "Content-Range", cr(0, 2*quantum+4, "*"))
	eq(t, "range", r.Header.Get("Range"), fmt.Sprintf("bytes=0-%d", 2*quantum-1))
	r = e.want(200, "PUT", loc, data[2*quantum:], "Content-Range", cr(2*quantum, total-1, fmt.Sprint(total)))
	eq(t, "size", r.m["size"], any(fmt.Sprint(total)))
	eq(t, "idempotent finish", e.want(200, "PUT", loc, "", "Content-Range", "bytes */"+fmt.Sprint(total)).m["generation"], r.m["generation"])
	if e.want(200, "GET", "/bkt/chunks", "").body != data {
		t.Error("content differs")
	}

	r = e.want(200, "PUT", begin("no308"), "", "Content-Range", "bytes */*", "X-GUploader-No-308", "yes")
	eq(t, "308 override", r.Header.Get("X-Http-Status-Code-Override"), "308")
	e.want(200, "PUT", begin("whole"), data)
	e.want(200, "PUT", begin("stream"), data, "Content-Range", "bytes 0-*/*")
	eq(t, "empty", e.want(200, "PUT", begin("empty"), "", "Content-Range", "bytes */0").m["size"], any("0"))
	e.want(400, "PUT", begin("crc"), "hello", "X-Goog-Hash", "crc32c=AAAAAA==")
	e.want(404, "GET", "/storage/v1/b/bkt/o/crc", "")
	loc = begin("cancel")
	e.want(499, "DELETE", loc, "")
	e.want(499, "PUT", loc, "x")
	e.want(404, "PUT", "/upload/storage/v1/b/bkt/o?uploadType=resumable&upload_id=nope", "x")
	e.want(404, "POST", "/upload/storage/v1/b/nope/o?uploadType=resumable&name=x", "")
}

// A connection that dies mid-chunk must leave a resumable session.
func TestResumableInterrupted(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	loc := e.want(200, "POST", "/upload/storage/v1/b/bkt/o?uploadType=resumable&name=x", "").Header.Get("Location")
	data := strings.Repeat("x", 3*quantum)
	pr, pw := io.Pipe()
	req, _ := http.NewRequest("PUT", loc, pr)
	req.ContentLength = int64(len(data))
	req.Header.Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(data)-1, len(data)))
	go func() { io.WriteString(pw, data[:quantum+1000]); pw.CloseWithError(io.ErrClosedPipe) }()
	if res, err := http.DefaultClient.Do(req); err == nil {
		res.Body.Close()
	}
	r := e.want(308, "PUT", loc, "", "Content-Range", fmt.Sprintf("bytes */%d", len(data)))
	eq(t, "persisted", r.Header.Get("Range"), fmt.Sprintf("bytes=0-%d", quantum-1))
	e.want(200, "PUT", loc, data[quantum:], "Content-Range", fmt.Sprintf("bytes %d-%d/%d", quantum, len(data)-1, len(data)))
}

func TestGzipTranscoding(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	io.WriteString(zw, "plain text")
	zw.Close()
	e.put("bkt", "z", z.String(), "&contentEncoding=gzip")
	for _, p := range []string{"/storage/v1/b/bkt/o/z?alt=media", "/bkt/z"} {
		r := e.want(200, "GET", p, "", "Accept-Encoding", "gzip")
		eq(t, "raw", r.body, z.String())
		eq(t, "encoding", r.Header.Get("Content-Encoding"), "gzip")
		r = e.want(200, "GET", p, "")
		eq(t, "inflated", r.body, "plain text")
		eq(t, "transformation", r.Header.Get("X-Guploader-Response-Body-Transformations"), "gunzipped")
		eq(t, "encoding", r.Header.Get("Content-Encoding"), "")
		eq(t, "stored", r.Header.Get("X-Goog-Stored-Content-Encoding"), "gzip")
	}
	e.want(200, "PATCH", "/storage/v1/b/bkt/o/z", `{"cacheControl":"no-transform"}`)
	eq(t, "no-transform", e.want(200, "GET", "/bkt/z", "").body, z.String())
}

func TestCopyRewriteComposeMove(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	e.bucket("other", "")
	e.put("bkt", "a", "AAA")
	e.put("bkt", "b", "BB")
	e.want(200, "PATCH", "/storage/v1/b/bkt/o/a", `{"metadata":{"k":"v"}}`)
	r := e.want(200, "POST", "/storage/v1/b/bkt/o/a/copyTo/b/other/o/c", "")
	eq(t, "metadata copied", r.m["metadata"], any(map[string]any{"k": "v"}))
	eq(t, "type copied", r.m["contentType"], any("text/plain"))
	r = e.want(200, "POST", "/storage/v1/b/bkt/o/a/rewriteTo/b/other/o/d", `{"contentType":"x/y","storageClass":"NEARLINE"}`)
	eq(t, "done", r.m["done"], any(true))
	res := r.m["resource"].(map[string]any)
	eq(t, "replaced", fmt.Sprint(res["contentType"], res["storageClass"], res["metadata"]), "x/yNEARLINE<nil>")
	e.want(404, "POST", "/storage/v1/b/bkt/o/nope/copyTo/b/other/o/c", "")

	e.put("bkt", "big", strings.Repeat("z", 3<<20))
	q, calls := "?maxBytesRewrittenPerCall=1048576", 0
	for tok := ""; ; calls++ {
		r := e.want(200, "POST", "/storage/v1/b/bkt/o/big/rewriteTo/b/other/o/big"+q+"&rewriteToken="+tok, map[bool]string{true: `{"contentType":"x/y","storageClass":"NEARLINE"}`}[tok == ""])
		if r.m["done"] == true {
			res := r.m["resource"].(map[string]any)
			eq(t, "metadata of the first call", fmt.Sprint(res["contentType"], res["storageClass"]), "x/yNEARLINE")
			break
		}
		e.want(404, "GET", "/storage/v1/b/other/o/big", "")
		tok = r.m["rewriteToken"].(string)
	}
	eq(t, "extra rewrite calls", calls, 2)

	r = e.want(200, "POST", "/storage/v1/b/bkt/o/abc/compose", `{"sourceObjects":[{"name":"a"},{"name":"b"}],"destination":{"contentType":"c/t"}}`)
	eq(t, "components", r.m["componentCount"], any(2))
	eq(t, "no md5", r.m["md5Hash"], any(nil))
	eq(t, "composed", e.want(200, "GET", "/bkt/abc", "").body, "AAABB")
	e.want(412, "POST", "/storage/v1/b/bkt/o/abc/compose", `{"sourceObjects":[{"name":"a","objectPreconditions":{"ifGenerationMatch":"1"}}]}`)
	e.want(200, "POST", "/storage/v1/b/bkt/o/abc/moveTo/o/moved", "")
	e.want(404, "GET", "/bkt/abc", "")
	eq(t, "moved", e.want(200, "GET", "/bkt/moved", "").body, "AAABB")
}

func TestCustomerEncryption(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	hash := func(b byte) string {
		sum := sha256.Sum256(bytes.Repeat([]byte{b}, 32))
		return base64.StdEncoding.EncodeToString(sum[:])
	}
	hdr := func(prefix, key, sha string) []string {
		return []string{prefix + "Encryption-Algorithm", "AES256", prefix + "Encryption-Key", key, prefix + "Encryption-Key-Sha256", sha}
	}
	k := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	k2 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	s1, s2 := hash(1), hash(2)
	r := e.do("POST", "/upload/storage/v1/b/bkt/o?uploadType=media&name=o", "secret", hdr("X-Goog-", k, s1)...)
	if r.StatusCode != 200 {
		t.Fatalf("upload: %s", r.body)
	}
	e.want(400, "GET", "/storage/v1/b/bkt/o/o?alt=media", "")
	eq(t, "with key", e.want(200, "GET", "/bkt/o", "", hdr("X-Goog-", k, s1)...).body, "secret")
	e.want(400, "GET", "/bkt/o", "", hdr("X-Goog-", k2, s2)...)
	for path, want := range map[string]bool{"/storage/v1/b/bkt/o/o": false, "/storage/v1/b/bkt/o": false} {
		r := e.want(200, "GET", path, "")
		eq(t, "checksums without key in "+path, strings.Contains(r.body, "md5Hash") || strings.Contains(r.body, "crc32c"), want)
	}
	eq(t, "checksums with key", e.want(200, "GET", "/storage/v1/b/bkt/o/o", "", hdr("X-Goog-", k, s1)...).m["md5Hash"] != nil, true)
	eq(t, "checksums in list with key", strings.Contains(e.want(200, "GET", "/storage/v1/b/bkt/o", "", hdr("X-Goog-", k, s1)...).body, "md5Hash"), false)
	e.want(400, "GET", "/bkt/o", "", hdr("X-Goog-", k, "bogus")...)
	e.want(200, "POST", "/storage/v1/b/bkt/o/o/rewriteTo/b/bkt/o/plain", "", hdr("X-Goog-Copy-Source-", k, s1)...)
	eq(t, "decrypted copy", e.want(200, "GET", "/bkt/plain", "").body, "secret")

	// A customer-supplied and a Cloud KMS key exclude each other.
	kms := "KmsKeyName=projects/p/locations/l/keyRings/r/cryptoKeys/k"
	both := append(hdr("X-Goog-Copy-Source-", k, s1), hdr("X-Goog-", k2, s2)...)
	e.want(400, "POST", "/storage/v1/b/bkt/o/o/rewriteTo/b/bkt/o/both?destination"+kms, "", both...)
	e.want(400, "POST", "/upload/storage/v1/b/bkt/o?uploadType=media&name=both&k"+kms[1:], "x", hdr("X-Goog-", k, s1)...)
	e.want(404, "GET", "/bkt/both", "")
	e.want(200, "POST", "/storage/v1/b/bkt/o/o/rewriteTo/b/bkt/o/kms?destination"+kms, "", hdr("X-Goog-Copy-Source-", k, s1)...)
	eq(t, "copy with a KMS key", e.want(200, "GET", "/bkt/kms", "").body, "secret")
}

// Requests the PHP library sends.
func TestLenientInput(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", `"lifecycle":{"rule":[{"action":{"type":"Delete"},"condition":{"age":1}}]}`)
	eq(t, "lifecycle", e.want(200, "PATCH", "/storage/v1/b/bkt", `{"lifecycle":[]}`).m["lifecycle"], nil)
	eq(t, "lifecycle", e.want(200, "GET", "/storage/v1/b/bkt", "").m["lifecycle"], nil)
	e.want(400, "PATCH", "/storage/v1/b/bkt", `{"lifecycle":[1]}`)

	r := e.want(200, "POST", "/upload/storage/v1/b/bkt/o?uploadType=resumable&name=s", "", "X-Upload-Content-Length", "0")
	u, err := url.Parse(r.Header.Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	e.want(200, "PUT", u.RequestURI(), "hello", "Content-Range", "bytes 0-*/*")
	eq(t, "content", e.want(200, "GET", "/bkt/s", "").body, "hello")

	r = e.want(200, "GET", `/bkt/s?response-content-disposition=attachment;%20filename="f"`, "")
	eq(t, "disposition", r.Header.Get("Content-Disposition"), `attachment; filename="f"`)
}

func TestResetToDefaults(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", `"storageClass":"NEARLINE"`)
	b := e.want(200, "PATCH", "/storage/v1/b/bkt", `{"storageClass":null,"rpo":null}`)
	eq(t, "storageClass", b.m["storageClass"], any("STANDARD"))
	eq(t, "rpo", b.m["rpo"], any("DEFAULT"))
}

func TestMultipartListings(t *testing.T) {
	e := start(t, "")
	e.want(200, "POST", "/storage/v1/b?project=p&enableObjectRetention=true", `{"name":"bkt"}`)
	id := func(r resp) string {
		_, rest, _ := strings.Cut(r.body, "<UploadId>")
		v, _, _ := strings.Cut(rest, "<")
		return v
	}
	all := func(r resp, tag string) string {
		var out []string
		for _, s := range strings.Split(r.body, "<"+tag+">")[1:] {
			v, _, _ := strings.Cut(s, "<")
			out = append(out, v)
		}
		return strings.Join(out, " ")
	}
	until := e.now.Add(time.Hour).UTC().Format(time.RFC3339)
	up := id(e.want(200, "POST", "/bkt/a?uploads", "", "X-Goog-Storage-Class", "NEARLINE", "X-Goog-Object-Lock-Mode", "GOVERNANCE", "X-Goog-Object-Lock-Retain-Until-Date", until))
	e.want(400, "POST", "/bkt/a?uploads", "", "X-Goog-Object-Lock-Mode", "GOVERNANCE")
	for _, n := range []string{"1", "2", "5"} {
		e.want(200, "PUT", "/bkt/a?partNumber="+n+"&uploadId="+up, "x")
	}
	r := e.want(200, "GET", "/bkt/a?max-parts=2&uploadId="+up, "")
	eq(t, "first page", all(r, "PartNumber")+all(r, "IsTruncated")+all(r, "NextPartNumberMarker")+all(r, "MaxParts")+all(r, "StorageClass"), "1 2true22NEARLINE")
	r = e.want(200, "GET", "/bkt/a?max-parts=2&part-number-marker=2&uploadId="+up, "")
	eq(t, "second page", all(r, "PartNumber")+all(r, "IsTruncated")+all(r, "NextPartNumberMarker"), "5false")

	for _, n := range []string{"b", "b", "dir/x", "dir/y", "z%20z"} {
		e.want(200, "POST", "/bkt/"+n+"?uploads", "")
	}
	var got []string
	key, uid := "", ""
	for {
		r := e.want(200, "GET", "/bkt?uploads&delimiter=/&encoding-type=url&max-uploads=1&key-marker="+url.QueryEscape(key)+"&upload-id-marker="+uid, "")
		got = append(got, all(r, "Key")+strings.TrimSpace(all(r, "Prefix")))
		if all(r, "IsTruncated") != "true" || len(got) > 9 {
			break
		}
		key, uid = all(r, "NextKeyMarker"), all(r, "NextUploadIdMarker")
	}
	eq(t, "uploads", got, []string{"a", "b", "b", "dir/", "z%20z"})
	eq(t, "prefix", all(e.want(200, "GET", "/bkt?uploads&prefix=dir/", ""), "Key"), "dir/x dir/y")

	_, rest, _ := strings.Cut(e.want(200, "GET", "/bkt/a?uploadId="+up, "").body, "<ETag>")
	tag, _, _ := strings.Cut(rest, "<")
	e.want(200, "POST", "/bkt/a?uploadId="+up, "<CompleteMultipartUpload><Part><PartNumber>5</PartNumber><ETag>"+tag+"</ETag></Part></CompleteMultipartUpload>")
	eq(t, "retention", e.want(200, "GET", "/storage/v1/b/bkt/o/a", "").m["retention"].(map[string]any)["mode"], any("Unlocked"))
}

func TestObjectContexts(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	e.put("bkt", "o", "x", "")
	const o = "/storage/v1/b/bkt/o/o"
	custom := func(body string) string {
		m, _ := e.want(200, "PATCH", o, body).m["contexts"].(map[string]any)
		c, _ := m["custom"].(map[string]any)
		return strings.Join(slices.Sorted(maps.Keys(c)), ",")
	}
	eq(t, "set", custom(`{"contexts":{"custom":{"a":{"value":"1"},"b":{"value":"2"},"c":{"value":"3"}}}}`), "a,b,c")
	eq(t, "remove by empty entry", custom(`{"contexts":{"custom":{"a":{}}}}`), "b,c")
	eq(t, "remove by null", custom(`{"contexts":{"custom":{"b":null}}}`), "c")
	eq(t, "unrelated patch", custom(`{"contentType":"a/b"}`), "c")
	eq(t, "clear", custom(`{"contexts":{"custom":{}}}`), "")
}

func TestChecksumOfPartsAndComposites(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	gen := e.put("bkt", "o", "0123456789", "").m["generation"].(string)
	crc := func(s string) string { return crcString(store.CRC32C([]byte(s))) }
	r := e.want(206, "GET", "/storage/v1/b/bkt/o/o?alt=media", "", "Range", "bytes=2-4")
	eq(t, "range", r.body, "234")
	eq(t, "hash of a range", r.Header.Get("X-Goog-Hash"), "") // observed on the real service
	r = e.want(206, "GET", "/storage/v1/b/bkt/o/o?alt=media", "", "Range", "bytes=0-")
	eq(t, "hash of everything", strings.HasPrefix(r.Header.Get("X-Goog-Hash"), "crc32c="+crc("0123456789")), true)
	compose := func(code int, sum string) {
		e.want(code, "POST", "/storage/v1/b/bkt/o/c/compose", `{"sourceObjects":[{"name":"o"},{"name":"o"}],"destination":{"crc32c":"`+sum+`"}}`)
	}
	compose(400, crc("other"))
	e.want(404, "GET", "/storage/v1/b/bkt/o/c", "")
	compose(200, crc("01234567890123456789"))

	e.want(304, "POST", "/upload/storage/v1/b/bkt/o?uploadType=resumable&name=o&ifGenerationNotMatch="+gen, "")
	e.want(304, "POST", "/upload/storage/v1/b/bkt/o?uploadType=media&name=o&ifGenerationNotMatch="+gen, "x")
	e.want(304, "PATCH", "/storage/v1/b/bkt/o/o?ifMetagenerationNotMatch=1", "{}")
	e.want(304, "DELETE", "/storage/v1/b/bkt/o/o?ifGenerationNotMatch="+gen, "")
	e.want(412, "POST", "/upload/storage/v1/b/bkt/o?uploadType=resumable&name=o&ifGenerationMatch=1", "")
}

func TestPostPolicyConditions(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	path := "/bkt/"
	post := func(code int, conditions, key string) {
		t.Helper()
		policy := fmt.Sprintf(`{"expiration":"%s","conditions":[%s]}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339), conditions)
		var b bytes.Buffer
		w := multipart.NewWriter(&b)
		for _, f := range [][2]string{{"key", key}, {"Content-Type", "text/plain"}, {"x-goog-meta-a", "1"}, {"policy", base64.StdEncoding.EncodeToString([]byte(policy))}} {
			_ = w.WriteField(f[0], f[1])
		}
		f, _ := w.CreateFormFile("file", "f.txt")
		_, _ = f.Write([]byte("x"))
		w.Close()
		e.want(code, "POST", path, b.String(), "Content-Type", w.FormDataContentType())
	}
	post(204, `{"bucket":"bkt"},["starts-with","$key","in/"],["eq","$Content-Type","text/plain"],{"x-goog-meta-a":"1"}`, "in/a")
	post(204, `{"key":"in/${filename}"}`, "in/${filename}")
	post(204, `["starts-with","$key",""]`, "any")
	post(400, `["starts-with","$key","in/"]`, "out/a")
	post(400, `{"bucket":"other"}`, "a")
	post(400, `["eq","$Content-Type","image/png"]`, "a")
	post(400, `{"success_action_status":"201"}`, "a")
	path = "/" // the bucket is the first part of the key
	post(204, `["starts-with","$key","bkt/"]`, "bkt/root")
	eq(t, "posted to the root", e.want(200, "GET", "/bkt/root", "").body, "x")
	post(404, `["starts-with","$key",""]`, "missing/root")
}

func TestACLAndIAM(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	e.put("bkt", "o", "x", "&predefinedAcl=publicRead")
	r := e.want(200, "GET", "/storage/v1/b/bkt/o/o?projection=full", "")
	if !strings.Contains(r.body, "allUsers") || r.m["owner"] == nil {
		t.Errorf("full projection lacks acl or owner: %s", r.body)
	}
	for _, p := range []string{"/storage/v1/b/bkt/acl", "/storage/v1/b/bkt/defaultObjectAcl", "/storage/v1/b/bkt/o/o/acl"} {
		r := e.want(200, "POST", p, `{"entity":"user-a@b.c","role":"READER"}`)
		eq(t, "email", r.m["email"], any("a@b.c"))
		e.want(200, "PATCH", p+"/user-a@b.c", `{"role":"OWNER"}`)
		eq(t, "role", e.want(200, "GET", p+"/user-a@b.c", "").m["role"], any("OWNER"))
		e.want(204, "DELETE", p+"/user-a@b.c", "")
		e.want(404, "GET", p+"/user-a@b.c", "")
	}
	pol := e.want(200, "GET", "/storage/v1/b/bkt/iam", "")
	e.want(200, "PUT", "/storage/v1/b/bkt/iam", `{"etag":"`+pol.m["etag"].(string)+`","bindings":[{"role":"roles/storage.objectViewer","members":["allUsers"]}]}`)
	e.want(412, "PUT", "/storage/v1/b/bkt/iam", `{"etag":"`+pol.m["etag"].(string)+`","bindings":[]}`)
	r = e.want(200, "GET", "/storage/v1/b/bkt/iam/testPermissions?permissions=a&permissions=b", "")
	eq(t, "permissions", r.m["permissions"], any([]any{"a", "b"}))
	e.want(200, "PATCH", "/storage/v1/b/bkt", `{"iamConfiguration":{"uniformBucketLevelAccess":{"enabled":true}}}`)
	e.want(400, "GET", "/storage/v1/b/bkt/acl", "")
	e.want(400, "POST", "/upload/storage/v1/b/bkt/o?uploadType=media&name=p&predefinedAcl=private", "x")
}

func TestHierarchicalNamespace(t *testing.T) {
	e := start(t, "")
	e.want(400, "POST", "/storage/v1/b?project=p", `{"name":"hns","hierarchicalNamespace":{"enabled":true}}`)
	e.bucket("hns", `"hierarchicalNamespace":{"enabled":true},"iamConfiguration":{"uniformBucketLevelAccess":{"enabled":true}}`)
	e.want(404, "POST", "/storage/v1/b/hns/folders", `{"name":"x/y/"}`)
	e.want(200, "POST", "/storage/v1/b/hns/folders?recursive=true", `{"name":"x/y/"}`)
	e.put("hns", "a/b/c.txt", "c")
	eq(t, "folders", names(e.want(200, "GET", "/storage/v1/b/hns/folders", "")), []string{"a/", "a/b/", "x/", "x/y/"})
	eq(t, "empty folders as prefixes", e.want(200, "GET", "/storage/v1/b/hns/o?delimiter=/&includeFoldersAsPrefixes=true", "").m["prefixes"], any([]any{"a/", "x/"}))
	e.want(409, "DELETE", "/storage/v1/b/hns/folders/a%2F", "")
	op := e.want(200, "POST", "/storage/v1/b/hns/folders/a%2F/renameTo/folders/z%2F", "")
	eq(t, "op done", op.m["done"], any(true))
	id := op.m["name"].(string)
	e.want(200, "GET", "/storage/v1/b/hns/operations/"+id[strings.LastIndex(id, "/")+1:], "")
	eq(t, "renamed", e.want(200, "GET", "/hns/z/b/c.txt", "").body, "c")
	e.want(404, "GET", "/hns/a/b/c.txt", "")
	e.want(200, "POST", "/storage/v1/b/hns/folders/z%2F/deleteRecursive", "")
	eq(t, "after recursive delete", names(e.want(200, "GET", "/storage/v1/b/hns/folders", "")), []string{"x/", "x/y/"})
	e.want(200, "POST", "/storage/v1/b/hns/managedFolders", `{"name":"mf/"}`)
	e.want(200, "GET", "/storage/v1/b/hns/managedFolders/mf%2F/iam", "")
	e.want(204, "DELETE", "/storage/v1/b/hns/managedFolders/mf%2F", "")
}

func TestContexts(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	e.put("bkt", "a", "x")
	e.put("bkt", "b", "x")
	r := e.want(200, "PATCH", "/storage/v1/b/bkt/o/a", `{"contexts":{"custom":{"dept":{"value":"hr"}}}}`)
	if store.Attrs(r.m).Str("contexts", "custom", "dept", "createTime") == "" {
		t.Error("missing createTime")
	}
	for f, want := range map[string][]string{`contexts."dept"="hr"`: {"a"}, `contexts."dept":*`: {"a"}, `-contexts."dept":*`: {"b"}, `contexts."dept"="it"`: nil} {
		eq(t, f, names(e.want(200, "GET", "/storage/v1/b/bkt/o?filter="+url.QueryEscape(f), "")), want)
	}
}

func TestProjectResources(t *testing.T) {
	e := start(t, "")
	r := e.want(200, "POST", "/storage/v1/projects/p/hmacKeys?serviceAccountEmail=a@b.c", "")
	id := store.Attrs(r.m).Str("metadata", "accessId")
	if len(id) != 61 || len(r.m["secret"].(string)) != 40 {
		t.Errorf("unexpected key format: %s", r.body)
	}
	e.want(400, "DELETE", "/storage/v1/projects/p/hmacKeys/"+id, "")
	etag := e.want(200, "GET", "/storage/v1/projects/p/hmacKeys/"+id, "").m["etag"].(string)
	e.want(200, "PUT", "/storage/v1/projects/p/hmacKeys/"+id, `{"state":"INACTIVE","etag":"`+etag+`"}`)
	e.want(412, "PUT", "/storage/v1/projects/p/hmacKeys/"+id, `{"state":"ACTIVE","etag":"`+etag+`"}`)
	e.want(204, "DELETE", "/storage/v1/projects/p/hmacKeys/"+id, "")
	e.want(200, "GET", "/storage/v1/projects/p/serviceAccount", "")
	e.want(200, "GET", "/projects/p/serviceAccount", "")

	e.bucket("bkt", "")
	n := e.want(200, "POST", "/storage/v1/b/bkt/notificationConfigs", `{"topic":"//pubsub.googleapis.com/projects/p/topics/t","payload_format":"JSON_API_V1"}`)
	eq(t, "id", n.m["id"], any("1"))
	e.want(204, "DELETE", "/storage/v1/b/bkt/notificationConfigs/1", "")
	e.want(404, "GET", "/storage/v1/b/bkt/notificationConfigs/1", "")
}

func TestBatch(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	e.put("bkt", "a", "x")
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	for i, call := range []string{
		"PATCH /storage/v1/b/bkt/o/a HTTP/1.1\r\nContent-Type: application/json\r\n\r\n{\"metadata\":{\"k\":\"v\"}}",
		"GET /storage/v1/b/bkt/o/nope HTTP/1.1\r\n\r\n",
		"DELETE /storage/v1/b/bkt/o/a HTTP/1.1\r\n\r\n",
	} {
		w, _ := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/http"}, "Content-Id": {fmt.Sprintf("<%d>", i)}})
		io.WriteString(w, call)
	}
	mw.Close()
	r := e.want(200, "POST", "/batch/storage/v1", b.String(), "Content-Type", "multipart/mixed; boundary="+mw.Boundary())
	for _, s := range []string{"HTTP/1.1 200 OK", "HTTP/1.1 404 Not Found", "HTTP/1.1 204 No Content", "<response-1>"} {
		if !strings.Contains(r.body, s) {
			t.Errorf("batch response lacks %q:\n%s", s, r.body)
		}
	}
	e.want(404, "GET", "/storage/v1/b/bkt/o/a", "")
}

func TestXML(t *testing.T) {
	e := start(t, "")
	e.want(200, "PUT", "/xbkt", "<CreateBucketConfiguration><LocationConstraint>EU</LocationConstraint></CreateBucketConfiguration>")
	eq(t, "location", e.want(200, "GET", "/storage/v1/b/xbkt", "").m["location"], any("EU"))
	r := e.want(200, "PUT", "/xbkt/d/o.txt", "hello", "Content-Type", "t/x", "X-Goog-Meta-Foo", "bar", "Content-MD5", "XUFAKrxLKna5cZ2REBfFkg==")
	eq(t, "etag", r.Header.Get("ETag"), `"5d41402abc4b2a76b9719d911017c592"`)
	eq(t, "virtual host", e.want(200, "GET", "/d/o.txt", "", "Host", "xbkt.localhost:1").body, "hello")
	r = e.want(200, "HEAD", "/xbkt/d/o.txt", "")
	eq(t, "meta", r.Header.Get("X-Goog-Meta-Foo"), "bar")
	eq(t, "length", r.ContentLength, 5)
	e.want(304, "GET", "/xbkt/d/o.txt", "", "If-None-Match", r.Header.Get("ETag"))
	e.want(412, "GET", "/xbkt/d/o.txt", "", "X-Goog-If-Generation-Match", "5")
	e.want(200, "PUT", "/xbkt/copy", "", "X-Goog-Copy-Source", "/xbkt/d/o.txt")
	r = e.want(200, "GET", "/xbkt?list-type=2&delimiter=/", "")
	for _, s := range []string{"<Key>copy</Key>", "<CommonPrefixes><Prefix>d/</Prefix></CommonPrefixes>", "<KeyCount>2</KeyCount>"} {
		if !strings.Contains(r.body, s) {
			t.Errorf("list lacks %s: %s", s, r.body)
		}
	}
	past := time.Now().Add(-time.Hour).UTC().Format("20060102T150405Z")
	e.want(200, "GET", "/xbkt/copy?X-Goog-Date="+past+"&X-Goog-Expires=7200&X-Goog-Signature=00", "")
	e.want(400, "GET", "/xbkt/copy?X-Goog-Date="+past+"&X-Goog-Expires=60&X-Goog-Signature=00", "")

	// Resumable through a signed URL.
	loc := e.want(201, "POST", "/xbkt/res", "", "X-Goog-Resumable", "start", "Content-Type", "r/t").Header.Get("Location")
	e.want(200, "PUT", loc, "resumed")
	eq(t, "resumable", e.want(200, "GET", "/xbkt/res", "").body, "resumed")

	// Multipart.
	r = e.want(200, "POST", "/xbkt/mpu?uploads", "")
	id := r.body[strings.Index(r.body, "<UploadId>")+10 : strings.Index(r.body, "</UploadId>")]
	p1 := strings.Repeat("p", minPart)
	t1 := e.want(200, "PUT", "/xbkt/mpu?partNumber=1&uploadId="+id, p1).Header.Get("ETag")
	t2 := e.want(200, "PUT", "/xbkt/mpu?partNumber=2&uploadId="+id, "tail").Header.Get("ETag")
	e.want(200, "GET", "/xbkt?uploads", "")
	parts := func(a, b string) string {
		return "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>" + a + "</ETag></Part><Part><PartNumber>2</PartNumber><ETag>" + b + "</ETag></Part></CompleteMultipartUpload>"
	}
	e.want(400, "POST", "/xbkt/mpu?uploadId="+id, parts(t2, t1))
	e.want(200, "POST", "/xbkt/mpu?uploadId="+id, parts(t1, t2))
	if e.want(200, "GET", "/xbkt/mpu", "").body != p1+"tail" {
		t.Error("multipart content differs")
	}
	e.want(404, "DELETE", "/xbkt/mpu?uploadId="+id, "")
	e.want(204, "DELETE", "/xbkt/mpu", "")
}

func TestPostPolicyForm(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	post := func(limit int) resp {
		var b bytes.Buffer
		mw := multipart.NewWriter(&b)
		policy := fmt.Sprintf(`{"expiration":"%s","conditions":[["content-length-range",0,%d]]}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339), limit)
		for k, v := range map[string]string{"key": "up/${filename}", "Content-Type": "f/t", "x-goog-meta-a": "b", "success_action_status": "201",
			"policy": base64.StdEncoding.EncodeToString([]byte(policy))} {
			mw.WriteField(k, v)
		}
		w, _ := mw.CreateFormFile("file", "n.txt")
		io.WriteString(w, "form data")
		mw.Close()
		return e.do("POST", "/bkt", b.String(), "Content-Type", mw.FormDataContentType())
	}
	eq(t, "too large", post(3).StatusCode, 400)
	eq(t, "created", post(100).StatusCode, 201)
	r := e.want(200, "GET", "/storage/v1/b/bkt/o/up%2Fn.txt", "")
	eq(t, "attrs", fmt.Sprint(r.m["contentType"], r.m["metadata"]), "f/tmap[a:b]")
}

func TestCORS(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", `"cors":[{"origin":["http://ok"],"method":["GET","PUT"],"responseHeader":["Content-Type"],"maxAgeSeconds":60}]`)
	r := e.want(200, "OPTIONS", "/bkt/o", "", "Origin", "http://ok", "Access-Control-Request-Method", "PUT")
	eq(t, "origin", r.Header.Get("Access-Control-Allow-Origin"), "http://ok")
	eq(t, "max age", r.Header.Get("Access-Control-Max-Age"), "60")
	r = e.want(200, "OPTIONS", "/bkt/o", "", "Origin", "http://no", "Access-Control-Request-Method", "PUT")
	eq(t, "foreign origin", r.Header.Get("Access-Control-Allow-Origin"), "")
	r = e.want(200, "OPTIONS", "/storage/v1/b/bkt/o/o", "", "Origin", "http://any", "Access-Control-Request-Method", "PUT")
	eq(t, "json api", r.Header.Get("Access-Control-Allow-Origin"), "http://any")
}

func TestFaults(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	e.put("bkt", "o", strings.Repeat("x", 5000))
	e.want(204, "POST", "/_emulator/faults", `{"method":"GET","path":"/o/o","status":503,"times":2}`)
	for _, code := range []int{503, 503, 200} {
		e.want(code, "GET", "/storage/v1/b/bkt/o/o", "")
	}
	e.want(204, "POST", "/_emulator/faults", `{"path":"/bkt/o","truncate":1000}`)
	res, err := http.Get(e.url + "/bkt/o")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if len(b) != 1000 || err == nil {
		t.Errorf("got %d bytes, err %v; want 1000 and an error", len(b), err)
	}
	e.want(400, "POST", "/_emulator/faults", `{"path":"x"}`)
	eq(t, "token", e.want(200, "POST", "/_emulator/token", "").m["token_type"], any("Bearer"))
}

func TestPersistence(t *testing.T) {
	dir := t.TempDir()
	e := start(t, dir)
	e.bucket("bkt", `"versioning":{"enabled":true},"labels":{"a":"b"}`)
	g1 := e.put("bkt", "o", "one").m["generation"].(string)
	e.put("bkt", "o", "two")
	e.put("bkt", "gone", "gone")
	g3 := e.want(200, "GET", "/storage/v1/b/bkt/o/gone", "").m["generation"].(string)
	e.want(204, "DELETE", "/storage/v1/b/bkt/o/gone?generation="+g3, "")
	before := e.want(200, "GET", "/storage/v1/b/bkt/o/o?projection=full", "")

	e2 := start(t, dir)
	after := e2.want(200, "GET", "/storage/v1/b/bkt/o/o?projection=full", "")
	eq(t, "object", strings.ReplaceAll(after.body, e2.url, ""), strings.ReplaceAll(before.body, e.url, ""))
	eq(t, "old version", e2.want(200, "GET", "/storage/v1/b/bkt/o/o?alt=media&generation="+g1, "").body, "one")
	eq(t, "soft deleted", names(e2.want(200, "GET", "/storage/v1/b/bkt/o?softDeleted=true", "")), []string{"gone"})
	e2.want(200, "POST", "/storage/v1/b/bkt/o/gone/restore?generation="+g3, "")
	eq(t, "restored", e2.want(200, "GET", "/bkt/gone", "").body, "gone")
	e2.want(204, "POST", "/_emulator/reset", "")
	e3 := start(t, dir)
	e3.want(404, "GET", "/storage/v1/b/bkt", "")
}

func TestConcurrentConditionalWrites(t *testing.T) {
	e := start(t, "")
	e.bucket("bkt", "")
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := range 20 {
		wg.Go(func() {
			req, _ := http.NewRequest("POST", e.url+"/upload/storage/v1/b/bkt/o?uploadType=media&name=lock&ifGenerationMatch=0", strings.NewReader(fmt.Sprint(i)))
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			res.Body.Close()
			if res.StatusCode == 200 {
				mu.Lock()
				wins++
				mu.Unlock()
			} else if res.StatusCode != 412 {
				t.Errorf("unexpected status %d", res.StatusCode)
			}
		})
	}
	wg.Wait()
	eq(t, "winners", wins, 1)
}
