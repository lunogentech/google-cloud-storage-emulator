package server

import (
	"cmp"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

const xmlns = "http://doc.s3.amazonaws.com/2006-03-01"

// Multipart upload responses use the S3 namespace, listings the older one.
const mpuNS = "http://s3.amazonaws.com/doc/2006-03-01/"

// xcall is one XML API request.
type xcall struct {
	*Server
	w                 http.ResponseWriter
	r                 *http.Request
	q                 url.Values
	bucket, object    string
	formKey, filename string // of a form upload
}

func (s *Server) serveXML(w http.ResponseWriter, r *http.Request, bucket, escapedObject string) {
	x := &xcall{Server: s, w: w, r: r, q: r.URL.Query(), bucket: bucket}
	var err error
	if x.object, err = url.PathUnescape(escapedObject); err != nil {
		x.fail(store.Invalid("Invalid object name."))
		return
	}
	// S3-compatible headers are aliases of the native ones.
	for k, v := range r.Header {
		if rest, ok := strings.CutPrefix(k, "X-Amz-"); ok && r.Header["X-Goog-"+rest] == nil {
			r.Header["X-Goog-"+rest] = v
		}
	}
	if done := x.cors(); done {
		return
	}
	if err := x.checkExpiry(); err != nil {
		x.fail(err)
		return
	}
	if err := x.route(); err != nil {
		x.fail(err)
	}
}

func (x *xcall) fail(err error) {
	e := asError(err)
	if e.Code == http.StatusNotModified || x.r.Method == http.MethodHead {
		x.w.WriteHeader(e.Code)
		return
	}
	type xmlError struct {
		XMLName xml.Name `xml:"Error"`
		Code    string
		Message string
		Details string `xml:",omitempty"`
	}
	msg := e.Message
	switch e.XMLCode {
	case "NoSuchKey":
		msg = "The specified key does not exist."
	case "":
		e.XMLCode = "InvalidArgument"
	}
	h := x.w.Header()
	h.Del("Content-Encoding")
	h.Del("Content-Disposition")
	x.send(e.Code, xmlError{Code: e.XMLCode, Message: msg, Details: e.Details})
}

func (x *xcall) send(code int, v any) {
	data, err := xml.Marshal(v)
	if err != nil {
		http.Error(x.w, err.Error(), http.StatusInternalServerError)
		return
	}
	h := x.w.Header()
	h.Set("Content-Type", "application/xml; charset=UTF-8")
	h.Set("Content-Length", strconv.Itoa(len(xml.Header)+len(data)))
	x.w.WriteHeader(code)
	io.WriteString(x.w, xml.Header)
	x.w.Write(data)
}

// cors applies the bucket's CORS configuration. It reports whether the request
// was a preflight that has been answered.
func (x *xcall) cors() bool {
	origin := x.r.Header.Get("Origin")
	preflight := x.r.Method == http.MethodOptions
	if origin == "" || x.bucket == "" {
		if preflight {
			x.w.WriteHeader(http.StatusOK)
		}
		return preflight
	}
	method := x.r.Method
	if preflight {
		method = x.r.Header.Get("Access-Control-Request-Method")
	}
	var rules []any
	if b, err := x.st.GetBucket(x.bucket, store.Conds{}); err == nil {
		rules, _ = b.Attrs["cors"].([]any)
	}
	matches := func(list any, v string) bool {
		l, _ := list.([]any)
		return slices.ContainsFunc(l, func(e any) bool { s, _ := e.(string); return s == "*" || strings.EqualFold(s, v) })
	}
	for _, r := range rules {
		m, _ := r.(map[string]any)
		if !matches(m["origin"], origin) || !matches(m["method"], method) {
			continue
		}
		h := x.w.Header()
		h.Add("Vary", "Origin")
		h.Set("Access-Control-Allow-Origin", origin)
		var headers []string
		l, _ := m["responseHeader"].([]any)
		for _, e := range l {
			headers = append(headers, fmt.Sprint(e))
		}
		if preflight {
			methods, _ := m["method"].([]any)
			var ms []string
			for _, e := range methods {
				ms = append(ms, fmt.Sprint(e))
			}
			h.Set("Access-Control-Allow-Methods", strings.Join(ms, ","))
			if len(headers) > 0 {
				h.Set("Access-Control-Allow-Headers", strings.Join(headers, ","))
			}
			if v := m["maxAgeSeconds"]; v != nil {
				h.Set("Access-Control-Max-Age", fmt.Sprint(v))
			}
		} else if len(headers) > 0 {
			h.Set("Access-Control-Expose-Headers", strings.Join(headers, ", "))
		}
		break
	}
	if preflight {
		x.w.WriteHeader(http.StatusOK)
	}
	return preflight
}

// checkExpiry rejects expired signed URLs. Signatures are not verified because
// the emulator does not know the signer's public key.
func (x *xcall) checkExpiry() error {
	var exp time.Time
	param := func(n string) string {
		if v := x.q.Get("X-Goog-" + n); v != "" {
			return v
		}
		return x.q.Get("X-Amz-" + n)
	}
	if v := param("Expires"); v != "" {
		t, err := time.Parse("20060102T150405Z", param("Date"))
		secs, err2 := strconv.Atoi(v)
		if err != nil || err2 != nil || secs < 0 || secs > 604800 {
			return &store.Error{Code: 400, XMLCode: "AuthenticationRequired", Message: "Invalid signed URL date or expiration."}
		}
		exp = t.Add(time.Duration(secs) * time.Second)
	} else if v := x.q.Get("Expires"); v != "" && x.q.Get("Signature") != "" {
		secs, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return store.Invalid("Invalid Expires parameter.")
		}
		exp = time.Unix(secs, 0)
	}
	if !exp.IsZero() && x.st.Now().After(exp) {
		return &store.Error{Code: 400, XMLCode: "ExpiredToken", Message: "The provided token has expired.",
			Details: "Request signature expired at: " + exp.UTC().Format(time.RFC3339)}
	}
	return nil
}

func (x *xcall) has(param string) bool { _, ok := x.q[param]; return ok }

func notImplemented(what string) error {
	return &store.Error{Code: 501, XMLCode: "NotImplemented", Message: what + " is not implemented by this emulator."}
}

func (x *xcall) route() error {
	m := x.r.Method
	if x.bucket == "" {
		if m == http.MethodGet {
			return x.listBuckets()
		}
		if m == http.MethodPost {
			return x.postPolicy()
		}
		return &store.Error{Code: 405, XMLCode: "MethodNotAllowed", Message: "The specified method is not allowed against this resource."}
	}
	if x.object == "" {
		return x.routeBucket(m)
	}
	for _, p := range []string{"acl", "tagging", "retention", "legal-hold"} {
		if x.has(p) {
			return notImplemented("XML API sub-resource ?" + p)
		}
	}
	switch m {
	case http.MethodGet, http.MethodHead:
		if x.has("uploadId") {
			return x.listParts()
		}
		return x.getObject()
	case http.MethodPut:
		switch {
		case x.has("upload_id"):
			return x.resumable()
		case x.has("partNumber"):
			return x.uploadPart()
		case x.has("compose"):
			return x.compose()
		case x.r.Header.Get("X-Goog-Copy-Source") != "":
			return x.copy()
		}
		return x.putObject()
	case http.MethodPost:
		switch {
		case x.has("upload_id"):
			return x.resumable()
		case x.has("uploads"):
			return x.startMultipart()
		case x.has("uploadId"):
			return x.completeMultipart()
		case strings.EqualFold(x.r.Header.Get("X-Goog-Resumable"), "start"):
			return x.startResumable()
		}
	case http.MethodDelete:
		if x.has("upload_id") {
			return x.resumable()
		}
		if x.has("uploadId") {
			return x.abortMultipart()
		}
		if err := x.st.DeleteObject(x.bucket, x.object, x.generation(), x.conds()); err != nil {
			return err
		}
		x.w.WriteHeader(http.StatusNoContent)
		return nil
	}
	return &store.Error{Code: 405, XMLCode: "MethodNotAllowed", Message: "The specified method is not allowed against this resource."}
}

func (x *xcall) generation() int64 {
	n, _ := strconv.ParseInt(x.q.Get("generation"), 10, 64)
	return n
}

func (x *xcall) conds() store.Conds {
	get := func(n string) *int64 {
		v, err := strconv.ParseInt(x.r.Header.Get("X-Goog-If-"+n), 10, 64)
		if err != nil {
			return nil
		}
		return &v
	}
	return store.Conds{GenMatch: get("Generation-Match"), MetaMatch: get("Metageneration-Match")}
}

// ---- service and buckets ----

func (x *xcall) listBuckets() error {
	type bucket struct{ Name, CreationDate string }
	var out struct {
		XMLName xml.Name `xml:"ListAllMyBucketsResult"`
		NS      string   `xml:"xmlns,attr"`
		Owner   struct{ ID string }
		Buckets []bucket `xml:"Buckets>Bucket"`
	}
	out.NS, out.Owner.ID = xmlns, store.OwnerEntity
	for _, b := range x.st.ListBuckets(x.r.Header.Get("X-Goog-Project-Id"), "", false) {
		out.Buckets = append(out.Buckets, bucket{b.Name, discovery.FormatTime(b.Created)})
	}
	x.send(200, out)
	return nil
}

func (x *xcall) routeBucket(m string) error {
	switch m {
	case http.MethodPut:
		for p := range x.q {
			if !strings.HasPrefix(p, "X-") {
				return notImplemented("XML API sub-resource ?" + p)
			}
		}
		var cfg struct {
			LocationConstraint string
			StorageClass       string
		}
		data, err := readAllLimited(x.r.Body)
		if err != nil {
			return err
		}
		if len(data) > 0 {
			if err := xml.Unmarshal(data, &cfg); err != nil {
				return &store.Error{Code: 400, XMLCode: "MalformedXML", Message: "The XML you provided was not well-formed or did not validate against our published schema."}
			}
		}
		a := store.Attrs{}
		if cfg.LocationConstraint != "" {
			a["location"] = cfg.LocationConstraint
		}
		if cfg.StorageClass != "" {
			a["storageClass"] = cfg.StorageClass
		}
		if _, err := x.createBucket(x.r.Header.Get("X-Goog-Project-Id"), x.bucket, a, cannedACL(x.r.Header), ""); err != nil {
			return err
		}
		x.w.WriteHeader(http.StatusOK)
		return nil
	case http.MethodDelete:
		if err := x.st.DeleteBucket(x.bucket, x.conds()); err != nil {
			return err
		}
		x.w.WriteHeader(http.StatusNoContent)
		return nil
	case http.MethodPost:
		return x.postPolicy()
	case http.MethodGet, http.MethodHead:
	default:
		return &store.Error{Code: 405, XMLCode: "MethodNotAllowed", Message: "The specified method is not allowed against this resource."}
	}
	b, err := x.st.GetBucket(x.bucket, x.conds())
	if err != nil {
		return err
	}
	x.w.Header().Set("X-Goog-Metageneration", itoa(b.Metageneration))
	if m == http.MethodHead {
		x.w.Header().Set("X-Goog-Storage-Class", b.Attrs.Str("storageClass"))
		x.w.Header().Set("X-Goog-Bucket-Location", b.Attrs.Str("location"))
		x.w.WriteHeader(http.StatusOK)
		return nil
	}
	switch {
	case x.has("location"):
		x.send(200, struct {
			XMLName xml.Name `xml:"LocationConstraint"`
			NS      string   `xml:"xmlns,attr"`
			V       string   `xml:",chardata"`
		}{NS: xmlns, V: b.Attrs.Str("location")})
		return nil
	case x.has("versioning"):
		status := ""
		if b.Versioned() {
			status = "Enabled"
		} else if b.Attrs["versioning"] != nil {
			status = "Suspended"
		}
		x.send(200, struct {
			XMLName xml.Name `xml:"VersioningConfiguration"`
			NS      string   `xml:"xmlns,attr"`
			Status  string   `xml:",omitempty"`
		}{NS: xmlns, Status: status})
		return nil
	case x.has("uploads"):
		return x.listUploads()
	}
	for _, p := range []string{"acl", "cors", "lifecycle", "logging", "website", "tagging", "encryption", "storageClass", "billing", "defaultObjectAcl", "object-lock"} {
		if x.has(p) {
			return notImplemented("XML API sub-resource ?" + p)
		}
	}
	return x.listObjects()
}

func (x *xcall) listObjects() error {
	type item struct {
		Key                        string
		Generation, MetaGeneration int64
		IsLatest                   *bool `xml:",omitempty"`
		LastModified, ETag         string
		Size                       int64
		StorageClass               string `xml:",omitempty"`
	}
	type prefix struct{ Prefix string }
	var out struct {
		XMLName               xml.Name
		NS                    string `xml:"xmlns,attr"`
		Name, Prefix          string
		Marker                *string `xml:",omitempty"`
		NextMarker            string  `xml:",omitempty"`
		StartAfter            string  `xml:",omitempty"`
		ContinuationToken     string  `xml:",omitempty"`
		NextContinuationToken string  `xml:",omitempty"`
		NextGenerationMarker  string  `xml:",omitempty"`
		KeyCount              *int    `xml:",omitempty"`
		MaxKeys               int
		Delimiter             string `xml:",omitempty"`
		EncodingType          string `xml:",omitempty"`
		IsTruncated           bool
		Contents              []item
		Version               []item
		CommonPrefixes        []prefix
	}
	out.XMLName.Local, out.NS = "ListBucketResult", xmlns
	q := store.ListQuery{Prefix: x.q.Get("prefix"), Delimiter: x.q.Get("delimiter"), Max: 1000, Versions: x.has("versions")}
	out.Name, out.Prefix, out.Delimiter = x.bucket, q.Prefix, q.Delimiter
	if v := x.q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return store.Invalid("Invalid argument.")
		}
		q.Max = min(n, 1000)
	}
	out.MaxKeys = q.Max
	v2 := x.q.Get("list-type") == "2"
	var err error
	if v2 {
		out.StartAfter, out.ContinuationToken = x.q.Get("start-after"), x.q.Get("continuation-token")
		if q.AfterName, _, err = decodeToken(out.ContinuationToken); err != nil {
			return err
		}
		if q.AfterName == "" {
			q.AfterName = out.StartAfter
		}
	} else {
		m := x.q.Get("marker") + x.q.Get("key-marker")
		out.Marker, q.AfterName = &m, m
		q.AfterGen, _ = strconv.ParseInt(x.q.Get("generation-marker"), 10, 64)
	}
	enc := func(s string) string { return s }
	if x.q.Get("encoding-type") == "url" {
		out.EncodingType = "url"
		enc = func(s string) string { return strings.ReplaceAll(escape(s), "%2F", "/") }
	}
	res, err := x.st.List(x.bucket, q)
	if err != nil {
		return err
	}
	out.IsTruncated = res.More
	if res.More {
		if v2 {
			out.NextContinuationToken = encodeToken(res.NextName, 0)
		} else {
			out.NextMarker = res.NextName
			if q.Versions {
				out.NextGenerationMarker = itoa(res.NextGen)
			}
		}
	}
	for _, o := range res.Items {
		it := item{Key: enc(o.Name), Generation: o.Generation, MetaGeneration: o.Metageneration, LastModified: discovery.FormatTime(o.Updated), ETag: xmlETag(o), Size: o.Size}
		if q.Versions {
			latest := o.Deleted.IsZero()
			it.IsLatest = &latest
			out.Version = append(out.Version, it)
		} else {
			out.Contents = append(out.Contents, it)
		}
	}
	for _, p := range res.Prefixes {
		out.CommonPrefixes = append(out.CommonPrefixes, prefix{enc(p)})
	}
	if v2 {
		n := len(res.Items) + len(res.Prefixes)
		out.KeyCount = &n
	}
	x.send(200, out)
	return nil
}

// ---- objects ----

func (x *xcall) getObject() error {
	o, body, err := x.st.OpenObject(x.bucket, x.object, x.generation(), x.conds())
	if err != nil {
		return err
	}
	defer body.Close()
	etag := xmlETag(o)
	h := x.w.Header()
	h.Set("ETag", etag)
	h.Set("Last-Modified", o.Updated.UTC().Format(http.TimeFormat))
	has := func(name string) bool {
		return slices.ContainsFunc(strings.Split(x.r.Header.Get(name), ","), func(v string) bool {
			v = strings.TrimPrefix(strings.TrimSpace(v), "W/")
			return v == "*" || strings.Trim(v, `"`) == strings.Trim(etag, `"`)
		})
	}
	mod := o.Updated.Truncate(time.Second)
	if v := x.r.Header.Get("If-Match"); v != "" {
		if !has("If-Match") {
			return store.PreconditionFailed()
		}
	} else if t, err := http.ParseTime(x.r.Header.Get("If-Unmodified-Since")); err == nil && mod.After(t) {
		return store.PreconditionFailed()
	}
	if v := x.r.Header.Get("If-None-Match"); v != "" {
		if has("If-None-Match") {
			return store.NotModified
		}
	} else if t, err := http.ParseTime(x.r.Header.Get("If-Modified-Since")); err == nil && !mod.After(t) {
		return store.NotModified
	}
	return x.sendObject(x.w, x.r, o, body, true)
}

func cannedACL(h http.Header) string { return strings.ReplaceAll(h.Get("X-Goog-Acl"), "-", "") }

// put describes an object from native XML API headers.
func (x *xcall) put(h http.Header) (store.Put, error) {
	attrs := store.Attrs{}
	for name, attr := range map[string]string{"Content-Type": "contentType", "Cache-Control": "cacheControl", "Content-Disposition": "contentDisposition",
		"Content-Encoding": "contentEncoding", "Content-Language": "contentLanguage", "X-Goog-Storage-Class": "storageClass"} {
		if v := h.Get(name); v != "" {
			attrs[attr] = v
		}
	}
	if v := h.Get("X-Goog-Custom-Time"); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			return store.Put{}, store.Invalid("Invalid x-goog-custom-time.")
		}
		attrs["customTime"] = discovery.FormatTime(t)
	}
	if mode, until := h.Get("X-Goog-Object-Lock-Mode"), h.Get("X-Goog-Object-Lock-Retain-Until-Date"); mode != "" || until != "" {
		t, err := time.Parse(time.RFC3339Nano, until)
		name := map[string]string{"GOVERNANCE": "Unlocked", "COMPLIANCE": "Locked"}[mode]
		if err != nil || name == "" {
			return store.Put{}, store.Invalid("x-goog-object-lock-mode and x-goog-object-lock-retain-until-date must both be valid.")
		}
		attrs["retention"] = map[string]any{"mode": name, "retainUntilTime": discovery.FormatTime(t)}
		b, err := x.st.GetBucket(x.bucket, store.Conds{})
		if err != nil {
			return store.Put{}, err
		}
		if err := (&call{Server: x.Server, w: x.w, r: x.r, q: x.q}).checkRetention(b, attrs, nil); err != nil {
			return store.Put{}, err
		}
	}
	meta := map[string]any{}
	for k, v := range h {
		if name, ok := strings.CutPrefix(k, "X-Goog-Meta-"); ok {
			meta[strings.ToLower(name)] = strings.Join(v, ",")
		}
	}
	if len(meta) > 0 {
		attrs["metadata"] = meta
	}
	key, err := encryptionKey(h, "X-Goog-")
	p := store.Put{Bucket: x.bucket, Name: x.object, Attrs: attrs, KeySHA256: key, KMSKey: h.Get("X-Goog-Encryption-Kms-Key-Name"),
		PredefinedACL: cannedACL(h), Conds: x.conds()}
	if err != nil {
		return p, err
	}
	return p, x.st.CheckPut(p)
}

func (x *xcall) stored(o *store.Object) {
	h := x.w.Header()
	h.Set("ETag", xmlETag(o))
	h.Set("X-Goog-Generation", itoa(o.Generation))
	h.Set("X-Goog-Metageneration", itoa(o.Metageneration))
	h.Set("X-Goog-Stored-Content-Length", itoa(o.Size))
	h["X-Goog-Hash"] = []string{"crc32c=" + crcString(o.CRC32C)}
	if o.MD5 != nil {
		h.Add("X-Goog-Hash", "md5="+base64.StdEncoding.EncodeToString(o.MD5))
	}
}

func (x *xcall) putObject() error {
	p, err := x.put(x.r.Header)
	if err != nil {
		return err
	}
	var sums checksums
	sums.addHeader(x.r.Header)
	if p.Blob, err = x.receive(x.r.Body, sums); err != nil {
		return err
	}
	o, err := x.st.PutObject(p)
	if err != nil {
		return err
	}
	x.stored(o)
	x.w.WriteHeader(http.StatusOK)
	return nil
}

func (x *xcall) copy() error {
	h := x.r.Header
	src := strings.TrimPrefix(h.Get("X-Goog-Copy-Source"), "/")
	sb, so, _ := strings.Cut(src, "/")
	so, err := url.PathUnescape(so)
	if err != nil || so == "" {
		return store.Invalid("Invalid copy source.")
	}
	gen, _ := strconv.ParseInt(h.Get("X-Goog-Copy-Source-Generation"), 10, 64)
	key, err := encryptionKey(h, "X-Goog-Copy-Source-")
	if err != nil {
		return err
	}
	p, err := x.put(h)
	if err != nil {
		return err
	}
	given := p.Attrs
	_, o, err := x.st.Copy(store.Source{Bucket: sb, Name: so, Generation: gen, KeySHA256: key}, p, func(o *store.Object, p *store.Put) (bool, error) {
		if !strings.EqualFold(h.Get("X-Goog-Metadata-Directive"), "REPLACE") {
			p.Attrs = copyAttrs(o, nil, false)
			if v := given["storageClass"]; v != nil {
				p.Attrs["storageClass"] = v
			}
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	x.stored(o)
	x.send(200, struct {
		XMLName            xml.Name `xml:"CopyObjectResult"`
		LastModified, ETag string
	}{LastModified: discovery.FormatTime(o.Updated), ETag: xmlETag(o)})
	return nil
}

func (x *xcall) compose() error {
	var req struct {
		Component []struct {
			Name              string
			Generation        int64
			IfGenerationMatch *int64
		}
	}
	if err := xml.NewDecoder(io.LimitReader(x.r.Body, maxJSONBody)).Decode(&req); err != nil || len(req.Component) == 0 || len(req.Component) > 32 {
		return store.Invalid("A compose request needs between 1 and 32 components.")
	}
	p, err := x.put(x.r.Header)
	if err != nil {
		return err
	}
	var srcs []store.ComposeSource
	for _, c := range req.Component {
		srcs = append(srcs, store.ComposeSource{Name: c.Name, Generation: c.Generation, GenMatch: c.IfGenerationMatch})
	}
	o, err := x.st.Compose(p, srcs, false)
	if err != nil {
		return err
	}
	x.stored(o)
	x.w.WriteHeader(http.StatusOK)
	return nil
}

func (x *xcall) startResumable() error {
	p, err := x.put(x.r.Header)
	if err != nil {
		return err
	}
	id, _, err := x.newSession(p, checksums{}, -1)
	if err != nil {
		return err
	}
	x.w.Header().Set("Location", x.baseURL(x.r)+x.r.URL.EscapedPath()+"?upload_id="+id)
	x.w.Header().Set("X-GUploader-UploadID", id)
	x.w.WriteHeader(http.StatusCreated)
	return nil
}

func (x *xcall) resumable() error {
	ses, err := x.session(x.q.Get("upload_id"))
	if err != nil {
		return err
	}
	o, err := x.feed(ses, x.w, x.r)
	if err != nil || o == nil {
		return err
	}
	x.stored(o)
	x.w.WriteHeader(http.StatusOK)
	return nil
}

// meets evaluates an exact or starts-with condition of a policy document.
func (x *xcall) meets(cond any, form http.Header) bool {
	field := func(name string) string {
		switch strings.ToLower(name) {
		case "bucket":
			return x.bucket
		case "key":
			return x.formKey
		}
		return form.Get(name)
	}
	switch c := cond.(type) {
	case map[string]any:
		for name, want := range c {
			if got := field(name); got != fmt.Sprint(want) && got != strings.ReplaceAll(fmt.Sprint(want), "${filename}", x.filename) {
				return false
			}
		}
		return true
	case []any:
		if len(c) != 3 {
			return false
		}
		name, ok := strings.CutPrefix(fmt.Sprint(c[1]), "$")
		if !ok {
			return false
		}
		switch c[0] {
		case "eq":
			return x.meets(map[string]any{name: c[2]}, form)
		case "starts-with":
			return strings.HasPrefix(field(name), fmt.Sprint(c[2]))
		}
	}
	return false
}

// postPolicy handles HTML form uploads.
func (x *xcall) postPolicy() error {
	mr, err := x.r.MultipartReader()
	if err != nil {
		return store.Invalid("POST requires exactly one multipart/form-data body.")
	}
	form := http.Header{}
	var file *multipart.Part
	for file == nil {
		part, err := mr.NextPart()
		if err != nil {
			return store.Invalid("POST requires exactly one file upload per request.")
		}
		if part.FormName() == "file" {
			file = part
			break
		}
		v, err := readAllLimited(part)
		if err != nil {
			return err
		}
		form.Add(part.FormName(), string(v))
	}
	x.filename = file.FileName()
	x.formKey = strings.ReplaceAll(form.Get("key"), "${filename}", x.filename)
	x.object = x.formKey
	if x.bucket == "" { // posted to the root, like the form of a V2 policy
		x.bucket, x.object, _ = strings.Cut(x.formKey, "/")
		if _, err := x.st.GetBucket(x.bucket, store.Conds{}); err != nil {
			return err
		}
	}
	if x.object == "" {
		return store.Invalid("Bucket POST must contain a field named 'key'.")
	}
	minSize, maxSize := int64(0), int64(-1)
	if v := form.Get("policy"); v != "" {
		var policy struct {
			Expiration time.Time
			Conditions []any
		}
		violated := &store.Error{Code: 400, XMLCode: "InvalidPolicyDocument", Message: "The content of the form does not meet the conditions specified in the policy document."}
		raw, err := base64.StdEncoding.DecodeString(v)
		if err != nil || json.Unmarshal(raw, &policy) != nil {
			return violated
		}
		if x.st.Now().After(policy.Expiration) {
			return &store.Error{Code: 400, XMLCode: "ExpiredToken", Message: "The provided token has expired."}
		}
		for _, c := range policy.Conditions {
			if l, ok := c.([]any); ok && len(l) == 3 && l[0] == "content-length-range" {
				lo, _ := l[1].(float64)
				hi, _ := l[2].(float64)
				minSize, maxSize = int64(lo), int64(hi)
			} else if !x.meets(c, form) {
				return violated
			}
		}
	}
	p, err := x.put(form)
	if err != nil {
		return err
	}
	if p.PredefinedACL == "" {
		p.PredefinedACL = strings.ReplaceAll(form.Get("acl"), "-", "")
	}
	if p.Blob, err = x.receive(file, checksums{}); err != nil {
		return err
	}
	if p.Blob.Size < minSize || maxSize >= 0 && p.Blob.Size > maxSize {
		small := p.Blob.Size < minSize
		x.st.Discard(p.Blob)
		if small {
			return &store.Error{Code: 400, XMLCode: "EntityTooSmall", Message: "Your proposed upload is smaller than the minimum object size specified in your Policy Document."}
		}
		return &store.Error{Code: 400, XMLCode: "EntityTooLarge", Message: "Your proposed upload exceeds the maximum allowed object size."}
	}
	o, err := x.st.PutObject(p)
	if err != nil {
		return err
	}
	x.stored(o)
	loc := x.baseURL(x.r) + "/" + x.bucket + "/" + escape(o.Name)
	if v := form.Get("success_action_redirect"); v != "" {
		if u, err := url.Parse(v); err == nil {
			q := u.Query()
			q.Set("bucket", x.bucket)
			q.Set("key", o.Name)
			q.Set("etag", xmlETag(o))
			u.RawQuery = q.Encode()
			x.w.Header().Set("Location", u.String())
			x.w.WriteHeader(http.StatusSeeOther)
			return nil
		}
	}
	x.w.Header().Set("Location", loc)
	switch form.Get("success_action_status") {
	case "200":
		x.w.WriteHeader(http.StatusOK)
	case "201":
		x.send(201, struct {
			XMLName                     xml.Name `xml:"PostResponse"`
			Location, Bucket, Key, ETag string
		}{Location: loc, Bucket: x.bucket, Key: o.Name, ETag: xmlETag(o)})
	default:
		x.w.WriteHeader(http.StatusNoContent)
	}
	return nil
}

// ---- XML multipart uploads ----

type mpu struct {
	created time.Time
	put     store.Put
	mu      sync.Mutex
	parts   map[int]*mpuPart
	closed  bool
}

type mpuPart struct {
	blob *store.Blob
	at   time.Time
}

func (p *mpuPart) etag() string { return `"` + hex.EncodeToString(p.blob.MD5) + `"` }

const minPart = 5 << 20

func (x *xcall) startMultipart() error {
	p, err := x.put(x.r.Header)
	if err != nil {
		return err
	}
	id := store.RandomHex(32)
	x.mu.Lock()
	x.mpus[id] = &mpu{created: x.st.Now(), put: p, parts: map[int]*mpuPart{}}
	x.mu.Unlock()
	x.send(200, struct {
		XMLName               xml.Name `xml:"InitiateMultipartUploadResult"`
		NS                    string   `xml:"xmlns,attr"`
		Bucket, Key, UploadId string
	}{NS: mpuNS, Bucket: x.bucket, Key: x.object, UploadId: id})
	return nil
}

func (x *xcall) mpu() (string, *mpu, error) {
	id := x.q.Get("uploadId")
	x.mu.Lock()
	defer x.mu.Unlock()
	if m := x.mpus[id]; m != nil && m.put.Bucket == x.bucket && m.put.Name == x.object {
		return id, m, nil
	}
	return "", nil, noUpload()
}

func noUpload() error {
	return &store.Error{Code: 404, XMLCode: "NoSuchUpload", Message: "The requested upload was not found."}
}

func (x *xcall) uploadPart() error {
	_, m, err := x.mpu()
	if err != nil {
		return err
	}
	n, err := strconv.Atoi(x.q.Get("partNumber"))
	if err != nil || n < 1 || n > 10000 {
		return store.Invalid("Part number must be an integer between 1 and 10000, inclusive.")
	}
	if x.r.Header.Get("X-Goog-Copy-Source") != "" {
		return notImplemented("Copying an object into a part")
	}
	var sums checksums
	sums.addHeader(x.r.Header)
	b, err := x.receive(x.r.Body, sums)
	if err != nil {
		return err
	}
	part := &mpuPart{b, x.st.Now()}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		x.st.Discard(b)
		return noUpload()
	}
	if old := m.parts[n]; old != nil {
		x.st.Discard(old.blob)
	}
	m.parts[n] = part
	h := x.w.Header()
	h.Set("ETag", part.etag())
	h["X-Goog-Hash"] = []string{"crc32c=" + crcString(b.CRC32C), "md5=" + base64.StdEncoding.EncodeToString(b.MD5)}
	x.w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Server) discardMPU(m *mpu) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.closed = true
	for _, p := range m.parts {
		s.st.Discard(p.blob)
	}
}

// closeMPU removes the upload and frees its parts. m.mu must be held.
func (x *xcall) closeMPU(id string, m *mpu) {
	m.closed = true
	for _, p := range m.parts {
		x.st.Discard(p.blob)
	}
	x.mu.Lock()
	delete(x.mpus, id)
	x.mu.Unlock()
}

func (x *xcall) completeMultipart() error {
	id, m, err := x.mpu()
	if err != nil {
		return err
	}
	var req struct {
		Part []struct {
			PartNumber int
			ETag       string
		}
	}
	if err := xml.NewDecoder(io.LimitReader(x.r.Body, maxJSONBody)).Decode(&req); err != nil || len(req.Part) == 0 {
		return &store.Error{Code: 400, XMLCode: "MalformedXML", Message: "The XML you provided was not well-formed or did not validate against our published schema."}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return noUpload()
	}
	var readers []io.Reader
	for i, p := range req.Part {
		if i > 0 && p.PartNumber <= req.Part[i-1].PartNumber {
			return &store.Error{Code: 400, XMLCode: "InvalidPartOrder", Message: "The list of parts was not in ascending order."}
		}
		part := m.parts[p.PartNumber]
		if part == nil || strings.Trim(p.ETag, `"`) != strings.Trim(part.etag(), `"`) {
			return &store.Error{Code: 400, XMLCode: "InvalidPart", Message: "One or more of the specified parts could not be found or had a mismatched ETag."}
		}
		if i < len(req.Part)-1 && part.blob.Size < minPart {
			return &store.Error{Code: 400, XMLCode: "EntityTooSmall", Message: "Your proposed upload is smaller than the minimum allowed object size."}
		}
		r, err := x.st.OpenBlob(part.blob)
		if err != nil {
			return err
		}
		defer r.Close()
		readers = append(readers, r)
	}
	blob, err := x.receive(io.MultiReader(readers...), checksums{})
	if err != nil {
		return err
	}
	blob.MD5 = nil
	p := m.put
	p.Blob = blob
	o, err := x.st.PutObject(p)
	if err != nil {
		return err
	}
	x.closeMPU(id, m)
	x.stored(o)
	x.send(200, struct {
		XMLName                     xml.Name `xml:"CompleteMultipartUploadResult"`
		NS                          string   `xml:"xmlns,attr"`
		Location, Bucket, Key, ETag string
	}{NS: mpuNS, Location: x.baseURL(x.r) + "/" + x.bucket + "/" + escape(x.object), Bucket: x.bucket, Key: x.object, ETag: xmlETag(o)})
	return nil
}

func (x *xcall) abortMultipart() error {
	id, m, err := x.mpu()
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return noUpload()
	}
	x.closeMPU(id, m)
	x.w.WriteHeader(http.StatusNoContent)
	return nil
}

// limit reads a page size of the multipart listings.
func (x *xcall) limit(param string) (int, error) {
	v := x.q.Get(param)
	if v == "" {
		return 1000, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, store.Invalid("Invalid argument.")
	}
	return min(n, 1000), nil
}

// class is the storage class the finished upload will have.
func (m *mpu) class(b *store.Bucket) string {
	return cmp.Or(m.put.Attrs.Str("storageClass"), b.Attrs.Str("storageClass"))
}

func (x *xcall) listParts() error {
	id, m, err := x.mpu()
	if err != nil {
		return err
	}
	b, err := x.st.GetBucket(x.bucket, store.Conds{})
	if err != nil {
		return err
	}
	type part struct {
		PartNumber         int
		LastModified, ETag string
		Size               int64
	}
	var out struct {
		XMLName               xml.Name `xml:"ListPartsResult"`
		NS                    string   `xml:"xmlns,attr"`
		Bucket, Key, UploadId string
		StorageClass          string
		PartNumberMarker      int
		NextPartNumberMarker  int `xml:",omitempty"`
		MaxParts              int
		IsTruncated           bool
		Part                  []part
	}
	out.NS, out.Bucket, out.Key, out.UploadId, out.StorageClass = mpuNS, x.bucket, x.object, id, m.class(b)
	if out.MaxParts, err = x.limit("max-parts"); err != nil {
		return err
	}
	if v := x.q.Get("part-number-marker"); v != "" {
		if out.PartNumberMarker, err = strconv.Atoi(v); err != nil {
			return store.Invalid("Invalid argument.")
		}
	}
	m.mu.Lock()
	for _, n := range slices.Sorted(maps.Keys(m.parts)) {
		if n <= out.PartNumberMarker {
			continue
		}
		if len(out.Part) == out.MaxParts {
			out.IsTruncated = true
			break
		}
		p := m.parts[n]
		out.Part = append(out.Part, part{n, discovery.FormatTime(p.at), p.etag(), p.blob.Size})
		out.NextPartNumberMarker = n
	}
	m.mu.Unlock()
	if !out.IsTruncated {
		out.NextPartNumberMarker = 0
	}
	x.send(200, out)
	return nil
}

func (x *xcall) listUploads() error {
	b, err := x.st.GetBucket(x.bucket, store.Conds{})
	if err != nil {
		return err
	}
	type upload struct{ Key, UploadId, StorageClass, Initiated string }
	type prefix struct{ Prefix string }
	var out struct {
		XMLName                   xml.Name `xml:"ListMultipartUploadsResult"`
		NS                        string   `xml:"xmlns,attr"`
		Bucket                    string
		KeyMarker, UploadIdMarker string
		NextKeyMarker             string `xml:",omitempty"`
		NextUploadIdMarker        string `xml:",omitempty"`
		Delimiter                 string `xml:",omitempty"`
		Prefix                    string `xml:",omitempty"`
		EncodingType              string `xml:",omitempty"`
		MaxUploads                int
		IsTruncated               bool
		Upload                    []upload
		CommonPrefixes            []prefix
	}
	enc := func(s string) string { return s }
	if x.q.Get("encoding-type") == "url" {
		out.EncodingType = "url"
		enc = func(s string) string { return strings.ReplaceAll(escape(s), "%2F", "/") }
	}
	pre, delim, keyMarker, idMarker := x.q.Get("prefix"), x.q.Get("delimiter"), x.q.Get("key-marker"), x.q.Get("upload-id-marker")
	if keyMarker == "" {
		idMarker = ""
	}
	out.NS, out.Bucket, out.Prefix, out.Delimiter, out.KeyMarker, out.UploadIdMarker = mpuNS, x.bucket, enc(pre), enc(delim), enc(keyMarker), idMarker
	if out.MaxUploads, err = x.limit("max-uploads"); err != nil {
		return err
	}
	var all []upload
	x.mu.Lock()
	for id, m := range x.mpus {
		if m.put.Bucket == x.bucket && strings.HasPrefix(m.put.Name, pre) {
			all = append(all, upload{m.put.Name, id, m.class(b), discovery.FormatTime(m.created)})
		}
	}
	x.mu.Unlock()
	slices.SortFunc(all, func(a, b upload) int {
		return cmp.Or(strings.Compare(a.Key, b.Key), strings.Compare(a.UploadId, b.UploadId))
	})
	lastKey, lastID := "", ""
	for _, u := range all {
		group := ""
		if delim != "" {
			if i := strings.Index(u.Key[len(pre):], delim); i >= 0 {
				group = u.Key[:len(pre)+i+len(delim)]
			}
		}
		if group != "" && (group == lastKey || group <= keyMarker) {
			continue // already listed, here or on an earlier page
		}
		if group == "" && (u.Key < keyMarker || u.Key == keyMarker && (idMarker == "" || u.UploadId <= idMarker)) {
			continue
		}
		if len(out.Upload)+len(out.CommonPrefixes) == out.MaxUploads {
			out.IsTruncated = true
			break
		}
		if group != "" {
			out.CommonPrefixes = append(out.CommonPrefixes, prefix{enc(group)})
			lastKey, lastID = group, ""
			continue
		}
		lastKey, lastID = u.Key, u.UploadId
		u.Key = enc(u.Key)
		out.Upload = append(out.Upload, u)
	}
	if out.IsTruncated {
		out.NextKeyMarker, out.NextUploadIdMarker = enc(lastKey), lastID
	}
	x.send(200, out)
	return nil
}
