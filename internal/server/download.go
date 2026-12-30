package server

import (
	"compress/gzip"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

func (c *call) download(bucket, name string, gen int64) (any, error) {
	o, body, err := c.st.OpenObject(bucket, name, gen, c.conds("if"))
	if err != nil {
		return nil, err
	}
	defer body.Close()
	if err := c.checkETag(o.ETag()); err != nil {
		return nil, err
	}
	c.w.Header().Set("ETag", o.ETag())
	return written, c.sendObject(c.w, c.r, o, body, false)
}

func xmlETag(o *store.Object) string {
	if o.MD5 != nil {
		return `"` + hex.EncodeToString(o.MD5) + `"`
	}
	return `"-` + o.ETag() + `"`
}

type byteRange struct{ start, end int64 } // end is exclusive

// parseRange parses a single byte range. ok is false when the header must be
// ignored; satisfiable is false when it yields a 416.
func parseRange(v string, size int64) (r byteRange, ok, satisfiable bool) {
	spec, found := strings.CutPrefix(strings.TrimSpace(v), "bytes=")
	a, b, dash := strings.Cut(spec, "-")
	if !found || !dash || strings.Contains(spec, ",") {
		return r, false, false
	}
	if a == "" {
		n, err := strconv.ParseInt(b, 10, 64)
		if err != nil || n < 0 {
			return r, false, false
		}
		return byteRange{max(0, size-n), size}, true, n > 0 && size > 0
	}
	start, err := strconv.ParseInt(a, 10, 64)
	if err != nil {
		return r, false, false
	}
	end := size
	if b != "" {
		last, err := strconv.ParseInt(b, 10, 64)
		if err != nil || last < start {
			return r, false, false
		}
		end = min(size, last+1)
	}
	return byteRange{start, end}, true, start < size
}

func acceptsGzip(r *http.Request) bool {
	for _, v := range strings.Split(strings.Join(r.Header.Values("Accept-Encoding"), ","), ",") {
		enc, q, _ := strings.Cut(strings.TrimSpace(v), ";")
		if strings.EqualFold(strings.TrimSpace(enc), "gzip") && strings.ReplaceAll(q, " ", "") != "q=0" {
			return true
		}
	}
	return false
}

// sendObject writes an object's content. xml selects the XML API's header
// dialect; the caller has already set the ETag.
func (s *Server) sendObject(w http.ResponseWriter, r *http.Request, o *store.Object, body store.BlobReader, xml bool) error {
	key, err := encryptionKey(r.Header, "X-Goog-")
	if err != nil {
		return err
	}
	if err := o.CheckKey(key); err != nil {
		return err
	}
	h := w.Header()
	set := func(name, attr, def string) {
		if v := o.Attrs.Str(attr); v != "" {
			def = v
		}
		if def != "" {
			h.Set(name, def)
		}
	}
	set("Content-Type", "contentType", "application/octet-stream")
	set("Content-Language", "contentLanguage", "")
	if xml {
		set("Cache-Control", "cacheControl", "private, max-age=0")
		set("Content-Disposition", "contentDisposition", "")
		h.Set("Accept-Ranges", "bytes")
	} else {
		set("Cache-Control", "cacheControl", "private, max-age=0, must-revalidate")
		set("Content-Disposition", "contentDisposition", "attachment")
	}
	for param, name := range map[string]string{"response-content-type": "Content-Type", "response-content-disposition": "Content-Disposition"} {
		if v := r.URL.Query().Get(param); v != "" {
			h.Set(name, v)
		}
	}
	h.Set("Last-Modified", o.Updated.UTC().Format(http.TimeFormat))
	h.Set("X-Goog-Generation", itoa(o.Generation))
	h.Set("X-Goog-Metageneration", itoa(o.Metageneration))
	h.Set("X-Goog-Storage-Class", o.Attrs.Str("storageClass"))
	stored := o.Attrs.Str("contentEncoding")
	h.Set("X-Goog-Stored-Content-Encoding", "identity")
	if stored != "" {
		h.Set("X-Goog-Stored-Content-Encoding", stored)
	}
	h.Set("X-Goog-Stored-Content-Length", itoa(o.Size))
	if o.ComponentCount > 0 {
		h.Set("X-Goog-Component-Count", strconv.Itoa(o.ComponentCount))
	}
	if o.KeySHA256 != "" {
		h.Set("X-Goog-Encryption-Algorithm", "AES256")
		h.Set("X-Goog-Encryption-Key-Sha256", o.KeySHA256)
	}
	if o.KMSKey != "" {
		h.Set("X-Goog-Encryption-Kms-Key-Name", o.KMSKey)
	}
	if t := o.Attrs.Str("customTime"); t != "" {
		h.Set("X-Goog-Custom-Time", t)
	}
	meta, _ := o.Attrs["metadata"].(map[string]any)
	for k, v := range meta {
		h["X-Goog-Meta-"+http.CanonicalHeaderKey(k)] = []string{fmt.Sprint(v)}
	}

	hashes := []string{"crc32c=" + crcString(o.CRC32C)}
	if o.MD5 != nil {
		hashes = append(hashes, "md5="+base64.StdEncoding.EncodeToString(o.MD5))
	}
	rng := r.Header.Get("Range")
	if xml {
		h["X-Goog-Hash"] = hashes
	} else if rg, partial, _ := parseRange(rng, o.Size); !partial || rg.end-rg.start == o.Size {
		h.Set("X-Goog-Hash", strings.Join(hashes, ","))
	}

	// Decompressive transcoding: gzip content is inflated for clients that do
	// not accept it. Ranges are ignored in that case.
	if strings.EqualFold(stored, "gzip") {
		noTransform := slices.ContainsFunc(strings.Split(o.Attrs.Str("cacheControl"), ","), func(d string) bool {
			return strings.EqualFold(strings.TrimSpace(d), "no-transform")
		})
		if !acceptsGzip(r) && !noTransform {
			if zr, err := gzip.NewReader(body); err == nil {
				h.Set("Warning", "214 UploadServer gunzipped")
				h.Set("X-GUploader-Response-Body-Transformations", "gunzipped") // the hash is that of the stored data
				h.Add("Vary", "Accept-Encoding")
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = io.Copy(w, zr)
				}
				return nil
			}
			// Not actually gzip; serve the bytes as stored.
			if _, err := body.Seek(0, io.SeekStart); err != nil {
				return err
			}
		}
	}
	if stored != "" {
		h.Set("Content-Encoding", stored)
	}

	size, status := o.Size, http.StatusOK
	if rg, ok, satisfiable := parseRange(rng, o.Size); ok {
		if !satisfiable {
			h.Del("Content-Encoding")
			h.Set("Content-Range", fmt.Sprintf("bytes */%d", o.Size))
			return &store.Error{Code: http.StatusRequestedRangeNotSatisfiable, Reason: "requestedRangeNotSatisfiable", XMLCode: "InvalidRange",
				Message: map[bool]string{true: "The requested range cannot be satisfied.", false: "Request range not satisfiable"}[xml], Details: rng}
		}
		if _, err := body.Seek(rg.start, io.SeekStart); err != nil {
			return err
		}
		size, status = rg.end-rg.start, http.StatusPartialContent
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rg.start, rg.end-1, o.Size))
	}
	h.Set("Content-Length", itoa(size))
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = io.CopyN(w, body, size)
	}
	return nil
}
