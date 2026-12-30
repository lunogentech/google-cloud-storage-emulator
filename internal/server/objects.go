package server

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// Object fields users may set.
var objectWritable = []string{"acl", "cacheControl", "contentDisposition", "contentEncoding", "contentLanguage", "contentType", "customTime",
	"eventBasedHold", "metadata", "contexts", "retention", "temporaryHold"}

// writableAttrs keeps user-settable, non-null fields of a request body.
func writableAttrs(body map[string]any, extra ...string) store.Attrs {
	a := map[string]any{}
	for _, k := range slices.Concat(objectWritable, extra) {
		if v := body[k]; v != nil {
			mergePatch(a, map[string]any{k: v}) // also drops nested nulls
		}
	}
	return a
}

func (c *call) object(o *store.Object, full bool) (any, error) {
	b, err := c.st.GetBucket(o.Bucket, store.Conds{})
	if err != nil {
		return nil, err
	}
	m := c.renderObject(c.baseURL(c.r), b, o, full)
	if c.mode != modeUpload && c.r.Header.Get("X-Goog-Encryption-Key-Sha256") != o.KeySHA256 {
		hideChecksums(m, o)
	}
	return m, nil
}

func listObjects(c *call) (any, error) {
	q := store.ListQuery{
		Prefix: c.q.Get("prefix"), Delimiter: c.q.Get("delimiter"), StartOffset: c.q.Get("startOffset"), EndOffset: c.q.Get("endOffset"),
		Max: c.pageSize(), Versions: c.flag("versions"), SoftDeleted: c.flag("softDeleted"),
		IncludeTrailingDelimiter: c.flag("includeTrailingDelimiter"), FoldersAsPrefixes: c.flag("includeFoldersAsPrefixes"),
	}
	if q.Versions && q.SoftDeleted {
		return nil, store.Invalid("The versions and softDeleted parameters cannot be used together.")
	}
	if q.Delimiter != "/" && (q.FoldersAsPrefixes || c.q.Get("matchGlob") != "" && q.Delimiter != "") {
		return nil, store.Invalid("Only '/' is supported as delimiter with this combination of parameters.")
	}
	var err error
	if q.AfterName, q.AfterGen, err = decodeToken(c.q.Get("pageToken")); err != nil {
		return nil, err
	}
	if q.Match, err = compileGlob(c.q.Get("matchGlob")); err != nil {
		return nil, err
	}
	if q.Filter, err = compileFilter(c.q.Get("filter")); err != nil {
		return nil, err
	}
	b, err := c.st.GetBucket(c.v["bucket"], store.Conds{})
	if err != nil {
		return nil, err
	}
	res, err := c.st.List(b.Name, q)
	if err != nil {
		return nil, err
	}
	base := c.baseURL(c.r)
	items := make([]any, len(res.Items))
	for i, o := range res.Items {
		m := c.renderObject(base, b, o, c.fullProjection())
		hideChecksums(m, o)
		items[i] = m
	}
	next := ""
	if res.More {
		gen := int64(0)
		if q.Versions || q.SoftDeleted {
			gen = res.NextGen
		}
		next = encodeToken(res.NextName, gen)
	}
	m := listResponse("storage#objects", items, next)
	if len(res.Prefixes) > 0 {
		m["prefixes"] = res.Prefixes
	}
	return m, nil
}

func getObject(c *call) (any, error) {
	bucket, name, gen := c.v["bucket"], c.v["object"], c.int64("generation")
	if c.isMedia() {
		return c.download(bucket, name, gen)
	}
	var o *store.Object
	var err error
	if c.flag("softDeleted") {
		o, err = c.st.GetSoftDeleted(bucket, name, gen, c.q.Get("restoreToken"))
	} else {
		o, err = c.st.GetObject(bucket, name, gen, c.conds("if"))
	}
	if err != nil {
		return nil, err
	}
	if err := c.checkETag(o.ETag()); err != nil {
		return nil, err
	}
	key, err := encryptionKey(c.r.Header, "X-Goog-")
	if err != nil {
		return nil, err
	}
	if key != "" {
		if err := o.CheckKey(key); err != nil {
			return nil, err
		}
	}
	return c.object(o, c.fullProjection())
}

func deleteObject(c *call) (any, error) {
	return nil, c.st.DeleteObject(c.v["bucket"], c.v["object"], c.int64("generation"), c.conds("if"))
}

// checkRetention validates a change of an object's retention configuration.
func (c *call) checkRetention(b *store.Bucket, a, old store.Attrs) error {
	r := a.Get("retention")
	if m, ok := r.(map[string]any); ok && len(m) == 0 {
		delete(a, "retention")
		r = nil
	}
	mode, until := a.Str("retention", "mode"), a.Time("retention", "retainUntilTime")
	oldMode, oldUntil := old.Str("retention", "mode"), old.Time("retention", "retainUntilTime")
	if mode == oldMode && until.Equal(oldUntil) {
		return nil
	}
	if r != nil {
		if b.Attrs.Str("objectRetention", "mode") != "Enabled" {
			return store.Invalid("Object retention is not enabled on this bucket.")
		}
		if (mode != "Locked" && mode != "Unlocked") || until.IsZero() {
			return store.Invalid("Object retention requires both a valid mode and retainUntilTime.")
		}
		if !until.After(c.st.Now()) {
			return store.Invalid("Object retention time must be in the future.")
		}
	}
	weaker := r == nil || until.Before(oldUntil)
	switch {
	case oldMode == "Locked" && (weaker || mode != "Locked"):
		return store.Forbidden("forbidden", "Object retention is locked and can only be extended.")
	case oldMode == "Unlocked" && (weaker || mode != oldMode) && !c.flag("overrideUnlockedRetention"):
		return store.Forbidden("forbidden", "Changing an Unlocked retention configuration requires overrideUnlockedRetention=true.")
	}
	return nil
}

// stampContexts maintains the server-side timestamps of object contexts.
func (s *Server) stampContexts(a, old store.Attrs) {
	custom, _ := a.Get("contexts", "custom").(map[string]any)
	now := discovery.FormatTime(s.st.Now())
	for k, v := range custom {
		p, ok := v.(map[string]any)
		if !ok {
			delete(custom, k)
			continue
		}
		prev, _ := old.Get("contexts", "custom", k).(map[string]any)
		if prev != nil && prev["value"] == p["value"] {
			p["createTime"], p["updateTime"] = prev["createTime"], prev["updateTime"]
			continue
		}
		p["createTime"], p["updateTime"] = now, now
		if prev != nil {
			p["createTime"] = prev["createTime"]
		}
	}
	if a["contexts"] != nil && len(custom) == 0 {
		delete(a, "contexts")
	}
}

func patchObject(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	// Unlike elsewhere, an empty map clears all contexts and an entry without a value is removed.
	if contexts, ok := body["contexts"].(map[string]any); ok {
		if custom, ok := contexts["custom"].(map[string]any); ok {
			for k, v := range custom {
				if e, ok := v.(map[string]any); ok && e["value"] == nil {
					custom[k] = nil
				}
			}
			if len(custom) == 0 {
				contexts["custom"] = nil
			}
		}
	}
	put := c.r.Method == "PUT"
	patch := map[string]any{}
	for _, k := range objectWritable {
		if v, ok := body[k]; ok {
			patch[k] = v
		}
	}
	predefined := c.q.Get("predefinedAcl")
	o, err := c.st.UpdateObject(c.v["bucket"], c.v["object"], c.int64("generation"), c.conds("if"), func(b *store.Bucket, o *store.Object) error {
		if err := c.checkUpdate(o.ETag()); err != nil {
			return err
		}
		old := o.Attrs.Clone()
		if b.UniformAccess() && (patch["acl"] != nil || predefined != "") {
			return store.ErrUniformAccess("update", "an object")
		}
		if put {
			for _, k := range objectWritable {
				if k != "acl" && k != "customTime" {
					delete(o.Attrs, k)
				}
			}
		}
		c.clearFields(o.Attrs, "storageClass")
		mergePatch(o.Attrs, patch)
		if m, ok := o.Attrs["metadata"].(map[string]any); ok && len(m) == 0 {
			delete(o.Attrs, "metadata")
		}
		if predefined != "" {
			if o.Attrs["acl"], err = store.PredefinedObjectACL(predefined, b.Project, store.OwnerEntity); err != nil {
				return err
			}
		}
		if t := old.Time("customTime"); !t.IsZero() && o.Attrs.Time("customTime").Before(t) {
			return store.Invalid("Custom time cannot be set to an earlier datetime or removed.")
		}
		c.stampContexts(o.Attrs, old)
		return c.checkRetention(b, o.Attrs, old)
	})
	if err != nil {
		return nil, err
	}
	return c.object(o, c.fullProjection() || put && c.q.Get("projection") == "")
}

// copyAttrs builds destination attributes from the source and an optional
// replacement resource, which overrides everything when present. In the JSON
// API a resource with only a storage class or ACL replaces nothing else, in gRPC
// (replaced is true) any resource does.
func copyAttrs(src *store.Object, body map[string]any, replaced bool) store.Attrs {
	var a store.Attrs
	for _, k := range objectWritable {
		if _, ok := body[k]; ok && k != "acl" {
			replaced = true
		}
	}
	if replaced {
		a = writableAttrs(body, "storageClass")
	} else {
		a = store.Attrs{}
		for _, k := range []string{"cacheControl", "contentDisposition", "contentEncoding", "contentLanguage", "contentType", "customTime", "metadata", "contexts"} {
			if v := src.Attrs[k]; v != nil {
				a[k] = v
			}
		}
		for _, k := range []string{"acl", "storageClass"} {
			if v := body[k]; v != nil {
				a[k] = v
			}
		}
	}
	return a
}

func (c *call) copySource() (store.Source, error) {
	key, err := encryptionKey(c.r.Header, "X-Goog-Copy-Source-")
	return store.Source{Bucket: c.v["sourceBucket"], Name: c.v["sourceObject"], Generation: c.int64("sourceGeneration"), Conds: c.conds("ifSource"), KeySHA256: key}, err
}

func (c *call) copyDest() (store.Put, map[string]any, error) {
	body, err := c.body()
	if err != nil {
		return store.Put{}, nil, err
	}
	key, err := encryptionKey(c.r.Header, "X-Goog-")
	return store.Put{Bucket: c.v["destinationBucket"], Name: c.v["destinationObject"], KeySHA256: key, KMSKey: c.q.Get("destinationKmsKeyName"),
		PredefinedACL: c.q.Get("destinationPredefinedAcl"), Conds: c.conds("if")}, body, err
}

func copyObject(c *call) (any, error) {
	src, err := c.copySource()
	if err != nil {
		return nil, err
	}
	dst, body, err := c.copyDest()
	if err != nil {
		return nil, err
	}
	_, o, err := c.st.Copy(src, dst, func(o *store.Object, p *store.Put) (bool, error) {
		p.Attrs = copyAttrs(o, body, c.overwrite)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return c.object(o, c.fullProjection())
}

// rewrite tracks a rewrite that needs several calls.
type rewrite struct {
	created time.Time
	target  string
	done    int64
	// what the first call sent
	dst        store.Put
	body       map[string]any
	generation int64
}

func rewriteObject(c *call) (any, error) {
	src, err := c.copySource()
	if err != nil {
		return nil, err
	}
	dst, body, err := c.copyDest()
	if err != nil {
		return nil, err
	}
	limit := c.int64("maxBytesRewrittenPerCall")
	if limit != 0 && limit < 1<<20 {
		return nil, store.Invalid("maxBytesRewrittenPerCall must be at least 1048576.")
	}
	token := c.q.Get("rewriteToken")
	target := strings.Join([]string{src.Bucket, src.Name, dst.Bucket, dst.Name}, "\x00")
	var written int64
	if token != "" {
		c.mu.Lock()
		rw := c.rewrites[token]
		c.mu.Unlock()
		if rw == nil || rw.target != target {
			return nil, &store.Error{Code: 410, Reason: "gone", Message: "The rewrite token is no longer available."}
		}
		written = rw.done
		// Calls with a token may omit what the first one sent.
		if len(body) == 0 {
			body = rw.body
		}
		dst.PredefinedACL, dst.KMSKey = cmp.Or(dst.PredefinedACL, rw.dst.PredefinedACL), cmp.Or(dst.KMSKey, rw.dst.KMSKey)
		if dst.Conds == (store.Conds{}) {
			dst.Conds = rw.dst.Conds
		}
		if src.Generation == 0 {
			src.Generation = rw.generation
		}
	}
	from, o, err := c.st.Copy(src, dst, func(o *store.Object, p *store.Put) (bool, error) {
		p.Attrs = copyAttrs(o, body, c.overwrite)
		if limit == 0 {
			written = o.Size
			return true, nil
		}
		written = min(o.Size, written+limit)
		return written == o.Size, nil
	})
	if err != nil {
		return nil, err
	}
	m := map[string]any{"kind": "storage#rewriteResponse", "totalBytesRewritten": itoa(written), "objectSize": itoa(from.Size), "done": o != nil}
	c.mu.Lock()
	delete(c.rewrites, token)
	if o == nil {
		token = store.RandomHex(32)
		c.rewrites[token] = &rewrite{created: c.st.Now(), target: target, done: written, dst: dst, body: body, generation: from.Generation}
		m["rewriteToken"] = token
	}
	c.mu.Unlock()
	if o != nil {
		if m["resource"], err = c.object(o, c.fullProjection()); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func composeObject(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	key, err := encryptionKey(c.r.Header, "X-Goog-")
	if err != nil {
		return nil, err
	}
	list, _ := body["sourceObjects"].([]any)
	if len(list) == 0 {
		return nil, store.Required("You must provide at least one source component.")
	}
	if len(list) > 32 {
		return nil, store.Invalid("The number of source components provided (%d) exceeds the maximum (32)", len(list))
	}
	var srcs []store.ComposeSource
	for _, x := range list {
		m, _ := x.(map[string]any)
		a := store.Attrs(m)
		src := store.ComposeSource{Name: a.Str("name"), Generation: a.Int64("generation")}
		if src.Name == "" {
			return nil, store.Required("Required")
		}
		if v := a.Str("objectPreconditions", "ifGenerationMatch"); v != "" {
			n, _ := strconv.ParseInt(v, 10, 64)
			src.GenMatch = &n
		}
		srcs = append(srcs, src)
	}
	dest, _ := body["destination"].(map[string]any)
	del, _ := body["deleteSourceObjects"].(bool)
	attrs := writableAttrs(dest, "storageClass")
	c.stampContexts(attrs, nil)
	sums := checksums{crc32c: store.Attrs(dest).Str("crc32c")}
	o, err := c.st.Compose(store.Put{Bucket: c.v["destinationBucket"], Name: c.v["destinationObject"], Attrs: attrs, KeySHA256: key, Verify: sums.verify,
		KMSKey: c.q.Get("kmsKeyName"), PredefinedACL: c.q.Get("destinationPredefinedAcl"), Conds: c.conds("if")}, srcs, del)
	if err != nil {
		return nil, err
	}
	return c.object(o, false)
}

func moveObject(c *call) (any, error) {
	o, err := c.st.Move(c.v["bucket"], c.v["sourceObject"], c.v["destinationObject"], c.conds("ifSource"), c.conds("if"))
	if err != nil {
		return nil, err
	}
	return c.object(o, c.fullProjection())
}

func restoreObject(c *call) (any, error) {
	o, err := c.st.Restore(c.v["bucket"], c.v["object"], c.int64("generation"), c.q.Get("restoreToken"), c.conds("if"), c.flag("copySourceAcl"))
	if err != nil {
		return nil, err
	}
	return c.object(o, c.fullProjection())
}

func bulkRestore(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	a := store.Attrs(body)
	var globs []func(string) bool
	list, _ := a["matchGlobs"].([]any)
	for _, g := range list {
		m, err := compileGlob(g.(string))
		if err != nil {
			return nil, err
		}
		if m != nil {
			globs = append(globs, m)
		}
	}
	inRange := func(t time.Time, after, before string) bool {
		lo, hi := a.Time(after), a.Time(before)
		return (lo.IsZero() || t.After(lo)) && (hi.IsZero() || t.Before(hi))
	}
	_, err = c.st.BulkRestore(c.v["bucket"], func(o *store.Object) bool {
		return inRange(o.SoftDeleted, "softDeletedAfterTime", "softDeletedBeforeTime") && inRange(o.Created, "createdAfterTime", "createdBeforeTime") &&
			(len(globs) == 0 || slices.ContainsFunc(globs, func(m func(string) bool) bool { return m(o.Name) }))
	}, a.Bool("allowOverwrite"), a.Bool("copySourceAcl"))
	if err != nil {
		return nil, err
	}
	return c.operation(c.v["bucket"], "bulk-restore-objects", map[string]any{}, map[string]any{})
}

func viewFullContext(c *call) (any, error) {
	o, err := c.st.GetObject(c.v["bucket"], c.v["object"], c.int64("generation"), store.Conds{})
	if err != nil {
		return nil, err
	}
	p, ok := o.Attrs.Get("contexts", "custom", c.q.Get("contextKey")).(map[string]any)
	if !ok {
		return nil, store.NotFound("The specified context does not exist.")
	}
	m := map[string]any(store.Attrs(p).Clone())
	m["kind"], m["type"], m["key"] = "storage#objectFullContext", "CUSTOM", c.q.Get("contextKey")
	return m, nil
}
