package server

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func escape(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }

func setTime(m map[string]any, key string, t time.Time) {
	if !t.IsZero() {
		m[key] = discovery.FormatTime(t)
	}
}

func crcString(c uint32) string {
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, c))
}

func bucketLink(base, bucket string) string { return base + "/storage/v1/b/" + escape(bucket) }

func (s *Server) renderBucket(base string, b *store.Bucket, full bool) map[string]any {
	m := map[string]any(b.Attrs.Clone())
	acls, defs := m["acl"], m["defaultObjectAcl"]
	delete(m, "acl")
	delete(m, "defaultObjectAcl")
	m["kind"] = "storage#bucket"
	m["id"], m["name"] = b.Name, b.Name
	m["selfLink"] = bucketLink(base, b.Name)
	m["projectNumber"] = strconv.FormatUint(store.ProjectNumber(b.Project), 10)
	m["generation"], m["metageneration"] = itoa(b.Generation), itoa(b.Metageneration)
	m["etag"] = store.MetaETag(b.Metageneration)
	setTime(m, "timeCreated", b.Created)
	setTime(m, "updated", b.Updated)
	setTime(m, "softDeleteTime", b.SoftDeleted)
	setTime(m, "hardDeleteTime", b.HardDelete)
	if full && !b.UniformAccess() {
		if l, ok := acls.([]any); ok && len(l) > 0 {
			m["acl"] = renderACLs(base, "storage#bucketAccessControl", l, b.Name, nil, store.MetaETag(b.Metageneration))
		}
		if l, ok := defs.([]any); ok && len(l) > 0 {
			out := make([]any, len(l))
			for i, e := range l {
				out[i] = renderDefaultACL(e.(map[string]any), store.MetaETag(b.Metageneration))
			}
			m["defaultObjectAcl"] = out
		}
	}
	if full {
		m["owner"] = map[string]any{"entity": "project-owners-" + m["projectNumber"].(string)}
	}
	return m
}

func (s *Server) renderObject(base string, b *store.Bucket, o *store.Object, full bool) map[string]any {
	m := map[string]any(o.Attrs.Clone())
	acls := m["acl"]
	delete(m, "acl")
	for k := range m {
		if strings.HasPrefix(k, "_") {
			delete(m, k)
		}
	}
	gen := itoa(o.Generation)
	path := "/storage/v1/b/" + escape(o.Bucket) + "/o/" + escape(o.Name)
	m["kind"] = "storage#object"
	m["id"] = o.Bucket + "/" + o.Name + "/" + gen
	m["selfLink"] = base + path
	m["mediaLink"] = base + "/download" + path + "?generation=" + gen + "&alt=media"
	m["name"], m["bucket"] = o.Name, o.Bucket
	m["generation"], m["metageneration"] = gen, itoa(o.Metageneration)
	m["size"] = itoa(o.Size)
	m["etag"] = o.ETag()
	m["crc32c"] = crcString(o.CRC32C)
	if o.MD5 != nil {
		m["md5Hash"] = base64.StdEncoding.EncodeToString(o.MD5)
	}
	if o.ComponentCount > 0 {
		m["componentCount"] = o.ComponentCount
	}
	if o.KeySHA256 != "" {
		m["customerEncryption"] = map[string]any{"encryptionAlgorithm": "AES256", "keySha256": o.KeySHA256}
	}
	if o.KMSKey != "" {
		m["kmsKeyName"] = o.KMSKey
		if !strings.Contains(o.KMSKey, "/cryptoKeyVersions/") {
			m["kmsKeyName"] = o.KMSKey + "/cryptoKeyVersions/1"
		}
	}
	if o.RestoreToken != "" {
		m["restoreToken"] = o.RestoreToken
	}
	setTime(m, "timeCreated", o.Created)
	if !o.Finalized.IsZero() {
		setTime(m, "timeFinalized", o.Finalized)
	} else if !o.Unfinalized {
		setTime(m, "timeFinalized", o.Created)
	}
	setTime(m, "updated", o.Updated)
	setTime(m, "timeStorageClassUpdated", o.StorageClassUpdated)
	setTime(m, "timeDeleted", o.Deleted)
	setTime(m, "softDeleteTime", o.SoftDeleted)
	setTime(m, "hardDeleteTime", o.HardDelete)
	exp := b.RetentionExpiration(o)
	if t := o.Attrs.Time("retention", "retainUntilTime"); t.After(exp) {
		exp = t
	}
	setTime(m, "retentionExpirationTime", exp)
	if full && !b.UniformAccess() {
		if l, ok := acls.([]any); ok && len(l) > 0 {
			m["acl"] = renderACLs(base, "storage#objectAccessControl", l, o.Bucket, o, o.ETag())
		}
		m["owner"] = map[string]any{"entity": store.OwnerEntity}
	}
	return m
}

// hideChecksums removes what is encrypted with the customer's key as well. Lists
// never have it, other responses only when the request presents the key.
func hideChecksums(m map[string]any, o *store.Object) {
	if o.KeySHA256 != "" {
		delete(m, "crc32c")
		delete(m, "md5Hash")
	}
}

// renderDefaultACL adds the fields derived from an ACL entity.
func renderDefaultACL(e map[string]any, etag string) map[string]any {
	entity, _ := e["entity"].(string)
	m := map[string]any{"kind": "storage#objectAccessControl", "entity": entity, "role": e["role"], "etag": etag}
	kind, rest, _ := strings.Cut(entity, "-")
	switch kind {
	case "user", "group":
		if strings.Contains(rest, "@") {
			m["email"] = rest
		} else {
			m["entityId"] = rest
		}
	case "domain":
		m["domain"] = rest
	case "project":
		team, num, _ := strings.Cut(rest, "-")
		m["projectTeam"] = map[string]any{"team": team, "projectNumber": num}
	}
	return m
}

func renderACL(base, kind string, e map[string]any, bucket string, o *store.Object, etag string) map[string]any {
	m := renderDefaultACL(e, etag)
	m["kind"], m["bucket"] = kind, bucket
	entity := m["entity"].(string)
	if o == nil {
		m["id"] = bucket + "/" + entity
		m["selfLink"] = bucketLink(base, bucket) + "/acl/" + escape(entity)
		return m
	}
	m["object"], m["generation"] = o.Name, itoa(o.Generation)
	m["id"] = fmt.Sprintf("%s/%s/%d/%s", bucket, o.Name, o.Generation, entity)
	m["selfLink"] = bucketLink(base, bucket) + "/o/" + escape(o.Name) + "/acl/" + escape(entity)
	return m
}

func renderACLs(base, kind string, l []any, bucket string, o *store.Object, etag string) []any {
	out := make([]any, len(l))
	for i, e := range l {
		out[i] = renderACL(base, kind, e.(map[string]any), bucket, o, etag)
	}
	return out
}
