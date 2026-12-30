package store

import (
	"strconv"
	"strings"
)

// OwnerEntity is the identity that owns everything created in the emulator.
const OwnerEntity = "user-emulator@gcs-emulator.iam.gserviceaccount.com"

const ublaDoc = "Read more at https://cloud.google.com/storage/docs/uniform-bucket-level-access"

// ErrUniformAccess is returned for ACL operations on uniform-access buckets.
func ErrUniformAccess(verb, what string) *Error {
	return Invalid("Cannot %s legacy ACL for %s when uniform bucket-level access is enabled. %s", verb, what, ublaDoc)
}

func acl(pairs ...string) []any {
	var out []any
	for i := 0; i < len(pairs); i += 2 {
		out = append(out, map[string]any{"entity": pairs[i], "role": pairs[i+1]})
	}
	return out
}

func projectACL(project string) []any {
	n := strconv.FormatUint(ProjectNumber(project), 10)
	return acl("project-owners-"+n, "OWNER", "project-editors-"+n, "OWNER", "project-viewers-"+n, "READER")
}

// PredefinedBucketACL expands a canned bucket ACL. Empty means the default.
func PredefinedBucketACL(name, project string) ([]any, error) {
	base := projectACL(project)
	owners := base[:1:1]
	switch strings.ToLower(name) {
	case "", "projectprivate":
		return base, nil
	case "private":
		return owners, nil
	case "publicread":
		return append(owners, acl("allUsers", "READER")...), nil
	case "publicreadwrite":
		return append(owners, acl("allUsers", "WRITER")...), nil
	case "authenticatedread":
		return append(owners, acl("allAuthenticatedUsers", "READER")...), nil
	}
	return nil, Invalid("Invalid predefined ACL: %s", name)
}

// PredefinedObjectACL expands a canned object ACL. With an empty owner it
// builds a default object ACL.
func PredefinedObjectACL(name, project, owner string) ([]any, error) {
	base := projectACL(project)
	var own []any
	if owner != "" {
		own = acl(owner, "OWNER")
	}
	switch strings.ToLower(name) {
	case "", "projectprivate":
		return append(base, own...), nil
	case "private":
		return own, nil
	case "bucketownerread":
		return append(own, acl(base[0].(map[string]any)["entity"].(string), "READER")...), nil
	case "bucketownerfullcontrol":
		return append(own, base[0]), nil
	case "publicread":
		return append(own, acl("allUsers", "READER")...), nil
	case "authenticatedread":
		return append(own, acl("allAuthenticatedUsers", "READER")...), nil
	}
	return nil, Invalid("Invalid predefined ACL: %s", name)
}

// objectACL picks the ACL for a new object. nil when ACLs are disabled.
func objectACL(b *Bucket, attrs Attrs, predefined string) ([]any, error) {
	given, _ := attrs["acl"].([]any)
	if b.UniformAccess() {
		if len(given) > 0 || predefined != "" {
			return nil, ErrUniformAccess("insert", "an object")
		}
		return nil, nil
	}
	if predefined != "" {
		return PredefinedObjectACL(predefined, b.Project, OwnerEntity)
	}
	out := acl(OwnerEntity, "OWNER")
	if len(given) == 0 {
		given, _ = b.Attrs["defaultObjectAcl"].([]any)
	}
	for _, e := range given {
		if m, ok := e.(map[string]any); ok && m["entity"] != OwnerEntity {
			out = append(out, deepCopy(m))
		}
	}
	return out, nil
}
