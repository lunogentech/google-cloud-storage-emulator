package server

import (
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/discovery"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

type handler func(*call) (any, error)

var handlers map[string]handler

func init() {
	handlers = map[string]handler{
		"storage.buckets.insert":              insertBucket,
		"storage.buckets.list":                listBuckets,
		"storage.buckets.get":                 getBucket,
		"storage.buckets.patch":               patchBucket,
		"storage.buckets.update":              patchBucket,
		"storage.buckets.delete":              deleteBucket,
		"storage.buckets.restore":             restoreBucket,
		"storage.buckets.lockRetentionPolicy": lockRetention,
		"storage.buckets.getStorageLayout":    storageLayout,
		"storage.buckets.operations.get":      getOperation,
		"storage.buckets.operations.list":     listOperations,
		"storage.buckets.operations.cancel":   cancelOperation,

		"storage.objects.insert":          insertObject,
		"storage.objects.list":            listObjects,
		"storage.objects.get":             getObject,
		"storage.objects.patch":           patchObject,
		"storage.objects.update":          patchObject,
		"storage.objects.delete":          deleteObject,
		"storage.objects.copy":            copyObject,
		"storage.objects.rewrite":         rewriteObject,
		"storage.objects.compose":         composeObject,
		"storage.objects.move":            moveObject,
		"storage.objects.restore":         restoreObject,
		"storage.objects.bulkRestore":     bulkRestore,
		"storage.objects.viewFullContext": viewFullContext,

		"storage.notifications.insert": insertNotification,
		"storage.notifications.list":   listNotifications,
		"storage.notifications.get":    getNotification,
		"storage.notifications.delete": deleteNotification,

		"storage.projects.hmacKeys.create":    createHMAC,
		"storage.projects.hmacKeys.get":       getHMAC,
		"storage.projects.hmacKeys.list":      listHMAC,
		"storage.projects.hmacKeys.update":    updateHMAC,
		"storage.projects.hmacKeys.delete":    deleteHMAC,
		"storage.projects.serviceAccount.get": getServiceAccount,

		"storage.folders.insert":          insertFolder,
		"storage.folders.get":             getFolder,
		"storage.folders.list":            listFolders,
		"storage.folders.delete":          deleteFolder,
		"storage.folders.deleteRecursive": deleteFolderRecursive,
		"storage.folders.rename":          renameFolder,

		"storage.managedFolders.insert": insertFolder,
		"storage.managedFolders.get":    getFolder,
		"storage.managedFolders.list":   listFolders,
		"storage.managedFolders.update": updateManagedFolder,
		"storage.managedFolders.delete": deleteFolder,
	}
	for _, r := range []string{"buckets", "objects", "managedFolders"} {
		handlers["storage."+r+".getIamPolicy"] = getIAM
		handlers["storage."+r+".setIamPolicy"] = setIAM
		handlers["storage."+r+".testIamPermissions"] = testIAM
	}
	for _, r := range []string{"bucketAccessControls", "defaultObjectAccessControls", "objectAccessControls"} {
		handlers["storage."+r+".list"] = listACL
		handlers["storage."+r+".get"] = getACL
		handlers["storage."+r+".insert"] = writeACL
		handlers["storage."+r+".patch"] = writeACL
		handlers["storage."+r+".update"] = writeACL
		handlers["storage."+r+".delete"] = deleteACL
	}
}

// Server-controlled bucket fields that are ignored in requests.
var bucketReadOnly = []string{"id", "kind", "selfLink", "etag", "generation", "metageneration", "projectNumber", "timeCreated", "updated",
	"locationType", "owner", "satisfiesPZS", "satisfiesPZI", "softDeleteTime", "hardDeleteTime", "name"}

// mergePatch applies RFC 7396 JSON merge patch semantics in place.
func mergePatch(dst, patch map[string]any) {
	for k, v := range patch {
		if v == nil {
			delete(dst, k)
			continue
		}
		if pm, ok := v.(map[string]any); ok {
			dm, ok := dst[k].(map[string]any)
			if !ok {
				dm = map[string]any{}
			}
			mergePatch(dm, pm)
			dst[k] = dm
			continue
		}
		dst[k] = v
	}
}

func locationType(loc string, custom bool) string {
	switch loc {
	case "US", "EU", "ASIA":
		if custom {
			return "dual-region"
		}
		return "multi-region"
	case "NAM4", "EUR4", "EUR5", "EUR7", "EUR8", "ASIA1":
		return "dual-region"
	}
	return "region"
}

func sub(m map[string]any, key string) map[string]any {
	x, ok := m[key].(map[string]any)
	if !ok {
		x = map[string]any{}
		m[key] = x
	}
	return x
}

// normalizeBucket validates attributes and fills in server-managed fields.
// old is nil on creation.
func (s *Server) normalizeBucket(a, old store.Attrs) error {
	now := discovery.FormatTime(s.st.Now())
	iam := sub(a, "iamConfiguration")
	ubla, legacy := sub(iam, "uniformBucketLevelAccess"), sub(iam, "bucketPolicyOnly")
	was := old.Bool("iamConfiguration", "uniformBucketLevelAccess", "enabled")
	enabled, _ := ubla["enabled"].(bool)
	legacyEnabled, _ := legacy["enabled"].(bool)
	// bucketPolicyOnly is an alias; whichever changed wins.
	if legacyEnabled != was && enabled == was {
		enabled = legacyEnabled
	}
	block := map[string]any{"enabled": enabled}
	if enabled {
		block["lockedTime"] = discovery.FormatTime(s.st.Now().Add(90 * 24 * time.Hour))
		if t := old.Str("iamConfiguration", "uniformBucketLevelAccess", "lockedTime"); was && t != "" {
			block["lockedTime"] = t
		}
	}
	iam["uniformBucketLevelAccess"] = block
	iam["bucketPolicyOnly"] = map[string]any(store.Attrs(block).Clone())
	switch pap, _ := iam["publicAccessPrevention"].(string); pap {
	case "", "unspecified":
		iam["publicAccessPrevention"] = "inherited"
	case "inherited", "enforced":
	default:
		return store.Invalid("Invalid argument: publicAccessPrevention must be 'inherited' or 'enforced'.")
	}
	if a.Bool("hierarchicalNamespace", "enabled") {
		if !enabled {
			return store.Invalid("Hierarchical namespace buckets must use uniform bucket-level access.")
		}
		if a.Bool("versioning", "enabled") {
			return store.Invalid("Object versioning is not supported for buckets with hierarchical namespace enabled.")
		}
	}
	if a.Bool("hierarchicalNamespace", "enabled") != old.Bool("hierarchicalNamespace", "enabled") && old != nil {
		return store.Invalid("The hierarchical namespace setting of a bucket cannot be changed.")
	}

	if _, ok := a["softDeletePolicy"]; ok {
		p := sub(a, "softDeletePolicy")
		d := a.Int64("softDeletePolicy", "retentionDurationSeconds")
		if d != old.Int64("softDeletePolicy", "retentionDurationSeconds") || old == nil {
			if d != 0 && d != int64(s.opts.DefaultSoftDelete/time.Second) && (d < 7*86400 || d > 90*86400) {
				return store.Invalid("Soft delete retention duration must be 0 or between 7 and 90 days.")
			}
			p["effectiveTime"] = now
		} else if t := old.Str("softDeletePolicy", "effectiveTime"); t != "" {
			p["effectiveTime"] = t
		}
		p["retentionDurationSeconds"] = itoa(d)
		if d == 0 {
			delete(p, "effectiveTime")
		}
	}

	locked := old.Bool("retentionPolicy", "isLocked")
	period, oldPeriod := a.Int64("retentionPolicy", "retentionPeriod"), old.Int64("retentionPolicy", "retentionPeriod")
	if locked && period < oldPeriod {
		return store.Forbidden("forbidden", "Cannot reduce retention duration of a locked Retention Policy for bucket.")
	}
	if a.Get("retentionPolicy") != nil {
		p := sub(a, "retentionPolicy")
		if period <= 0 {
			return store.Invalid("Retention period must be greater than zero.")
		}
		if period != oldPeriod {
			p["effectiveTime"] = now
		} else {
			p["effectiveTime"] = old.Str("retentionPolicy", "effectiveTime")
		}
		delete(p, "isLocked")
		if locked {
			p["isLocked"] = true
		}
	}
	if a.Get("autoclass") != nil {
		p := sub(a, "autoclass")
		if a.Bool("autoclass", "enabled") != old.Bool("autoclass", "enabled") || old.Get("autoclass") == nil {
			p["toggleTime"] = now
		} else {
			p["toggleTime"] = old.Get("autoclass", "toggleTime")
		}
		if a.Bool("autoclass", "enabled") {
			if a.Str("autoclass", "terminalStorageClass") == "" {
				p["terminalStorageClass"] = "NEARLINE"
			}
			if a.Str("autoclass", "terminalStorageClass") != old.Str("autoclass", "terminalStorageClass") {
				p["terminalStorageClassUpdateTime"] = now
			} else {
				p["terminalStorageClassUpdateTime"] = old.Get("autoclass", "terminalStorageClassUpdateTime")
			}
		}
	}
	for _, k := range []string{"googleManagedEncryptionEnforcementConfig", "customerManagedEncryptionEnforcementConfig", "customerSuppliedEncryptionEnforcementConfig"} {
		mode := a.Str("encryption", k, "restrictionMode")
		if mode == "" {
			continue
		}
		t := old.Str("encryption", k, "effectiveTime")
		if t == "" || mode != old.Str("encryption", k, "restrictionMode") {
			t = now
		}
		sub(sub(a, "encryption"), k)["effectiveTime"] = t
	}
	if l, ok := a["labels"].(map[string]any); ok && len(l) == 0 {
		delete(a, "labels")
	}
	return nil
}

// bucketDefaults fills in the fields every bucket has.
func bucketDefaults(a store.Attrs) {
	if a["locationType"] != "region" && a["rpo"] == nil {
		a["rpo"] = "DEFAULT"
	}
	if a.Str("storageClass") == "" {
		a["storageClass"] = "STANDARD"
	}
}

// createBucket is shared by the JSON and XML APIs.
func (s *Server) createBucket(project, name string, a store.Attrs, predefACL, predefDefault string) (*store.Bucket, error) {
	for _, k := range bucketReadOnly {
		delete(a, k)
	}
	clean := map[string]any{}
	mergePatch(clean, a) // drops nulls
	a = clean
	loc := strings.ToUpper(a.Str("location"))
	if loc == "" {
		loc = "US"
	}
	a["location"] = loc
	a["locationType"] = locationType(loc, a["customPlacementConfig"] != nil)
	bucketDefaults(a)
	if a["softDeletePolicy"] == nil {
		a["softDeletePolicy"] = map[string]any{"retentionDurationSeconds": itoa(int64(s.opts.DefaultSoftDelete / time.Second))}
	}
	if err := s.normalizeBucket(a, nil); err != nil {
		return nil, err
	}
	if a.Bool("iamConfiguration", "uniformBucketLevelAccess", "enabled") {
		if predefACL != "" || predefDefault != "" || a["acl"] != nil || a["defaultObjectAcl"] != nil {
			return nil, store.ErrUniformAccess("insert", "a bucket")
		}
	}
	var err error
	if a["acl"] == nil || predefACL != "" {
		if a["acl"], err = store.PredefinedBucketACL(predefACL, project); err != nil {
			return nil, err
		}
	}
	if a["defaultObjectAcl"] == nil || predefDefault != "" {
		if a["defaultObjectAcl"], err = store.PredefinedObjectACL(predefDefault, project, ""); err != nil {
			return nil, err
		}
	}
	return s.st.CreateBucket(name, project, a)
}

func insertBucket(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	a := store.Attrs(body)
	name := a.Str("name")
	if name == "" {
		return nil, store.Required("Required")
	}
	full := c.fullProjection() || c.q.Get("projection") == "" && (a["acl"] != nil || a["defaultObjectAcl"] != nil)
	if c.flag("enableObjectRetention") {
		a["objectRetention"] = map[string]any{"mode": "Enabled"}
	} else {
		delete(a, "objectRetention")
	}
	b, err := c.createBucket(c.q.Get("project"), name, a, c.q.Get("predefinedAcl"), c.q.Get("predefinedDefaultObjectAcl"))
	if err != nil {
		return nil, err
	}
	return c.renderBucket(c.baseURL(c.r), b, full), nil
}

func listBuckets(c *call) (any, error) {
	base := c.baseURL(c.r)
	all := c.st.ListBuckets(c.q.Get("project"), c.q.Get("prefix"), c.flag("softDeleted"))
	items, next, err := page(c, all, func(b *store.Bucket) string { return b.Name },
		func(b *store.Bucket) map[string]any { return c.renderBucket(base, b, c.fullProjection()) })
	if err != nil {
		return nil, err
	}
	return listResponse("storage#buckets", items, next), nil
}

func getBucket(c *call) (any, error) {
	var b *store.Bucket
	var err error
	if c.flag("softDeleted") {
		b, err = c.st.GetDeletedBucket(c.v["bucket"], c.int64("generation"))
	} else {
		b, err = c.st.GetBucket(c.v["bucket"], c.conds("if"))
	}
	if err != nil {
		return nil, err
	}
	if err := c.checkETag(store.MetaETag(b.Metageneration)); err != nil {
		return nil, err
	}
	return c.renderBucket(c.baseURL(c.r), b, c.fullProjection()), nil
}

func patchBucket(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	for _, k := range bucketReadOnly {
		delete(body, k)
	}
	put := c.r.Method == "PUT"
	b, err := c.st.UpdateBucket(c.v["bucket"], c.conds("if"), func(b *store.Bucket) error {
		if err := c.checkUpdate(store.MetaETag(b.Metageneration)); err != nil {
			return err
		}
		old := b.Attrs.Clone()
		if v, ok := body["location"].(string); ok && !strings.EqualFold(v, old.Str("location")) {
			return store.Invalid("The location of a bucket cannot be changed.")
		}
		delete(body, "location")
		delete(body, "objectRetention")
		if b.UniformAccess() && (body["acl"] != nil || body["defaultObjectAcl"] != nil || c.q.Get("predefinedAcl") != "" || c.q.Get("predefinedDefaultObjectAcl") != "") {
			return store.ErrUniformAccess("update", "a bucket")
		}
		if put {
			keep := store.Attrs{}
			for _, k := range []string{"location", "locationType", "storageClass", "acl", "defaultObjectAcl", "softDeletePolicy", "hierarchicalNamespace", "objectRetention", "rpo", "customPlacementConfig"} {
				if old[k] != nil {
					keep[k] = old[k]
				}
			}
			b.Attrs = keep.Clone()
		}
		// Lifecycle, CORS and website are replaced as a whole.
		for _, k := range []string{"lifecycle", "website", "logging"} {
			if body[k] != nil {
				delete(b.Attrs, k)
			}
		}
		c.clearFields(b.Attrs, "location", "locationType", "objectRetention", "customPlacementConfig")
		mergePatch(b.Attrs, body)
		bucketDefaults(b.Attrs) // a null resets to the default
		if v := c.q.Get("predefinedAcl"); v != "" {
			if b.Attrs["acl"], err = store.PredefinedBucketACL(v, b.Project); err != nil {
				return err
			}
		}
		if v := c.q.Get("predefinedDefaultObjectAcl"); v != "" {
			if b.Attrs["defaultObjectAcl"], err = store.PredefinedObjectACL(v, b.Project, ""); err != nil {
				return err
			}
		}
		return c.normalizeBucket(b.Attrs, old)
	})
	if err != nil {
		return nil, err
	}
	full := c.fullProjection() || put && c.q.Get("projection") == ""
	return c.renderBucket(c.baseURL(c.r), b, full), nil
}

func deleteBucket(c *call) (any, error) {
	return nil, c.st.DeleteBucket(c.v["bucket"], c.conds("if"))
}

func restoreBucket(c *call) (any, error) {
	b, err := c.st.RestoreBucket(c.v["bucket"], c.int64("generation"))
	if err != nil {
		return nil, err
	}
	return c.renderBucket(c.baseURL(c.r), b, c.fullProjection()), nil
}

func lockRetention(c *call) (any, error) {
	b, err := c.st.UpdateBucket(c.v["bucket"], c.conds("if"), func(b *store.Bucket) error {
		if b.Attrs.Get("retentionPolicy") == nil {
			return store.Invalid("Bucket does not have a retention policy.")
		}
		sub(b.Attrs, "retentionPolicy")["isLocked"] = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c.renderBucket(c.baseURL(c.r), b, false), nil
}

func storageLayout(c *call) (any, error) {
	b, err := c.st.GetBucket(c.v["bucket"], store.Conds{})
	if err != nil {
		return nil, err
	}
	m := map[string]any{"kind": "storage#storageLayout", "bucket": b.Name, "location": b.Attrs["location"], "locationType": b.Attrs["locationType"],
		"hierarchicalNamespace": map[string]any{"enabled": b.Hierarchical()}}
	if v := b.Attrs["customPlacementConfig"]; v != nil {
		m["customPlacementConfig"] = v
	}
	return m, nil
}

// ---- operations ----

// operation records a long-running operation. Work is done synchronously, so
// it is always complete.
func (c *call) operation(bucket, typ string, metadata, response map[string]any) (any, error) {
	now := discovery.FormatTime(c.st.Now())
	metadata["commonMetadata"] = map[string]any{"type": typ, "createTime": now, "endTime": now, "updateTime": now, "progressPercent": 100}
	op := map[string]any{"kind": "storage#operation", "done": true, "response": response, "metadata": metadata}
	id, err := c.st.AddOperation(bucket, op)
	if err != nil {
		return nil, err
	}
	return c.renderOperation(bucket, id, op), nil
}

func (c *call) renderOperation(bucket, id string, op map[string]any) map[string]any {
	m := map[string]any(store.Attrs(op).Clone())
	m["name"] = "projects/_/buckets/" + bucket + "/operations/" + id
	m["selfLink"] = bucketLink(c.baseURL(c.r), bucket) + "/operations/" + id
	return m
}

func getOperation(c *call) (any, error) {
	ops, err := c.st.Operations(c.v["bucket"])
	if err != nil {
		return nil, err
	}
	op := ops[c.v["operationId"]]
	if op == nil {
		return nil, store.NotFound("The specified operation does not exist.")
	}
	return c.renderOperation(c.v["bucket"], c.v["operationId"], op), nil
}

func listOperations(c *call) (any, error) {
	ops, err := c.st.Operations(c.v["bucket"])
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(ops))
	for id := range ops {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	items, next, err := page(c, ids, func(s string) string { return s }, func(id string) map[string]any { return c.renderOperation(c.v["bucket"], id, ops[id]) })
	if err != nil {
		return nil, err
	}
	m := listResponse("storage#operations", nil, next)
	if len(items) > 0 {
		m["operations"] = items
	}
	return m, nil
}

func cancelOperation(c *call) (any, error) {
	_, err := getOperation(c)
	return nil, err
}

// ---- notifications ----

func (c *call) renderNotification(id string, a store.Attrs) map[string]any {
	m := map[string]any(a.Clone())
	m["kind"], m["id"], m["etag"] = "storage#notification", id, id
	m["selfLink"] = bucketLink(c.baseURL(c.r), c.v["bucket"]) + "/notificationConfigs/" + id
	return m
}

func insertNotification(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	a := store.Attrs(body)
	if a.Str("topic") == "" || a.Str("payload_format") == "" {
		return nil, store.Required("Required")
	}
	id, err := c.st.AddNotification(c.v["bucket"], a)
	if err != nil {
		return nil, err
	}
	return c.renderNotification(id, a), nil
}

func listNotifications(c *call) (any, error) {
	all, err := c.st.Notifications(c.v["bucket"])
	if err != nil {
		return nil, err
	}
	var items []any
	for i := 1; len(items) < len(all); i++ {
		if a, ok := all[strconv.Itoa(i)]; ok {
			items = append(items, c.renderNotification(strconv.Itoa(i), a))
		}
	}
	return listResponse("storage#notifications", items, ""), nil
}

func getNotification(c *call) (any, error) {
	all, err := c.st.Notifications(c.v["bucket"])
	if err != nil {
		return nil, err
	}
	a, ok := all[c.v["notification"]]
	if !ok {
		return nil, store.NotFound("Notification %s not found", c.v["notification"])
	}
	return c.renderNotification(c.v["notification"], a), nil
}

func deleteNotification(c *call) (any, error) {
	return nil, c.st.DeleteNotification(c.v["bucket"], c.v["notification"])
}

// ---- projects ----

func (c *call) renderHMAC(k *store.HMACKey) map[string]any {
	m := map[string]any{"kind": "storage#hmacKeyMetadata", "id": k.Project + "/" + k.AccessID, "accessId": k.AccessID, "projectId": k.Project,
		"serviceAccountEmail": k.Email, "state": k.State, "etag": store.MetaETag(k.Rev),
		"selfLink": c.baseURL(c.r) + "/storage/v1/projects/" + url.PathEscape(k.Project) + "/hmacKeys/" + k.AccessID}
	setTime(m, "timeCreated", k.Created)
	setTime(m, "updated", k.Updated)
	return m
}

func createHMAC(c *call) (any, error) {
	now := c.st.Now()
	k := &store.HMACKey{AccessID: "GOOG1E" + strings.ToUpper(store.RandomHex(28))[:55], Secret: store.RandomHex(20), Project: c.v["projectId"],
		Email: c.q.Get("serviceAccountEmail"), State: "ACTIVE", Created: now, Updated: now, Rev: 1}
	c.st.PutHMAC(k)
	return map[string]any{"kind": "storage#hmacKey", "secret": k.Secret, "metadata": c.renderHMAC(k)}, nil
}

func (c *call) hmacKey() (*store.HMACKey, error) {
	k := c.st.GetHMAC(c.v["projectId"], c.v["accessId"])
	if k == nil {
		return nil, store.NotFound("Access ID not found in project %s.", c.v["projectId"])
	}
	return k, nil
}

func getHMAC(c *call) (any, error) {
	k, err := c.hmacKey()
	if err != nil {
		return nil, err
	}
	return c.renderHMAC(k), nil
}

func listHMAC(c *call) (any, error) {
	keys := slices.DeleteFunc(c.st.ListHMAC(c.v["projectId"]), func(k *store.HMACKey) bool {
		e := c.q.Get("serviceAccountEmail")
		return e != "" && e != k.Email || k.State == "DELETED" && !c.flag("showDeletedKeys")
	})
	items, next, err := page(c, keys, func(k *store.HMACKey) string { return k.AccessID }, c.renderHMAC)
	if err != nil {
		return nil, err
	}
	return listResponse("storage#hmacKeysMetadata", items, next), nil
}

func (c *call) setHMACState(state string) (*store.HMACKey, error) {
	k, err := c.hmacKey()
	if err != nil {
		return nil, err
	}
	if k.State == "DELETED" {
		return nil, store.Invalid("Cannot update a deleted key.")
	}
	if state == "DELETED" && k.State != "INACTIVE" {
		return nil, store.Invalid("Cannot delete keys in 'ACTIVE' state.")
	}
	n := *k
	n.State, n.Updated = state, c.st.Now()
	n.Rev++
	c.st.PutHMAC(&n)
	return &n, nil
}

func updateHMAC(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	state := store.Attrs(body).Str("state")
	if state != "ACTIVE" && state != "INACTIVE" {
		return nil, store.Invalid("Invalid state: '%s'", state)
	}
	if k := c.st.GetHMAC(c.v["projectId"], c.v["accessId"]); k != nil {
		if e := store.Attrs(body).Str("etag"); e != "" && e != store.MetaETag(k.Rev) {
			return nil, store.PreconditionFailed()
		}
	}
	k, err := c.setHMACState(state)
	if err != nil {
		return nil, err
	}
	return c.renderHMAC(k), nil
}

func deleteHMAC(c *call) (any, error) {
	_, err := c.setHMACState("DELETED")
	return nil, err
}

func getServiceAccount(c *call) (any, error) {
	return map[string]any{"kind": "storage#serviceAccount",
		"email_address": "service-" + strconv.FormatUint(store.ProjectNumber(c.v["projectId"]), 10) + "@gs-project-accounts.iam.gserviceaccount.com"}, nil
}

// ---- folders ----

func (c *call) managed() bool { return strings.HasPrefix(c.m.ID, "storage.managedFolders.") }

func (c *call) renderFolder(f *store.Folder) map[string]any {
	kind, coll := "storage#folder", "/folders/"
	if c.managed() {
		kind, coll = "storage#managedFolder", "/managedFolders/"
	}
	b := c.v["bucket"]
	m := map[string]any(f.Attrs.Clone())
	m["kind"], m["bucket"], m["name"], m["id"] = kind, b, f.Name, b+"/"+f.Name
	m["metageneration"] = itoa(f.Metageneration)
	m["selfLink"] = bucketLink(c.baseURL(c.r), b) + coll + escape(f.Name)
	setTime(m, "createTime", f.Created)
	setTime(m, "updateTime", f.Updated)
	return m
}

func (c *call) folder() string { return c.v["folder"] + c.v["managedFolder"] }

func insertFolder(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	f, err := c.st.CreateFolder(c.v["bucket"], store.Attrs(body).Str("name"), c.managed(), c.flag("recursive"))
	if err != nil {
		return nil, err
	}
	return c.renderFolder(f), nil
}

func getFolder(c *call) (any, error) {
	f, err := c.st.GetFolder(c.v["bucket"], c.folder(), c.managed(), c.conds("if"))
	if err != nil {
		return nil, err
	}
	return c.renderFolder(f), nil
}

func listFolders(c *call) (any, error) {
	prefix, delim := c.q.Get("prefix"), c.q.Get("delimiter")
	if !c.managed() && prefix != "" && !strings.HasSuffix(prefix, "/") {
		return nil, store.Invalid("The prefix of a folder listing must end with a slash.")
	}
	if delim != "" && delim != "/" {
		return nil, store.Invalid("The only supported delimiter is '/'.")
	}
	all, err := c.st.ListFolders(c.v["bucket"], c.managed(), prefix)
	if err != nil {
		return nil, err
	}
	all = slices.DeleteFunc(all, func(f *store.Folder) bool {
		if v := c.q.Get("startOffset"); v != "" && f.Name < v {
			return true
		}
		if v := c.q.Get("endOffset"); v != "" && f.Name >= v {
			return true
		}
		return delim != "" && strings.Contains(strings.TrimSuffix(f.Name[len(prefix):], "/"), "/")
	})
	kind := "storage#folders"
	if c.managed() {
		kind = "storage#managedFolders"
	}
	items, next, err := page(c, all, func(f *store.Folder) string { return f.Name }, c.renderFolder)
	if err != nil {
		return nil, err
	}
	return listResponse(kind, items, next), nil
}

func updateManagedFolder(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	f, err := c.st.UpdateFolder(c.v["bucket"], c.folder(), true, c.conds("if"), func(f *store.Folder) error {
		c.clearFields(f.Attrs)
		if v, ok := body["rapidCacheConfig"]; ok {
			mergePatch(f.Attrs, map[string]any{"rapidCacheConfig": v})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c.renderFolder(f), nil
}

func deleteFolder(c *call) (any, error) {
	return nil, c.st.DeleteFolder(c.v["bucket"], c.folder(), c.managed(), c.flag("allowNonEmpty"), false, c.conds("if"))
}

func deleteFolderRecursive(c *call) (any, error) {
	if err := c.st.DeleteFolder(c.v["bucket"], c.folder(), false, true, true, c.conds("if")); err != nil {
		return nil, err
	}
	return c.operation(c.v["bucket"], "delete-folder-recursive", map[string]any{"folderId": c.folder()}, map[string]any{})
}

func renameFolder(c *call) (any, error) {
	f, err := c.st.RenameFolder(c.v["bucket"], c.v["sourceFolder"], c.v["destinationFolder"], c.conds("ifSource"))
	if err != nil {
		return nil, err
	}
	return c.operation(c.v["bucket"], "rename-folder", map[string]any{"sourceFolderId": c.v["sourceFolder"], "destinationFolderId": c.v["destinationFolder"]}, c.renderFolder(f))
}

// ---- IAM ----

func (c *call) iamTarget() (iam store.Attrs, etag, resource string, err error) {
	bucket := c.v["bucket"]
	b, err := c.st.GetBucket(bucket, store.Conds{})
	if err != nil {
		return nil, "", "", err
	}
	resource = "projects/_/buckets/" + bucket
	project := b.Project
	switch {
	case c.v["object"] != "":
		o, err := c.st.GetObject(bucket, c.v["object"], c.int64("generation"), store.Conds{})
		if err != nil {
			return nil, "", "", err
		}
		iam, etag, resource = o.IAM, o.ETag(), resource+"/objects/"+o.Name
	case c.v["managedFolder"] != "":
		f, err := c.st.GetFolder(bucket, c.v["managedFolder"], true, store.Conds{})
		if err != nil {
			return nil, "", "", err
		}
		iam, etag, resource = f.IAM, store.MetaETag(f.Metageneration), resource+"/managedFolders/"+f.Name
	default:
		iam, etag = b.IAM, store.MetaETag(b.Metageneration)
		if iam == nil {
			bind := func(role string, members ...any) map[string]any {
				return map[string]any{"role": role, "members": members}
			}
			owners := []any{"projectEditor:" + project, "projectOwner:" + project}
			l := []any{bind("roles/storage.legacyBucketOwner", owners...), bind("roles/storage.legacyBucketReader", "projectViewer:"+project)}
			if b.UniformAccess() {
				l = append(l, bind("roles/storage.legacyObjectOwner", owners...), bind("roles/storage.legacyObjectReader", "projectViewer:"+project))
			}
			iam = store.Attrs{"version": int64(1), "bindings": l}
		}
	}
	return iam, etag, resource, nil
}

func getIAM(c *call) (any, error) {
	iam, etag, resource, err := c.iamTarget()
	if err != nil {
		return nil, err
	}
	m := map[string]any(iam.Clone())
	if m["version"] == nil {
		m["version"] = int64(1)
	}
	m["kind"], m["resourceId"], m["etag"] = "storage#policy", resource, etag
	return m, nil
}

func setIAM(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	_, etag, _, err := c.iamTarget()
	if err != nil {
		return nil, err
	}
	p := store.Attrs(body)
	if e := p.Str("etag"); e != "" && e != etag {
		return nil, store.PreconditionFailed()
	}
	l, _ := p["bindings"].([]any)
	for _, b := range l {
		if m, ok := b.(map[string]any); ok && m["condition"] != nil && p["version"] != int64(3) {
			return nil, store.Invalid("Policies with conditional role bindings must specify version 3.")
		}
	}
	iam := store.Attrs{"version": p["version"], "bindings": l}
	if iam["version"] == nil {
		iam["version"] = int64(1)
	}
	switch {
	case c.v["object"] != "":
		_, err = c.st.UpdateObject(c.v["bucket"], c.v["object"], c.int64("generation"), store.Conds{}, func(_ *store.Bucket, o *store.Object) error { o.IAM = iam; return nil })
	case c.v["managedFolder"] != "":
		_, err = c.st.UpdateFolder(c.v["bucket"], c.v["managedFolder"], true, store.Conds{}, func(f *store.Folder) error { f.IAM = iam; return nil })
	default:
		_, err = c.st.UpdateBucket(c.v["bucket"], store.Conds{}, func(b *store.Bucket) error { b.IAM = iam; return nil })
	}
	if err != nil {
		return nil, err
	}
	return getIAM(c)
}

// testIAM grants everything: the emulator does not enforce access control.
func testIAM(c *call) (any, error) {
	if _, _, _, err := c.iamTarget(); err != nil {
		return nil, err
	}
	m := map[string]any{"kind": "storage#testIamPermissionsResponse"}
	if p := c.q["permissions"]; len(p) > 0 {
		m["permissions"] = p
	}
	return m, nil
}

// ---- ACLs ----

type aclTarget struct {
	attr   string // "acl" or "defaultObjectAcl"
	what   string
	render func(map[string]any) map[string]any
	list   []any
	update func(func([]any) ([]any, error)) error
}

func (c *call) aclTarget() (*aclTarget, error) {
	bucket, base := c.v["bucket"], c.baseURL(c.r)
	b, err := c.st.GetBucket(bucket, store.Conds{})
	if err != nil {
		return nil, err
	}
	t := &aclTarget{attr: "acl", what: "a bucket"}
	etag := store.MetaETag(b.Metageneration)
	edit := func(a store.Attrs, fn func([]any) ([]any, error)) error {
		l, _ := a[t.attr].([]any)
		l, err := fn(l)
		if err == nil {
			a[t.attr] = l
		}
		return err
	}
	switch {
	case strings.HasPrefix(c.m.ID, "storage.objectAccessControls."):
		t.what = "an object"
		o, err := c.st.GetObject(bucket, c.v["object"], c.int64("generation"), store.Conds{})
		if err != nil {
			return nil, err
		}
		t.list, _ = o.Attrs["acl"].([]any)
		t.render = func(e map[string]any) map[string]any {
			return renderACL(base, "storage#objectAccessControl", e, bucket, o, o.ETag())
		}
		t.update = func(fn func([]any) ([]any, error)) error {
			_, err := c.st.UpdateObject(bucket, o.Name, o.Generation, store.Conds{}, func(_ *store.Bucket, o *store.Object) error { return edit(o.Attrs, fn) })
			return err
		}
	default:
		t.render = func(e map[string]any) map[string]any {
			return renderACL(base, "storage#bucketAccessControl", e, bucket, nil, etag)
		}
		if strings.HasPrefix(c.m.ID, "storage.defaultObjectAccessControls.") {
			t.attr = "defaultObjectAcl"
			t.render = func(e map[string]any) map[string]any { return renderDefaultACL(e, etag) }
		}
		t.list, _ = b.Attrs[t.attr].([]any)
		t.update = func(fn func([]any) ([]any, error)) error {
			_, err := c.st.UpdateBucket(bucket, store.Conds{}, func(b *store.Bucket) error { return edit(b.Attrs, fn) })
			return err
		}
	}
	if b.UniformAccess() {
		verb := c.m.ID[strings.LastIndex(c.m.ID, ".")+1:]
		if verb == "list" {
			verb = "get"
		}
		return nil, store.ErrUniformAccess(verb, t.what)
	}
	return t, nil
}

func findACL(l []any, entity string) int {
	return slices.IndexFunc(l, func(e any) bool { return strings.EqualFold(e.(map[string]any)["entity"].(string), entity) })
}

func listACL(c *call) (any, error) {
	t, err := c.aclTarget()
	if err != nil {
		return nil, err
	}
	items := make([]any, len(t.list))
	for i, e := range t.list {
		items[i] = t.render(e.(map[string]any))
	}
	kind := "storage#objectAccessControls"
	if strings.HasPrefix(c.m.ID, "storage.bucketAccessControls.") {
		kind = "storage#bucketAccessControls"
	}
	return listResponse(kind, items, ""), nil
}

func getACL(c *call) (any, error) {
	t, err := c.aclTarget()
	if err != nil {
		return nil, err
	}
	i := findACL(t.list, c.v["entity"])
	if i < 0 {
		return nil, store.NotFound("The specified ACL entry was not found.")
	}
	return t.render(t.list[i].(map[string]any)), nil
}

func writeACL(c *call) (any, error) {
	body, err := c.body()
	if err != nil {
		return nil, err
	}
	t, err := c.aclTarget()
	if err != nil {
		return nil, err
	}
	entity, role := c.v["entity"], strings.ToUpper(store.Attrs(body).Str("role"))
	insert := entity == ""
	upsert := insert || c.r.Method == "PUT" // the Go client creates entries with PUT
	if insert {
		entity = store.Attrs(body).Str("entity")
	}
	if entity == "" || role == "" {
		return nil, store.Required("Required")
	}
	if role != "OWNER" && role != "READER" && role != "WRITER" {
		return nil, store.Invalid("Invalid role: %s", role)
	}
	e := map[string]any{"entity": entity, "role": role}
	err = t.update(func(l []any) ([]any, error) {
		i := findACL(l, entity)
		if i < 0 {
			if !upsert {
				return nil, store.NotFound("The specified ACL entry was not found.")
			}
			return append(l, e), nil
		}
		l[i] = e
		return l, nil
	})
	if err != nil {
		return nil, err
	}
	if t, err = c.aclTarget(); err != nil { // re-read for the new etag
		return nil, err
	}
	return t.render(e), nil
}

func deleteACL(c *call) (any, error) {
	t, err := c.aclTarget()
	if err != nil {
		return nil, err
	}
	return nil, t.update(func(l []any) ([]any, error) {
		i := findACL(l, c.v["entity"])
		if i < 0 {
			return nil, store.NotFound("The specified ACL entry was not found.")
		}
		return slices.Delete(l, i, i+1), nil
	})
}
