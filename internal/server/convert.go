package server

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/storagepb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// The JSON form of the protos and the resources of the JSON API differ in some
// names and formats only. These functions translate between the two.

// Names in the JSON form of a proto and in the JSON API.
var (
	objectNames = map[string]string{"createTime": "timeCreated", "updateTime": "updated", "deleteTime": "timeDeleted", "finalizeTime": "timeFinalized",
		"updateStorageClassTime": "timeStorageClassUpdated", "retentionExpireTime": "retentionExpirationTime", "kmsKey": "kmsKeyName"}
	bucketNames = map[string]string{"createTime": "timeCreated", "updateTime": "updated", "iamConfig": "iamConfiguration", "satisfiesPzs": "satisfiesPZS"}
	// second level, by the JSON API's name of the first
	nestedNames = map[string]map[string]string{
		"encryption":       {"defaultKmsKey": "defaultKmsKeyName"},
		"retentionPolicy":  {"retentionDuration": "retentionPeriod"},
		"softDeletePolicy": {"retentionDuration": "retentionDurationSeconds"},
	}
	// lifecycle conditions, all others are the same
	conditionNames = map[string]string{"ageDays": "age"}
)

func rename(m map[string]any, names map[string]string, toProto bool) {
	for p, j := range names {
		from, to := p, j
		if toProto {
			from, to = j, p
		}
		if v, ok := m[from]; ok {
			delete(m, from)
			m[to] = v
		}
	}
}

func toJSON(m proto.Message) map[string]any {
	out := map[string]any{}
	data, err := protojson.Marshal(m)
	if err == nil {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		err = dec.Decode(&out)
	}
	if err != nil { // the message was just decoded from the wire
		panic(err)
	}
	return out
}

// fromJSON fills m; fields it does not have are dropped.
func fromJSON[M proto.Message](v map[string]any, m M) (M, error) {
	data, err := json.Marshal(v)
	if err == nil {
		err = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, m)
	}
	return m, err
}

func message(m map[string]any, key string) map[string]any { x, _ := m[key].(map[string]any); return x }

const bucketPrefix = "projects/_/buckets/"

// projectAliases adds the alternative names of project entities.
func projectAliases(l any) {
	items, _ := l.([]any)
	for _, x := range items {
		e, _ := x.(map[string]any)
		if entity, _ := e["entity"].(string); strings.HasPrefix(entity, "project-") {
			e["entityAlt"] = entity
		}
	}
}

// lastPerEntity drops earlier ACL entries of the same entity: clients change a
// role by appending to what they have read.
func lastPerEntity(m map[string]any, key string) {
	l, ok := m[key].([]any)
	if !ok {
		return
	}
	var out []any
	for i, e := range l {
		if !slices.ContainsFunc(l[i+1:], func(x any) bool { return x.(map[string]any)["entity"] == e.(map[string]any)["entity"] }) {
			out = append(out, e)
		}
	}
	m[key] = out
}

func crcBase64(n any) string {
	var c uint32
	fmt.Sscan(fmt.Sprint(n), &c)
	return crcString(c)
}

func crcNumber(s any) any {
	v, _ := s.(string)
	b, err := base64.StdEncoding.DecodeString(v)
	if err != nil || len(b) != 4 {
		return nil
	}
	return binary.BigEndian.Uint32(b)
}

func objectBody(o *storagepb.Object) map[string]any {
	if o == nil {
		return map[string]any{}
	}
	m := toJSON(o)
	rename(m, objectNames, false)
	delete(m, "bucket")
	lastPerEntity(m, "acl")
	for _, k := range []string{"crc32c", "md5Hash"} {
		if v := message(m, "checksums")[k]; v != nil {
			if m[k] = v; k == "crc32c" {
				m[k] = crcBase64(v)
			}
		}
	}
	delete(m, "checksums")
	if r := message(m, "retention"); r != nil {
		mode, _ := r["mode"].(string)
		r["mode"] = map[string]string{"UNLOCKED": "Unlocked", "LOCKED": "Locked"}[mode]
	}
	return m
}

func objectProto(m map[string]any) (*storagepb.Object, error) {
	rename(m, objectNames, true)
	m["bucket"] = bucketPrefix + fmt.Sprint(m["bucket"])
	sums := map[string]any{}
	if v := crcNumber(m["crc32c"]); v != nil {
		sums["crc32c"] = v
	}
	if v := m["md5Hash"]; v != nil {
		sums["md5Hash"] = v
	}
	if len(sums) > 0 {
		m["checksums"] = sums
	}
	if r := message(m, "retention"); r != nil {
		r["mode"] = strings.ToUpper(fmt.Sprint(r["mode"]))
	}
	if e := message(m, "customerEncryption"); e != nil {
		e["keySha256Bytes"] = e["keySha256"]
	}
	projectAliases(m["acl"])
	return fromJSON(m, &storagepb.Object{})
}

func conditions(m map[string]any, fn func(map[string]any)) {
	rules, _ := message(m, "lifecycle")["rule"].([]any)
	for _, r := range rules {
		if r, ok := r.(map[string]any); ok {
			if c := message(r, "condition"); c != nil {
				fn(c)
			}
		}
	}
}

var conditionDates = []string{"createdBefore", "customTimeBefore", "noncurrentTimeBefore"}

func bucketBody(b *storagepb.Bucket) map[string]any {
	if b == nil {
		return map[string]any{}
	}
	m := toJSON(b)
	rename(m, bucketNames, false)
	lastPerEntity(m, "acl")
	lastPerEntity(m, "defaultObjectAcl")
	for k, names := range nestedNames {
		rename(message(m, k), names, false)
	}
	for k, field := range map[string]string{"retentionPolicy": "retentionPeriod", "softDeletePolicy": "retentionDurationSeconds"} {
		if x := message(m, k); x != nil && x[field] != nil {
			d, _ := time.ParseDuration(x[field].(string))
			x[field] = itoa(int64(d / time.Second))
		}
	}
	// bucketPolicyOnly is an alias in the JSON API
	if iam := message(m, "iamConfiguration"); iam["uniformBucketLevelAccess"] != nil {
		iam["bucketPolicyOnly"] = maps.Clone(message(iam, "uniformBucketLevelAccess"))
	}
	// Protobuf drops false values, but these messages mean something even when empty.
	for k, field := range map[string]string{"versioning": "enabled", "billing": "requesterPays", "autoclass": "enabled"} {
		if x := message(m, k); x != nil && x[field] == nil {
			x[field] = false
		}
	}
	// The Java client removes the policy by leaving out the duration only.
	if p := message(m, "retentionPolicy"); p != nil && p["retentionPeriod"] == nil {
		m["retentionPolicy"] = map[string]any{}
	}
	if l := message(m, "logging"); l != nil {
		if name, _ := splitResource(fmt.Sprint(l["logBucket"])); name != "" {
			l["logBucket"] = name
		} else if l["logBucket"] == bucketPrefix { // how the Go client removes the configuration
			delete(l, "logBucket")
		}
	}
	conditions(m, func(c map[string]any) {
		rename(c, conditionNames, false)
		for _, k := range conditionDates {
			if d := message(c, k); d != nil {
				n := func(k string) (i int) { fmt.Sscan(fmt.Sprint(d[k]), &i); return i }
				c[k] = fmt.Sprintf("%04d-%02d-%02d", n("year"), n("month"), n("day"))
			}
		}
	})
	return m
}

func bucketProto(m map[string]any) (*storagepb.Bucket, error) {
	rename(m, bucketNames, true)
	for k, names := range nestedNames {
		rename(message(m, k), names, true)
	}
	for _, k := range []string{"retentionPolicy", "softDeletePolicy"} {
		if x := message(m, k); x["retentionDuration"] != nil {
			x["retentionDuration"] = fmt.Sprint(x["retentionDuration"]) + "s"
		}
	}
	if u := message(message(m, "iamConfig"), "uniformBucketLevelAccess"); u["lockedTime"] != nil {
		u["lockTime"] = u["lockedTime"]
	}
	if l := message(m, "logging"); l["logBucket"] != nil {
		l["logBucket"] = bucketPrefix + fmt.Sprint(l["logBucket"])
	}
	if r := message(m, "objectRetention"); r != nil {
		r["enabled"] = r["mode"] == "Enabled"
	}
	conditions(m, func(c map[string]any) {
		rename(c, conditionNames, true)
		for _, k := range conditionDates {
			if t, err := time.Parse(time.DateOnly, fmt.Sprint(c[k])); err == nil {
				c[k] = map[string]any{"year": t.Year(), "month": int(t.Month()), "day": t.Day()}
			}
		}
	})
	m["bucketId"], m["name"] = m["name"], bucketPrefix+fmt.Sprint(m["name"])
	m["project"] = "projects/" + fmt.Sprint(m["projectNumber"])
	projectAliases(m["acl"])
	projectAliases(m["defaultObjectAcl"])
	return fromJSON(m, &storagepb.Bucket{})
}

// ---- field masks ----

// readMask cuts a resource down to the requested fields. Without a mask it has
// all but the ACLs and the owner, the default of all methods except GetBucket.
func readMask(m proto.Message, mask *fieldmaskpb.FieldMask) error {
	r := m.ProtoReflect()
	if mask == nil {
		for _, k := range []protoreflect.Name{"acl", "default_object_acl", "owner"} {
			if f := r.Descriptor().Fields().ByName(k); f != nil {
				r.Clear(f)
			}
		}
		return nil
	}
	type tree map[string]tree
	keep := tree{}
	for _, p := range mask.GetPaths() {
		if p == "*" {
			return nil
		}
		if err := checkPath(r.Descriptor(), p); err != nil {
			return err
		}
		t := keep
		for _, s := range strings.Split(p, ".") {
			if t[s] == nil {
				t[s] = tree{}
			}
			t = t[s]
		}
		t["*"] = tree{}
	}
	var prune func(protoreflect.Message, tree)
	prune = func(r protoreflect.Message, t tree) {
		if t["*"] != nil {
			return
		}
		r.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			sub := t[string(f.Name())]
			switch {
			case sub == nil:
				r.Clear(f)
			case f.Message() != nil && f.IsList():
				for l, i := v.List(), 0; i < l.Len(); i++ {
					prune(l.Get(i).Message(), sub)
				}
			case f.Message() != nil && !f.IsMap():
				prune(v.Message(), sub)
			}
			return true
		})
	}
	prune(r, keep)
	return nil
}

func checkPath(d protoreflect.MessageDescriptor, path string) error {
	for _, s := range strings.Split(path, ".") {
		if d == nil {
			return store.Invalid("Invalid field mask path: %s", path)
		}
		f := d.Fields().ByName(protoreflect.Name(s))
		if f == nil {
			return store.Invalid("Invalid field mask path: %s", path)
		}
		if f.IsMap() {
			return nil // the rest is a key
		}
		d = f.Message()
	}
	return nil
}

// updateMask reduces the body of an update to the masked fields and records that
// these are replaced as a whole. Masked fields without a value are cleared.
func (r *rpc) updateMask(m proto.Message, mask *fieldmaskpb.FieldMask, names map[string]string, full map[string]any) map[string]any {
	if len(mask.GetPaths()) == 0 {
		r.fail(store.Required("The update mask must have at least one field."))
	}
	body := map[string]any{}
	for _, p := range mask.GetPaths() {
		if p == "*" {
			r.put, r.clear = true, nil
			return full
		}
		d := m.ProtoReflect().Descriptor()
		if err := checkPath(d, p); err != nil {
			r.fail(err)
			return body
		}
		var path []string
		for rest := p; rest != ""; {
			seg, tail, _ := strings.Cut(rest, ".")
			f := d.Fields().ByName(protoreflect.Name(seg))
			name := f.JSONName()
			switch len(path) {
			case 0:
				if n := names[name]; n != "" {
					name = n
				}
			case 1:
				if n := nestedNames[path[0]][name]; n != "" {
					name = n
				}
			}
			path, rest, d = append(path, name), tail, f.Message()
			if f.IsMap() && rest != "" { // a key, in backquotes if it is not an identifier
				path = append(path, strings.Trim(rest, "`"))
				break
			}
		}
		r.replace(body, full, path)
		if len(path) > 1 && path[1] == "uniformBucketLevelAccess" {
			r.replace(body, full, append([]string{path[0], "bucketPolicyOnly"}, path[2:]...))
		}
	}
	return body
}

func (r *rpc) replace(body, full map[string]any, path []string) {
	r.clear = append(r.clear, path)
	v := store.Attrs(full).Get(path...)
	if m, ok := v.(map[string]any); v == nil || ok && len(m) == 0 {
		return
	}
	for _, k := range path[:len(path)-1] {
		body = sub(body, k)
	}
	body[path[len(path)-1]] = v
}

// clearFields removes what a gRPC update replaces, except for immutable fields.
func (c *call) clearFields(a store.Attrs, immutable ...string) {
	for _, p := range c.clear {
		if slices.Contains(immutable, p[0]) {
			continue
		}
		m := map[string]any(a)
		for _, k := range p[:len(p)-1] {
			m = message(m, k)
		}
		delete(m, p[len(p)-1])
	}
}
