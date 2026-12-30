package server

import (
	"bytes"
	"context"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/controlpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/iampb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/longrunningpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/storagepb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/typepb/date"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

func (e *env) dial() *grpc.ClientConn {
	e.t.Helper()
	conn, err := grpc.NewClient(strings.TrimPrefix(e.url, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { conn.Close() })
	return conn
}

func (e *env) grpc() (storagepb.StorageClient, controlpb.StorageControlClient) {
	conn := e.dial()
	return storagepb.NewStorageClient(conn), controlpb.NewStorageControlClient(conn)
}

func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("got %v, want %v", err, code)
	}
}

func mask(p ...string) *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: p} }

const grpcBucket = "projects/_/buckets/grpc-bucket"

func grpcSetup(t *testing.T, b *storagepb.Bucket) (*env, storagepb.StorageClient, controlpb.StorageControlClient, *storagepb.Bucket) {
	e := start(t, "")
	c, ctl := e.grpc()
	b.Project = "projects/p1"
	return e, c, ctl, must(c.CreateBucket(t.Context(), &storagepb.CreateBucketRequest{Parent: "projects/_", BucketId: "grpc-bucket", Bucket: b}))(t)
}

func grpcWrite(t *testing.T, c storagepb.StorageClient, o *storagepb.Object, data string) *storagepb.Object {
	t.Helper()
	o.Bucket = grpcBucket
	st := must(c.WriteObject(t.Context()))(t)
	_ = st.Send(&storagepb.WriteObjectRequest{
		FirstMessage: &storagepb.WriteObjectRequest_WriteObjectSpec{WriteObjectSpec: &storagepb.WriteObjectSpec{Resource: o}},
		Data:         &storagepb.WriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: []byte(data), Crc32C: proto.Uint32(store.CRC32C([]byte(data)))}},
		FinishWrite:  true})
	return must(st.CloseAndRecv())(t).GetResource()
}

func grpcRead(c storagepb.StorageClient, req *storagepb.ReadObjectRequest) (string, *storagepb.ReadObjectResponse, error) {
	req.Bucket = grpcBucket
	st, err := c.ReadObject(context.Background(), req)
	if err != nil {
		return "", nil, err
	}
	var b bytes.Buffer
	var first *storagepb.ReadObjectResponse
	for {
		m, err := st.Recv()
		if err == io.EOF {
			return b.String(), first, nil
		}
		if err != nil {
			return "", nil, err
		}
		if first == nil {
			first = m
		}
		b.Write(m.GetChecksummedData().GetContent())
	}
}

func TestGRPCBuckets(t *testing.T) {
	e, c, _, b := grpcSetup(t, &storagepb.Bucket{
		Location: "eu", StorageClass: "NEARLINE", Labels: map[string]string{"a.b": "1", "c": "2"},
		Versioning: &storagepb.Bucket_Versioning{Enabled: true}, Billing: &storagepb.Bucket_Billing{RequesterPays: true},
		RetentionPolicy: &storagepb.Bucket_RetentionPolicy{RetentionDuration: durationpb.New(time.Minute)},
		Cors:            []*storagepb.Bucket_Cors{{Origin: []string{"*"}, MaxAgeSeconds: 5}},
		Logging:         &storagepb.Bucket_Logging{LogBucket: "projects/_/buckets/logs"},
		Encryption:      &storagepb.Bucket_Encryption{DefaultKmsKey: "projects/p/locations/l/keyRings/r/cryptoKeys/k"},
		Lifecycle: &storagepb.Bucket_Lifecycle{Rule: []*storagepb.Bucket_Lifecycle_Rule{{Action: &storagepb.Bucket_Lifecycle_Rule_Action{Type: "Delete"},
			Condition: &storagepb.Bucket_Lifecycle_Rule_Condition{AgeDays: proto.Int32(3), CreatedBefore: &date.Date{Year: 2024, Month: 2, Day: 9}}}}},
	})
	if b.Name != grpcBucket || b.BucketId != "grpc-bucket" || b.Location != "EU" || b.Metageneration != 1 || !strings.HasPrefix(b.Project, "projects/") || len(b.Acl) == 0 {
		t.Errorf("bucket: %v", b)
	}
	if b.RetentionPolicy.RetentionDuration.Seconds != 60 || b.SoftDeletePolicy.RetentionDuration.Seconds != 7*86400 || b.Logging.LogBucket != "projects/_/buckets/logs" ||
		!strings.HasSuffix(b.Encryption.DefaultKmsKey, "/k") || b.Lifecycle.Rule[0].Condition.CreatedBefore.Month != 2 || *b.Lifecycle.Rule[0].Condition.AgeDays != 3 {
		t.Errorf("configuration: %v", b)
	}
	if j := e.do("GET", "/storage/v1/b/grpc-bucket", "").m; j["storageClass"] != "NEARLINE" || j["retentionPolicy"].(map[string]any)["retentionPeriod"] != "60" {
		t.Errorf("as JSON: %v", j)
	}

	// Only masked fields change, those without a value are cleared.
	u := must(c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket, Labels: map[string]string{"a.b": "9"}, StorageClass: "X",
		IamConfig: &storagepb.Bucket_IamConfig{UniformBucketLevelAccess: &storagepb.Bucket_IamConfig_UniformBucketLevelAccess{Enabled: true}}},
		UpdateMask: mask("labels.a.b", "labels.c", "cors", "iam_config"), IfMetagenerationMatch: proto.Int64(1)}))(t)
	if len(u.Labels) != 1 || u.Labels["a.b"] != "9" || len(u.Cors) != 0 || u.StorageClass != "NEARLINE" || !u.IamConfig.UniformBucketLevelAccess.Enabled || !u.Billing.RequesterPays {
		t.Errorf("updated: %v", u)
	}
	u = must(c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket, IamConfig: &storagepb.Bucket_IamConfig{}},
		UpdateMask: mask("iam_config.uniform_bucket_level_access", "retention_policy")}))(t)
	if u.IamConfig.UniformBucketLevelAccess.Enabled || u.RetentionPolicy != nil {
		t.Errorf("cleared: %v", u)
	}
	_, err := c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket}, UpdateMask: mask("labels"), IfMetagenerationMatch: proto.Int64(1)})
	wantCode(t, err, codes.FailedPrecondition)
	_, err = c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket, Etag: "old"}, UpdateMask: mask("labels")})
	wantCode(t, err, codes.FailedPrecondition)
	_, err = c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket}, UpdateMask: mask("nonsense")})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket}})
	wantCode(t, err, codes.InvalidArgument)

	// Empty messages clear as well; the last ACL entry of an entity counts.
	acl := append(u.Acl, &storagepb.BucketAccessControl{Entity: "allUsers", Role: "READER"}, &storagepb.BucketAccessControl{Entity: "allUsers", Role: "WRITER"})
	n := must(c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: &storagepb.Bucket{Name: grpcBucket, Acl: acl, Logging: &storagepb.Bucket_Logging{LogBucket: "projects/_/buckets/"}}, UpdateMask: mask("acl", "logging")}))(t)
	if len(n.Acl) != len(u.Acl)+1 || n.Acl[len(u.Acl)].Role != "WRITER" || n.Logging != nil {
		t.Errorf("ACL and logging: %v", n)
	}
	// How the Java client switches things off.
	off := &storagepb.Bucket{Name: grpcBucket, Versioning: &storagepb.Bucket_Versioning{}, Billing: &storagepb.Bucket_Billing{}, RetentionPolicy: &storagepb.Bucket_RetentionPolicy{EffectiveTime: timestamppb.Now()}}
	n = must(c.UpdateBucket(t.Context(), &storagepb.UpdateBucketRequest{Bucket: off, UpdateMask: mask("versioning", "billing", "retention_policy")}))(t)
	if n.Versioning == nil || n.Versioning.Enabled || n.Billing == nil || n.Billing.RequesterPays || n.RetentionPolicy != nil {
		t.Errorf("switched off: %v", n)
	}

	// read masks
	g := must(c.GetBucket(t.Context(), &storagepb.GetBucketRequest{Name: grpcBucket}))(t)
	if len(g.Acl) == 0 || len(g.DefaultObjectAcl) == 0 || g.Location != "EU" {
		t.Errorf("default mask: %v", g)
	}
	g = must(c.GetBucket(t.Context(), &storagepb.GetBucketRequest{Name: grpcBucket, ReadMask: mask("name", "iam_config.public_access_prevention")}))(t)
	if g.Name == "" || g.Location != "" || g.IamConfig.PublicAccessPrevention != "inherited" || g.IamConfig.UniformBucketLevelAccess != nil {
		t.Errorf("mask: %v", g)
	}

	l := must(c.ListBuckets(t.Context(), &storagepb.ListBucketsRequest{Parent: "projects/p1", PageSize: 1}))(t)
	if len(l.Buckets) != 1 || l.NextPageToken != "" || l.Buckets[0].Acl != nil {
		t.Errorf("list: %v", l)
	}
	_, err = c.CreateBucket(t.Context(), &storagepb.CreateBucketRequest{Parent: "projects/_", BucketId: "grpc-bucket", Bucket: &storagepb.Bucket{Project: "projects/p1"}})
	wantCode(t, err, codes.AlreadyExists)
	_, err = c.GetBucket(t.Context(), &storagepb.GetBucketRequest{Name: "grpc-bucket"})
	wantCode(t, err, codes.InvalidArgument)
	grpcWrite(t, c, &storagepb.Object{Name: "o"}, "x")
	_, err = c.DeleteBucket(t.Context(), &storagepb.DeleteBucketRequest{Name: grpcBucket})
	wantCode(t, err, codes.FailedPrecondition)
	_, err = c.GetBucket(t.Context(), &storagepb.GetBucketRequest{Name: "projects/_/buckets/none"})
	wantCode(t, err, codes.NotFound)

	p := must(c.GetIamPolicy(t.Context(), &iampb.GetIamPolicyRequest{Resource: grpcBucket}))(t)
	p.Bindings = append(p.Bindings, &iampb.Binding{Role: "roles/storage.objectViewer", Members: []string{"allUsers"}})
	if n := must(c.SetIamPolicy(t.Context(), &iampb.SetIamPolicyRequest{Resource: grpcBucket, Policy: p}))(t); len(n.Bindings) != len(p.Bindings) || bytes.Equal(n.Etag, p.Etag) {
		t.Errorf("policy: %v", n)
	}
	if r := must(c.TestIamPermissions(t.Context(), &iampb.TestIamPermissionsRequest{Resource: grpcBucket, Permissions: []string{"storage.objects.get"}}))(t); len(r.Permissions) != 1 {
		t.Errorf("permissions: %v", r)
	}
}

func TestGRPCObjects(t *testing.T) {
	e, c, _, _ := grpcSetup(t, &storagepb.Bucket{})
	o := grpcWrite(t, c, &storagepb.Object{Name: "a/ő", ContentType: "text/plain", Metadata: map[string]string{"k": "v", "x": "y"}}, "hello")
	if o.Bucket != grpcBucket || o.Size != 5 || *o.Checksums.Crc32C != store.CRC32C([]byte("hello")) || len(o.Checksums.Md5Hash) != 16 || o.FinalizeTime == nil || len(o.Acl) == 0 {
		t.Errorf("object: %v", o)
	}
	custom := timestamppb.New(time.Unix(1e9, 0))
	u := must(c.UpdateObject(t.Context(), &storagepb.UpdateObjectRequest{Object: &storagepb.Object{Name: "a/ő", Bucket: grpcBucket, Metadata: map[string]string{"k": "w"}, CustomTime: custom, TemporaryHold: true},
		UpdateMask: mask("metadata.k", "metadata.x", "content_type", "custom_time", "temporary_hold")}))(t)
	if u.Metadata["k"] != "w" || len(u.Metadata) != 1 || u.ContentType != "" || !u.CustomTime.AsTime().Equal(custom.AsTime()) || !u.TemporaryHold || u.Metageneration != 2 || u.StorageClass != "STANDARD" {
		t.Errorf("updated: %v", u)
	}
	u = must(c.UpdateObject(t.Context(), &storagepb.UpdateObjectRequest{Object: &storagepb.Object{Name: "a/ő", Bucket: grpcBucket}, UpdateMask: mask("temporary_hold")}))(t)
	if u.TemporaryHold || u.Metadata["k"] != "w" {
		t.Errorf("hold released: %v", u)
	}
	g := must(c.GetObject(t.Context(), &storagepb.GetObjectRequest{Bucket: grpcBucket, Object: "a/ő", IfGenerationMatch: &o.Generation, ReadMask: mask("size", "checksums.crc32c")}))(t)
	if g.Size != 5 || g.Name != "" || g.Checksums.Md5Hash != nil {
		t.Errorf("masked: %v", g)
	}
	_, err := c.GetObject(t.Context(), &storagepb.GetObjectRequest{Bucket: grpcBucket, Object: "a/ő", IfGenerationNotMatch: &o.Generation})
	wantCode(t, err, codes.Aborted)
	_, err = c.GetObject(t.Context(), &storagepb.GetObjectRequest{Bucket: grpcBucket, Object: "none"})
	wantCode(t, err, codes.NotFound)

	grpcWrite(t, c, &storagepb.Object{Name: "0"}, " world")
	comp := must(c.ComposeObject(t.Context(), &storagepb.ComposeObjectRequest{Destination: &storagepb.Object{Name: "sum", Bucket: grpcBucket, ContentType: "x/y"},
		SourceObjects:   []*storagepb.ComposeObjectRequest_SourceObject{{Name: "a/ő", Generation: o.Generation}, {Name: "0"}},
		ObjectChecksums: &storagepb.ObjectChecksums{Crc32C: proto.Uint32(store.CRC32C([]byte("hello world")))}}))(t)
	if comp.Size != 11 || comp.ComponentCount != 2 || comp.ContentType != "x/y" || comp.Checksums.Md5Hash != nil {
		t.Errorf("composed: %v", comp)
	}
	rw := must(c.RewriteObject(t.Context(), &storagepb.RewriteObjectRequest{SourceBucket: grpcBucket, SourceObject: "a/ő", DestinationBucket: grpcBucket, DestinationName: "copy"}))(t)
	if !rw.Done || rw.ObjectSize != 5 || rw.TotalBytesRewritten != 5 || rw.Resource.Metadata["k"] != "w" {
		t.Errorf("rewritten: %v", rw)
	}
	rw = must(c.RewriteObject(t.Context(), &storagepb.RewriteObjectRequest{SourceBucket: grpcBucket, SourceObject: "a/ő", DestinationBucket: grpcBucket, DestinationName: "copy2",
		Destination: &storagepb.Object{StorageClass: "NEARLINE"}}))(t)
	if rw.Resource.StorageClass != "NEARLINE" || len(rw.Resource.Metadata) != 0 {
		t.Errorf("rewritten with new metadata: %v", rw)
	}
	must(c.DeleteObject(t.Context(), &storagepb.DeleteObjectRequest{Bucket: grpcBucket, Object: "copy2"}))(t)
	mv := must(c.MoveObject(t.Context(), &storagepb.MoveObjectRequest{Bucket: grpcBucket, SourceObject: "copy", DestinationObject: "a/moved"}))(t)
	if mv.Name != "a/moved" {
		t.Errorf("moved: %v", mv)
	}
	masked := must(c.ListObjects(metadata.AppendToOutgoingContext(t.Context(), "x-goog-fieldmask", "objects.name,prefixes"), &storagepb.ListObjectsRequest{Parent: grpcBucket, Prefix: "a/"}))(t)
	if o := masked.Objects[0]; o.Name == "" || o.Size != 0 || o.Bucket != "" {
		t.Errorf("field mask in the header: %v", masked)
	}
	l := must(c.ListObjects(t.Context(), &storagepb.ListObjectsRequest{Parent: grpcBucket, Delimiter: "/"}))(t)
	if len(l.Objects) != 2 || l.Objects[0].Name != "0" || !slices.Equal(l.Prefixes, []string{"a/"}) || l.Objects[0].Acl != nil {
		t.Errorf("list: %v", l)
	}
	l = must(c.ListObjects(t.Context(), &storagepb.ListObjectsRequest{Parent: grpcBucket, Prefix: "0", ReadMask: mask("name", "acl")}))(t)
	if len(l.Objects) != 1 || l.Objects[0].Acl == nil || l.Objects[0].Size != 0 {
		t.Errorf("masked list: %v", l)
	}
	must(c.DeleteObject(t.Context(), &storagepb.DeleteObjectRequest{Bucket: grpcBucket, Object: "0"}))(t)
	gone := must(c.ListObjects(t.Context(), &storagepb.ListObjectsRequest{Parent: grpcBucket, SoftDeleted: true, Prefix: "0"}))(t).Objects[0]
	if gone.SoftDeleteTime == nil {
		t.Errorf("soft-deleted: %v", gone)
	}
	if r := must(c.RestoreObject(t.Context(), &storagepb.RestoreObjectRequest{Bucket: grpcBucket, Object: "0", Generation: gone.Generation}))(t); r.Size != 6 {
		t.Errorf("restored: %v", r)
	}

	e.do("POST", "/_emulator/faults", `{"path":"Storage/GetObject","status":503}`)
	_, err = c.GetObject(t.Context(), &storagepb.GetObjectRequest{Bucket: grpcBucket, Object: "0"})
	wantCode(t, err, codes.Unavailable)
	must(c.GetObject(t.Context(), &storagepb.GetObjectRequest{Bucket: grpcBucket, Object: "0"}))(t)
}

func TestGRPCRead(t *testing.T) {
	e, c, _, _ := grpcSetup(t, &storagepb.Bucket{})
	data := strings.Repeat("0123456789", 500_000)
	o := grpcWrite(t, c, &storagepb.Object{Name: "big"}, data[:3_000_000])
	data = data[:3_000_000]
	for _, x := range []struct {
		off, limit int64
		want       string
	}{{0, 0, data}, {-5, 3, data[len(data)-5 : len(data)-2]}, {10, 7, data[10:17]}, {int64(len(data)), 0, ""}, {-1 << 40, 4, data[:4]}, {2_999_999, 99, "9"}} {
		got, first, err := grpcRead(c, &storagepb.ReadObjectRequest{Object: "big", ReadOffset: x.off, ReadLimit: x.limit})
		if err != nil || got != x.want || first.Metadata.Generation != o.Generation || *first.ObjectChecksums.Crc32C != *o.Checksums.Crc32C || (first.ContentRange != nil) != (x.off != 0 || x.limit != 0) {
			t.Errorf("read %d+%d: %d bytes, %v, %v", x.off, x.limit, len(got), first.GetContentRange(), err)
		}
	}
	_, _, err := grpcRead(c, &storagepb.ReadObjectRequest{Object: "big", ReadOffset: int64(len(data)) + 1})
	wantCode(t, err, codes.OutOfRange)
	_, _, err = grpcRead(c, &storagepb.ReadObjectRequest{Object: "none"})
	wantCode(t, err, codes.NotFound)
	e.do("POST", "/_emulator/faults", `{"path":"ReadObject","truncate":1000}`)
	if _, _, err = grpcRead(c, &storagepb.ReadObjectRequest{Object: "big"}); err == nil {
		t.Error("the stream was not cut")
	}

	st := must(c.BidiReadObject(t.Context()))(t)
	_ = st.Send(&storagepb.BidiReadObjectRequest{ReadObjectSpec: &storagepb.BidiReadObjectSpec{Bucket: grpcBucket, Object: "big"}, ReadRanges: []*storagepb.ReadRange{{ReadId: 1, ReadOffset: 5, ReadLength: 2_500_000}}})
	if m := must(st.Recv())(t); m.Metadata.GetSize() != int64(len(data)) || m.ReadHandle == nil {
		t.Errorf("first message: %v", m)
	}
	read := func() (string, int64) {
		var b strings.Builder
		for {
			m := must(st.Recv())(t)
			for _, r := range m.ObjectDataRanges {
				b.Write(r.ChecksummedData.Content)
				if r.RangeEnd {
					return b.String(), r.ReadRange.ReadId
				}
			}
		}
	}
	if s, id := read(); s != data[5:2_500_005] || id != 1 {
		t.Errorf("range 1: %d bytes, id %d", len(s), id)
	}
	_ = st.Send(&storagepb.BidiReadObjectRequest{ReadRanges: []*storagepb.ReadRange{{ReadId: 2, ReadOffset: -3}, {ReadId: 3, ReadOffset: 1 << 40}}})
	if s, id := read(); s != "789" || id != 2 {
		t.Errorf("range 2: %q, id %d", s, id)
	}
	_, err = st.Recv()
	wantCode(t, err, codes.OutOfRange)
	if d, ok := status.Convert(err).Details()[0].(*storagepb.BidiReadObjectError); !ok || d.ReadRangeErrors[0].ReadId != 3 {
		t.Errorf("details: %v", status.Convert(err).Details())
	}
}

func chunk(s string) *storagepb.BidiWriteObjectRequest_ChecksummedData {
	return &storagepb.BidiWriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: []byte(s)}}
}

func TestGRPCWrite(t *testing.T) {
	_, c, _, _ := grpcSetup(t, &storagepb.Bucket{})
	spec := func(name string) *storagepb.WriteObjectSpec {
		return &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: name, Bucket: grpcBucket}}
	}
	id := must(c.StartResumableWrite(t.Context(), &storagepb.StartResumableWriteRequest{WriteObjectSpec: spec("r")}))(t).UploadId

	// The first stream ends early, the second one repeats a part.
	w := must(c.WriteObject(t.Context()))(t)
	_ = w.Send(&storagepb.WriteObjectRequest{FirstMessage: &storagepb.WriteObjectRequest_UploadId{UploadId: id}, Data: &storagepb.WriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: []byte("abcdef")}}})
	if r := must(w.CloseAndRecv())(t); r.GetPersistedSize() != 6 || *r.PersistedDataChecksums.Crc32C != store.CRC32C([]byte("abcdef")) {
		t.Errorf("part: %v", r)
	}
	if q := must(c.QueryWriteStatus(t.Context(), &storagepb.QueryWriteStatusRequest{UploadId: id}))(t); q.GetPersistedSize() != 6 {
		t.Errorf("status: %v", q)
	}
	b := must(c.BidiWriteObject(t.Context()))(t)
	_ = b.Send(&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_UploadId{UploadId: id}, WriteOffset: 4, Data: chunk("efgh"), Flush: true, StateLookup: true})
	if r := must(b.Recv())(t); r.GetPersistedSize() != 8 {
		t.Errorf("bidi: %v", r)
	}
	_ = b.Send(&storagepb.BidiWriteObjectRequest{WriteOffset: 8, FinishWrite: true, ObjectChecksums: &storagepb.ObjectChecksums{Crc32C: proto.Uint32(store.CRC32C([]byte("abcdefgh")))}})
	if r := must(b.Recv())(t); r.GetResource().GetSize() != 8 {
		t.Errorf("finished: %v", r)
	}
	if q := must(c.QueryWriteStatus(t.Context(), &storagepb.QueryWriteStatusRequest{UploadId: id}))(t); q.GetResource().GetSize() != 8 {
		t.Errorf("status when finished: %v", q)
	}
	if s, _, _ := grpcRead(c, &storagepb.ReadObjectRequest{Object: "r"}); s != "abcdefgh" {
		t.Errorf("content %q", s)
	}

	sized := spec("bad")
	sized.ObjectSize = proto.Int64(3)
	for name, x := range map[string]struct {
		m    *storagepb.BidiWriteObjectRequest
		code codes.Code
	}{
		"object checksum": {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: spec("bad")}, Data: chunk("x"), FinishWrite: true, ObjectChecksums: &storagepb.ObjectChecksums{Crc32C: proto.Uint32(1)}}, codes.InvalidArgument},
		"data checksum":   {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: spec("bad")}, Data: &storagepb.BidiWriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: []byte("x"), Crc32C: proto.Uint32(1)}}}, codes.InvalidArgument},
		"unfinished":      {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: spec("bad")}, Data: chunk("x")}, codes.InvalidArgument},
		"size":            {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: sized}, Data: chunk("x"), FinishWrite: true}, codes.OutOfRange},
		"offset":          {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: spec("bad")}, WriteOffset: 5, Data: chunk("x")}, codes.OutOfRange},
		"no spec":         {&storagepb.BidiWriteObjectRequest{Data: chunk("x")}, codes.InvalidArgument},
		"upload ID":       {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_UploadId{UploadId: "none"}}, codes.NotFound},
		"not zonal":       {&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: &storagepb.WriteObjectSpec{Resource: spec("bad").Resource, Appendable: proto.Bool(true)}}}, codes.InvalidArgument},
	} {
		st := must(c.BidiWriteObject(t.Context()))(t)
		_ = st.Send(x.m)
		_ = st.CloseSend()
		if _, err := st.Recv(); status.Code(err) != x.code {
			t.Errorf("%s: got %v, want %v", name, err, x.code)
		}
	}
	id = must(c.StartResumableWrite(t.Context(), &storagepb.StartResumableWriteRequest{WriteObjectSpec: spec("c")}))(t).UploadId
	must(c.CancelResumableWrite(t.Context(), &storagepb.CancelResumableWriteRequest{UploadId: id}))(t)
	_, err := c.QueryWriteStatus(t.Context(), &storagepb.QueryWriteStatusRequest{UploadId: id})
	wantCode(t, err, codes.Canceled)
}

func TestGRPCAppend(t *testing.T) {
	for _, dir := range []string{"", t.TempDir()} {
		e := start(t, dir)
		c, _ := e.grpc()
		must(c.CreateBucket(t.Context(), &storagepb.CreateBucketRequest{Parent: "projects/_", BucketId: "grpc-bucket", Bucket: &storagepb.Bucket{Project: "projects/p1", StorageClass: "RAPID"}}))(t)
		a := must(c.BidiWriteObject(t.Context()))(t)
		_ = a.Send(&storagepb.BidiWriteObjectRequest{Data: chunk("one"), Flush: true, FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{
			WriteObjectSpec: &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: "log", Bucket: grpcBucket}, Appendable: proto.Bool(true)}}})
		o := must(a.Recv())(t).GetResource()
		if o.GetSize() != 3 || o.FinalizeTime != nil || o.Checksums.Md5Hash != nil {
			t.Fatalf("created: %v", o)
		}
		_ = a.Send(&storagepb.BidiWriteObjectRequest{WriteOffset: 3, Data: chunk("two"), Flush: true, StateLookup: true})
		if r := must(a.Recv())(t); r.GetPersistedSize() != 6 || r.WriteHandle == nil {
			t.Errorf("appended: %v", r)
		}
		if r := e.do("GET", "/storage/v1/b/grpc-bucket/o/log?alt=media", ""); r.body != "onetwo" {
			t.Errorf("content while writing: %q", r.body)
		}

		// A second writer takes over.
		b := must(c.BidiWriteObject(t.Context()))(t)
		_ = b.Send(&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_AppendObjectSpec{AppendObjectSpec: &storagepb.AppendObjectSpec{Bucket: grpcBucket, Object: "log", Generation: o.Generation}}})
		if r := must(b.Recv())(t); r.GetResource().GetSize() != 6 {
			t.Errorf("taken over: %v", r)
		}
		_ = a.Send(&storagepb.BidiWriteObjectRequest{WriteOffset: 6, Data: chunk("lost"), Flush: true})
		_, err := a.Recv()
		wantCode(t, err, codes.Aborted)
		_ = b.Send(&storagepb.BidiWriteObjectRequest{WriteOffset: 6, Data: chunk("three"), FinishWrite: true, ObjectChecksums: &storagepb.ObjectChecksums{Crc32C: proto.Uint32(store.CRC32C([]byte("onetwothree")))}})
		if r := must(b.Recv())(t).GetResource(); r.GetSize() != 11 || r.FinalizeTime == nil || r.Generation != o.Generation {
			t.Errorf("finalized: %v", r)
		}
		if s, _, _ := grpcRead(c, &storagepb.ReadObjectRequest{Object: "log"}); s != "onetwothree" {
			t.Errorf("content %q", s)
		}
		b = must(c.BidiWriteObject(t.Context()))(t)
		_ = b.Send(&storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_AppendObjectSpec{AppendObjectSpec: &storagepb.AppendObjectSpec{Bucket: grpcBucket, Object: "log", Generation: o.Generation}}})
		_, err = b.Recv()
		wantCode(t, err, codes.FailedPrecondition)
	}
}

func TestGRPCControl(t *testing.T) {
	e, c, ctl, _ := grpcSetup(t, &storagepb.Bucket{HierarchicalNamespace: &storagepb.Bucket_HierarchicalNamespace{Enabled: true},
		IamConfig: &storagepb.Bucket_IamConfig{UniformBucketLevelAccess: &storagepb.Bucket_IamConfig_UniformBucketLevelAccess{Enabled: true}}})
	f := must(ctl.CreateFolder(t.Context(), &controlpb.CreateFolderRequest{Parent: grpcBucket, FolderId: "a/b/", Recursive: true}))(t)
	if f.Name != grpcBucket+"/folders/a/b/" || f.CreateTime == nil {
		t.Errorf("folder: %v", f)
	}
	grpcWrite(t, c, &storagepb.Object{Name: "a/b/o"}, "x")
	op := must(ctl.RenameFolder(t.Context(), &controlpb.RenameFolderRequest{Name: f.Name, DestinationFolderId: "a/c/", IfMetagenerationMatch: proto.Int64(1)}))(t)
	res := must(op.GetResponse().UnmarshalNew())(t).(*controlpb.Folder)
	meta := must(op.Metadata.UnmarshalNew())(t).(*controlpb.RenameFolderMetadata)
	if !op.Done || res.Name != grpcBucket+"/folders/a/c/" || meta.SourceFolderId != "a/b/" || meta.CommonMetadata.EndTime == nil {
		t.Errorf("operation: %v", op)
	}
	ops := longrunningpb.NewOperationsClient(e.dial())
	if got := must(ops.GetOperation(t.Context(), &longrunningpb.GetOperationRequest{Name: op.Name}))(t); !proto.Equal(got, op) {
		t.Errorf("operation: %v, want %v", got, op)
	}
	if l := must(ops.ListOperations(t.Context(), &longrunningpb.ListOperationsRequest{Name: grpcBucket}))(t); len(l.Operations) != 1 || !proto.Equal(l.Operations[0], op) {
		t.Errorf("operations: %v", l)
	}
	must(ops.CancelOperation(t.Context(), &longrunningpb.CancelOperationRequest{Name: op.Name}))(t)
	_, err := ops.GetOperation(t.Context(), &longrunningpb.GetOperationRequest{Name: op.Name + "x"})
	wantCode(t, err, codes.NotFound)
	if l := must(ctl.ListFolders(t.Context(), &controlpb.ListFoldersRequest{Parent: grpcBucket}))(t); len(l.Folders) != 2 {
		t.Errorf("folders: %v", l)
	}
	must(c.GetObject(t.Context(), &storagepb.GetObjectRequest{Bucket: grpcBucket, Object: "a/c/o"}))(t)
	_, err = ctl.DeleteFolder(t.Context(), &controlpb.DeleteFolderRequest{Name: res.Name})
	wantCode(t, err, codes.FailedPrecondition)
	if op := must(ctl.DeleteFolderRecursive(t.Context(), &controlpb.DeleteFolderRecursiveRequest{Name: grpcBucket + "/folders/a/"}))(t); !op.Done {
		t.Errorf("operation: %v", op)
	}
	m := must(ctl.CreateManagedFolder(t.Context(), &controlpb.CreateManagedFolderRequest{Parent: grpcBucket, ManagedFolderId: "m/"}))(t)
	must(ctl.SetIamPolicy(t.Context(), &iampb.SetIamPolicyRequest{Resource: m.Name, Policy: &iampb.Policy{Bindings: []*iampb.Binding{{Role: "r", Members: []string{"allUsers"}}}}}))(t)
	must(ctl.SetIamPolicy(t.Context(), &iampb.SetIamPolicyRequest{Resource: m.Name, Policy: &iampb.Policy{Version: 1}, UpdateMask: mask("version")}))(t)
	if p := must(ctl.GetIamPolicy(t.Context(), &iampb.GetIamPolicyRequest{Resource: m.Name}))(t); len(p.Bindings) != 1 {
		t.Errorf("policy: %v", p)
	}
	for _, req := range []*controlpb.ListFoldersRequest{{Parent: grpcBucket, Prefix: "a"}, {Parent: grpcBucket, Delimiter: "|"}} {
		_, err = ctl.ListFolders(t.Context(), req)
		wantCode(t, err, codes.InvalidArgument)
	}
	_, err = ctl.CreateFolder(t.Context(), &controlpb.CreateFolderRequest{Parent: grpcBucket, FolderId: "z/", Folder: &controlpb.Folder{Name: "z/"}})
	wantCode(t, err, codes.InvalidArgument)
	if l := must(ctl.ListManagedFolders(t.Context(), &controlpb.ListManagedFoldersRequest{Parent: grpcBucket}))(t); len(l.ManagedFolders) != 1 || l.ManagedFolders[0].Name != m.Name {
		t.Errorf("managed folders: %v", l)
	}
	must(ctl.DeleteManagedFolder(t.Context(), &controlpb.DeleteManagedFolderRequest{Name: m.Name}))(t)
	if l := must(ctl.GetStorageLayout(t.Context(), &controlpb.GetStorageLayoutRequest{Name: grpcBucket + "/storageLayout"}))(t); !l.HierarchicalNamespace.Enabled || l.Location != "US" {
		t.Errorf("layout: %v", l)
	}
	_, err = ctl.ListAnywhereCaches(t.Context(), &controlpb.ListAnywhereCachesRequest{Parent: grpcBucket})
	wantCode(t, err, codes.Unimplemented)
}
