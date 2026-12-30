package server

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/iampb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/storagepb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// Unary methods of google.storage.v2.Storage.

func everything() *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: []string{"*"}} }

// bucketResult runs a call that returns a bucket.
func (r *rpc) bucketResult(method string, body map[string]any, mask *fieldmaskpb.FieldMask) (*storagepb.Bucket, error) {
	r.set("projection", "full")
	m, err := r.do(method, body)
	if err != nil {
		return nil, err
	}
	b, err := bucketProto(m)
	if err != nil {
		return nil, err
	}
	return b, readMask(b, mask)
}

func (r *rpc) objectResult(method string, body map[string]any, mask *fieldmaskpb.FieldMask) (*storagepb.Object, error) {
	r.set("projection", "full")
	m, err := r.do(method, body)
	if err != nil {
		return nil, err
	}
	o, err := objectProto(m)
	if err != nil {
		return nil, err
	}
	return o, readMask(o, mask)
}

func (r *rpc) empty(method string) (*emptypb.Empty, error) {
	_, err := r.do(method, nil)
	return &emptypb.Empty{}, err
}

// ---- buckets ----

func (g grpcStorage) DeleteBucket(ctx context.Context, req *storagepb.DeleteBucketRequest) (*emptypb.Empty, error) {
	return g.rpc(ctx).bucket("bucket", req.Name).conds(req).empty("storage.buckets.delete")
}

func (g grpcStorage) GetBucket(ctx context.Context, req *storagepb.GetBucketRequest) (*storagepb.Bucket, error) {
	mask := req.ReadMask
	if mask == nil { // unlike in lists, the default includes the ACLs
		mask = everything()
	}
	return g.rpc(ctx).bucket("bucket", req.Name).conds(req).bucketResult("storage.buckets.get", nil, mask)
}

func (g grpcStorage) CreateBucket(ctx context.Context, req *storagepb.CreateBucketRequest) (*storagepb.Bucket, error) {
	project := projectID(req.GetBucket().GetProject())
	if project == "" || project == "_" {
		project = projectID(req.Parent)
	}
	body := bucketBody(req.Bucket)
	body["name"] = req.BucketId
	r := g.rpc(ctx).set("project", project).set("predefinedAcl", req.PredefinedAcl).set("predefinedDefaultObjectAcl", req.PredefinedDefaultObjectAcl).
		set("enableObjectRetention", req.EnableObjectRetention)
	return r.bucketResult("storage.buckets.insert", body, everything())
}

func (g grpcStorage) ListBuckets(ctx context.Context, req *storagepb.ListBucketsRequest) (*storagepb.ListBucketsResponse, error) {
	m, err := g.rpc(ctx).set("project", projectID(req.Parent)).set("maxResults", req.PageSize).set("pageToken", req.PageToken).
		set("prefix", req.Prefix).set("projection", "full").do("storage.buckets.list", nil)
	if err != nil {
		return nil, err
	}
	res := &storagepb.ListBucketsResponse{NextPageToken: str(m, "nextPageToken")}
	res.Buckets, err = protos(m["items"], bucketProto, req.ReadMask)
	return res, err
}

func (g grpcStorage) LockBucketRetentionPolicy(ctx context.Context, req *storagepb.LockBucketRetentionPolicyRequest) (*storagepb.Bucket, error) {
	return g.rpc(ctx).bucket("bucket", req.Bucket).set("ifMetagenerationMatch", req.IfMetagenerationMatch).
		bucketResult("storage.buckets.lockRetentionPolicy", nil, everything())
}

func (g grpcStorage) UpdateBucket(ctx context.Context, req *storagepb.UpdateBucketRequest) (*storagepb.Bucket, error) {
	r := g.rpc(ctx).bucket("bucket", req.GetBucket().GetName()).conds(req).set("predefinedAcl", req.PredefinedAcl).
		set("predefinedDefaultObjectAcl", req.PredefinedDefaultObjectAcl)
	r.etag = req.GetBucket().GetEtag()
	body := r.updateMask(&storagepb.Bucket{}, req.UpdateMask, bucketNames, bucketBody(req.Bucket))
	return r.bucketResult("storage.buckets.patch", body, everything())
}

// ---- IAM, also part of the storage control API ----

// policy translates to and from the JSON form; an etag is base64 in both.
func (r *rpc) policy(verb, resource string, body map[string]any) (map[string]any, error) {
	bucket, rest := splitResource(resource)
	collection, name := cut(rest)
	r.vars["bucket"] = bucket
	kind := "buckets"
	switch {
	case bucket == "" || rest != "" && name == "":
		return nil, store.Invalid("Invalid resource name: %q", resource)
	case collection == "objects":
		kind, r.vars["object"] = "objects", name
	case collection == "managedFolders":
		kind, r.vars["managedFolder"] = "managedFolders", name
	case rest != "":
		return nil, store.Invalid("Invalid resource name: %q", resource)
	}
	return r.do("storage."+kind+"."+verb, body)
}

func (s *Server) getPolicy(ctx context.Context, req *iampb.GetIamPolicyRequest) (*iampb.Policy, error) {
	m, err := s.rpc(ctx).set("optionsRequestedPolicyVersion", req.GetOptions().GetRequestedPolicyVersion()).policy("getIamPolicy", req.Resource, nil)
	if err != nil {
		return nil, err
	}
	return fromJSON(m, &iampb.Policy{})
}

func (s *Server) setPolicy(ctx context.Context, req *iampb.SetIamPolicyRequest) (*iampb.Policy, error) {
	policy := req.Policy
	if req.UpdateMask != nil {
		old, err := s.getPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: req.Resource, Options: &iampb.GetPolicyOptions{RequestedPolicyVersion: 3}})
		if err != nil {
			return nil, err
		}
		old.Etag = nil
		to, from := old.ProtoReflect(), policy.ProtoReflect()
		for _, p := range req.UpdateMask.Paths {
			f := to.Descriptor().Fields().ByName(protoreflect.Name(p))
			if f == nil {
				return nil, store.Invalid("Invalid field %q in the update mask.", p)
			}
			if to.Clear(f); from.Has(f) {
				to.Set(f, from.Get(f))
			}
		}
		policy = old
	}
	body := map[string]any{}
	if policy != nil {
		body = toJSON(policy)
	}
	m, err := s.rpc(ctx).policy("setIamPolicy", req.Resource, body)
	if err != nil {
		return nil, err
	}
	return fromJSON(m, &iampb.Policy{})
}

func (s *Server) testPermissions(ctx context.Context, req *iampb.TestIamPermissionsRequest) (*iampb.TestIamPermissionsResponse, error) {
	r := s.rpc(ctx)
	r.query["permissions"] = req.Permissions
	m, err := r.policy("testIamPermissions", req.Resource, nil)
	if err != nil {
		return nil, err
	}
	return fromJSON(m, &iampb.TestIamPermissionsResponse{})
}

func (g grpcStorage) GetIamPolicy(ctx context.Context, req *iampb.GetIamPolicyRequest) (*iampb.Policy, error) {
	return g.getPolicy(ctx, req)
}

func (g grpcStorage) SetIamPolicy(ctx context.Context, req *iampb.SetIamPolicyRequest) (*iampb.Policy, error) {
	return g.setPolicy(ctx, req)
}

func (g grpcStorage) TestIamPermissions(ctx context.Context, req *iampb.TestIamPermissionsRequest) (*iampb.TestIamPermissionsResponse, error) {
	return g.testPermissions(ctx, req)
}

// ---- objects ----

func (g grpcStorage) ComposeObject(ctx context.Context, req *storagepb.ComposeObjectRequest) (*storagepb.Object, error) {
	r := g.rpc(ctx).bucket("destinationBucket", req.GetDestination().GetBucket()).name("destinationObject", req.GetDestination().GetName()).conds(req).
		common(req.CommonObjectRequestParams).set("kmsKeyName", req.KmsKey).set("destinationPredefinedAcl", req.DestinationPredefinedAcl)
	dest := objectBody(req.Destination)
	if c := req.GetObjectChecksums(); c != nil && c.Crc32C != nil {
		dest["crc32c"] = crcString(*c.Crc32C)
	}
	body := toJSON(&storagepb.ComposeObjectRequest{SourceObjects: req.SourceObjects})
	body["destination"], body["deleteSourceObjects"] = dest, req.GetDeleteSourceObjects()
	return r.objectResult("storage.objects.compose", body, everything())
}

func (g grpcStorage) DeleteObject(ctx context.Context, req *storagepb.DeleteObjectRequest) (*emptypb.Empty, error) {
	return g.rpc(ctx).bucket("bucket", req.Bucket).name("object", req.Object).set("generation", req.Generation).conds(req).empty("storage.objects.delete")
}

func (g grpcStorage) RestoreObject(ctx context.Context, req *storagepb.RestoreObjectRequest) (*storagepb.Object, error) {
	return g.rpc(ctx).bucket("bucket", req.Bucket).name("object", req.Object).set("generation", req.Generation).set("restoreToken", req.RestoreToken).
		set("copySourceAcl", req.GetCopySourceAcl()).conds(req).common(req.CommonObjectRequestParams).objectResult("storage.objects.restore", nil, everything())
}

func (g grpcStorage) GetObject(ctx context.Context, req *storagepb.GetObjectRequest) (*storagepb.Object, error) {
	return g.rpc(ctx).bucket("bucket", req.Bucket).name("object", req.Object).set("generation", req.Generation).set("restoreToken", req.RestoreToken).
		set("softDeleted", req.GetSoftDeleted()).conds(req).common(req.CommonObjectRequestParams).objectResult("storage.objects.get", nil, req.ReadMask)
}

func (g grpcStorage) UpdateObject(ctx context.Context, req *storagepb.UpdateObjectRequest) (*storagepb.Object, error) {
	o := req.GetObject()
	r := g.rpc(ctx).bucket("bucket", o.GetBucket()).name("object", o.GetName()).set("generation", o.GetGeneration()).conds(req).
		common(req.CommonObjectRequestParams).set("predefinedAcl", req.PredefinedAcl).set("overrideUnlockedRetention", req.OverrideUnlockedRetention)
	r.etag = o.GetEtag()
	body := r.updateMask(&storagepb.Object{}, req.UpdateMask, objectNames, objectBody(o))
	return r.objectResult("storage.objects.patch", body, everything())
}

func (g grpcStorage) ListObjects(ctx context.Context, req *storagepb.ListObjectsRequest) (*storagepb.ListObjectsResponse, error) {
	m, err := g.rpc(ctx).bucket("bucket", req.Parent).set("maxResults", req.PageSize).set("pageToken", req.PageToken).set("delimiter", req.Delimiter).
		set("includeTrailingDelimiter", req.IncludeTrailingDelimiter).set("prefix", req.Prefix).set("versions", req.Versions).
		set("startOffset", req.LexicographicStart).set("endOffset", req.LexicographicEnd).set("softDeleted", req.SoftDeleted).
		set("includeFoldersAsPrefixes", req.IncludeFoldersAsPrefixes).set("matchGlob", req.MatchGlob).set("filter", req.Filter).
		set("projection", "full").do("storage.objects.list", nil)
	if err != nil {
		return nil, err
	}
	res := &storagepb.ListObjectsResponse{NextPageToken: str(m, "nextPageToken")}
	res.Prefixes, _ = m["prefixes"].([]string)
	res.Objects, err = protos(m["items"], objectProto, req.ReadMask)
	return res, err
}

func (g grpcStorage) RewriteObject(ctx context.Context, req *storagepb.RewriteObjectRequest) (*storagepb.RewriteResponse, error) {
	r := g.rpc(ctx).bucket("sourceBucket", req.SourceBucket).name("sourceObject", req.SourceObject).set("sourceGeneration", req.SourceGeneration).
		bucket("destinationBucket", req.DestinationBucket).name("destinationObject", req.DestinationName).
		set("destinationKmsKeyName", req.DestinationKmsKey).set("destinationPredefinedAcl", req.DestinationPredefinedAcl).
		set("rewriteToken", req.RewriteToken).set("maxBytesRewrittenPerCall", req.MaxBytesRewrittenPerCall).set("projection", "full").conds(req).
		common(req.CommonObjectRequestParams).
		key("X-Goog-Copy-Source-", req.CopySourceEncryptionAlgorithm, req.CopySourceEncryptionKeyBytes, req.CopySourceEncryptionKeySha256Bytes)
	r.overwrite = req.Destination != nil
	m, err := r.do("storage.objects.rewrite", objectBody(req.Destination))
	if err != nil {
		return nil, err
	}
	var o *storagepb.Object
	if x := message(m, "resource"); x != nil {
		if o, err = objectProto(x); err != nil {
			return nil, err
		}
	}
	delete(m, "resource")
	res, err := fromJSON(m, &storagepb.RewriteResponse{})
	res.Resource = o
	return res, err
}

func (g grpcStorage) MoveObject(ctx context.Context, req *storagepb.MoveObjectRequest) (*storagepb.Object, error) {
	return g.rpc(ctx).bucket("bucket", req.Bucket).name("sourceObject", req.SourceObject).name("destinationObject", req.DestinationObject).conds(req).
		objectResult("storage.objects.move", nil, everything())
}

// ---- helpers ----

func str(m map[string]any, key string) string { s, _ := m[key].(string); return s }

// protos converts the items of a list response.
func protos[M proto.Message](items any, convert func(map[string]any) (M, error), mask *fieldmaskpb.FieldMask) ([]M, error) {
	l, _ := items.([]any)
	out := make([]M, len(l))
	for i, x := range l {
		m, err := convert(x.(map[string]any))
		if err == nil {
			err = readMask(m, mask)
		}
		if err != nil {
			return nil, fmt.Errorf("item %d: %w", i, err)
		}
		out[i] = m
	}
	return out, nil
}
