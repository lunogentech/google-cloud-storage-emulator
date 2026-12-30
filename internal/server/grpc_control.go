package server

import (
	"context"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/controlpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/iampb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/longrunningpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// google.storage.control.v2.StorageControl: folders, managed folders, storage
// layout and IAM. Caches and Storage Intelligence are not implemented, like in
// the JSON API.

func cut(s string) (before, after string) { before, after, _ = strings.Cut(s, "/"); return }

func projectID(resource string) string { return strings.TrimPrefix(resource, "projects/") }

func folderProto(m map[string]any) (*controlpb.Folder, error) {
	m["name"] = bucketPrefix + str(m, "bucket") + "/folders/" + str(m, "name")
	return fromJSON(m, &controlpb.Folder{})
}

func managedFolderProto(m map[string]any) (*controlpb.ManagedFolder, error) {
	m["name"] = bucketPrefix + str(m, "bucket") + "/managedFolders/" + str(m, "name")
	return fromJSON(m, &controlpb.ManagedFolder{})
}

// one runs a call that returns a single resource.
func one[M proto.Message](r *rpc, method string, body map[string]any, convert func(map[string]any) (M, error)) (M, error) {
	m, err := r.do(method, body)
	if err != nil {
		var none M
		return none, err
	}
	return convert(m)
}

func (g grpcControl) CreateFolder(ctx context.Context, req *controlpb.CreateFolderRequest) (*controlpb.Folder, error) {
	if req.Folder.GetName() != "" {
		return nil, store.Invalid("The name of a new folder belongs in folder_id.")
	}
	return one(g.rpc(ctx).bucket("bucket", req.Parent).set("recursive", req.Recursive), "storage.folders.insert", map[string]any{"name": req.FolderId}, folderProto)
}

func (g grpcControl) DeleteFolder(ctx context.Context, req *controlpb.DeleteFolderRequest) (*emptypb.Empty, error) {
	return g.rpc(ctx).child("folder", "folders", req.Name).conds(req).empty("storage.folders.delete")
}

func (g grpcControl) GetFolder(ctx context.Context, req *controlpb.GetFolderRequest) (*controlpb.Folder, error) {
	return one(g.rpc(ctx).child("folder", "folders", req.Name).conds(req), "storage.folders.get", nil, folderProto)
}

func (g grpcControl) ListFolders(ctx context.Context, req *controlpb.ListFoldersRequest) (*controlpb.ListFoldersResponse, error) {
	m, err := g.rpc(ctx).bucket("bucket", req.Parent).set("pageSize", req.PageSize).set("pageToken", req.PageToken).set("prefix", req.Prefix).
		set("delimiter", req.Delimiter).set("startOffset", req.LexicographicStart).set("endOffset", req.LexicographicEnd).do("storage.folders.list", nil)
	if err != nil {
		return nil, err
	}
	res := &controlpb.ListFoldersResponse{NextPageToken: str(m, "nextPageToken")}
	res.Folders, err = protos(m["items"], folderProto, everything())
	return res, err
}

func (g grpcControl) RenameFolder(ctx context.Context, req *controlpb.RenameFolderRequest) (*longrunningpb.Operation, error) {
	r := g.rpc(ctx).child("sourceFolder", "folders", req.Name).name("destinationFolder", req.DestinationFolderId).conds(req)
	// The JSON API names the conditions after the source.
	for _, k := range []string{"MetagenerationMatch", "MetagenerationNotMatch"} {
		if v := r.query.Get("if" + k); v != "" {
			r.query.Set("ifSource"+k, v)
		}
	}
	return one(r, "storage.folders.rename", nil, operationProto)
}

func (g grpcControl) DeleteFolderRecursive(ctx context.Context, req *controlpb.DeleteFolderRecursiveRequest) (*longrunningpb.Operation, error) {
	return one(g.rpc(ctx).child("folder", "folders", req.Name).conds(req), "storage.folders.deleteRecursive", nil, operationProto)
}

func (g grpcControl) GetStorageLayout(ctx context.Context, req *controlpb.GetStorageLayoutRequest) (*controlpb.StorageLayout, error) {
	bucket, ok := strings.CutSuffix(req.Name, "/storageLayout")
	if !ok {
		return nil, store.Invalid("Invalid resource name: %q", req.Name)
	}
	return one(g.rpc(ctx).bucket("bucket", bucket).set("prefix", req.Prefix), "storage.buckets.getStorageLayout", nil, func(m map[string]any) (*controlpb.StorageLayout, error) {
		m["name"] = bucketPrefix + str(m, "bucket") + "/storageLayout"
		return fromJSON(m, &controlpb.StorageLayout{})
	})
}

func (g grpcControl) CreateManagedFolder(ctx context.Context, req *controlpb.CreateManagedFolderRequest) (*controlpb.ManagedFolder, error) {
	if req.ManagedFolder.GetName() != "" {
		return nil, store.Invalid("The name of a new managed folder belongs in managed_folder_id.")
	}
	return one(g.rpc(ctx).bucket("bucket", req.Parent), "storage.managedFolders.insert", map[string]any{"name": req.ManagedFolderId}, managedFolderProto)
}

func (g grpcControl) DeleteManagedFolder(ctx context.Context, req *controlpb.DeleteManagedFolderRequest) (*emptypb.Empty, error) {
	return g.rpc(ctx).child("managedFolder", "managedFolders", req.Name).set("allowNonEmpty", req.AllowNonEmpty).conds(req).empty("storage.managedFolders.delete")
}

func (g grpcControl) GetManagedFolder(ctx context.Context, req *controlpb.GetManagedFolderRequest) (*controlpb.ManagedFolder, error) {
	return one(g.rpc(ctx).child("managedFolder", "managedFolders", req.Name).conds(req), "storage.managedFolders.get", nil, managedFolderProto)
}

func (g grpcControl) ListManagedFolders(ctx context.Context, req *controlpb.ListManagedFoldersRequest) (*controlpb.ListManagedFoldersResponse, error) {
	m, err := g.rpc(ctx).bucket("bucket", req.Parent).set("pageSize", req.PageSize).set("pageToken", req.PageToken).set("prefix", req.Prefix).
		do("storage.managedFolders.list", nil)
	if err != nil {
		return nil, err
	}
	res := &controlpb.ListManagedFoldersResponse{NextPageToken: str(m, "nextPageToken")}
	res.ManagedFolders, err = protos(m["items"], managedFolderProto, everything())
	return res, err
}

func (g grpcControl) UpdateManagedFolder(ctx context.Context, req *controlpb.UpdateManagedFolderRequest) (*controlpb.ManagedFolder, error) {
	r := g.rpc(ctx).child("managedFolder", "managedFolders", req.GetManagedFolder().GetName()).conds(req)
	full := map[string]any{}
	if req.ManagedFolder != nil {
		full = toJSON(req.ManagedFolder)
	}
	body := r.updateMask(&controlpb.ManagedFolder{}, req.UpdateMask, nil, full)
	return one(r, "storage.managedFolders.update", body, managedFolderProto)
}

func (g grpcControl) GetIamPolicy(ctx context.Context, req *iampb.GetIamPolicyRequest) (*iampb.Policy, error) {
	return g.getPolicy(ctx, req)
}

func (g grpcControl) SetIamPolicy(ctx context.Context, req *iampb.SetIamPolicyRequest) (*iampb.Policy, error) {
	return g.setPolicy(ctx, req)
}

func (g grpcControl) TestIamPermissions(ctx context.Context, req *iampb.TestIamPermissionsRequest) (*iampb.TestIamPermissionsResponse, error) {
	return g.testPermissions(ctx, req)
}

func (g grpcControl) ViewObjectFullContext(ctx context.Context, req *controlpb.ViewObjectFullContextRequest) (*controlpb.ObjectFullContext, error) {
	r := g.rpc(ctx).child("object", "objects", req.Name).set("generation", req.Generation).set("contextKey", req.ContextKey)
	return one(r, "storage.objects.viewFullContext", nil, func(m map[string]any) (*controlpb.ObjectFullContext, error) {
		return fromJSON(m, &controlpb.ObjectFullContext{})
	})
}
