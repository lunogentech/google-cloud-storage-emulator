package server

import (
	"context"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/controlpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/longrunningpb"
)

// google.longrunning.Operations: clients look up the operations that the
// control API started. They are always complete.

type grpcOperations struct {
	longrunningpb.UnimplementedOperationsServer
	*Server
}

func operationProto(m map[string]any) (*longrunningpb.Operation, error) {
	var (
		meta     proto.Message = &controlpb.CommonLongRunningOperationMetadata{}
		response proto.Message = &emptypb.Empty{}
		values                 = message(m, "metadata")
		common                 = message(values, "commonMetadata")
		err      error
	)
	switch str(common, "type") {
	case "rename-folder":
		meta = &controlpb.RenameFolderMetadata{}
		if response, err = folderProto(message(m, "response")); err != nil {
			return nil, err
		}
	case "delete-folder-recursive":
		meta = &controlpb.DeleteFolderRecursiveMetadata{}
	default:
		values = common
	}
	if meta, err = fromJSON(values, meta); err != nil {
		return nil, err
	}
	res, err := anypb.New(response)
	if err != nil {
		return nil, err
	}
	op := &longrunningpb.Operation{Name: str(m, "name"), Done: true, Result: &longrunningpb.Operation_Response{Response: res}}
	op.Metadata, err = anypb.New(meta)
	return op, err
}

func (g grpcOperations) GetOperation(ctx context.Context, req *longrunningpb.GetOperationRequest) (*longrunningpb.Operation, error) {
	return one(g.rpc(ctx).child("operationId", "operations", req.Name), "storage.buckets.operations.get", nil, operationProto)
}

func (g grpcOperations) WaitOperation(ctx context.Context, req *longrunningpb.WaitOperationRequest) (*longrunningpb.Operation, error) {
	return g.GetOperation(ctx, &longrunningpb.GetOperationRequest{Name: req.Name})
}

func (g grpcOperations) ListOperations(ctx context.Context, req *longrunningpb.ListOperationsRequest) (*longrunningpb.ListOperationsResponse, error) {
	m, err := g.rpc(ctx).bucket("bucket", strings.TrimSuffix(req.Name, "/operations")).set("filter", req.Filter).set("pageSize", req.PageSize).
		set("pageToken", req.PageToken).do("storage.buckets.operations.list", nil)
	if err != nil {
		return nil, err
	}
	res := &longrunningpb.ListOperationsResponse{NextPageToken: str(m, "nextPageToken")}
	res.Operations, err = protos(m["operations"], operationProto, everything())
	return res, err
}

func (g grpcOperations) CancelOperation(ctx context.Context, req *longrunningpb.CancelOperationRequest) (*emptypb.Empty, error) {
	return g.rpc(ctx).child("operationId", "operations", req.Name).empty("storage.buckets.operations.cancel")
}
