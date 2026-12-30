package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"cloud.google.com/go/iam"
	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/storage"
	control "cloud.google.com/go/storage/control/apiv2"
	"cloud.google.com/go/storage/control/apiv2/controlpb"
	"cloud.google.com/go/storage/experimental"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Features that only the gRPC clients have.

// plaintext connects without the environment variable of the storage package.
func plaintext(opts ...grpc.DialOption) []option.ClientOption {
	all := []option.ClientOption{option.WithEndpoint(strings.TrimPrefix(host, "http://")), option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))}
	for _, o := range opts {
		all = append(all, option.WithGRPCDialOption(o))
	}
	return all
}

// zonal creates the kind of bucket appendable objects need.
func zonal(ctx context.Context, name string) *storage.BucketHandle {
	return bucket(ctx, name, &storage.BucketAttrs{
		Location: "US-CENTRAL1", StorageClass: "RAPID", CustomPlacementConfig: &storage.CustomPlacementConfig{DataLocations: []string{"US-CENTRAL1-A"}},
		HierarchicalNamespace: &storage.HierarchicalNamespace{Enabled: true}, UniformBucketLevelAccess: storage.UniformBucketLevelAccess{Enabled: true},
	})
}

func init() {
	controlled := func(id string, fn func(context.Context, *control.StorageControlClient)) {
		overGRPCOnly(id, func(ctx context.Context) {
			c := must(control.NewStorageControlClient(ctx, plaintext()...))
			defer c.Close()
			fn(ctx, c)
		})
	}

	controlled("folder.crud", func(ctx context.Context, c *control.StorageControlClient) {
		parent := "projects/_/buckets/" + hnsBucket(ctx, "folders").BucketName()
		f := must(c.CreateFolder(ctx, &controlpb.CreateFolderRequest{Parent: parent, FolderId: "a/b/", Recursive: true}))
		eq([]any{f.Name, f.Metageneration, f.CreateTime != nil}, []any{parent + "/folders/a/b/", int64(1), true})
		eq(must(c.GetFolder(ctx, &controlpb.GetFolderRequest{Name: f.Name})).Name, f.Name)
		_, err := c.CreateFolder(ctx, &controlpb.CreateFolderRequest{Parent: parent, FolderId: "a/b/"})
		fails(err, 409)
		_, err = c.GetFolder(ctx, &controlpb.GetFolderRequest{Name: f.Name, IfMetagenerationMatch: proto.Int64(9)})
		fails(err, 412)
		var all []string
		for _, f := range collect(c.ListFolders(ctx, &controlpb.ListFoldersRequest{Parent: parent, PageSize: 1}).Next) {
			all = append(all, strings.TrimPrefix(f.Name, parent+"/folders/"))
		}
		eq(all, []string{"a/", "a/b/"})
		fails(c.DeleteFolder(ctx, &controlpb.DeleteFolderRequest{Name: parent + "/folders/a/"}), 409)
		check(c.DeleteFolder(ctx, &controlpb.DeleteFolderRequest{Name: f.Name}))
		_, err = c.GetFolder(ctx, &controlpb.GetFolderRequest{Name: f.Name})
		fails(err, 404)
		must(c.CreateFolder(ctx, &controlpb.CreateFolderRequest{Parent: parent, FolderId: "a/c/"}))
		op := must(c.DeleteFolderRecursive(ctx, &controlpb.DeleteFolderRecursiveRequest{Name: parent + "/folders/a/"}))
		check(op.Wait(ctx))
		check(c.DeleteFolderRecursiveOperation(op.Name()).Poll(ctx))
		eq(len(collect(c.ListFolders(ctx, &controlpb.ListFoldersRequest{Parent: parent}).Next)), 0)
	})

	controlled("folder.rename", func(ctx context.Context, c *control.StorageControlClient) {
		b := hnsBucket(ctx, "folder-rename")
		parent := "projects/_/buckets/" + b.BucketName()
		putAll(ctx, b, "old/x", "old/sub/y")
		op := must(c.RenameFolder(ctx, &controlpb.RenameFolderRequest{Name: parent + "/folders/old/", DestinationFolderId: "new/"}))
		eq(must(op.Wait(ctx)).Name, parent+"/folders/new/")
		again := c.RenameFolderOperation(op.Name())
		eq(must(again.Poll(ctx)).Name, parent+"/folders/new/")
		eq(again.Done(), true)
		m := must(op.Metadata())
		eq([]string{m.SourceFolderId, m.DestinationFolderId}, []string{"old/", "new/"})
		eq(list(ctx, b, nil), []string{"new/sub/y", "new/x"})
	})

	controlled("managed_folder.crud", func(ctx context.Context, c *control.StorageControlClient) {
		b := bucket(ctx, "managed", &storage.BucketAttrs{UniformBucketLevelAccess: storage.UniformBucketLevelAccess{Enabled: true}})
		parent := "projects/_/buckets/" + b.BucketName()
		f := must(c.CreateManagedFolder(ctx, &controlpb.CreateManagedFolderRequest{Parent: parent, ManagedFolderId: "m/"}))
		eq(must(c.GetManagedFolder(ctx, &controlpb.GetManagedFolderRequest{Name: f.Name})).Name, parent+"/managedFolders/m/")
		eq(len(collect(c.ListManagedFolders(ctx, &controlpb.ListManagedFoldersRequest{Parent: parent}).Next)), 1)
		p := must(c.GetIamPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: f.Name}))
		p.Bindings = append(p.Bindings, &iampb.Binding{Role: string(viewer), Members: []string{iam.AllUsers}})
		must(c.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{Resource: f.Name, Policy: p}))
		p = must(c.GetIamPolicy(ctx, &iampb.GetIamPolicyRequest{Resource: f.Name}))
		eq(p.Bindings[0].Members, []string{iam.AllUsers})
		perms := []string{"storage.objects.get"}
		eq(must(c.TestIamPermissions(ctx, &iampb.TestIamPermissionsRequest{Resource: f.Name, Permissions: perms})).Permissions, perms)
		putAll(ctx, b, "m/o")
		fails(c.DeleteManagedFolder(ctx, &controlpb.DeleteManagedFolderRequest{Name: f.Name}), 409)
		check(c.DeleteManagedFolder(ctx, &controlpb.DeleteManagedFolderRequest{Name: f.Name, AllowNonEmpty: true}))
		_, err := c.GetManagedFolder(ctx, &controlpb.GetManagedFolderRequest{Name: f.Name})
		fails(err, 404)
	})

	controlled("folder.storage_layout", func(ctx context.Context, c *control.StorageControlClient) {
		name := "projects/_/buckets/" + hnsBucket(ctx, "layout").BucketName() + "/storageLayout"
		l := must(c.GetStorageLayout(ctx, &controlpb.GetStorageLayoutRequest{Name: name}))
		eq([]any{l.Name, l.Location, l.LocationType, l.HierarchicalNamespace.GetEnabled()}, []any{name, "US", "multi-region", true})
	})

	overGRPCOnly("append.upload", func(ctx context.Context) {
		b := zonal(ctx, "append")
		o := b.Object("log")
		w := o.NewWriter(ctx)
		w.Append, w.FinalizeOnClose = true, true
		must(w.Write([]byte(data[:mb])))
		eq(must(w.Flush()), int64(mb))
		eq(must(o.Attrs(ctx)).Finalized.IsZero(), true)
		eq(get(ctx, o), data[:mb])
		must(w.Write([]byte(data[mb:])))
		check(w.Close())
		a := must(o.Attrs(ctx))
		eq([]any{a.Size, a.CRC32C, len(a.MD5), a.Finalized.IsZero()}, []any{int64(len(data)), crc(data), 0, false})
		eq(get(ctx, o), data)

		// The option makes it the default.
		c := must(connect(ctx, storage.WithAppendableUploads()))
		put(ctx, via(c, b.Object("default")), "x")
		eq(must(b.Object("default").Attrs(ctx)).Finalized.IsZero(), true)

		// Only zonal buckets have such objects.
		_, err := write(ctx, bucket(ctx, "append-not", nil).Object("o"), "x", func(w *storage.Writer) { w.Append = true })
		fails(err, 400)
	})

	overGRPCOnly("append.takeover", func(ctx context.Context) {
		o := zonal(ctx, "takeover").Object("log")
		gen := put(ctx, o, "one", func(w *storage.Writer) { w.Append = true }).Generation
		w, offset, err := o.Generation(gen).NewWriterFromAppendableObject(ctx, &storage.AppendableWriterOpts{FinalizeOnClose: true})
		check(err)
		eq(offset, int64(3))
		must(w.Write([]byte("two")))
		check(w.Close())
		a := must(o.Attrs(ctx))
		eq([]any{a.Generation, a.Finalized.IsZero(), get(ctx, o)}, []any{gen, false, "onetwo"})
		_, _, err = o.Generation(gen).NewWriterFromAppendableObject(ctx, nil)
		assert(err != nil, "a finalized object was opened for appending")
	})

	overGRPCOnly("read.multi_range", func(ctx context.Context) {
		o := bucket(ctx, "ranges", nil).Object("o")
		put(ctx, o, data)
		c := must(connect(ctx, storage.WithGRPCBidiReads(), experimental.WithGRPCKeepalive(experimental.GRPCKeepaliveConfig{Time: time.Minute})))
		defer c.Close()
		o = via(c, o)
		d := must(o.NewMultiRangeDownloader(ctx, storage.WithMinConnections(1), storage.WithMaxConnections(2), storage.WithTargetPendingBytes(mb), storage.WithTargetPendingRanges(2)))
		eq(d.Attrs.Size, int64(len(data)))
		var out [3]bytes.Buffer
		errs := make(chan error, 4)
		done := func(_, _ int64, err error) { errs <- err }
		d.Add(&out[0], 0, mb+5, done)
		d.Add(&out[1], 7, 3, done)
		d.Add(&out[2], -4, 0, done)
		d.Wait()
		check(errors.Join(<-errs, <-errs, <-errs))
		eq([]string{out[0].String(), out[1].String(), out[2].String()}, []string{data[:mb+5], data[7:10], "tail"})
		assert(len(d.GetHandle()) > 0, "no read handle")
		check(d.Error())
		check(d.Close())

		// A handle opens the object again; a range beyond the end fails.
		d = must(o.ReadHandle(d.GetHandle()).NewMultiRangeDownloader(ctx, storage.WithDisableMRDReadChecksum()))
		d.Add(&out[0], int64(len(data))+1, 5, done)
		d.Wait()
		fails(<-errs, 416)
		_ = d.Close()

		// The same stream behind an ordinary reader.
		r := must(o.NewRangeReader(ctx, 5, 5))
		assert(len(r.ReadHandle()) > 0, "no read handle")
		eq(must(slurp(r, nil)), data[5:10])
	})
}
