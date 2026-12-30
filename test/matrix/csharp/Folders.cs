// Folders, managed folders and the storage layout: with the JSON API through client.Service, which StorageClient does not wrap,
// and with Google.Cloud.Storage.Control.V2 over gRPC, the client of Google's samples.
using Google.Api.Gax.Grpc;
using Google.Apis.Util;
using Google.Cloud.Iam.V1;
using Google.Cloud.Storage.Control.V2;
using Google.LongRunning;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using ManagedFolder = Google.Cloud.Storage.Control.V2.ManagedFolder;
using RapidCacheConfig = Google.Cloud.Storage.Control.V2.ManagedFolder.Types.RapidCacheConfig;

static class Folders
{
    public static readonly StorageControlClient Control =
        new StorageControlClientBuilder { Endpoint = Host, ChannelCredentials = ChannelCredentials.Insecure }.Build();

    static Bucket Uniform => new() { IamConfiguration = new() { UniformBucketLevelAccess = new() { Enabled = true } } };

    public static void Register()
    {
        Feature("folder.crud", async () =>
        {
            JsonFolders();
            var b = Bucketed("folders", Hierarchical);
            var parent = new BucketName("_", b);
            string Path(string id) => $"projects/_/buckets/{b}/folders/{id}";
            string[] Paths(params string[] ids) => [.. ids.Select(Path)];
            string[] List(ListFoldersRequest request)
            {
                request.ParentAsBucketName = parent;
                return [.. Control.ListFolders(request).Select(x => x.Name)];
            }

            var f = Control.CreateFolder(parent, new(), "a/");
            Eq((f.Name, f.Metageneration, f.CreateTime != null), (Path("a/"), 1, true));
            Fails(StatusCode.AlreadyExists, () => Control.CreateFolder(parent, new(), "a/"));
            Throws<RpcException>(() => Control.CreateFolder(parent, new(), "b/c/"));
            await Control.CreateFolderAsync(new CreateFolderRequest { ParentAsBucketName = parent, FolderId = "b/c/", Recursive = true });
            Eq((await Control.GetFolderAsync(Path("b/c/"))).Name, Path("b/c/"));
            Eq(Control.GetFolder(new GetFolderRequest { Name = Path("b/c/"), IfMetagenerationMatch = 1 }).Name, Path("b/c/"));
            Fails(StatusCode.FailedPrecondition, () => Control.GetFolder(new GetFolderRequest { Name = Path("b/c/"), IfMetagenerationMatch = 9 }));
            Fails(StatusCode.Aborted, () => Control.GetFolder(new GetFolderRequest { Name = Path("b/c/"), IfMetagenerationNotMatch = 1 }));

            Eq(List(new() { PageSize = 1 }), Paths("a/", "b/", "b/c/"));
            Eq(List(new() { Prefix = "b/" }), Paths("b/", "b/c/"));
            Eq(List(new() { Delimiter = "/" }), Paths("a/", "b/"));
            Eq(List(new() { LexicographicStart = "b/", LexicographicEnd = "b/c/" }), Paths("b/"));
            var page = Control.ListFolders(parent).ReadPage(2);
            Eq(page.Select(x => x.Name), Paths("a/", "b/"));
            Eq((await Control.ListFoldersAsync(parent, page.NextPageToken).ReadPageAsync(2)).Select(x => x.Name), Paths("b/c/"));

            Fails(StatusCode.FailedPrecondition, () => Control.DeleteFolder(Path("b/")));
            Control.DeleteFolder(Path("a/"));
            Fails(StatusCode.NotFound, () => Control.GetFolder(Path("a/")));
            // The classes for resource names refuse a slash at the end, so Google's samples leave it out. The FolderName property
            // of a returned Folder throws for the same reason.
            await Control.CreateFolderAsync(parent, new(), "d");
            Check(Control.GetFolder(new FolderName("_", b, "d")).Name.StartsWith(Path("d")));
            await Control.DeleteFolderAsync(new FolderName("_", b, "d"));
            Fails(StatusCode.NotFound, () => Control.GetFolder(new FolderName("_", b, "d")));
            Put(b, "b/c/o");
            Eq(Control.DeleteFolderRecursive(Path("b/")).PollUntilCompleted().Result, new Empty());
            Eq((List(new()), Names(Client.ListObjects(b))), (Array.Empty<string>(), Array.Empty<string>()));
            Control.CreateFolder(parent, new(), "e/");
            Eq((await (await Control.DeleteFolderRecursiveAsync(Path("e/"))).PollUntilCompletedAsync()).IsCompleted, true);
        });

        Feature("folder.rename", async () =>
        {
            JsonRename();
            var b = Bucketed("rename", Hierarchical);
            string Path(string id) => $"projects/_/buckets/{b}/folders/{id}";
            Control.CreateFolder(new BucketName("_", b), new(), "old/");
            Put(b, "old/x");
            var op = Control.RenameFolder(Path("old/"), "new/").PollUntilCompleted();
            Eq((op.Result.Name, op.Metadata.SourceFolderId, op.Metadata.DestinationFolderId), (Path("new/"), "old/", "new/"));
            Eq((Names(Client.ListObjects(b)), Read(b, "new/x")), (new[] { "new/x" }, Small));
            Fails(StatusCode.NotFound, () => Control.GetFolder(Path("old/")));
            Eq((await (await Control.RenameFolderAsync(Path("new/"), "newer/")).PollUntilCompletedAsync()).Result.Name, Path("newer/"));

            // The operation can be looked up again by its name.
            var again = Control.PollOnceRenameFolder(op.Name);
            Eq((again.IsCompleted, again.Result.Name), (true, Path("new/")));
            Eq((await Control.PollOnceRenameFolderAsync(op.Name)).IsCompleted, true);
        });

        Feature("managed_folder.crud", async () =>
        {
            JsonManagedFolders();
            var b = Bucketed("managed", Uniform);
            var parent = new BucketName("_", b);
            string a = $"projects/_/buckets/{b}/managedFolders/a/", other = $"projects/_/buckets/{b}/managedFolders/b/";
            var f = Control.CreateManagedFolder(parent, new(), "a/");
            Eq((f.Name, f.Metageneration, f.CreateTime != null), (a, 1, true));
            Fails(StatusCode.AlreadyExists, () => Control.CreateManagedFolder(parent, new(), "a/"));
            await Control.CreateManagedFolderAsync(parent, new(), "b/");
            Eq((Control.GetManagedFolder(a).Name, (await Control.GetManagedFolderAsync(other)).Name), (a, other));
            Eq(Control.ListManagedFolders(parent, pageSize: 1).Select(x => x.Name), new[] { a, other });
            Eq(await Control.ListManagedFoldersAsync(new ListManagedFoldersRequest { ParentAsBucketName = parent, Prefix = "b" }).Select(x => x.Name).ToArrayAsync(), new[] { other });
            var sample = new ManagedFolderName("_", b, "c"); // without a slash as in Google's samples
            Control.CreateManagedFolder(parent, new(), sample.ManagedFolderId);
            Check(Control.GetManagedFolder(sample).Name.StartsWith(sample.ToString()));
            Control.DeleteManagedFolder(sample);

            var policy = Control.GetIamPolicy(a);
            policy.Bindings.Add(new Google.Cloud.Iam.V1.Binding { Role = "roles/storage.objectViewer", Members = { "allUsers" } });
            Control.SetIamPolicy(a, policy);
            policy = await Control.GetIamPolicyAsync(a);
            Eq(policy.Bindings.Select(x => (x.Role, x.Members.ToArray())), new[] { ("roles/storage.objectViewer", new[] { "allUsers" }) });
            Eq(Control.TestIamPermissions(a, ["storage.objects.get"]).Permissions, new[] { "storage.objects.get" });
            policy.Bindings.Clear();
            await Control.SetIamPolicyAsync(a, policy);
            Eq((Control.GetIamPolicy(a).Bindings.Count, (await Control.TestIamPermissionsAsync(a, ["storage.objects.get"])).Permissions.Count), (0, 1));

            RapidCacheConfig Cache(string zone) => new() { Policies = { [zone] = new() { RapidCacheId = zone, IngestOnWrite = RapidCacheConfig.Types.RapidCachePolicy.Types.IngestOnWrite.Enabled } } };
            var mask = FieldMask.FromString("rapid_cache_config");
            Control.UpdateManagedFolder(new ManagedFolder { Name = a, RapidCacheConfig = Cache("us-central1-a") }, mask);
            Check(Control.GetManagedFolder(a).RapidCacheConfig.Equals(Cache("us-central1-a")));
            await Control.UpdateManagedFolderAsync(new ManagedFolder { Name = a, RapidCacheConfig = Cache("us-central1-b") }, mask);
            Check(Control.GetManagedFolder(a).RapidCacheConfig.Equals(Cache("us-central1-b")));

            Put(b, "a/x");
            Fails(StatusCode.FailedPrecondition, () => Control.DeleteManagedFolder(a));
            Control.DeleteManagedFolder(new DeleteManagedFolderRequest { Name = a, AllowNonEmpty = true });
            await Control.DeleteManagedFolderAsync(other);
            Fails(StatusCode.NotFound, () => Control.GetManagedFolder(a));
            Eq(Names(Client.ListObjects(b)), new[] { "a/x" });
        });

        Feature("folder.storage_layout", async () =>
        {
            var b = Hierarchical;
            b.Location = "EUROPE-WEST1";
            var name = new StorageLayoutName("_", Bucketed("layout", b));
            var layout = Control.GetStorageLayout(name);
            Eq((layout.Name, layout.Location, layout.LocationType, layout.HierarchicalNamespace?.Enabled), (name.ToString(), "EUROPE-WEST1", "region", true));
            layout = await Control.GetStorageLayoutAsync(new StorageLayoutName("_", Bucketed("layout-flat")));
            Eq((layout.Location, layout.LocationType, layout.HierarchicalNamespace?.Enabled ?? false), ("US", "multi-region", false));
            Fails(StatusCode.NotFound, () => Control.GetStorageLayout(new StorageLayoutName("_", "csharp-nope")));
            var json = Client.Service.Buckets.GetStorageLayout(name.BucketId).Execute();
            Eq((json.Location, json.LocationType, json.HierarchicalNamespace.Enabled), ("EUROPE-WEST1", "region", true));
        });

        const string objects = "no gRPC transport in Google.Cloud.Storage.V1, and Google.Cloud.Storage.Control.V2 has no object methods";
        Na("append.upload", objects);
        Na("append.takeover", objects);
        Na("read.multi_range", objects);
    }

    static void JsonFolders()
    {
        var b = Bucketed("json-folders", Hierarchical);
        var folders = Client.Service.Folders;
        var f = folders.Insert(new() { Name = "a/" }, b).Execute();
        Eq((f.Name, f.Metageneration, f.CreateTimeDateTimeOffset != null), ("a/", 1, true));
        Fails(409, () => folders.Insert(new() { Name = "a/" }, b).Execute());
        folders.Insert(new() { Name = "b/c/" }, b).With(r => r.Recursive = true).Execute();
        Eq(folders.Get(b, "b/c/").Execute().Name, "b/c/");
        Eq(folders.List(b).Execute().Items.Select(x => x.Name), new[] { "a/", "b/", "b/c/" });
        Eq(folders.List(b).With(r => r.Prefix = "b/").Execute().Items.Select(x => x.Name), new[] { "b/", "b/c/" });
        var page = folders.List(b).With(r => r.PageSize = 2).Execute();
        Eq(folders.List(b).With(r => r.PageToken = page.NextPageToken).Execute().Items.Select(x => x.Name), new[] { "b/c/" });
        folders.Delete(b, "a/").Execute();
        Fails(404, () => folders.Get(b, "a/").Execute());
        Fails(409, () => folders.Delete(b, "b/").Execute());
        folders.DeleteRecursive(b, "b/").Execute();
        Eq(folders.List(b).Execute().Items, null);
    }

    static void JsonRename()
    {
        var b = Bucketed("json-rename", Hierarchical);
        var folders = Client.Service.Folders;
        folders.Insert(new() { Name = "old/" }, b).Execute();
        Put(b, "old/x");
        Resources.Finish(b, folders.Rename(b, "old/", "new/").Execute());
        Eq((Names(Client.ListObjects(b)), Read(b, "new/x")), (new[] { "new/x" }, Small));
        Fails(404, () => folders.Get(b, "old/").Execute());
    }

    static void JsonManagedFolders()
    {
        var b = Bucketed("json-managed", new() { IamConfiguration = new() { UniformBucketLevelAccess = new() { Enabled = true } } });
        var folders = Client.Service.ManagedFolders;
        Eq(folders.Insert(new() { Name = "a/" }, b).Execute().Name, "a/");
        folders.Insert(new() { Name = "b/" }, b).Execute();
        Check(folders.Get(b, "a/").Execute() is { Metageneration: 1, CreateTimeRaw: not null });
        Eq(folders.List(b).Execute().Items.Select(x => x.Name), new[] { "a/", "b/" });
        Eq(folders.List(b).With(r => r.Prefix = "b").Execute().Items.Single().Name, "b/");
        var policy = folders.GetIamPolicy(b, "a/").Execute();
        policy.Bindings = [new() { Role = "roles/storage.objectViewer", Members = ["allUsers"] }];
        folders.SetIamPolicy(policy, b, "a/").Execute();
        Eq(folders.GetIamPolicy(b, "a/").Execute().Bindings.Single().Members, new[] { "allUsers" });
        Eq(folders.TestIamPermissions(b, "a/", new Repeatable<string>(["storage.objects.get"])).Execute().Permissions, new[] { "storage.objects.get" });
        Put(b, "a/x");
        Fails(409, () => folders.Delete(b, "a/").Execute());
        folders.Delete(b, "a/").With(r => r.AllowNonEmpty = true).Execute();
        Fails(404, () => folders.Get(b, "a/").Execute());
    }
}
