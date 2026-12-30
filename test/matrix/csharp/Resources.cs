// Notifications, HMAC keys, batches, transfer helpers, folders.
using Google.Apis.Requests;
using Google.Apis.Util;

static class Resources
{
    const string Generated = "through the generated client.Service, not wrapped by StorageClient";

    /// <summary>Waits for a long-running operation.</summary>
    public static void Finish(string bucket, GoogleLongrunningOperation op)
    {
        for (var i = 0; op.Done != true && i < 50; i++)
        {
            Thread.Sleep(100);
            op = Client.Service.Operations.Get(bucket, op.Name.Split('/').Last()).Execute();
        }
        Eq((op.Done, op.Error), (true, null));
    }

    public static void Register()
    {
        Feature("notification.crud", async () =>
        {
            var b = Bucketed("notif");
            var want = new Notification
            {
                Topic = $"//pubsub.googleapis.com/projects/{Project}/topics/topic", PayloadFormat = "JSON_API_V1", EventTypes = ["OBJECT_FINALIZE", "OBJECT_DELETE"],
                ObjectNamePrefix = "p/", CustomAttributes = new Dictionary<string, string> { ["a"] = "b" },
            };
            var n = Client.CreateNotification(b, want);
            Check(n.Id != null && n.ETag != null && n.SelfLink != null);
            var got = Client.GetNotification(b, n.Id);
            Eq((got.Topic, got.PayloadFormat, got.EventTypes, got.ObjectNamePrefix, got.CustomAttributes), (want.Topic, want.PayloadFormat, want.EventTypes, want.ObjectNamePrefix, want.CustomAttributes));
            var second = await Client.CreateNotificationAsync(b, new() { Topic = want.Topic, PayloadFormat = "NONE" });
            Eq((await Client.GetNotificationAsync(b, second.Id)).PayloadFormat, "NONE");
            Eq(Client.ListNotifications(b).Select(x => x.Id).Order(), new[] { n.Id, second.Id }.Order());
            Client.DeleteNotification(b, n.Id);
            Eq((await Client.ListNotificationsAsync(b)).Single().Id, second.Id);
            await Client.DeleteNotificationAsync(b, second.Id);
            Fails(404, () => Client.GetNotification(b, n.Id));
        });

        Feature("hmac.crud", async () =>
        {
            const string mail = "csharp@x.iam.gserviceaccount.com";
            var key = Client.CreateHmacKey(Project, mail);
            var k = key.Metadata;
            Eq((key.Secret.Length, k.State, k.ServiceAccountEmail, k.ProjectId), (40, HmacKeyStates.Active, mail, Project));
            Check(k.Id != null && k.ETag != null && k.TimeCreatedDateTimeOffset != null && k.UpdatedDateTimeOffset != null);
            Eq(Client.ListHmacKeys(Project, mail).Single().AccessId, k.AccessId);
            Fails(400, () => Client.DeleteHmacKey(Project, k.AccessId));
            k.State = HmacKeyStates.Inactive;
            Eq(Client.UpdateHmacKey(k).State, HmacKeyStates.Inactive);
            Fails(412, () => Client.UpdateHmacKey(k)); // the ETag of the first version
            Eq((await Client.GetHmacKeyAsync(Project, k.AccessId)).State, HmacKeyStates.Inactive);
            Client.DeleteHmacKey(Project, k.AccessId);
            Eq(Client.GetHmacKey(Project, k.AccessId).State, HmacKeyStates.Deleted);
            Eq(await Client.ListHmacKeysAsync(Project, mail).CountAsync(), 0);

            k = (await Client.CreateHmacKeyAsync(Project, mail)).Metadata;
            await Client.UpdateHmacKeyAsync(new() { ProjectId = Project, AccessId = k.AccessId, State = HmacKeyStates.Inactive });
            await Client.DeleteHmacKeyAsync(Project, k.AccessId);
            var all = new ListHmacKeysOptions { ShowDeletedKeys = true, PageSize = 1 };
            Eq(Client.ListHmacKeys(Project, mail, all).Count(), 2);
            var page = Client.ListHmacKeys(Project, mail, all).ReadPage(1);
            Eq(Client.ListHmacKeys(Project, mail, new() { ShowDeletedKeys = true, PageToken = page.NextPageToken }).Count(), 1);
        });

        Feature("project.service_account", async () =>
        {
            Check(Client.GetStorageServiceAccountEmail(Project).EndsWith("@gs-project-accounts.iam.gserviceaccount.com"));
            Eq(await Client.GetStorageServiceAccountEmailAsync(Project), Client.GetStorageServiceAccountEmail(Project));
        });

        Feature("batch.requests", async () =>
        {
            var b = Filled("batch", "a", "b", "c");
            var objects = Client.Service.Objects;
            var results = new List<(int, int, string)>();
            var batch = new BatchRequest(Client.Service, Host + "/batch/storage/v1");
            BatchRequest.OnResponse<T> Record<T>(Func<T, string> value = null) where T : class =>
                (content, error, i, message) => results.Add((i, (int)message.StatusCode, error?.Errors[0].Reason ?? value?.Invoke(content)));
            batch.Queue(objects.Delete(b, "a"), Record<string>());
            batch.Queue(objects.Delete(b, "missing"), Record<string>());
            batch.Queue(objects.Patch(new() { ContentType = "x/y" }, b, "c"), Record<Obj>(o => o.ContentType));
            batch.Queue(objects.Get(b, "b"), Record<Obj>(o => o.Name));
            await batch.ExecuteAsync();
            Eq(results, new[] { (0, 204, null), (1, 404, "notFound"), (2, 200, "x/y"), (3, 200, "b") });
            Eq((Names(Client.ListObjects(b)), Client.GetObject(b, "c").ContentType), (new[] { "b", "c" }, "x/y"));
        }, note: "Google.Apis BatchRequest over client.Service; it needs the emulator's batch URL, the default is a hard-coded Google host");

        const string helper = "no transfer manager or bulk helper in Google.Cloud.Storage.V1";
        Na("transfer.upload_many", helper);
        Na("transfer.download_many", helper);
        Na("transfer.chunked_upload", helper + "; uploads are always one sequential resumable session");
        Na("transfer.chunked_download", helper + "; DownloadObject is a single request");

        Feature("folder.crud", () =>
        {
            var b = Bucketed("folders", Hierarchical);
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
            Eq(Client.Service.Buckets.GetStorageLayout(b).Execute().HierarchicalNamespace.Enabled, true);
        }, note: Generated);

        Feature("folder.rename", () =>
        {
            var b = Bucketed("rename", Hierarchical);
            var folders = Client.Service.Folders;
            folders.Insert(new() { Name = "old/" }, b).Execute();
            Put(b, "old/x");
            Finish(b, folders.Rename(b, "old/", "new/").Execute());
            Eq((Names(Client.ListObjects(b)), Read(b, "new/x")), (new[] { "new/x" }, Small));
            Fails(404, () => folders.Get(b, "old/").Execute());
        }, note: Generated);

        Feature("managed_folder.crud", () =>
        {
            var b = Bucketed("managed", new() { IamConfiguration = new() { UniformBucketLevelAccess = new() { Enabled = true } } });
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
        }, note: Generated);
    }
}
