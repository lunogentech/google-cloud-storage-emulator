// Notifications, HMAC keys, batches, transfer helpers.
using Google.Apis.Requests;

static class Resources
{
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
    }
}
