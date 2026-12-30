// Client construction, errors, retries.
using Google.Api.Gax;
using Google.Apis.Download;
using Google.Apis.Http;

static class Clients
{
    static readonly RetryTiming quick = new(TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(50), 2);

    static void Works(StorageClient client, string name)
    {
        var b = client.CreateBucket(Project, "csharp-client-" + name).Name;
        client.UploadObject(b, "o", null, new MemoryStream(Small));
        Eq(Read(b, "o", null, client), Small);
        client.Dispose();
        Throws<ObjectDisposedException>(() => client.GetBucket(b));
    }

    public static void Register()
    {
        Feature("client.emulator_env", async () =>
        {
            foreach (var mode in new[] { EmulatorDetection.EmulatorOrProduction, EmulatorDetection.EmulatorOnly })
            {
                Works(new StorageClientBuilder { EmulatorDetection = mode }.Build(), "env" + (int)mode);
                Works(await new StorageClientBuilder { EmulatorDetection = mode }.BuildAsync(), "env-async" + (int)mode);
            }
            // EmulatorOnly refuses explicit settings, ProductionOnly refuses the variable, None (the default) ignores it.
            Throws<InvalidOperationException>(() => new StorageClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly, BaseUri = Host }.Build());
            Throws<InvalidOperationException>(() => new StorageClientBuilder { EmulatorDetection = EmulatorDetection.ProductionOnly }.Build());
            const string google = "https://storage.googleapis.com/storage/v1/";
            Environment.SetEnvironmentVariable("GOOGLE_APPLICATION_CREDENTIALS", KeyFile);
            foreach (var c in new[] { StorageClient.Create(), await StorageClient.CreateAsync(), StorageClient.Create(Credential), await StorageClient.CreateAsync(Credential, EncryptionKey.Generate()), StorageClient.CreateUnauthenticated() })
                Eq(c.Service.BaseUri, google);
        }, note: "only with StorageClientBuilder.EmulatorDetection set; StorageClient.Create() ignores the variable");

        Feature("client.endpoint_option", async () =>
        {
            Works(new StorageClientBuilder { BaseUri = Host, UnauthenticatedAccess = true }.Build(), "uri");
            Works(new StorageClientBuilder { BaseUri = Host + "/storage/v1/", GoogleCredential = Credential, QuotaProject = "quota", ApplicationName = "matrix" }.Build(), "credential");
            // Without self-signed JWTs a token is fetched from the emulator's token endpoint.
            Works(await new StorageClientBuilder { BaseUri = Host, CredentialsPath = KeyFile, UseJwtAccessWithScopes = false }.BuildAsync(), "token");
            Works(new StorageClientBuilder { BaseUri = Host, JsonCredentials = File.ReadAllText(KeyFile), HttpClientFactory = new HttpClientFactory() }.Build(), "json");
            Works(new StorageClientBuilder { BaseUri = Host, ApiKey = "key" }.Build(), "key");
            Works(new StorageClientBuilder { BaseUri = Host, Credential = Credential }.Build(), "icredential");
            Works(new StorageClientImpl(new(new() { BaseUri = Host })), "service");
            Eq(new StorageClientBuilder { UniverseDomain = "u.test", UnauthenticatedAccess = true }.Build().Service.BaseUri, "https://storage.u.test/storage/v1/");
            Eq(Client.Service.ApplicationName, StorageClientImpl.ApplicationName);
        });

        Feature("client.error_details", () =>
        {
            var e = Fails(404, () => Client.GetBucket("csharp-nope"));
            Eq((e.Error.Code, e.Error.Errors[0].Reason, e.Error.Message.Contains("does not exist")), (404, "notFound", true));
            e = Fails(404, () => Read("csharp-nope", "o"));
            Check(e.Error != null);
        });

        Feature("client.retry", async () =>
        {
            var b = Filled("retry", "default", "custom", "never");
            void Break(string method, string path, int status = 503, int times = 2) => Fault(new { method, path = path.StartsWith('?') ? $"/{b}/o{path}" : $"/{b}/o/{path}", status, times });
            Break("GET", "default");
            Eq(Client.GetObject(b, "default").Size, 4);

            var custom = new RetryOptions(quick, RetryPredicate.FromErrorCodes(418));
            Break("GET", "custom", 418);
            Eq((await Client.GetObjectAsync(b, "custom", new() { RetryOptions = custom })).Size, 4);
            Break("DELETE", "custom", 503, 1);
            Client.DeleteObject(b, "custom", new() { RetryOptions = new(quick.WithMaxBackoff(TimeSpan.FromSeconds(1)), RetryPredicate.FromErrorCodePredicate(c => c >= 500)) });
            Break("GET", "never", 503, 3);
            Fails(503, () => Client.GetObject(b, "never", new() { RetryOptions = RetryOptions.Never }));
            Fails(503, () => Client.GetObject(b, "never", new() { RetryOptions = custom }));
            Fails(503, () => Client.GetObject(b, "never", new() { RetryOptions = new(RetryTiming.Default, RetryPredicate.Never) }));

            // Without preconditions a patch is not idempotent, so it is only retried on request.
            var patch = new Obj { Bucket = b, Name = "never", ContentType = "x/y" };
            Break("PATCH", "never", 503, 1);
            Fails(503, () => Client.PatchObject(patch));
            Break("PATCH", "never", 503, 1);
            Client.PatchObject(patch, new() { RetryOptions = new(quick, RetryPredicate.RetriableIdempotentErrors) });
            Break("PATCH", "never", 503, 1);
            Client.PatchObject(patch, new() { IfMetagenerationMatch = 2, RetryOptions = RetryOptions.IdempotentRetryOptions });

            // A failed chunk makes the uploader ask for the received bytes and continue.
            Break("PUT", "?uploadType=resumable&name=chunks");
            Eq(Put(b, "chunks", Data, new() { ChunkSize = MB }).Crc32c, Crc32c(Data));

            var t = quick.WithInitialBackoff(TimeSpan.FromMilliseconds(20)).WithBackoffMultiplier(3);
            Eq((t.InitialBackoff.TotalMilliseconds, t.MaxBackoff.TotalMilliseconds, t.BackoffMultiplier), (20, 50, 3));
            Eq((RetryTiming.DefaultInitialBackoff.TotalSeconds, RetryTiming.DefaultMaxBackoff.TotalSeconds, RetryTiming.DefaultBackoffMultiplier), (1, 32, 2));
        });

        Feature("client.retry_download", () =>
        {
            var b = Bucketed("retry-down");
            Put(b, "broken", Data);
            Fault(new { method = "GET", path = $"/{b}/o/broken", truncate = MB });
            var ms = new MemoryStream();
            var steps = new Steps<IDownloadProgress>();
            Throws<Exception>(() => Client.DownloadObject(b, "broken", ms, new() { ChunkSize = 100_000 }, steps));
            // The caller can continue where the progress stopped.
            var got = steps[^1].BytesDownloaded;
            Client.DownloadObject(b, "broken", ms, new() { Range = new RangeHeaderValue(got, null) });
            Eq((steps[^1].Status, got > 0, ms.ToArray()), (DownloadStatus.Failed, true, Data));
            NoApi("DownloadObject has no retry or resume (no RetryOptions in DownloadObjectOptions): a broken connection raises an exception; resuming by hand with Range was verified");
        });

        Feature("client.concurrency", async () =>
        {
            var b = Bucketed("parallel");
            await Task.WhenAll(Enumerable.Range(0, 20).Select(async i =>
            {
                var data = Encoding.ASCII.GetBytes(i.ToString());
                await Client.UploadObjectAsync(b, "o" + i, null, new MemoryStream(data));
                var ms = new MemoryStream();
                await Client.DownloadObjectAsync(b, "o" + i, ms);
                Eq(ms.ToArray(), data);
            }));
            Eq(await Client.ListObjectsAsync(b).CountAsync(), 20);
        });
    }
}
