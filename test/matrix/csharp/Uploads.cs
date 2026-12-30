using System.IO.Compression;
using Google.Apis.Http;
using Google.Apis.Upload;

static class Uploads
{
    public static void Register()
    {
        Feature("upload.bytes", async () =>
        {
            var b = Bucketed("up");
            var o = Put(b, "o", "hello"u8.ToArray());
            Eq((o.Size, o.Md5Hash, o.Crc32c, Read(b, "o")), (5, Md5("hello"u8.ToArray()), Crc32c("hello"u8.ToArray()), "hello"u8.ToArray()));
            Eq((await Client.UploadObjectAsync(b, "async", "a/b", new MemoryStream(Small), new() { Projection = Projection.Full })).Owner?.Entity != null, true);
            Eq((await Client.UploadObjectAsync(new Obj { Bucket = b, Name = "body", ContentType = "a/b" }, new MemoryStream(Small))).ContentType, "a/b");
        });

        Feature("upload.empty", () =>
        {
            var b = Bucketed("up-empty");
            Eq((Put(b, "o", []).Size, Read(b, "o")), (0, Array.Empty<byte>()));
        });

        Feature("upload.text_unicode", () =>
        {
            const string name = "dir/ű név+100%?#&=日本.txt";
            var b = Bucketed("up-unicode");
            Eq(Put(b, name, "szöveg"u8.ToArray()).Name, name);
            Eq((Names(Client.ListObjects(b)), Client.GetObject(b, name).Name, Encoding.UTF8.GetString(Read(b, name))), (new[] { name }, name, "szöveg"));
        });

        Feature("upload.file", () =>
        {
            var b = Bucketed("up-file");
            var path = Path.GetTempFileName();
            File.WriteAllBytes(path, Data);
            using (var file = File.OpenRead(path)) Client.UploadObject(b, "o", "text/plain", file);
            Eq(Read(b, "o"), Data);
        }, note: "no file helper in this SDK; a FileStream is passed");

        Feature("upload.stream", async () =>
        {
            var b = Bucketed("up-stream");
            GZipStream Source() => new(new MemoryStream(Gzip(Data)), CompressionMode.Decompress); // not seekable, length unknown
            Client.UploadObject(b, "o", "a/b", Source());
            Eq(Read(b, "o"), Data);
            await Client.UploadObjectAsync(b, "chunked", "a/b", Source(), new() { ChunkSize = UploadObjectOptions.MinimumChunkSize });
            Eq(Read(b, "chunked"), Data);
        });

        Feature("upload.resumable_chunked", () =>
        {
            var b = Bucketed("up-chunked");
            var steps = new Steps<IUploadProgress>();
            Client.UploadObject(b, "o", "a/b", new MemoryStream(Data), new() { ChunkSize = UploadObjectOptions.MinimumChunkSize }, steps);
            Eq(steps.Count(p => p.Status == UploadStatus.Uploading), 12);
            Eq((steps[^1].Status, steps[^1].BytesSent), (UploadStatus.Completed, Data.Length));
            Eq(Read(b, "o"), Data);
            Throws<ArgumentException>(() => new UploadObjectOptions { ChunkSize = 1000 });
        });

        Feature("upload.resume", async () =>
        {
            var b = Bucketed("up-resume");
            Uri session = null;
            var options = new UploadObjectOptions { ChunkSize = UploadObjectOptions.MinimumChunkSize, UploadValidationMode = UploadValidationMode.None };
            var broken = Client.CreateObjectUploader(b, "o", "a/b", new BrokenStream(Data, MB), options);
            broken.UploadSessionData += d => session = d.UploadUri;
            var progress = broken.Upload();
            Eq((progress.Status, progress.BytesSent), (UploadStatus.Failed, MB));

            var resumed = Client.CreateObjectUploader(new Obj { Bucket = b, Name = "o" }, new MemoryStream(Data), options);
            var steps = new Steps<IUploadProgress>();
            resumed.ProgressChanged += steps.Report;
            Eq((await resumed.ResumeAsync(session)).Status, UploadStatus.Completed);
            Eq(steps[0].BytesSent, MB + UploadObjectOptions.MinimumChunkSize);
            Eq((resumed.ResponseBody.Size, Read(b, "o")), (Data.Length, Data));

            // The same without the client, from nothing but the session URI.
            broken = Client.CreateObjectUploader(b, "p", "a/b", new BrokenStream(Data, MB), options);
            broken.UploadSessionData += d => session = d.UploadUri;
            broken.Upload();
            Eq(ResumableUpload.CreateFromUploadUri(session, new MemoryStream(Data)).Resume(session).Status, UploadStatus.Completed);
            Eq(Read(b, "p"), Data);
        });

        Feature("upload.session_uri", async () =>
        {
            var b = Bucketed("up-session");
            var url = await Client.InitiateUploadSessionAsync(b, "o", "a/b", 3, new() { Origin = "https://a.test" });
            Eq(Send(HttpMethod.Put, url.ToString(), "abc"u8.ToArray()).Status, 200);
            Eq((Client.GetObject(b, "o").ContentType, Read(b, "o")), ("a/b", "abc"u8.ToArray()));
            url = await Client.InitiateUploadSessionAsync(new Obj { Bucket = b, Name = "p", CacheControl = "no-store" }, null);
            Eq((await ResumableUpload.CreateFromUploadUri(url, new MemoryStream(Data)).UploadAsync()).Status, UploadStatus.Completed);
            Eq((Client.GetObject(b, "p").CacheControl, Read(b, "p")), ("no-store", Data));
            // From UploadObjectTest.InitiateUploadSessionAsyncThenUpload_IncorrectLength in the SDK's integration tests.
            url = await Client.InitiateUploadSessionAsync(b, "short", null, Small.Length + 1);
            Eq(ResumableUpload.CreateFromUploadUri(url, new MemoryStream(Small)).Upload().Status, UploadStatus.Failed);
        });

        Feature("upload.metadata", () =>
        {
            var b = Bucketed("up-meta");
            var when = new DateTimeOffset(2024, 5, 6, 7, 8, 9, TimeSpan.Zero);
            Put(new Obj
            {
                Bucket = b, Name = "o", ContentType = "a/b", CacheControl = "no-cache", ContentDisposition = "inline", ContentEncoding = "identity", ContentLanguage = "hu",
                Metadata = new Dictionary<string, string> { ["k"] = "v" }, CustomTimeDateTimeOffset = when,
            });
            var o = Client.GetObject(b, "o");
            Eq((o.ContentType, o.CacheControl, o.ContentDisposition, o.ContentEncoding, o.ContentLanguage), ("a/b", "no-cache", "inline", "identity", "hu"));
            Eq((o.Metadata["k"], o.Metadata.Count, o.CustomTimeDateTimeOffset), ("v", 1, when));
        });

        Feature("upload.storage_class", () =>
        {
            var b = Bucketed("up-class");
            foreach (var c in new[] { StorageClasses.Coldline, StorageClasses.Nearline, StorageClasses.Archive, StorageClasses.MultiRegional })
                Eq(Put(new Obj { Bucket = b, Name = c, StorageClass = c }).StorageClass, c);
            Eq(Client.GetObject(b, StorageClasses.Coldline).StorageClass, "COLDLINE");
            var regional = Bucketed("up-class-regional", new() { Location = "EUROPE-WEST1" });
            Eq(Put(new Obj { Bucket = regional, Name = "o", StorageClass = StorageClasses.Regional }).StorageClass, "REGIONAL");
        });

        Feature("upload.predefined_acl", () =>
        {
            var b = Bucketed("up-acl");
            foreach (var (acl, entity, role) in new[]
            {
                (PredefinedObjectAcl.PublicRead, "allUsers", "READER"), (PredefinedObjectAcl.AuthenticatedRead, "allAuthenticatedUsers", "READER"),
                (PredefinedObjectAcl.ProjectPrivate, "project-viewers-", "READER"), (PredefinedObjectAcl.BucketOwnerRead, "project-owners-", "READER"),
                (PredefinedObjectAcl.BucketOwnerFullControl, "project-owners-", "OWNER"),
            })
            {
                Put(b, acl.ToString(), null, new() { PredefinedAcl = acl });
                var got = Client.GetObject(b, acl.ToString(), new() { Projection = Projection.Full }).Acl;
                Check(got.Any(a => a.Entity.StartsWith(entity) && a.Role == role), acl + " grants " + entity);
            }
            Put(b, "private", null, new() { PredefinedAcl = PredefinedObjectAcl.Private });
            Eq(Client.GetObject(b, "private", new() { Projection = Projection.Full }).Acl.Select(a => a.Role), new[] { "OWNER" });
        });

        Feature("upload.kms", () =>
        {
            var b = Bucketed("up-kms");
            Check(Put(b, "o", null, new() { KmsKeyName = Kms }).KmsKeyName.StartsWith(Kms));
            Check(Client.CopyObject(b, "o", b, "c", new() { KmsKeyName = Kms + "2" }).KmsKeyName.StartsWith(Kms + "2"));
            Throws<ArgumentException>(() => Put(b, "o", null, new() { KmsKeyName = Kms, EncryptionKey = EncryptionKey.Generate() }));
        });

        Feature("upload.checksum_ok", () =>
        {
            var b = Bucketed("up-sum");
#if V4
            const UploadValidationMode notDeleting = UploadValidationMode.ThrowOnly;
#else
            const UploadValidationMode notDeleting = UploadValidationMode.RejectAndThrow;
#endif
            foreach (var mode in new[] { notDeleting, UploadValidationMode.DeleteAndThrow, UploadValidationMode.None })
                Eq(Put(b, "o", Data, new() { UploadValidationMode = mode, ChunkSize = 4 * UploadObjectOptions.MinimumChunkSize }).Crc32c, Crc32c(Data));
            Eq(Put(new Obj { Bucket = b, Name = "own", Crc32c = Crc32c(Small), Md5Hash = Md5(Small) }).Size, 4);
        });

        Feature("upload.checksum_mismatch", () =>
        {
            var b = Bucketed("up-badsum");
            Fails(400, () => Put(new Obj { Bucket = b, Name = "o", Md5Hash = Md5([]) }));
            Fails(400, () => Put(new Obj { Bucket = b, Name = "o", Crc32c = "AAAAAA==" }));
            // Data damaged on the way, as in UploadObject_InvalidHash_* of the SDK's integration tests.
            using var client = new StorageClientBuilder { BaseUri = Host, UnauthenticatedAccess = true }.Build();
            client.Service.HttpClient.MessageHandler.AddExecuteInterceptor(new Damage());
#if V4
            // The SDK compares the hash of the stored object, and deletes it.
            var e = Throws<UploadValidationException>(() => client.UploadObject(b, "o", null, new MemoryStream(Small)));
            Eq((e.ClientSideHash, e.UploadedObject.Crc32c, e.AdditionalFailures), (Crc32c(Small), Crc32c("eata"u8.ToArray()), null));
            Throws<UploadValidationException>(() => client.UploadObject(b, "kept", null, new MemoryStream(Small), new() { UploadValidationMode = UploadValidationMode.ThrowOnly }));
            Eq(Read(b, "kept"), "eata"u8.ToArray());
#else
            Fails(400, () => client.UploadObject(b, "o", null, new MemoryStream(Small)));
#endif
            Eq(Exists(b, "o"), false);
            client.UploadObject(b, "o", null, new MemoryStream(Small), new() { UploadValidationMode = UploadValidationMode.None });
            Eq(Read(b, "o"), "eata"u8.ToArray());
        }, Note4("for data damaged on the way 4.x sends no checksum: it compares the hash of the stored object, and then deletes it"));

        Feature("upload.precondition_create", () =>
        {
            var b = Bucketed("up-create");
            Put(b, "o", null, new() { IfGenerationMatch = 0 });
            Fails(412, () => Put(b, "o", null, new() { IfGenerationMatch = 0 }));
        });

        Feature("upload.precondition_overwrite", () =>
        {
            var b = Bucketed("up-cas");
            var old = Put(b, "o").Generation;
            var now = Put(b, "o", null, new() { IfGenerationMatch = old, IfMetagenerationMatch = 1 }).Generation;
            Fails(412, () => Put(b, "o", null, new() { IfGenerationMatch = old }));
            Fails(412, () => Put(b, "o", null, new() { IfMetagenerationMatch = 9 }));
            // 304 as in UploadObjectIf*NotMatch_Matching of the SDK's integration tests.
            Fails(304, () => Put(b, "o", null, new() { IfGenerationNotMatch = now }));
            Fails(304, () => Put(b, "o", null, new() { IfMetagenerationNotMatch = 1 }));
            Put(b, "o", null, new() { IfGenerationNotMatch = old, IfMetagenerationNotMatch = 9 });
        });

        Feature("upload.gzip", () =>
        {
            var b = Bucketed("up-gzip");
            var raw = Gzip(Data);
            Put(new Obj { Bucket = b, Name = "o", ContentType = "text/plain", ContentEncoding = "gzip" }, raw);
            var o = Client.GetObject(b, "o");
            Eq((o.ContentEncoding, o.Size), ("gzip", raw.Length));
        }, note: "no compression option; compressed by the test");

        Feature("upload.overwrite", () =>
        {
            var b = Bucketed("up-over");
            var first = Put(b, "o", "1"u8.ToArray()).Generation;
            Check(Put(b, "o", "2"u8.ToArray()).Generation > first);
            Eq(Read(b, "o"), "2"u8.ToArray());
        });
    }

    /// <summary>A seekable stream that fails once <paramref name="limit"/> bytes were read.</summary>
    class BrokenStream(byte[] data, int limit) : MemoryStream(data)
    {
        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            Position >= limit ? throw new IOException("source broke") : base.ReadAsync(buffer, offset, (int)Math.Min(count, limit - Position), cancellationToken);
    }

    class Damage : IHttpExecuteInterceptor
    {
        public async Task InterceptAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != HttpMethod.Put) return;
            var content = request.Content;
            var bytes = await content.ReadAsByteArrayAsync(cancellationToken);
            bytes[0]++;
            request.Content = new ByteArrayContent(bytes);
            foreach (var (k, v) in content.Headers) request.Content.Headers.Add(k, v);
        }
    }
}

/// <summary>Records progress synchronously, unlike Progress&lt;T&gt;.</summary>
class Steps<T> : List<T>, IProgress<T>
{
    public void Report(T value) => Add(value);
}
