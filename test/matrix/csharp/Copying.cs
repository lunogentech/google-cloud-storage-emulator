// Copy, rewrite, compose, move.
using static Google.Apis.Storage.v1.Data.ComposeRequest;

static class Copying
{
    const string Generated = "through the generated client.Service, not wrapped by StorageClient";

    public static ComposeRequest Sources(string[] names, Obj destination = null) =>
        new() { SourceObjects = [.. names.Select(n => new SourceObjectsData { Name = n })], Destination = destination };

    public static void Register()
    {
        Feature("copy.same_bucket", async () =>
        {
            var b = Bucketed("cp");
            Put(new Obj { Bucket = b, Name = "o", ContentType = "a/b", Metadata = new Dictionary<string, string> { ["k"] = "v" } });
            Client.CopyObject(b, "o", b, "c");
            var c = Client.GetObject(b, "c");
            Eq((Read(b, "c"), c.Metadata["k"], c.ContentType), (Small, "v", "a/b"));
            Eq((await Client.CopyObjectAsync(b, "o", b, "d", new() { Projection = Projection.Full, DestinationPredefinedAcl = PredefinedObjectAcl.PublicRead })).Acl.Any(a => a.Entity == "allUsers"), true);
        });

        Feature("copy.cross_bucket", () =>
        {
            var (from, to) = (Filled("cp-from", "o"), Bucketed("cp-to"));
            Client.CopyObject(from, "o", to, "o");
            Eq(Read(to, "o"), Small);
        });

        Feature("copy.override_metadata", () =>
        {
            var b = Bucketed("cp-meta");
            Put(new Obj { Bucket = b, Name = "o", ContentType = "a/b", Metadata = new Dictionary<string, string> { ["old"] = "1" } });
            Client.CopyObject(b, "o", b, "c", new() { ExtraMetadata = new() { ContentType = "c/d", Metadata = new Dictionary<string, string> { ["new"] = "2" } } });
            var c = Client.GetObject(b, "c");
            Eq((c.ContentType, c.Metadata), ("c/d", new Dictionary<string, string> { ["new"] = "2" }));
        });

        Feature("copy.precondition", () =>
        {
            var b = Filled("cp-cond", "o", "c");
            var o = Client.GetObject(b, "o");
            void Copy(CopyObjectOptions options) => Client.CopyObject(b, "o", b, "c", options);
            Fails(412, () => Copy(new() { IfGenerationMatch = 0 }));
            Fails(412, () => Copy(new() { IfMetagenerationMatch = 9 }));
            Fails(412, () => Copy(new() { IfSourceGenerationMatch = 1 }));
            Fails(412, () => Copy(new() { IfSourceMetagenerationMatch = 9 }));
            Copy(new() { IfGenerationMatch = Client.GetObject(b, "c").Generation, IfMetagenerationMatch = 1, IfSourceGenerationMatch = o.Generation, IfSourceMetagenerationMatch = 1 });
            Copy(new() { IfGenerationNotMatch = 1, IfMetagenerationNotMatch = 9, IfSourceGenerationNotMatch = 1, IfSourceMetagenerationNotMatch = 9 });
        });

        Feature("copy.generation", () =>
        {
            var b = Bucketed("cp-gen", Versioned);
            var old = Put(b, "o", "old"u8.ToArray()).Generation;
            Put(b, "o", "new"u8.ToArray());
            Client.CopyObject(b, "o", b, "o", new() { SourceGeneration = old });
            Eq(Read(b, "o"), "old"u8.ToArray());
        });

        Feature("rewrite.multi_call", () =>
        {
            // Real rewrites only take several calls when location or storage class change.
            var (from, to) = (Bucketed("rewrite"), Bucketed("rewrite-eu", new() { Location = "EU", StorageClass = StorageClasses.Nearline }));
            Put(from, "o", Data);
            var request = Client.Service.Objects.Rewrite(new(), from, "o", to, "c").With(r => r.MaxBytesRewrittenPerCall = MB);
            var calls = 1;
            var res = request.Execute();
            for (; res.Done != true; calls++)
            {
                Eq((res.TotalBytesRewritten, res.ObjectSize, res.Resource), (calls * MB, Data.Length, null));
                request.RewriteToken = res.RewriteToken;
                res = request.Execute();
            }
            Eq((calls, res.TotalBytesRewritten, res.Resource.Name, Read(to, "c")), (4, Data.Length, "c", Data));
        }, note: Generated + "; CopyObject follows the tokens itself");

        Feature("compose.basic", () =>
        {
            var b = Bucketed("compose");
            Put(b, "1", "a"u8.ToArray());
            Put(b, "2", "b"u8.ToArray());
            Client.Service.Objects.Compose(Sources(["1", "2"], new() { ContentType = "a/b" }), b, "c").Execute();
            var c = Client.GetObject(b, "c");
            Eq((Read(b, "c"), c.ComponentCount, c.Md5Hash, c.ContentType), ("ab"u8.ToArray(), 2, null, "a/b"));
        }, note: Generated);

        Feature("compose.precondition", () =>
        {
            var b = Bucketed("compose-cond");
            var gen = Put(b, "o").Generation;
            void Compose(long? source, long? target)
            {
                var body = new ComposeRequest { SourceObjects = [new() { Name = "o", ObjectPreconditions = new() { IfGenerationMatch = source } }] };
                Client.Service.Objects.Compose(body, b, "c").With(r => r.IfGenerationMatch = target).Execute();
            }
            Compose(gen, 0);
            Fails(412, () => Compose(1, null));
            Fails(412, () => Compose(gen, 0));
        }, note: Generated);

        Feature("compose.delete_sources", () =>
        {
            var b = Filled("compose-del", "1", "2");
            Client.Service.Objects.Compose(Sources(["1", "2"]).With(r => r.DeleteSourceObjects = true), b, "c").Execute();
            Eq(Names(Client.ListObjects(b)), new[] { "c" });
        }, note: Generated);

        Feature("move.object", async () =>
        {
            var b = Filled("move", "o");
            var o = Client.GetObject(b, "o");
            Fails(412, () => Client.MoveObject(b, "o", "m", new() { IfSourceGenerationMatch = 1 }));
            Fails(412, () => Client.MoveObject(b, "o", "m", new() { IfSourceMetagenerationMatch = 9 }));
            Client.MoveObject(b, "o", "m", new() { IfGenerationMatch = 0, IfSourceGenerationMatch = o.Generation, IfSourceMetagenerationMatch = 1 });
            Eq((Names(Client.ListObjects(b)), Read(b, "m")), (new[] { "m" }, Small));
            var old = Put(b, "n");
            await FailsAsync(412, () => Client.MoveObjectAsync(b, "m", "n", new() { IfMetagenerationMatch = 9 }));
            await Client.MoveObjectAsync(b, "m", "n", new() { IfGenerationNotMatch = 1, IfMetagenerationNotMatch = 9, IfSourceGenerationNotMatch = 1, IfSourceMetagenerationNotMatch = 9 });
            Eq((Names(Client.ListObjects(b)), Client.GetObject(b, "n").Generation != old.Generation), (new[] { "n" }, true));
        });
    }
}
