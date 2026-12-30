// Object metadata and listing.
static class Objects
{
    public static void Register()
    {
        Feature("object.get", async () =>
        {
            var b = Bucketed("obj-get");
            Put(b, "o");
            var o = Client.GetObject(b, "o");
            Eq((o.Id, o.Metageneration, o.Size, o.StorageClass), ($"{b}/o/{o.Generation}", 1, 4, "STANDARD"));
            Check(o.ETag != null && o.TimeCreatedDateTimeOffset != null && o.UpdatedDateTimeOffset != null && o.SelfLink != null);
            Check(o.MediaLink.Contains($"generation={o.Generation}"));
            Eq((o.Acl, o.Owner), (null, null));
            var full = await Client.GetObjectAsync(b, "o", new() { Projection = Projection.Full, Generation = o.Generation });
            Check(full.Owner.Entity != null && full.Acl.Count > 0);
        });

        Feature("object.exists", () =>
        {
            var b = Filled("obj-exists", "o");
            Eq(Client.GetObject(b, "o").Name, "o");
            Fails(404, () => Client.GetObject(b, "p"));
        }, note: "no exists call; GetObject raises 404");

        Feature("object.update", async () =>
        {
            var b = Filled("obj-update", "o");
            Client.PatchObject(new() { Bucket = b, Name = "o", ContentType = "x/y", CacheControl = "no-store", Metadata = new Dictionary<string, string> { ["k"] = "v" } });
            var o = Client.GetObject(b, "o");
            Eq((o.ContentType, o.CacheControl, o.Metadata["k"], o.Metageneration), ("x/y", "no-store", "v", 2));
            o.ContentLanguage = "hu";
            o = Client.UpdateObject(o, new() { Projection = Projection.Full, PredefinedAcl = PredefinedObjectAcl.PublicRead });
            Eq((o.ContentLanguage, o.CacheControl, o.Metageneration, o.Acl.Any(a => a.Entity == "allUsers")), ("hu", "no-store", 3, true));
            o.CacheControl = null;
            Eq((await Client.UpdateObjectAsync(o)).CacheControl, null);
            Eq((await Client.PatchObjectAsync(new() { Bucket = b, Name = "o", ContentType = "z/z" }, new() { Generation = o.Generation })).ContentType, "z/z");
        });

        Feature("object.metadata_remove", () =>
        {
            var b = Bucketed("obj-unset");
            var o = Put(new Obj { Bucket = b, Name = "o", Metadata = new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" } });
            Client.PatchObject(new() { Bucket = b, Name = "o", Metadata = new Dictionary<string, string> { ["a"] = null } });
            o = Client.GetObject(b, "o");
            Eq(o.Metadata, new Dictionary<string, string> { ["b"] = "2", ["c"] = "3" });
            o.Metadata = null;
            Client.UpdateObject(o);
            Eq(Client.GetObject(b, "o").Metadata, null);
        });

        Feature("object.precondition", () =>
        {
            var o = Put(Bucketed("obj-cond"), "o");
            Fails(412, () => Client.PatchObject(o, new() { IfMetagenerationMatch = 9 }));
            Fails(412, () => Client.PatchObject(o, new() { IfGenerationMatch = 9 }));
            var changed = Client.PatchObject(o, new() { IfMetagenerationMatch = 1, IfGenerationMatch = o.Generation });
            Client.PatchObject(o, new() { IfMetagenerationNotMatch = 1, IfGenerationNotMatch = 9 });
            // Given any options, UpdateObject sends the generations of the resource unless told otherwise.
            Fails(412, () => Client.UpdateObject(o, new()));
            Client.UpdateObject(o, new() { ForceNoPreconditions = true });
            Fails(304, () => Client.GetObject(o.Bucket, "o", new() { IfGenerationNotMatch = o.Generation }));
            Fails(412, () => Client.GetObject(o.Bucket, "o", new() { IfMetagenerationMatch = changed.Metageneration }));
        });

        Feature("object.storage_class", () =>
        {
            var b = Filled("obj-class", "o");
            Client.CopyObject(b, "o", b, "o", new() { ExtraMetadata = new() { StorageClass = StorageClasses.Nearline } });
            Eq((Client.GetObject(b, "o").StorageClass, Read(b, "o")), ("NEARLINE", Small));
        });

        Feature("object.custom_time", () =>
        {
            var b = Filled("obj-time", "o");
            var when = new DateTimeOffset(2024, 1, 2, 0, 0, 0, TimeSpan.Zero);
            Obj Time(DateTimeOffset t) => new() { Bucket = b, Name = "o", CustomTimeDateTimeOffset = t };
            Client.PatchObject(Time(when));
            Eq(Client.GetObject(b, "o").CustomTimeDateTimeOffset, when);
            Fails(400, () => Client.PatchObject(Time(when.AddDays(-1))));
        });

        Feature("object.contexts", async () =>
        {
            var b = Bucketed("obj-ctx");
            string Values() => string.Join(",", (Client.GetObject(b, "o").Contexts?.Custom ?? new Dictionary<string, ObjectCustomContextPayload>()).OrderBy(c => c.Key).Select(c => $"{c.Key}={c.Value.Value}"));
            Put(new Obj { Bucket = b, Name = "o", Contexts = Contexts(("dept", "hr"), ("tier", "1")) });
            Eq(Values(), "dept=hr,tier=1");
            var dept = Client.GetObject(b, "o").Contexts.Custom["dept"];
            var full = Folders.Control.ViewObjectFullContext($"projects/_/buckets/{b}/objects/o", "dept");
            Eq((await Folders.Control.ViewObjectFullContextAsync($"projects/_/buckets/{b}/objects/o", "tier")).Value, "1");
            Eq((full.Type.ToString(), full.Key, full.Value, full.CreateTime != null), ("Custom", "dept", "hr", true));
            Check(dept.CreateTimeDateTimeOffset != null && dept.UpdateTimeDateTimeOffset != null);
            Client.PatchObject(new() { Bucket = b, Name = "o", Contexts = Contexts(("dept", "it"), ("tier", null)) });
            Eq(Values(), "dept=it");
            // PatchObjectTest.ClearAllObjectContexts of the SDK's integration tests.
            Client.PatchObject(new() { Bucket = b, Name = "o", Contexts = Contexts() });
            Eq(Values(), "");
            Eq(Client.GetObject(b, "o").Contexts, null);
        });

        Feature("object.delete", async () =>
        {
            var b = Filled("obj-del", "a", "b", "c", "d");
            Client.DeleteObject(b, "a");
            Client.DeleteObject(Client.GetObject(b, "b"));
            await Client.DeleteObjectAsync(b, "c");
            await Client.DeleteObjectAsync(Client.GetObject(b, "d"));
            Eq(Names(Client.ListObjects(b)), Array.Empty<string>());
            Fails(404, () => Client.DeleteObject(b, "a"));
        });

        Feature("object.delete_precondition", () =>
        {
            var o = Put(Bucketed("obj-delcond"), "o");
            Fails(412, () => Client.DeleteObject(o, new() { IfGenerationMatch = 1 }));
            Fails(412, () => Client.DeleteObject(o, new() { IfMetagenerationMatch = 9 }));
            Client.DeleteObject(o, new() { IfGenerationMatch = o.Generation, IfMetagenerationMatch = 1 });
            o = Put(o.Bucket, "o");
            Client.DeleteObject(o, new() { IfGenerationNotMatch = 1, IfMetagenerationNotMatch = 9 });
        });

        Listing();
    }

    static Obj.ContextsData Contexts(params (string Key, string Value)[] entries) =>
        new() { Custom = entries.ToDictionary(e => e.Key, e => e.Value == null ? null : new ObjectCustomContextPayload { Value = e.Value }) };

    static (string[] Items, string[] Prefixes) List(string bucket, ListObjectsOptions options)
    {
        var pages = Client.ListObjects(bucket, null, options).AsRawResponses().ToList();
        return ([.. pages.SelectMany(p => Names(p.Items ?? []))], [.. pages.SelectMany(p => p.Prefixes ?? [])]);
    }

    static void Listing()
    {
        Feature("list.all", async () =>
        {
            var b = Filled("ls", "b", "a/2", "a/1", "A");
            string[] want = ["A", "a/1", "a/2", "b"];
            Eq(Names(Client.ListObjects(b)), want);
            Eq(Names(await Client.ListObjectsAsync(b, options: new() { Projection = Projection.Full }).ToListAsync()), want);
        });

        Feature("list.prefix", () => Eq(Names(Client.ListObjects(Filled("ls-prefix", "a/1", "a/2", "b"), "a/")), new[] { "a/1", "a/2" }));

        Feature("list.delimiter", () =>
            Eq(List(Filled("ls-delim", "a/1", "a/2", "b", "c/d/e"), new() { Delimiter = "/" }), (new[] { "b" }, new[] { "a/", "c/" })));

        Feature("list.trailing_delimiter", () =>
            Eq(List(Filled("ls-trail", "dir/", "dir/x", "z"), new() { Delimiter = "/", IncludeTrailingDelimiter = true }), (new[] { "dir/", "z" }, new[] { "dir/" })));

        Feature("list.paged", async () =>
        {
            var b = Filled("ls-page", "a", "b", "c", "d", "e");
            Eq(Client.ListObjects(b, null, new() { PageSize = 2 }).AsRawResponses().Select(p => Names(p.Items)), new[] { ["a", "b"], ["c", "d"], new[] { "e" } });
            var page = await Client.ListObjectsAsync(b).ReadPageAsync(2);
            Eq(Names(page), new[] { "a", "b" });
            Eq(Names(Client.ListObjects(b, null, new() { PageToken = page.NextPageToken })), new[] { "c", "d", "e" });
        });

        Feature("list.offsets", () =>
            Eq(Names(Client.ListObjects(Filled("ls-off", "a", "b", "c", "d", "e"), null, new() { StartOffset = "b", EndOffset = "d" })), new[] { "b", "c" }));

        Feature("list.glob", () =>
            Eq(Names(Client.ListObjects(Filled("ls-glob", "a.txt", "d/b.txt", "d/c.jpg"), null, new() { MatchGlob = "**/*.txt" })), new[] { "a.txt", "d/b.txt" }));

        Feature("list.versions", () =>
        {
            var b = Bucketed("ls-ver", Versioned);
            Put(b, "o");
            Put(b, "o");
            var got = Client.ListObjects(b, null, new() { Versions = true }).ToList();
            Eq((Names(got), got[0].TimeDeletedRaw != null, got[1].TimeDeletedRaw), (new[] { "o", "o" }, true, null));
        });

        Feature("list.soft_deleted", () =>
        {
            var b = Filled("ls-soft", "o");
            Client.DeleteObject(b, "o");
            var o = Client.ListObjects(b, null, new() { SoftDeletedOnly = true }).Single();
            Check(o.Name == "o" && o.SoftDeleteTimeDateTimeOffset != null && o.HardDeleteTimeDateTimeOffset > o.SoftDeleteTimeDateTimeOffset);
        });

        Feature("list.fields", () =>
        {
            var o = Client.ListObjects(Filled("ls-fields", "o"), null, new() { Fields = "items(name,size),nextPageToken" }).Single();
            Eq((o.Name, o.Size, o.Md5Hash, o.Generation), ("o", 4, null, null));
        });

        Feature("list.folders_as_prefixes", () =>
        {
            var b = Bucketed("ls-folders", Hierarchical);
            Folders.Control.CreateFolder($"projects/_/buckets/{b}", new(), "empty/");
            Eq(List(b, new() { Delimiter = "/", IncludeFoldersAsPrefixes = true }), (Array.Empty<string>(), new[] { "empty/" }));
        });

        Feature("list.context_filter", () =>
        {
            var b = Filled("ls-ctx", "b");
            Put(new Obj { Bucket = b, Name = "a", Contexts = Contexts(("k", "v")) });
            Put(new Obj { Bucket = b, Name = "c", Contexts = Contexts(("k", "w")) });
            Eq(Names(Client.ListObjects(b, null, new() { Filter = "contexts.\"k\"=\"v\"" })), new[] { "a" });
        });
    }
}
