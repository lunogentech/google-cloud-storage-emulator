static class Buckets
{
    public static void Register()
    {
        Feature("bucket.create", async () =>
        {
            var b = Client.CreateBucket(Project, "csharp-create");
            Eq((b.Name, b.Location, b.StorageClass, b.Metageneration), ("csharp-create", "US", "STANDARD", 1));
            Eq((await Client.CreateBucketAsync(Project, "csharp-create-async")).Name, "csharp-create-async");
            Eq((await Client.CreateBucketAsync(Project, new Bucket { Name = "csharp-create-body" }, new() { Projection = Projection.NoAcl })).Acl, null);
        });

        Feature("bucket.create_options", () =>
        {
            NewBucket("options", new() { Location = "EU", StorageClass = StorageClasses.Nearline, Labels = new Dictionary<string, string> { ["a"] = "b" } });
            var b = Client.GetBucket("csharp-options");
            Eq((b.Location, b.LocationType, b.StorageClass, b.Labels["a"], b.Labels.Count), ("EU", "multi-region", "NEARLINE", "b", 1));
            foreach (var c in new[] { StorageClasses.Standard, StorageClasses.Coldline, StorageClasses.Archive, StorageClasses.DurableReducedAvailability })
                Eq(NewBucket("options-" + c.ToLowerInvariant(), new() { StorageClass = c }).StorageClass, c);
        });

        Feature("bucket.create_duplicate", () =>
        {
            NewBucket("dup");
            Fails(409, () => NewBucket("dup"));
        });

        Feature("bucket.create_predefined_acl", () =>
        {
            var b = NewBucket("predef", null, new() { PredefinedAcl = PredefinedBucketAcl.PublicRead, PredefinedDefaultObjectAcl = PredefinedObjectAcl.AuthenticatedRead, Projection = Projection.Full });
            Check(b.Acl.Any(a => a is { Entity: "allUsers", Role: "READER" }));
            Check(b.DefaultObjectAcl.Any(a => a is { Entity: "allAuthenticatedUsers", Role: "READER" }));
            foreach (var (acl, entity, role) in new[]
            {
                (PredefinedBucketAcl.PublicReadWrite, "allUsers", "WRITER"), (PredefinedBucketAcl.AuthenticatedRead, "allAuthenticatedUsers", "READER"),
                (PredefinedBucketAcl.ProjectPrivate, "project-viewers-", "READER"), (PredefinedBucketAcl.Private, "project-owners-", "OWNER"),
            })
            {
                Client.PatchBucket(new() { Name = b.Name }, new() { PredefinedAcl = acl });
                var got = Client.GetBucket(b.Name, new() { Projection = Projection.Full }).Acl;
                Check(got.Any(a => a.Entity.StartsWith(entity) && a.Role == role), acl + " grants " + entity);
                Eq(got.Any(a => a.Entity == "allUsers"), entity == "allUsers");
            }
        });

        Feature("bucket.get", async () =>
        {
            NewBucket("get");
            var b = Client.GetBucket("csharp-get");
            Check(b.Id != null && b.ETag != null && b.ProjectNumber > 0 && b.SelfLink != null && b.UpdatedDateTimeOffset != null);
            Check((DateTimeOffset.UtcNow - b.TimeCreatedDateTimeOffset.Value).Duration() < TimeSpan.FromMinutes(1));
            Eq(b.Acl, null);
            var full = await Client.GetBucketAsync("csharp-get", new() { Projection = Projection.Full, IfMetagenerationMatch = 1 });
            Check(full.Acl.Count > 0 && full.DefaultObjectAcl.Count > 0 && full.Owner.Entity != null);
            Fails(304, () => Client.GetBucket("csharp-get", new() { IfMetagenerationNotMatch = 1 }));
            Fails(412, () => Client.GetBucket("csharp-get", new() { IfMetagenerationMatch = 9 }));
        });

        Feature("bucket.missing", async () =>
        {
            Fails(404, () => Client.GetBucket("csharp-missing"));
            await FailsAsync(404, () => Client.GetBucketAsync("csharp-missing"));
        });

        Feature("bucket.list", async () =>
        {
            NewBucket("list-a");
            NewBucket("list-b", new() { Labels = new Dictionary<string, string> { ["a"] = "b" } });
            string[] want = ["csharp-list-a", "csharp-list-b"];
            Eq(Names(Client.ListBuckets(Project, new() { Prefix = "csharp-list-", ReturnPartialSuccess = true, Projection = Projection.Full })), want);
            Eq(Names(await Client.ListBucketsAsync(Project, new() { Prefix = "csharp-list-", Fields = "items(name),nextPageToken" }).ToListAsync()), want);
            Check(Names(Client.ListBuckets(Project)).Contains(want[0]));
            Eq(Names(Client.ListBuckets("csharp-empty-project")), Array.Empty<string>());
        });

        Feature("bucket.list_paged", async () =>
        {
            foreach (var n in "abc") NewBucket("page-" + n);
            var options = new ListBucketsOptions { Prefix = "csharp-page-", PageSize = 1 };
            string[][] want = [["csharp-page-a"], ["csharp-page-b"], ["csharp-page-c"]];
            Eq(Client.ListBuckets(Project, options).AsRawResponses().Where(p => p.Items != null).Select(p => Names(p.Items)), want);
            Eq((await Client.ListBucketsAsync(Project, options).AsRawResponses().ToListAsync()).Where(p => p.Items != null).Select(p => Names(p.Items)), want);
            var first = Client.ListBuckets(Project, options).ReadPage(2);
            Eq(Names(first), new[] { "csharp-page-a", "csharp-page-b" });
            Eq(Names(Client.ListBuckets(Project, new() { Prefix = "csharp-page-", PageToken = first.NextPageToken })), want[2]);
        });

        Feature("bucket.update_labels", async () =>
        {
            var b = Bucketed("labels", new() { Labels = new Dictionary<string, string> { ["keep"] = "1", ["drop"] = "1", ["change"] = "1" } });
            object Labels() => Client.GetBucket(b).Labels;
            Eq(Client.SetBucketLabel(b, "new", "2"), null);
            Eq(await Client.SetBucketLabelAsync(b, "change", "2"), "1");
            Eq(Client.RemoveBucketLabel(b, "drop"), "1");
            Eq(Labels(), new SortedDictionary<string, string> { ["keep"] = "1", ["new"] = "2", ["change"] = "2" });
            await Client.RemoveBucketLabelAsync(b, "new");
            Eq(Client.ModifyBucketLabels(b, new Dictionary<string, string> { ["change"] = null, ["more"] = "3" })["change"], "2");
            await Client.ModifyBucketLabelsAsync(b, new Dictionary<string, string> { ["async"] = "4" }, new() { Retries = 1, IfMetagenerationMatch = Client.GetBucket(b).Metageneration });
            Eq(Labels(), new SortedDictionary<string, string> { ["async"] = "4", ["keep"] = "1", ["more"] = "3" });
            Eq(Client.ClearBucketLabels(b).Count, 3);
            Eq(Labels(), null);
            Eq((await Client.ClearBucketLabelsAsync(b)).Count, 0);
        });

        Feature("bucket.precondition", async () =>
        {
            var b = NewBucket("precond");
            var patch = new Bucket { Name = b.Name, Labels = new Dictionary<string, string> { ["a"] = "b" } };
            Fails(412, () => Client.PatchBucket(patch, new() { IfMetagenerationMatch = 99 }));
            Eq((await Client.PatchBucketAsync(patch, new() { IfMetagenerationMatch = 1 })).Metageneration, 2);
            Client.PatchBucket(patch, new() { IfMetagenerationNotMatch = 1 });
            // Given any options, UpdateBucket sends the metageneration of the resource unless told otherwise.
            Fails(412, () => Client.UpdateBucket(b, new()));
            await FailsAsync(412, () => Client.UpdateBucketAsync(b, new() { IfMetagenerationMatch = 1 }));
            Client.UpdateBucket(b, new() { ForceNoPreconditions = true });
            Fails(412, () => Client.DeleteBucket(b.Name, new() { IfMetagenerationMatch = 99 }));
        });

        Feature("bucket.delete", async () =>
        {
            var b = Client.GetBucket(Filled("delete", "o"));
            Fails(409, () => Client.DeleteBucket(b));
            Client.DeleteBucket(b, new() { DeleteObjects = true, IfMetagenerationMatch = 1 });
            Fails(404, () => Client.GetBucket(b.Name));
            var c = NewBucket("delete-async");
            await Client.DeleteBucketAsync(c.Name);
            await FailsAsync(404, () => Client.DeleteBucketAsync(c));
        });

        Feature("bucket.soft_deleted", async () =>
        {
            var b = NewBucket("softdel");
            Client.DeleteBucket(b);
            var listed = Client.ListBuckets(Project, new() { Prefix = b.Name, SoftDeletedOnly = true }).ToList();
            Eq(Names(listed), new[] { b.Name });
            var got = Client.GetBucket(b.Name, new() { Generation = b.Generation, SoftDeleted = true });
            Check(got.SoftDeleteTimeDateTimeOffset != null && got.HardDeleteTimeDateTimeOffset > got.SoftDeleteTimeDateTimeOffset);
            Eq(Client.RestoreBucket(b.Name, b.Generation.Value, new() { Projection = Projection.Full }).Generation, b.Generation);
            Eq(Client.GetBucket(b.Name).SoftDeleteTimeRaw, null);
            Client.DeleteBucket(b.Name);
            Eq((await Client.RestoreBucketAsync(b.Name, b.Generation.Value)).Name, b.Name);
        });

        Feature("bucket.user_project", () =>
        {
            const string payer = "payer-project";
            var b = Bucketed("userproject", new() { Billing = new() { RequesterPays = true } });
            Eq(Client.GetBucket(b, new() { UserProject = payer }).Billing.RequesterPays, true);
            Put(b, "o", null, new() { UserProject = payer });
            Eq(Read(b, "o", new() { UserProject = payer }), Small);
            Eq(Client.GetObject(b, "o", new() { UserProject = payer }).Size, 4);
            Eq(Names(Client.ListObjects(b, null, new() { UserProject = payer })), new[] { "o" });
            Client.DeleteObject(b, "o", new() { UserProject = payer });
            Client.PatchBucket(new() { Name = b, Billing = new() { RequesterPays = false } }, new() { UserProject = payer });
            Eq(Client.GetBucket(b).Billing.RequesterPays, false);
        });
    }
}
