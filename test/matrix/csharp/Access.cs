// ACLs and IAM.
using Google.Apis.Util;

static class Access
{
    const string User = "user-a@b.c", Generated = "through the generated client.Service; StorageClient only sets whole ACL lists";

    public static void Register()
    {
        Feature("acl.bucket", () =>
        {
            var b = Bucketed("acl");
            var acl = Client.Service.BucketAccessControls;
            Eq(acl.Insert(new() { Entity = User, Role = "READER" }, b).Execute().Role, "READER");
            Eq((acl.Get(b, User).Execute().Role, acl.List(b).Execute().Items.Any(a => a.Entity == User)), ("READER", true));
            acl.Patch(new() { Role = "WRITER" }, b, User).Execute();
            Eq(acl.Get(b, User).Execute().Role, "WRITER");
            acl.Update(new() { Entity = User, Role = "OWNER" }, b, User).Execute();
            Eq(acl.Get(b, User).Execute().Role, "OWNER");
            acl.Delete(b, User).Execute();
            Fails(404, () => acl.Get(b, User).Execute());
            // The whole list through the hand-written layer.
            Client.PatchBucket(new() { Name = b, Acl = [new() { Entity = "allUsers", Role = "READER" }] });
            Check(Client.GetBucket(b, new() { Projection = Projection.Full }).Acl.Any(a => a.Entity == "allUsers"));
        }, note: Generated);

        Feature("acl.default_object", () =>
        {
            var b = Bucketed("acl-default");
            var acl = Client.Service.DefaultObjectAccessControls;
            Eq(acl.Insert(new() { Entity = User, Role = "READER" }, b).Execute().Role, "READER");
            Put(b, "o");
            Eq(Client.Service.ObjectAccessControls.Get(b, "o", User).Execute().Role, "READER");
            Check(acl.List(b).Execute().Items.Any(a => a.Entity == User));
            acl.Patch(new() { Role = "OWNER" }, b, User).Execute();
            Eq(acl.Get(b, User).Execute().Role, "OWNER");
            acl.Update(new() { Entity = User, Role = "READER" }, b, User).Execute();
            Eq(acl.Get(b, User).Execute().Role, "READER");
            acl.Delete(b, User).Execute();
            Fails(404, () => acl.Get(b, User).Execute());
            Client.PatchBucket(new() { Name = b }, new() { PredefinedDefaultObjectAcl = PredefinedObjectAcl.PublicRead });
            Put(b, "p");
            Check(Client.GetObject(b, "p", new() { Projection = Projection.Full }).Acl.Any(a => a.Entity == "allUsers"));
        }, note: Generated);

        Feature("acl.object", () =>
        {
            var b = Filled("acl-obj", "o");
            var acl = Client.Service.ObjectAccessControls;
            Eq(acl.Insert(new() { Entity = User, Role = "READER" }, b, "o").Execute().Role, "READER");
            Eq((acl.Get(b, "o", User).Execute().Role, acl.List(b, "o").Execute().Items.Any(a => a.Entity == User)), ("READER", true));
            acl.Patch(new() { Role = "OWNER" }, b, "o", User).Execute();
            Eq(acl.Get(b, "o", User).Execute().Role, "OWNER");
            acl.Update(new() { Entity = User, Role = "READER" }, b, "o", User).Execute();
            Eq(acl.Get(b, "o", User).Execute().Role, "READER");
            acl.Delete(b, "o", User).Execute();
            Fails(404, () => acl.Get(b, "o", User).Execute());
            bool Public(PredefinedObjectAcl set) => Client.PatchObject(new() { Bucket = b, Name = "o" }, new() { PredefinedAcl = set, Projection = Projection.Full }).Acl.Any(a => a.Entity == "allUsers");
            Eq((Public(PredefinedObjectAcl.PublicRead), Public(PredefinedObjectAcl.Private)), (true, false));
        }, note: Generated);

        Feature("acl.entities", () =>
        {
            var b = Bucketed("acl-kinds");
            var number = Client.GetBucket(b).ProjectNumber;
            string[] entities = ["user-u@b.c", "group-g@b.c", "domain-b.c", $"project-viewers-{number}", "allUsers", "allAuthenticatedUsers"];
            foreach (var e in entities) Client.Service.BucketAccessControls.Insert(new() { Entity = e, Role = "READER" }, b).Execute();
            var got = Client.Service.BucketAccessControls.List(b).Execute().Items.ToDictionary(a => a.Entity);
            foreach (var e in entities) Check(got.ContainsKey(e), e);
            Eq((got["user-u@b.c"].Email, got["group-g@b.c"].Email, got["domain-b.c"].Domain, got[entities[3]].ProjectTeam.Team), ("u@b.c", "g@b.c", "b.c", "viewers"));
        }, note: Generated);

        const string role = "roles/storage.objectViewer";
        Feature("iam.get_set", async () =>
        {
            var b = Bucketed("iam");
            var p = Client.GetBucketIamPolicy(b);
            p.Bindings.Add(new() { Role = role, Members = ["allUsers"] });
            Client.SetBucketIamPolicy(b, p);
            p = await Client.GetBucketIamPolicyAsync(b);
            Eq(p.Bindings.Single(x => x.Role == role).Members, new[] { "allUsers" });
            p.Bindings.Remove(p.Bindings.Single(x => x.Role == role));
            Eq((await Client.SetBucketIamPolicyAsync(b, p)).Bindings.Any(x => x.Role == role), false);
            Put(b, "o");
            Check(Client.Service.Objects.GetIamPolicy(b, "o").Execute().ETag != null);
        });

        Feature("iam.etag_conflict", () =>
        {
            var b = Bucketed("iam-etag");
            var p = Client.GetBucketIamPolicy(b);
            Client.SetBucketIamPolicy(b, Client.GetBucketIamPolicy(b));
            p.Bindings.Add(new() { Role = role, Members = ["allUsers"] });
            Fails(412, () => Client.SetBucketIamPolicy(b, p));
        });

        Feature("iam.conditions", () =>
        {
            var b = Bucketed("iam-cond");
            var options = new GetBucketIamPolicyOptions { RequestedPolicyVersion = 3 };
            var want = new Expr { Title = "t", Description = "d", Expression = "resource.name.startsWith(\"x\")" };
            var p = Client.GetBucketIamPolicy(b, options);
            p.Version = 3;
            p.Bindings.Add(new() { Role = role, Members = ["user:a@b.c"], Condition = want });
            Client.SetBucketIamPolicy(b, p);
            p = Client.GetBucketIamPolicy(b, options);
            Eq((p.Version, p.Bindings.Single(x => x.Condition != null).Condition), (3, want));
        });

        Feature("iam.test_permissions", async () =>
        {
            var b = Filled("iam-test", "o");
            string[] want = ["storage.objects.get", "storage.objects.list"];
            Eq(Client.TestBucketIamPermissions(b, want), want);
            Eq(await Client.TestBucketIamPermissionsAsync(b, want), want);
            Eq(Client.Service.Objects.TestIamPermissions(b, "o", new Repeatable<string>(want[..1])).Execute().Permissions, want[..1]);
        });
    }
}
