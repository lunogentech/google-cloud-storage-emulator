// Versioning, soft delete, holds, retention, customer-supplied keys.
static class Protection
{
    static readonly EncryptionKey key = EncryptionKey.Create(Encoding.ASCII.GetBytes(new string('k', 32))), other = EncryptionKey.Generate();

    static string Encrypted(string bucket, byte[] data = null)
    {
        Put(Bucketed(bucket), "o", data, new() { EncryptionKey = key });
        return "csharp-" + bucket;
    }

    static void Hold(string bucket, Action<Obj, bool> set)
    {
        var o = Put(Bucketed(bucket), "o");
        set(o, true);
        Client.PatchObject(o);
        Fails(403, () => Client.DeleteObject(o));
        set(o, false);
        Client.PatchObject(o);
        Client.DeleteObject(o);
    }

    public static void Register()
    {
        Feature("version.lifecycle", () =>
        {
            var b = Bucketed("ver", Versioned);
            var gen = Put(b, "o").Generation;
            Client.DeleteObject(b, "o");
            Fails(404, () => Client.GetObject(b, "o"));
            Check(Client.GetObject(b, "o", new() { Generation = gen }).TimeDeletedDateTimeOffset != null);
            Eq(Read(b, "o", new() { Generation = gen }), Small);
            Client.DeleteObject(b, "o", new() { Generation = gen });
            Eq(Client.ListObjects(b, null, new() { Versions = true }).Count(), 0);
        });

        Feature("soft.restore", async () =>
        {
            var b = Bucketed("soft");
            var gen = Put(b, "o", null, new() { PredefinedAcl = PredefinedObjectAcl.PublicRead }).Generation.Value;
            Client.DeleteObject(b, "o");
            Check(Client.GetObject(b, "o", new() { Generation = gen, SoftDeletedOnly = true }).SoftDeleteTimeDateTimeOffset != null);
            Fails(412, () => Client.RestoreObject(b, "o", gen, new() { IfGenerationMatch = 9 }));
            var o = Client.RestoreObject(b, "o", gen, new() { CopySourceAcl = true, Projection = Projection.Full, IfGenerationMatch = 0 });
            Eq((o.Generation == gen, o.SoftDeleteTimeRaw, o.Acl.Any(a => a.Entity == "allUsers")), (false, null, true));
            Eq(Read(b, "o"), Small);
            Client.DeleteObject(b, "o");
            await Client.RestoreObjectAsync(b, "o", o.Generation.Value);
            Eq(Read(b, "o"), Small);
            // Many at once, only in the generated service.
            Put(b, "p");
            foreach (var n in new[] { "o", "p" }) Client.DeleteObject(b, n);
            Resources.Finish(b, Client.Service.Objects.BulkRestore(new() { MatchGlobs = ["*"] }, b).Execute());
            Eq(Names(Client.ListObjects(b)), new[] { "o", "p" });
        });

        Feature("hold.temporary", () => Hold("hold-t", (o, on) => o.TemporaryHold = on));
        Feature("hold.event_based", () => Hold("hold-e", (o, on) => o.EventBasedHold = on));

        Feature("retention.object", () =>
        {
            var b = Bucketed("retention", null, new() { ObjectRetentionEnabled = true });
            var until = DateTimeOffset.UtcNow.AddHours(1);
            Obj Retain(string name, string mode, DateTimeOffset time) => new() { Bucket = b, Name = name, Retention = new() { Mode = mode, RetainUntilTimeDateTimeOffset = time } };
            Put(Retain("o", "Unlocked", until));
            var o = Client.GetObject(b, "o");
            Eq(o.Retention.Mode, "Unlocked");
            Check(o.RetentionExpirationTimeDateTimeOffset != null);
            Fails(403, () => Client.DeleteObject(b, "o"));
            Fails(403, () => Client.PatchObject(Retain("o", "Unlocked", until.AddMinutes(-30))));
            Client.PatchObject(Retain("o", "Unlocked", until.AddMinutes(-30)), new() { OverrideUnlockedRetention = true });
            o = Client.GetObject(b, "o");
            o.Retention = null;
            Eq(Client.UpdateObject(o, new() { OverrideUnlockedRetention = true }).Retention, null);
            Client.DeleteObject(b, "o");
            Put(b, "p");
            Client.PatchObject(Retain("p", "Locked", until));
            Fails(403, () => Client.PatchObject(Retain("p", "Locked", until.AddMinutes(-30)), new() { OverrideUnlockedRetention = true }));
        });

        Feature("csek.roundtrip", () =>
        {
            var b = Encrypted("csek");
            Eq(Read(b, "o", new() { EncryptionKey = key }), Small);
            var o = Client.GetObject(b, "o", new() { EncryptionKey = key });
            Eq((o.CustomerEncryption.KeySha256, o.CustomerEncryption.EncryptionAlgorithm, o.Crc32c), (key.Base64Hash, "AES256", Crc32c(Small)));
            Client.PatchObject(new() { Bucket = b, Name = "o", ContentType = "a/b" }, new() { EncryptionKey = key });
            // A key set on the client applies to every call; EncryptionKey.None switches it off.
            using var client = new StorageClientBuilder { BaseUri = Host, UnauthenticatedAccess = true, EncryptionKey = key }.Build();
            Check(client.EncryptionKey.Equals(key) && !client.EncryptionKey.Equals(other) && key.Base64Key != null);
            Eq(Read(b, "o", null, client), Small);
            client.UploadObject(b, "plain", null, new MemoryStream(Small), new() { EncryptionKey = EncryptionKey.None });
            Eq(Read(b, "plain"), Small);
        });

        Feature("csek.wrong_key", () =>
        {
            var b = Encrypted("csek-wrong");
            Fails(400, () => Read(b, "o"));
            Fails(400, () => Read(b, "o", new() { EncryptionKey = other }));
        });

        Feature("csek.rotate", () =>
        {
            var b = Encrypted("csek-rotate");
            Client.CopyObject(b, "o", b, "o", new() { SourceEncryptionKey = key, EncryptionKey = other });
            Eq(Read(b, "o", new() { EncryptionKey = other }), Small);
            Fails(400, () => Read(b, "o", new() { EncryptionKey = key }));
        });

        Feature("csek.resumable", () =>
        {
            var b = Bucketed("csek-res");
            Put(b, "o", Data, new() { EncryptionKey = key, ChunkSize = UploadObjectOptions.MinimumChunkSize });
            Eq(Read(b, "o", new() { EncryptionKey = key, Range = new RangeHeaderValue(5, 9) }), Data[5..10]);
            Fails(400, () => Read(b, "o"));
        });

        Feature("csek.compose_copy", () =>
        {
            var b = Encrypted("csek-compose");
            Client.CopyObject(b, "o", b, "plain", new() { SourceEncryptionKey = key });
            Eq(Read(b, "plain"), Small);
            var compose = Client.Service.Objects.Compose(Copying.Sources(["o", "o"]), b, "c");
            compose.ModifyRequest += key.ModifyRequest;
            compose.Execute();
            Eq(Read(b, "c", new() { EncryptionKey = key }), Encoding.ASCII.GetBytes("datadata"));
        });
    }
}
