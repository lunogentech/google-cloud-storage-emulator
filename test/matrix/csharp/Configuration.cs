static class Configuration
{
    public static void Register()
    {
        Feature("config.versioning", () =>
        {
            var b = Bucketed("versioning", Versioned);
            Eq(Client.GetBucket(b).Versioning.Enabled, true);
            Eq(Change(b, new() { Versioning = new() { Enabled = false } }).Versioning.Enabled, false);
        });

        Feature("config.lifecycle", () =>
        {
            const string day = "2024-01-02";
            Bucket.LifecycleData.RuleData Rule(string type, Bucket.LifecycleData.RuleData.ConditionData condition, string storageClass = null) =>
                new() { Action = new() { Type = type, StorageClass = storageClass }, Condition = condition };
            var rules = new[]
            {
                Rule("Delete", new()
                {
                    Age = 3, CreatedBefore = day, IsLive = false, NumNewerVersions = 2, MatchesPrefix = ["p/"], MatchesSuffix = [".s"], MatchesStorageClass = ["NEARLINE"],
                    DaysSinceCustomTime = 4, CustomTimeBefore = day, DaysSinceNoncurrentTime = 5, NoncurrentTimeBefore = day,
#if !V4
                    SizeAboveBytes = 6, SizeBelowBytes = 7,
#endif
                }),
                Rule("SetStorageClass", new() { Age = 1 }, StorageClasses.Coldline),
                Rule("AbortIncompleteMultipartUpload", new() { Age = 1 }),
            };
            var b = Bucketed("lifecycle");
            Eq(Change(b, new() { Lifecycle = new() { Rule = rules } }).Lifecycle.Rule, rules);
            Eq(Change(b, new() { Lifecycle = new() { Rule = [] } }).Lifecycle?.Rule?.Count ?? 0, 0);
        }, Note4("without the conditions SizeAboveBytes and SizeBelowBytes, which 4.x does not have"));

        Feature("config.cors", () =>
        {
            Bucket.CorsData[] cors = [new() { Origin = ["https://a.test"], Method = ["GET", "PUT"], ResponseHeader = ["X-A"], MaxAgeSeconds = 60 }];
            var b = Bucketed("cors", new() { Cors = cors });
            Eq(Client.GetBucket(b).Cors, cors);
            Eq(Change(b, new() { Cors = [] }).Cors?.Count ?? 0, 0);
        });

        Feature("config.website", () =>
        {
            var b = Bucketed("website");
            var got = Change(b, new() { Website = new() { MainPageSuffix = "index.html", NotFoundPage = "404.html" } }).Website;
            Eq((got.MainPageSuffix, got.NotFoundPage), ("index.html", "404.html"));
            Eq(Replace(b, x => x.Website = null).Website, null);
        });

        Feature("config.logging", () =>
        {
            var b = Bucketed("logging");
            var got = Change(b, new() { Logging = new() { LogBucket = "csharp-logs", LogObjectPrefix = "pre" } }).Logging;
            Eq((got.LogBucket, got.LogObjectPrefix), ("csharp-logs", "pre"));
            Eq(Replace(b, x => x.Logging = null).Logging, null);
        });

        Feature("config.default_storage_class", () =>
        {
            var b = Bucketed("defclass");
            Eq(Change(b, new() { StorageClass = StorageClasses.Coldline }).StorageClass, "COLDLINE");
            Eq(Put(b, "o").StorageClass, "COLDLINE");
        });

        Feature("config.default_event_hold", () =>
        {
            var b = Bucketed("defhold", new() { DefaultEventBasedHold = true });
            Eq(Client.GetBucket(b).DefaultEventBasedHold, true);
            Eq(Put(b, "o").EventBasedHold, true);
        });

        Feature("config.default_kms", () =>
        {
            var b = Bucketed("defkms", new() { Encryption = new() { DefaultKmsKeyName = Kms } });
            Eq(Client.GetBucket(b).Encryption.DefaultKmsKeyName, Kms);
            Check(Put(b, "o").KmsKeyName.StartsWith(Kms));
        });

        Feature("config.encryption_enforcement", () =>
        {
            var e = Change(Bucketed("enforce"), new()
            {
                Encryption = new()
                {
                    GoogleManagedEncryptionEnforcementConfig = new() { RestrictionMode = "NotRestricted" },
                    CustomerManagedEncryptionEnforcementConfig = new() { RestrictionMode = "NotRestricted" },
                    CustomerSuppliedEncryptionEnforcementConfig = new() { RestrictionMode = "FullyRestricted" },
                },
            }).Encryption;
            Eq((e.GoogleManagedEncryptionEnforcementConfig.RestrictionMode, e.CustomerManagedEncryptionEnforcementConfig.RestrictionMode, e.CustomerSuppliedEncryptionEnforcementConfig.RestrictionMode),
                ("NotRestricted", "NotRestricted", "FullyRestricted"));
            Check(e.CustomerSuppliedEncryptionEnforcementConfig.EffectiveTimeDateTimeOffset != null);
        });

        Feature("config.retention_policy", () =>
        {
            var b = Bucketed("retpol", new() { RetentionPolicy = new() { RetentionPeriod = 3600 } });
            var p = Client.GetBucket(b).RetentionPolicy;
            Eq((p.RetentionPeriod, p.IsLocked ?? false), (3600, false));
            Check(p.EffectiveTimeDateTimeOffset != null);
            Check(Put(b, "o").RetentionExpirationTimeDateTimeOffset > DateTimeOffset.UtcNow);
            Fails(403, () => Client.DeleteObject(b, "o"));
            Eq(Replace(b, x => x.RetentionPolicy = null).RetentionPolicy, null);
            Client.DeleteObject(b, "o");
        });

        Feature("config.retention_lock", async () =>
        {
            var b = NewBucket("retlock", new() { RetentionPolicy = new() { RetentionPeriod = 10 } });
            Fails(412, () => Client.LockBucketRetentionPolicy(b.Name, 99));
            Client.LockBucketRetentionPolicy(b.Name, b.Metageneration.Value);
            Eq(Client.GetBucket(b.Name).RetentionPolicy.IsLocked, true);
            Fails(403, () => Client.PatchBucket(new() { Name = b.Name, RetentionPolicy = new() { RetentionPeriod = 5 } }));
            var c = NewBucket("retlock-async", new() { RetentionPolicy = new() { RetentionPeriod = 10 } });
            await Client.LockBucketRetentionPolicyAsync(c.Name, c.Metageneration.Value);
            Eq((await Client.GetBucketAsync(c.Name)).RetentionPolicy.IsLocked, true);
        });

        Feature("config.object_retention", () =>
            Eq(Client.GetBucket(Bucketed("objret", null, new() { ObjectRetentionEnabled = true })).ObjectRetention.Mode, "Enabled"));

        Feature("config.uniform_access", () =>
        {
            var b = Filled("ubla", "o");
            var c = Change(b, new() { IamConfiguration = new() { UniformBucketLevelAccess = new() { Enabled = true } } }).IamConfiguration;
            Eq((c.UniformBucketLevelAccess.Enabled, c.BucketPolicyOnly.Enabled), (true, true));
            // The bounds of UniformBucketLevelAccessTest in the SDK's integration tests.
            Check((c.UniformBucketLevelAccess.LockedTimeDateTimeOffset.Value - DateTimeOffset.UtcNow.AddDays(90)).Duration() < TimeSpan.FromMinutes(10));
            Fails(400, () => Client.Service.BucketAccessControls.List(b).Execute());
            Fails(400, () => Client.Service.ObjectAccessControls.List(b, "o").Execute());
        });

        Feature("config.public_access_prevention", () =>
        {
            var b = Bucketed("pap");
            foreach (var mode in new[] { "enforced", "inherited" })
                Eq(Change(b, new() { IamConfiguration = new() { PublicAccessPrevention = mode } }).IamConfiguration.PublicAccessPrevention, mode);
        });

        Feature("config.autoclass", () =>
        {
            var a = Change(Bucketed("autoclass", new() { Autoclass = new() { Enabled = true } }), new() { Autoclass = new() { Enabled = true, TerminalStorageClass = StorageClasses.Archive } }).Autoclass;
            Eq((a.Enabled, a.TerminalStorageClass), (true, "ARCHIVE"));
            Check(a.ToggleTimeDateTimeOffset != null && a.TerminalStorageClassUpdateTimeDateTimeOffset != null);
        });

        Feature("config.rpo", () =>
        {
            var b = NewBucket("rpo", new() { Location = "NAM4" });
            Eq((b.Rpo, b.LocationType), ("DEFAULT", "dual-region"));
            Eq(Change(b.Name, new() { Rpo = "ASYNC_TURBO" }).Rpo, "ASYNC_TURBO");
        });

        Feature("config.custom_placement", () =>
        {
            var b = Client.GetBucket(Bucketed("placement", new() { Location = "US", CustomPlacementConfig = new() { DataLocations = ["US-EAST1", "US-WEST1"] } }));
            Eq((b.CustomPlacementConfig.DataLocations, b.LocationType), (new[] { "US-EAST1", "US-WEST1" }, "dual-region"));
        });

        Feature("config.soft_delete_policy", () =>
        {
            var b = NewBucket("softpol");
            Eq(b.SoftDeletePolicy.RetentionDurationSeconds, 7 * 86400);
            var p = Change(b.Name, new() { SoftDeletePolicy = new() { RetentionDurationSeconds = 10 * 86400 } }).SoftDeletePolicy;
            Eq(p.RetentionDurationSeconds, 10 * 86400);
            Check(p.EffectiveTimeDateTimeOffset != null);
            Eq(Change(b.Name, new() { SoftDeletePolicy = new() { RetentionDurationSeconds = 0 } }).SoftDeletePolicy.RetentionDurationSeconds, 0);
            Client.DeleteObject(Put(b.Name, "o"));
            Eq(Client.ListObjects(b.Name, null, new() { SoftDeletedOnly = true }).Count(), 0);
        });

        Feature("config.hierarchical_namespace", () => Eq(Client.GetBucket(Bucketed("hns", Hierarchical)).HierarchicalNamespace.Enabled, true));

        Feature("config.ip_filter", () =>
        {
            var want = new Bucket.IpFilterData
            {
                Mode = "Disabled", AllowAllServiceAgentAccess = true, AllowCrossOrgVpcs = false,
                PublicNetworkSource = new() { AllowedIpCidrRanges = ["203.0.113.5/32"] },
                VpcNetworkSources = [new() { Network = "projects/p/global/networks/n", AllowedIpCidrRanges = ["10.0.0.0/8"] }],
            };
            Eq(Client.GetBucket(Bucketed("ipfilter", new() { IpFilter = want })).IpFilter, want);
        });
    }
}
