package main

import (
	"context"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
)

const day = 24 * time.Hour

type update = storage.BucketAttrsToUpdate

func hasEntity(rules []storage.ACLRule, e storage.ACLEntity) bool {
	return slices.ContainsFunc(rules, func(r storage.ACLRule) bool { return r.Entity == e })
}

func hnsBucket(ctx context.Context, name string) *storage.BucketHandle {
	return bucket(ctx, name, &storage.BucketAttrs{
		HierarchicalNamespace:    &storage.HierarchicalNamespace{Enabled: true},
		UniformBucketLevelAccess: storage.UniformBucketLevelAccess{Enabled: true},
	})
}

func init() {
	feature("bucket.create", func(ctx context.Context) {
		b := bucket(ctx, "create", nil)
		a := must(b.Attrs(ctx))
		eq([]any{a.Name, a.Location, a.StorageClass, a.MetaGeneration}, []any{b.BucketName(), "US", "STANDARD", int64(1)})
	})

	feature("bucket.create_options", func(ctx context.Context) {
		labels := map[string]string{"a": "b"}
		b := bucket(ctx, "options", &storage.BucketAttrs{Location: "EU", StorageClass: "NEARLINE", Labels: labels})
		a := must(b.Attrs(ctx))
		eq([]any{a.Location, a.LocationType, a.StorageClass, a.Labels}, []any{"EU", "multi-region", "NEARLINE", labels})
	})

	feature("bucket.create_duplicate", func(ctx context.Context) {
		fails(bucket(ctx, "dup", nil).Create(ctx, project, nil), 409)
	})

	feature("bucket.create_predefined_acl", func(ctx context.Context) {
		b := bucket(ctx, "predef", &storage.BucketAttrs{PredefinedACL: "publicRead", PredefinedDefaultObjectACL: "authenticatedRead"})
		a := must(b.Attrs(ctx))
		assert(hasEntity(a.ACL, storage.AllUsers), "bucket ACL %+v", a.ACL)
		assert(hasEntity(a.DefaultObjectACL, storage.AllAuthenticatedUsers), "default object ACL %+v", a.DefaultObjectACL)
		a = must(b.Update(ctx, update{PredefinedACL: "private", PredefinedDefaultObjectACL: "publicRead"}))
		assert(!hasEntity(a.ACL, storage.AllUsers), "bucket ACL %+v", a.ACL)
		assert(hasEntity(a.DefaultObjectACL, storage.AllUsers), "default object ACL %+v", a.DefaultObjectACL)
		rule := storage.ACLRule{Entity: "user-a@b.c", Role: storage.RoleWriter}
		a = must(bucket(ctx, "explicit-acl", &storage.BucketAttrs{ACL: []storage.ACLRule{rule}}).Attrs(ctx))
		assert(hasEntity(a.ACL, rule.Entity), "bucket ACL %+v", a.ACL)
	})

	feature("bucket.get", func(ctx context.Context) {
		a := must(bucket(ctx, "get", nil).Attrs(ctx))
		assert(a.Name == prefix+"get" && (a.Etag != "" || overGRPC) && a.ProjectNumber != 0 && !a.Updated.IsZero(), "%+v", a)
		assert(time.Since(a.Created).Abs() < time.Minute, "created %v", a.Created)
		assert(strings.HasPrefix(a.OwnerEntity, "project-owners-"), "owner %q", a.OwnerEntity)
	}, "BucketAttrs has no ID, the name is asserted instead; no etag over gRPC")

	feature("bucket.missing", func(ctx context.Context) {
		b := client.Bucket(prefix + "missing")
		_, err := b.Attrs(ctx)
		is(err, storage.ErrBucketNotExist)
		fails(err, 404)
		_, err = b.Objects(ctx, nil).Next()
		is(err, storage.ErrBucketNotExist)
		fails(b.Delete(ctx), 404)
	})

	buckets := func(ctx context.Context, project, prefix string) (all []string) {
		it := client.Buckets(ctx, project)
		it.Prefix, it.ReturnPartialSuccess = prefix, true
		for _, a := range collect(it.Next) {
			all = append(all, a.Name)
		}
		eq(len(it.Unreachable()), 0)
		return all
	}
	feature("bucket.list", func(ctx context.Context) {
		bucket(ctx, "list-a", nil)
		bucket(ctx, "list-b", nil)
		eq(buckets(ctx, project, prefix+"list-"), []string{prefix + "list-a", prefix + "list-b"})
		assert(slices.Contains(buckets(ctx, project, ""), prefix+"list-a"), "not listed without a prefix")
		eq(buckets(ctx, "go-other-project", ""), nil)
	})

	feature("bucket.list_paged", func(ctx context.Context) {
		for _, n := range []string{"a", "b", "c"} {
			bucket(ctx, "page-"+n, nil)
		}
		it := client.Buckets(ctx, project)
		it.Prefix = prefix + "page-"
		pager, token := iterator.NewPager(it, 1, ""), "-"
		for _, n := range []string{"a", "b", "c"} {
			var page []*storage.BucketAttrs
			assert(token != "", "no page token before %s", n)
			token = must(pager.NextPage(&page))
			assert(len(page) == 1 && page[0].Name == prefix+"page-"+n, "page %+v", page)
		}
		eq(token, "")
	})

	feature("bucket.update_labels", func(ctx context.Context) {
		b := bucket(ctx, "labels", &storage.BucketAttrs{Labels: map[string]string{"keep": "1", "change": "1", "drop": "1"}})
		var u update
		u.SetLabel("new", "2")
		u.SetLabel("change", "2")
		u.DeleteLabel("drop")
		must(b.Update(ctx, u))
		eq(must(b.Attrs(ctx)).Labels, map[string]string{"keep": "1", "change": "2", "new": "2"})
	})

	feature("bucket.precondition", func(ctx context.Context) {
		b := bucket(ctx, "precond", nil)
		_, err := b.If(storage.BucketConditions{MetagenerationMatch: 99}).Update(ctx, update{VersioningEnabled: true})
		fails(err, 412)
		eq(must(b.If(storage.BucketConditions{MetagenerationMatch: 1}).Update(ctx, update{VersioningEnabled: true})).MetaGeneration, 2)
		_, err = b.If(storage.BucketConditions{MetagenerationNotMatch: 2}).Attrs(ctx)
		fails(err, 304)
		fails(b.If(storage.BucketConditions{MetagenerationMatch: 1}).Delete(ctx), 412)
	})

	feature("bucket.delete", func(ctx context.Context) {
		b := bucket(ctx, "delete", nil)
		putAll(ctx, b, "o")
		fails(b.Delete(ctx), 409)
		check(b.Object("o").Delete(ctx))
		check(b.Delete(ctx))
		_, err := b.Attrs(ctx)
		is(err, storage.ErrBucketNotExist)
	})

	na("bucket.soft_deleted", "no softDeleted or generation parameter in BucketIterator and BucketHandle, no bucket restore method")

	feature("bucket.user_project", func(ctx context.Context) {
		b := bucket(ctx, "userproject", &storage.BucketAttrs{RequesterPays: true})
		eq(must(b.Attrs(ctx)).RequesterPays, true)
		payer := b.UserProject("payer-project")
		o := payer.Object("o")
		put(ctx, o, "data")
		eq(get(ctx, o), "data")
		eq(get(ctx, via(jsonClient, o)), "data")
		eq(list(ctx, payer, nil), []string{"o"})
		must(o.ACL().List(ctx))
		must(payer.IAM().Policy(ctx))
		check(o.Delete(ctx))
		eq(must(payer.Update(ctx, update{RequesterPays: false})).RequesterPays, false)
	})

	// ---- configuration ----

	feature("config.versioning", func(ctx context.Context) {
		b := bucket(ctx, "versioning", &storage.BucketAttrs{VersioningEnabled: true})
		eq(must(b.Attrs(ctx)).VersioningEnabled, true)
		must(b.Update(ctx, update{VersioningEnabled: false}))
		eq(must(b.Attrs(ctx)).VersioningEnabled, false)
	})

	feature("config.lifecycle", func(ctx context.Context) {
		date := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
		rules := storage.Lifecycle{Rules: []storage.LifecycleRule{
			{Action: storage.LifecycleAction{Type: storage.DeleteAction}, Condition: storage.LifecycleCondition{
				AgeInDays: 3, CreatedBefore: date, Liveness: storage.Archived, NumNewerVersions: 2,
				MatchesPrefix: []string{"p/"}, MatchesSuffix: []string{".s"}, MatchesStorageClasses: []string{"NEARLINE"},
				DaysSinceCustomTime: 4, CustomTimeBefore: date, DaysSinceNoncurrentTime: 5, NoncurrentTimeBefore: date}},
			{Action: storage.LifecycleAction{Type: storage.SetStorageClassAction, StorageClass: "COLDLINE"},
				Condition: storage.LifecycleCondition{AgeInDays: 1, Liveness: storage.Live}},
			{Action: storage.LifecycleAction{Type: storage.AbortIncompleteMPUAction}, Condition: storage.LifecycleCondition{AllObjects: true}},
		}}
		b := bucket(ctx, "lifecycle", &storage.BucketAttrs{Lifecycle: rules})
		eq(must(b.Attrs(ctx)).Lifecycle, rules)
		must(b.Update(ctx, update{Lifecycle: &storage.Lifecycle{}}))
		eq(must(b.Attrs(ctx)).Lifecycle, storage.Lifecycle{})
		must(b.Update(ctx, update{Lifecycle: &rules}))
		eq(must(b.Attrs(ctx)).Lifecycle, rules)
	})

	feature("config.cors", func(ctx context.Context) {
		cors := []storage.CORS{{MaxAge: time.Minute, Methods: []string{"GET", "PUT"}, Origins: []string{"https://a.test"}, ResponseHeaders: []string{"X-A"}}}
		b := bucket(ctx, "cors", &storage.BucketAttrs{CORS: cors})
		eq(must(b.Attrs(ctx)).CORS, cors)
		must(b.Update(ctx, update{CORS: []storage.CORS{}}))
		eq(must(b.Attrs(ctx)).CORS, nil)
	})

	feature("config.website", func(ctx context.Context) {
		site := &storage.BucketWebsite{MainPageSuffix: "index.html", NotFoundPage: "404.html"}
		b := bucket(ctx, "website", nil)
		must(b.Update(ctx, update{Website: site}))
		eq(must(b.Attrs(ctx)).Website, site)
		must(b.Update(ctx, update{Website: &storage.BucketWebsite{}}))
		eq(must(b.Attrs(ctx)).Website, nil)
	})

	feature("config.logging", func(ctx context.Context) {
		logs := &storage.BucketLogging{LogBucket: prefix + "logs", LogObjectPrefix: "pre"}
		b := bucket(ctx, "logging", &storage.BucketAttrs{Logging: logs})
		eq(must(b.Attrs(ctx)).Logging, logs)
		must(b.Update(ctx, update{Logging: &storage.BucketLogging{}}))
		eq(must(b.Attrs(ctx)).Logging, nil)
	})

	feature("config.default_storage_class", func(ctx context.Context) {
		b := bucket(ctx, "defclass", nil)
		must(b.Update(ctx, update{StorageClass: "COLDLINE"}))
		eq(must(b.Attrs(ctx)).StorageClass, "COLDLINE")
		eq(put(ctx, b.Object("o"), "x").StorageClass, "COLDLINE")
	})

	feature("config.default_event_hold", func(ctx context.Context) {
		// Create ignores BucketAttrs.DefaultEventBasedHold, only Update sends it.
		b := bucket(ctx, "defhold", nil)
		must(b.Update(ctx, update{DefaultEventBasedHold: true}))
		eq(must(b.Attrs(ctx)).DefaultEventBasedHold, true)
		if !overGRPC { // it sends eventBasedHold=false with every object
			eq(put(ctx, b.Object("o"), "x").EventBasedHold, true)
		}
	}, "the gRPC client always sends a value for new objects, so only the setting is tested there")

	feature("config.default_kms", func(ctx context.Context) {
		b := bucket(ctx, "defkms", &storage.BucketAttrs{Encryption: &storage.BucketEncryption{DefaultKMSKeyName: kmsKey}})
		eq(must(b.Attrs(ctx)).Encryption.DefaultKMSKeyName, kmsKey)
		key := put(ctx, b.Object("o"), "x").KMSKeyName
		assert(strings.HasPrefix(key, kmsKey), "kmsKeyName %q", key)
	})

	feature("config.encryption_enforcement", func(ctx context.Context) {
		mode := func(m storage.RestrictionMode) *storage.EncryptionEnforcementConfig {
			return &storage.EncryptionEnforcementConfig{RestrictionMode: m}
		}
		b := bucket(ctx, "enforce", &storage.BucketAttrs{CustomerSuppliedEncryptionEnforcementConfig: mode(storage.FullyRestricted)})
		must(b.Update(ctx, update{
			GoogleManagedEncryptionEnforcementConfig:    mode(storage.NotRestricted),
			CustomerManagedEncryptionEnforcementConfig:  mode(storage.NotRestricted),
			CustomerSuppliedEncryptionEnforcementConfig: mode(storage.FullyRestricted),
		}))
		a := must(b.Attrs(ctx))
		eq(a.GoogleManagedEncryptionEnforcementConfig.RestrictionMode, storage.NotRestricted)
		eq(a.CustomerManagedEncryptionEnforcementConfig.RestrictionMode, storage.NotRestricted)
		eq(a.CustomerSuppliedEncryptionEnforcementConfig.RestrictionMode, storage.FullyRestricted)
		assert(!a.CustomerSuppliedEncryptionEnforcementConfig.EffectiveTime.IsZero(), "no effectiveTime")
	})

	feature("config.retention_policy", func(ctx context.Context) {
		b := bucket(ctx, "retpol", &storage.BucketAttrs{RetentionPolicy: &storage.RetentionPolicy{RetentionPeriod: time.Hour}})
		p := must(b.Attrs(ctx)).RetentionPolicy
		assert(p.RetentionPeriod == time.Hour && !p.IsLocked && !p.EffectiveTime.IsZero(), "%+v", p)
		o := b.Object("o")
		assert(put(ctx, o, "x").RetentionExpirationTime.After(time.Now()), "no retentionExpirationTime")
		fails(o.Delete(ctx), 403)
		must(b.Update(ctx, update{RetentionPolicy: &storage.RetentionPolicy{}}))
		eq(must(b.Attrs(ctx)).RetentionPolicy, nil)
		check(o.Delete(ctx))
	})

	feature("config.retention_lock", func(ctx context.Context) {
		b := bucket(ctx, "retlock", &storage.BucketAttrs{RetentionPolicy: &storage.RetentionPolicy{RetentionPeriod: 10 * time.Second}})
		fails(b.If(storage.BucketConditions{MetagenerationMatch: 9}).LockRetentionPolicy(ctx), 412)
		check(b.If(storage.BucketConditions{MetagenerationMatch: 1}).LockRetentionPolicy(ctx))
		eq(must(b.Attrs(ctx)).RetentionPolicy.IsLocked, true)
		_, err := b.Update(ctx, update{RetentionPolicy: &storage.RetentionPolicy{RetentionPeriod: 5 * time.Second}})
		fails(err, 403)
	})

	overHTTP("not supported in the gRPC client (codes.Unimplemented)", "config.object_retention", func(ctx context.Context) {
		b := client.Bucket(prefix + "objret").SetObjectRetention(true)
		check(b.Create(ctx, project, nil))
		eq(must(b.Attrs(ctx)).ObjectRetentionMode, "Enabled")
	})

	feature("config.uniform_access", func(ctx context.Context) {
		b := bucket(ctx, "ubla", nil)
		must(b.Update(ctx, update{UniformBucketLevelAccess: &storage.UniformBucketLevelAccess{Enabled: true}}))
		a := must(b.Attrs(ctx))
		assert(a.UniformBucketLevelAccess.Enabled && !a.UniformBucketLevelAccess.LockedTime.IsZero(), "%+v", a.UniformBucketLevelAccess)
		eq(a.BucketPolicyOnly.Enabled, true)
		rules, err := b.ACL().List(ctx)
		if overGRPC { // reads the bucket, which has no ACL
			check(err)
			eq(len(rules), 0)
		} else {
			fails(err, 400)
		}
		fails(b.DefaultObjectACL().Set(ctx, storage.AllUsers, storage.RoleReader), 400)
		must(b.Update(ctx, update{BucketPolicyOnly: &storage.BucketPolicyOnly{Enabled: false}}))
		must(b.ACL().List(ctx))
	})

	feature("config.public_access_prevention", func(ctx context.Context) {
		b := bucket(ctx, "pap", &storage.BucketAttrs{PublicAccessPrevention: storage.PublicAccessPreventionEnforced})
		eq(must(b.Attrs(ctx)).PublicAccessPrevention.String(), "enforced")
		must(b.Update(ctx, update{PublicAccessPrevention: storage.PublicAccessPreventionInherited}))
		eq(must(b.Attrs(ctx)).PublicAccessPrevention, storage.PublicAccessPreventionInherited)
	})

	feature("config.autoclass", func(ctx context.Context) {
		b := bucket(ctx, "autoclass", &storage.BucketAttrs{Autoclass: &storage.Autoclass{Enabled: true}})
		must(b.Update(ctx, update{Autoclass: &storage.Autoclass{Enabled: true, TerminalStorageClass: "ARCHIVE"}}))
		c := must(b.Attrs(ctx)).Autoclass
		assert(c.Enabled && c.TerminalStorageClass == "ARCHIVE" && !c.ToggleTime.IsZero() && !c.TerminalStorageClassUpdateTime.IsZero(), "%+v", c)
		must(b.Update(ctx, update{Autoclass: &storage.Autoclass{Enabled: false}}))
		if c = must(b.Attrs(ctx)).Autoclass; c != nil {
			eq(c.Enabled, false)
		}
	})

	feature("config.rpo", func(ctx context.Context) {
		b := bucket(ctx, "rpo", &storage.BucketAttrs{Location: "NAM4"})
		a := must(b.Attrs(ctx))
		eq([]string{a.RPO.String(), a.LocationType}, []string{"DEFAULT", "dual-region"})
		must(b.Update(ctx, update{RPO: storage.RPOAsyncTurbo}))
		eq(must(b.Attrs(ctx)).RPO, storage.RPOAsyncTurbo)
	})

	feature("config.custom_placement", func(ctx context.Context) {
		regions := &storage.CustomPlacementConfig{DataLocations: []string{"US-EAST1", "US-WEST1"}}
		a := must(bucket(ctx, "placement", &storage.BucketAttrs{Location: "US", CustomPlacementConfig: regions}).Attrs(ctx))
		eq(a.CustomPlacementConfig, regions)
		eq(a.LocationType, "dual-region")
	})

	feature("config.soft_delete_policy", func(ctx context.Context) {
		b := bucket(ctx, "softpol", nil)
		eq(must(b.Attrs(ctx)).SoftDeletePolicy.RetentionDuration, 7*day)
		must(b.Update(ctx, update{SoftDeletePolicy: &storage.SoftDeletePolicy{RetentionDuration: 10 * day}}))
		p := must(b.Attrs(ctx)).SoftDeletePolicy
		assert(p.RetentionDuration == 10*day && !p.EffectiveTime.IsZero(), "%+v", p)
		must(b.Update(ctx, update{SoftDeletePolicy: &storage.SoftDeletePolicy{}}))
		putAll(ctx, b, "o")
		check(b.Object("o").Delete(ctx))
		eq(list(ctx, b, &storage.Query{SoftDeleted: true}), nil)
	})

	feature("config.hierarchical_namespace", func(ctx context.Context) {
		eq(must(hnsBucket(ctx, "hns").Attrs(ctx)).HierarchicalNamespace, &storage.HierarchicalNamespace{Enabled: true})
	})

	na("config.ip_filter", "no IP filter field in BucketAttrs and BucketAttrsToUpdate")
}
