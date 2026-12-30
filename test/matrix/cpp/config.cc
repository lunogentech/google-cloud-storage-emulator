// Bucket configuration. Settings are written and cleared with the patch builder, or by editing the metadata.
// PatchBucket(original, updated) silently ignores changes of autoclass and soft_delete_policy.
#include "harness.h"

using Meta = gcs::BucketMetadata;
using Patch = gcs::BucketMetadataPatchBuilder;

FEATURE("config.versioning") {
  auto const b = bucket("versioning", Meta().enable_versioning());
  CHECK(fresh(b).versioning().value().enabled);
  edit(b, [](auto& m) { m.disable_versioning(); });
  CHECK(!fresh(b).versioning().value().enabled);
  patch(b, Patch().SetVersioning(gcs::BucketVersioning(true)));
  CHECK(fresh(b).versioning().value().enabled);
  patch(b, Patch().ResetVersioning());
  CHECK(!fresh(b).has_versioning());
  edit(b, [](auto& m) { m.set_versioning(gcs::BucketVersioning{true}); });
  edit(b, [](auto& m) { m.reset_versioning(); });
  CHECK(!fresh(b).has_versioning());
}

FEATURE("config.lifecycle") {
  using Rule = gcs::LifecycleRule;
  absl::CivilDay const day(2024, 1, 2);
  Names const classes{"STANDARD", "ARCHIVE"};
  gcs::BucketLifecycle const rules{{
      Rule(Rule::ConditionConjunction(Rule::MaxAge(3), Rule::CreatedBefore(day), Rule::IsLive(false), Rule::NumNewerVersions(2), Rule::MatchesPrefix("p/"),
                                      Rule::MatchesSuffix(".s"), Rule::MatchesStorageClassNearline(), Rule::DaysSinceCustomTime(4), Rule::CustomTimeBefore(day),
                                      Rule::DaysSinceNoncurrentTime(5), Rule::NoncurrentTimeBefore(day)),
           Rule::Delete()),
      Rule(Rule::MaxAge(1), Rule::SetStorageClassColdline()),
      Rule(Rule::ConditionConjunction(Rule::MaxAge(1), Rule::MatchesPrefixes({"a", "b"}), Rule::MatchesSuffixes({"c", "d"})), Rule::AbortIncompleteMultipartUpload()),
      Rule(Rule::MatchesStorageClasses({"STANDARD", "NEARLINE"}), Rule::SetStorageClassArchive()),
      Rule(Rule::MatchesStorageClasses(classes.begin(), classes.end()), Rule::SetStorageClassNearline()),
      Rule(Rule::ConditionConjunction(Rule::MaxAge(9), Rule::MatchesStorageClassColdline()), Rule::SetStorageClass("ARCHIVE")),
      Rule(Rule::ConditionConjunction(Rule::MaxAge(9), Rule::MatchesStorageClassArchive()), Rule::SetStorageClassStandard()),
      Rule(Rule::MatchesStorageClassMultiRegional(), Rule::SetStorageClassNearline()),
      Rule(Rule::MatchesStorageClassRegional(), Rule::SetStorageClassNearline()),
      Rule(Rule::MatchesStorageClassDurableReducedAvailability(), Rule::SetStorageClassNearline()),
      Rule(Rule::MatchesStorageClassStandard(), Rule::SetStorageClassNearline()),
  }};
  // CreateBucket and UpdateBucket drop the two noncurrent conditions, only the patch builder sends them.
  auto const b = bucket("lifecycle", Meta().set_lifecycle({{Rule(Rule::MaxAge(7), Rule::Delete())}}));
  eq(fresh(b).lifecycle().rule[0].condition(), Rule::MaxAge(7));
  patch(b, Patch().SetLifecycle(rules));
  auto const got = fresh(b);
  eq(got.lifecycle().rule, rules.rule);
  eq(got.lifecycle().rule[0].action().type, "Delete");
  eq(got.lifecycle().rule[0].condition().created_before.value(), day);
  edit(b, [](auto& m) { m.reset_lifecycle(); });
  CHECK(!fresh(b).has_lifecycle());
  patch(b, Patch().SetLifecycle({{Rule(Rule::MatchesStorageClass("NEARLINE"), Rule::Delete())}}));
  eq(fresh(b).lifecycle_as_optional().value().rule.size(), 1U);
  patch(b, Patch().ResetLifecycle());
  CHECK(!fresh(b).has_lifecycle());
}

FEATURE("config.cors") {
  std::vector<gcs::CorsEntry> const rules{{60, {"GET", "PUT"}, {"https://a.test"}, {"X-A"}}};
  auto const b = bucket("cors", Meta().set_cors(rules));
  eq(fresh(b).cors(), rules);
  edit(b, [](auto& m) { m.mutable_cors().push_back({{}, {"GET"}, {"*"}, {}}); });
  eq(fresh(b).cors().size(), 2U);
  patch(b, Patch().SetCors({}));
  eq(fresh(b).cors().size(), 0U);
  patch(b, Patch().SetCors(rules));
  eq(fresh(b).cors(), rules);
  patch(b, Patch().ResetCors());
  eq(fresh(b).cors().size(), 0U);
}

FEATURE("config.website") {
  gcs::BucketWebsite const site{"index.html", "404.html"};
  auto const b = bucket("website", Meta().set_website(site));
  auto const got = fresh(b).website_as_optional().value();
  eq(got.main_page_suffix, "index.html");
  eq(got.not_found_page, "404.html");
  edit(b, [](auto& m) { m.reset_website(); });
  CHECK(!fresh(b).has_website());
  patch(b, Patch().SetWebsite(site));
  CHECK(fresh(b).website() == site);
  patch(b, Patch().ResetWebsite());
  CHECK(!fresh(b).has_website());
}

FEATURE("config.logging") {
  gcs::BucketLogging const logs{PREFIX + "logs", "pre"};
  auto const b = bucket("logging", Meta().set_logging(logs));
  eq(fresh(b).logging(), logs);
  edit(b, [](auto& m) { m.reset_logging(); });
  CHECK(!fresh(b).has_logging());
  patch(b, Patch().SetLogging(logs));
  eq(fresh(b).logging_as_optional().value().log_object_prefix, "pre");
  patch(b, Patch().ResetLogging());
  CHECK(!fresh(b).has_logging());
}

FEATURE("config.default_storage_class", "the class after ResetStorageClass is not asserted, the discovery document does not specify it") {
  auto const b = bucket("defclass");
  patch(b, Patch().SetStorageClass(gcs::storage_class::Coldline()));
  eq(fresh(b).storage_class(), "COLDLINE");
  eq(put(b, "o").storage_class(), "COLDLINE");
  edit(b, [](auto& m) { m.set_storage_class(gcs::storage_class::Archive()); });
  eq(put(b, "p").storage_class(), "ARCHIVE");
  patch(b, Patch().ResetStorageClass());
}

FEATURE("config.default_event_hold") {
  auto const b = bucket("defhold", Meta().set_default_event_based_hold(true));
  CHECK(fresh(b).default_event_based_hold());
  CHECK(put(b, "o").event_based_hold());
  patch(b, Patch().ResetDefaultEventBasedHold());
  CHECK(!fresh(b).default_event_based_hold() && !put(b, "p").event_based_hold());
  patch(b, Patch().SetDefaultEventBasedHold(true));
  CHECK(fresh(b).default_event_based_hold());
}

FEATURE("config.default_kms") {
  auto const b = bucket("defkms", Meta().set_encryption(gcs::BucketEncryption(KMS)));
  eq(fresh(b).encryption().default_kms_key_name, KMS);
  eq(put(b, "o").kms_key_name().rfind(KMS, 0), 0U);
  edit(b, [](auto& m) { m.reset_encryption(); });
  CHECK(!fresh(b).has_encryption());
  eq(put(b, "p").kms_key_name(), "");
}

FEATURE("config.encryption_enforcement") {
  auto const modes = [](std::string const& b) {
#if SDK3
    if (GRPC) {
      note("written with UpdateBucket, as PatchBucket throws a JSON exception without a KMS key; read with AsyncClient::GetBucket, as BucketMetadata lacks the setting");
      auto const e = async().GetBucket(gcs::BucketName(b)).get().value().encryption();
      CHECK(e.customer_supplied_encryption_enforcement_config().effective_time().seconds() > 0);
      return Names{e.google_managed_encryption_enforcement_config().restriction_mode(), e.customer_managed_encryption_enforcement_config().restriction_mode(),
                   e.customer_supplied_encryption_enforcement_config().restriction_mode()};
    }
#else
    if (GRPC) note("written with UpdateBucket, as PatchBucket throws a JSON exception without a KMS key; read over HTTP, as BucketMetadata over gRPC lacks the setting");
#endif
    auto const e = gcs::Client(client_options()).GetBucketMetadata(b).value().encryption_as_optional().value();
    CHECK(e.customer_supplied_encryption_enforcement_config.effective_time > Clock::time_point());
    return Names{e.google_managed_encryption_enforcement_config.restriction_mode, e.customer_managed_encryption_enforcement_config.restriction_mode,
                 e.customer_supplied_encryption_enforcement_config.restriction_mode};
  };
  gcs::BucketEncryption const rules("", {"NotRestricted", {}}, {"NotRestricted", {}}, {"FullyRestricted", {}});
  auto const b = bucket("enforce");
  if (GRPC) ok(client().UpdateBucket(b, fresh(b).set_encryption(rules)).status());
  else patch(b, Patch().SetEncryption(rules));
  eq(modes(b), Names{"NotRestricted", "NotRestricted", "FullyRestricted"});
  patch(b, Patch().ResetEncryption());
  CHECK(!fresh(b).has_encryption());
}

FEATURE("config.retention_policy") {
  auto const b = bucket("retpol", Meta().set_retention_policy(3600s));
  auto const policy = fresh(b).retention_policy();
  CHECK(policy.retention_period == 3600s && !policy.is_locked && policy.effective_time > Clock::time_point());
  put(b, "o");
  CHECK(fresh(b, "o").retention_expiration_time() > Clock::now());
  fails(403, client().DeleteObject(b, "o"));
  edit(b, [](auto& m) { m.reset_retention_policy(); });
  CHECK(!fresh(b).has_retention_policy());
  ok(client().DeleteObject(b, "o"));
  patch(b, Patch().SetRetentionPolicy(60s));
  CHECK(fresh(b).retention_policy_as_optional().value().retention_period == 60s);
  patch(b, Patch().ResetRetentionPolicy());
  CHECK(!fresh(b).has_retention_policy());
}

FEATURE("config.retention_lock") {
  auto const b = bucket("retlock", Meta().set_retention_policy(gcs::BucketRetentionPolicy{10s, {}, false}));
  fails(412, client().LockBucketRetentionPolicy(b, 99));
  CHECK(client().LockBucketRetentionPolicy(b, 1).value().retention_policy().is_locked);
  CHECK(fresh(b).retention_policy().is_locked);
  fails(403, client().PatchBucket(b, Patch().SetRetentionPolicy(5s)));
  CHECK(patch(b, Patch().SetRetentionPolicy(20s)).retention_policy().retention_period == 20s);
}

FEATURE("config.object_retention") {
  auto const b = bucket("objret", {}, gcs::EnableObjectRetention(true));
  if (GRPC && !SDK3) {
    CHECK(!gcs::Client(client_options()).GetBucketMetadata(b).value().has_object_retention());
    throw NotAvailable("the gRPC client of 2.x silently drops EnableObjectRetention and Bucket.object_retention");
  }
  CHECK(fresh(b).has_object_retention() && fresh(b).object_retention().enabled);
}

gcs::BucketIamConfiguration uniform(bool enabled) { return {gcs::UniformBucketLevelAccess{enabled, {}}, {}}; }

FEATURE("config.uniform_access") {
  auto const b = bucket("ubla");
  patch(b, Patch().SetIamConfiguration(uniform(true)));
  auto const c = fresh(b).iam_configuration().uniform_bucket_level_access.value();
  CHECK(c.enabled && c.locked_time > Clock::now());
  fails(400, client().CreateBucketAcl(b, "allUsers", "READER"));
  if (!GRPC) fails(400, client().ListBucketAcl(b));  // over gRPC a GetBucket without ACLs in the response
  patch(b, Patch().SetIamConfiguration(uniform(false)));
  ok(client().ListBucketAcl(b).status());
  edit(b, [](auto& m) { m.set_iam_configuration(uniform(true)); });
  CHECK(fresh(b).iam_configuration().uniform_bucket_level_access.value().enabled);
  edit(b, [](auto& m) { m.reset_iam_configuration(); });
  auto const without = [&] { return !fresh(b).has_iam_configuration() || !fresh(b).iam_configuration().uniform_bucket_level_access.value().enabled; };
  CHECK(without());
  patch(b, Patch().SetIamConfiguration(uniform(true)));
  patch(b, Patch().ResetIamConfiguration());
  CHECK(without());
}

FEATURE("config.public_access_prevention") {
  auto const b = bucket("pap");
  for (auto const& mode : {gcs::PublicAccessPreventionEnforced(), gcs::PublicAccessPreventionInherited()}) {
    patch(b, Patch().SetIamConfiguration({{}, mode}));
    eq(fresh(b).iam_configuration_as_optional().value().public_access_prevention.value(), mode);
  }
}

FEATURE("config.autoclass") {
  auto const nearline = bucket("autoclass-nearline", Meta().set_autoclass(gcs::BucketAutoclass(true)));
  eq(fresh(nearline).autoclass().terminal_storage_class, "NEARLINE");
  gcs::BucketAutoclass const archive(true, "ARCHIVE");
  auto const b = bucket("autoclass", GRPC ? Meta().set_autoclass(archive) : Meta());
  if (GRPC) note("the terminal class can only be set when a bucket is created: PatchBucket and UpdateBucket drop it over gRPC");
  if (!GRPC) patch(b, Patch().SetAutoclass(archive));
  auto const a = fresh(b).autoclass_as_optional().value();
  CHECK(a.enabled && a.toggle_time > Clock::time_point() && a.terminal_storage_class_update > Clock::time_point());
  eq(a.terminal_storage_class, "ARCHIVE");
  patch(b, Patch().SetAutoclass(gcs::BucketAutoclass(false)));
  CHECK(!fresh(b).autoclass().enabled);
  patch(b, Patch().SetAutoclass(gcs::BucketAutoclass(true)));
  ok(client().UpdateBucket(b, fresh(b).reset_autoclass()).status());
  CHECK(!fresh(b).has_autoclass() || !fresh(b).autoclass().enabled);
  patch(b, Patch().SetAutoclass(gcs::BucketAutoclass(true)));
  patch(b, Patch().ResetAutoclass());
  CHECK(!fresh(b).has_autoclass() || !fresh(b).autoclass().enabled);
}

FEATURE("config.rpo", "the value after ResetRpo is not asserted, the discovery document does not specify it") {
  auto const b = bucket("rpo", Meta().set_location("NAM4"));
  eq(fresh(b).rpo(), gcs::RpoDefault());
  eq(fresh(b).location_type(), "dual-region");
  patch(b, Patch().SetRpo(gcs::RpoAsyncTurbo()));
  eq(fresh(b).rpo(), "ASYNC_TURBO");
  edit(b, [](auto& m) { m.set_rpo(gcs::RpoDefault()); });
  eq(fresh(b).rpo(), "DEFAULT");
  patch(b, Patch().SetRpo(gcs::RpoAsyncTurbo()));
  patch(b, Patch().ResetRpo());
}

FEATURE("config.custom_placement") {
  Names const regions{"US-EAST1", "US-WEST1"};
  auto const b = fresh(bucket("placement", Meta().set_location("US").set_custom_placement_config({regions})));
  CHECK(b.has_custom_placement_config());
  eq(b.custom_placement_config().data_locations, regions);
  eq(b.custom_placement_config_as_optional().value().data_locations, regions);
  eq(b.location_type(), "dual-region");
}

FEATURE("config.soft_delete_policy", "the policy after ResetSoftDeletePolicy is not asserted, the discovery document does not specify it") {
  auto const day = 24h;
  auto const b = bucket("softpol");
  CHECK(fresh(b).has_soft_delete_policy() && fresh(b).soft_delete_policy().retention_duration == 7 * day);
  patch(b, Patch().SetSoftDeletePolicy(10 * day));
  auto const p = fresh(b).soft_delete_policy_as_optional().value();
  CHECK(p.retention_duration == 10 * day && p.effective_time > Clock::time_point());
  patch(b, Patch().SetSoftDeletePolicy(gcs::BucketSoftDeletePolicy{0s, {}}));
  CHECK(fresh(b).soft_delete_policy().retention_duration == 0s);
  put(b, "o");
  ok(client().DeleteObject(b, "o"));
  eq(list(b, gcs::SoftDeleted(true)), Names{});
  ok(client().PatchBucket(b, Patch().ResetSoftDeletePolicy()).status());
  auto const created = bucket("softpol-new", Meta().set_soft_delete_policy(8 * day));
  CHECK(fresh(created).soft_delete_policy().retention_duration == 8 * day);
}

FEATURE("config.hierarchical_namespace") {
  auto const b = bucket("hns", Meta().set_hierarchical_namespace({true}).set_iam_configuration(uniform(true)));
  CHECK(fresh(b).has_hierarchical_namespace() && fresh(b).hierarchical_namespace().enabled);
  CHECK(fresh(b).hierarchical_namespace_as_optional() == gcs::BucketHierarchicalNamespace{true});
  if (GRPC) return;
  // Only possible when the bucket is created. PatchBucket drops the setting over gRPC.
  auto const flat = bucket("hns-flat", Meta().set_iam_configuration(uniform(true)));
  CHECK(!client().PatchBucket(flat, Patch().SetHierarchicalNamespace({true})).ok());
}

UNSUPPORTED("config.ip_filter", "na", "no ipFilter field in BucketMetadata and BucketMetadataPatchBuilder");
