import static com.google.cloud.storage.BucketInfo.EncryptionEnforcementRestrictionMode.FULLY_RESTRICTED;
import static com.google.cloud.storage.BucketInfo.EncryptionEnforcementRestrictionMode.NOT_RESTRICTED;

import com.google.api.client.util.DateTime;
import com.google.api.gax.paging.Page;
import com.google.cloud.storage.Acl;
import com.google.cloud.storage.Acl.Role;
import com.google.cloud.storage.Acl.User;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Bucket.BucketSourceOption;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.BucketInfo.*;
import com.google.cloud.storage.BucketInfo.LifecycleRule.*;
import com.google.cloud.storage.Cors;
import com.google.cloud.storage.HttpMethod;
import com.google.cloud.storage.Rpo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobField;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.Storage.BucketField;
import com.google.cloud.storage.Storage.BucketGetOption;
import com.google.cloud.storage.Storage.BucketListOption;
import com.google.cloud.storage.Storage.BucketTargetOption;
import com.google.cloud.storage.Storage.PredefinedAcl;
import com.google.cloud.storage.StorageClass;
import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Buckets and their configuration. */
class Buckets extends Support {
  static List<String> bucketNames(Iterable<Bucket> page) {
    var names = new ArrayList<String>();
    page.forEach(b -> names.add(b.getName()));
    return names;
  }

  static boolean grants(List<Acl> acls, Acl.Entity entity, Role role) {
    return acls.stream().anyMatch(a -> a.getEntity().equals(entity) && a.getRole().equals(role));
  }

  static void register() {
    feature("bucket.create", () -> {
      Bucket b = gcs.create(BucketInfo.of(PREFIX + "create"));
      eq(tuple(b.getName(), b.getLocation(), b.getStorageClass(), b.getMetageneration()), tuple(PREFIX + "create", "US", StorageClass.STANDARD, 1L));
      BucketInfo template = info("template").setStorageClass(StorageClass.valueOfStrict("NEARLINE")).build();
      eq(gcs.create(template.toBuilder().setName(PREFIX + "create-named").build()).getStorageClass(), StorageClass.NEARLINE);
    });

    feature("bucket.create_options", () -> {
      Bucket b = fresh(bucket(info("options").setLocation("EU").setStorageClass(StorageClass.NEARLINE).setLabels(Map.of("a", "b"))));
      eq(tuple(b.getLocation(), b.getLocationType(), b.getStorageClass(), b.getLabels()), tuple("EU", "multi-region", StorageClass.NEARLINE, Map.of("a", "b")));
    });

    feature("bucket.create_duplicate", () -> {
      bucket("dup");
      raises(409, () -> bucket("dup"));
    });

    feature("bucket.create_predefined_acl", () -> {
      Bucket b = bucket(info("predef"), BucketTargetOption.predefinedAcl(PredefinedAcl.PUBLIC_READ),
          BucketTargetOption.predefinedDefaultObjectAcl(PredefinedAcl.AUTHENTICATED_READ));
      check(grants(b.listAcls(), User.ofAllUsers(), Role.READER), "allUsers");
      check(grants(b.listDefaultAcls(), User.ofAllAuthenticatedUsers(), Role.READER), "allAuthenticatedUsers");
      Bucket own = bucket(info("ownacl").setAcl(List.of(Acl.of(new User("a@b.c"), Role.OWNER))).setDefaultAcl(List.of(Acl.of(User.ofAllUsers(), Role.READER))));
      check(grants(fresh(own).getAcl(), new User("a@b.c"), Role.OWNER) && grants(fresh(own).getDefaultAcl(), User.ofAllUsers(), Role.READER), "explicit ACLs");
    });

    feature("bucket.get", () -> {
      Bucket b = fresh(bucket("get"));
      check(b.getGeneratedId() != null && b.getEtag() != null && b.getProject().signum() > 0 && (GRPC || b.getSelfLink() != null), "id, etag, project, selfLink");
      check(Duration.between(b.getCreateTimeOffsetDateTime(), OffsetDateTime.now()).abs().toSeconds() < 60, "timeCreated");
      eq(b.getCreateTime(), b.getCreateTimeOffsetDateTime().toInstant().toEpochMilli());
      check(b.getUpdateTime() >= b.getCreateTime() && !b.getUpdateTimeOffsetDateTime().isBefore(b.getCreateTimeOffsetDateTime()), "updated");
      check(b.getOwner() instanceof Acl.Project, "owner " + b.getOwner());
      eq(tuple(b.exists(), b.reload(), b.asBucketInfo().getName(), b.getStorage()), tuple(true, b, b.getName(), gcs));
      Bucket part = gcs.get(PREFIX + "get", BucketGetOption.fields(BucketField.LOCATION), BucketGetOption.metagenerationMatch(1), BucketGetOption.extraHeaders(ImmutableMap.of("x-a", "b")));
      eq(tuple(part.getName(), part.getLocation(), part.getStorageClass()), tuple(PREFIX + "get", "US", null));
      raises(304, () -> gcs.get(PREFIX + "get", BucketGetOption.metagenerationNotMatch(1)));
      raises(304, () -> b.reload(BucketSourceOption.metagenerationNotMatch()));
      eq(gcs.get(PREFIX + "get", BucketGetOption.fields(BUCKET_FIELDS)).getEtag(), b.getEtag());
    });

    feature("bucket.missing", () -> {
      eq(gcs.get(PREFIX + "missing"), null);
      eq(gcs.delete(PREFIX + "missing"), false);
      Bucket b = bucket("missing-later");
      b.delete();
      eq(tuple(b.exists(), b.reload()), tuple(false, null));
    });

    feature("bucket.list", () -> {
      bucket(info("list-a").setLabels(Map.of("k", "v")));
      bucket("list-b");
      eq(bucketNames(gcs.list(BucketListOption.prefix(PREFIX + "list-")).iterateAll()), List.of(PREFIX + "list-a", PREFIX + "list-b"));
      check(bucketNames(gcs.list().iterateAll()).contains(PREFIX + "list-a"), "unfiltered");
      eq(bucketNames(options().setProjectId("other-project").build().getService().list(BucketListOption.prefix(PREFIX)).iterateAll()), List.of());
      Bucket b = gcs.list(BucketListOption.prefix(PREFIX + "list-a"), BucketListOption.fields(BucketField.LABELS), BucketListOption.returnPartialSuccess(true),
          BucketListOption.extraHeaders(ImmutableMap.of("x-a", "b"))).getValues().iterator().next();
      eq(tuple(b.getLabels(), b.getLocation(), b.isUnreachable()), tuple(Map.of("k", "v"), null, null));
    });

    feature("bucket.list_paged", () -> {
      for (String n : List.of("a", "b", "c")) bucket("page-" + n);
      Page<Bucket> page = gcs.list(BucketListOption.prefix(PREFIX + "page-"), BucketListOption.pageSize(1));
      String token = page.getNextPageToken();
      var pages = new ArrayList<List<String>>();
      for (; page != null; page = next(page)) pages.add(bucketNames(page.getValues()));
      eq(pages, List.of(List.of(PREFIX + "page-a"), List.of(PREFIX + "page-b"), List.of(PREFIX + "page-c")));
      eq(bucketNames(gcs.list(BucketListOption.prefix(PREFIX + "page-"), BucketListOption.pageToken(token)).iterateAll()), List.of(PREFIX + "page-b", PREFIX + "page-c"));
    });

    feature("bucket.update_labels", () -> {
      Bucket b = bucket(info("labels").setLabels(Map.of("keep", "1", "change", "1", "drop", "1")));
      var labels = new HashMap<>(b.getLabels());
      labels.put("new", "2");
      labels.put("change", "2");
      labels.put("drop", null);
      b.toBuilder().setLabels(labels).build().update();
      eq(fresh(b).getLabels(), Map.of("keep", "1", "change", "2", "new", "2"));
      fresh(b).toBuilder().setLabels(null).build().update();
      check(fresh(b).getLabels() == null || fresh(b).getLabels().isEmpty(), "cleared");
    });

    feature("bucket.precondition", () -> {
      Bucket first = bucket("precond");
      Bucket second = first.toBuilder().setLabels(Map.of("a", "b")).build().update(BucketTargetOption.metagenerationMatch());
      eq(second.getMetageneration(), 2L);
      raises(412, () -> first.toBuilder().setLabels(Map.of("c", "d")).build().update(BucketTargetOption.metagenerationMatch()));
      raises(304, () -> second.toBuilder().setLabels(Map.of("c", "d")).build().update(BucketTargetOption.metagenerationNotMatch()));
      raises(412, () -> gcs.delete(first.getName(), Storage.BucketSourceOption.metagenerationMatch(1)));
      raises(304, () -> gcs.delete(first.getName(), Storage.BucketSourceOption.metagenerationNotMatch(2)));
      var match = BucketTargetOption.dedupe(BucketTargetOption.metagenerationNotMatch(), BucketTargetOption.metagenerationMatch(), BucketTargetOption.metagenerationMatch());
      eq(match.length, 2);
      eq(gcs.get(first.getName(), BucketGetOption.dedupe(BucketGetOption.metagenerationMatch(1), BucketGetOption.metagenerationMatch(2))).getMetageneration(), 2L);
      eq(bucketNames(gcs.list(BucketListOption.dedupe(BucketListOption.prefix("x"), BucketListOption.prefix(first.getName()))).iterateAll()), List.of(first.getName()));
      raises(412, () -> gcs.delete(first.getName(), Storage.BucketSourceOption.dedupe(Storage.BucketSourceOption.metagenerationMatch(2), Storage.BucketSourceOption.metagenerationMatch(1))));
      eq(second.delete(BucketSourceOption.dedupe(BucketSourceOption.metagenerationMatch(), BucketSourceOption.metagenerationMatch())), true);
    });

    feature("bucket.delete", () -> {
      Bucket b = filled(bucket("delete"), "o");
      raises(GRPC ? 412 : 409, b::delete); // FAILED_PRECONDITION
      b.get("o").delete();
      eq(tuple(b.delete(), b.exists(), b.delete()), tuple(true, false, false));
    });

    na("bucket.soft_deleted", "no softDeleted or generation option in BucketListOption and BucketGetOption, no Storage.restore for buckets");

    feature("bucket.user_project", () -> {
      Bucket b = bucket(info("userproject").setRequesterPays(true), BucketTargetOption.userProject(PROJECT));
      eq(fresh(b).requesterPays(), true);
      gcs.create(blob(b, "o").build(), bytes("data"), BlobTargetOption.userProject("payer-project"));
      eq(b.get("o", Storage.BlobGetOption.userProject("payer-project")).getContent(Blob.BlobSourceOption.userProject("payer-project")), bytes("data"));
      eq(names(b.list(BlobListOption.userProject("payer-project"))), List.of("o"));
      eq(tuple(b.exists(BucketSourceOption.userProject("payer-project")), gcs.get(b.getName(), BucketGetOption.userProject("payer-project")).getName()), tuple(true, b.getName()));
      Storage quota = options().setQuotaProjectId("payer-project").build().getService();
      eq(quota.readAllBytes(b.getName(), "o", Storage.BlobSourceOption.userProject("payer-project")), bytes("data"));
      eq(gcs.delete(b.getName(), "o", Storage.BlobSourceOption.userProject("payer-project")), true);
      b.toBuilder().setRequesterPays(false).build().update(BucketTargetOption.userProject("payer-project"));
      eq(fresh(b).requesterPays(), false);
      eq(gcs.delete(b.getName(), Storage.BucketSourceOption.userProject("payer-project")), true);
    });

    feature("config.versioning", () -> {
      Bucket b = bucket(info("versioning").setVersioningEnabled(true));
      eq(fresh(b).versioningEnabled(), true);
      b.toBuilder().setVersioningEnabled(false).build().update();
      eq(fresh(b).versioningEnabled(), false);
    });

    feature("config.lifecycle", () -> {
      var day = OffsetDateTime.of(2024, 1, 2, 0, 0, 0, 0, ZoneOffset.UTC);
      var all = LifecycleCondition.newBuilder().setAge(3).setCreatedBeforeOffsetDateTime(day).setIsLive(false).setNumberOfNewerVersions(2)
          .setMatchesPrefix(List.of("p/")).setMatchesSuffix(List.of(".s")).setMatchesStorageClass(List.of(StorageClass.NEARLINE)).setDaysSinceCustomTime(4)
          .setCustomTimeBeforeOffsetDateTime(day).setDaysSinceNoncurrentTime(5).setNoncurrentTimeBeforeOffsetDateTime(day).build();
      var rules = List.of(new LifecycleRule(LifecycleAction.newDeleteAction(), all),
          new LifecycleRule(LifecycleAction.newSetStorageClassAction(StorageClass.COLDLINE), LifecycleCondition.newBuilder().setAge(1).build()),
          new LifecycleRule(LifecycleAction.newAbortIncompleteMPUploadAction(), LifecycleCondition.newBuilder().setAge(1).build()));
      Bucket b = bucket("lifecycle").toBuilder().setLifecycleRules(rules).build().update();
      List<? extends LifecycleRule> got = fresh(b).getLifecycleRules();
      eq(got.stream().map(r -> r.getAction().getActionType()).toList(),
          List.of(DeleteLifecycleAction.TYPE, SetStorageClassLifecycleAction.TYPE, AbortIncompleteMPUAction.TYPE));
      eq(((SetStorageClassLifecycleAction) got.get(1).getAction()).getStorageClass(), StorageClass.COLDLINE);
      LifecycleCondition c = got.get(0).getCondition();
      eq(tuple(c.getAge(), c.getCreatedBeforeOffsetDateTime().toLocalDate(), c.getIsLive(), c.getNumberOfNewerVersions(), c.getMatchesPrefix(), c.getMatchesSuffix(),
              c.getMatchesStorageClass(), c.getDaysSinceCustomTime(), c.getCustomTimeBeforeOffsetDateTime().toLocalDate(), c.getDaysSinceNoncurrentTime(),
              c.getNoncurrentTimeBeforeOffsetDateTime().toLocalDate()),
          tuple(3, day.toLocalDate(), false, 2, List.of("p/"), List.of(".s"), List.of(StorageClass.NEARLINE), 4, day.toLocalDate(), 5, day.toLocalDate()));
      fresh(b).toBuilder().deleteLifecycleRules().build().update();
      check(fresh(b).getLifecycleRules().isEmpty(), "cleared");
      legacyLifecycle(fresh(b));
    });

    feature("config.cors", () -> {
      var rule = Cors.newBuilder().setOrigins(List.of(Cors.Origin.of("https://a.test"), Cors.Origin.of("http", "b.test", 8080), Cors.Origin.any()))
          .setMethods(List.of(HttpMethod.GET, HttpMethod.valueOfStrict("PUT"))).setResponseHeaders(List.of("X-A")).setMaxAgeSeconds(60).build();
      Bucket b = bucket(info("cors").setCors(List.of(rule)));
      Cors got = fresh(b).getCors().get(0);
      eq(got, rule);
      eq(tuple(got.getOrigins().stream().map(Cors.Origin::getValue).toList(), got.getMethods(), got.getResponseHeaders(), got.getMaxAgeSeconds()),
          tuple(List.of("https://a.test", "http://b.test:8080", "*"), List.of(HttpMethod.GET, HttpMethod.PUT), List.of("X-A"), 60));
      b.toBuilder().setCors(List.of(got.toBuilder().setMaxAgeSeconds(5).build())).build().update();
      eq(fresh(b).getCors().get(0).getMaxAgeSeconds(), 5);
      fresh(b).toBuilder().setCors(List.of()).build().update();
      check(fresh(b).getCors() == null || fresh(b).getCors().isEmpty(), "cleared");
    });

    feature("config.website", () -> {
      Bucket b = bucket("website").toBuilder().setIndexPage("index.html").setNotFoundPage("404.html").build().update();
      eq(tuple(fresh(b).getIndexPage(), fresh(b).getNotFoundPage()), tuple("index.html", "404.html"));
      b.toBuilder().setIndexPage(null).setNotFoundPage(null).build().update();
      eq(tuple(fresh(b).getIndexPage(), fresh(b).getNotFoundPage()), tuple(null, null));
    });

    feature("config.logging", () -> {
      Bucket b = bucket(info("logging").setLogging(Logging.newBuilder().setLogBucket(PREFIX + "logs").setLogObjectPrefix("pre").build()));
      Logging got = fresh(b).getLogging();
      eq(tuple(got.getLogBucket(), got.getLogObjectPrefix()), tuple(PREFIX + "logs", "pre"));
      b.toBuilder().setLogging(got.toBuilder().setLogObjectPrefix("other").build()).build().update();
      eq(fresh(b).getLogging().getLogObjectPrefix(), "other");
      fresh(b).toBuilder().setLogging(null).build().update();
      eq(fresh(b).getLogging(), null);
    });

    feature("config.default_storage_class", () -> {
      Bucket b = bucket("defclass").toBuilder().setStorageClass(StorageClass.COLDLINE).build().update();
      eq(put(b, "o").getStorageClass(), StorageClass.COLDLINE);
    });

    feature("config.default_event_hold", () -> {
      Bucket b = bucket(info("defhold").setDefaultEventBasedHold(true));
      eq(tuple(fresh(b).getDefaultEventBasedHold(), put(b, "o").getEventBasedHold()), tuple(true, true));
    });

    feature("config.default_kms", () -> {
      Bucket b = bucket(info("defkms").setDefaultKmsKeyName(KMS));
      eq(fresh(b).getDefaultKmsKeyName(), KMS);
      check(put(b, "o").getKmsKeyName().startsWith(KMS), "kmsKeyName");
      b.toBuilder().setDefaultKmsKeyName(null).build().update();
      eq(fresh(b).getDefaultKmsKeyName(), null);
    });

    feature("config.encryption_enforcement", () -> {
      Bucket b = bucket("enforce").toBuilder().setGoogleManagedEncryptionEnforcementConfig(GoogleManagedEncryptionEnforcementConfig.of(NOT_RESTRICTED))
          .setCustomerManagedEncryptionEnforcementConfig(CustomerManagedEncryptionEnforcementConfig.of(NOT_RESTRICTED))
          .setCustomerSuppliedEncryptionEnforcementConfig(CustomerSuppliedEncryptionEnforcementConfig.of(EncryptionEnforcementRestrictionMode.valueOf("FullyRestricted"))).build().update();
      Bucket got = fresh(b);
      eq(tuple(got.getGoogleManagedEncryptionEnforcementConfig().getRestrictionMode(), got.getCustomerManagedEncryptionEnforcementConfig().getRestrictionMode(),
          got.getCustomerSuppliedEncryptionEnforcementConfig().getRestrictionMode()), tuple(NOT_RESTRICTED, NOT_RESTRICTED, FULLY_RESTRICTED));
      check(got.getGoogleManagedEncryptionEnforcementConfig().getEffectiveTime() != null && got.getCustomerManagedEncryptionEnforcementConfig().getEffectiveTime() != null
          && got.getCustomerSuppliedEncryptionEnforcementConfig().getEffectiveTime() != null, "effectiveTime");
      got.toBuilder().setGoogleManagedEncryptionEnforcementConfig(null).setCustomerManagedEncryptionEnforcementConfig(null)
          .setCustomerSuppliedEncryptionEnforcementConfig(null).build().update();
      eq(fresh(b).getCustomerSuppliedEncryptionEnforcementConfig(), null);
    });

    feature("config.retention_policy", () -> {
      Bucket b = bucket(info("retpol").setRetentionPeriodDuration(Duration.ofHours(1)));
      Bucket got = fresh(b);
      eq(tuple(got.getRetentionPeriod(), got.getRetentionPeriodDuration()), tuple(3600L, Duration.ofHours(1)));
      check(!Boolean.TRUE.equals(got.retentionPolicyIsLocked()), "not locked");
      check(got.getRetentionEffectiveTimeOffsetDateTime() != null && got.getRetentionEffectiveTime() != null, "effectiveTime");
      Blob o = put(b, "o").reload();
      check(o.getRetentionExpirationTimeOffsetDateTime().isAfter(OffsetDateTime.now()) && o.getRetentionExpirationTime() > System.currentTimeMillis(), "expiration");
      raises(403, o::delete);
      b.toBuilder().setRetentionPeriod(null).build().update();
      eq(o.delete(), true);
    });

    feature("config.retention_lock", () -> {
      Bucket b = bucket(info("retlock").setRetentionPeriod(10L));
      Bucket now = b.toBuilder().setLabels(Map.of("a", "b")).build().update();
      raises(412, () -> gcs.lockRetentionPolicy(b, BucketTargetOption.metagenerationMatch()));
      eq(now.lockRetentionPolicy(BucketTargetOption.metagenerationMatch()).retentionPolicyIsLocked(), true);
      eq(fresh(b).retentionPolicyIsLocked(), true);
      raises(403, () -> fresh(b).toBuilder().setRetentionPeriod(5L).build().update());
    });

    feature("config.object_retention", () -> {
      Bucket b = bucket(info("objret"), BucketTargetOption.enableObjectRetention(true));
      if (GRPC && fresh(b).getObjectRetention() == null) throw new Verdict("na", "enableObjectRetention and BucketInfo.getObjectRetention are only for the HTTP transport, the gRPC one ignores them");
      eq(fresh(b).getObjectRetention().getMode(), ObjectRetention.Mode.valueOfStrict("Enabled"));
    });

    feature("config.uniform_access", () -> {
      Bucket b = bucket("ubla").toBuilder().setIamConfiguration(UNIFORM).build().update();
      IamConfiguration c = fresh(b).getIamConfiguration();
      eq(tuple(c.isUniformBucketLevelAccessEnabled(), c.isBucketPolicyOnlyEnabled()), tuple(true, true));
      check(c.getUniformBucketLevelAccessLockedTimeOffsetDateTime().isAfter(OffsetDateTime.now()), "lockedTime");
      eq(tuple(c.getUniformBucketLevelAccessLockedTime(), c.getBucketPolicyOnlyLockedTime()).stream().distinct().count(), 1L);
      if (GRPC) eq(tuple(b.listAcls(), b.listDefaultAcls()), tuple(List.of(), List.of())); // reads the bucket
      else raises(400, b::listAcls);
      raises(400, () -> b.createAcl(Acl.of(User.ofAllUsers(), Role.READER)));
      Bucket old = bucket(info("bpo").setIamConfiguration(IamConfiguration.newBuilder().setIsBucketPolicyOnlyEnabled(true).build()));
      eq(fresh(old).getIamConfiguration().isUniformBucketLevelAccessEnabled(), true);
    });

    feature("config.public_access_prevention", () -> {
      Bucket b = bucket("pap");
      for (var mode : List.of(PublicAccessPrevention.ENFORCED, PublicAccessPrevention.INHERITED)) {
        fresh(b).toBuilder().setIamConfiguration(fresh(b).getIamConfiguration().toBuilder().setPublicAccessPrevention(mode).build()).build().update();
        eq(fresh(b).getIamConfiguration().getPublicAccessPrevention(), PublicAccessPrevention.parse(mode.getValue()));
      }
    });

    feature("config.autoclass", () -> {
      Bucket b = bucket(info("autoclass").setAutoclass(Autoclass.newBuilder().setEnabled(true).build()));
      eq(fresh(b).getAutoclass().getTerminalStorageClass(), StorageClass.NEARLINE);
      b.toBuilder().setAutoclass(Autoclass.newBuilder().setEnabled(true).setTerminalStorageClass(StorageClass.ARCHIVE).build()).build().update();
      Autoclass a = fresh(b).getAutoclass();
      eq(tuple(a.getEnabled(), a.getTerminalStorageClass()), tuple(true, StorageClass.ARCHIVE));
      check(a.getToggleTime() != null && a.getTerminalStorageClassUpdateTime() != null, "toggle and update time");
    });

    feature("config.rpo", () -> {
      Bucket b = bucket(info("rpo").setLocation("NAM4"));
      eq(tuple(b.getRpo(), b.getLocationType()), tuple(Rpo.DEFAULT, "dual-region"));
      b.toBuilder().setRpo(Rpo.valueOfStrict("ASYNC_TURBO")).build().update();
      eq(fresh(b).getRpo(), Rpo.ASYNC_TURBO);
    });

    feature("config.custom_placement", () -> {
      var regions = List.of("US-EAST1", "US-WEST1");
      Bucket b = fresh(bucket(info("placement").setLocation("US").setCustomPlacementConfig(CustomPlacementConfig.newBuilder().setDataLocations(regions).build())));
      eq(tuple(b.getCustomPlacementConfig().getDataLocations(), b.getLocationType()), tuple(regions, "dual-region"));
    });

    feature("config.soft_delete_policy", () -> {
      Bucket b = bucket("softpol");
      eq(b.getSoftDeletePolicy().getRetentionDuration(), Duration.ofDays(7));
      b.toBuilder().setSoftDeletePolicy(SoftDeletePolicy.newBuilder().setRetentionDuration(Duration.ofDays(10)).build()).build().update();
      SoftDeletePolicy p = fresh(b).getSoftDeletePolicy();
      eq(p.getRetentionDuration(), Duration.ofDays(10));
      check(p.getEffectiveTime() != null, "effectiveTime");
      fresh(b).toBuilder().setSoftDeletePolicy(p.toBuilder().setRetentionDuration(Duration.ZERO).build()).build().update();
      put(b, "o").delete();
      eq(names(b.list(BlobListOption.softDeleted(true))), List.of());
    });

    feature("config.hierarchical_namespace", () -> eq(fresh(hns("hns")).getHierarchicalNamespace().getEnabled(), true));

    feature("config.ip_filter", () -> {
      var vpc = IpFilter.VpcNetworkSource.newBuilder().setNetwork("projects/p/global/networks/n").setAllowedIpCidrRanges(List.of("10.0.0.0/8")).build();
      var filter = IpFilter.newBuilder().setMode("Disabled").setPublicNetworkSource(IpFilter.PublicNetworkSource.of(List.of("203.0.113.5/32")))
          .setVpcNetworkSources(List.of(vpc)).setAllowCrossOrgVpcs(true).setAllowAllServiceAgentAccess(true).build();
      Bucket b = bucket(info("ipfilter").setIpFilter(filter));
      IpFilter got = fresh(b).getIpFilter();
      eq(tuple(got.getMode(), got.getPublicNetworkSource().getAllowedIpCidrRanges(), got.getAllowCrossOrgVpcs(), got.getAllowAllServiceAgentAccess()),
          tuple("Disabled", List.of("203.0.113.5/32"), true, true));
      eq(tuple(got.getVpcNetworkSources().get(0).getNetwork(), got.getVpcNetworkSources().get(0).getAllowedIpCidrRanges()),
          tuple("projects/p/global/networks/n", List.of("10.0.0.0/8")));
      check(gcs.list(BucketListOption.prefix(b.getName()), BucketListOption.fields(BucketField.IP_FILTER)).getValues().iterator().next().getIpFilter() != null, "listed");
    });
  }

  /** The deprecated delete rules and java.util-style dates of the condition. */
  private static void legacyLifecycle(Bucket b) {
    var time = OffsetDateTime.of(2024, 1, 2, 0, 0, 0, 0, ZoneOffset.UTC);
    b.toBuilder().setDeleteRules(List.of(new AgeDeleteRule(3), new CreatedBeforeDeleteRule(time), new NumNewerVersionsDeleteRule(2), new IsLiveDeleteRule(true))).build().update();
    List<? extends DeleteRule> got = fresh(b).getDeleteRules();
    eq(got.stream().map(DeleteRule::getType).toList(),
        List.of(DeleteRule.Type.AGE, DeleteRule.Type.CREATE_BEFORE, DeleteRule.Type.NUM_NEWER_VERSIONS, DeleteRule.Type.IS_LIVE));
    var before = (CreatedBeforeDeleteRule) got.get(1);
    eq(tuple(((AgeDeleteRule) got.get(0)).getDaysToLive(), before.getTime().toLocalDate(), before.getTimeMillis(), ((NumNewerVersionsDeleteRule) got.get(2)).getNumNewerVersions(),
        ((IsLiveDeleteRule) got.get(3)).isLive()), tuple(3, time.toLocalDate(), time.toInstant().toEpochMilli(), 2, true));
    b = fresh(b);
    var day = new DateTime(true, time.toInstant().toEpochMilli(), 0);
    var c = LifecycleCondition.newBuilder().setCreatedBefore(day).setNoncurrentTimeBefore(day).setCustomTimeBefore(day).build();
    b.toBuilder().setLifecycleRules(List.of(new LifecycleRule(LifecycleAction.newLifecycleAction("Delete"), c))).build().update();
    LifecycleCondition back = fresh(b).getLifecycleRules().get(0).getCondition();
    eq(tuple(back.getCreatedBefore().getValue(), back.getNoncurrentTimeBefore().getValue(), back.getCustomTimeBefore().getValue()).stream().distinct().toList(), List.of(day.getValue()));
    eq(b.list(BlobListOption.fields(BlobField.NAME)).hasNextPage(), false);
  }
}
