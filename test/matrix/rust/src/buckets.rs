//! Buckets, their configuration, ACLs and IAM: `client::StorageControl`, which is gRPC.
use crate::common::*;
use crate::harness::{Suite, code};
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::paginator::Paginator;
use google_cloud_iam_v1::model::{Binding, GetPolicyOptions, Policy};
use google_cloud_storage::Result;
use google_cloud_storage::model::bucket::encryption::{
    CustomerManagedEncryptionEnforcementConfig, CustomerSuppliedEncryptionEnforcementConfig, GoogleManagedEncryptionEnforcementConfig,
};
use google_cloud_storage::model::bucket::iam_config::UniformBucketLevelAccess;
use google_cloud_storage::model::bucket::ip_filter::{PublicNetworkSource, VpcNetworkSource};
use google_cloud_storage::model::bucket::lifecycle::{Rule, rule};
use google_cloud_storage::model::bucket::*;
use google_cloud_storage::model::{Bucket, BucketAccessControl, Object, ObjectAccessControl};
use google_cloud_type::model::{Date, Expr};
use google_cloud_wkt::Duration;

const VIEWER: &str = "roles/storage.objectViewer";

pub fn register(s: &mut Suite) {
    buckets(s);
    configuration(s);
    protection(s);
    acls(s);
    iam(s);
}

async fn read(bucket: &str) -> Result<Bucket> {
    control().get_bucket().set_name(bucket).set_read_mask(mask(["*"])).send().await
}

/// Replaces some fields and reads the bucket back.
async fn set<const N: usize>(bucket: &str, fields: [&str; N], config: Bucket) -> Result<Bucket> {
    control().update_bucket().set_bucket(config.set_name(bucket)).set_update_mask(mask(fields)).send().await?;
    read(bucket).await
}

pub fn uniform() -> IamConfig {
    IamConfig::new().set_uniform_bucket_level_access(UniformBucketLevelAccess::new().set_enabled(true))
}

/// A hierarchical namespace, which needs uniform access.
pub fn hierarchical() -> Bucket {
    Bucket::new().set_hierarchical_namespace(HierarchicalNamespace::new().set_enabled(true)).set_iam_config(uniform())
}

fn days(n: i64) -> Duration {
    Duration::clamp(n * 86400, 0)
}

fn buckets(s: &mut Suite) {
    s.feature("bucket.create", "", async {
        let b = create("create", Bucket::new()).send().await?;
        assert_eq!((&*b.name, &*b.bucket_id), ("projects/_/buckets/rust-create", "rust-create"));
        assert_eq!((&*b.location, &*b.storage_class, b.metageneration), ("US", "STANDARD", 1));
        Ok(())
    });

    s.feature("bucket.create_options", "", async {
        let b = bucket("options", Bucket::new().set_location("EU").set_storage_class("NEARLINE").set_labels([("a", "b")])).await?;
        let b = read(&b).await?;
        assert_eq!((&*b.location, &*b.location_type, &*b.storage_class), ("EU", "multi-region", "NEARLINE"));
        assert_eq!(b.labels, [("a".into(), "b".into())].into());
        Ok(())
    });

    s.feature("bucket.create_duplicate", "", async {
        bucket("twice", Bucket::new()).await?;
        code(create("twice", Bucket::new()).send().await, Code::AlreadyExists);
        Ok(())
    });

    s.feature("bucket.create_predefined_acl", "", async {
        create("predefined", Bucket::new()).set_predefined_acl("publicRead").set_predefined_default_object_acl("authenticatedRead").send().await?;
        let b = read("projects/_/buckets/rust-predefined").await?;
        assert!(b.acl.iter().any(|a| a.entity == "allUsers" && a.role == "READER"), "{:?}", b.acl);
        assert!(b.default_object_acl.iter().any(|a| a.entity == "allAuthenticatedUsers" && a.role == "READER"), "{:?}", b.default_object_acl);
        Ok(())
    });

    s.feature("bucket.get", "", async {
        let name = bucket("get", Bucket::new()).await?;
        let b = control().get_bucket().set_name(&name).send().await?;
        assert_eq!((&b.name, &*b.bucket_id), (&name, "rust-get"));
        assert!(b.create_time.is_some() && b.update_time.is_some() && !b.etag.is_empty(), "{b:?}");
        b.project.strip_prefix("projects/").unwrap().parse::<u64>()?;
        // Only what is asked for.
        let b = control().get_bucket().set_name(&name).set_read_mask(mask(["location"])).send().await?;
        assert_eq!(b, Bucket::new().set_location("US"));
        Ok(())
    });

    s.feature("bucket.missing", "", async {
        code(control().get_bucket().set_name("projects/_/buckets/rust-missing").send().await, Code::NotFound);
        Ok(())
    });

    s.feature("bucket.list", "", async {
        for name in ["list-b", "list-a", "listed"] {
            bucket(name, Bucket::new()).await?;
        }
        let list = |parent: &str| control().list_buckets().set_parent(parent).set_prefix("rust-list-").by_item();
        let ids: Vec<_> = collect(list("projects/rust-project")).await?.into_iter().map(|b| b.bucket_id).collect();
        assert_eq!(ids, ["rust-list-a", "rust-list-b"]);
        assert!(collect(list("projects/rust-other-project")).await?.is_empty());
        Ok(())
    });

    s.feature("bucket.list_paged", "", async {
        for name in ["paged-1", "paged-2", "paged-3"] {
            bucket(name, Bucket::new()).await?;
        }
        let list = || control().list_buckets().set_parent("projects/rust-project").set_prefix("rust-paged-").set_page_size(1);
        let mut pages = list().by_page();
        let mut ids = Vec::new();
        while let Some(page) = pages.next().await.transpose()? {
            assert!(page.buckets.len() <= 1, "{page:?}");
            ids.extend(page.buckets.into_iter().map(|b| b.bucket_id));
        }
        assert_eq!(ids, ["rust-paged-1", "rust-paged-2", "rust-paged-3"]);
        assert_eq!(collect(list().by_item()).await?.len(), 3);
        Ok(())
    });

    s.feature("bucket.update_labels", "", async {
        let b = bucket("labels", Bucket::new().set_labels([("change", "1"), ("remove", "1"), ("keep", "1")])).await?;
        // Masked, but without a value: removed.
        let got = set(&b, ["labels.change", "labels.remove", "labels.new"], Bucket::new().set_labels([("change", "2"), ("new", "2")])).await?;
        assert_eq!(got.labels, [("change", "2"), ("keep", "1"), ("new", "2")].map(|(k, v)| (k.into(), v.into())).into());
        assert_eq!(set(&b, ["labels"], Bucket::new().set_labels([("only", "3")])).await?.labels, [("only".into(), "3".into())].into());
        Ok(())
    });

    s.feature("bucket.precondition", "", async {
        let b = bucket("precondition", Bucket::new()).await?;
        let update = |metageneration: i64| {
            let labeled = Bucket::new().set_name(&b).set_labels([("a", "b")]);
            control().update_bucket().set_bucket(labeled).set_update_mask(mask(["labels"])).set_if_metageneration_match(metageneration).send()
        };
        code(update(99).await, Code::FailedPrecondition);
        assert_eq!(update(1).await?.metageneration, 2);
        let delete = |metageneration: i64| control().delete_bucket().set_name(&b).set_if_metageneration_match(metageneration).send();
        code(delete(1).await, Code::FailedPrecondition);
        delete(2).await?;
        Ok(())
    });

    s.feature("bucket.delete", "a bucket with objects: FAILED_PRECONDITION", async {
        let b = bucket("delete", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        code(control().delete_bucket().set_name(&b).send().await, Code::FailedPrecondition);
        delete(&b, "o").await?;
        control().delete_bucket().set_name(&b).send().await?;
        code(read(&b).await, Code::NotFound);
        Ok(())
    });
}

fn configuration(s: &mut Suite) {
    s.feature("config.versioning", "", async {
        let b = bucket("versioning", Bucket::new()).await?;
        let versioning = |on: bool| Bucket::new().set_versioning(Versioning::new().set_enabled(on));
        assert!(set(&b, ["versioning"], versioning(true)).await?.versioning.unwrap().enabled);
        assert!(!set(&b, ["versioning"], versioning(false)).await?.versioning.unwrap_or_default().enabled);
        Ok(())
    });

    s.feature("config.lifecycle", "", async {
        let b = bucket("lifecycle", Bucket::new()).await?;
        let date = Date::new().set_year(2024).set_month(1).set_day(2);
        let named = rule::Condition::new().set_age_days(3).set_matches_prefix(["p/"]).set_matches_suffix([".s"]);
        let full = named.clone()
            .set_created_before(date.clone()).set_custom_time_before(date.clone()).set_noncurrent_time_before(date)
            .set_is_live(false).set_num_newer_versions(2).set_days_since_custom_time(4).set_days_since_noncurrent_time(5)
            .set_matches_storage_class(["NEARLINE"]);
        let live = rule::Condition::new().set_age_days(0).set_is_live(true);
        let action = |kind: &str| rule::Action::new().set_type(kind);
        let rules = Lifecycle::new().set_rule([
            Rule::new().set_action(action("Delete")).set_condition(full),
            Rule::new().set_action(action("SetStorageClass").set_storage_class("COLDLINE")).set_condition(live),
            Rule::new().set_action(action("AbortIncompleteMultipartUpload")).set_condition(named),
        ]);
        assert_eq!(set(&b, ["lifecycle"], Bucket::new().set_lifecycle(rules.clone())).await?.lifecycle, Some(rules));
        assert!(set(&b, ["lifecycle"], Bucket::new()).await?.lifecycle.unwrap_or_default().rule.is_empty());
        Ok(())
    });

    s.feature("config.cors", "", async {
        let b = bucket("cors", Bucket::new()).await?;
        let cors = [Cors::new().set_origin(["https://a.test"]).set_method(["GET", "PUT"]).set_response_header(["X-A"]).set_max_age_seconds(60)];
        assert_eq!(set(&b, ["cors"], Bucket::new().set_cors(cors.clone())).await?.cors, cors);
        assert_eq!(set(&b, ["cors"], Bucket::new()).await?.cors, []);
        Ok(())
    });

    s.feature("config.website", "", async {
        let b = bucket("website", Bucket::new()).await?;
        let website = Website::new().set_main_page_suffix("index.html").set_not_found_page("404.html");
        assert_eq!(set(&b, ["website"], Bucket::new().set_website(website.clone())).await?.website, Some(website));
        Ok(())
    });

    s.feature("config.logging", "", async {
        let b = bucket("logging", Bucket::new()).await?;
        let logging = Logging::new().set_log_bucket(&b).set_log_object_prefix("pre");
        assert_eq!(set(&b, ["logging"], Bucket::new().set_logging(logging.clone())).await?.logging, Some(logging));
        Ok(())
    });

    s.feature("config.default_storage_class", "", async {
        let b = bucket("class", Bucket::new()).await?;
        assert_eq!(set(&b, ["storage_class"], Bucket::new().set_storage_class("COLDLINE")).await?.storage_class, "COLDLINE");
        put(storage(), &b, "o", "x").await?;
        assert_eq!(stat(&b, "o").await?.storage_class, "COLDLINE");
        Ok(())
    });

    s.feature("config.default_event_hold", "", async {
        let b = bucket("event-hold", Bucket::new()).await?;
        assert!(set(&b, ["default_event_based_hold"], Bucket::new().set_default_event_based_hold(true)).await?.default_event_based_hold);
        put(storage(), &b, "o", "x").await?;
        assert_eq!(stat(&b, "o").await?.event_based_hold, Some(true));
        Ok(())
    });

    s.feature("config.default_kms", "", async {
        let b = bucket("kms", Bucket::new()).await?;
        let encryption = Encryption::new().set_default_kms_key(KMS);
        assert_eq!(set(&b, ["encryption"], Bucket::new().set_encryption(encryption)).await?.encryption.unwrap().default_kms_key, KMS);
        put(storage(), &b, "o", "x").await?;
        let key = stat(&b, "o").await?.kms_key;
        assert!(key.starts_with(KMS), "{key}");
        Ok(())
    });

    s.feature("config.encryption_enforcement", "", async {
        let b = bucket("enforcement", Bucket::new()).await?;
        let modes = Encryption::new()
            .set_google_managed_encryption_enforcement_config(GoogleManagedEncryptionEnforcementConfig::new().set_restriction_mode("NotRestricted"))
            .set_customer_managed_encryption_enforcement_config(CustomerManagedEncryptionEnforcementConfig::new().set_restriction_mode("NotRestricted"))
            .set_customer_supplied_encryption_enforcement_config(CustomerSuppliedEncryptionEnforcementConfig::new().set_restriction_mode("FullyRestricted"));
        let got = set(&b, ["encryption"], Bucket::new().set_encryption(modes)).await?.encryption.unwrap();
        let google = got.google_managed_encryption_enforcement_config.unwrap();
        let managed = got.customer_managed_encryption_enforcement_config.unwrap();
        let supplied = got.customer_supplied_encryption_enforcement_config.unwrap();
        let modes = [&google.restriction_mode, &managed.restriction_mode, &supplied.restriction_mode].map(|m| m.as_deref().unwrap());
        assert_eq!(modes, ["NotRestricted", "NotRestricted", "FullyRestricted"]);
        assert!(google.effective_time.is_some() && managed.effective_time.is_some() && supplied.effective_time.is_some());
        Ok(())
    });

    s.feature("config.autoclass", "", async {
        let b = bucket("autoclass", Bucket::new()).await?;
        let autoclass = Autoclass::new().set_enabled(true).set_terminal_storage_class("ARCHIVE");
        let got = set(&b, ["autoclass"], Bucket::new().set_autoclass(autoclass)).await?.autoclass.unwrap();
        assert_eq!((got.enabled, got.terminal_storage_class.as_deref()), (true, Some("ARCHIVE")));
        assert!(got.toggle_time.is_some() && got.terminal_storage_class_update_time.is_some(), "{got:?}");
        Ok(())
    });

    s.feature("config.rpo", "", async {
        let b = bucket("rpo", Bucket::new().set_location("NAM4")).await?;
        let before = read(&b).await?;
        assert_eq!((&*before.location_type, &*before.rpo), ("dual-region", "DEFAULT"));
        assert_eq!(set(&b, ["rpo"], Bucket::new().set_rpo("ASYNC_TURBO")).await?.rpo, "ASYNC_TURBO");
        Ok(())
    });

    s.feature("config.custom_placement", "", async {
        let placement = CustomPlacementConfig::new().set_data_locations(["US-EAST1", "US-WEST1"]);
        let b = bucket("placement", Bucket::new().set_location("US").set_custom_placement_config(placement.clone())).await?;
        let b = read(&b).await?;
        assert_eq!((b.custom_placement_config, &*b.location_type), (Some(placement), "dual-region"));
        Ok(())
    });

    s.feature("config.hierarchical_namespace", "", async {
        let b = read(&bucket("hns", hierarchical()).await?).await?;
        assert!(b.hierarchical_namespace.unwrap().enabled && b.iam_config.unwrap().uniform_bucket_level_access.unwrap().enabled);
        Ok(())
    });

    s.feature("config.ip_filter", "", async {
        let b = bucket("ip-filter", Bucket::new()).await?;
        let filter = IpFilter::new().set_mode("Disabled")
            .set_public_network_source(PublicNetworkSource::new().set_allowed_ip_cidr_ranges(["203.0.113.5/32"]))
            .set_vpc_network_sources([VpcNetworkSource::new().set_network("projects/p/global/networks/n").set_allowed_ip_cidr_ranges(["10.0.0.0/8"])]);
        assert_eq!(set(&b, ["ip_filter"], Bucket::new().set_ip_filter(filter.clone())).await?.ip_filter, Some(filter));
        Ok(())
    });
}

fn protection(s: &mut Suite) {
    s.feature("config.retention_policy", "", async {
        let b = bucket("retention", Bucket::new()).await?;
        let policy = RetentionPolicy::new().set_retention_duration(days(1));
        let got = set(&b, ["retention_policy"], Bucket::new().set_retention_policy(policy)).await?.retention_policy.unwrap();
        assert_eq!((got.retention_duration, got.is_locked), (Some(days(1)), false));
        assert!(got.effective_time.is_some(), "{got:?}");
        put(storage(), &b, "o", "x").await?;
        assert!(stat(&b, "o").await?.retention_expire_time.is_some());
        code(delete(&b, "o").await, Code::PermissionDenied);
        assert_eq!(set(&b, ["retention_policy"], Bucket::new()).await?.retention_policy, None);
        delete(&b, "o").await?;
        Ok(())
    });

    s.feature("config.retention_lock", "", async {
        let policy = |n: i64| Bucket::new().set_retention_policy(RetentionPolicy::new().set_retention_duration(days(n)));
        let b = bucket("lock", policy(2)).await?;
        let lock = |metageneration: i64| control().lock_bucket_retention_policy().set_bucket(&b).set_if_metageneration_match(metageneration).send();
        code(lock(9).await, Code::FailedPrecondition);
        assert!(lock(1).await?.retention_policy.unwrap().is_locked);
        code(set(&b, ["retention_policy"], policy(1)).await, Code::PermissionDenied);
        code(set(&b, ["retention_policy"], Bucket::new()).await, Code::PermissionDenied);
        let got = set(&b, ["retention_policy"], policy(3)).await?.retention_policy.unwrap();
        assert_eq!((got.retention_duration, got.is_locked), (Some(days(3)), true));
        Ok(())
    });

    s.feature("config.object_retention", "", async {
        let b = create("object-retention", Bucket::new()).set_enable_object_retention(true).send().await?;
        assert!(read(&b.name).await?.object_retention.unwrap().enabled);
        Ok(())
    });

    s.feature("config.uniform_access", "", async {
        let b = bucket("uniform", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        let got = set(&b, ["iam_config.uniform_bucket_level_access"], Bucket::new().set_iam_config(uniform())).await?;
        let access = got.iam_config.unwrap().uniform_bucket_level_access.unwrap();
        assert!(access.enabled && access.lock_time.is_some(), "{access:?}");
        let public = Bucket::new().set_acl([BucketAccessControl::new().set_entity("allUsers").set_role("READER")]);
        code(set(&b, ["acl"], public).await, Code::InvalidArgument);
        let public = Object::new().set_acl([ObjectAccessControl::new().set_entity("allUsers").set_role("READER")]);
        code(update(&b, "o", ["acl"], public).send().await, Code::InvalidArgument);
        Ok(())
    });

    s.feature("config.public_access_prevention", "", async {
        let b = bucket("pap", Bucket::new()).await?;
        for mode in ["enforced", "inherited"] {
            let config = Bucket::new().set_iam_config(IamConfig::new().set_public_access_prevention(mode));
            assert_eq!(set(&b, ["iam_config.public_access_prevention"], config).await?.iam_config.unwrap().public_access_prevention, mode);
        }
        Ok(())
    });

    s.feature("config.soft_delete_policy", "", async {
        let b = bucket("soft-policy", Bucket::new()).await?;
        let policy = read(&b).await?.soft_delete_policy.unwrap();
        assert_eq!((policy.retention_duration, policy.effective_time.is_some()), (Some(days(7)), true));
        for n in [10, 0] {
            let policy = SoftDeletePolicy::new().set_retention_duration(days(n));
            let got = set(&b, ["soft_delete_policy"], Bucket::new().set_soft_delete_policy(policy)).await?;
            assert_eq!(got.soft_delete_policy.unwrap().retention_duration, Some(days(n)));
        }
        let g = put(storage(), &b, "o", "x").await?.generation;
        delete(&b, "o").await?;
        let gone = control().get_object().set_bucket(&b).set_object("o").set_generation(g).set_soft_deleted(true).send().await;
        assert!(gone.is_err(), "{gone:?}");
        Ok(())
    });
}

fn acls(s: &mut Suite) {
    fn entry(entity: &str, role: &str) -> BucketAccessControl {
        BucketAccessControl::new().set_entity(entity).set_role(role)
    }
    fn object_entry(entity: &str, role: &str) -> ObjectAccessControl {
        ObjectAccessControl::new().set_entity(entity).set_role(role)
    }
    const JOE: &str = "user-joe@example.com";

    s.feature("acl.bucket", "no calls for single entries, the list is replaced", async {
        let b = bucket("acl", Bucket::new()).await?;
        let before = read(&b).await?.acl;
        assert!(!before.is_empty());
        for role in ["READER", "WRITER"] {
            let acl = before.iter().cloned().chain([entry(JOE, role)]);
            let got = set(&b, ["acl"], Bucket::new().set_acl(acl)).await?.acl;
            assert_eq!(got.len(), before.len() + 1, "{got:?}");
            let joe = got.into_iter().find(|a| a.entity == JOE).unwrap();
            assert_eq!((&*joe.role, &*joe.email), (role, "joe@example.com"));
        }
        assert_eq!(set(&b, ["acl"], Bucket::new().set_acl(before.clone())).await?.acl.len(), before.len());
        Ok(())
    });

    s.feature("acl.default_object", "", async {
        let b = bucket("acl-default", Bucket::new()).await?;
        let got = set(&b, ["default_object_acl"], Bucket::new().set_default_object_acl([object_entry(JOE, "READER")])).await?.default_object_acl;
        assert!(matches!(&got[..], [a] if a.entity == JOE && a.role == "READER"), "{got:?}");
        put(storage(), &b, "o", "x").await?;
        let acl = stat(&b, "o").await?.acl;
        assert!(acl.iter().any(|a| a.entity == JOE && a.role == "READER"), "{acl:?}");
        Ok(())
    });

    s.feature("acl.object", "no calls for single entries, the list is replaced", async {
        let b = bucket("acl-object", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        let before = stat(&b, "o").await?.acl;
        for role in ["READER", "OWNER"] {
            let acl = before.iter().cloned().chain([object_entry(JOE, role)]);
            update(&b, "o", ["acl"], Object::new().set_acl(acl)).send().await?;
            let got = stat(&b, "o").await?.acl;
            assert_eq!(got.len(), before.len() + 1, "{got:?}");
            assert!(got.iter().any(|a| a.entity == JOE && a.role == role), "{got:?}");
        }
        update(&b, "o", ["acl"], Object::new().set_acl(before.clone())).send().await?;
        assert_eq!(stat(&b, "o").await?.acl.len(), before.len());
        for (predefined, public) in [("publicRead", true), ("private", false)] {
            update(&b, "o", ["acl"], Object::new()).set_predefined_acl(predefined).send().await?;
            assert_eq!(stat(&b, "o").await?.acl.iter().any(|a| a.entity == "allUsers"), public, "{predefined}");
        }
        Ok(())
    });

    s.feature("acl.entities", "", async {
        let b = bucket("acl-entities", Bucket::new()).await?;
        let before = read(&b).await?.acl;
        let team = before.iter().filter_map(|a| a.project_team.as_ref()).next().expect("no project team in the default ACL");
        let viewers = format!("project-viewers-{}", team.project_number);
        let entities = ["user-u@b.c", "group-g@b.c", "domain-b.c", &viewers, "allUsers", "allAuthenticatedUsers"];
        let got = set(&b, ["acl"], Bucket::new().set_acl(entities.map(|e| entry(e, "READER")))).await?.acl;
        // The entity of a project can come back with its number, or with its ID as entity_alt.
        let find = |e: &str| got.iter().find(|a| a.entity == e || a.entity_alt == e).unwrap_or_else(|| panic!("no {e} in {got:?}"));
        assert!(entities.iter().all(|e| find(e).role == "READER"), "{got:?}");
        assert_eq!((&*find("user-u@b.c").email, &*find("group-g@b.c").email, &*find("domain-b.c").domain), ("u@b.c", "g@b.c", "b.c"));
        assert_eq!(find(&viewers).project_team.as_ref().unwrap().team, "viewers");
        Ok(())
    });
}

fn iam(s: &mut Suite) {
    async fn policy(bucket: &str) -> Result<Policy> {
        control().get_iam_policy().set_resource(bucket).set_options(GetPolicyOptions::new().set_requested_policy_version(3)).send().await
    }
    async fn add(bucket: &str, mut policy: Policy, binding: Binding) -> Result<Policy> {
        policy.bindings.push(binding);
        control().set_iam_policy().set_resource(bucket).set_policy(policy).send().await
    }
    fn viewers(member: &str) -> Binding {
        Binding::new().set_role(VIEWER).set_members([member])
    }

    s.feature("iam.get_set", "", async {
        let b = bucket("iam", Bucket::new()).await?;
        let before = policy(&b).await?;
        assert!(!before.etag.is_empty() && !before.bindings.iter().any(|x| x.role == VIEWER), "{before:?}");
        let written = add(&b, before.clone(), viewers("allUsers")).await?;
        let after = policy(&b).await?;
        assert_eq!((after.bindings.len(), &after.etag), (before.bindings.len() + 1, &written.etag));
        assert!(after.bindings.contains(&viewers("allUsers")), "{after:?}");
        Ok(())
    });

    s.feature("iam.etag_conflict", "", async {
        let b = bucket("iam-etag", Bucket::new()).await?;
        let stale = policy(&b).await?;
        add(&b, stale.clone(), viewers("allUsers")).await?;
        code(add(&b, stale, viewers("allAuthenticatedUsers")).await, Code::FailedPrecondition);
        Ok(())
    });

    s.feature("iam.conditions", "", async {
        let b = bucket("iam-condition", Bucket::new().set_iam_config(uniform())).await?;
        let condition = Expr::new().set_title("t").set_description("d").set_expression("resource.name.startsWith(\"x\")");
        let conditional = viewers("user:a@b.c").set_condition(condition);
        add(&b, policy(&b).await?.set_version(3), conditional.clone()).await?;
        let got = policy(&b).await?;
        assert!(got.version == 3 && got.bindings.contains(&conditional), "{got:?}");
        Ok(())
    });

    s.feature("iam.test_permissions", "", async {
        let b = bucket("iam-test", Bucket::new()).await?;
        let asked = ["storage.buckets.get", "storage.objects.create"];
        let got = control().test_iam_permissions().set_resource(&b).set_permissions(asked).send().await?;
        assert_eq!(got.permissions, asked);
        Ok(())
    });
}
