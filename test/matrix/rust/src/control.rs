//! What `client::StorageControl` and `Storage::open_object` offer: gRPC (tonic) without an HTTP alternative.
//! The requests are complete, which shows that the SDK has the option in question, but only their failure
//! is checked, see `Suite::grpc`. Also the features the SDK does not have at all.
use crate::data::HOST;
use crate::harness::{R, Suite, unreachable};
use google_cloud_auth::credentials::anonymous;
use google_cloud_gax::paginator::{ItemPaginator, Paginator};
use google_cloud_gax::retry_policy::NeverRetry;
use google_cloud_iam_v1::model::{Binding, GetPolicyOptions, Policy};
use google_cloud_storage::Error;
use google_cloud_storage::builder_ext::RewriteObjectExt;
use google_cloud_storage::client::{Storage, StorageControl};
use google_cloud_storage::model::bucket::encryption::CustomerSuppliedEncryptionEnforcementConfig;
use google_cloud_storage::model::bucket::iam_config::UniformBucketLevelAccess;
use google_cloud_storage::model::bucket::ip_filter::{PublicNetworkSource, VpcNetworkSource};
use google_cloud_storage::model::bucket::lifecycle::{Rule, rule};
use google_cloud_storage::model::bucket::*;
use google_cloud_storage::model::compose_object_request::SourceObject;
use google_cloud_storage::model::{Bucket, BucketAccessControl, Folder, ManagedFolder, Object, ObjectAccessControl, ObjectContexts};
use google_cloud_storage::model::{ObjectCustomContextPayload, object};
use google_cloud_storage::model_ext::{KeyAes256, ReadRange};
use google_cloud_type::model::{Date, Expr};
use google_cloud_wkt::{Duration, FieldMask, Timestamp};

const B: &str = "projects/_/buckets/rust-grpc";
const KMS: &str = "projects/p/locations/us/keyRings/r/cryptoKeys/k";

fn mask(path: &str) -> FieldMask {
    FieldMask::default().set_paths([path])
}

fn object() -> Object {
    Object::new().set_bucket(B).set_name("o")
}

pub async fn register(s: &mut Suite) -> R {
    let c = StorageControl::builder()
        .with_endpoint(HOST.as_str())
        .with_credentials(anonymous::Builder::new().build())
        .with_retry_policy(NeverRetry)
        .build()
        .await?;
    buckets(s, &c);
    configuration(s, &c);
    objects(s, &c);
    listing(s, &c);
    access(s, &c);
    folders(s, &c);
    descriptors(s).await?;
    missing(s);
    Ok(())
}

fn buckets(s: &mut Suite, c: &StorageControl) {
    let create = |b: Bucket| c.create_bucket().set_parent("projects/_").set_bucket_id("rust-grpc").set_bucket(b.set_project("projects/rust-project"));
    const CREATE: &str = "StorageControl::create_bucket (google.storage.v2.Storage/CreateBucket)";
    s.grpc("bucket.create", CREATE, create(Bucket::new()).send());
    s.grpc("bucket.create_options", CREATE, create(Bucket::new().set_location("EU").set_storage_class("NEARLINE").set_labels([("a", "b")])).send());
    s.grpc("bucket.create_duplicate", CREATE, create(Bucket::new()).send());
    let predefined = create(Bucket::new()).set_predefined_acl("publicRead").set_predefined_default_object_acl("authenticatedRead");
    s.grpc("bucket.create_predefined_acl", CREATE, predefined.send());
    s.grpc("config.object_retention", CREATE, create(Bucket::new()).set_enable_object_retention(true).send());
    let placement = Bucket::new().set_location("US").set_custom_placement_config(CustomPlacementConfig::new().set_data_locations(["US-EAST1", "US-WEST1"]));
    s.grpc("config.custom_placement", CREATE, create(placement).send());
    let hns = Bucket::new().set_hierarchical_namespace(HierarchicalNamespace::new().set_enabled(true)).set_iam_config(uniform());
    s.grpc("config.hierarchical_namespace", CREATE, create(hns).send());

    const GET: &str = "StorageControl::get_bucket (google.storage.v2.Storage/GetBucket)";
    s.grpc("bucket.get", GET, c.get_bucket().set_name(B).set_read_mask(mask("*")).send());
    s.grpc("bucket.missing", GET, c.get_bucket().set_name(B).send());

    const LIST: &str = "StorageControl::list_buckets (google.storage.v2.Storage/ListBuckets)";
    let list = c.list_buckets().set_parent("projects/rust-project").set_prefix("rust-");
    s.grpc("bucket.list", LIST, list.clone().send());
    s.grpc("bucket.list_paged", LIST, async move { list.set_page_size(1).by_page().next().await.transpose() });

    let stale = c.update_bucket().set_bucket(Bucket::new().set_name(B).set_labels([("a", "b")])).set_update_mask(mask("labels")).set_if_metageneration_match(99);
    s.grpc("bucket.precondition", "StorageControl::update_bucket and delete_bucket (google.storage.v2.Storage/UpdateBucket, DeleteBucket)", stale.send());
    s.grpc("bucket.delete", "StorageControl::delete_bucket (google.storage.v2.Storage/DeleteBucket)", c.delete_bucket().set_name(B).send());
    let lock = c.lock_bucket_retention_policy().set_bucket(B).set_if_metageneration_match(1);
    s.grpc("config.retention_lock", "StorageControl::lock_bucket_retention_policy (google.storage.v2.Storage/LockBucketRetentionPolicy)", lock.send());
}

fn uniform() -> IamConfig {
    IamConfig::new().set_uniform_bucket_level_access(UniformBucketLevelAccess::new().set_enabled(true))
}

fn configuration(s: &mut Suite, c: &StorageControl) {
    let date = Date::new().set_year(2024).set_month(1).set_day(2);
    let condition = rule::Condition::new()
        .set_age_days(3).set_created_before(date.clone()).set_custom_time_before(date.clone()).set_noncurrent_time_before(date)
        .set_is_live(false).set_num_newer_versions(2).set_days_since_custom_time(4).set_days_since_noncurrent_time(5)
        .set_matches_prefix(["p/"]).set_matches_suffix([".s"]).set_matches_storage_class(["NEARLINE"]);
    let action = |kind: &str| Rule::new().set_action(rule::Action::new().set_type(kind).set_storage_class("COLDLINE")).set_condition(condition.clone());
    let days = |n: i64| Duration::clamp(n * 86400, 0);
    let reader = || ObjectAccessControl::new().set_entity("user-a@b.c").set_role("READER");
    let entities = ["user-a@b.c", "group-g@b.c", "domain-b.c", "project-viewers-1", "allUsers", "allAuthenticatedUsers"];
    let acl = |entities: &[&str]| entities.iter().map(|e| BucketAccessControl::new().set_entity(*e).set_role("READER")).collect::<Vec<_>>();
    let ranges = IpFilter::new().set_mode("Disabled")
        .set_public_network_source(PublicNetworkSource::new().set_allowed_ip_cidr_ranges(["203.0.113.5/32"]))
        .set_vpc_network_sources([VpcNetworkSource::new().set_network("projects/p/global/networks/n").set_allowed_ip_cidr_ranges(["10.0.0.0/8"])]);
    let restricted = CustomerSuppliedEncryptionEnforcementConfig::new().set_restriction_mode("FullyRestricted");
    let b = Bucket::new;
    let updates = [
        ("bucket.update_labels", "labels", b().set_labels([("new", "2")])),
        ("config.versioning", "versioning", b().set_versioning(Versioning::new().set_enabled(true))),
        ("config.lifecycle", "lifecycle", b().set_lifecycle(Lifecycle::new().set_rule(["Delete", "SetStorageClass", "AbortIncompleteMultipartUpload"].map(action)))),
        ("config.cors", "cors", b().set_cors([Cors::new().set_origin(["https://a.test"]).set_method(["GET"]).set_response_header(["X-A"]).set_max_age_seconds(60)])),
        ("config.website", "website", b().set_website(Website::new().set_main_page_suffix("index.html").set_not_found_page("404.html"))),
        ("config.logging", "logging", b().set_logging(Logging::new().set_log_bucket("projects/_/buckets/rust-logs").set_log_object_prefix("pre"))),
        ("config.default_storage_class", "storage_class", b().set_storage_class("COLDLINE")),
        ("config.default_event_hold", "default_event_based_hold", b().set_default_event_based_hold(true)),
        ("config.default_kms", "encryption", b().set_encryption(Encryption::new().set_default_kms_key(KMS))),
        ("config.encryption_enforcement", "encryption", b().set_encryption(Encryption::new().set_customer_supplied_encryption_enforcement_config(restricted))),
        ("config.retention_policy", "retention_policy", b().set_retention_policy(RetentionPolicy::new().set_retention_duration(days(1)))),
        ("config.uniform_access", "iam_config", b().set_iam_config(uniform())),
        ("config.public_access_prevention", "iam_config", b().set_iam_config(IamConfig::new().set_public_access_prevention("enforced"))),
        ("config.autoclass", "autoclass", b().set_autoclass(Autoclass::new().set_enabled(true).set_terminal_storage_class("ARCHIVE"))),
        ("config.rpo", "rpo", b().set_rpo("ASYNC_TURBO")),
        ("config.soft_delete_policy", "soft_delete_policy", b().set_soft_delete_policy(SoftDeletePolicy::new().set_retention_duration(days(10)))),
        ("config.ip_filter", "ip_filter", b().set_ip_filter(ranges)),
        ("acl.bucket", "acl", b().set_acl(acl(&entities[..1]))),
        ("acl.entities", "acl", b().set_acl(acl(&entities))),
        ("acl.default_object", "default_object_acl", b().set_default_object_acl([reader()])),
    ];
    for (name, field, bucket) in updates {
        let update = c.update_bucket().set_bucket(bucket.set_name(B)).set_update_mask(mask(field));
        s.grpc(name, "StorageControl::update_bucket (google.storage.v2.Storage/UpdateBucket)", update.send());
    }
}

fn objects(s: &mut Suite, c: &StorageControl) {
    const GET: &str = "StorageControl::get_object (google.storage.v2.Storage/GetObject)";
    s.grpc("object.get", GET, c.get_object().set_bucket(B).set_object("o").set_read_mask(mask("*")).send());
    s.grpc("object.exists", GET, c.get_object().set_bucket(B).set_object("o").send());

    const UPDATE: &str = "StorageControl::update_object (google.storage.v2.Storage/UpdateObject)";
    let update = |field: &str, o: Object| c.update_object().set_object(o).set_update_mask(mask(field));
    let contexts = ObjectContexts::new().set_custom([("dept", ObjectCustomContextPayload::new().set_value("hr"))]);
    let locked = object::Retention::new().set_mode(object::retention::Mode::Locked).set_retain_until_time(Timestamp::clamp(4_000_000_000, 0));
    s.grpc("object.update", UPDATE, update("content_type", object().set_content_type("x/y")).send());
    s.grpc("object.metadata_remove", UPDATE, update("metadata.k", object()).send());
    s.grpc("object.precondition", UPDATE, update("content_type", object()).set_if_metageneration_match(9).send());
    s.grpc("object.custom_time", UPDATE, update("custom_time", object().set_custom_time(Timestamp::clamp(1, 0))).send());
    s.grpc("object.contexts", UPDATE, update("contexts", object().set_contexts(contexts)).send());
    s.grpc("hold.temporary", UPDATE, update("temporary_hold", object().set_temporary_hold(true)).send());
    s.grpc("hold.event_based", UPDATE, update("event_based_hold", object().set_event_based_hold(true)).send());
    s.grpc("retention.object", UPDATE, update("retention", object().set_retention(locked)).set_override_unlocked_retention(true).send());
    let reader = ObjectAccessControl::new().set_entity("allUsers").set_role("READER");
    s.grpc("acl.object", UPDATE, update("acl", object().set_acl([reader])).set_predefined_acl("private").send());

    const DELETE: &str = "StorageControl::delete_object (google.storage.v2.Storage/DeleteObject)";
    let delete = || c.delete_object().set_bucket(B).set_object("o");
    s.grpc("object.delete", DELETE, delete().send());
    s.grpc("object.delete_precondition", DELETE, delete().set_if_generation_match(1).send());
    s.grpc("version.lifecycle", "StorageControl::delete_object, get_object, list_objects (google.storage.v2.Storage/DeleteObject, GetObject, ListObjects)", delete().set_generation(1).send());
    let restore = c.restore_object().set_bucket(B).set_object("o").set_generation(1).set_copy_source_acl(true);
    s.grpc("soft.restore", "StorageControl::restore_object, get_object (google.storage.v2.Storage/RestoreObject, GetObject)", restore.send());

    const REWRITE: &str = "StorageControl::rewrite_object (google.storage.v2.Storage/RewriteObject)";
    let rewrite = || c.rewrite_object().set_source_bucket(B).set_source_object("o").set_destination_bucket(B).set_destination_name("c");
    s.grpc("copy.same_bucket", REWRITE, rewrite().rewrite_until_done());
    s.grpc("copy.cross_bucket", REWRITE, rewrite().set_destination_bucket("projects/_/buckets/rust-other").rewrite_until_done());
    s.grpc("copy.override_metadata", REWRITE, rewrite().set_destination(Object::new().set_content_type("c/d")).send());
    s.grpc("copy.precondition", REWRITE, rewrite().set_if_generation_match(0).send());
    s.grpc("copy.generation", REWRITE, rewrite().set_source_generation(1).send());
    s.grpc("object.storage_class", REWRITE, rewrite().set_destination(Object::new().set_storage_class("NEARLINE")).send());
    s.grpc("rewrite.multi_call", REWRITE, rewrite().set_max_bytes_rewritten_per_call(1 << 20).rewrite_until_done());
    let key = KeyAes256::new(&[b'k'; 32]).unwrap();
    s.grpc("csek.rotate", REWRITE, rewrite().set_copy_source_encryption_algorithm("AES256").set_common_object_request_params(key.clone()).send());

    const COMPOSE: &str = "StorageControl::compose_object (google.storage.v2.Storage/ComposeObject)";
    let compose = || c.compose_object().set_destination(object()).set_source_objects([SourceObject::new().set_name("a").set_generation(1)]);
    s.grpc("compose.basic", COMPOSE, compose().send());
    s.grpc("compose.precondition", COMPOSE, compose().set_if_generation_match(0).send());
    s.grpc("compose.delete_sources", COMPOSE, compose().set_delete_source_objects(true).send());
    s.grpc("csek.compose_copy", "StorageControl::compose_object, rewrite_object (google.storage.v2.Storage/ComposeObject, RewriteObject)", compose().set_common_object_request_params(key).send());
    let mv = c.move_object().set_bucket(B).set_source_object("o").set_destination_object("m");
    s.grpc("move.object", "StorageControl::move_object (google.storage.v2.Storage/MoveObject)", mv.send());
}

fn listing(s: &mut Suite, c: &StorageControl) {
    let list = || c.list_objects().set_parent(B);
    let requests = [
        ("list.all", list()),
        ("list.prefix", list().set_prefix("a/")),
        ("list.delimiter", list().set_delimiter("/")),
        ("list.trailing_delimiter", list().set_delimiter("/").set_include_trailing_delimiter(true)),
        ("list.paged", list().set_page_size(2).set_page_token("t")),
        ("list.offsets", list().set_lexicographic_start("b").set_lexicographic_end("d")),
        ("list.glob", list().set_match_glob("**/*.txt")),
        ("list.versions", list().set_versions(true)),
        ("list.soft_deleted", list().set_soft_deleted(true)),
        ("list.fields", list().set_read_mask(mask("name"))),
        ("list.folders_as_prefixes", list().set_delimiter("/").set_include_folders_as_prefixes(true)),
        ("list.context_filter", list().set_filter("contexts.\"k\"=\"v\"")),
    ];
    for (name, request) in requests {
        s.grpc(name, "StorageControl::list_objects (google.storage.v2.Storage/ListObjects)", async move { request.by_item().next().await.transpose() });
    }
}

fn access(s: &mut Suite, c: &StorageControl) {
    let binding = Binding::new().set_role("roles/storage.objectViewer").set_members(["allUsers"]);
    let conditional = binding.clone().set_condition(Expr::new().set_title("t").set_expression("resource.name.startsWith(\"x\")"));
    let set = |p: Policy| c.set_iam_policy().set_resource(B).set_policy(p);
    const IAM: &str = "StorageControl::get_iam_policy, set_iam_policy (google.storage.control.v2.StorageControl/GetIamPolicy, SetIamPolicy)";
    s.grpc("iam.get_set", IAM, c.get_iam_policy().set_resource(B).set_options(GetPolicyOptions::new().set_requested_policy_version(3)).send());
    s.grpc("iam.etag_conflict", IAM, set(Policy::new().set_bindings([binding]).set_etag("stale")).send());
    s.grpc("iam.conditions", IAM, set(Policy::new().set_version(3).set_bindings([conditional])).send());
    let test = c.test_iam_permissions().set_resource(B).set_permissions(["storage.objects.get"]);
    s.grpc("iam.test_permissions", "StorageControl::test_iam_permissions (google.storage.control.v2.StorageControl/TestIamPermissions)", test.send());
}

fn folders(s: &mut Suite, c: &StorageControl) {
    let all = c.clone();
    // One feature, several calls: all of them have to fail in the transport.
    s.grpc("folder.crud", "StorageControl::create_folder, get_folder, list_folders, delete_folder, delete_folder_recursive, get_storage_layout (google.storage.control.v2.StorageControl/CreateFolder, GetFolder, ListFolders, DeleteFolder, DeleteFolderRecursive, GetStorageLayout)", async move {
        reached(all.get_folder().set_name(format!("{B}/folders/f/")).send().await)?;
        reached(all.list_folders().set_parent(B).by_item().next().await.transpose())?;
        reached(all.get_storage_layout().set_name(format!("{B}/storageLayout")).send().await)?;
        reached(all.delete_folder_recursive().set_name(format!("{B}/folders/f/")).send().await)?;
        reached(all.delete_folder().set_name(format!("{B}/folders/f/")).send().await)?;
        all.create_folder().set_parent(B).set_folder_id("f/").set_folder(Folder::new()).set_recursive(true).send().await.map(drop)
    });
    let rename = c.rename_folder().set_name(format!("{B}/folders/f/")).set_destination_folder_id("g/");
    s.grpc("folder.rename", "StorageControl::rename_folder, get_operation (google.storage.control.v2.StorageControl/RenameFolder, google.longrunning.Operations/GetOperation)", rename.send());
    let all = c.clone();
    s.grpc("managed_folder.crud", "StorageControl::create_managed_folder, get_managed_folder, list_managed_folders, update_managed_folder, delete_managed_folder (google.storage.control.v2.StorageControl/CreateManagedFolder, GetManagedFolder, ListManagedFolders, UpdateManagedFolder, DeleteManagedFolder)", async move {
        reached(all.get_managed_folder().set_name(format!("{B}/managedFolders/f/")).send().await)?;
        reached(all.list_managed_folders().set_parent(B).by_item().next().await.transpose())?;
        let folder = ManagedFolder::new().set_name(format!("{B}/managedFolders/f/"));
        reached(all.update_managed_folder().set_managed_folder(folder).set_update_mask(mask("*")).send().await)?;
        reached(all.delete_managed_folder().set_name(format!("{B}/managedFolders/f/")).send().await)?;
        all.create_managed_folder().set_parent(B).set_managed_folder_id("f/").set_managed_folder(ManagedFolder::new()).send().await.map(drop)
    });
}

/// Ends the probe unless the call failed in the transport.
fn reached<T>(result: Result<T, Error>) -> Result<(), Error> {
    match result {
        Err(e) if unreachable(&e) => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(Error::ser("the call succeeded")),
    }
}

/// `Storage::open_object` is the seekable reader of the data client, and the one part of it that is gRPC.
async fn descriptors(s: &mut Suite) -> R {
    let c = Storage::builder().with_endpoint(HOST.as_str()).with_credentials(anonymous::Builder::new().build()).with_retry_policy(NeverRetry).build().await?;
    const OPEN: &str = "Storage::open_object and ObjectDescriptor::read_range (google.storage.v2.Storage/BidiReadObject)";
    let open = c.open_object(B, "o").with_attempt_timeout(std::time::Duration::from_secs(5));
    let seek = open.clone();
    s.grpc("download.chunked", OPEN, async move {
        let descriptor = seek.send().await?;
        Ok((descriptor.read_range(ReadRange::segment(5, 5)).await, descriptor.object(), descriptor.headers()))
    });
    s.grpc("transfer.chunked_download", OPEN, open.send_and_read(ReadRange::head(5)));
    // Behind --cfg google_cloud_unstable_storage_parallel_upload, so there is nothing to call in a normal build.
    s.blocked("transfer.chunked_upload", "grpc: Storage::parallel_upload, an unstable API (google.storage.v2.Storage/CreateObjectWriteSession, BidiWriteSegment, FinalizeObjectWriteSession)");
    Ok(())
}

fn missing(s: &mut Suite) {
    s.na("bucket.soft_deleted", "no soft_deleted in ListBucketsRequest, no generation in GetBucketRequest, no restore call for buckets");
    s.na("notification.crud", "no notification calls in Storage or StorageControl");
    s.na("hmac.crud", "no HMAC key calls in Storage or StorageControl");
    s.na("project.service_account", "no service account call in Storage or StorageControl");
    s.na("batch.requests", "no batch support");
    s.na("transfer.upload_many", "no helper for several files");
    s.na("transfer.download_many", "no helper for several files");
}
