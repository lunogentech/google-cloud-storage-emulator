//! Folders and storage layout, the streams of `client::Storage` that are gRPC, and what the SDK does not have.
use crate::buckets::{hierarchical, uniform};
use crate::common::*;
use crate::harness::{R, Suite, code};
use google_cloud_gax::error::rpc::Code;
use google_cloud_iam_v1::model::Binding;
use google_cloud_lro::Poller;
use google_cloud_storage::error::ReadError;
use google_cloud_storage::model::bucket::CustomPlacementConfig;
use google_cloud_storage::model::managed_folder::RapidCacheConfig;
use google_cloud_storage::model::managed_folder::rapid_cache_config::{RapidCachePolicy, rapid_cache_policy::IngestOnWrite};
use google_cloud_storage::model::{Bucket, ManagedFolder, RenameFolderMetadata};
use google_cloud_storage::model_ext::{KeyAes256, ReadRange};
use std::error::Error as _;
use std::time::Duration;

pub fn register(s: &mut Suite) {
    folders(s);
    descriptors(s);
    appendable(s);
    missing(s);
}

fn folders(s: &mut Suite) {
    s.feature("folder.crud", "", async {
        let b = bucket("folders", hierarchical()).await?;
        let name = |id: &str| format!("{b}/folders/{id}");
        let create = |id: &str| control().create_folder().set_parent(&b).set_folder_id(id);
        let read = |id: &str| control().get_folder().set_name(name(id));
        let list = async || -> google_cloud_storage::Result<Vec<String>> {
            Ok(collect(control().list_folders().set_parent(&b).set_page_size(1).by_item()).await?.into_iter().map(|f| f.name).collect())
        };
        let f = create("a/b/").set_recursive(true).send().await?;
        assert_eq!((&f.name, f.metageneration, f.create_time.is_some(), f.update_time.is_some()), (&name("a/b/"), 1, true, true));
        code(create("a/b/").send().await, Code::AlreadyExists);
        assert_eq!(read("a/b/").send().await?, f);
        code(read("a/b/").set_if_metageneration_match(9).send().await, Code::FailedPrecondition);
        assert_eq!(list().await?, [name("a/"), name("a/b/")]);
        let delete = |id: &str| control().delete_folder().set_name(name(id)).send();
        code(delete("a/").await, Code::FailedPrecondition);
        delete("a/b/").await?;
        code(read("a/b/").send().await, Code::NotFound);
        create("a/c/").send().await?;
        control().delete_folder_recursive().set_name(name("a/")).poller().until_done().await?;
        assert!(list().await?.is_empty());
        Ok(())
    });

    s.feature("folder.rename", "", async {
        let b = bucket("folder-rename", hierarchical()).await?;
        for o in ["old/x", "old/sub/y"] {
            put(storage(), &b, o, "x").await?;
        }
        let rename = |from: &str, to: &str| control().rename_folder().set_name(format!("{b}/folders/{from}")).set_destination_folder_id(to);
        assert_eq!(rename("old/", "new/").poller().until_done().await?.name, format!("{b}/folders/new/"));
        let names: Vec<_> = collect(control().list_objects().set_parent(&b).by_item()).await?.into_iter().map(|o| o.name).collect();
        assert_eq!(names, ["new/sub/y", "new/x"]);
        // The operation itself.
        let op = rename("new/", "newer/").send().await?;
        let meta = op.metadata.unwrap().to_msg::<RenameFolderMetadata>()?;
        assert_eq!((&*meta.source_folder_id, &*meta.destination_folder_id), ("new/", "newer/"));
        Ok(())
    });

    s.feature("managed_folder.crud", "", async {
        let b = bucket("managed", Bucket::new().set_iam_config(uniform())).await?;
        let name = format!("{b}/managedFolders/m/");
        let create = || control().create_managed_folder().set_parent(&b).set_managed_folder_id("m/").set_managed_folder(ManagedFolder::new()).send();
        let f = create().await?;
        assert_eq!((&f.name, f.metageneration, f.create_time.is_some()), (&name, 1, true));
        code(create().await, Code::AlreadyExists);
        let read = || control().get_managed_folder().set_name(&name).send();
        assert_eq!(read().await?, f);
        assert_eq!(collect(control().list_managed_folders().set_parent(&b).by_item()).await?, [f]);

        // The one thing that can be changed is the configuration of a cache.
        let policy = RapidCachePolicy::new().set_rapid_cache_id("us-central1-a").set_ingest_on_write(IngestOnWrite::Enabled);
        let config = RapidCacheConfig::new().set_policies([("us-central1-a", policy)]);
        let changed = ManagedFolder::new().set_name(&name).set_rapid_cache_config(config.clone());
        let change = || control().update_managed_folder().set_managed_folder(changed.clone()).set_update_mask(mask(["rapid_cache_config"]));
        code(change().set_if_metageneration_match(9).send().await, Code::FailedPrecondition);
        change().set_if_metageneration_match(1).send().await?;
        let f = read().await?;
        assert_eq!((f.rapid_cache_config, f.metageneration), (Some(config), 2));

        let mut policy = control().get_iam_policy().set_resource(&name).send().await?;
        let binding = Binding::new().set_role("roles/storage.objectViewer").set_members(["allUsers"]);
        policy.bindings.push(binding.clone());
        control().set_iam_policy().set_resource(&name).set_policy(policy).send().await?;
        assert_eq!(control().get_iam_policy().set_resource(&name).send().await?.bindings, [binding]);

        put(storage(), &b, "m/o", "x").await?;
        let delete = || control().delete_managed_folder().set_name(&name);
        code(delete().send().await, Code::FailedPrecondition);
        delete().set_allow_non_empty(true).send().await?;
        code(read().await, Code::NotFound);
        Ok(())
    });

    s.feature("folder.storage_layout", "", async {
        for (id, config, hns) in [("layout", hierarchical(), true), ("layout-flat", Bucket::new(), false)] {
            let name = format!("{}/storageLayout", bucket(id, config).await?);
            let l = control().get_storage_layout().set_name(&name).send().await?;
            assert_eq!((&l.name, &*l.location, &*l.location_type), (&name, "US", "multi-region"));
            assert_eq!(l.hierarchical_namespace.is_some_and(|h| h.enabled), hns);
        }
        Ok(())
    });
}

/// `Storage::open_object` reads any number of ranges over one stream.
fn descriptors(s: &mut Suite) {
    s.feature("download.chunked", "", async {
        let b = bucket("seek", Bucket::new()).await?;
        let o = storage().write_object(&b, "o", DATA.clone()).set_metadata([("k", "v")]).send_buffered().await?;
        let d = storage().open_object(&b, "o").with_attempt_timeout(Duration::from_secs(5)).send().await?;
        assert_eq!((d.object().generation, d.object().size, &*d.object().metadata["k"]), (o.generation, DATA.len() as i64, "v"));
        assert_eq!(d.headers()["content-type"], "application/grpc");
        // Forwards, backwards and to the end.
        for (offset, length) in [(5, 5), (2 * MB, 100_000), (0, 1), (MB + 1, 2 * MB)] {
            let end = DATA.len().min(offset + length);
            assert!(all(d.read_range(ReadRange::segment(offset as u64, length as u64)).await).await? == DATA[offset..end], "{offset}");
        }
        code(storage().open_object(&b, "missing").send().await, Code::NotFound);
        code(storage().open_object(&b, "o").set_if_generation_match(1).send().await, Code::FailedPrecondition);

        let key = KeyAes256::new(&[b'k'; 32])?;
        let g = storage().write_object(&b, "secret", "secret").set_key(key.clone()).send_buffered().await?.generation;
        code(storage().open_object(&b, "secret").send().await, Code::InvalidArgument);
        let d = storage().open_object(&b, "secret").set_generation(g).set_key(key).send().await?;
        assert_eq!(all(d.read_range(ReadRange::all()).await).await?, b"secret");
        Ok(())
    });

    s.feature("transfer.chunked_download", "parallel ranges of one ObjectDescriptor, there is no helper that splits the file", async {
        let b = bucket("parallel-ranges", Bucket::new()).await?;
        storage().write_object(&b, "o", DATA.clone()).send_buffered().await?;
        let d = storage().open_object(&b, "o").send().await?;
        let parts = (0..DATA.len()).step_by(MB / 2).map(|offset| {
            let d = d.clone();
            tokio::spawn(async move { all(d.read_range(ReadRange::segment(offset as u64, MB as u64 / 2)).await).await })
        });
        let mut data = Vec::new();
        for part in futures::future::join_all(parts).await {
            data.extend(part??);
        }
        assert!(data == *DATA);
        Ok(())
    });
    // Neither the published storage.proto nor the emulator has these methods.
    let session = async { storage().parallel_upload("projects/_/buckets/rust-segments", "o").create_session().await };
    s.grpc("transfer.chunked_upload", "Storage::parallel_upload, unstable and only with --cfg google_cloud_unstable_storage_parallel_upload (google.storage.v2.Storage/CreateObjectWriteSession, BidiWriteSegment, FinalizeObjectWriteSession)", session);

    s.feature("read.multi_range", "", async {
        let b = bucket("ranges", Bucket::new()).await?;
        storage().write_object(&b, "o", DATA.clone()).send_buffered().await?;
        let (d, head) = storage().open_object(&b, "o").send_and_read(ReadRange::head(MB as u64 + 5)).await?;
        let (middle, tail) = tokio::join!(d.read_range(ReadRange::segment(7, 3)), d.read_range(ReadRange::tail(4)));
        let (head, middle, tail) = tokio::try_join!(all(head), all(middle), all(tail))?;
        assert!(head == DATA[..MB + 5]);
        assert_eq!((&middle[..], &tail[..]), (&DATA[7..10], &b"tail"[..]));

        let e = all(d.read_range(ReadRange::offset(DATA.len() as u64 + 1)).await).await.unwrap_err();
        let Some(ReadError::UnrecoverableBidiReadInterrupt(cause)) = e.source().and_then(|e| e.downcast_ref()) else { panic!("{e:?}") };
        assert_eq!(cause.status().unwrap().code, Code::OutOfRange, "{e:?}");
        Ok(())
    });
}

const UNSTABLE: &str = "an unstable API, only with --cfg google_cloud_unstable_storage_bidi";

/// Appendable objects exist in zonal buckets only.
async fn zonal(name: &str) -> R<String> {
    let zone = CustomPlacementConfig::new().set_data_locations(["US-CENTRAL1-A"]);
    bucket(name, hierarchical().set_location("US-CENTRAL1").set_storage_class("RAPID").set_custom_placement_config(zone)).await
}

fn appendable(s: &mut Suite) {
    s.feature("append.upload", UNSTABLE, async {
        let b = zonal("append").await?;
        let mut w = storage().open_appendable_object(&b, "o").set_if_generation_match(0).set_content_type("a/b").send().await?;
        w.append(DATA.slice(..MB)).await?;
        assert_eq!((w.flush().await?, w.persisted_size()), (MB as i64, MB as i64));
        let o = stat(&b, "o").await?;
        assert_eq!((o.generation, o.size, o.finalize_time, &*o.content_type), (w.generation(), MB as i64, None, "a/b"));
        assert!(get(storage(), &b, "o").await? == DATA[..MB]);
        w.append(DATA.slice(MB..)).await?;
        let o = w.finalize().await?;
        assert_eq!((o.size, o.checksums.unwrap().crc32c), (DATA.len() as i64, Some(crc32c::crc32c(&DATA))));
        assert!(stat(&b, "o").await?.finalize_time.is_some() && get(storage(), &b, "o").await? == *DATA);

        // Opened with the first data.
        let w = storage().open_appendable_object(&b, "p").send_and_append("first").await?;
        assert_eq!(w.finalize().await?.size, 5);
        assert_eq!(get(storage(), &b, "p").await?, b"first");

        code(storage().open_appendable_object(bucket("append-not", Bucket::new()).await?, "o").send().await, Code::InvalidArgument);
        Ok(())
    });

    s.feature("append.takeover", UNSTABLE, async {
        let b = zonal("takeover").await?;
        let mut w = storage().open_appendable_object(&b, "o").send().await?;
        let g = w.generation();
        w.append("one").await?;
        assert_eq!(w.close().await?, 3);
        assert_eq!(stat(&b, "o").await?.finalize_time, None);

        let reopen = || storage().reopen_appendable_object(&b, "o", g).with_attempt_timeout(Duration::from_secs(5));
        code(reopen().set_if_metageneration_match(9).send().await, Code::FailedPrecondition);
        let mut w = reopen().send().await?;
        assert_eq!((w.persisted_size(), w.generation()), (3, g));
        w.append("two").await?;
        let o = w.finalize().await?;
        assert_eq!((o.generation, o.size, o.finalize_time.is_some()), (g, 6, true));
        assert_eq!(get(storage(), &b, "o").await?, b"onetwo");
        assert!(reopen().send().await.is_err(), "a finalized object was opened for appending");
        Ok(())
    });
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
