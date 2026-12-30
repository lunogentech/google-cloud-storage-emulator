//! Object metadata, listing, copies, generations, holds: `client::StorageControl`, which is gRPC.
use crate::buckets::hierarchical;
use crate::common::*;
use crate::harness::{R, Suite, code};
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::paginator::Paginator;
use google_cloud_storage::Result;
use google_cloud_storage::builder::storage_control::{ComposeObject, DeleteObject, ListObjects, MoveObject, RewriteObject};
use google_cloud_storage::builder_ext::RewriteObjectExt;
use google_cloud_storage::model::bucket::Versioning;
use google_cloud_storage::model::compose_object_request::{SourceObject, source_object::ObjectPreconditions};
use google_cloud_storage::model::object::{Retention, retention::Mode};
use google_cloud_storage::model::object_full_context::Type;
use google_cloud_storage::model::{Bucket, CommonObjectRequestParams, Object, ObjectContexts, ObjectCustomContextPayload};
use google_cloud_storage::model_ext::KeyAes256;
use google_cloud_wkt::Timestamp;
use std::collections::BTreeMap;
use std::time::SystemTime;

pub fn register(s: &mut Suite) {
    metadata(s);
    listing(s);
    copies(s);
    generations(s);
    holds(s);
}

fn versioned() -> Bucket {
    Bucket::new().set_versioning(Versioning::new().set_enabled(true))
}

fn contexts(custom: &[(&str, &str)]) -> ObjectContexts {
    ObjectContexts::new().set_custom(custom.iter().map(|(k, v)| (*k, ObjectCustomContextPayload::new().set_value(*v))))
}

async fn read(bucket: &str, object: &str) -> R<Vec<u8>> {
    get(storage(), bucket, object).await
}

async fn exists(bucket: &str, object: &str) -> Result<bool> {
    match control().get_object().set_bucket(bucket).set_object(object).send().await {
        Ok(_) => Ok(true),
        Err(e) if e.status().is_some_and(|s| s.code == Code::NotFound) => Ok(false),
        Err(e) => Err(e),
    }
}

fn metadata(s: &mut Suite) {
    s.feature("object.get", "no id and mediaLink in the gRPC API", async {
        let b = bucket("obj", Bucket::new()).await?;
        put(storage(), &b, "o", "hello").await?;
        let o = control().get_object().set_bucket(&b).set_object("o").send().await?;
        assert_eq!((&o.bucket, &*o.name, o.metageneration, o.size, &*o.storage_class), (&b, "o", 1, 5, "STANDARD"));
        assert!(o.generation > 0 && !o.etag.is_empty() && o.create_time.is_some() && o.update_time.is_some() && o.finalize_time.is_some(), "{o:?}");
        let sums = o.checksums.unwrap();
        assert_eq!((sums.crc32c, &sums.md5_hash[..]), (Some(crc32c::crc32c(b"hello")), &md5::compute(b"hello")[..]));
        // The ACL and the owner only come with a mask.
        assert!(o.acl.is_empty() && o.owner.is_none() && !stat(&b, "o").await?.acl.is_empty());
        Ok(())
    });

    s.feature("object.exists", "get_object with NOT_FOUND", async {
        let b = bucket("obj-exists", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        assert_eq!((exists(&b, "o").await?, exists(&b, "p").await?), (true, false));
        Ok(())
    });

    s.feature("object.update", "", async {
        let b = bucket("obj-update", Bucket::new()).await?;
        storage().write_object(&b, "o", "x").set_metadata([("old", "1")]).send_buffered().await?;
        let new = Object::new().set_content_type("x/y").set_cache_control("no-store").set_metadata([("new", "2")]);
        update(&b, "o", ["content_type", "cache_control", "metadata.new"], new).send().await?;
        let o = stat(&b, "o").await?;
        assert_eq!((&*o.content_type, &*o.cache_control, o.metageneration), ("x/y", "no-store", 2));
        assert_eq!(o.metadata, [("old".into(), "1".into()), ("new".into(), "2".into())].into());
        Ok(())
    });

    s.feature("object.metadata_remove", "", async {
        let b = bucket("obj-remove", Bucket::new()).await?;
        storage().write_object(&b, "o", "x").set_metadata([("keep", "1"), ("remove", "1")]).send_buffered().await?;
        assert_eq!(update(&b, "o", ["metadata.remove"], Object::new()).send().await?.metadata, [("keep".into(), "1".into())].into());
        update(&b, "o", ["metadata"], Object::new()).send().await?;
        assert!(stat(&b, "o").await?.metadata.is_empty());
        Ok(())
    });

    s.feature("object.precondition", "", async {
        let b = bucket("obj-cond", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        let to = |kind: &str| update(&b, "o", ["content_type"], Object::new().set_content_type(kind));
        code(to("a/b").set_if_metageneration_match(9).send().await, Code::FailedPrecondition);
        assert_eq!(to("c/d").set_if_metageneration_match(1).send().await?.content_type, "c/d");
        Ok(())
    });

    s.feature("object.storage_class", "a rewrite onto itself", async {
        let b = bucket("obj-class", Bucket::new()).await?;
        put(storage(), &b, "o", "data").await?;
        rewrite(&b, "o", &b, "o").set_destination(Object::new().set_storage_class("NEARLINE")).rewrite_until_done().await?;
        assert_eq!((&*stat(&b, "o").await?.storage_class, read(&b, "o").await?), ("NEARLINE", b"data".to_vec()));
        Ok(())
    });

    s.feature("object.custom_time", "", async {
        let b = bucket("obj-time", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        let to = |seconds: i64| update(&b, "o", ["custom_time"], Object::new().set_custom_time(Timestamp::clamp(seconds, 0))).send();
        to(1_714_979_289).await?;
        assert_eq!(stat(&b, "o").await?.custom_time, Some(Timestamp::clamp(1_714_979_289, 0)));
        assert!(to(1_714_979_000).await.unwrap_err().status().is_some());
        Ok(())
    });

    s.feature("object.contexts", "", async {
        let b = bucket("obj-ctx", Bucket::new()).await?;
        storage().write_object(&b, "o", "x").set_contexts(contexts(&[("dept", "hr"), ("tier", "1")])).send_buffered().await?;
        let values = async || -> R<BTreeMap<String, String>> {
            let custom = stat(&b, "o").await?.contexts.unwrap_or_default().custom;
            assert!(custom.values().all(|v| v.create_time.is_some() && v.update_time.is_some()), "{custom:?}");
            Ok(custom.into_iter().map(|(k, v)| (k, v.value)).collect())
        };
        let want = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<_, _>>();
        assert_eq!(values().await?, want(&[("dept", "hr"), ("tier", "1")]));
        let change = Object::new().set_contexts(contexts(&[("dept", "it")]));
        update(&b, "o", ["contexts.custom.dept", "contexts.custom.tier"], change).send().await?;
        assert_eq!(values().await?, want(&[("dept", "it")]));
        let full = control().view_object_full_context().set_name(format!("{b}/objects/o")).set_context_key("dept").send().await?;
        assert_eq!((full.r#type, &*full.key, &*full.value), (Type::Custom, "dept", "it"));
        update(&b, "o", ["contexts"], Object::new().set_contexts(contexts(&[("new", "2")]))).send().await?;
        assert_eq!(values().await?, want(&[("new", "2")]));
        update(&b, "o", ["contexts"], Object::new()).send().await?;
        assert_eq!(values().await?, want(&[]));
        Ok(())
    });

    s.feature("object.delete", "", async {
        let b = bucket("obj-delete", Bucket::new()).await?;
        put(storage(), &b, "o", "x").await?;
        delete(&b, "o").await?;
        assert!(!exists(&b, "o").await?);
        code(delete(&b, "o").await, Code::NotFound);
        Ok(())
    });

    s.feature("object.delete_precondition", "", async {
        let b = bucket("obj-delcond", Bucket::new()).await?;
        let g = put(storage(), &b, "o", "x").await?.generation;
        code(deletion(&b, "o").set_if_generation_match(1).send().await, Code::FailedPrecondition);
        assert!(exists(&b, "o").await?);
        deletion(&b, "o").set_if_generation_match(g).send().await?;
        assert!(!exists(&b, "o").await?);
        Ok(())
    });
}

fn deletion(bucket: &str, object: &str) -> DeleteObject {
    control().delete_object().set_bucket(bucket).set_object(object)
}

/// A bucket with these objects.
async fn filled<const N: usize>(name: &str, objects: [&str; N]) -> R<String> {
    let b = bucket(name, Bucket::new()).await?;
    for o in objects {
        put(storage(), &b, o, "x").await?;
    }
    Ok(b)
}

/// The names on the first page, followed by the prefixes.
async fn page(request: ListObjects) -> Result<Vec<String>> {
    let r = request.send().await?;
    Ok(r.objects.into_iter().map(|o| o.name).chain(r.prefixes.into_iter().map(|p| format!("prefix:{p}"))).collect())
}

fn listing(s: &mut Suite) {
    fn list(bucket: &str) -> ListObjects {
        control().list_objects().set_parent(bucket)
    }

    s.feature("list.all", "", async {
        let b = filled("ls", ["b", "a/z", "a", "B"]).await?;
        let names: Vec<_> = collect(list(&b).by_item()).await?.into_iter().map(|o| o.name).collect();
        assert_eq!(names, ["B", "a", "a/z", "b"]);
        Ok(())
    });

    s.feature("list.prefix", "", async {
        let b = filled("ls-prefix", ["a/1", "a/2", "ab", "b"]).await?;
        assert_eq!(page(list(&b).set_prefix("a/")).await?, ["a/1", "a/2"]);
        Ok(())
    });

    s.feature("list.delimiter", "", async {
        let b = filled("ls-delimiter", ["a", "d/1", "d/2", "d/e/3"]).await?;
        assert_eq!(page(list(&b).set_delimiter("/")).await?, ["a", "prefix:d/"]);
        assert_eq!(page(list(&b).set_delimiter("/").set_prefix("d/")).await?, ["d/1", "d/2", "prefix:d/e/"]);
        Ok(())
    });

    s.feature("list.trailing_delimiter", "", async {
        let b = filled("ls-trailing", ["dir/", "dir/x", "z"]).await?;
        assert_eq!(page(list(&b).set_delimiter("/").set_include_trailing_delimiter(true)).await?, ["dir/", "z", "prefix:dir/"]);
        Ok(())
    });

    s.feature("list.paged", "", async {
        let b = filled("ls-paged", ["a", "b", "c", "d", "e"]).await?;
        let first = list(&b).set_page_size(2).send().await?;
        assert_eq!(first.objects.iter().map(|o| &*o.name).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(page(list(&b).set_page_token(first.next_page_token)).await?, ["c", "d", "e"]);
        let (mut pages, mut sizes) = (list(&b).set_page_size(2).by_page(), Vec::new());
        while let Some(page) = pages.next().await.transpose()? {
            sizes.push(page.objects.len());
        }
        assert_eq!(sizes, [2, 2, 1]);
        Ok(())
    });

    s.feature("list.offsets", "", async {
        let b = filled("ls-offsets", ["a", "b", "c", "d"]).await?;
        assert_eq!(page(list(&b).set_lexicographic_start("b").set_lexicographic_end("d")).await?, ["b", "c"]);
        Ok(())
    });

    s.feature("list.glob", "", async {
        let b = filled("ls-glob", ["a.txt", "d/b.txt", "d/c.jpg", "d/e/f.txt"]).await?;
        assert_eq!(page(list(&b).set_match_glob("**/*.txt")).await?, ["a.txt", "d/b.txt", "d/e/f.txt"]);
        Ok(())
    });

    s.feature("list.versions", "", async {
        let b = bucket("ls-versions", versioned()).await?;
        let old = put(storage(), &b, "o", "1").await?.generation;
        let new = put(storage(), &b, "o", "2").await?.generation;
        let got = collect(list(&b).set_versions(true).by_item()).await?;
        assert_eq!(got.iter().map(|o| (o.generation, o.delete_time.is_some())).collect::<Vec<_>>(), [(old, true), (new, false)]);
        assert_eq!(collect(list(&b).by_item()).await?.len(), 1);
        Ok(())
    });

    s.feature("list.soft_deleted", "", async {
        let b = filled("ls-soft", ["o", "live"]).await?;
        delete(&b, "o").await?;
        let got = collect(list(&b).set_soft_deleted(true).by_item()).await?;
        assert!(matches!(&got[..], [o] if o.name == "o" && o.soft_delete_time.is_some() && o.hard_delete_time.is_some()), "{got:?}");
        Ok(())
    });

    s.feature("list.fields", "", async {
        let b = filled("ls-fields", ["o"]).await?;
        let got = collect(list(&b).set_read_mask(mask(["name", "size"])).by_item()).await?;
        assert_eq!(got, [Object::new().set_name("o").set_size(1)]);
        Ok(())
    });

    s.feature("list.folders_as_prefixes", "", async {
        let b = bucket("ls-folders", hierarchical()).await?;
        control().create_folder().set_parent(&b).set_folder_id("empty/").send().await?;
        assert!(page(list(&b).set_delimiter("/")).await?.is_empty());
        assert_eq!(page(list(&b).set_delimiter("/").set_include_folders_as_prefixes(true)).await?, ["prefix:empty/"]);
        Ok(())
    });

    s.feature("list.context_filter", "", async {
        let b = filled("ls-context", ["plain"]).await?;
        for (name, value) in [("yes", "v"), ("no", "w")] {
            storage().write_object(&b, name, "x").set_contexts(contexts(&[("k", value)])).send_buffered().await?;
        }
        assert_eq!(page(list(&b).set_filter("contexts.\"k\"=\"v\"")).await?, ["yes"]);
        Ok(())
    });
}

fn rewrite(source_bucket: &str, source: &str, bucket: &str, object: &str) -> RewriteObject {
    control().rewrite_object().set_source_bucket(source_bucket).set_source_object(source).set_destination_bucket(bucket).set_destination_name(object)
}

fn compose(bucket: &str, object: &str, sources: impl IntoIterator<Item = SourceObject>) -> ComposeObject {
    control().compose_object().set_destination(Object::new().set_bucket(bucket).set_name(object)).set_source_objects(sources)
}

fn copies(s: &mut Suite) {
    fn source(name: &str) -> SourceObject {
        SourceObject::new().set_name(name)
    }

    s.feature("copy.same_bucket", "", async {
        let b = bucket("copy", Bucket::new()).await?;
        let o = storage().write_object(&b, "o", "data").set_content_type("a/b").set_metadata([("k", "v")]).send_buffered().await?;
        let c = rewrite(&b, "o", &b, "c").rewrite_until_done().await?;
        assert_eq!((&*c.name, &c.content_type, &c.metadata, c.checksums), ("c", &o.content_type, &o.metadata, o.checksums));
        assert_eq!(read(&b, "c").await?, b"data");
        Ok(())
    });

    s.feature("copy.cross_bucket", "", async {
        let (from, to) = (filled("copy-from", ["o"]).await?, bucket("copy-to", Bucket::new()).await?);
        assert_eq!(rewrite(&from, "o", &to, "c").rewrite_until_done().await?.bucket, to);
        assert_eq!((read(&to, "c").await?, read(&from, "o").await?), (b"x".to_vec(), b"x".to_vec()));
        Ok(())
    });

    s.feature("copy.override_metadata", "", async {
        let b = bucket("copy-meta", Bucket::new()).await?;
        storage().write_object(&b, "o", "data").set_content_type("a/b").set_metadata([("old", "1")]).send_buffered().await?;
        rewrite(&b, "o", &b, "c").set_destination(Object::new().set_content_type("c/d").set_metadata([("new", "2")])).rewrite_until_done().await?;
        let c = stat(&b, "c").await?;
        assert_eq!((&*c.content_type, c.metadata), ("c/d", [("new".into(), "2".into())].into()));
        Ok(())
    });

    s.feature("copy.precondition", "", async {
        let b = filled("copy-cond", ["o", "c"]).await?;
        code(rewrite(&b, "o", &b, "c").set_if_generation_match(0).rewrite_until_done().await, Code::FailedPrecondition);
        code(rewrite(&b, "o", &b, "d").set_if_source_generation_match(1).rewrite_until_done().await, Code::FailedPrecondition);
        rewrite(&b, "o", &b, "d").set_if_generation_match(0).rewrite_until_done().await?;
        Ok(())
    });

    s.feature("copy.generation", "", async {
        let b = bucket("copy-gen", versioned()).await?;
        let old = put(storage(), &b, "o", "old").await?.generation;
        put(storage(), &b, "o", "new").await?;
        rewrite(&b, "o", &b, "o").set_source_generation(old).rewrite_until_done().await?;
        assert_eq!(read(&b, "o").await?, b"old");
        Ok(())
    });

    s.feature("rewrite.multi_call", "", async {
        let b = bucket("rewrite", Bucket::new()).await?;
        storage().write_object(&b, "o", DATA.clone()).send_buffered().await?;
        // Another storage class, otherwise nothing has to be moved.
        let request = |target: &str| rewrite(&b, "o", &b, target).set_max_bytes_rewritten_per_call(MB as i64).set_destination(Object::new().set_storage_class("NEARLINE"));
        let (mut token, mut steps) = (String::new(), Vec::new());
        let o = loop {
            let r = request("c").set_rewrite_token(&token).send().await?;
            assert_eq!((r.object_size, r.done), (DATA.len() as i64, r.resource.is_some()));
            steps.push(r.total_bytes_rewritten);
            match r.resource {
                Some(o) => break o,
                None => token = r.rewrite_token,
            }
        };
        assert_eq!(steps, [MB as i64, 2 * MB as i64, 3 * MB as i64, DATA.len() as i64]);
        assert_eq!((&*o.name, &*o.storage_class), ("c", "NEARLINE"));
        request("helper").rewrite_until_done().await?;
        assert!(read(&b, "c").await? == *DATA && read(&b, "helper").await? == *DATA);
        Ok(())
    });

    s.feature("compose.basic", "", async {
        let b = bucket("compose", Bucket::new()).await?;
        for (name, data) in [("a", "one"), ("b", "two")] {
            put(storage(), &b, name, data).await?;
        }
        let c = compose(&b, "c", [source("a"), source("b"), source("a")]).send().await?;
        let sums = c.checksums.unwrap();
        assert_eq!((c.component_count, c.size, sums.crc32c, sums.md5_hash.len()), (3, 9, Some(crc32c::crc32c(b"onetwoone")), 0));
        assert_eq!(read(&b, "c").await?, b"onetwoone");
        Ok(())
    });

    s.feature("compose.precondition", "", async {
        let b = bucket("compose-cond", Bucket::new()).await?;
        let g = put(storage(), &b, "a", "x").await?.generation;
        let with = |g: i64| source("a").set_object_preconditions(ObjectPreconditions::new().set_if_generation_match(g));
        code(compose(&b, "c", [with(1)]).send().await, Code::FailedPrecondition);
        let c = compose(&b, "c", [with(g).set_generation(g)]).set_if_generation_match(0).send().await?;
        code(compose(&b, "c", [with(g)]).set_if_generation_match(0).send().await, Code::FailedPrecondition);
        compose(&b, "c", [with(g)]).set_if_generation_match(c.generation).set_if_metageneration_match(1).send().await?;
        Ok(())
    });

    s.feature("compose.delete_sources", "", async {
        let b = filled("compose-delete", ["a", "b"]).await?;
        compose(&b, "c", [source("a"), source("b")]).set_delete_source_objects(true).send().await?;
        assert_eq!(page(control().list_objects().set_parent(&b)).await?, ["c"]);
        assert_eq!(read(&b, "c").await?, b"xx");
        Ok(())
    });

    s.feature("move.object", "", async {
        let b = filled("move", ["o", "taken"]).await?;
        let to = |name: &str| -> MoveObject { control().move_object().set_bucket(&b).set_source_object("o").set_destination_object(name) };
        code(to("taken").set_if_generation_match(0).send().await, Code::FailedPrecondition);
        assert_eq!(to("m").send().await?.name, "m");
        assert_eq!((exists(&b, "o").await?, read(&b, "m").await?), (false, b"x".to_vec()));
        Ok(())
    });

    let key = |byte: u8| KeyAes256::new(&[byte; 32]).unwrap();
    // For the source of a rewrite there are only the plain fields.
    fn decrypting(r: RewriteObject, key: KeyAes256) -> RewriteObject {
        let p = CommonObjectRequestParams::from(key);
        r.set_copy_source_encryption_algorithm(p.encryption_algorithm).set_copy_source_encryption_key_bytes(p.encryption_key_bytes)
            .set_copy_source_encryption_key_sha256_bytes(p.encryption_key_sha256_bytes)
    }

    let (a, z) = (key(b'a'), key(b'z'));
    s.feature("csek.rotate", "", async move {
        let b = bucket("csek-rotate", Bucket::new()).await?;
        storage().write_object(&b, "o", "secret").set_key(a.clone()).send_buffered().await?;
        let to_z = || rewrite(&b, "o", &b, "o").set_common_object_request_params(z.clone());
        code(to_z().rewrite_until_done().await, Code::InvalidArgument);
        let o = decrypting(to_z(), a.clone()).rewrite_until_done().await?;
        assert_eq!(o.customer_encryption.unwrap().key_sha256_bytes, CommonObjectRequestParams::from(z.clone()).encryption_key_sha256_bytes);
        assert_eq!(all(storage().read_object(&b, "o").set_key(z).send().await?).await?, b"secret");
        assert!(storage().read_object(&b, "o").set_key(a).send().await.is_err());
        Ok(())
    });

    let a = key(b'a');
    s.feature("csek.compose_copy", "", async move {
        let b = bucket("csek-compose", Bucket::new()).await?;
        for name in ["o", "p"] {
            storage().write_object(&b, name, name).set_key(a.clone()).send_buffered().await?;
        }
        code(compose(&b, "c", [source("o"), source("p")]).send().await, Code::InvalidArgument);
        compose(&b, "c", [source("o"), source("p")]).set_common_object_request_params(a.clone()).send().await?;
        assert_eq!(all(storage().read_object(&b, "c").set_key(a.clone()).send().await?).await?, b"op");
        decrypting(rewrite(&b, "c", &b, "plain"), a).rewrite_until_done().await?;
        assert_eq!(read(&b, "plain").await?, b"op");
        Ok(())
    });
}

fn generations(s: &mut Suite) {
    s.feature("version.lifecycle", "", async {
        let b = bucket("versions", versioned()).await?;
        let g = put(storage(), &b, "o", "old").await?.generation;
        delete(&b, "o").await?;
        code(stat(&b, "o").await, Code::NotFound);
        let archived = || control().get_object().set_bucket(&b).set_object("o").set_generation(g).send();
        assert!(archived().await?.delete_time.is_some());
        assert_eq!(all(storage().read_object(&b, "o").set_generation(g).send().await?).await?, b"old");
        deletion(&b, "o").set_generation(g).send().await?;
        code(archived().await, Code::NotFound);
        Ok(())
    });

    s.feature("soft.restore", "", async {
        let b = bucket("soft", Bucket::new()).await?;
        let g = storage().write_object(&b, "o", "data").set_content_type("a/b").send_buffered().await?.generation;
        delete(&b, "o").await?;
        let o = control().get_object().set_bucket(&b).set_object("o").set_generation(g).set_soft_deleted(true).send().await?;
        assert!(o.soft_delete_time.is_some() && o.hard_delete_time.is_some(), "{o:?}");
        let restored = control().restore_object().set_bucket(&b).set_object("o").set_generation(g).set_copy_source_acl(true).send().await?;
        assert!(restored.generation > g && restored.soft_delete_time.is_none(), "{restored:?}");
        assert_eq!((&*restored.content_type, restored.metageneration, read(&b, "o").await?), ("a/b", 1, b"data".to_vec()));
        Ok(())
    });
}

fn holds(s: &mut Suite) {
    s.feature("hold.temporary", "", async {
        let b = filled("hold", ["o"]).await?;
        let hold = |on: bool| update(&b, "o", ["temporary_hold"], Object::new().set_temporary_hold(on)).send();
        assert!(hold(true).await?.temporary_hold);
        code(delete(&b, "o").await, Code::PermissionDenied);
        assert!(!hold(false).await?.temporary_hold);
        delete(&b, "o").await?;
        Ok(())
    });

    s.feature("hold.event_based", "", async {
        let b = filled("hold-event", ["o"]).await?;
        let hold = |on: bool| update(&b, "o", ["event_based_hold"], Object::new().set_event_based_hold(on)).send();
        assert_eq!(hold(true).await?.event_based_hold, Some(true));
        code(delete(&b, "o").await, Code::PermissionDenied);
        assert!(!hold(false).await?.event_based_hold.unwrap_or_default());
        delete(&b, "o").await?;
        Ok(())
    });

    s.feature("retention.object", "", async {
        let b = create("obj-retention", Bucket::new()).set_enable_object_retention(true).send().await?.name;
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs() as i64;
        let until = |mode: Mode, hours: i64| Retention::new().set_mode(mode).set_retain_until_time(Timestamp::clamp(now + hours * 3600, 0));
        let set = |object: &'static str, r: Retention| update(&b, object, ["retention"], Object::new().set_retention(r));

        put(storage(), &b, "o", "x").await?;
        set("o", until(Mode::Unlocked, 2)).send().await?;
        let o = stat(&b, "o").await?;
        assert_eq!((&o.retention, o.retention_expire_time), (&Some(until(Mode::Unlocked, 2)), until(Mode::Unlocked, 2).retain_until_time));
        code(delete(&b, "o").await, Code::PermissionDenied);
        let remove = || update(&b, "o", ["retention"], Object::new());
        code(remove().send().await, Code::PermissionDenied);
        assert_eq!(remove().set_override_unlocked_retention(true).send().await?.retention, None);
        delete(&b, "o").await?;

        put(storage(), &b, "locked", "x").await?;
        set("locked", until(Mode::Locked, 2)).send().await?;
        code(set("locked", until(Mode::Locked, 1)).set_override_unlocked_retention(true).send().await, Code::PermissionDenied);
        assert_eq!(set("locked", until(Mode::Locked, 3)).send().await?.retention, Some(until(Mode::Locked, 3)));
        Ok(())
    });
}
