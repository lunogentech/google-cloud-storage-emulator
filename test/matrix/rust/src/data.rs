//! Uploads, downloads, URL signing and client behaviour: everything `client::Storage` does over HTTP.
use crate::harness::{R, Suite, status};
use bytes::Bytes;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use futures::StreamExt;
use google_cloud_auth::credentials::{anonymous, service_account};
use google_cloud_auth::signer::Signer;
use google_cloud_gax::error::rpc::StatusDetails;
use google_cloud_gax::exponential_backoff::{ExponentialBackoff, ExponentialBackoffBuilder};
use google_cloud_gax::retry_policy::{NeverRetry, RetryPolicyExt};
use google_cloud_gax::retry_throttler::CircuitBreaker;
use google_cloud_storage::Error;
use google_cloud_storage::builder::storage::{ClientBuilder, PostPolicyV4Builder, SignedUrlBuilder};
use google_cloud_storage::client::Storage;
use google_cloud_storage::error::KeyAes256Error;
use google_cloud_storage::http::Method;
use google_cloud_storage::model::object::Retention;
use google_cloud_storage::model::{ObjectAccessControl, ObjectContexts, ObjectCustomContextPayload};
use google_cloud_storage::model_ext::{KeyAes256, ReadRange};
use google_cloud_storage::read_object::ReadObjectResponse;
use google_cloud_storage::read_resume_policy::{AlwaysResume, LimitedAttemptCount, NeverResume, ReadResumePolicy, ReadResumePolicyExt, Recommended, ResumeQuery, ResumeResult};
use google_cloud_storage::retry_policy::RetryableErrors;
use google_cloud_storage::signed_url::UrlStyle;
use google_cloud_storage::streaming_source::{Payload, Seek, SizeHint, StreamingSource};
use google_cloud_wkt::Timestamp;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime};
use tokio::net::{TcpListener, TcpStream};

const MB: usize = 1 << 20;
const QUANTUM: usize = 256 * 1024;
const KMS: &str = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
const EMAIL: &str = "matrix@matrix-project.iam.gserviceaccount.com";
pub static HOST: LazyLock<String> = LazyLock::new(|| std::env::var("STORAGE_EMULATOR_HOST").unwrap());
static HTTP: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);
static DATA: LazyLock<Bytes> = LazyLock::new(|| (0..3 * MB).map(|i| i as u8).chain(*b"tail").collect::<Vec<_>>().into());

// ---- plain HTTP, for set-up and for reading back what the SDK cannot ----

async fn http(method: &str, url: &str, headers: &[(&str, &str)], body: impl Into<reqwest::Body>) -> R<reqwest::Response> {
    let request = HTTP.request(method.parse()?, url).body(body);
    Ok(headers.iter().fold(request, |r, (k, v)| r.header(*k, *v)).send().await?)
}

async fn api(method: &str, path: &str, body: Value) -> R<Value> {
    let r = http(method, &format!("{}{path}", *HOST), &[("content-type", "application/json")], body.to_string()).await?;
    let (code, text) = (r.status(), r.text().await?);
    if !code.is_success() {
        return Err(format!("{method} {path}: {code} {text}").into());
    }
    Ok(serde_json::from_str(&text).unwrap_or_default())
}

/// Creates a bucket and returns the name the SDK wants.
async fn bucket(name: &str, config: Value) -> R<String> {
    let mut body = json!({"name": format!("rust-{name}")});
    body.as_object_mut().unwrap().extend(config.as_object().cloned().unwrap_or_default());
    api("POST", "/storage/v1/b?project=rust-project&enableObjectRetention=true", body).await?;
    Ok(format!("projects/_/buckets/rust-{name}"))
}

/// The object's metadata as the API reports it.
async fn meta(bucket: &str, object: &str) -> R<Value> {
    let id = bucket.rsplit('/').next().unwrap();
    api("GET", &format!("/storage/v1/b/{id}/o/{object}?projection=full"), Value::Null).await
}

async fn fault(fault: Value) -> R {
    api("POST", "/_emulator/faults", fault).await.map(drop)
}

// ---- helpers around the SDK ----

/// Forwards port 80 to the emulator. The SDK leaves the port out of its Host header (gax-internal's
/// host.rs) and refuses the session URI if that lacks the endpoint's port, so its resumable uploads
/// need an emulator on the default port, or one with GCS_EMULATOR_EXTERNAL_URL.
async fn forward_port_80() -> R {
    let listener = TcpListener::bind("127.0.0.1:80").await?;
    let target = HOST.strip_prefix("http://").unwrap();
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut outbound = TcpStream::connect(target).await?;
                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await
            });
        }
    });
    Ok(())
}

const PORT: &str = "through a forwarder on port 80: the SDK sends Host without the port and then rejects the session URI made from it";

fn builder() -> ClientBuilder {
    Storage::builder().with_endpoint("http://127.0.0.1").with_credentials(anonymous::Builder::new().build())
}

fn quick() -> ExponentialBackoff {
    let ms = Duration::from_millis;
    ExponentialBackoffBuilder::new().with_initial_delay(ms(10)).with_maximum_delay(ms(50)).with_scaling(2.0).clamp()
}

async fn all(mut r: ReadObjectResponse) -> google_cloud_storage::Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = r.next().await.transpose()? {
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn put(c: &Storage, bucket: &str, object: &str, data: &'static str) -> R<google_cloud_storage::model::Object> {
    Ok(c.write_object(bucket, object, data).send_buffered().await?)
}

async fn get(c: &Storage, bucket: &str, object: &str) -> R<Vec<u8>> {
    Ok(all(c.read_object(bucket, object).send().await?).await?)
}

fn gz(data: &[u8]) -> Bytes {
    let mut w = GzEncoder::new(Vec::new(), Compression::default());
    w.write_all(data).unwrap();
    w.finish().unwrap().into()
}

/// A source that may not know its length; seekable, which `send_unbuffered` requires.
struct Pieces {
    data: Bytes,
    sized: bool,
    pos: usize,
}

impl StreamingSource for Pieces {
    type Error = Infallible;
    async fn next(&mut self) -> Option<Result<Bytes, Infallible>> {
        let piece = self.data.slice(self.pos..self.data.len().min(self.pos + 100_000));
        self.pos += piece.len();
        (!piece.is_empty()).then_some(Ok(piece))
    }
    async fn size_hint(&self) -> Result<SizeHint, Infallible> {
        Ok(if self.sized { SizeHint::with_exact(self.data.len() as u64) } else { SizeHint::new() })
    }
}

impl Seek for Pieces {
    type Error = Infallible;
    async fn seek(&mut self, offset: u64) -> Result<(), Infallible> {
        self.pos = offset as usize;
        Ok(())
    }
}

fn pieces() -> Pieces {
    Pieces { data: DATA.clone(), sized: false, pos: 0 }
}

/// A resume policy of the user's own, which also counts.
#[derive(Clone, Debug, Default)]
struct Counting(Arc<AtomicU32>);

impl ReadResumePolicy for Counting {
    fn on_error(&self, status: &ResumeQuery, error: Error) -> ResumeResult {
        self.0.fetch_add(1, Ordering::Relaxed);
        Recommended.on_error(status, error)
    }
}

pub async fn register(s: &mut Suite) -> R {
    forward_port_80().await?;
    let client = builder().build().await?;
    uploads(s, client.clone());
    downloads(s, client.clone());
    encryption(s, client.clone());
    signed(s, client.clone())?;
    behaviour(s, client);
    Ok(())
}

/// `test!(suite, client, "feature", "note", { body })`: the body gets its own handle of the client.
macro_rules! test {
    ($s:ident, $c:ident, $name:literal, $note:expr, $body:block) => {{
        let $c = $c.clone();
        $s.feature($name, &$note, async move { $body; Ok(()) });
    }};
    ($s:ident, $c:ident, $name:literal, $body:block) => { test!($s, $c, $name, String::new(), $body) };
}

fn uploads(s: &mut Suite, c: Storage) {
    test!(s, c, "upload.bytes", {
        let b = bucket("up", json!({})).await?;
        let o = c.write_object(&b, "o", "hello").compute_md5().send_buffered().await?;
        let sums = o.checksums.clone().unwrap();
        assert_eq!((o.size, sums.crc32c, &sums.md5_hash[..]), (5, Some(crc32c::crc32c(b"hello")), &md5::compute(b"hello")[..]));
        assert_eq!((o.bucket.as_str(), o.name.as_str(), o.metageneration), (b.as_str(), "o", 1));
        assert!(o.create_time.is_some() && o.update_time.is_some() && !o.etag.is_empty());
        assert_eq!(get(&c, &b, "o").await?, b"hello");
        // Vec<Bytes> is no usable payload: its source type is private to the crate.
        c.write_object(&b, "s", String::from("hello")).send_unbuffered().await?;
        c.write_object(&b, "v", Bytes::from_static(b"hello")).send_unbuffered().await?;
        assert_eq!((get(&c, &b, "s").await?, get(&c, &b, "v").await?), (b"hello".to_vec(), b"hello".to_vec()));
    });

    test!(s, c, "upload.empty", PORT, {
        let b = bucket("up-empty", json!({})).await?;
        assert_eq!(put(&c, &b, "o", "").await?.size, 0);
        assert_eq!(get(&c, &b, "o").await?, b"");
        let resumable = || c.write_object(&b, "r", "").with_resumable_upload_threshold(0_usize);
        assert_eq!((resumable().send_unbuffered().await?.size, resumable().send_buffered().await?.size), (0, 0));
    });

    test!(s, c, "upload.text_unicode", "listed with plain HTTP", {
        let b = bucket("up-unicode", json!({})).await?;
        let n = "dir/ű név+100%?#&=日本.txt";
        assert_eq!(put(&c, &b, n, "szöveg").await?.name, n);
        assert_eq!(get(&c, &b, n).await?, "szöveg".as_bytes());
        assert_eq!(api("GET", "/storage/v1/b/rust-up-unicode/o", Value::Null).await?["items"][0]["name"], n);
    });

    test!(s, c, "upload.file", PORT, {
        let b = bucket("up-file", json!({})).await?;
        let path = std::env::temp_dir().join("up-file");
        tokio::fs::write(&path, &*DATA).await?;
        let file = async || tokio::fs::File::open(&path).await;
        c.write_object(&b, "o", file().await?).send_unbuffered().await?;
        c.write_object(&b, "r", file().await?).with_resumable_upload_threshold(MB).send_unbuffered().await?;
        c.write_object(&b, "b", file().await?).with_resumable_upload_threshold(MB).send_buffered().await?;
        for o in ["o", "r", "b"] {
            assert!(get(&c, &b, o).await? == *DATA, "{o}");
        }
    });

    test!(s, c, "upload.stream", PORT, {
        let b = bucket("up-stream", json!({})).await?;
        c.write_object(&b, "o", pieces()).set_content_type("a/b").send_buffered().await?;
        c.write_object::<_, _, _, Pieces>(&b, "u", Payload::from_stream(pieces())).send_unbuffered().await?;
        c.write_object(&b, "sized", Pieces { sized: true, ..pieces() }).send_unbuffered().await?;
        let r = c.read_object(&b, "o").send().await?;
        assert_eq!(r.object().content_type, "a/b");
        assert!(all(r).await? == *DATA && get(&c, &b, "u").await? == *DATA && get(&c, &b, "sized").await? == *DATA);
    });

    test!(s, c, "upload.resumable_chunked", PORT, {
        let b = bucket("up-chunked", json!({})).await?;
        let small = builder().with_resumable_upload_threshold(MB).with_resumable_upload_buffer_size(QUANTUM).build().await?;
        // The size is known from the start, or only with the last chunk.
        small.write_object(&b, "known", DATA.clone()).send_buffered().await?;
        small.write_object(&b, "unknown", pieces()).with_resumable_upload_buffer_size(2 * QUANTUM).send_buffered().await?;
        assert!(get(&c, &b, "known").await? == *DATA && get(&c, &b, "unknown").await? == *DATA);
    });
    s.na("upload.resume", "WriteObject neither exposes its session URI nor accepts one");
    s.na("upload.session_uri", "WriteObject keeps the session URI private");

    test!(s, c, "upload.metadata", format!("{PORT}; the retention mode is given as a string, since the SDK's enum is sent as UNLOCKED and the API documents Unlocked"), {
        let b = bucket("up-meta", json!({})).await?;
        let hour = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs() as i64 + 3600;
        let (when, until) = (Timestamp::new(1_714_979_289, 0)?, Timestamp::new(hour, 0)?);
        for threshold in [16 * MB, 0] {
            let o = c.write_object(&b, format!("o{threshold}"), "x").with_resumable_upload_threshold(threshold)
                .set_content_type("a/b").set_cache_control("no-cache").set_content_disposition("inline")
                .set_content_encoding("identity").set_content_language("hu").set_custom_time(when).set_metadata([("k", "v")])
                .set_event_based_hold(true).set_temporary_hold(true)
                .set_contexts(ObjectContexts::new().set_custom([("dept", ObjectCustomContextPayload::new().set_value("hr"))]))
                .set_acl([ObjectAccessControl::new().set_entity("allUsers").set_role("READER")])
                .send_unbuffered().await?;
            assert_eq!((&*o.content_type, &*o.cache_control, &*o.content_disposition), ("a/b", "no-cache", "inline"));
            assert_eq!((&*o.content_encoding, &*o.content_language, o.custom_time), ("identity", "hu", Some(when)));
            assert_eq!(o.metadata, HashMap::from([("k".into(), "v".into())]));
            assert_eq!((o.event_based_hold, o.temporary_hold), (Some(true), true));
            assert_eq!(o.contexts.unwrap().custom["dept"].value, "hr");
            let acl = meta(&b, &o.name).await?["acl"].clone();
            assert!(acl.as_array().unwrap().iter().any(|a| a["entity"] == "allUsers"), "{acl}");
        }
        // The SDK returns only the time.
        let keep = Retention::new().set_mode("Unlocked").set_retain_until_time(until);
        let o = c.write_object(&b, "kept", "x").set_retention(keep).send_buffered().await?;
        assert_eq!((o.retention_expire_time, &meta(&b, "kept").await?["retention"]["mode"]), (Some(until), &json!("Unlocked")));
    });

    test!(s, c, "upload.storage_class", {
        let b = bucket("up-class", json!({})).await?;
        assert_eq!(c.write_object(&b, "o", "x").set_storage_class("COLDLINE").send_buffered().await?.storage_class, "COLDLINE");
        assert_eq!(c.read_object(&b, "o").send().await?.object().storage_class, "COLDLINE");
    });

    test!(s, c, "upload.predefined_acl", "the ACL is read with plain HTTP", {
        let b = bucket("up-acl", json!({})).await?;
        c.write_object(&b, "o", "x").set_predefined_acl("publicRead").send_buffered().await?;
        let acl = meta(&b, "o").await?["acl"].clone();
        assert!(acl.as_array().unwrap().iter().any(|a| a["entity"] == "allUsers" && a["role"] == "READER"), "{acl}");
    });

    test!(s, c, "upload.kms", {
        let b = bucket("up-kms", json!({})).await?;
        assert!(c.write_object(&b, "o", "x").set_kms_key(KMS).send_buffered().await?.kms_key.starts_with(KMS));
    });

    test!(s, c, "upload.checksum_ok", PORT, {
        let b = bucket("up-sum", json!({})).await?;
        let (crc, sum) = (crc32c::crc32c(&DATA), md5::compute(&*DATA).0);
        for threshold in [16 * MB, MB] {
            let w = |o: &str| c.write_object(&b, o, DATA.clone()).with_resumable_upload_threshold(threshold);
            w("computed").compute_md5().send_buffered().await?;
            w("known").with_known_crc32c(crc).with_known_md5_hash(sum).send_buffered().await?;
            w("known").with_known_crc32c(crc).with_known_md5_hash(sum).send_unbuffered().await?;
            w("both").compute_md5().set_md5_hash(sum).send_unbuffered().await?;
            w("late").with_checksum_precomputation(false).send_unbuffered().await?;
            #[allow(deprecated)]
            let early = w("early").precompute_checksums().await?;
            assert_eq!(early.send_buffered().await?.checksums.unwrap().crc32c, Some(crc));
        }
    });

    test!(s, c, "upload.checksum_mismatch", PORT, {
        let b = bucket("up-badsum", json!({})).await?;
        for threshold in [16 * MB, 0] {
            let w = || c.write_object(&b, "o", "x").with_resumable_upload_threshold(threshold);
            status(w().with_known_crc32c(1_u32).send_buffered().await, 400);
            status(w().with_known_md5_hash([0_u8; 16]).send_unbuffered().await, 400);
            status(c.read_object(&b, "o").send().await, 404);
        }
    });

    test!(s, c, "upload.precondition_create", PORT, {
        let b = bucket("up-create", json!({})).await?;
        let w = || c.write_object(&b, "o", "x").set_if_generation_match(0);
        w().send_buffered().await?;
        status(w().send_buffered().await, 412);
        status(w().with_resumable_upload_threshold(0_usize).send_buffered().await, 412);
    });

    test!(s, c, "upload.precondition_overwrite", {
        let b = bucket("up-cas", json!({})).await?;
        let old = put(&c, &b, "o", "1").await?.generation;
        let w = || c.write_object(&b, "o", "2");
        w().set_if_generation_match(old).set_if_metageneration_match(1).send_buffered().await?;
        status(w().set_if_generation_match(old).send_buffered().await, 412);
        status(w().set_if_metageneration_match(9).send_buffered().await, 412);
        let new = w().set_if_generation_not_match(old).set_if_metageneration_not_match(9).send_buffered().await?.generation;
        // 304 also for writes: https://docs.cloud.google.com/storage/docs/request-preconditions
        status(w().set_if_generation_not_match(new).send_buffered().await, 304);
        status(w().set_if_metageneration_not_match(1).send_buffered().await, 304);
    });

    test!(s, c, "upload.gzip", "no compression option; compressed by the test", {
        let b = bucket("up-gzip", json!({})).await?;
        let o = c.write_object(&b, "o", gz(&DATA)).set_content_encoding("gzip").set_content_type("text/plain").send_buffered().await?;
        assert!(o.content_encoding == "gzip" && o.size < DATA.len() as i64, "{o:?}");
    });

    test!(s, c, "upload.overwrite", {
        let b = bucket("up-over", json!({})).await?;
        let first = put(&c, &b, "o", "1").await?.generation;
        assert!(put(&c, &b, "o", "2").await?.generation > first);
        assert_eq!(get(&c, &b, "o").await?, b"2");
    });
}

fn downloads(s: &mut Suite, c: Storage) {
    test!(s, c, "download.bytes", {
        let b = bucket("down", json!({})).await?;
        c.write_object(&b, "o", DATA.clone()).send_buffered().await?;
        assert!(get(&c, &b, "o").await? == *DATA);
    });
    s.na("download.file", "ReadObjectResponse has next() and into_stream(), no file target");

    test!(s, c, "download.stream", {
        let b = bucket("down-stream", json!({})).await?;
        c.write_object(&b, "o", DATA.clone()).set_metadata([("k", "v")]).set_content_language("hu").send_buffered().await?;
        let mut r = c.read_object(&b, "o").send().await?;
        let o = r.object();
        assert_eq!((o.size, o.metageneration, &*o.content_language, &*o.metadata["k"]), (DATA.len() as i64, 1, "hu", "v"));
        let mut data = r.next().await.unwrap()?.to_vec();
        assert!(data.len() < DATA.len(), "everything in one piece");
        let mut rest = r.into_stream();
        while let Some(piece) = rest.next().await {
            data.extend_from_slice(&piece?);
        }
        assert!(data == *DATA);
    });

    test!(s, c, "download.range", {
        let b = bucket("down-range", json!({})).await?;
        put(&c, &b, "o", "0123456789").await?;
        let ranges = [(ReadRange::segment(2, 3), "234"), (ReadRange::offset(7), "789"), (ReadRange::head(2), "01"), (ReadRange::all(), "0123456789")];
        for (range, want) in ranges {
            assert_eq!(all(c.read_object(&b, "o").set_read_range(range).send().await?).await?, want.as_bytes());
        }
        status(c.read_object(&b, "o").set_read_range(ReadRange::offset(10)).send().await, 416);
    });

    test!(s, c, "download.suffix", {
        let b = bucket("down-suffix", json!({})).await?;
        put(&c, &b, "o", "0123456789").await?;
        assert_eq!(all(c.read_object(&b, "o").set_read_range(ReadRange::tail(3)).send().await?).await?, b"789");
    });

    test!(s, c, "download.generation", {
        let b = bucket("down-gen", json!({"versioning": {"enabled": true}})).await?;
        let old = put(&c, &b, "o", "old").await?.generation;
        put(&c, &b, "o", "new").await?;
        let r = c.read_object(&b, "o").set_generation(old).send().await?;
        assert_eq!((r.object().generation, all(r).await?), (old, b"old".to_vec()));
    });

    test!(s, c, "download.gzip_transcoded", "not the default, needs with_automatic_decompression(true)", {
        let b = bucket("down-gz", json!({})).await?;
        c.write_object(&b, "o", gz(&DATA)).set_content_encoding("gzip").send_buffered().await?;
        assert!(all(c.read_object(&b, "o").with_automatic_decompression(true).send().await?).await? == *DATA);
    });

    test!(s, c, "download.gzip_raw", "the stored bytes are the default", {
        let b = bucket("down-gzraw", json!({})).await?;
        let raw = gz(&DATA);
        c.write_object(&b, "o", raw.clone()).set_content_encoding("gzip").send_buffered().await?;
        let r = c.read_object(&b, "o").compute_md5().send().await?;
        assert_eq!(r.object().content_encoding, "gzip");
        let got = all(r).await?;
        let mut plain = Vec::new();
        GzDecoder::new(&got[..]).read_to_end(&mut plain)?;
        assert!(got == raw && plain == *DATA);
    });

    test!(s, c, "download.checksum", {
        let b = bucket("down-sum", json!({})).await?;
        c.write_object(&b, "o", DATA.clone()).send_buffered().await?;
        let r = c.read_object(&b, "o").compute_md5().compute_crc32c(true).send().await?;
        let sums = r.object().checksums.unwrap();
        assert_eq!((sums.crc32c, &sums.md5_hash[..]), (Some(crc32c::crc32c(&DATA)), &md5::compute(&*DATA)[..]));
        assert!(all(r).await? == *DATA);
        assert!(all(c.read_object(&b, "o").compute_crc32c(false).send().await?).await? == *DATA);
    });

    test!(s, c, "download.precondition", {
        let b = bucket("down-cond", json!({})).await?;
        let g = put(&c, &b, "o", "x").await?.generation;
        let r = || c.read_object(&b, "o");
        assert_eq!(all(r().set_if_generation_match(g).set_if_metageneration_match(1).send().await?).await?, b"x");
        assert_eq!(all(r().set_if_generation_not_match(1).set_if_metageneration_not_match(9).send().await?).await?, b"x");
        status(r().set_if_generation_match(1).send().await, 412);
        status(r().set_if_metageneration_match(9).send().await, 412);
        status(r().set_if_generation_not_match(g).send().await, 304);
        status(r().set_if_metageneration_not_match(1).send().await, 304);
    });

    test!(s, c, "download.missing", {
        let b = bucket("down-missing", json!({})).await?;
        status(c.read_object(&b, "o").send().await, 404);
    });
}

fn encryption(s: &mut Suite, c: Storage) {
    let (key, other) = (KeyAes256::new(&[b'k'; 32]).unwrap(), KeyAes256::new(&[b'K'; 32]).unwrap());

    let k = key.clone();
    test!(s, c, "csek.roundtrip", {
        assert!(matches!(KeyAes256::new(b"short"), Err(KeyAes256Error::InvalidLength)));
        let b = bucket("csek", json!({})).await?;
        let o = c.write_object(&b, "o", "secret").set_key(k.clone()).send_buffered().await?;
        let e = o.customer_encryption.unwrap();
        assert_eq!((&*e.encryption_algorithm, &e.key_sha256_bytes[..]), ("AES256", &Sha256::digest([b'k'; 32])[..]));
        assert_eq!(all(c.read_object(&b, "o").set_key(k).send().await?).await?, b"secret");
    });

    let k = key.clone();
    test!(s, c, "csek.wrong_key", {
        let b = bucket("csek-wrong", json!({})).await?;
        c.write_object(&b, "o", "secret").set_key(k).send_buffered().await?;
        status(c.read_object(&b, "o").send().await, 400);
        status(c.read_object(&b, "o").set_key(other).send().await, 400);
    });

    test!(s, c, "csek.resumable", PORT, {
        let b = bucket("csek-res", json!({})).await?;
        let w = || c.write_object(&b, "o", DATA.clone()).set_key(key.clone()).with_resumable_upload_threshold(MB).with_resumable_upload_buffer_size(QUANTUM);
        for unbuffered in [false, true] {
            let o = if unbuffered { w().send_unbuffered().await? } else { w().send_buffered().await? };
            let r = c.read_object(&b, "o").set_generation(o.generation).set_key(key.clone()).set_read_range(ReadRange::segment(5, 5));
            assert_eq!(all(r.send().await?).await?, DATA[5..10]);
        }
    });
}

fn signed(s: &mut Suite, c: Storage) -> R {
    let account: Value = serde_json::from_str(&std::fs::read_to_string("/fixtures/service-account.json")?)?;
    let signer: Signer = service_account::Builder::new(account).build_signer()?;
    fn url(bucket: &str, object: &str) -> SignedUrlBuilder {
        SignedUrlBuilder::for_object(bucket, object).with_endpoint(HOST.as_str()).with_expiration(Duration::from_secs(300))
    }

    let k = signer.clone();
    test!(s, c, "signed.v4_get", {
        let b = bucket("sig", json!({})).await?;
        put(&c, &b, "a b+é", "data").await?;
        assert_eq!(http("GET", &url(&b, "a b+é").sign_with(&k).await?, &[], "").await?.text().await?, "data");
        let list = SignedUrlBuilder::for_bucket(&b).with_endpoint(HOST.as_str()).with_client_email(EMAIL).sign_with(&k).await?;
        assert!(http("GET", &list, &[], "").await?.text().await?.contains("<Key>"));
    });

    let k = signer.clone();
    test!(s, c, "signed.v4_put", {
        let b = bucket("sig-put", json!({})).await?;
        let u = url(&b, "o").with_method(Method::PUT).with_header("Content-Type", "a/b").sign_with(&k).await?;
        assert_eq!(http("PUT", &u, &[("content-type", "a/b")], "x").await?.status(), 200);
        assert_eq!(c.read_object(&b, "o").send().await?.object().content_type, "a/b");
    });

    let k = signer.clone();
    test!(s, c, "signed.v4_headers_query", {
        let b = bucket("sig-hdr", json!({})).await?;
        let u = url(&b, "o").with_method(Method::PUT).with_header("x-goog-meta-k", "v").sign_with(&k).await?;
        assert_eq!(http("PUT", &u, &[("x-goog-meta-k", "v")], "x").await?.status(), 200);
        assert_eq!(c.read_object(&b, "o").send().await?.object().metadata["k"], "v");
        let u = url(&b, "o").with_query_param("response-content-disposition", "attachment; filename=f").with_query_param("response-content-type", "q/r");
        let r = http("GET", &u.sign_with(&k).await?, &[], "").await?;
        assert_eq!((r.headers()["content-disposition"].to_str()?, r.headers()["content-type"].to_str()?), ("attachment; filename=f", "q/r"));
    });

    let k = signer.clone();
    test!(s, c, "signed.v4_resumable", {
        let b = bucket("sig-res", json!({})).await?;
        let u = url(&b, "o").with_method(Method::POST).with_header("x-goog-resumable", "start").sign_with(&k).await?;
        let r = http("POST", &u, &[("x-goog-resumable", "start")], "").await?;
        assert_eq!(r.status(), 201);
        assert_eq!(http("PUT", r.headers()["location"].to_str()?, &[], "resumed").await?.status(), 200);
        assert_eq!(get(&c, &b, "o").await?, b"resumed");
    });

    let k = signer.clone();
    test!(s, c, "signed.v4_delete", {
        let b = bucket("sig-del", json!({})).await?;
        put(&c, &b, "o", "x").await?;
        assert_eq!(http("DELETE", &url(&b, "o").with_method(Method::DELETE).sign_with(&k).await?, &[], "").await?.status(), 204);
        status(c.read_object(&b, "o").send().await, 404);
    });
    s.na("signed.v2_get", "SignedUrlBuilder signs with GOOG4-RSA-SHA256 only");

    let k = signer.clone();
    test!(s, c, "signed.expired", {
        let b = bucket("sig-exp", json!({})).await?;
        put(&c, &b, "o", "x").await?;
        let u = url(&b, "o").with_expiration(Duration::from_secs(1)).sign_with(&k).await?;
        tokio::time::sleep(Duration::from_millis(2200)).await;
        let r = http("GET", &u, &[], "").await?;
        assert_eq!((r.status().as_u16(), r.text().await?.contains("ExpiredToken")), (400, true));
    });

    let k = signer.clone();
    test!(s, c, "signed.url_styles", "the bucket-bound host name is only generated; it needs DNS and a load balancer to be served", {
        let b = bucket("sig-style", json!({})).await?;
        put(&c, &b, "o", "data").await?;
        let u = url(&b, "o").with_url_style(UrlStyle::VirtualHostedStyle).sign_with(&k).await?;
        let (host, rest) = u.strip_prefix("http://").unwrap().split_once('/').unwrap();
        assert_eq!(host, "rust-sig-style.gcs:4443");
        assert_eq!(http("GET", &format!("{}/{rest}", *HOST), &[("host", host)], "").await?.text().await?, "data");
        let bound = url(&b, "o").with_url_style(UrlStyle::BucketBoundHostname).with_endpoint("https://cdn.test").sign_with(&k).await?;
        assert!(bound.starts_with("https://cdn.test/o?"), "{bound}");
        // Without an endpoint the host follows from the universe domain.
        let real = SignedUrlBuilder::for_object(&b, "o").with_universe_domain("googleapis.com").sign_with(&k).await?;
        assert!(real.starts_with("https://storage.googleapis.com/rust-sig-style/o?"), "{real}");
        let e = url("no-resource-name", "o").sign_with(&k).await.unwrap_err();
        assert!(e.is_invalid_parameter() && !e.is_signing(), "{e:?}");
    });

    let k = signer;
    test!(s, c, "signed.post_policy", {
        let b = bucket("sig-post", json!({})).await?;
        let policy = PostPolicyV4Builder::for_object(&b, "o").with_endpoint(HOST.as_str()).with_expiration(Duration::from_secs(300))
            .with_url_style(UrlStyle::PathStyle).with_client_email(EMAIL)
            .with_field("x-goog-meta-k", "v").with_field("Content-Type", "text/plain").with_starts_with("Content-Type", "text/")
            .with_content_length_range(0, 4).sign_with(&k).await?;
        assert_eq!(policy.url, format!("{}/rust-sig-post/", *HOST));
        for (data, want) in [("too long", 400), ("fine", 204)] {
            let fields: String = policy.fields.iter().map(|(k, v)| format!("--xyzzy\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n")).collect();
            let body = format!("{fields}--xyzzy\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n{data}\r\n--xyzzy--\r\n");
            assert_eq!(http("POST", &policy.url, &[("content-type", "multipart/form-data; boundary=xyzzy")], body).await?.status(), want, "{data}");
        }
        let r = c.read_object(&b, "o").send().await?;
        assert_eq!((&*r.object().metadata["k"], &*r.object().content_type), ("v", "text/plain"));
        assert_eq!(all(r).await?, b"fine");
    });
    Ok(())
}

fn behaviour(s: &mut Suite, c: Storage) {
    test!(s, c, "bucket.user_project", "requesterPays is set with plain HTTP, UpdateBucket needs gRPC; requests go through with_quota_project", {
        let b = bucket("userproject", json!({"billing": {"requesterPays": true}})).await?;
        c.write_object(&b, "o", "x").with_quota_project("payer").with_user_agent("matrix/1").send_buffered().await?;
        assert_eq!(all(c.read_object(&b, "o").with_quota_project("payer").with_user_agent("matrix/1").send().await?).await?, b"x");
    });

    s.na("client.emulator_env", "neither the crate nor its transport reads STORAGE_EMULATOR_HOST, there is only with_endpoint");

    test!(s, c, "client.endpoint_option", {
        let account = serde_json::from_str(&std::fs::read_to_string("/fixtures/service-account.json")?)?;
        let c2 = Storage::builder().with_endpoint(HOST.as_str()).with_credentials(service_account::Builder::new(account).build()?)
            .with_universe_domain("googleapis.com").with_custom_header("x-matrix".parse()?, "1".parse()?).with_tracing()
            .with_connect_timeout(Duration::from_secs(5)).with_read_timeout(Duration::from_secs(20)).with_grpc_subchannel_count(1)
            .build().await?;
        let b = bucket("endpoint", json!({})).await?;
        put(&c2, &b, "o", "x").await?;
        assert_eq!((get(&c2, &b, "o").await?, get(&c, &b, "o").await?), (b"x".to_vec(), b"x".to_vec()));
    });

    test!(s, c, "client.error_details", {
        let e = status(c.write_object("projects/_/buckets/rust-nope", "o", "x").send_buffered().await, 404);
        let error = e.status().unwrap();
        assert!(error.message.contains("does not exist") && e.http_headers().is_some(), "{e:?}");
        assert!(matches!(&error.details[..], [StatusDetails::ErrorInfo(i)] if i.reason == "notFound" && i.domain == "global"), "{e:?}");
        // A download fails with a plain text, which the SDK hands over as it is.
        let e = status(c.read_object("projects/_/buckets/rust-nope", "o").send().await, 404);
        assert!(!e.http_payload().unwrap().is_empty(), "{e:?}");
        // The SDK checks names itself.
        assert!(c.read_object("rust-nope", "o").send().await.unwrap_err().is_binding());
    });

    test!(s, c, "client.retry", PORT, {
        let b = bucket("retry", json!({})).await?;
        put(&c, &b, "retry-me", "data").await?;
        // The default policies, with a second or more between the attempts.
        fault(json!({"method": "GET", "path": "retry-me", "status": 503, "times": 2})).await?;
        assert_eq!(get(&c, &b, "retry-me").await?, b"data");

        let fast = builder().with_backoff_policy(quick()).with_retry_throttler(CircuitBreaker::clamp(1000, 0, 1))
            .with_retry_policy(RetryableErrors.with_attempt_limit(3)).build().await?;
        let failing = |times: u32| fault(json!({"method": "POST", "path": "rust-retry/o?uploadType=multipart", "status": 503, "times": times}));
        failing(2).await?;
        fast.write_object(&b, "o", "x").set_if_generation_match(0).send_buffered().await?;
        // Not idempotent without a precondition, unless the caller says so.
        failing(1).await?;
        status(fast.write_object(&b, "o", "x").send_buffered().await, 503);
        failing(2).await?;
        fast.write_object(&b, "o", "x").with_idempotency(true).send_buffered().await?;
        // Per request instead of per client.
        failing(1).await?;
        status(fast.write_object(&b, "o", "x").with_idempotency(true).with_retry_policy(NeverRetry).send_buffered().await, 503);
        fault(json!({"method": "GET", "path": "rust-retry/o/o", "status": 503})).await?;
        let r = c.read_object(&b, "o").with_retry_policy(RetryableErrors.with_time_limit(Duration::from_secs(5)))
            .with_backoff_policy(quick()).with_retry_throttler(CircuitBreaker::default());
        assert_eq!(all(r.send().await?).await?, b"x");

        // A failing chunk: the SDK asks for the persisted range and continues the session.
        for (object, buffered) in [("chunks", true), ("whole", false)] {
            fault(json!({"method": "PUT", "path": format!("name={object}"), "status": 503})).await?;
            let w = c.write_object(&b, object, DATA.clone()).with_resumable_upload_threshold(MB).with_resumable_upload_buffer_size(MB)
                .with_backoff_policy(quick()).with_retry_policy(RetryableErrors.with_attempt_limit(5)).with_retry_throttler(CircuitBreaker::default());
            if buffered { w.send_buffered().await? } else { w.send_unbuffered().await? };
            assert!(get(&c, &b, object).await? == *DATA, "{object}");
        }
    });

    test!(s, c, "client.retry_download", {
        let b = bucket("retry-down", json!({})).await?;
        c.write_object(&b, "broken", DATA.clone()).send_buffered().await?;
        let cut = || fault(json!({"method": "GET", "path": "rust-retry-down/o/broken", "truncate": MB}));
        cut().await?;
        assert!(get(&c, &b, "broken").await? == *DATA);
        // The resume policy of the client, and of one request.
        let limited = builder().with_read_resume_policy(Recommended.with_attempt_limit(3)).build().await?;
        cut().await?;
        assert!(get(&limited, &b, "broken").await? == *DATA);
        cut().await?;
        let r = c.read_object(&b, "broken").with_read_resume_policy(LimitedAttemptCount::new(AlwaysResume, 2)).set_read_range(ReadRange::offset(10));
        assert!(all(r.send().await?).await? == DATA[10..]);
        cut().await?;
        let counting = Counting::default();
        assert!(all(c.read_object(&b, "broken").with_read_resume_policy(counting.clone()).send().await?).await? == *DATA);
        assert_eq!(counting.0.load(Ordering::Relaxed), 1);
        cut().await?;
        let e = all(limited.read_object(&b, "broken").with_read_resume_policy(NeverResume).send().await?).await.unwrap_err();
        assert!(e.is_io(), "{e:?}");
    });

    test!(s, c, "client.concurrency", {
        let b = bucket("parallel", json!({})).await?;
        let tasks = (0..20).map(|i| {
            let (c, b) = (c.clone(), b.clone());
            tokio::spawn(async move {
                c.write_object(&b, format!("o{i}"), i.to_string()).send_buffered().await?;
                get(&c, &b, &format!("o{i}")).await
            })
        });
        for (i, task) in futures::future::join_all(tasks).await.into_iter().enumerate() {
            assert_eq!(task??, i.to_string().as_bytes());
        }
    });
}
