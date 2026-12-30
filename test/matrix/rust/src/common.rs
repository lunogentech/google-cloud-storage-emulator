//! Clients and helpers the tests share.
use crate::harness::R;
use bytes::Bytes;
use google_cloud_auth::credentials::anonymous;
use google_cloud_gax::paginator::{ItemPaginator, internal::PageableResponse};
use google_cloud_storage::builder::storage::ClientBuilder;
use google_cloud_storage::builder::storage_control::{CreateBucket, UpdateObject};
use google_cloud_storage::client::{Storage, StorageControl};
use google_cloud_storage::model::{Bucket, Object};
use google_cloud_storage::read_object::ReadObjectResponse;
use google_cloud_wkt::FieldMask;
use serde_json::Value;
use std::sync::{LazyLock, OnceLock};
use tokio::net::{TcpListener, TcpStream};

pub const MB: usize = 1 << 20;
pub const KMS: &str = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
pub static HOST: LazyLock<String> = LazyLock::new(|| std::env::var("STORAGE_EMULATOR_HOST").unwrap());
pub static DATA: LazyLock<Bytes> = LazyLock::new(|| (0..3 * MB).map(|i| i as u8).chain(*b"tail").collect::<Vec<_>>().into());
static HTTP: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);
static CLIENTS: OnceLock<(Storage, StorageControl)> = OnceLock::new();

pub async fn connect() -> R {
    forward_port_80().await?;
    let control = StorageControl::builder().with_endpoint(HOST.as_str()).with_credentials(anonymous::Builder::new().build()).build().await?;
    CLIENTS.set((builder().build().await?, control)).unwrap();
    Ok(())
}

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

pub fn builder() -> ClientBuilder {
    Storage::builder().with_endpoint("http://127.0.0.1").with_credentials(anonymous::Builder::new().build())
}

/// The client for content: HTTP, and gRPC for `open_object` and appendable objects.
pub fn storage() -> &'static Storage {
    &CLIENTS.get().unwrap().0
}

/// The client for everything else: gRPC.
pub fn control() -> &'static StorageControl {
    &CLIENTS.get().unwrap().1
}

// ---- plain HTTP: signed URLs and faults ----

pub async fn http(method: &str, url: &str, headers: &[(&str, &str)], body: impl Into<reqwest::Body>) -> R<reqwest::Response> {
    let request = HTTP.request(method.parse()?, url).body(body);
    Ok(headers.iter().fold(request, |r, (k, v)| r.header(*k, *v)).send().await?)
}

pub async fn fault(fault: Value) -> R {
    let r = http("POST", &format!("{}/_emulator/faults", *HOST), &[("content-type", "application/json")], fault.to_string()).await?;
    r.error_for_status()?;
    Ok(())
}

// ---- helpers around the SDK ----

pub fn mask<const N: usize>(paths: [&str; N]) -> FieldMask {
    FieldMask::default().set_paths(paths)
}

pub fn create(name: &str, config: Bucket) -> CreateBucket {
    control().create_bucket().set_parent("projects/_").set_bucket_id(format!("rust-{name}")).set_bucket(config.set_project("projects/rust-project"))
}

/// Creates a bucket and returns its resource name.
pub async fn bucket(name: &str, config: Bucket) -> R<String> {
    Ok(create(name, config).send().await?.name)
}

/// All metadata; without a mask the ACLs are left out.
pub async fn stat(bucket: &str, object: &str) -> google_cloud_storage::Result<Object> {
    control().get_object().set_bucket(bucket).set_object(object).set_read_mask(mask(["*"])).send().await
}

pub fn update<const N: usize>(bucket: &str, object: &str, fields: [&str; N], o: Object) -> UpdateObject {
    control().update_object().set_object(o.set_bucket(bucket).set_name(object)).set_update_mask(mask(fields))
}

pub async fn delete(bucket: &str, object: &str) -> google_cloud_storage::Result<()> {
    control().delete_object().set_bucket(bucket).set_object(object).send().await
}

/// What a paginator returns across all pages.
pub async fn collect<P: PageableResponse>(mut items: impl ItemPaginator<P, google_cloud_storage::Error>) -> google_cloud_storage::Result<Vec<P::PageItem>> {
    let mut out = Vec::new();
    while let Some(item) = items.next().await.transpose()? {
        out.push(item);
    }
    Ok(out)
}

pub async fn all(mut r: ReadObjectResponse) -> google_cloud_storage::Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = r.next().await.transpose()? {
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

pub async fn put(c: &Storage, bucket: &str, object: &str, data: &'static str) -> R<Object> {
    Ok(c.write_object(bucket, object, data).send_buffered().await?)
}

pub async fn get(c: &Storage, bucket: &str, object: &str) -> R<Vec<u8>> {
    Ok(all(c.read_object(bucket, object).send().await?).await?)
}
