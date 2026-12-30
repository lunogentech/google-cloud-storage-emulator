//! Result reporting for the client matrix, see ../../PROTOCOL.md.
use futures::StreamExt;
use google_cloud_storage::Error;
use serde_json::{Value, json};
use std::fmt::Debug;
use std::pin::Pin;
use std::time::Instant;

pub type R<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Run = Pin<Box<dyn Future<Output = Value> + Send>>;

/// Almost every test needs a bucket, and the data client cannot create one.
const SETUP: &str = "buckets are created with plain HTTP, that needs gRPC in this SDK";

#[derive(Default)]
pub struct Suite(Vec<(&'static str, Run)>);

impl Suite {
    /// A test that prepares its bucket with plain HTTP.
    pub fn feature(&mut self, name: &'static str, note: &str, test: impl Future<Output = R> + Send + 'static) {
        let note = if note.is_empty() { SETUP.into() } else { format!("{note}; {SETUP}") };
        // In a task of its own, so that a failed assertion does not end the suite. The panic hook prints its location.
        let run = async move {
            let error = match tokio::spawn(test).await {
                Ok(Ok(())) => return json!({"status": "pass", "note": note}),
                Ok(Err(e)) => format!("{e:?}"),
                Err(e) => match e.try_into_panic() {
                    Ok(p) => p.downcast_ref::<String>().cloned().or(p.downcast_ref::<&str>().map(|s| s.to_string())).unwrap_or_default(),
                    Err(e) => e.to_string(),
                },
            };
            eprintln!("{name}: {error}");
            json!({"status": "fail", "reason": error})
        };
        self.0.push((name, Box::pin(run)));
    }

    pub fn na(&mut self, name: &'static str, reason: &'static str) {
        self.0.push((name, Box::pin(async move { json!({"status": "na", "reason": reason}) })));
    }

    pub fn blocked(&mut self, name: &'static str, reason: &'static str) {
        self.0.push((name, Box::pin(async move { json!({"status": "blocked", "reason": reason}) })));
    }

    /// A feature the SDK offers over gRPC only. The call is made, so that this turns into a failure asking
    /// for a real test as soon as the emulator speaks gRPC.
    pub fn grpc<T: Debug>(&mut self, name: &'static str, what: &'static str, call: impl Future<Output = Result<T, Error>> + Send + 'static) {
        let run = async move {
            match call.await {
                Err(e) if unreachable(&e) => json!({"status": "blocked", "reason": format!("grpc: {what}")}),
                other => json!({"status": "fail", "reason": format!("{what} did not fail in the transport, so it needs a real test now: {other:?}")}),
            }
        };
        self.0.push((name, Box::pin(run)));
    }

    pub async fn run(self) {
        futures::stream::iter(self.0)
            .for_each_concurrent(8, async |(name, run)| {
                let start = Instant::now();
                let mut result = run.await;
                result["feature"] = name.into();
                result["ms"] = (start.elapsed().as_secs_f64() * 1000.0).into();
                println!("@matrix {result}");
            })
            .await;
    }
}

/// Whether there was no gRPC server to answer; a streaming call reports that as a "protocol error" status.
pub fn unreachable(e: &Error) -> bool {
    e.is_connect() || e.is_transport() || e.is_io() || e.status().is_some_and(|s| s.message.starts_with("protocol error"))
}

/// Expects an API error with this HTTP status.
#[track_caller]
pub fn status<T: Debug>(result: google_cloud_storage::Result<T>, want: u16) -> Error {
    let e = result.expect_err(&format!("expected HTTP status {want}"));
    assert_eq!(e.http_status_code(), Some(want), "{e:?}");
    e
}
