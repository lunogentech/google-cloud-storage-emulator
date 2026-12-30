//! Result reporting for the client matrix, see ../../PROTOCOL.md.
use futures::StreamExt;
use google_cloud_gax::error::rpc::Code;
use google_cloud_storage::Error;
use serde_json::{Value, json};
use std::fmt::Debug;
use std::pin::Pin;
use std::time::Instant;

pub type R<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Run = Pin<Box<dyn Future<Output = Value> + Send>>;

#[derive(Default)]
pub struct Suite(Vec<(&'static str, Run)>);

impl Suite {
    pub fn feature(&mut self, name: &'static str, note: &str, test: impl Future<Output = R> + Send + 'static) {
        let passed = if note.is_empty() { json!({"status": "pass"}) } else { json!({"status": "pass", "note": note}) };
        // In a task of its own, so that a failed assertion does not end the suite. The panic hook prints its location.
        let run = async move {
            let error = match tokio::spawn(test).await {
                Ok(Ok(())) => return passed,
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

    /// A feature whose gRPC method the emulator does not have. The call is made, so that this turns into a
    /// failure asking for a real test as soon as it has.
    pub fn grpc<T: Debug>(&mut self, name: &'static str, what: &'static str, call: impl Future<Output = Result<T, Error>> + Send + 'static) {
        let run = async move {
            match call.await {
                Err(e) if e.status().is_some_and(|s| s.code == Code::Unimplemented) => json!({"status": "blocked", "reason": format!("grpc: {what}")}),
                other => json!({"status": "fail", "reason": format!("{what} is not unimplemented, so it needs a real test now: {other:?}")}),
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

/// Expects an API error with this HTTP status.
#[track_caller]
pub fn status<T: Debug>(result: google_cloud_storage::Result<T>, want: u16) -> Error {
    let e = result.expect_err(&format!("expected HTTP status {want}"));
    assert_eq!(e.http_status_code(), Some(want), "{e:?}");
    e
}

/// Expects an API error with this gRPC code.
#[track_caller]
pub fn code<T: Debug>(result: google_cloud_storage::Result<T>, want: Code) -> Error {
    let e = result.expect_err(&format!("expected {want:?}"));
    assert_eq!(e.status().map(|s| s.code), Some(want), "{e:?}");
    e
}
