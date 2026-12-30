//! google-cloud-storage (Rust) against the emulator. `data` has the operations that go over HTTP,
//! `control` those that the SDK offers over gRPC only and those it does not have.
mod control;
mod data;
mod harness;

use harness::{R, Suite};

#[tokio::main]
async fn main() -> R {
    print!("{}", std::fs::read_to_string("surface.txt")?);
    let mut suite = Suite::default();
    data::register(&mut suite).await?;
    control::register(&mut suite).await?;
    suite.run().await;
    Ok(())
}
