//! google-cloud-storage (Rust) against the emulator. `data` has what goes over HTTP, everything else is gRPC:
//! `buckets` with access control, `objects`, and `control` with folders, streams and what the SDK does not have.
mod buckets;
mod common;
mod control;
mod data;
mod harness;
mod objects;

use harness::{R, Suite};

#[tokio::main]
async fn main() -> R {
    print!("{}", std::fs::read_to_string("surface.txt")?);
    common::connect().await?;
    let mut suite = Suite::default();
    data::register(&mut suite)?;
    buckets::register(&mut suite);
    objects::register(&mut suite);
    control::register(&mut suite);
    suite.run().await;
    Ok(())
}
