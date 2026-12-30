FROM rust:1-slim AS build
ARG SDK_VERSION=1.23.0
WORKDIR /suite
# Opt in to the SDK's unstable parts: appendable objects and parallel uploads.
ENV RUSTFLAGS="--cfg google_cloud_unstable_storage_bidi --cfg google_cloud_unstable_storage_parallel_upload"
ENV RUSTDOCFLAGS=$RUSTFLAGS
COPY Cargo.toml ./
RUN sed -i "s/=SDK_VERSION/=${SDK_VERSION}/" Cargo.toml && mkdir -p src/bin && echo 'fn main() {}' | tee src/main.rs > src/bin/surface.rs && cargo build -q -j 6
# rustdoc's JSON has exactly the public API; it needs the unstable flags.
RUN RUSTC_BOOTSTRAP=1 cargo rustdoc -q -j 6 -p google-cloud-storage --lib -- -Z unstable-options --output-format json
COPY src/bin/ src/bin/
RUN touch src/bin/*.rs && cargo run -q --bin surface < target/doc/google_cloud_storage.json > surface.txt
COPY src/ src/
RUN touch src/*.rs && cargo build -q -j 6 --bin matrix

FROM debian:stable-slim
WORKDIR /suite
# The SDK's client does not even start without CA certificates.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /suite/target/debug/matrix /suite/surface.txt ./
CMD ["./matrix"]
