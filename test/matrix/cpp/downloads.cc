// Downloads: ReadObject (stream) and DownloadToFile.
#include "harness.h"

FEATURE("download.bytes") {
  auto const b = bucket("down");
  auto const o = put(b, "o", DATA);
  auto r = client().ReadObject(b, "o");
  CHECK(r.IsOpen());
  eq(r.size().value(), DATA.size());
  eq(r.generation().value(), o.generation());
  eq(r.metageneration().value(), 1);
  eq(r.storage_class().value(), "STANDARD");
  if (!GRPC) CHECK(r.headers().count("x-goog-hash") > 0);
  gcs::ObjectReadStream other;
  other.swap(r);
  eq(std::string(std::istreambuf_iterator<char>(other), {}), DATA);
  other.Close();
  ok(other.status());
  CHECK(!other.IsOpen());
  if (GRPC) CHECK(other.headers().count(":grpc-context-peer") > 0);  // known when the call has ended
}

FEATURE("download.file") {
  auto const b = bucket("down-file");
  put(b, "o", DATA);
  TempFile const f;
  ok(client().DownloadToFile(b, "o", f.path));
  eq(f.content(), DATA);
  ok(client().DownloadToFile(b, "o", f.path, gcs::ReadRange(5, 105)));
  eq(f.content(), DATA.substr(5, 100));
}

FEATURE("download.stream") {
  auto const b = bucket("down-stream");
  put(b, "o", DATA);
  auto r = client().ReadObject(b, "o");
  std::string got, piece(100'000, '\0');
  while (r.read(&piece[0], piece.size()) || r.gcount()) got.append(piece, 0, r.gcount());
  ok(r.status());
  eq(got == DATA, true);
  // Hedging races a slow request against further ones.
  namespace x = gc::storage_experimental;
  auto hedged = make_client(client_options()
                         .set<x::EnableReadHedgingOption>(true)
                         .set<x::ReadHedgeDelayOption>(1ms)
                         .set<x::MaxReadHedgesOption>(2)
                         .set<x::ReadHedgeRateLimitOption>(50.0)
                         .set<x::MaxConcurrentHedgesOption>(4)
                         .set<x::MaxTotalHedgesOption>(20)
                         .set<x::MaximumHedgeBufferOption>(MB)
                         .set<x::ReadThreadPoolSizeOption>(4)
                         .set<x::HedgingThreadPoolSizeOption>(2));
  eq(slurp(hedged.ReadObject(b, "o")) == DATA, true);
}

FEATURE("download.range") {
  auto const b = bucket("down-range");
  put(b, "o", "0123456789");
  eq(read(b, "o", gcs::ReadRange(2, 5)), "234");
  eq(read(b, "o", gcs::ReadFromOffset(7)), "789");
  eq(read(b, "o", gcs::ReadRange(0, 2)), "01");
  eq(client().ReadObject(b, "o", gcs::ReadFromOffset(7)).size().value(), 10U);  // of the object, not of the range
  auto const beyond = client().ReadObject(b, "o", gcs::ReadFromOffset(100));
  eq(beyond.status().code(), StatusCode::kOutOfRange);
}

FEATURE("download.suffix") {
  auto const b = bucket("down-suffix");
  put(b, "o", "0123456789");
  eq(read(b, "o", gcs::ReadLast(3)), "789");
}

FEATURE("download.chunked", "seekg is not supported; a new stream with ReadFromOffset continues elsewhere") {
  auto const b = bucket("down-chunked");
  put(b, "o", DATA);
  eq(read(b, "o", Options{}.set<gcs::DownloadBufferSizeOption>(256 * KB)), DATA);
  std::string piece(10, '\0');
  client().ReadObject(b, "o", gcs::ReadFromOffset(MB + 5)).read(&piece[0], 10);
  eq(piece, DATA.substr(MB + 5, 10));
}

FEATURE("download.generation") {
  auto const b = bucket("down-gen", gcs::BucketMetadata().enable_versioning());
  auto const old = put(b, "o", "old").generation();
  put(b, "o", "new");
  eq(read(b, "o", gcs::Generation(old)), "old");
}

FEATURE("download.gzip_transcoded") {
  rest_only("ReadObject returns the stored bytes, the gRPC API has no decompressive transcoding (google-cloud-cpp issue 8829)");
  auto const b = bucket("down-gz");
  put(b, "o", gzip(DATA), gcs::ContentEncoding("gzip"));
  eq(read(b, "o") == DATA, true);
  eq(read(b, "o", gcs::AcceptEncodingIdentity()) == DATA, true);
}

FEATURE("download.gzip_raw") {
  auto const b = bucket("down-gzraw");
  auto const raw = gzip(DATA);
  put(b, "o", raw, gcs::ContentEncoding("gzip"));
  eq(read(b, "o", gcs::AcceptEncodingGzip()) == raw, true);
  eq(read(b, "o", gcs::AcceptEncoding("gzip")) == raw, true);
}

FEATURE("download.checksum") {
  using Algorithm = gcs::ChecksumAlgorithm;
  auto const b = bucket("down-sum");
  put(b, "o", DATA);
  for (auto a : {Algorithm::kNone, Algorithm::kCrc32c, Algorithm::kMD5, Algorithm::kCrc32cAndMD5}) {
    auto r = client().ReadObject(b, "o", Options{}.set<gcs::DownloadChecksumValidationOption>(a));
    eq(std::string(std::istreambuf_iterator<char>(r), {}) == DATA, true);
    ok(r.status());
    eq(r.received_hash(), r.computed_hash());
    eq(r.computed_hash().empty(), a == Algorithm::kNone);
  }
  eq(read(b, "o", gcs::DisableMD5Hash(false), gcs::DisableCrc32cChecksum(true)) == DATA, true);
}

FEATURE("download.precondition") {
  auto const b = bucket("down-cond");
  auto const o = put(b, "o");
  eq(read(b, "o", gcs::IfGenerationMatch(o.generation()), gcs::IfMetagenerationMatch(1)), "data");
  auto const denied = [&](int code, auto... options) { fails(code, client().ReadObject(b, "o", options...).status()); };
  denied(412, gcs::IfGenerationMatch(1));
  denied(412, gcs::IfMetagenerationMatch(9));
  denied(304, gcs::IfGenerationNotMatch(o.generation()));
  denied(304, gcs::IfMetagenerationNotMatch(1));
  if (GRPC) return note("IfMatchEtag and IfNoneMatchEtag are silently ignored over gRPC");
  eq(read(b, "o", gcs::IfMatchEtag(o.etag())), "data");
  denied(412, gcs::IfMatchEtag("nope"));
  denied(304, gcs::IfNoneMatchEtag(o.etag()));
}

FEATURE("download.missing") {
  auto const b = bucket("down-missing");
  auto const r = client().ReadObject(b, "o");
  fails(404, r.status());
  CHECK(r.bad() && !r.IsOpen());
  TempFile const f;
  fails(404, client().DownloadToFile(b, "o", f.path));
}
