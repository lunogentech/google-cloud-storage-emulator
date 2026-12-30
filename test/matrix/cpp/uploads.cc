// Uploads: InsertObject (one request), WriteObject (resumable stream), UploadFile.
#include "harness.h"

namespace {
gcs::ObjectWriteStream& write_all(gcs::ObjectWriteStream& w, std::string const& data, std::size_t piece = 100'000) {
  for (std::size_t i = 0; i < data.size(); i += piece) w << data.substr(i, piece);
  w.Close();
  return w;
}
#if SDK3
Options precomputed(std::string crc32c, std::string md5) { return Options{}.set<gcs::PrecomputedChecksumsOption>({std::move(crc32c), std::move(md5)}); }
#endif
gcs::ObjectMetadata with_type(std::string const& type) { return gcs::ObjectMetadata().set_content_type(type); }
}  // namespace

FEATURE("upload.bytes") {
  auto const b = bucket("up");
  auto const o = client().InsertObject(b, "o", "hello").value();
  eq(o.size(), 5U);
  eq(o.md5_hash(), "XUFAKrxLKna5cZ2REBfFkg==");
  eq(o.crc32c(), "mnG7TA==");
  eq(gcs::ComputeMD5Hash("hello"), o.md5_hash());
  eq(gcs::ComputeCrc32cChecksum("hello"), o.crc32c());
  eq(read(b, "o"), "hello");
  eq(client().InsertObject(b, "view", std::string_view("a\0b", 3)).value().size(), 3U);
  eq(put(b, "big", DATA).md5_hash(), gcs::ComputeMD5Hash(DATA));
}

FEATURE("upload.empty") {
  auto const b = bucket("up-empty");
  eq(put(b, "o", "").size(), 0U);
  eq(read(b, "o"), "");
  auto w = client().WriteObject(b, "stream");
  w.Close();
  eq(w.metadata().value().size(), 0U);
}

FEATURE("upload.text_unicode") {
  auto const b = bucket("up-unicode");
  auto const n = "dir/ű név+100%?#&=日本.txt"s;
  put(b, n, "szöveg");
  eq(list(b), Names{n});
  eq(fresh(b, n).name(), n);
  eq(read(b, n), "szöveg");
  auto w = client().WriteObject(b, n + "2");
  eq(write_all(w, "x").metadata().value().name(), n + "2");
}

FEATURE("upload.file") {
  auto const b = bucket("up-file");
  TempFile const f(DATA);
  auto const o = client().UploadFile(f.path, b, "o", gcs::ContentType("text/plain")).value();
  eq(o.content_type(), "text/plain");
  eq(read(b, "o"), DATA);
  auto const part = client().UploadFile(f.path, b, "part", gcs::UploadFromOffset(MB), gcs::UploadLimit(1000)).value();
  eq(part.size(), 1000U);
  eq(read(b, "part"), DATA.substr(MB, 1000));
  // Bigger files than this option use a resumable upload.
  ok(client().UploadFile(f.path, b, "big", Options{}.set<gcs::MaximumSimpleUploadSizeOption>(MB)).status());
  eq(read(b, "big"), DATA);
}

FEATURE("upload.stream") {
  auto const b = bucket("up-stream");
  auto w = client().WriteObject(b, "o", gcs::ContentType("a/b"), gcs::AutoFinalizeEnabled());
  CHECK(w.IsOpen());
  write_all(w, DATA);
  ok(w.last_status());
  CHECK(!w.IsOpen() && !w.bad());
  eq(w.metadata().value().content_type(), "a/b");
  CHECK(!w.computed_hash().empty());
  eq(w.computed_hash(), w.received_hash());
  CHECK(w.headers().count(GRPC ? ":grpc-context-peer" : "content-type") == 1);
  eq(read(b, "o"), DATA);
  {  // the destructor finalizes the upload
    gcs::ObjectWriteStream moved, text = client().WriteObject(b, "text");
    text << "sor " << 1 << "\n";
    moved.swap(text);
  }
  eq(read(b, "text"), "sor 1\n");
}

FEATURE("upload.resumable_chunked") {
  auto const b = bucket("up-chunked");
  auto w = client().WriteObject(b, "o", gcs::UploadBufferSize(256 * KB));
  write_all(w, DATA);
  eq(w.metadata().value().size(), DATA.size());
  eq(read(b, "o"), DATA);
  TempFile const f(DATA);
  ok(client().UploadFile(f.path, b, "file", gcs::NewResumableUploadSession(), Options{}.set<gcs::UploadBufferSizeOption>(256 * KB)).status());
  eq(read(b, "file"), DATA);
  auto known = client().WriteObject(b, "known", gcs::UploadContentLength(DATA.size()));
  eq(write_all(known, DATA).metadata().value().size(), DATA.size());
}

FEATURE("upload.resume") {
  auto const b = bucket("up-resume");
  auto const half = 512 * KB;
  auto const start = [&](std::string const& name) {
    auto w = client().WriteObject(b, name, gcs::NewResumableUploadSession(), gcs::AutoFinalizeDisabled(), gcs::ContentType("a/b"));
    w.write(DATA.data(), half).flush();
    eq(w.next_expected_byte(), half);
    auto const id = w.resumable_session_id();
    std::move(w).Suspend();
    return id;
  };
  auto const id = start("o");
  auto w = make_client(client_options()).WriteObject(b, "o", gcs::RestoreResumableUploadSession(id));
  eq(w.next_expected_byte(), half);
  write_all(w, DATA.substr(half));
  eq(w.metadata().value().content_type(), "a/b");
  eq(read(b, "o"), DATA);
  auto done = client().WriteObject(b, "o", gcs::RestoreResumableUploadSession(id));  // an already finished session
  CHECK(!done.IsOpen());
  eq(done.metadata().value().size(), DATA.size());
  TempFile const f(DATA);
  ok(client().UploadFile(f.path, b, "file", gcs::RestoreResumableUploadSession(start("file"))).status());
  eq(read(b, "file"), DATA);
  auto const cancelled = start("cancelled");
  ok(client().DeleteResumableUpload(cancelled));
  CHECK(!client().WriteObject(b, "cancelled", gcs::RestoreResumableUploadSession(cancelled)).last_status().ok());
}

FEATURE("upload.session_uri") {
  rest_only("the resumable_session_id of the gRPC client is an upload_id for WriteObject, not a URL");
  auto const b = bucket("up-session");
  auto w = client().WriteObject(b, "o", gcs::NewResumableUploadSession(), gcs::ContentType("a/b"));
  auto const url = w.resumable_session_id();
  std::move(w).Suspend();
  eq(http("PUT", url, "abc").code, 200);
  eq(fresh(b, "o").content_type(), "a/b");
  eq(read(b, "o"), "abc");
}

FEATURE("upload.metadata") {
  auto const b = bucket("up-meta");
  auto const when = Clock::from_time_t(1714979289);
  auto const meta = with_type("a/b").set_cache_control("no-cache").set_content_disposition("inline").set_content_encoding("identity").set_content_language("hu")
                        .upsert_metadata("k", "v").set_custom_time(when);
  put(b, "o", "x", gcs::WithObjectMetadata(meta));
  auto w = client().WriteObject(b, "stream", gcs::WithObjectMetadata(meta));
  w.Close();
  for (auto const* name : {"o", "stream"}) {
    auto const o = fresh(b, name);
    eq(Names{o.content_type(), o.cache_control(), o.content_disposition(), o.content_encoding(), o.content_language()}, Names{"a/b", "no-cache", "inline", "identity", "hu"});
    eq(o.metadata(), Map{{"k", "v"}});
    CHECK(o.has_custom_time() && o.custom_time() == when);
  }
}

FEATURE("upload.storage_class") {
  auto const b = bucket("up-class");
  put(b, "o", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_storage_class(gcs::storage_class::Coldline())));
  eq(fresh(b, "o").storage_class(), "COLDLINE");
}

FEATURE("upload.predefined_acl") {
  using Acl = gcs::PredefinedAcl;
  auto const b = bucket("up-acl");
  auto const role = [&](Acl acl, std::string const& entity) { return role_of(put(b, "o", "x", acl, gcs::Projection::Full()).acl(), entity); };
  eq(role(Acl::PublicRead(), "allUsers"), "READER");
  eq(role(Acl::AuthenticatedRead(), "allAuthenticatedUsers"), "READER");
  eq(role(Acl::Private(), "project-"), "");
  eq(role(Acl::ProjectPrivate(), "project-viewers"), "READER");
  eq(role(Acl::BucketOwnerRead(), "project-owners"), "READER");
  eq(role(Acl::BucketOwnerFullControl(), "project-owners"), "OWNER");
}

FEATURE("upload.kms") {
  auto const b = bucket("up-kms");
  eq(put(b, "o", "x", gcs::KmsKeyName(KMS)).kms_key_name().rfind(KMS, 0), 0U);
  auto w = client().WriteObject(b, "stream", gcs::KmsKeyName(KMS));
  w.Close();
  eq(w.metadata().value().kms_key_name().rfind(KMS, 0), 0U);
}

FEATURE("upload.checksum_ok") {
  auto const b = bucket("up-sum");
  auto const crc32c = gcs::ComputeCrc32cChecksum(DATA), md5 = gcs::ComputeMD5Hash(DATA);
  each_checksum([&](bool none, auto const&... options) {
    eq(put(b, "o", DATA, options...).crc32c(), crc32c);
    auto w = client().WriteObject(b, "stream", options...);
    CHECK(!write_all(w, DATA).bad());
    eq(w.metadata().value().crc32c(), crc32c);
    eq(w.received_hash().empty(), none);
  });
#if SDK3
  eq(put(b, "o", DATA, precomputed(crc32c, md5)).size(), DATA.size());
  auto w = client().WriteObject(b, "stream", precomputed(crc32c, ""));
  eq(write_all(w, DATA).metadata().value().size(), DATA.size());
#endif
  // The older options.
  eq(put(b, "o", DATA, gcs::MD5HashValue(md5), gcs::Crc32cChecksumValue(crc32c)).size(), DATA.size());
  eq(put(b, "o", DATA, gcs::EnableMD5Hash(), gcs::DisableCrc32cChecksum(true)).size(), DATA.size());
}

FEATURE("upload.checksum_mismatch") {
  auto const b = bucket("up-badsum");
  auto const wrong_md5 = gcs::ComputeMD5Hash("other"), wrong_crc32c = gcs::ComputeCrc32cChecksum("other");
#if SDK3
  fails(400, client().InsertObject(b, "o", "x", precomputed("", wrong_md5)));
  fails(400, client().InsertObject(b, "o", "x", precomputed(wrong_crc32c, "")));
#endif
  fails(400, client().InsertObject(b, "o", "x", gcs::MD5HashValue(wrong_md5)));
  fails(400, client().InsertObject(b, "o", "x", gcs::Crc32cChecksumValue(wrong_crc32c)));
  auto w = client().WriteObject(b, "o", gcs::Crc32cChecksumValue(wrong_crc32c));
  CHECK(write_all(w, "x").bad());
  fails(400, w.metadata());
  CHECK(!exists(b, "o"));
}

FEATURE("upload.precondition_create") {
  auto const b = bucket("up-create");
  put(b, "o", "data", gcs::IfGenerationMatch(0));
  fails(412, client().InsertObject(b, "o", "data", gcs::IfGenerationMatch(0)));
  auto w = client().WriteObject(b, "o", gcs::IfGenerationMatch(0));
  write_all(w, "x");
  fails(412, w.metadata());
}

FEATURE("upload.precondition_overwrite") {
  auto const b = bucket("up-cas");
  auto const old = put(b, "o").generation();
  auto const now = put(b, "o", "new", gcs::IfGenerationMatch(old)).generation();
  fails(412, client().InsertObject(b, "o", "x", gcs::IfGenerationMatch(old)));
  fails(412, client().InsertObject(b, "o", "x", gcs::IfMetagenerationMatch(9)));
  CHECK(!client().InsertObject(b, "o", "x", gcs::IfGenerationNotMatch(now)));
  CHECK(!client().InsertObject(b, "o", "x", gcs::IfMetagenerationNotMatch(1)));
  eq(read(b, "o"), "new");
}

FEATURE("upload.gzip", "no compression option; compressed by the test") {
  auto const b = bucket("up-gzip");
  put(b, "o", gzip(DATA), gcs::ContentEncoding("gzip"), gcs::ContentType("text/plain"));
  auto const o = fresh(b, "o");
  eq(o.content_encoding(), "gzip");
  eq(o.content_type(), "text/plain");
  CHECK(o.size() < DATA.size());
}

FEATURE("upload.overwrite") {
  auto const b = bucket("up-over");
  auto const first = put(b, "o", "1").generation();
  CHECK(put(b, "o", "2").generation() > first);
  eq(read(b, "o"), "2");
}
