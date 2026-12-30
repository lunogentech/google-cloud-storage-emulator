// Copy, rewrite, compose, move and customer-supplied encryption keys.
#include "harness.h"
#include <random>

FEATURE("copy.same_bucket") {
  auto const b = bucket("cp");
  put(b, "o", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_content_type("a/b").upsert_metadata("k", "v")));
  ok(client().CopyObject(b, "o", b, "c").status());
  ok(client().RewriteObjectBlocking(b, "o", b, "r").status());
  for (auto const* name : {"c", "r"}) {
    eq(read(b, name), "x");
    eq(fresh(b, name).metadata(), Map{{"k", "v"}});
    eq(fresh(b, name).content_type(), "a/b");
  }
}

FEATURE("copy.cross_bucket") {
  auto const a = bucket("cp-from"), b = bucket("cp-to");
  put(a, "o");
  auto const c = client().CopyObject(a, "o", b, "dir/o", gcs::DestinationPredefinedAcl::PublicRead(), gcs::Projection::Full()).value();
  eq(role_of(c.acl(), "allUsers"), "READER");
  eq(read(b, "dir/o"), "data");
}

FEATURE("copy.override_metadata") {
  auto const b = bucket("cp-meta");
  put(b, "o", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_content_type("a/b").upsert_metadata("old", "1")));
  gcs::WithObjectMetadata const meta(gcs::ObjectMetadata().set_content_type("c/d").upsert_metadata("new", "2"));
  ok(client().CopyObject(b, "o", b, "c", meta).status());
  ok(client().RewriteObjectBlocking(b, "o", b, "r", meta, gcs::DestinationKmsKeyName(KMS)).status());
  for (auto const* name : {"c", "r"}) {
    eq(fresh(b, name).metadata(), Map{{"new", "2"}});
    eq(fresh(b, name).content_type(), "c/d");
  }
  if (GRPC) return note("DestinationKmsKeyName not checked: the client sends destination.kms_key, which must not be populated, instead of destination_kms_key");
  eq(fresh(b, "r").kms_key_name().rfind(KMS, 0), 0U);
}

FEATURE("copy.precondition") {
  auto const b = bucket("cp-cond");
  auto const gen = put(b, "o").generation();
  put(b, "c");
  auto const copy = [&](std::string const& to, auto... options) { return client().CopyObject(b, "o", b, to, options...); };
  fails(412, copy("c", gcs::IfGenerationMatch(0)));
  fails(412, copy("d", gcs::IfSourceGenerationMatch(1)));
  fails(412, copy("d", gcs::IfSourceMetagenerationMatch(9)));
  CHECK(!copy("d", gcs::IfSourceGenerationNotMatch(gen)));
  CHECK(!copy("d", gcs::IfSourceMetagenerationNotMatch(1)));
  fails(412, client().RewriteObjectBlocking(b, "o", b, "c", gcs::IfGenerationMatch(0)));
  CHECK(!exists(b, "d"));
  ok(copy("d", gcs::IfGenerationMatch(0), gcs::IfSourceGenerationMatch(gen), gcs::IfSourceMetagenerationNotMatch(9)).status());
}

FEATURE("copy.generation") {
  auto const b = bucket("cp-gen", gcs::BucketMetadata().enable_versioning());
  auto const old = put(b, "o", "old").generation();
  put(b, "o", "new");
  ok(client().CopyObject(b, "o", b, "o", gcs::SourceGeneration(old)).status());
  eq(read(b, "o"), "old");
}

FEATURE("rewrite.multi_call") {
  auto const b = bucket("rewrite"), to = bucket("rewrite-to", gcs::BucketMetadata().set_location("EU").set_storage_class("NEARLINE"));
  put(b, "o", DATA);
  gcs::MaxBytesRewrittenPerCall const limit(MB);
  auto first = client().RewriteObject(b, "o", to, "c", limit);
  auto const progress = first.Iterate().value();
  CHECK(!progress.done && !first.token().empty());
  eq(progress.object_size, DATA.size());
  eq(progress.total_bytes_rewritten, MB);
  eq(first.CurrentProgress().value().total_bytes_rewritten, MB);
  int calls = 0;
  auto rest = make_client(client_options()).ResumeRewriteObject(b, "o", to, "c", first.token(), limit);
  auto const o = rest.ResultWithProgressCallback([&](StatusOr<gcs::RewriteProgress> const& p) { ok(p.status()), ++calls; }).value();
  eq(calls, 3);
  eq(o.size(), DATA.size());
  eq(read(to, "c") == DATA, true);
  eq(client().RewriteObject(b, "o", to, "d", limit).Result().value().storage_class(), "NEARLINE");
}

FEATURE("compose.basic") {
  auto const b = bucket("compose");
  put(b, "1", "a"), put(b, "2", "b");
  ok(client().ComposeObject(b, {{"1", {}, {}}, {"2", {}, {}}}, "c", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_content_type("a/b")), gcs::DestinationPredefinedAcl::PublicRead()).status());
  auto const c = fresh(b, "c");
  eq(read(b, "c"), "ab");
  eq(c.component_count(), 2);
  eq(c.md5_hash(), "");
  eq(c.content_type(), "a/b");
  // More than 32 sources need several requests.
  std::vector<gcs::ComposeSourceObject> const sources(40, {"1", {}, {}});
  auto cl = client();
  auto const prefix = gcs::CreateRandomPrefixName("tmp-");
  eq(gcs::ComposeMany(cl, b, sources, prefix, "many", false, gcs::IfGenerationMatch(0)).value().size(), 40U);
  eq(read(b, "many"), std::string(40, 'a'));
  eq(list(b), Names{"1", "2", "c", "many"});
}

FEATURE("compose.precondition") {
  auto const b = bucket("compose-cond");
  auto const gen = put(b, "o").generation();
  auto const compose = [&](std::int64_t generation, auto... options) { return client().ComposeObject(b, {{"o", generation, generation}}, "c", options...); };
  if (GRPC) {
    fails(412, client().ComposeObject(b, {{"o", {}, gen + 1}}, "c"));
  } else {
    // ComposeSourceObject::if_generation_match is sent as sourceObjects[].ifGenerationMatch, a field the API does not have.
    note("target only: the SDK sends the source precondition outside of objectPreconditions, where the API does not look for it");
  }
  ok(compose(gen, gcs::IfGenerationMatch(0)).status());
  fails(404, compose(1));  // a source generation that does not exist
  fails(412, compose(gen, gcs::IfGenerationMatch(0)));
  fails(412, compose(gen, gcs::IfMetagenerationMatch(9)));
  ok(compose(gen, gcs::IfMetagenerationMatch(1)).status());
}

#if SDK3
FEATURE("compose.delete_sources") {
  auto const b = bucket("compose-del");
  put(b, "1", "a"), put(b, "2", "b");
  ok(client().ComposeObject(b, {{"1", {}, {}}, {"2", {}, {}}}, "c", gcs::DeleteSourceObjects(true)).status());
  eq(list(b), Names{"c"});
  eq(read(b, "c"), "ab");
}
#else
UNSUPPORTED("compose.delete_sources", "na", "no DeleteSourceObjects option for ComposeObject in 2.x");
#endif

FEATURE("move.object") {
  auto const b = bucket("move");
  auto const gen = put(b, "o").generation();
  put(b, "taken");
  fails(412, client().MoveObject(b, "o", "taken", gcs::IfGenerationMatch(0)));
  fails(412, client().MoveObject(b, "o", "m", gcs::IfSourceGenerationMatch(1)));
  eq(client().MoveObject(b, "o", "m", gcs::IfGenerationMatch(0), gcs::IfSourceGenerationMatch(gen), gcs::IfSourceMetagenerationMatch(1)).value().name(), "m");
  eq(list(b), Names{"m", "taken"});
  eq(read(b, "m"), "data");
}

// ---- customer-supplied keys ----

namespace {
std::string const KEY(32, 'k'), KEY2(32, 'K');
gcs::EncryptionKey key(std::string const& k) { return gcs::EncryptionKey::FromBinaryKey(k); }
gcs::SourceEncryptionKey source_key(std::string const& k) { return gcs::SourceEncryptionKey::FromBinaryKey(k); }
}  // namespace

FEATURE("csek.roundtrip") {
  auto const b = bucket("csek");
  put(b, "o", "secret", key(KEY));
  eq(read(b, "o", key(KEY)), "secret");
  auto const o = fresh(b, "o");
  CHECK(o.has_customer_encryption());
  eq(o.customer_encryption().encryption_algorithm, "AES256");
  eq(o.customer_encryption().key_sha256, gcs::EncryptionDataFromBinaryKey(KEY).sha256);
  std::mt19937_64 random(std::random_device{}());
  gcs::EncryptionKey const generated(gcs::CreateKeyFromGenerator(random));
  put(b, "p", "secret", generated);
  eq(read(b, "p", gcs::EncryptionKey::FromBase64Key(generated.value().key)), "secret");
}

FEATURE("csek.wrong_key") {
  auto const b = bucket("csek-wrong");
  put(b, "o", "secret", key(KEY));
  fails(400, client().ReadObject(b, "o").status());
  fails(400, client().ReadObject(b, "o", key(KEY2)).status());
}

FEATURE("csek.rotate") {
  auto const b = bucket("csek-rotate");
  put(b, "o", "secret", key(KEY));
  ok(client().RewriteObjectBlocking(b, "o", b, "o", source_key(KEY), key(KEY2)).status());
  eq(read(b, "o", key(KEY2)), "secret");
  fails(400, client().ReadObject(b, "o", key(KEY)).status());
}

FEATURE("csek.resumable") {
  auto const b = bucket("csek-res");
  auto w = client().WriteObject(b, "o", key(KEY), gcs::UploadBufferSize(256 * KB));
  w << DATA;
  w.Close();
  ok(w.metadata().status());
  eq(read(b, "o", key(KEY), gcs::ReadRange(5, 10)), DATA.substr(5, 5));
  eq(read(b, "o", key(KEY)) == DATA, true);
}

FEATURE("csek.compose_copy") {
  auto const b = bucket("csek-compose");
  put(b, "o", "x", key(KEY));
  ok(client().CopyObject(b, "o", b, "plain", source_key(KEY)).status());
  eq(read(b, "plain"), "x");
  auto const data = gcs::EncryptionDataFromBase64Key(key(KEY).value().key);
  ok(client().ComposeObject(b, {{"o", {}, {}}, {"o", {}, {}}}, "c", gcs::EncryptionKey(data)).status());
  eq(read(b, "c", key(KEY)), "xx");
  fails(400, client().ReadObject(b, "c").status());
}
