// Object metadata, versions, soft delete, holds and retention, listing.
#include "harness.h"
#include <set>
#include <variant>

using Patch = gcs::ObjectMetadataPatchBuilder;

namespace {
gcs::ObjectMetadata patch(std::string const& b, std::string const& name, Patch const& p) { return client().PatchObject(b, name, p).value(); }

// Patches an object with the difference made by a function.
template <class F>
gcs::ObjectMetadata edit(std::string const& b, std::string const& name, F change) {
  auto const original = fresh(b, name);
  auto updated = original;
  change(updated);
  return client().PatchObject(b, name, original, updated).value();
}

gcs::BucketMetadata versioned() { return gcs::BucketMetadata().enable_versioning(); }
}  // namespace

// ---- metadata ----

FEATURE("object.get") {
  auto const b = bucket("obj-get");
  auto const gen = put(b, "o").generation();
  auto const o = client().GetObjectMetadata(b, "o", gcs::Projection::Full(), gcs::Generation(gen)).value();
  eq(o.id(), b + "/o/" + std::to_string(gen));
  eq(o.kind(), "storage#object");
  eq(o.bucket(), b);
  eq(o.metageneration(), 1);
  eq(o.size(), 4U);
  eq(o.storage_class(), "STANDARD");
  CHECK(!o.etag().empty() && !o.self_link().empty());
  CHECK(o.media_link().find("generation=" + std::to_string(gen)) != std::string::npos);
  CHECK(Clock::now() - o.time_created() < 60s && o.updated() >= o.time_created() && o.time_storage_class_updated() >= o.time_created());
  CHECK(o.time_deleted() == Clock::time_point());
#if SDK3
  CHECK(o.has_finalize_time() && o.finalize_time() >= o.time_created());
#endif
  CHECK(o.has_owner() && !o.owner().entity.empty() && !o.acl().empty());
  CHECK(!client().GetObjectMetadata(b, "o", gcs::Projection::NoAcl()).value().has_owner());
}

FEATURE("object.exists", "no exists method; GetObjectMetadata succeeds or returns kNotFound") {
  auto const b = bucket("obj-exists");
  put(b, "o");
  CHECK(client().GetObjectMetadata(b, "o").ok());
  eq(client().GetObjectMetadata(b, "p").status().code(), StatusCode::kNotFound);
}

FEATURE("object.update") {
  auto const b = bucket("obj-update");
  put(b, "o");
  patch(b, "o", Patch().SetMetadata("k", "v").SetCacheControl("no-store").SetContentType("x/y").SetContentLanguage("hu").SetContentDisposition("inline").SetContentEncoding("identity"));
  auto o = fresh(b, "o");
  eq(Names{o.cache_control(), o.content_type(), o.content_language(), o.content_disposition(), o.content_encoding()}, Names{"no-store", "x/y", "hu", "inline", "identity"});
  eq(o.metadata(), Map{{"k", "v"}});
  eq(o.metageneration(), 2);
  o.set_content_type("full/update").upsert_metadata("k2", "v2");
  eq(client().UpdateObject(b, "o", o).value().metageneration(), 3);
  eq(fresh(b, "o").metadata(), Map{{"k", "v"}, {"k2", "v2"}});
  eq(edit(b, "o", [](auto& m) { m.set_content_language("de"); }).content_language(), "de");
  patch(b, "o", Patch().ResetCacheControl().ResetContentLanguage().ResetContentDisposition().ResetContentEncoding().ResetContentType());
  o = fresh(b, "o");
  eq(Names{o.cache_control(), o.content_type(), o.content_language(), o.content_disposition(), o.content_encoding()}, Names(5));
}

FEATURE("object.metadata_remove") {
  auto const b = bucket("obj-unset");
  put(b, "o", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().upsert_metadata("a", "1").upsert_metadata("b", "2").upsert_metadata("c", "3")));
  patch(b, "o", Patch().ResetMetadata("a"));
  eq(fresh(b, "o").metadata(), Map{{"b", "2"}, {"c", "3"}});
  edit(b, "o", [](auto& m) { m.delete_metadata("c"); });
  auto const o = fresh(b, "o");
  CHECK(o.has_metadata("b") && !o.has_metadata("c") && o.metadata("b") == "2");
  patch(b, "o", Patch().ResetMetadata());
  eq(fresh(b, "o").metadata(), Map{});
  edit(b, "o", [](auto& m) { m.mutable_metadata()["d"] = "4"; });
  eq(fresh(b, "o").metadata(), Map{{"d", "4"}});
}

FEATURE("object.precondition") {
  auto const b = bucket("obj-cond");
  auto const gen = put(b, "o").generation();
  auto const change = Patch().SetContentType("x/y");
  fails(412, client().PatchObject(b, "o", change, gcs::IfMetagenerationMatch(9)));
  eq(client().PatchObject(b, "o", change, gcs::IfMetagenerationMatch(1), gcs::IfGenerationMatch(gen)).value().metageneration(), 2);
  fails(412, client().UpdateObject(b, "o", fresh(b, "o"), gcs::IfMetagenerationMatch(1)));
  fails(304, client().GetObjectMetadata(b, "o", gcs::IfGenerationNotMatch(gen)));
  fails(304, client().GetObjectMetadata(b, "o", gcs::IfMetagenerationNotMatch(2)));
  ok(client().GetObjectMetadata(b, "o", gcs::IfMetagenerationNotMatch(1)).status());
}

FEATURE("object.storage_class") {
  auto const b = bucket("obj-class");
  put(b, "o", "data", gcs::ContentType("a/b"));
  auto const meta = fresh(b, "o").set_storage_class(gcs::storage_class::Nearline());
  eq(client().RewriteObjectBlocking(b, "o", b, "o", gcs::WithObjectMetadata(meta)).value().storage_class(), "NEARLINE");
  eq(fresh(b, "o").storage_class(), "NEARLINE");
  eq(fresh(b, "o").content_type(), "a/b");
}

FEATURE("object.custom_time") {
  auto const b = bucket("obj-time");
  put(b, "o");
  auto const when = Clock::from_time_t(1704153600);
  patch(b, "o", Patch().SetCustomTime(when));
  CHECK(fresh(b, "o").custom_time() == when);
  fails(400, client().PatchObject(b, "o", Patch().SetCustomTime(when - 24h)));
  fails(400, client().PatchObject(b, "o", Patch().ResetCustomTime()));
  auto const copy = client().CopyObject(b, "o", b, "p", gcs::WithObjectMetadata(fresh(b, "o").reset_custom_time())).value();
  CHECK(!copy.has_custom_time());
}

FEATURE("object.contexts") {
#if SDK3
  auto const b = bucket("obj-ctx");
  put(b, "o", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_contexts(gcs::ObjectContexts().upsert("dept", {"hr", {}, {}}).upsert("tier", {"1", {}, {}}))));
  auto const got = fresh(b, "o").contexts();
  CHECK(got.has_key("dept") && got.custom().size() == 2);
  auto const dept = got.custom().at("dept");
  eq(dept.value, "hr");
  CHECK(dept.create_time > Clock::time_point() && dept.update_time >= dept.create_time);
  patch(b, "o", Patch().SetContext("dept", "it").ResetContext("tier"));
  eq(fresh(b, "o").contexts().custom().size(), 1U);
  eq(fresh(b, "o").contexts().custom().at("dept").value, "it");
  edit(b, "o", [](auto& m) {
    auto c = m.contexts();
    CHECK(c.delete_key("dept"));
    m.set_contexts(c.upsert("site", {"bp", {}, {}}));
  });
  CHECK(fresh(b, "o").contexts().has_key("site") && !fresh(b, "o").contexts().has_key("dept"));
  patch(b, "o", Patch().ResetContexts());
  CHECK(!fresh(b, "o").has_contexts());
  edit(b, "o", [](auto& m) { m.set_contexts(gcs::ObjectContexts().upsert("k", {"v", {}, {}})); });
  CHECK(fresh(b, "o").has_contexts());
  edit(b, "o", [](auto& m) { m.reset_contexts(); });
  CHECK(!fresh(b, "o").has_contexts());
#else
  if (!GRPC) throw NotAvailable("no contexts in ObjectMetadata and ObjectMetadataPatchBuilder of 2.x");
  note("set and read only: ObjectMetadata of 2.x has no contexts, AsyncClient uploads and returns google.storage.v2.Object");
#endif
}

FEATURE("object.delete") {
  auto const b = bucket("obj-del");
  put(b, "o");
  ok(client().DeleteObject(b, "o"));
  CHECK(!exists(b, "o"));
  fails(404, client().DeleteObject(b, "o"));
}

FEATURE("object.delete_precondition") {
  auto const b = bucket("obj-delcond");
  auto const gen = put(b, "o").generation();
  fails(412, client().DeleteObject(b, "o", gcs::IfGenerationMatch(1)));
  fails(412, client().DeleteObject(b, "o", gcs::IfMetagenerationMatch(9)));
  ok(client().DeleteObject(b, "o", gcs::IfGenerationMatch(gen)));
}

// ---- versions, soft delete, holds ----

FEATURE("version.lifecycle") {
  auto const b = bucket("ver", versioned());
  auto const gen = put(b, "o").generation();
  ok(client().DeleteObject(b, "o"));
  CHECK(!exists(b, "o"));
  CHECK(client().GetObjectMetadata(b, "o", gcs::Generation(gen)).value().time_deleted() > Clock::time_point());
  eq(read(b, "o", gcs::Generation(gen)), "data");
  ok(client().DeleteObject(b, "o", gcs::Generation(gen)));
  eq(list(b, gcs::Versions(true)), Names{});
}

FEATURE("soft.restore") {
  auto const b = bucket("soft");
  auto const gen = put(b, "o", "data", gcs::PredefinedAcl::PublicRead()).generation();
  ok(client().DeleteObject(b, "o"));
  auto const o = client().GetObjectMetadata(b, "o", gcs::Generation(gen), gcs::SoftDeleted(true)).value();
  CHECK(o.has_soft_delete_time() && o.has_hard_delete_time() && o.hard_delete_time() > o.soft_delete_time());
  auto const back = client().RestoreObject(b, "o", gen, gcs::CopySourceAcl(true), gcs::IfGenerationMatch(0), gcs::Projection::Full()).value();
  CHECK(back.generation() != gen);
  eq(role_of(back.acl(), "allUsers"), "READER");
  eq(read(b, "o"), "data");
}

FEATURE("hold.temporary") {
  auto const b = bucket("hold-t");
  put(b, "o");
  CHECK(patch(b, "o", Patch().SetTemporaryHold(true)).temporary_hold());
  fails(403, client().DeleteObject(b, "o"));
  CHECK(!patch(b, "o", Patch().ResetTemporaryHold()).temporary_hold());
  edit(b, "o", [](auto& m) { m.set_temporary_hold(true); });
  fails(403, client().DeleteObject(b, "o"));
  edit(b, "o", [](auto& m) { m.set_temporary_hold(false); });
  ok(client().DeleteObject(b, "o"));
}

FEATURE("hold.event_based") {
  auto const b = bucket("hold-e");
  put(b, "o");
  CHECK(patch(b, "o", Patch().SetEventBasedHold(true)).event_based_hold());
  fails(403, client().DeleteObject(b, "o"));
  CHECK(!patch(b, "o", Patch().ResetEventBasedHold()).event_based_hold());
  edit(b, "o", [](auto& m) { m.set_event_based_hold(true); });
  fails(403, client().DeleteObject(b, "o"));
  edit(b, "o", [](auto& m) { m.set_event_based_hold(false); });
  ok(client().DeleteObject(b, "o"));
}

FEATURE("retention.object") {
  auto const b = bucket("retention", {}, gcs::EnableObjectRetention(true));
  auto const until = std::chrono::time_point_cast<std::chrono::seconds>(Clock::now()) + 1h;
  put(b, "o");
  if (GRPC && !SDK3) {
    fails(400, client().PatchObject(b, "o", Patch().SetRetention({gcs::ObjectRetentionUnlocked(), until})));  // an update without fields
    throw NotAvailable("the gRPC client of 2.x silently drops ObjectMetadata.retention, SetRetention and OverrideUnlockedRetention");
  }
  patch(b, "o", Patch().SetRetention({gcs::ObjectRetentionUnlocked(), until}));
  auto const o = fresh(b, "o");
  CHECK(o.has_retention() && o.retention() == (gcs::ObjectRetention{"Unlocked", until}) && o.retention_expiration_time() == until);
  fails(403, client().DeleteObject(b, "o"));
  CHECK(!client().PatchObject(b, "o", Patch().ResetRetention()).ok());
  ok(client().PatchObject(b, "o", Patch().ResetRetention(), gcs::OverrideUnlockedRetention(true)).status());
  CHECK(!fresh(b, "o").has_retention());
  ok(client().DeleteObject(b, "o"));
  put(b, "p", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_retention({gcs::ObjectRetentionLocked(), until})));
  fails(403, client().PatchObject(b, "p", Patch().SetRetention({"Locked", until - 30min}), gcs::OverrideUnlockedRetention(true)));
  put(b, "q", "x", gcs::WithObjectMetadata(fresh(b, "p").reset_retention()));
  CHECK(!fresh(b, "q").has_retention());
}

// ---- listing ----

namespace {
std::string filled(std::string const& name, Names const& objects, gcs::BucketMetadata const& meta = {}) {
  auto const b = bucket(name, meta);
  for (auto const& o : objects) put(b, o);
  return b;
}

// Prefixes are marked with "prefix:".
template <class... O>
Names list_all(std::string const& b, O&&... options) {
  Names out;
  for (auto& x : client().ListObjectsAndPrefixes(b, options...)) {
    auto const& item = x.value();
    out.push_back(std::holds_alternative<std::string>(item) ? "prefix:" + std::get<std::string>(item) : std::get<gcs::ObjectMetadata>(item).name());
  }
  return out;
}
}  // namespace

FEATURE("list.all") { eq(list(filled("ls", {"b", "a/2", "a/1", "A"})), Names{"A", "a/1", "a/2", "b"}); }

FEATURE("list.prefix") { eq(list(filled("ls-prefix", {"a/1", "a/2", "b"}), gcs::Prefix("a/")), Names{"a/1", "a/2"}); }

FEATURE("list.delimiter") {
  auto const b = filled("ls-delim", {"a/1", "a/2", "b", "c/d/e"});
  eq(list_all(b, gcs::Delimiter("/")), Names{"prefix:a/", "b", "prefix:c/"});
  eq(list(b, gcs::Delimiter("/")), Names{"b"});
  eq(list_all(b, gcs::Delimiter("/"), gcs::Prefix("c/")), Names{"prefix:c/d/"});
}

FEATURE("list.trailing_delimiter") {
  auto const got = list_all(filled("ls-trail", {"dir/", "dir/x", "z"}), gcs::Delimiter("/"), gcs::IncludeTrailingDelimiter(true));
  eq(got.size(), 3U);  // the order of an item and a prefix with the same name is not defined
  eq(std::set<std::string>(got.begin(), got.end()), std::set<std::string>{"dir/", "prefix:dir/", "z"});
}

FEATURE("list.paged", "pages and their tokens are hidden behind the StreamRange; resumed with StartOffset instead") {
  auto const b = filled("ls-page", {"a", "b", "c", "d", "e"});
  eq(list(b, gcs::MaxResults(2)), Names{"a", "b", "c", "d", "e"});
  eq(list_all(b, gcs::MaxResults(2)), Names{"a", "b", "c", "d", "e"});
  auto range = client().ListObjects(b, gcs::MaxResults(2));
  auto it = range.begin();
  ++it, ++it;
  eq(list(b, gcs::StartOffset(it->value().name())), Names{"c", "d", "e"});
}

FEATURE("list.offsets") { eq(list(filled("ls-off", {"a", "b", "c", "d", "e"}), gcs::StartOffset("b"), gcs::EndOffset("d")), Names{"b", "c"}); }

FEATURE("list.glob") { eq(list(filled("ls-glob", {"a.txt", "d/b.txt", "d/c.jpg"}), gcs::MatchGlob("**/*.txt")), Names{"a.txt", "d/b.txt"}); }

FEATURE("list.versions") {
  std::vector<gcs::ObjectMetadata> got;
  for (auto& o : client().ListObjects(filled("ls-ver", {"o", "o"}, versioned()), gcs::Versions(true))) got.push_back(o.value());
  eq(got.size(), 2U);
  CHECK(got[0].name() == "o" && got[1].name() == "o" && got[0].generation() < got[1].generation());
  CHECK(got[0].time_deleted() > Clock::time_point() && got[1].time_deleted() == Clock::time_point());
}

FEATURE("list.soft_deleted") {
  auto const b = filled("ls-soft", {"o"});
  ok(client().DeleteObject(b, "o"));
  eq(list(b, gcs::SoftDeleted(true)), Names{"o"});
  auto range = client().ListObjects(b, gcs::SoftDeleted(true));
  CHECK(range.begin()->value().has_soft_delete_time() && range.begin()->value().has_hard_delete_time());
}

FEATURE("list.fields") {
  auto range = client().ListObjects(filled("ls-fields", {"o"}), gcs::Fields(GRPC ? "objects.name,objects.size,next_page_token" : "items(name,size),nextPageToken"));
  auto const o = range.begin()->value();
  eq(o.name(), "o");
  eq(o.size(), 4U);
  CHECK(o.md5_hash().empty() && o.bucket().empty() && o.generation() == 0);
}

FEATURE("list.folders_as_prefixes") {
  auto const b = bucket("ls-folders", gcs::BucketMetadata().set_hierarchical_namespace({true}).set_iam_configuration({gcs::UniformBucketLevelAccess{true, {}}, {}}));
  if (GRPC) {
    create_folder(b, "empty/");
  } else {
    note("the folder is created with a plain HTTP call, folders need the gRPC control client");
    eq(http("POST", HOST + "/storage/v1/b/" + b + "/folders", R"({"name":"empty/"})", {{"Content-Type", "application/json"}}).code, 200);
  }
  eq(list_all(b, gcs::Delimiter("/"), gcs::IncludeFoldersAsPrefixes(true)), Names{"prefix:empty/"});
}

UNSUPPORTED("list.context_filter", "na", "no filter option for ListObjects; the headers offer Prefix, MatchGlob and offsets only");
