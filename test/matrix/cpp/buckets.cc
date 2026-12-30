// Buckets: create, get, list, update, delete.
#include "harness.h"
#include <algorithm>

FEATURE("bucket.create") {
  auto const b = client().CreateBucket(PREFIX + "create", gcs::BucketMetadata()).value();
  eq(b.name(), PREFIX + "create");
  eq(b.location(), "US");
  eq(b.storage_class(), gcs::storage_class::Standard());
  eq(b.metageneration(), 1);
}

FEATURE("bucket.create_options") {
  auto const meta = gcs::BucketMetadata().set_location("EU").set_storage_class(gcs::storage_class::Nearline()).upsert_label("a", "b");
  ok(client().CreateBucketForProject(PREFIX + "options", PROJECT, meta).status());
  auto const b = fresh(PREFIX + "options");
  eq(b.location(), "EU");
  eq(b.location_type(), "multi-region");
  eq(b.storage_class(), "NEARLINE");
  eq(b.labels(), Map{{"a", "b"}});
}

FEATURE("bucket.create_duplicate") {
  bucket("dup");
  auto const again = client().CreateBucket(PREFIX + "dup", gcs::BucketMetadata());
  fails(409, again);
  eq(again.status().code(), StatusCode::kAlreadyExists);
}

FEATURE("bucket.create_predefined_acl") {
  using Acl = gcs::PredefinedAcl;
  using DefaultAcl = gcs::PredefinedDefaultObjectAcl;
  auto const make = [](std::string const& name, Acl acl, DefaultAcl default_acl) {
    return client().CreateBucket(PREFIX + "predef-" + name, gcs::BucketMetadata(), acl, default_acl, gcs::Projection::Full()).value();
  };
  auto b = make("public", Acl::PublicRead(), DefaultAcl::PublicRead());
  eq(role_of(b.acl(), "allUsers"), "READER");
  eq(role_of(b.default_acl(), "allUsers"), "READER");
  b = make("rw", Acl::PublicReadWrite(), DefaultAcl::BucketOwnerFullControl());
  eq(role_of(b.acl(), "allUsers"), "WRITER");
  eq(role_of(b.default_acl(), "project-owners"), "OWNER");
  b = make("auth", Acl::AuthenticatedRead(), DefaultAcl::AuthenticatedRead());
  eq(role_of(b.acl(), "allAuthenticatedUsers"), "READER");
  eq(role_of(b.default_acl(), "allAuthenticatedUsers"), "READER");
  b = make("private", Acl::Private(), DefaultAcl::Private());
  eq(role_of(b.acl(), "project-viewers"), "");
  eq(role_of(b.default_acl(), "project-owners"), "");
  b = make("project", Acl::ProjectPrivate(), DefaultAcl::ProjectPrivate());
  eq(role_of(b.acl(), "project-editors"), "OWNER");
  eq(role_of(b.default_acl(), "project-viewers"), "READER");
  b = make("owner", Acl::ProjectPrivate(), DefaultAcl::BucketOwnerRead());
  eq(role_of(b.default_acl(), "project-owners"), "READER");
}

FEATURE("bucket.get") {
  bucket("get");
  auto const b = client().GetBucketMetadata(PREFIX + "get", gcs::Projection::Full()).value();
  eq(b.id(), PREFIX + "get");
  eq(b.kind(), "storage#bucket");
  CHECK(!b.etag().empty() && !b.self_link().empty() && b.project_number() > 0 && b.updated() >= b.time_created());
  CHECK(Clock::now() - b.time_created() < 60s && b.time_created() - Clock::now() < 60s);
  CHECK(b.has_owner() && b.owner().entity.rfind("project-owners-", 0) == 0);
  if (!GRPC) CHECK(!client().GetBucketMetadata(PREFIX + "get", gcs::Projection::NoAcl()).value().has_owner());  // not sent over gRPC
  fails(304, client().GetBucketMetadata(PREFIX + "get", gcs::IfMetagenerationNotMatch(1)));
}

FEATURE("bucket.missing") {
  fails(404, client().GetBucketMetadata(PREFIX + "missing"));
  fails(404, client().DeleteBucket(PREFIX + "missing"));
}

FEATURE("bucket.list") {
  for (auto const* n : {"list-a", "list-b"}) bucket(n);
  Names const both{PREFIX + "list-a", PREFIX + "list-b"};
  gcs::Prefix const prefix(PREFIX + "list-");
  eq(names(client().ListBuckets(prefix)), both);
  eq(names(client().ListBucketsForProject(PROJECT, prefix, gcs::Projection::Full())), both);
  eq(names(client().ListBuckets(gcs::OverrideDefaultProject("other-project"))), Names{});
  auto const all = names(client().ListBuckets());
  CHECK(std::count(all.begin(), all.end(), both[0]) == 1);
}

FEATURE("bucket.list_paged") {
  for (auto const* n : {"page-a", "page-b", "page-c"}) bucket(n);
  gcs::Prefix const prefix(PREFIX + "page-");
  std::vector<Names> pages;
  for (auto& page : client().ListBucketsExtended(prefix, gcs::MaxResults(1), gcs::ReturnPartialSuccess(true))) {
    pages.emplace_back();
    for (auto const& b : page.value().buckets) pages.back().push_back(b.name());
    eq(page->unreachable, Names{});
  }
  eq(pages, std::vector<Names>{{PREFIX + "page-a"}, {PREFIX + "page-b"}, {PREFIX + "page-c"}});
  eq(names(client().ListBuckets(prefix, gcs::MaxResults(1))).size(), 3U);
}

FEATURE("bucket.update_labels") {
  auto const b = bucket("labels", gcs::BucketMetadata().upsert_label("keep", "1").upsert_label("drop", "1"));
  patch(b, gcs::BucketMetadataPatchBuilder().SetLabel("new", "2").ResetLabel("drop"));
  eq(fresh(b).labels(), Map{{"keep", "1"}, {"new", "2"}});
  edit(b, [](auto& m) { m.upsert_label("more", "3").delete_label("new"); });
  auto m = fresh(b);
  eq(m.labels(), Map{{"keep", "1"}, {"more", "3"}});
  CHECK(m.has_label("keep") && !m.has_label("new"));
  m.mutable_labels()["keep"] = "4";
  eq(client().UpdateBucket(b, m).value().label("keep"), "4");
  patch(b, gcs::BucketMetadataPatchBuilder().ResetLabels());
  eq(fresh(b).labels(), Map{});
}

FEATURE("bucket.precondition") {
  auto const b = bucket("precond");
  auto const change = gcs::BucketMetadataPatchBuilder().SetLabel("a", "b");
  fails(412, client().PatchBucket(b, change, gcs::IfMetagenerationMatch(99)));
  eq(client().PatchBucket(b, change, gcs::IfMetagenerationMatch(1)).value().metageneration(), 2);
  fails(412, client().UpdateBucket(b, fresh(b), gcs::IfMetagenerationMatch(1)));
  ok(client().UpdateBucket(b, fresh(b), gcs::IfMetagenerationNotMatch(1)).status());
  fails(412, client().GetBucketMetadata(b, gcs::IfMetagenerationMatch(99)));
  fails(412, client().DeleteBucket(b, gcs::IfMetagenerationMatch(99)));
}

FEATURE("bucket.delete") {
  auto const b = bucket("delete");
  put(b, "o"), put(b, "p/q");
  fails(409, client().DeleteBucket(b));
  auto c = client();
  ok(gcs::DeleteByPrefix(c, b, "p/", gcs::Versions(), gcs::UserProject(PROJECT)));
  eq(list(b), Names{"o"});
  ok(gcs::DeleteByPrefix(c, b, ""));
  ok(client().DeleteBucket(b, gcs::IfMetagenerationMatch(1)));
  fails(404, client().GetBucketMetadata(b));
}

UNSUPPORTED("bucket.soft_deleted", "na", "no SoftDeleted or Generation option for ListBuckets and GetBucketMetadata, and no RestoreBucket in storage::Client");

FEATURE("bucket.user_project") {
  auto const b = bucket("userproject", gcs::BucketMetadata().set_billing(gcs::BucketBilling(true)));
  CHECK(fresh(b).billing().requester_pays);
  gcs::UserProject const payer("payer-project");
  auto const paid = Options{}.set<gc::UserProjectOption>("payer-project");
  put(b, "o", "data", payer);
  eq(read(b, "o", payer), "data");
  eq(list(b, payer), Names{"o"});
  if (GRPC) note("the UserProject request option is silently ignored over gRPC, only UserProjectOption is sent");
  put(b, "p", "data", paid);
  eq(read(b, "p", paid), "data");
  eq(client().GetBucketMetadata(b, paid).value().name(), b);
  ok(client().DeleteObject(b, "o", payer, gcs::QuotaUser("quota"), gcs::UserIp("192.0.2.1")));
  patch(b, gcs::BucketMetadataPatchBuilder().SetBilling(false));
  CHECK(!fresh(b).billing_as_optional().value_or(gcs::BucketBilling()).requester_pays);
  patch(b, gcs::BucketMetadataPatchBuilder().ResetBilling());
  CHECK(!fresh(b).has_billing());
  edit(b, [](auto& m) { m.set_billing(gcs::BucketBilling(true)); });
  edit(b, [](auto& m) { m.reset_billing(); });
  CHECK(!fresh(b).has_billing());
}
