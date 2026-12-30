// Access control lists and IAM.
#include "harness.h"

namespace {
std::string const USER = "user-a@b.c";
template <class Acl>
Acl entry(std::string const& entity, std::string const& role) {
  return Acl().set_entity(entity).set_role(role);
}
}  // namespace

FEATURE("acl.bucket") {
  using Acl = gcs::BucketAccessControl;
  auto const b = bucket("acl");
  auto const a = client().CreateBucketAcl(b, USER, Acl::ROLE_READER()).value();
  eq(Names{a.entity(), a.role(), a.email(), a.bucket(), a.kind()}, Names{USER, "READER", "a@b.c", b, "storage#bucketAccessControl"});
  CHECK(!a.id().empty() && !a.etag().empty() && !a.self_link().empty());
  eq(role_of(client().ListBucketAcl(b).value(), USER), "READER");
  eq(client().UpdateBucketAcl(b, entry<Acl>(USER, "WRITER")).value().role(), "WRITER");
  eq(client().PatchBucketAcl(b, USER, gcs::BucketAccessControlPatchBuilder().set_role("READER")).value().role(), "READER");
  auto const old = client().GetBucketAcl(b, USER).value();
  auto changed = old;
  eq(client().PatchBucketAcl(b, USER, old, changed.set_role(Acl::ROLE_OWNER())).value().role(), "OWNER");
  eq(client().GetBucketAcl(b, USER).value().role(), "OWNER");
  ok(client().DeleteBucketAcl(b, USER));
  fails(404, client().GetBucketAcl(b, USER));
  // The whole list as part of the bucket.
  auto acl = client().ListBucketAcl(b).value();
  acl.push_back(entry<Acl>("allUsers", "READER"));
  patch(b, gcs::BucketMetadataPatchBuilder().SetAcl(acl));
  eq(role_of(client().GetBucketMetadata(b, gcs::Projection::Full()).value().acl(), "allUsers"), "READER");
  auto const listed = bucket("acl-list", gcs::BucketMetadata().set_acl({entry<Acl>(USER, "READER"), entry<Acl>("allUsers", "READER")}));
  eq(client().GetBucketAcl(listed, USER).value().role(), "READER");
  auto const full = client().GetBucketMetadata(listed, gcs::Projection::Full()).value();
  auto edited = full;
  for (auto& x : edited.mutable_acl())
    if (x.entity() == USER) x.set_role("WRITER");
  ok(client().PatchBucket(listed, full, edited).status());
  eq(client().GetBucketAcl(listed, USER).value().role(), "WRITER");
}

FEATURE("acl.default_object") {
  using Acl = gcs::ObjectAccessControl;
  auto const b = bucket("acl-default");
  eq(client().CreateDefaultObjectAcl(b, USER, "READER").value().entity(), USER);
  eq(role_of(client().ListDefaultObjectAcl(b).value(), USER), "READER");
  eq(client().UpdateDefaultObjectAcl(b, entry<Acl>(USER, "OWNER")).value().role(), "OWNER");
  eq(client().PatchDefaultObjectAcl(b, USER, gcs::ObjectAccessControlPatchBuilder().set_role("READER")).value().role(), "READER");
  auto const old = client().GetDefaultObjectAcl(b, USER).value();
  auto changed = old;
  eq(client().PatchDefaultObjectAcl(b, USER, old, changed.set_role("OWNER")).value().role(), "OWNER");
  put(b, "o");
  eq(client().GetObjectAcl(b, "o", USER).value().role(), "OWNER");
  ok(client().DeleteDefaultObjectAcl(b, USER));
  fails(404, client().GetDefaultObjectAcl(b, USER));
  patch(b, gcs::BucketMetadataPatchBuilder().SetDefaultAcl({entry<Acl>("allUsers", "READER")}));
  eq(client().GetBucketMetadata(b, gcs::Projection::Full()).value().default_acl().size(), 1U);
  put(b, "p");
  eq(client().GetObjectAcl(b, "p", "allUsers").value().role(), "READER");
  auto const listed = bucket("acl-default-list", gcs::BucketMetadata().set_default_acl({entry<Acl>("allUsers", "READER")}));
  eq(client().GetDefaultObjectAcl(listed, "allUsers").value().role(), "READER");
  auto const full = client().GetBucketMetadata(listed, gcs::Projection::Full()).value();
  auto edited = full;
  edited.mutable_default_acl().push_back(entry<Acl>(USER, "OWNER"));
  ok(client().PatchBucket(listed, full, edited).status());
  eq(client().GetDefaultObjectAcl(listed, USER).value().role(), "OWNER");
}

FEATURE("acl.object") {
  using Acl = gcs::ObjectAccessControl;
  auto const b = bucket("acl-obj");
  auto const gen = put(b, "o").generation();
  auto const a = client().CreateObjectAcl(b, "o", USER, Acl::ROLE_READER(), gcs::Generation(gen)).value();
  eq(Names{a.entity(), a.role(), a.email(), a.bucket(), a.object(), a.kind()}, Names{USER, "READER", "a@b.c", b, "o", "storage#objectAccessControl"});
  eq(a.generation(), gen);
  eq(role_of(client().ListObjectAcl(b, "o").value(), USER), "READER");
  eq(client().UpdateObjectAcl(b, "o", entry<Acl>(USER, Acl::ROLE_OWNER())).value().role(), "OWNER");
  eq(client().PatchObjectAcl(b, "o", USER, gcs::ObjectAccessControlPatchBuilder().set_role("READER")).value().role(), "READER");
  auto const old = client().GetObjectAcl(b, "o", USER).value();
  auto changed = old;
  eq(client().PatchObjectAcl(b, "o", USER, old, changed.set_role("OWNER")).value().role(), "OWNER");
  ok(client().DeleteObjectAcl(b, "o", USER));
  fails(404, client().GetObjectAcl(b, "o", USER));
  // As part of the object.
  auto acl = client().ListObjectAcl(b, "o").value();
  acl.push_back(entry<Acl>("allUsers", "READER"));
  ok(client().PatchObject(b, "o", gcs::ObjectMetadataPatchBuilder().SetAcl(acl)).status());
  eq(client().GetObjectAcl(b, "o", "allUsers").value().role(), "READER");
  ok(client().PatchObject(b, "o", gcs::ObjectMetadataPatchBuilder().SetContentType("a/b"), gcs::PredefinedAcl::Private()).status());
  fails(404, client().GetObjectAcl(b, "o", "allUsers"));
  auto const full = client().GetObjectMetadata(b, "o", gcs::Projection::Full()).value();
  auto edited = full;
  edited.mutable_acl().push_back(entry<Acl>(USER, "READER"));
  ok(client().PatchObject(b, "o", full, edited).status());
  eq(client().GetObjectAcl(b, "o", USER).value().role(), "READER");
}

FEATURE("acl.entities") {
  auto const b = bucket("acl-kinds");
  auto const number = std::to_string(fresh(b).project_number());
  Names const entities{"group-g@b.c", "domain-b.c", "allUsers", "allAuthenticatedUsers", USER, "project-" + gcs::BucketAccessControl::TEAM_VIEWERS() + "-" + number,
                       "project-" + gcs::BucketAccessControl::TEAM_EDITORS() + "-" + number};
  for (auto const& e : entities) client().CreateBucketAcl(b, e, "READER").value();
  auto const acl = client().ListBucketAcl(b).value();
  for (auto const& e : entities) eq(role_of(acl, e), "READER");
  for (auto const& a : acl) {
    if (a.entity() == "domain-b.c") eq(a.domain(), "b.c");
    if (a.entity() == "group-g@b.c") eq(a.email(), "g@b.c");
    if (a.entity().rfind("project-owners-", 0) != 0) continue;
    CHECK(a.has_project_team());
    eq(a.project_team().team, gcs::TEAM_OWNERS());
    eq(a.project_team_as_optional().value().project_number, number);
  }
}

// ---- IAM ----

namespace {
std::string const VIEWER = "roles/storage.objectViewer";
auto const V3 = gcs::RequestedPolicyVersion(3);
gcs::NativeIamPolicy policy(std::string const& b) { return client().GetNativeBucketIamPolicy(b, V3).value(); }
gcs::NativeIamBinding find(gcs::NativeIamPolicy const& p, std::string const& role) {
  for (auto const& x : p.bindings())
    if (x.role() == role) return x;
  throw std::runtime_error("no binding for " + role);
}
}  // namespace

FEATURE("iam.get_set") {
  auto const b = bucket("iam");
  auto p = policy(b);
  CHECK(!p.etag().empty() && !find(p, "roles/storage.legacyBucketOwner").members().empty());
  p.bindings().emplace_back(VIEWER, Names{"allUsers"});
  auto const set = client().SetNativeBucketIamPolicy(b, p).value();
  CHECK(set.etag() != p.etag());
  p = policy(b);
  CHECK(p == set);
  eq(find(p, VIEWER).members(), Names{"allUsers"});
  for (auto& x : p.bindings())
    if (x.role() == VIEWER) x.members() = {"user:a@b.c"};
  ok(client().SetNativeBucketIamPolicy(b, p).status());
  eq(find(policy(b), VIEWER).members(), Names{"user:a@b.c"});
}

FEATURE("iam.etag_conflict") {
  auto const b = bucket("iam-etag");
  auto p = policy(b);
  ok(client().SetNativeBucketIamPolicy(b, p).status());
  p.bindings().emplace_back(VIEWER, Names{"allUsers"});
  fails(412, client().SetNativeBucketIamPolicy(b, p));
  p.set_etag(policy(b).etag());
  ok(client().SetNativeBucketIamPolicy(b, p).status());
}

FEATURE("iam.conditions") {
  auto const b = bucket("iam-cond");
  auto p = policy(b);
  p.set_version(3);
  gcs::NativeExpression const condition(R"(resource.name.startsWith("x"))", "t", "d");
  p.bindings().emplace_back(VIEWER, Names{"user:a@b.c"}, condition);
  ok(client().SetNativeBucketIamPolicy(b, p).status());
  p = policy(b);
  eq(p.version(), 3);
  auto changed = find(p, VIEWER);
  CHECK(changed.has_condition());
  eq(Names{changed.condition().expression(), changed.condition().title(), changed.condition().description()}, Names{condition.expression(), "t", "d"});
  changed.condition().set_title("t2");
  changed.condition().set_description("d2");
  changed.condition().set_expression("true");
  p.bindings() = {changed};
  ok(client().SetNativeBucketIamPolicy(b, p).status());
  eq(find(policy(b), VIEWER).condition().title(), "t2");
  changed.set_condition(condition);
  p = policy(b);
  p.bindings() = {changed};
  ok(client().SetNativeBucketIamPolicy(b, p).status());
  eq(find(policy(b), VIEWER).condition().title(), "t");
  changed.clear_condition();
  changed.set_role("roles/storage.objectAdmin");
  p = policy(b);
  p.bindings() = {changed};
  ok(client().SetNativeBucketIamPolicy(b, p).status());
  CHECK(!find(policy(b), "roles/storage.objectAdmin").has_condition());
  auto const parsed = gcs::NativeIamPolicy::CreateFromJson(p.ToJson()).value();
  CHECK(parsed.bindings() == p.bindings());
  eq(parsed.ToJson(), p.ToJson());  // operator== also compares "kind", which only policies read from JSON have
  CHECK(parsed == gcs::NativeIamPolicy::CreateFromJson(p.ToJson()).value());
}

FEATURE("iam.test_permissions") {
  Names const want{"storage.objects.get", "storage.objects.list"};
  eq(client().TestBucketIamPermissions(bucket("iam-test"), want).value(), want);
}
