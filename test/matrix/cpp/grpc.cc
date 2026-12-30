// The clients that only speak gRPC: AsyncClient (also for appendable objects and several ranges over one stream) and
// StorageControlClient (folders).
#include "harness.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/storage/async/bucket_name.h"
#include "google/cloud/storage/async/idempotency_policy.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/read_all.h"
#include "google/cloud/storage/async/resume_policy.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storagecontrol/v2/storage_control_client.h"
#include "google/cloud/storagecontrol/v2/storage_control_options.h"
#include <tuple>
#include <variant>

namespace v2 = google::storage::v2;
namespace control_v2 = google::storage::control::v2;
namespace scc = gc::storagecontrol_v2;

namespace {
gcs::BucketMetadata hns() { return gcs::BucketMetadata().set_hierarchical_namespace({true}).set_iam_configuration({gcs::UniformBucketLevelAccess{true, {}}, {}}); }

// The kind of bucket appendable objects need.
std::string zonal(std::string const& name) {
  return bucket(name, hns().set_location("US-CENTRAL1").set_storage_class("RAPID").set_custom_placement_config({{"US-CENTRAL1-A"}}));
}

using Upload = std::pair<gcs::AsyncWriter, gcs::AsyncToken>;
void write(Upload& u, std::string const& data) { u.second = u.first.Write(std::move(u.second), gcs::WritePayload(data)).get().value(); }
// The state after a takeover is an object, otherwise a size.
std::size_t persisted(Upload const& u) {
  auto const state = u.first.PersistedState();
  auto const* o = std::get_if<v2::Object>(&state);
  return static_cast<std::size_t>(o ? o->size() : std::get<std::int64_t>(state));
}

bool finalized(std::string const& bucket, std::string const& name) {
#if SDK3
  return fresh(bucket, name).has_finalize_time();
#else  // not in ObjectMetadata
  return async().Open(gcs::BucketName(bucket), name).get().value().metadata().value().has_finalize_time();
#endif
}

std::string text(gcs::ReadPayload const& p) {
  std::string out;
  for (auto part : p.contents()) out.append(part);
  eq(out.size(), p.size());
  return out;
}
using Download = std::pair<gcs::AsyncReader, gcs::AsyncToken>;
StatusOr<gcs::ReadPayload> all(Download d) { return gcs::ReadAll(std::move(d.first), std::move(d.second)).get(); }
}  // namespace

// ---- AsyncClient ----

#if SDK3
ALSO_ASYNC("bucket.get") {
  gcs::BucketName const name(bucket("get-async"));
  auto const b = async().GetBucket(name).get().value();
  eq(b.name(), name.FullName());
  eq(b.bucket_id(), name.name());
  eq(gcs::MakeBucketName(b.name()).value(), name);
  v2::GetBucketRequest request;
  request.set_name(name.FullName());
  request.set_if_metageneration_match(9);
  fails(412, async().GetBucket(request).get());
}
#endif

ALSO_ASYNC("upload.bytes") {
  auto const b = bucket("up-async");
  gcs::BucketName const name(b);
  auto const o = async().InsertObject(name, "o", DATA).get().value();
  eq(o.size(), static_cast<std::int64_t>(DATA.size()));
  eq(read(b, "o") == DATA, true);
  v2::WriteObjectRequest request;
  auto& spec = *request.mutable_write_object_spec();
  spec.mutable_resource()->set_bucket(name.FullName());
  spec.mutable_resource()->set_name("o");
  spec.mutable_resource()->set_content_type("a/b");
  spec.set_if_generation_match(o.generation());
  gcs::WritePayload const parts(Names{"a", "bc"});
  CHECK(!parts.empty() && parts.size() == 3 && parts.payload().size() == 2);
  eq(async().InsertObject(request, parts).get().value().content_type(), "a/b");
  eq(read(b, "o"), "abc");
  fails(412, async().InsertObject(request, parts).get());
}

ALSO_ASYNC("upload.checksum_mismatch") {
  auto const b = bucket("up-badsum-async");
  // AsyncClient ignores their replacement, PrecomputedChecksumsOption.
  for (auto const& wrong : {Options{}.set<gcs::UseCrc32cValueOption>(1), Options{}.set<gcs::UseMD5ValueOption>(std::string(16, 'x'))}) {
    fails(400, async().InsertObject(gcs::BucketName(b), "o", "x"s, wrong).get());
    CHECK(!exists(b, "o"));
  }
}

ALSO_ASYNC("upload.stream") {
  auto const b = bucket("up-stream-async");
  auto const buffer = Options{}.set<gcs::BufferedUploadLwmOption>(256 * KB).set<gcs::BufferedUploadHwmOption>(MB);
  auto u = async().StartBufferedUpload(gcs::BucketName(b), "o", buffer).get().value();
  for (std::size_t i = 0; i < DATA.size(); i += 100'000) write(u, DATA.substr(i, 100'000));
  eq(u.first.Finalize(std::move(u.second)).get().value().size(), static_cast<std::int64_t>(DATA.size()));
  eq(read(b, "o") == DATA, true);
  // 2.x marks every message of the last payload as the last one, see #16778 of google-cloud-cpp.
  if (!SDK3) note("AsyncWriter::Finalize(token, payload) of 2.x silently cuts a payload after its first 2 MiB");
  u = async().StartUnbufferedUpload(gcs::BucketName(b), "unbuffered").get().value();
  eq(u.first.Finalize(std::move(u.second), gcs::WritePayload(DATA)).get().value().size(), static_cast<std::int64_t>(SDK3 ? DATA.size() : 2 * MB));
}

ALSO_ASYNC("upload.resume") {
  auto const b = bucket("up-resume-async");
  auto const half = 512 * KB;
  auto const start = [&](std::string const& name) {
    auto u = async().StartUnbufferedUpload(gcs::BucketName(b), name).get().value();
    write(u, DATA.substr(0, half));
    ok(u.first.Flush().get());
    return u.first.UploadId();
  };
  auto const id = start("o");
  // Flush() of 2.x does not wait for the server, which then may have less.
  auto const rest = [&](Upload const& u) {
    auto const size = persisted(u);
    SDK3 ? eq(size, half) : CHECK(size <= half);
    return DATA.substr(size);
  };
  if (!SDK3) note("AsyncWriter::Flush() of 2.x does not wait for the server; continued at the offset it reports");
  auto u = async().ResumeUnbufferedUpload(id).get().value();
  eq(u.first.UploadId(), id);
  write(u, rest(u));
  ok(u.first.Finalize(std::move(u.second)).get().status());
  eq(read(b, "o") == DATA, true);
  u = async().ResumeUnbufferedUpload(id).get().value();  // an already finished session
  CHECK(!u.second.valid());
  eq(std::get<v2::Object>(u.first.PersistedState()).size(), static_cast<std::int64_t>(DATA.size()));
  u = async().ResumeBufferedUpload(start("buffered")).get().value();
  write(u, rest(u));
  ok(u.first.Finalize(std::move(u.second)).get().status());
  eq(read(b, "buffered") == DATA, true);
}

ALSO_ASYNC("download.stream") {
  auto const b = bucket("down-async");
  put(b, "o", DATA);
  auto d = async().ReadObject(gcs::BucketName(b), "o").get().value();
  std::string got;
  while (d.second.valid()) {
    auto part = d.first.Read(std::move(d.second)).get().value();
    if (got.empty()) eq(part.first.metadata().value().size(), static_cast<std::int64_t>(DATA.size()));
    if (part.first.size() != 0) eq(part.first.offset(), static_cast<std::int64_t>(got.size()));
#if SDK3
    eq(part.first.cord_contents().size(), part.first.size());
#endif
    got += text(part.first);
    d.second = std::move(part.second);
  }
  eq(got == DATA, true);
  CHECK(!d.first.GetRequestMetadata().headers.empty());
  fails(404, gcs::ReadAll(async().ReadObject(gcs::BucketName(b), "missing")).get());
}

ALSO_ASYNC("download.range") {
  auto const b = bucket("down-range-async");
  put(b, "o", "0123456789");
  gcs::BucketName const name(b);
  eq(text(async().ReadObjectRange(name, "o", 2, 3).get().value()), "234");
  fails(416, async().ReadObjectRange(name, "o", 100, 3).get());
}

ALSO_ASYNC("object.delete") {
  auto const b = bucket("obj-del-async");
  gcs::BucketName const name(b);
  ok(async().DeleteObject(name, "o", put(b, "o").generation()).get());
  fails(404, async().DeleteObject(name, "o").get());
}

ALSO_ASYNC("compose.basic") {
  auto const b = bucket("compose-async");
  put(b, "1", "a"), put(b, "2", "b");
  std::vector<v2::ComposeObjectRequest::SourceObject> sources(2);
  sources[0].set_name("1"), sources[1].set_name("2");
  eq(async().ComposeObject(gcs::BucketName(b), "c", sources).get().value().component_count(), 2);
  eq(read(b, "c"), "ab");
}

ALSO_ASYNC("rewrite.multi_call") {
  auto const b = bucket("rewrite-async"), to = bucket("rewrite-async-to", gcs::BucketMetadata().set_location("EU"));
  put(b, "o", DATA);
  v2::RewriteObjectRequest request;
  request.set_source_bucket(gcs::BucketName(b).FullName());
  request.set_source_object("o");
  request.set_destination_bucket(gcs::BucketName(to).FullName());
  request.set_destination_name("c");
  request.set_max_bytes_rewritten_per_call(MB);
  auto started = async().StartRewrite(request);
  auto step = started.first.Iterate(std::move(started.second)).get().value();
  CHECK(!step.first.done() && step.second.valid());
  eq(step.first.total_bytes_rewritten(), static_cast<std::int64_t>(MB));
  request.set_rewrite_token(step.first.rewrite_token());
  auto resumed = async().ResumeRewrite(request);
  int calls = 0;
  for (auto token = std::move(resumed.second); token.valid(); ++calls) {
    step = resumed.first.Iterate(std::move(token)).get().value();
    token = std::move(step.second);
  }
  eq(calls, 3);
  CHECK(step.first.done());
  eq(read(to, "c") == DATA, true);
}

ALSO_ASYNC("client.retry") {
  auto const b = bucket("async-again");
  gcs::BucketName const name(b);
  auto const broken = [&](std::string const& rpc, int times) { fault(b, "", "", rpc, R"("status":503,"times":)" + std::to_string(times)); };
  auto const always = Options{}.set<gcs::AsyncIdempotencyPolicyOption>(gcs::MakeAlwaysRetryAsyncIdempotencyPolicy);
  broken("WriteObject", 2);
  fails(503, async().InsertObject(name, "o", "data"s, Options{}.set<gcs::AsyncIdempotencyPolicyOption>(gcs::MakeStrictAsyncIdempotencyPolicy)).get());
  ok(async().InsertObject(name, "o", "data"s, always).get().status());  // the second fault
  broken("ComposeObject", 2);
  v2::ComposeObjectRequest::SourceObject source;
  source.set_name("o");
  ok(async().ComposeObject(name, "c", {source}, Options(always).set<gcs::AsyncRetryPolicyOption>(gcs::LimitedTimeAsyncRetryPolicy(5s).clone())).get().status());
}

ALSO_ASYNC("client.retry_download") {
  auto const b = bucket("async-cut");
  put(b, "o", DATA);
  fault(b, "", "", "ReadObject", R"("truncate":1000000)");
  auto const resume = Options{}.set<gcs::ResumePolicyOption>(gcs::LimitedErrorCountResumePolicy(3));
  eq(text(gcs::ReadAll(async().ReadObject(gcs::BucketName(b), "o", resume)).get().value()) == DATA, true);
}

FEATURE("append.upload") {
  grpc_only();
  auto const b = zonal("append");
  auto const crc32c = gcs::ComputeCrc32cChecksum(DATA);
  v2::BidiWriteObjectRequest request;
  auto& spec = *request.mutable_write_object_spec();
  spec.mutable_resource()->set_bucket(gcs::BucketName(b).FullName());
  spec.mutable_resource()->set_name("log");
  spec.mutable_resource()->set_content_type("a/b");
  spec.set_appendable(true);  // only the overload with a name does it itself
  auto u = async().StartAppendableObjectUpload(request).get().value();
  write(u, DATA.substr(0, MB));
  ok(u.first.Flush().get());
  eq(persisted(u), MB);
  auto o = fresh(b, "log");
  CHECK(!finalized(b, "log"));
  eq(o.content_type(), "a/b");
  eq(read(b, "log") == DATA.substr(0, MB), true);
  write(u, DATA.substr(MB));
  auto const done = u.first.Finalize(std::move(u.second)).get().value();
  CHECK(done.has_finalize_time());
  o = fresh(b, "log");
  CHECK(finalized(b, "log") && o.generation() == done.generation());
  eq(o.size(), DATA.size());
  eq(o.crc32c(), crc32c);
  eq(read(b, "log") == DATA, true);
  // Only zonal buckets have such objects.
  CHECK(!async().StartAppendableObjectUpload(gcs::BucketName(bucket("append-not")), "o").get().ok());
}

FEATURE("append.takeover") {
  grpc_only();
  auto const b = zonal("takeover");
  gcs::BucketName const name(b);
  auto u = async().StartAppendableObjectUpload(name, "log").get().value();
  write(u, "one");
  ok(u.first.Close().get());
  auto const o = fresh(b, "log");
  CHECK(!finalized(b, "log"));
  u = async().ResumeAppendableObjectUpload(name, "log", o.generation()).get().value();
  eq(persisted(u), 3U);
  CHECK(!u.first.GetRequestMetadata().headers.empty());
  write(u, "two");
  eq(u.first.Finalize(std::move(u.second), gcs::WritePayload("!"s)).get().value().generation(), o.generation());
  CHECK(finalized(b, "log"));
  eq(read(b, "log"), "onetwo!");
}

FEATURE("read.multi_range") {
  grpc_only();
  auto const b = bucket("ranges");
  put(b, "o", DATA);
  gcs::BucketName const name(b);
  auto const size = static_cast<std::int64_t>(DATA.size());
  auto o = async().Open(name, "o").get().value();
#if SDK3
  CHECK(o.IsOpen());
#endif
  eq(o.metadata().value().size(), size);
  auto near = o.Read(5, 100), far = o.Read(MB, 2 * MB), last = o.ReadLast(7), rest = o.ReadFromOffset(size - 10);
  eq(text(all(std::move(last)).value()), DATA.substr(DATA.size() - 7));
  eq(text(all(std::move(far)).value()) == DATA.substr(MB, 2 * MB), true);
  eq(text(all(std::move(near)).value()), DATA.substr(5, 100));
  eq(text(all(std::move(rest)).value()), DATA.substr(DATA.size() - 10));
  auto const beyond = all(o.Read(size + 1, 10));
  fails(416, beyond);
  eq(beyond.status().code(), StatusCode::kOutOfRange);
  // Ranges requested together with the object, and the other options.
  auto const options = Options{}.set<gcs::MaximumRangeSizeOption>(MB).set<gcs::EnableMultiStreamOptimizationOption>(false).set<gcs::ResumePolicyOption>(gcs::StopOnConsecutiveErrorsResumePolicy());
#if SDK3
  o = async().Open(name, "o", gcs::AsyncClient::InitialReadRanges{{{0, 10}, {MB, 20}}}, options).get().value();
#else
  o = async().Open(name, "o", options).get().value();
#endif
  eq(text(all(o.Read(MB, 20)).value()), DATA.substr(MB, 20));
  eq(text(all(o.Read(0, 10)).value()), DATA.substr(0, 10));
  v2::BidiReadObjectSpec spec;
  spec.set_bucket(name.FullName());
  spec.set_object("o");
  spec.set_if_generation_match(1);
  fails(412, async().Open(spec).get());
}

// ---- StorageControlClient ----

namespace {
scc::StorageControlClient control() {
  static scc::StorageControlClient const shared(scc::MakeStorageControlConnection(
      Options{}
          .set<gc::EndpointOption>(HOST_PORT)
          .set<gc::UnifiedCredentialsOption>(gc::MakeInsecureCredentials())
          .set<gc::GrpcNumChannelsOption>(1)
          .set<scc::StorageControlRetryPolicyOption>(scc::StorageControlLimitedErrorCountRetryPolicy(4).clone())));
  return shared;
}

std::string parent(std::string const& bucket) { return "projects/_/buckets/" + bucket; }
std::string folder(std::string const& bucket, std::string const& id) { return parent(bucket) + "/folders/" + id; }
}  // namespace

void create_folder(std::string const& bucket, std::string const& id) { eq(control().CreateFolder(parent(bucket), {}, id).value().name(), folder(bucket, id)); }

FEATURE("folder.crud") {
  grpc_only();
  auto const b = bucket("folders", hns());
  create_folder(b, "a/");
  create_folder(b, "a/b/");
  fails(409, control().CreateFolder(parent(b), {}, "a/b/"));
  auto const f = control().GetFolder(folder(b, "a/b/")).value();
  eq(f.metageneration(), 1);
  CHECK(f.has_create_time() && f.has_update_time());
  eq(names(control().ListFolders(parent(b))), Names{folder(b, "a/"), folder(b, "a/b/")});
  control_v2::ListFoldersRequest request;
  request.set_parent(parent(b));
  request.set_prefix("a/b/");
  eq(names(control().ListFolders(request)), Names{folder(b, "a/b/")});
  fails(409, control().DeleteFolder(folder(b, "a/")));
  ok(control().DeleteFolder(folder(b, "a/b/")));
  fails(404, control().GetFolder(folder(b, "a/b/")));
#if SDK3
  put(b, "a/x/o");
  ok(control().DeleteFolderRecursive(folder(b, "a/")).get().status());
  eq(list(b), Names{});
#else
  ok(control().DeleteFolder(folder(b, "a/")));
#endif
  eq(names(control().ListFolders(parent(b))), Names{});
}

FEATURE("folder.rename") {
  grpc_only();
  auto const b = bucket("folder-rename", hns());
  put(b, "old/x"), put(b, "old/sub/y");
  eq(control().RenameFolder(folder(b, "old/"), "new/").get().value().name(), folder(b, "new/"));
  eq(list(b), Names{"new/sub/y", "new/x"});
  // Started and awaited separately.
  auto const operation = control().RenameFolder(gc::NoAwaitTag{}, folder(b, "new/"), "newer/").value();
  eq(control().RenameFolder(operation).get().value().name(), folder(b, "newer/"));
  eq(list(b), Names{"newer/sub/y", "newer/x"});
}

ALSO_ASYNC("object.contexts") {
  auto const b = bucket("obj-ctx-full");
#if SDK3
  put(b, "o", "x", gcs::WithObjectMetadata(gcs::ObjectMetadata().set_contexts(gcs::ObjectContexts().upsert("dept", {"hr", {}, {}}))));
  control_v2::ViewObjectFullContextRequest request;
  request.set_name(parent(b) + "/objects/o");
  request.set_context_key("dept");
  auto const c = control().ViewObjectFullContext(request).value();
  CHECK(c.type() == control_v2::ObjectFullContext::CUSTOM && c.create_time().seconds() > 0);
  eq(c.key() + "=" + c.value(), "dept=hr");
  request.set_context_key("none");
  fails(404, control().ViewObjectFullContext(request));
#else
  v2::WriteObjectRequest request;
  auto& resource = *request.mutable_write_object_spec()->mutable_resource();
  resource.set_bucket(gcs::BucketName(b).FullName());
  resource.set_name("o");
  (*resource.mutable_contexts()->mutable_custom())["dept"].set_value("hr");
  eq(async().InsertObject(request, "x"s).get().value().contexts().custom().at("dept").value(), "hr");
  auto const o = async().Open(gcs::BucketName(b), "o").get().value();
  eq(o.metadata().value().contexts().custom().at("dept").value(), "hr");
#endif
}

FEATURE("managed_folder.crud") {
  grpc_only();
  auto const b = bucket("managed", gcs::BucketMetadata().set_iam_configuration({gcs::UniformBucketLevelAccess{true, {}}, {}}));
  auto const name = parent(b) + "/managedFolders/m/";
  eq(control().CreateManagedFolder(parent(b), {}, "m/").value().name(), name);
  eq(control().GetManagedFolder(name).value().metageneration(), 1);
  eq(names(control().ListManagedFolders(parent(b))), Names{name});
#if SDK3
  control_v2::ManagedFolder m;
  m.set_name(name);
  auto& cache = (*m.mutable_rapid_cache_config()->mutable_policies())["us-central1-a"];
  cache.set_rapid_cache_id("us-central1-a");
  cache.set_ingest_on_write(control_v2::ManagedFolder::RapidCacheConfig::RapidCachePolicy::INGEST_ON_WRITE_ENABLED);
  google::protobuf::FieldMask mask;
  mask.add_paths("rapid_cache_config");
  eq(control().UpdateManagedFolder(m, mask).value().metageneration(), 2);
  eq(control().GetManagedFolder(name).value().rapid_cache_config().policies().at("us-central1-a").ingest_on_write(), cache.ingest_on_write());
#endif
  auto const viewer = [](google::iam::v1::Policy p) {
    auto& binding = *p.add_bindings();
    binding.set_role("roles/storage.objectViewer");
    binding.add_members("allUsers");
    return p;
  };
  ok(control().SetIamPolicy(name, viewer).status());
  eq(control().GetIamPolicy(name).value().bindings(0).members(0), "allUsers");
  eq(control().TestIamPermissions(name, {"storage.objects.get"}).value().permissions_size(), 1);
  put(b, "m/o");
  fails(409, control().DeleteManagedFolder(name));
  control_v2::DeleteManagedFolderRequest request;
  request.set_name(name);
  request.set_allow_non_empty(true);
  ok(control().DeleteManagedFolder(request));
  fails(404, control().GetManagedFolder(name));
}

FEATURE("folder.storage_layout") {
  grpc_only();
  auto const layout = [](std::string const& b) {
    auto const l = control().GetStorageLayout(parent(b) + "/storageLayout").value();
    eq(l.name(), parent(b) + "/storageLayout");
    return l;
  };
  auto const l = layout(bucket("layout", hns().set_location("EU")));
  eq(l.location(), "EU");
  eq(l.location_type(), "multi-region");
  CHECK(l.hierarchical_namespace().enabled());
  CHECK(!layout(bucket("layout-flat")).hierarchical_namespace().enabled());
}
