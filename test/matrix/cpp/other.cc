// Notifications, HMAC keys, transfer helpers and the behaviour of the client itself.
#include "harness.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/storage/grpc_plugin.h"
#include "google/cloud/storage/parallel_upload.h"
#include <algorithm>
#include <cstdlib>
#include <future>
#include <thread>

// ---- other resources ----

FEATURE("notification.crud") {
  rest_only("CreateNotification, GetNotification, ListNotifications and DeleteNotification are kUnimplemented in the gRPC client");
  auto const b = bucket("notif");
  auto const topic = "projects/" + PROJECT + "/topics/t";
  auto const meta = gcs::NotificationMetadata().append_event_type(gcs::event_type::ObjectFinalize()).append_event_type(gcs::event_type::ObjectDelete())
                        .set_object_name_prefix("p/").upsert_custom_attributes("a", "b");
  auto const id = client().CreateNotification(b, topic, gcs::payload_format::JsonApiV1(), meta).value().id();
  auto const n = client().GetNotification(b, id).value();
  CHECK(n.topic().find(topic) != std::string::npos && !n.etag().empty() && !n.self_link().empty());
  eq(n.kind(), "storage#notification");
  eq(n.custom_attributes(), Map{{"a", "b"}});
  CHECK(n.has_custom_attribute("a") && n.custom_attribute("a") == "b");
  eq(n.event_types(), Names{"OBJECT_FINALIZE", "OBJECT_DELETE"});
  eq(n.event_type_size(), 2U);
  eq(n.event_type(1), "OBJECT_DELETE");
  eq(n.object_name_prefix(), "p/");
  eq(n.payload_format(), "JSON_API_V1");
  // The same configuration once more, with changes.
  auto copy = n;
  copy.set_topic(topic).set_payload_format("NONE").delete_custom_attribute("a").mutable_custom_attributes()["c"] = "d";
  copy.mutable_event_types() = {gcs::event_type::ObjectMetadataUpdate(), gcs::event_type::ObjectArchive()};
  auto const second = client().CreateNotification(b, topic, gcs::payload_format::JsonApiV1(), copy).value();  // the argument wins
  eq(second.payload_format(), "JSON_API_V1");
  eq(second.custom_attributes(), Map{{"c", "d"}});
  eq(second.event_types(), Names{"OBJECT_METADATA_UPDATE", "OBJECT_ARCHIVE"});
  ok(client().DeleteNotification(b, second.id()));
  auto const all = client().CreateNotification(b, topic, gcs::payload_format::None(), gcs::NotificationMetadata()).value();
  eq(all.payload_format(), "NONE");
  eq(all.event_types(), Names{});
  auto const listed = client().ListNotifications(b).value();
  eq(listed.size(), 2U);
  CHECK(std::count(listed.begin(), listed.end(), n) == 1);
  ok(client().DeleteNotification(b, id));
  fails(404, client().GetNotification(b, id));
}

FEATURE("hmac.crud") {
  rest_only("CreateHmacKey, GetHmacKey, ListHmacKeys, UpdateHmacKey and DeleteHmacKey are kUnimplemented in the gRPC client");
  using Key = gcs::HmacKeyMetadata;
  auto const mail = "cpp@x.iam.gserviceaccount.com"s;
  auto const created = client().CreateHmacKey(mail).value();
  auto const& k = created.first;
  eq(created.second.size(), 40U);
  eq(Names{k.state(), k.service_account_email(), k.project_id(), k.kind()}, Names{Key::state_active(), mail, PROJECT, "storage#hmacKeyMetadata"});
  CHECK(!k.id().empty() && !k.etag().empty() && k.time_created() > Clock::time_point() && k.updated() >= k.time_created());
  auto const listed = [&](auto... options) {
    Names ids;
    for (auto& x : client().ListHmacKeys(gcs::ServiceAccountFilter(mail), options...)) ids.push_back(x.value().access_id());
    return ids;
  };
  eq(listed(gcs::MaxResults(1)), Names{k.access_id()});
  fails(400, client().DeleteHmacKey(k.access_id()));
  fails(412, client().UpdateHmacKey(k.access_id(), Key().set_state(Key::state_inactive()).set_etag("stale")));
  eq(client().UpdateHmacKey(k.access_id(), Key().set_state(Key::state_inactive()).set_etag(k.etag())).value().state(), "INACTIVE");
  eq(client().GetHmacKey(k.access_id(), gcs::OverrideDefaultProject(PROJECT)).value().state(), "INACTIVE");
  ok(client().DeleteHmacKey(k.access_id()));
  eq(client().GetHmacKey(k.access_id()).value().state(), Key::state_deleted());
  eq(listed(), Names{});
  listed(gcs::Deleted(true));  // no effect yet: sent as "deleted", while the API calls it showDeletedKeys
}

FEATURE("project.service_account") {
  rest_only("GetServiceAccount is kUnimplemented in the gRPC client");
  auto const s = client().GetServiceAccount().value();
  CHECK(s.email_address().find('@') != std::string::npos);
  eq(s.kind(), "storage#serviceAccount");
  eq(client().GetServiceAccountForProject(PROJECT).value(), s);
}

UNSUPPORTED("batch.requests", "na", "no batch API in storage::Client; DeleteByPrefix sends one request per object");

// ---- transfer helpers ----

UNSUPPORTED("transfer.upload_many", "na", "no helper for many files; ParallelUploadFile uploads one file in pieces");
UNSUPPORTED("transfer.download_many", "na", "no helper for many files, only DownloadToFile for a single one");

FEATURE("transfer.chunked_upload") {
  auto const b = bucket("tm-parallel");
  auto const data = DATA + DATA;
  TempFile const f(data);
  auto const meta = gcs::WithObjectMetadata(gcs::ObjectMetadata().set_content_type("a/b").upsert_metadata("k", "v"));
  auto const prefix = gcs::CreateRandomPrefixName("tmp-");
  auto const o = gcs::ParallelUploadFile(client(), f.path, b, "o", prefix, false, gcs::MaxStreams(4), gcs::MinStreamSize(MB), meta).value();
  eq(o.component_count(), 4);
  eq(o.metadata(), Map{{"k", "v"}});
  eq(read(b, "o") == data, true);
  ok(gcs::ParallelUploadFile(client(), f.path, b, "r", gcs::CreateRandomPrefixName(), false, gcs::NewResumableUploadSession(), gcs::MaxStreams(2), gcs::MinStreamSize(0), gcs::IfGenerationMatch(0)).status());
  eq(read(b, "r") == data, true);
  eq(list(b), Names{"o", "r"});  // the pieces are gone
}

FEATURE("transfer.chunked_download", "no download helper; the test reads ranges with ReadRange in parallel") {
  auto const b = bucket("tm-ranges");
  auto const gen = put(b, "o", DATA).generation();
  std::vector<std::future<std::string>> parts;
  for (std::size_t i = 0; i < DATA.size(); i += MB)
    parts.push_back(std::async(std::launch::async, [&, i] { return read(b, "o", gcs::ReadRange(i, std::min(i + MB, DATA.size())), gcs::Generation(gen)); }));
  std::string got;
  for (auto& p : parts) got += p.get();
  eq(got == DATA, true);
}

// ---- client behaviour ----

FEATURE("client.emulator_env") {
  auto const probe = [](std::string const& variables) { return std::system(("env " + variables + " GOOGLE_CLOUD_PROJECT=" + PROJECT + " ./suite probe").c_str()) == 0; };
  if (probe("")) return;
  if (GRPC) {
    CHECK(probe("CLOUD_STORAGE_EXPERIMENTAL_GRPC_TESTBENCH_ENDPOINT=" + HOST_PORT));
    throw NotAvailable("the gRPC client ignores STORAGE_EMULATOR_HOST; it reads CLOUD_STORAGE_EXPERIMENTAL_GRPC_TESTBENCH_ENDPOINT, which works with host:port");
  }
  CHECK(probe("CLOUD_STORAGE_EMULATOR_ENDPOINT=" + HOST));
  throw NotAvailable("the SDK ignores STORAGE_EMULATOR_HOST; it reads CLOUD_STORAGE_EMULATOR_ENDPOINT, which works with the same value");
}

namespace {
gcs::Client configured() {
  if (GRPC)
    return gcs::MakeGrpcClient(Options{}
                                   .set<gc::EndpointOption>(HOST_PORT)
                                   .set<gc::UnifiedCredentialsOption>(gc::MakeInsecureCredentials())
                                   .set<gcs::ProjectIdOption>(PROJECT)
                                   .set<gc::UserAgentProductsOption>({"matrix"})
                                   .set<gc::GrpcNumChannelsOption>(1)
                                   .set<gcs::TransferStallTimeoutOption>(10s)
                                   .set<gcs::DownloadStallTimeoutOption>(10s)
                                   .set<gc::storage_experimental::EnableGrpcMetricsOption>(false));
  auto options = Options{}
                         .set<gcs::RestEndpointOption>(HOST)
                         .set<gcs::IamEndpointOption>(HOST)
                         .set<gc::UnifiedCredentialsOption>(service_account())
                         .set<gcs::ProjectIdOption>(PROJECT)
                         .set<gc::UserAgentProductsOption>({"matrix"})
                         .set<gcs::RetryPolicyOption>(gcs::LimitedTimeRetryPolicy(5s).clone())
                         .set<gcs::ConnectionPoolSizeOption>(2)
                         .set<gcs::MaximumCurlSocketRecvSizeOption>(128 * KB)
                         .set<gcs::MaximumCurlSocketSendSizeOption>(128 * KB)
                         .set<gcs::TransferStallTimeoutOption>(10s)
                         .set<gcs::TransferStallMinimumRateOption>(1)
                         .set<gcs::DownloadStallTimeoutOption>(10s)
                         .set<gcs::DownloadStallMinimumRateOption>(1)
                         .set<gcs::EnableCurlSslLockingOption>(true)
                         .set<gcs::EnableCurlSigpipeHandlerOption>(true)
                         .set<gc::storage_experimental::HttpVersionOption>("1.1");
#if SDK3
  options.set<gc::storage_experimental::HttpConnectTimeoutOption>(5s);
#endif
  return gcs::Client(std::move(options));
}
}  // namespace

FEATURE("client.endpoint_option") {
  auto c = configured();
  auto const copy = c;
  CHECK(copy == c && c != client());
  auto const b = c.CreateBucket(PREFIX + "endpoint", gcs::BucketMetadata(), gcs::CustomHeader("x-goog-custom-audit-k", "v")).value().name();
  c.InsertObject(b, "o", DATA).value();
  eq(slurp(c.ReadObject(b, "o")) == DATA, true);
  if (GRPC) return;  // all other credentials need TLS
  gcs::Client const token(client_options().set<gc::UnifiedCredentialsOption>(gc::MakeAccessTokenCredentials("token", Clock::now() + 1h)));
  eq(gcs::Client(token).GetBucketMetadata(b).value().name(), b);
#if !SDK3  // the deprecated configuration
  auto const old = gcs::ClientOptions(gcs::oauth2::CreateAnonymousCredentials()).set_endpoint(HOST).set_project_id(PROJECT);
  eq(gcs::Client(old, gcs::LimitedErrorCountRetryPolicy(1)).GetBucketMetadata(b).value().name(), b);
#endif
}

FEATURE("client.error_details") {
  auto const status = client().GetBucketMetadata(PREFIX + "nope").status();
  eq(status.code(), StatusCode::kNotFound);
  if (GRPC) {
    note("code and message; the gRPC status has no google.rpc.ErrorInfo, whether the real service sends one could not be verified");
  } else {
    eq(status.error_info().reason(), "notFound");
    eq(status.error_info().domain(), "global");
    eq(status.error_info().metadata().at("http_status_code"), "404");
  }
  CHECK(status.message().find("does not exist") != std::string::npos);
  try {
    client().GetBucketMetadata(PREFIX + "nope").value();
    CHECK(!"value() must throw");
  } catch (gc::RuntimeStatusError const& e) {
    eq(e.status(), status);
  }
}

FEATURE("client.retry") {
  auto const b = bucket("retry");
  put(b, "retry-me");
  auto const unavailable = [&](std::string const& method, std::string const& path, std::string const& rpc, int times) {
    fault(b, method, path, rpc, R"("status":503,"times":)" + std::to_string(times));
  };
  unavailable("GET", "/o/retry-me", "GetObject", 2);
  eq(fresh(b, "retry-me").size(), 4U);
  unavailable("POST", "/o?", "WriteObject", 2);
  put(b, "o", "data", gcs::IfGenerationMatch(0));
  // Without a precondition the strict policy does not repeat an upload.
  auto strict = make_client(client_options().set<gcs::IdempotencyPolicyOption>(gcs::StrictIdempotencyPolicy().clone()));
  unavailable("POST", "/o?", "WriteObject", 1);
  fails(503, strict.InsertObject(b, "strict", "data"));
  auto always = make_client(client_options().set<gcs::IdempotencyPolicyOption>(gcs::AlwaysRetryIdempotencyPolicy().clone()));
  unavailable("POST", "/o?", "WriteObject", 1);
  ok(always.InsertObject(b, "always", "data").status());
  auto once = make_client(client_options().set<gcs::RetryPolicyOption>(gcs::LimitedErrorCountRetryPolicy(1).clone()));
  unavailable("GET", "/o/retry-me", "GetObject", 2);
  fails(503, once.GetObjectMetadata(b, "retry-me"));
  ok(once.GetObjectMetadata(b, "retry-me").status());
  unavailable("PUT", "/o?", "WriteObject", 2);  // the chunks of a resumable upload
  auto w = client().WriteObject(b, "stream", gcs::UploadBufferSize(MB));
  w << DATA;
  w.Close();
  eq(w.metadata().value().crc32c(), gcs::ComputeCrc32cChecksum(DATA));
}

FEATURE("client.retry_download") {
  auto const b = bucket("broken");
  put(b, "broken", DATA);
  fault(b, "GET", "/o/broken", "ReadObject", R"("truncate":1000000)");
  auto r = client().ReadObject(b, "broken");
  eq(std::string(std::istreambuf_iterator<char>(r), {}) == DATA, true);
  ok(r.status());
}

FEATURE("client.concurrency") {
  auto const b = bucket("parallel");
  auto const shared = client();  // threads need their own copy, which uses the same connections
  std::vector<std::future<std::string>> results;
  for (int i = 0; i != 20; ++i)
    results.push_back(std::async(std::launch::async, [&b, i, c = shared]() mutable {
      auto const name = "o" + std::to_string(i);
      c.InsertObject(b, name, std::to_string(i)).value();
      return slurp(c.ReadObject(b, name));
    }));
  for (int i = 0; i != 20; ++i) eq(results[i].get(), std::to_string(i));
}
