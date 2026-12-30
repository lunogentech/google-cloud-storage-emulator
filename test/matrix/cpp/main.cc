// google-cloud-cpp (google::cloud::storage) against the emulator: runner and helpers.
#include "harness.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/grpc_plugin.h"
#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <curl/curl.h>
#include <iostream>
#include <mutex>
#include <nlohmann/json.hpp>
#include <thread>
#include <unistd.h>
#include <zlib.h>

namespace {
std::string env(char const* name) {
  auto const* v = std::getenv(name);
  return v ? v : "";
}
std::string big() {
  std::string s;
  while (s.size() < 3 * MB) s.push_back(static_cast<char>(s.size() % 256 ^ s.size() / 256 % 251));
  return s + "tail";
}
}  // namespace

bool const GRPC = env("MATRIX_TRANSPORT") == "grpc";
std::string const HOST = env("STORAGE_EMULATOR_HOST"), HOST_PORT = HOST.substr(HOST.find("://") + 3), PROJECT = "cpp-project", PREFIX = GRPC ? "cpp-grpc-" : "cpp-",
                  SA = "/fixtures/service-account.json", DATA = big(), KMS = "projects/p/locations/us/keyRings/r/cryptoKeys/k";

std::vector<Feature>& features() {
  static std::vector<Feature> list;
  return list;
}

std::map<std::string, void (*)()>& async_parts() {
  static std::map<std::string, void (*)()> parts;
  return parts;
}

void rest_only(std::string const& why) {
  if (GRPC) throw NotAvailable(why);
}
void grpc_only() {
  if (!GRPC) throw NotAvailable("gRPC only, see cpp-grpc");
}

thread_local std::string noted;
void note(std::string const& text) { noted = text; }

void failed(std::string const& what, int line) { throw std::runtime_error(what + " (line " + std::to_string(line) + ")"); }

void ok(Status const& status, int line) {
  if (!status.ok()) failed((std::ostringstream() << status).str(), line);
}

void fails(int http, Status const& status, int line) {
  static std::multimap<int, StatusCode> const codes{
      {304, GRPC ? StatusCode::kAborted : StatusCode::kFailedPrecondition}, {400, StatusCode::kInvalidArgument}, {403, StatusCode::kPermissionDenied}, {404, StatusCode::kNotFound},
      {409, GRPC ? StatusCode::kAlreadyExists : StatusCode::kAborted}, {409, GRPC ? StatusCode::kFailedPrecondition : StatusCode::kAborted},
      {412, StatusCode::kFailedPrecondition}, {416, StatusCode::kOutOfRange}, {503, StatusCode::kUnavailable}};
  // The exact HTTP status is only known when the error has details.
  auto const& details = status.error_info().metadata();
  auto const it = details.find("http_status_code");
  auto const range = codes.equal_range(http);
  bool const same = it != details.end() ? it->second == std::to_string(http)
                                        : std::any_of(range.first, range.second, [&](auto const& c) { return c.second == status.code(); });
  if (!same) failed("expected HTTP " + std::to_string(http) + ", got " + (std::ostringstream() << status).str(), line);
}

Options client_options() {
  return Options{}
      .set<gcs::RestEndpointOption>(HOST)  // over gRPC still the base of links and signed URLs
      .set<gc::EndpointOption>(HOST_PORT)
      .set<gc::UnifiedCredentialsOption>(gc::MakeInsecureCredentials())
      .set<gcs::ProjectIdOption>(PROJECT)
      .set<gcs::RetryPolicyOption>(gcs::LimitedErrorCountRetryPolicy(4).clone())
      .set<gcs::BackoffPolicyOption>(gcs::ExponentialBackoffPolicy(10ms, 100ms, 2.0).clone())
      .set<gcs::AsyncRetryPolicyOption>(gcs::LimitedErrorCountAsyncRetryPolicy(4).clone())
      .set<gc::GrpcNumChannelsOption>(4)
      .set<gc::storage_experimental::EnableGrpcMetricsOption>(false);
}

std::shared_ptr<gc::Credentials> service_account() {
#if SDK3
  return gc::MakeServiceAccountCredentialsFromFile(SA);
#else
  std::ifstream in(SA);
  return gc::MakeServiceAccountCredentials({std::istreambuf_iterator<char>(in), {}});
#endif
}

gcs::Client make_client(Options options) { return GRPC ? gcs::MakeGrpcClient(std::move(options)) : gcs::Client(std::move(options)); }

gcs::Client client() {
  static gcs::Client const shared = make_client(client_options());
  return shared;
}

gcs::AsyncClient async() {
  static gcs::AsyncClient const shared(client_options());
  return shared;
}

Response http(std::string const& method, std::string const& url, std::string const& body, Map const& headers) {
  Response r;
  auto* curl = curl_easy_init();
  curl_slist* list = curl_slist_append(nullptr, "Expect:");
  if (headers.count("Content-Type") == 0) list = curl_slist_append(list, "Content-Type:");
  for (auto const& h : headers) list = curl_slist_append(list, (h.first + ": " + h.second).c_str());
  auto write = +[](char* p, std::size_t, std::size_t n, void* out) { return static_cast<std::string*>(out)->append(p, n), n; };
  auto header = +[](char* p, std::size_t, std::size_t n, void* out) {
    std::string const line(p, n);
    auto const colon = line.find(": ");
    if (colon == std::string::npos) return n;
    auto key = line.substr(0, colon);
    std::transform(key.begin(), key.end(), key.begin(), [](unsigned char c) { return std::tolower(c); });
    (*static_cast<Map*>(out))[key] = line.substr(colon + 2, n - colon - 4);
    return n;
  };
  curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
  curl_easy_setopt(curl, CURLOPT_HTTPHEADER, list);
  if (method == "PUT" || method == "POST") {
    curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body.data());
    curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(body.size()));
  }
  curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, method.c_str());
  curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write);
  curl_easy_setopt(curl, CURLOPT_WRITEDATA, &r.body);
  curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, header);
  curl_easy_setopt(curl, CURLOPT_HEADERDATA, &r.headers);
  auto const code = curl_easy_perform(curl);
  curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &r.code);
  curl_slist_free_all(list);
  curl_easy_cleanup(curl);
  if (code != CURLE_OK) throw std::runtime_error(method + " " + url + ": " + curl_easy_strerror(code));
  return r;
}

void fault(std::string const& bucket, std::string const& method, std::string const& path, std::string const& rpc, std::string const& effect) {
  auto const target = GRPC ? "/google.storage.v2.Storage/" + rpc + "?bucket=projects/_/buckets/" + bucket : bucket + path;
  auto const json = R"({"method":")" + (GRPC ? "POST" : method) + R"(","path":")" + target + "\"," + effect + "}";
  eq(http("POST", HOST + "/_emulator/faults", json).code, 204);
}

std::string gzip(std::string const& data) {
  z_stream z{};
  deflateInit2(&z, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY);
  std::string out(deflateBound(&z, data.size()), '\0');
  z.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(data.data()));
  z.avail_in = static_cast<uInt>(data.size());
  z.next_out = reinterpret_cast<Bytef*>(&out[0]);
  z.avail_out = static_cast<uInt>(out.size());
  deflate(&z, Z_FINISH);
  out.resize(z.total_out);
  deflateEnd(&z);
  return out;
}

TempFile::TempFile(std::string const& data) {
  char name[] = "/tmp/suite-XXXXXX";
  close(mkstemp(name));
  path = name;
  std::ofstream(path, std::ios::binary) << data;
}
TempFile::~TempFile() { std::remove(path.c_str()); }
std::string TempFile::content() const {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), {}};
}

namespace {
void emit(std::string const& kind, std::string const& value) {
  static std::mutex mutex;
  std::lock_guard<std::mutex> lock(mutex);
  std::cout << "@" << kind << " " << value << std::endl;
}

void run(Feature const& f) {
  auto status = f.status, text = f.text;
  auto const start = std::chrono::steady_clock::now();
  noted.clear();
  try {
    if (f.run) f.run();
    if (auto const more = async_parts().find(f.name); GRPC && more != async_parts().end()) more->second();
    if (!noted.empty()) text = noted;
  } catch (NotAvailable const& e) {
    status = "na", text = e.what();
  } catch (std::exception const& e) {
    status = "fail", text = e.what();
    std::cerr << f.name + ": " + text + "\n";
  }
  std::chrono::duration<double, std::milli> const ms = std::chrono::steady_clock::now() - start;
  nlohmann::json result{{"feature", f.name}, {"status", status}, {"ms", std::round(ms.count() * 10) / 10}};
  if (!text.empty()) result[status == "pass" ? "note" : "reason"] = text;
  emit("matrix", result.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace));
}

// Whether a client without an explicit endpoint reaches the emulator, see client.emulator_env.
int probe() {
  auto c = make_client(Options{}
                           .set<gc::UnifiedCredentialsOption>(gc::MakeInsecureCredentials())
                           .set<gcs::RetryPolicyOption>(gcs::LimitedErrorCountRetryPolicy(0).clone()));
  auto const b = PREFIX + "env-" + std::to_string(getpid());
  return c.CreateBucket(b, gcs::BucketMetadata()).ok() && c.InsertObject(b, "o", "data").ok() ? 0 : 1;
}
}  // namespace

int main(int argc, char** argv) {
  curl_global_init(CURL_GLOBAL_ALL);
  if (argc > 1 && argv[1] == "probe"s) return probe();
  emit("sdk", R"({"name":"google-cloud-cpp storage","version":")" + gcs::version_string().substr(1) + "\"}");
  std::ifstream surface("surface.txt");
  for (std::string line; std::getline(surface, line);) emit("surface", line);
  std::atomic<std::size_t> next{0};
  std::vector<std::thread> pool;
  for (int i = 0; i != 8; ++i)
    pool.emplace_back([&] {
      for (std::size_t n; (n = next++) < features().size();) run(features()[n]);
    });
  for (auto& t : pool) t.join();
}
