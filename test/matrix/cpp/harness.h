// Result reporting and helpers for the client matrix, see ../PROTOCOL.md.
// The suites cpp and cpp-grpc are the same program; MATRIX_TRANSPORT decides which client it uses.
// It also compiles with the last 2.x release; SDK3 is for what only 3.x has.
#pragma once
#include "google/cloud/storage/async/client.h"
#include "google/cloud/storage/client.h"
#include "google/cloud/version.h"
#include <chrono>
#include <fstream>
#include <iterator>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#define SDK3 (GOOGLE_CLOUD_CPP_VERSION_MAJOR >= 3)

namespace gc = google::cloud;
namespace gcs = google::cloud::storage;
using gc::Options;
using gc::Status;
using gc::StatusCode;
using gc::StatusOr;
using namespace std::string_literals;
using namespace std::chrono_literals;
using Clock = std::chrono::system_clock;
using Names = std::vector<std::string>;
using Map = std::map<std::string, std::string>;

// ---- features ----

struct NotAvailable : std::runtime_error {  // the SDK has no public API for the feature
  using std::runtime_error::runtime_error;
};

struct Feature {
  std::string name, status, text;  // text is the note of a pass and the reason of anything else
  void (*run)();
};

std::vector<Feature>& features();

struct Register {
  Register(std::string name, void (*run)(), std::string note = "") { features().push_back({name, "pass", note, run}); }
  Register(std::string name, std::string status, std::string reason) { features().push_back({name, status, reason, nullptr}); }
};

#define CONCAT_(a, b) a##b
#define CONCAT(a, b) CONCAT_(a, b)
// FEATURE("name") { ... } or FEATURE("name", "note about partial coverage") { ... }
#define FEATURE(...)                                                              \
  static void CONCAT(run_, __LINE__)();                                           \
  static Register CONCAT(register_, __LINE__){REGISTER_ARGS(__VA_ARGS__, "", "")}; \
  static void CONCAT(run_, __LINE__)()
#define REGISTER_ARGS(name, note, ...) name, CONCAT(run_, __LINE__), note
#define UNSUPPORTED(name, status, reason) static Register CONCAT(register_, __LINE__){name, status, reason}

// ALSO_ASYNC("name") { ... } continues a feature with AsyncClient in cpp-grpc.
std::map<std::string, void (*)()>& async_parts();
#define ALSO_ASYNC(name)                                                                 \
  static void CONCAT(run_, __LINE__)();                                                  \
  [[maybe_unused]] static bool const CONCAT(added_, __LINE__) = async_parts().emplace(name, &CONCAT(run_, __LINE__)).second; \
  static void CONCAT(run_, __LINE__)()

extern bool const GRPC;                  // this is cpp-grpc
void rest_only(std::string const& why);  // ends the feature as "na" in cpp-grpc
void grpc_only();                        // ends the feature as "na" in cpp
void note(std::string const& text);      // note of the running feature, for what only one transport lacks

// ---- assertions ----

template <class T, class = void>
struct Streamable : std::false_type {};
template <class T>
struct Streamable<T, std::void_t<decltype(std::declval<std::ostream&>() << std::declval<T const&>())>> : std::true_type {};
template <class T, class = void>
struct Range : std::false_type {};
template <class T>
struct Range<T, std::void_t<decltype(std::declval<T const&>().begin())>> : std::true_type {};

template <class T>
void show(std::ostream& os, T const& v) {
  if constexpr (Streamable<T>::value) {
    os << v;
  } else if constexpr (Range<T>::value) {
    os << "[";
    for (auto const& x : v) show(os, x), os << ", ";
    os << "]";
  } else {
    os << "<" << sizeof(T) << " bytes>";
  }
}
template <class A, class B>
void show(std::ostream& os, std::pair<A, B> const& v) {
  show(os, v.first), os << "=", show(os, v.second);
}

[[noreturn]] void failed(std::string const& what, int line);

template <class A, class B>
void eq(A const& got, B const& want, int line = __builtin_LINE()) {
  if (got == want) return;
  std::ostringstream os;
  os << "got ", show(os, got), os << ", want ", show(os, want);
  failed(os.str().substr(0, 1000), line);
}

#define CHECK(condition) ((condition) ? void() : failed("expected " #condition, __LINE__))

void ok(Status const& status, int line = __builtin_LINE());

// The call must have failed with this HTTP status, or the gRPC codes Cloud Storage uses instead.
void fails(int http, Status const& status, int line = __builtin_LINE());
template <class T>
void fails(int http, StatusOr<T> const& result, int line = __builtin_LINE()) {
  fails(http, result.status(), line);
}

// ---- the emulator ----

extern std::string const HOST, HOST_PORT, PROJECT, PREFIX, SA, DATA, KMS;  // PREFIX is the one of bucket names
constexpr std::size_t KB = 1024, MB = 1024 * KB;

Options client_options();  // endpoint, anonymous credentials, project and quick retries
std::shared_ptr<gc::Credentials> service_account();
gcs::Client make_client(Options options);
gcs::Client client();      // a copy of one shared client; copies are cheap and safe to use in parallel
gcs::AsyncClient async();  // gRPC only, shared as well

template <class... O>
std::string bucket(std::string const& name, gcs::BucketMetadata const& metadata = {}, O&&... options) {
  return client().CreateBucket(PREFIX + name, metadata, std::forward<O>(options)...).value().name();
}

void create_folder(std::string const& bucket, std::string const& id);  // gRPC only

inline gcs::BucketMetadata fresh(std::string const& bucket) { return client().GetBucketMetadata(bucket).value(); }
inline gcs::ObjectMetadata fresh(std::string const& bucket, std::string const& name) { return client().GetObjectMetadata(bucket, name).value(); }

inline gcs::BucketMetadata patch(std::string const& bucket, gcs::BucketMetadataPatchBuilder const& p) { return client().PatchBucket(bucket, p).value(); }

// Patches a bucket with the difference made by a function.
template <class F>
gcs::BucketMetadata edit(std::string const& bucket, F change) {
  auto const original = fresh(bucket);
  auto updated = original;
  change(updated);
  return client().PatchBucket(bucket, original, updated).value();
}

template <class... O>
gcs::ObjectMetadata put(std::string const& bucket, std::string const& name, std::string const& data = "data", O&&... options) {
  return client().InsertObject(bucket, name, data, std::forward<O>(options)...).value();
}

inline std::string slurp(gcs::ObjectReadStream stream) {
  std::string data{std::istreambuf_iterator<char>(stream), {}};
  ok(stream.status());
  return data;
}

template <class... O>
std::string read(std::string const& bucket, std::string const& name, O&&... options) {
  return slurp(client().ReadObject(bucket, name, std::forward<O>(options)...));
}

template <class R>
Names names(R&& range) {
  Names out;
  for (auto& x : range) out.push_back(x.value().name());
  return out;
}

template <class... O>
Names list(std::string const& bucket, O&&... options) {
  return names(client().ListObjects(bucket, std::forward<O>(options)...));
}

// Calls body(none, options...) with the request options for each combination of checksums. The body must take them
// as const: the client moves from Options variables it could change, a second call would get none.
template <class F>
void each_checksum(F body) {
#if SDK3
  using Algorithm = gcs::ChecksumAlgorithm;
  for (Algorithm a : {Algorithm::kNone, Algorithm::kCrc32c, Algorithm::kMD5, Algorithm::kCrc32cAndMD5}) {
    Options options;
    options.set<gcs::UploadChecksumValidationOption>(a).set<gcs::DownloadChecksumValidationOption>(a);
    body(a == Algorithm::kNone, options);
  }
#else
  for (bool crc32c : {false, true})
    for (bool md5 : {false, true}) body(!crc32c && !md5, gcs::DisableCrc32cChecksum(!crc32c), gcs::DisableMD5Hash(!md5));
#endif
}

inline bool exists(std::string const& bucket, std::string const& name) {
  auto o = client().GetObjectMetadata(bucket, name);
  if (!o) fails(404, o);
  return o.ok();
}

template <class Acl>
std::string role_of(std::vector<Acl> const& acl, std::string const& entity) {
  for (auto const& a : acl)
    if (a.entity().rfind(entity, 0) == 0) return a.role();
  return "";
}

// ---- plain HTTP, files ----

struct Response {
  long code = 0;
  Map headers;  // lower case names
  std::string body;
};
Response http(std::string const& method, std::string const& url, std::string const& body = "", Map const& headers = {});
// Makes requests for a bucket fail. The JSON API is matched by method and path after the bucket, gRPC by method name.
// `effect` is JSON, e.g. "status":503,"times":2
void fault(std::string const& bucket, std::string const& method, std::string const& path, std::string const& rpc, std::string const& effect);

std::string gzip(std::string const& data);

struct TempFile {
  explicit TempFile(std::string const& data = "");
  ~TempFile();
  std::string content() const;
  std::string path;
};
