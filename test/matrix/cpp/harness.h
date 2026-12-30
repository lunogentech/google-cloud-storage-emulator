// Result reporting and helpers for the client matrix, see ../PROTOCOL.md.
#pragma once
#include "google/cloud/storage/client.h"
#include <chrono>
#include <fstream>
#include <iterator>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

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

// The call must have failed with this HTTP status.
void fails(int http, Status const& status, int line = __builtin_LINE());
template <class T>
void fails(int http, StatusOr<T> const& result, int line = __builtin_LINE()) {
  fails(http, result.status(), line);
}

// ---- the emulator ----

extern std::string const HOST, HOST_PORT, PROJECT, SA, DATA, KMS;
constexpr std::size_t KB = 1024, MB = 1024 * KB;

Options client_options();  // endpoint, anonymous credentials, project and quick retries
gcs::Client client();      // a copy of one shared client; copies are cheap and safe to use in parallel

template <class... O>
std::string bucket(std::string const& name, gcs::BucketMetadata const& metadata = {}, O&&... options) {
  return client().CreateBucket("cpp-" + name, metadata, std::forward<O>(options)...).value().name();
}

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
void fault(std::string const& json);

std::string gzip(std::string const& data);

struct TempFile {
  explicit TempFile(std::string const& data = "");
  ~TempFile();
  std::string content() const;
  std::string path;
};
