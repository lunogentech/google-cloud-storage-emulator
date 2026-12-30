// Signed URLs and POST policies, signed locally with the key of the service account.
#include "harness.h"
#include <set>
#include <thread>

namespace {
// Only signs. A gRPC client with this key would try TLS on the plain text port, and
// its threads race with the cleanup of OpenSSL at exit (double free).
gcs::Client signer() {
  static gcs::Client const shared(client_options().set<gc::UnifiedCredentialsOption>(gc::MakeServiceAccountCredentialsFromFile(SA)));
  return shared;
}

// The scheme of V4 URLs does not follow the endpoint, it is https unless given.
template <class... O>
std::string v4(std::string const& method, std::string const& bucket, std::string const& name, O&&... options) {
  return signer().CreateV4SignedUrl(method, bucket, name, gcs::Scheme("http"), std::forward<O>(options)...).value();
}
}  // namespace

FEATURE("signed.v4_get") {
  auto const b = bucket("sig");
  auto const gen = put(b, "dir/a b+é").generation();
  eq(http("GET", v4("GET", b, "dir/a b+é", gcs::SignedUrlDuration(5min))).body, "data");
  eq(http("GET", v4("GET", b, "dir/a b+é", gcs::WithGeneration(gen), gcs::WithUserProject("payer"))).body, "data");
  CHECK(http("GET", v4("GET", b, "")).body.find("<Key>dir/") != std::string::npos);
  CHECK(http("GET", v4("GET", b, "", gcs::WithMarker("zzz"))).body.find("<Key>") == std::string::npos);
  eq(http("GET", v4("GET", b, "", gcs::WithMarker("a"), gcs::WithGenerationMarker(gen))).code, 200);
  CHECK(http("GET", v4("GET", b, "dir/a b+é", gcs::SigningAccount("matrix@matrix-project.iam.gserviceaccount.com"))).code == 200);
}

FEATURE("signed.v4_put") {
  auto const b = bucket("sig-put");
  auto const url = v4("PUT", b, "o", gcs::AddExtensionHeader("content-type", "a/b"));
  eq(http("PUT", url, "x", {{"Content-Type", "a/b"}}).code, 200);
  eq(fresh(b, "o").content_type(), "a/b");
  eq(read(b, "o"), "x");
}

FEATURE("signed.v4_headers_query") {
  auto const b = bucket("sig-hdr");
  eq(http("PUT", v4("PUT", b, "o", gcs::AddExtensionHeader("x-goog-meta-k", "v")), "x", {{"x-goog-meta-k", "v"}}).code, 200);
  eq(fresh(b, "o").metadata(), Map{{"k", "v"}});
  auto const r = http("GET", v4("GET", b, "o", gcs::WithResponseContentDisposition("attachment; filename=f"), gcs::WithResponseContentType("q/r"), gcs::AddQueryParameterOption("extra", "1")));
  eq(r.code, 200);
  eq(r.headers.at("content-disposition"), "attachment; filename=f");
  eq(r.headers.at("content-type"), "q/r");
}

FEATURE("signed.v4_resumable") {
  auto const b = bucket("sig-res");
  auto const start = http("POST", v4("POST", b, "o", gcs::AddExtensionHeader("x-goog-resumable", "start")), "", {{"x-goog-resumable", "start"}});
  eq(start.code, 201);
  eq(http("PUT", start.headers.at("location"), "resumed").code, 200);
  eq(read(b, "o"), "resumed");
}

FEATURE("signed.v4_delete") {
  auto const b = bucket("sig-del");
  put(b, "o");
  eq(http("DELETE", v4("DELETE", b, "o")).code, 204);
  CHECK(!exists(b, "o"));
}

FEATURE("signed.v2_get", "of the sub-resources only ?location is requested") {
  auto const b = bucket("sig-v2");
  put(b, "a b/o");
  auto const url = signer().CreateV2SignedUrl("GET", b, "a b/o", gcs::ExpirationTime(Clock::now() + 5min)).value();
  eq(url.rfind(HOST, 0), 0U);
  eq(http("GET", url).body, "data");
  auto const upload = signer().CreateV2SignedUrl("PUT", b, "o", gcs::MD5HashValue(gcs::ComputeMD5Hash("x")), gcs::ContentType("a/b"), gcs::AddExtensionHeader("x-goog-meta-k", "v")).value();
  eq(http("PUT", upload, "x", {{"Content-Type", "a/b"}, {"Content-MD5", gcs::ComputeMD5Hash("x")}, {"x-goog-meta-k", "v"}}).code, 200);
  eq(fresh(b, "o").metadata(), Map{{"k", "v"}});
  // Sub-resources are part of the signature, but the SDK leaves them out of the URL.
  auto const sign = [&](gcs::SubResourceOption const& resource) { return signer().CreateV2SignedUrl("GET", b, "", resource).value(); };
  CHECK(http("GET", sign(gcs::WithLocation()) + "&location").body.find("LocationConstraint") != std::string::npos);
  std::set<std::string> urls;
  for (auto const& resource : {gcs::WithAcl(), gcs::WithBilling(), gcs::WithCompose(), gcs::WithCors(), gcs::WithEncryption(), gcs::WithEncryptionConfig(),
                               gcs::WithLifecycle(), gcs::WithLogging(), gcs::WithStorageClass(), gcs::WithTagging()})
    urls.insert(sign(resource));
  eq(urls.size(), 10U);
}

FEATURE("signed.expired") {
  auto const b = bucket("sig-exp");
  put(b, "o");
  auto const old = Clock::now() - 10min;
  eq(http("GET", v4("GET", b, "o", gcs::SignedUrlTimestamp(old), gcs::SignedUrlDuration(20min))).code, 200);
  auto r = http("GET", v4("GET", b, "o", gcs::SignedUrlTimestamp(old), gcs::SignedUrlDuration(5min)));
  eq(r.code, 400);
  CHECK(r.body.find("ExpiredToken") != std::string::npos);
  auto const url = v4("GET", b, "o", gcs::SignedUrlDuration(1s));
  std::this_thread::sleep_for(2200ms);
  eq(http("GET", url).code, 400);
}

FEATURE("signed.url_styles", "the bucket-bound host name is only generated; it needs DNS and a load balancer to be served") {
  auto const b = bucket("sig-style");
  put(b, "o");
  auto const url = v4("GET", b, "o", gcs::VirtualHostname(true)), host = b + "." + HOST_PORT, prefix = "http://" + host;
  eq(url.substr(0, prefix.size()), prefix);
  eq(http("GET", HOST + url.substr(prefix.size()), "", {{"Host", host}}).body, "data");
  auto const bound = signer().CreateV4SignedUrl("GET", b, "o", gcs::BucketBoundHostname("cdn.test")).value();
  eq(bound.rfind("https://cdn.test/o?", 0), 0U);
}

FEATURE("signed.post_policy") {
  using Condition = gcs::PolicyDocumentCondition;
  auto const b = bucket("sig-post");
  auto const post = [](std::string const& url, Map const& fields, std::string const& data) {
    std::string body;
    for (auto const& f : fields) body += "--xyzzy\r\nContent-Disposition: form-data; name=\"" + f.first + "\"\r\n\r\n" + f.second + "\r\n";
    body += "--xyzzy\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n" + data + "\r\n--xyzzy--\r\n";
    return http("POST", url, body, {{"Content-Type", "multipart/form-data; boundary=xyzzy"}}).code;
  };
  gcs::PolicyDocumentV4 const document(b, "o", 5min, Clock::now(), {Condition::ContentLengthRange(0, 4), Condition::StartsWith("content-type", "a/")});
  auto const p = signer().GenerateSignedPostPolicyV4(document, gcs::Scheme("http"), gcs::AddExtensionField("x-goog-meta-k", "v"), gcs::PredefinedAcl::PublicRead()).value();
  eq(p.url, HOST + "/" + b + "/");
  eq(p.signing_algorithm, "GOOG4-RSA-SHA256");
  auto fields = p.required_form_fields;
  eq(fields.at("x-goog-date").rfind(gcs::FormatDateForForm(p), 0), 0U);
  fields["content-type"] = "a/b";
  eq(post(p.url, fields, "too long"), 400);
  eq(post(p.url, fields, "fine"), 204);
  auto const o = client().GetObjectMetadata(b, "o", gcs::Projection::Full()).value();
  eq(o.metadata(), Map{{"k", "v"}});
  eq(o.content_type(), "a/b");
  eq(role_of(o.acl(), "allUsers"), "READER");
  eq(read(b, "o"), "fine");
  fields["content-type"] = "x/y";
  eq(post(p.url, fields, "fine") / 100, 4);
  // The V2 document.
  auto const v2 = signer().CreateSignedPolicyDocument({Clock::now() + 5min, {Condition::ExactMatch("key", "v2"), Condition::ExactMatchObject("bucket", b)}}).value();
  eq(v2.access_id, "matrix@matrix-project.iam.gserviceaccount.com");
  eq(post(HOST + "/" + b + "/", {{"key", "v2"}, {"bucket", b}, {"GoogleAccessId", v2.access_id}, {"policy", v2.policy}, {"signature", v2.signature}}, "fine"), 204);
  eq(read(b, "v2"), "fine");
}
