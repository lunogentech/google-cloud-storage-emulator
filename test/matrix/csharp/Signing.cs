using System.Xml.Linq;
using Google.Apis.Auth.OAuth2;
using Google.Apis.Upload;
using static Google.Cloud.Storage.V1.UrlSigner;

static class Signing
{
    static readonly UrlSigner signer = UrlSigner.FromCredential(Credential);
    static readonly Uri host = new(Host);
    static Options Valid => Options.FromDuration(TimeSpan.FromMinutes(5)).WithScheme(host.Scheme).WithHost(host.Host).WithPort(host.Port);

    static RequestTemplate Template(string bucket, string name, HttpMethod method) => RequestTemplate.FromBucket(bucket).WithObjectName(name).WithHttpMethod(method);
    static string Sign(string bucket, string name, HttpMethod method, Options options = null) => signer.Sign(Template(bucket, name, method), options ?? Valid);
    static Dictionary<string, IEnumerable<string>> Values(params (string, string)[] pairs) => pairs.ToDictionary(p => p.Item1, p => (IEnumerable<string>)[p.Item2]);

    static (int Status, HttpResponseMessage Response, byte[] Body) Post(SignedPostPolicy policy, byte[] file, params (string, string)[] extra)
    {
        var form = new MultipartFormDataContent("xyzzy");
        foreach (var (k, v) in policy.Fields.Select(f => (f.Key, f.Value.ToString())).Concat(extra)) form.Add(new ByteArrayContent(Encoding.UTF8.GetBytes(v)), $"\"{k}\"");
        form.Add(new ByteArrayContent(file), "\"file\"", "\"f\"");
        return Send(new(HttpMethod.Post, policy.PostUrl) { Content = form });
    }

    public static void Register()
    {
        Feature("signed.v4_get", async () =>
        {
            var b = Filled("sig", "a b+é/c");
            byte[] Get(string url) => Send(HttpMethod.Get, url).Body;
            Eq(Get(Sign(b, "a b+é/c", HttpMethod.Get)), Small);
            Check(Encoding.UTF8.GetString(Get(Sign(b, null, HttpMethod.Get))).Contains("<Key>"));

            // A signer of a client takes over its credential, scheme, host and port.
            using var client = new StorageClientBuilder { BaseUri = Host, GoogleCredential = Credential }.Build();
            var url = client.CreateUrlSigner().Sign(b, "a b+é/c", TimeSpan.FromMinutes(5), HttpMethod.Get, SigningVersion.V4);
            Check(url.StartsWith(Host + "/" + b));
            Eq(Get(url), Small);
            Eq(Get(await client.CreateUrlSigner().SignAsync(b, "a b+é/c", TimeSpan.FromMinutes(5), HttpMethod.Get)), Small);

            // Every way to load the service account signs alike; the HMAC signer uses another algorithm.
            var key = await client.CreateHmacKeyAsync("csharp-signing", "signer@b.c");
            var hmac = HmacBlobSigner.Create(key.Metadata.AccessId, key.Secret);
            Stream Json() => File.OpenRead(KeyFile);
            foreach (var (s, algorithm) in new (UrlSigner, string)[]
            {
                (UrlSigner.FromCredentialFile(KeyFile), "GOOG4-RSA-SHA256"), (await UrlSigner.FromCredentialFileAsync(KeyFile), "GOOG4-RSA-SHA256"),
                (UrlSigner.FromCredentialStream(Json()), "GOOG4-RSA-SHA256"), (await UrlSigner.FromCredentialStreamAsync(Json()), "GOOG4-RSA-SHA256"),
                (UrlSigner.FromServiceAccountPath(KeyFile), "GOOG4-RSA-SHA256"), (UrlSigner.FromServiceAccountData(Json()), "GOOG4-RSA-SHA256"),
                (UrlSigner.FromServiceAccountCredential((ServiceAccountCredential)Credential.UnderlyingCredential), "GOOG4-RSA-SHA256"), (UrlSigner.FromBlobSigner(hmac), "GOOG4-HMAC-SHA256"),
            })
            {
                url = await s.SignAsync(Template(b, "a b+é/c", HttpMethod.Get), Valid);
                Check(url.Contains("X-Goog-Algorithm=" + algorithm));
                Eq(Get(url), Small);
            }
            var at = BlobSignerParameters.ForTimestamp(new(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));
            Eq((at.Region, at.Service, at.RequestType, at.SignatureTimestamp.Year), ("auto", "storage", "goog4_request", 2026));
            Eq((hmac.Id, hmac.Algorithm, hmac.CreateSignature(Small, at)), (key.Metadata.AccessId, "GOOG4-HMAC-SHA256", await hmac.CreateSignatureAsync(Small, at, default)));
        });

        Feature("signed.v4_put", () =>
        {
            var b = Bucketed("sig-put");
            var url = signer.Sign(Template(b, "o", HttpMethod.Put).WithContentHeaders(Values(("Content-Type", "a/b"))), Valid);
            Eq(Send(HttpMethod.Put, url, Small, ("Content-Type", "a/b")).Status, 200);
            Eq((Client.GetObject(b, "o").ContentType, Read(b, "o")), ("a/b", Small));
        });

        Feature("signed.v4_headers_query", () =>
        {
            var b = Bucketed("sig-hdr");
            var url = signer.Sign(Template(b, "o", HttpMethod.Put).WithRequestHeaders(Values(("x-goog-meta-k", "v"))), Valid);
            Eq(Send(HttpMethod.Put, url, Small, ("x-goog-meta-k", "v")).Status, 200);
            Eq(Client.GetObject(b, "o").Metadata["k"], "v");
            var get = Template(b, "o", HttpMethod.Get).WithQueryParameters(Values(("response-content-disposition", "attachment; filename=f"), ("response-content-type", "q/r")));
            Eq((get.Bucket, get.ObjectName, get.HttpMethod.Method, get.QueryParameters.Count, get.RequestHeaders.Count, get.ContentHeaders.Count), (b, "o", "GET", 2, 0, 0));
            var headers = Send(HttpMethod.Get, signer.Sign(get, Valid)).Response.Content.Headers;
            Eq((headers.GetValues("Content-Disposition").Single(), headers.ContentType.ToString()), ("attachment; filename=f", "q/r"));

            // A template taken over from a request, here with a customer-supplied key.
            var key = EncryptionKey.Generate();
            var req = new HttpRequestMessage(HttpMethod.Put, (Uri)null) { Content = new ByteArrayContent(Small) { Headers = { { "Content-Type", "s/t" } } } };
            key.ModifyRequest(req);
            req.RequestUri = new(signer.Sign(RequestTemplate.FromBucket("other").WithBucket(b).WithObjectName("secret").WithHttpRequestMessage(req), Valid));
            Eq(Send(req).Status, 200);
            Eq((Client.GetObject(b, "secret").ContentType, Read(b, "secret", new() { EncryptionKey = key })), ("s/t", Small));
            Fails(400, () => Read(b, "secret"));
        });

        Feature("signed.v4_resumable", async () =>
        {
            var b = Bucketed("sig-res");
            var url = Sign(b, "o", ResumableHttpMethod);
            var session = SignedUrlResumableUpload.InitiateSession(url, new() { ModifySessionInitiationRequest = r => r.Headers.Add("x-goog-meta-k", "v") });
            Eq(Send(HttpMethod.Put, session.ToString(), "resumed"u8.ToArray()).Status, 200);
            Eq((Read(b, "o"), Client.GetObject(b, "o").Metadata["k"]), ("resumed"u8.ToArray(), "v"));
            Check((await SignedUrlResumableUpload.InitiateSessionAsync(url)).Host == host.Host);

            var steps = new Steps<IUploadProgress>();
            var upload = SignedUrlResumableUpload.Create(url, new MemoryStream(Data));
            upload.ChunkSize = MB;
            upload.ProgressChanged += steps.Report;
            var last = 0;
#if V4
            last = 1; // no event LastRequestExecuting
#else
            upload.LastRequestExecuting += _ => last++;
#endif
            Uri uri = null;
            upload.UploadSessionData += d => uri = d.UploadUri;
            Eq((upload.Upload().Status, upload.GetProgress().BytesSent, upload.ContentStream.Position), (UploadStatus.Completed, Data.Length, Data.Length));
            Eq((steps.Count(s => s.Status == UploadStatus.Uploading), last, uri != null, Read(b, "o")), (3, 1, true, Data));
            Eq((await SignedUrlResumableUpload.Create(url, new MemoryStream(Small)).UploadAsync()).Status, UploadStatus.Completed);
            Eq(Read(b, "o"), Small);
            // Resumes at the byte the server asks for.
            session = await SignedUrlResumableUpload.InitiateSessionAsync(url);
            Send(HttpMethod.Put, session.ToString(), Data[..MB], ("Content-Range", $"bytes 0-{MB - 1}/{Data.Length}"));
            long hashed = 0;
            upload = SignedUrlResumableUpload.Create(url, new MemoryStream(Data));
            upload.UploadStreamInterceptor = (_, _, n) => hashed += n;
            Eq((upload.Resume(session).Status, hashed, Read(b, "o")), (UploadStatus.Completed, Data.Length - MB, Data));
        }, Note4("4.x has no event LastRequestExecuting"));

        Feature("signed.v4_delete", () =>
        {
            var b = Filled("sig-del", "o");
            Eq(Send(HttpMethod.Delete, Sign(b, "o", HttpMethod.Delete)).Status, 204);
            Eq(Exists(b, "o"), false);
        });

        Feature("signed.v2_get", () =>
        {
            var b = Filled("sig-v2", "dir/a b");
            var url = Sign(b, "dir/a b", HttpMethod.Get, Valid.WithSigningVersion(SigningVersion.V2));
            Check(url.Contains("GoogleAccessId="));
            Eq(Send(HttpMethod.Get, url).Body, Small);
        });

        Feature("signed.expired", () =>
        {
            var b = Filled("sig-exp", "o");
            var url = Sign(b, "o", HttpMethod.Get, Valid.WithDuration(TimeSpan.FromSeconds(1)));
            var v2 = Sign(b, "o", HttpMethod.Get, Valid.WithExpiration(DateTimeOffset.UtcNow.AddSeconds(1)).WithSigningVersion(SigningVersion.V2));
            Eq(Send(HttpMethod.Get, url).Status, 200);
            Thread.Sleep(2200);
            foreach (var u in new[] { url, v2 })
            {
                var (status, _, body) = Send(HttpMethod.Get, u);
                Eq((status, Encoding.UTF8.GetString(body).Contains("ExpiredToken")), (400, true));
            }
            var tooLong = Options.FromExpiration(DateTimeOffset.UtcNow.AddDays(8));
            Check(tooLong.Expiration != null && tooLong.Duration == null);
            Throws<ArgumentOutOfRangeException>(() => Sign(b, "o", HttpMethod.Get, tooLong));
        });

        Feature("signed.url_styles", () =>
        {
            var b = Filled("sig-style", "o");
            foreach (var version in new[] { SigningVersion.Default, SigningVersion.V2 })
            {
                var url = new Uri(Sign(b, "o", HttpMethod.Get, Valid.WithUrlStyle(UrlStyle.VirtualHostedStyle).WithSigningVersion(version)));
                Eq(url.Authority, $"{b}.{host.Authority}");
                Eq(Send(HttpMethod.Get, Host + url.PathAndQuery, null, ("Host", url.Authority)).Body, Small);
            }
            var bound = Valid.WithBucketBoundHostname("cdn.test").WithScheme("https");
            Eq((bound.UrlStyle, bound.BucketBoundHostname, bound.Scheme, Valid.UrlStyle), (UrlStyle.BucketBoundHostname, "cdn.test", "https", UrlStyle.PathStyle));
            Check(Sign(b, "o", HttpMethod.Get, bound).StartsWith("https://cdn.test/o?"));
        }, note: "the bucket-bound host name is only generated; it needs DNS and a load balancer to be served");

        Feature("signed.post_policy", async () =>
        {
            var b = Bucketed("sig-post");
            var policy = PostPolicy.ForBucketAndKey("other", "o");
            policy.SetField(PostPolicyStandardElement.BucketName, b);
            policy.SetField(PostPolicyStandardElement.ObjectExpiry, DateTimeOffset.UtcNow.AddDays(1));
            policy.SetRange(PostPolicyStandardElement.ContentLength, 0, 4);
            policy.SetField(PostPolicyStandardElement.ContentType, "a/b");
            policy.SetField(PostPolicyStandardElement.CacheControl, "no-store");
            policy.SetField(PostPolicyStandardElement.ContentDisposition, "inline");
            policy.SetField(PostPolicyStandardElement.ContentEncoding, "identity");
            policy.SetField(PostPolicyStandardElement.Acl, "public-read");
            policy.SetField(PostPolicyStandardElement.SuccessActionStatus, HttpStatusCode.Created);
            policy.SetCustomField(PostPolicyCustomElement.GoogleMetadata, "x-goog-meta-k", "v");
            policy.SetCustomField(PostPolicyCustomElement.GoogleMetadata, "x-goog-meta-n", 7, n => $"<{n}>");
            var signed = signer.Sign(policy, Valid);
            Eq((policy.Bucket, policy.Fields["key"], signed.PostUrl), (b, "o", $"{Host}/{b}/"));
            Eq(Post(signed, "too long"u8.ToArray()).Status, 400);
            Eq(Exists(b, "o"), false);
            var (status, _, body) = Post(signed, "fine"u8.ToArray());
            Eq((status, XDocument.Parse(Encoding.UTF8.GetString(body)).Descendants("Key").Single().Value), (201, "o"));
            var o = Client.GetObject(b, "o", new() { Projection = Projection.Full });
            Eq((Read(b, "o"), o.ContentType, o.CacheControl, o.ContentDisposition, o.ContentEncoding), ("fine"u8.ToArray(), "a/b", "no-store", "inline", "identity"));
            Eq((o.Metadata["k"], o.Metadata["n"], o.Acl.Any(a => a.Entity == "allUsers")), ("v", "<7>", true));

            // Conditions on fields that the form fills in.
            policy = PostPolicy.ForBucketAndKeyStartsWith(b, "up/");
            policy.SetStartsWith(PostPolicyStandardElement.ContentType, "image/");
            policy.SetCustomStartsWith(PostPolicyCustomElement.GoogleMetadata, "x-goog-meta-k", "v");
            policy.SetField(PostPolicyStandardElement.SuccessActionRedirect, new Uri("https://a.test/done"));
            signed = await signer.SignAsync(policy, Valid);
            Eq(Post(signed, Small, ("key", "up/x"), ("Content-Type", "image/png"), ("x-goog-meta-k", "v2")).Response.Headers.Location.GetLeftPart(UriPartial.Path), "https://a.test/done");
            Eq((Client.GetObject(b, "up/x").ContentType, Client.GetObject(b, "up/x").Metadata["k"]), ("image/png", "v2"));
            Eq(Post(signed, Small, ("key", "elsewhere"), ("Content-Type", "image/png"), ("x-goog-meta-k", "v2")).Status, 400);
            Eq(Exists(b, "elsewhere"), false);
            Throws<NotSupportedException>(() => signer.Sign(policy, Valid.WithSigningVersion(SigningVersion.V2)));
        });
    }
}
