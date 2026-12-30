// The emulator, the client and small helpers shared by all tests.
global using System.Net;
global using System.Net.Http.Headers;
global using System.Text;
global using Google.Apis.Storage.v1.Data;
global using Google.Cloud.Storage.V1;
global using static Env;
global using static Harness;
global using Obj = Google.Apis.Storage.v1.Data.Object;
using System.IO.Compression;
using System.Numerics;
using System.Security.Cryptography;
using System.Text.Json;
using Google.Api.Gax;
using Google.Apis.Auth.OAuth2;

static class Env
{
    public const string Project = "csharp-project", KeyFile = "/fixtures/service-account.json";
    public const string Kms = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
    public const int MB = 1 << 20;
    public static readonly string Host = Environment.GetEnvironmentVariable("STORAGE_EMULATOR_HOST");
    public static readonly StorageClient Client = new StorageClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.Build();
    public static readonly GoogleCredential Credential = CredentialFactory.FromFile<ServiceAccountCredential>(KeyFile).ToGoogleCredential();
    public static readonly byte[] Small = "data"u8.ToArray();
    public static readonly byte[] Data = [.. Enumerable.Range(0, 3 * MB).Select(i => (byte)(i * 7 + i / 256)), .. "tail"u8];
    public static readonly HttpClient Http = new(new HttpClientHandler { AllowAutoRedirect = false });

    public static Bucket NewBucket(string name, Bucket body = null, CreateBucketOptions options = null)
    {
        body ??= new Bucket();
        body.Name = "csharp-" + name;
        return Client.CreateBucket(Project, body, options);
    }

    /// <summary>Creates a bucket and returns its name.</summary>
    public static string Bucketed(string name, Bucket body = null, CreateBucketOptions options = null) => NewBucket(name, body, options).Name;

    /// <summary>Creates a bucket holding the given objects and returns its name.</summary>
    public static string Filled(string name, params string[] objects)
    {
        var bucket = Bucketed(name);
        foreach (var o in objects) Put(bucket, o);
        return bucket;
    }

    public static Bucket Versioned => new() { Versioning = new() { Enabled = true } };
    public static Bucket Hierarchical => new() { HierarchicalNamespace = new() { Enabled = true }, IamConfiguration = new() { UniformBucketLevelAccess = new() { Enabled = true } } };

    /// <summary>Patches the bucket and returns its fresh metadata.</summary>
    public static Bucket Change(string bucket, Bucket change, PatchBucketOptions options = null)
    {
        change.Name = bucket;
        Client.PatchBucket(change, options);
        return Client.GetBucket(bucket);
    }

    /// <summary>Replaces the bucket's metadata after an edit, the only way to unset a property.</summary>
    public static Bucket Replace(string bucket, Action<Bucket> edit)
    {
        var b = Client.GetBucket(bucket, new() { Projection = Projection.Full });
        edit(b);
        Client.UpdateBucket(b, new());
        return Client.GetBucket(bucket);
    }

    public static Obj Put(string bucket, string name, byte[] data = null, UploadObjectOptions options = null) =>
        Client.UploadObject(bucket, name, "text/plain", new MemoryStream(data ?? Small), options);

    public static Obj Put(Obj o, byte[] data = null, UploadObjectOptions options = null) => Client.UploadObject(o, new MemoryStream(data ?? Small), options);

    public static byte[] Read(string bucket, string name, DownloadObjectOptions options = null, StorageClient client = null)
    {
        using var ms = new MemoryStream();
        (client ?? Client).DownloadObject(bucket, name, ms, options);
        return ms.ToArray();
    }

    public static bool Exists(string bucket, string name) => Client.ListObjects(bucket, name).Any(o => o.Name == name);

    public static string[] Names(IEnumerable<Obj> objects) => [.. objects.Select(o => o.Name)];
    public static string[] Names(IEnumerable<Bucket> buckets) => [.. buckets.Select(b => b.Name)];

    /// <summary>Sets parameters of a request of the generated service in one expression.</summary>
    public static T With<T>(this T request, Action<T> set)
    {
        set(request);
        return request;
    }

    /// <summary>Plain HTTP.</summary>
    public static (int Status, HttpResponseMessage Response, byte[] Body) Send(HttpMethod method, string url, byte[] data = null, params (string, string)[] headers)
    {
        var req = new HttpRequestMessage(method, url) { Content = data == null ? null : new ByteArrayContent(data) };
        foreach (var (k, v) in headers)
            if (!req.Headers.TryAddWithoutValidation(k, v)) req.Content.Headers.TryAddWithoutValidation(k, v);
        return Send(req);
    }

    public static (int Status, HttpResponseMessage Response, byte[] Body) Send(HttpRequestMessage req)
    {
        var res = Http.Send(req);
        return ((int)res.StatusCode, res, res.Content.ReadAsByteArrayAsync().Result);
    }

    public static void Fault(object fault) => Eq(Send(HttpMethod.Post, Host + "/_emulator/faults", JsonSerializer.SerializeToUtf8Bytes(fault)).Status, 204);

    public static byte[] Gzip(byte[] data)
    {
        using var ms = new MemoryStream();
        using (var gz = new GZipStream(ms, CompressionLevel.Fastest)) gz.Write(data);
        return ms.ToArray();
    }

    public static string Md5(byte[] data) => Convert.ToBase64String(MD5.HashData(data));

    public static string Crc32c(byte[] data)
    {
        var crc = ~data.Aggregate(uint.MaxValue, BitOperations.Crc32C);
        return Convert.ToBase64String(BitConverter.GetBytes(crc).Reverse().ToArray());
    }
}
