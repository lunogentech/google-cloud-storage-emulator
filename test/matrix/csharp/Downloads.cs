using System.IO.Pipelines;
using Google.Apis.Download;
using Google.Apis.Services;
using Google.Apis.Storage.v1;

static class Downloads
{
    /// <summary>A client that neither asks for gzip nor decompresses.</summary>
    static readonly StorageClient plain = new StorageClientImpl(new StorageService(new BaseClientService.Initializer { BaseUri = Host, GZipEnabled = false }), null);

    static string Gzipped(string bucket)
    {
        Put(new Obj { Bucket = Bucketed(bucket), Name = "o", ContentEncoding = "gzip", ContentType = "text/plain" }, Gzip(Data));
        return "csharp-" + bucket;
    }

    public static void Register()
    {
        Feature("download.bytes", async () =>
        {
            var o = Put(Bucketed("down"), "o", Data);
            Eq(Read(o.Bucket, "o"), Data);
            var ms = new MemoryStream();
            // The result carries what the response headers tell.
            var got = Client.DownloadObject(o, ms);
            Eq((ms.ToArray(), got.Generation, got.Metageneration, got.ETag.Trim('"'), got.Crc32c, got.Md5Hash, got.ContentType), (Data, o.Generation, 1, o.ETag, o.Crc32c, o.Md5Hash, "text/plain"));
            ms = new MemoryStream();
            await Client.DownloadObjectAsync(o, ms);
            Eq(ms.ToArray(), Data);
        });

        Feature("download.file", () =>
        {
            var b = Bucketed("down-file");
            Put(b, "o", Data);
            var path = Path.GetTempFileName();
            using (var file = File.Create(path)) Client.DownloadObject(b, "o", file);
            Eq(File.ReadAllBytes(path), Data);
        }, note: "no file helper in this SDK; a FileStream is passed");

        Feature("download.stream", async () =>
        {
            var b = Bucketed("down-stream");
            Put(b, "o", Data);
            // The SDK pushes into a stream; a pipe turns that into incremental reads.
            var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 200_000, resumeWriterThreshold: 100_000));
            var steps = new Steps<IDownloadProgress>();
            var download = Client.DownloadObjectAsync(b, "o", pipe.Writer.AsStream(), new() { ChunkSize = 64 * 1024 }, progress: steps);
            var completed = download.ContinueWith(t => pipe.Writer.Complete(t.Exception));
            var got = new MemoryStream();
            var buffer = new byte[10_000];
            for (int n; (n = await pipe.Reader.AsStream().ReadAsync(buffer)) > 0;) got.Write(buffer, 0, n);
            await download;
            Eq(got.ToArray(), Data);
            Eq((steps[0].Status, steps.Count(s => s.Status == DownloadStatus.Downloading), steps[^1].Status), (DownloadStatus.NotStarted, 48, DownloadStatus.Completed));
        });

        Feature("download.range", async () =>
        {
            var b = Bucketed("down-range");
            Put(b, "o", "0123456789"u8.ToArray());
            var ms = new MemoryStream();
            var got = Client.DownloadObject(b, "o", ms, new() { Range = new RangeHeaderValue(2, 4) });
            Eq((ms.ToArray(), Read(b, "o", new() { Range = new RangeHeaderValue(7, null) })), ("234"u8.ToArray(), "789"u8.ToArray()));
            // The real service sends no hash for a part of an object, so the SDK has nothing to validate.
            Eq((got.Crc32c, got.Md5Hash), ((string?)null, (string?)null));
            ms = new MemoryStream();
            await Client.Service.Objects.Get(b, "o").DownloadRangeAsync(ms, new RangeHeaderValue(0, 1));
            Eq(ms.ToArray(), "01"u8.ToArray());
        });

        Feature("download.suffix", () =>
        {
            var b = Bucketed("down-suffix");
            Put(b, "o", "0123456789"u8.ToArray());
            Eq(Read(b, "o", new() { Range = new RangeHeaderValue(null, 3) }), "789"u8.ToArray());
        });

        Feature("download.chunked", () =>
        {
            var b = Bucketed("down-chunked");
            Put(b, "o", Data);
            var ms = new MemoryStream();
            for (var i = 0; i < Data.Length; i += MB)
                Client.DownloadObject(b, "o", ms, new() { Range = new RangeHeaderValue(i, i + MB - 1), ChunkSize = 100_000 });
            Eq(ms.ToArray(), Data);
        }, note: "ChunkSize only sizes the buffer of a single request; chunks are requested through the Range option");

        Feature("download.generation", () =>
        {
            var b = Bucketed("down-gen", Versioned);
            var old = Put(b, "o", "old"u8.ToArray()).Generation;
            Put(b, "o", "new"u8.ToArray());
            Eq((Read(b, "o", new() { Generation = old }), Read(b, "o")), ("old"u8.ToArray(), "new"u8.ToArray()));
        });

        Feature("download.gzip_transcoded", () =>
        {
            var b = Gzipped("down-gz");
            Eq(Read(b, "o"), Data); // decompressed by the client
            // Decompressed by the server, see DownloadGzippedFile_NoClientDecompression_* of the SDK's integration tests.
            Eq(Read(b, "o", new() { DownloadValidationMode = DownloadValidationMode.Automatic }, plain), Data);
            Eq(Read(b, "o", new() { DownloadValidationMode = DownloadValidationMode.Never }, plain), Data);
        });

        Feature("download.gzip_raw", () =>
        {
            var b = Gzipped("down-gzraw");
            var ms = new MemoryStream();
            var progress = new MediaDownloader(plain.Service) { ModifyRequest = r => r.Headers.AcceptEncoding.ParseAdd("gzip") }.Download($"{Host}/storage/v1/b/{b}/o/o", ms);
            Eq((progress.Status, ms.ToArray()), (DownloadStatus.Completed, Gzip(Data)));
        }, note: "no option in StorageClient; through the public MediaDownloader and a StorageService with GZipEnabled=false");

        Feature("download.checksum", () =>
        {
            var b = Bucketed("down-sum");
            Put(b, "o", Data);
            foreach (var mode in new[] { DownloadValidationMode.Always, DownloadValidationMode.Automatic, DownloadValidationMode.Never })
            {
                var ms = new MemoryStream();
                Eq((Client.DownloadObject(b, "o", ms, new() { DownloadValidationMode = mode }).Crc32c, ms.ToArray()), (Crc32c(Data), Data));
            }
        });

        Feature("download.precondition", () =>
        {
            var b = Bucketed("down-cond");
            var gen = Put(b, "o").Generation;
            Eq(Read(b, "o", new() { IfGenerationMatch = gen, IfMetagenerationMatch = 1 }), Small);
            Eq(Read(b, "o", new() { IfGenerationNotMatch = 1, IfMetagenerationNotMatch = 9 }), Small);
            Fails(412, () => Read(b, "o", new() { IfGenerationMatch = 1 }));
            Fails(412, () => Read(b, "o", new() { IfMetagenerationMatch = 9 }));
            Fails(304, () => Read(b, "o", new() { IfGenerationNotMatch = gen }));
            Fails(304, () => Read(b, "o", new() { IfMetagenerationNotMatch = 1 }));
        });

        Feature("download.missing", async () =>
        {
            var b = Bucketed("down-missing");
            Fails(404, () => Read(b, "o"));
            await FailsAsync(404, () => Client.DownloadObjectAsync(b, "o", Stream.Null));
        });
    }
}
