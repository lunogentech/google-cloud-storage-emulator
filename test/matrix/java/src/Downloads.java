import com.google.api.client.http.HttpRequestInitializer;
import com.google.cloud.ReadChannel;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.GrpcStorageOptions;
import com.google.cloud.storage.RangeSpecFunction;
import com.google.cloud.storage.ReadProjectionConfigs;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.common.collect.ImmutableMap;
import com.google.storage.v2.ReadObjectResponse;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

class Downloads extends Support {
  /** Replaces the checksum of every response, as if the content had been damaged on the way. */
  static class WrongChecksum extends HttpTransportOptions {
    WrongChecksum() {
      super(HttpTransportOptions.newBuilder());
    }

    @Override
    public HttpRequestInitializer getHttpRequestInitializer(ServiceOptions<?, ?> options) {
      var delegate = super.getHttpRequestInitializer(options);
      return req -> {
        delegate.initialize(req);
        req.setResponseInterceptor(res -> res.getHeaders().set("x-goog-hash", List.of("crc32c=AAAAAA==")));
      };
    }
  }

  /**
   * The same for the object's checksum in ReadObject. A wrong checksum of a single message is no good here: the SDK reads again without
   * a limit, and when the end of the abandoned stream gets in between, it returns nothing at all without an error.
   */
  static class WrongObjectChecksum implements ClientInterceptor {
    private static ReadObjectResponse damage(ReadObjectResponse.Builder r) {
      r.getMetadataBuilder().getChecksumsBuilder().setCrc32C(0);
      return r.build();
    }

    @Override
    public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options, Channel next) {
      return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
        @Override
        public void start(Listener<R> listener, Metadata headers) {
          super.start(new SimpleForwardingClientCallListener<>(listener) {
            @Override
            @SuppressWarnings("unchecked")
            public void onMessage(R message) {
              if (message instanceof ReadObjectResponse r && r.hasMetadata()) message = (R) damage(r.toBuilder());
              super.onMessage(message);
            }
          }, headers);
        }
      };
    }
  }

  private static Storage damaged() {
    var o = options();
    return (o instanceof GrpcStorageOptions.Builder grpc ? grpc.setGrpcInterceptorProvider(() -> List.of(new WrongObjectChecksum())) : o.setTransportOptions(new WrongChecksum())).build().getService();
  }

  /** Seeks in one read session. */
  private static void seekable(Blob o) throws Exception {
    var growing = RangeSpecFunction.linearExponential().withInitialMaxLength(256 * KB).withMaxLengthScalar(2);
    var capped = RangeSpecFunction.maxLength(1).withMaxLength(MB);
    eq(tuple(growing.getInitialMaxLength(), growing.getMaxLengthScalar(), capped.getMaxLength()), tuple(256L * KB, 2.0, (long) MB));
    var config = ReadProjectionConfigs.asSeekableChannel().withRangeSpecFunction(growing.andThen(capped));
    check(config.getRangeSpecFunction() != null, "range function");
    try (var session = gcs.blobReadSession(o.getBlobId()).get(20, TimeUnit.SECONDS); var r = session.readAs(config)) {
      eq(readAll(r, DATA.length), DATA);
      r.position(MB + 5);
      eq(tuple(r.position(), r.size()), tuple(MB + 5L, (long) DATA.length));
      eq(readAll(r, 10), slice(DATA, MB + 5, MB + 15));
    }
  }

  /** Reads n bytes. The channel returns 0 between its ranges, which Channels.newInputStream takes for the end. */
  private static byte[] readAll(ReadableByteChannel r, int n) throws Exception {
    var buf = ByteBuffer.allocate(n);
    while (buf.hasRemaining() && r.read(buf) >= 0) {}
    return Arrays.copyOf(buf.array(), buf.position());
  }

  static byte[] download(Blob o, Blob.BlobSourceOption... options) {
    var out = new ByteArrayOutputStream();
    o.downloadTo(out, options);
    return out.toByteArray();
  }

  static void register() {
    feature("download.bytes", () -> {
      Bucket b = bucket("down");
      Blob o = b.create("o", DATA);
      eq(o.getContent(), DATA);
      eq(gcs.readAllBytes(b.getName(), "o"), DATA);
      eq(gcs.readAllBytes(o.getBlobId(), BlobSourceOption.extraHeaders(ImmutableMap.of("x-a", "b"))), DATA);
    });

    feature("download.file", () -> {
      Blob o = bucket("down-file").create("o", DATA);
      var f = tempFile(new byte[0]);
      o.downloadTo(f);
      eq(Files.readAllBytes(f), DATA);
      gcs.downloadTo(o.getBlobId(), f, BlobSourceOption.generationMatch());
      eq(Files.readAllBytes(f), DATA);
      eq(download(o, Blob.BlobSourceOption.generationMatch(), Blob.BlobSourceOption.metagenerationMatch()), DATA);
      Files.delete(f);
    });

    feature("download.stream", () -> {
      Blob o = bucket("down-stream").create("o", DATA);
      var out = new ByteArrayOutputStream();
      try (ReadChannel r = o.reader()) {
        var buf = ByteBuffer.allocate(100_000);
        for (; r.read(buf) >= 0; buf.clear()) out.write(buf.array(), 0, buf.position());
        check(r.isOpen(), "open");
      }
      eq(out.toByteArray(), DATA);
      var stream = new ByteArrayOutputStream();
      gcs.downloadTo(o.getBlobId(), stream);
      eq(stream.toByteArray(), DATA);
    });

    feature("download.range", () -> {
      Bucket b = bucket("down-range");
      put(b, "o", "0123456789");
      ReadChannel middle = gcs.reader(b.getName(), "o");
      middle.seek(2);
      ReadChannel limited = middle.limit(5);
      eq(limited.limit(), 5L);
      eq(text(readAll(limited)), "234");
      ReadChannel open = gcs.reader(b.getName(), "o");
      open.seek(7);
      eq(text(readAll(open)), "789");
      eq(text(readAll(gcs.reader(b.getName(), "o").limit(2))), "01");
      ReadChannel past = gcs.reader(b.getName(), "o");
      past.seek(100);
      eq(text(readAll(past)), "");
    });

    na("download.suffix", "ReadChannel.seek and limit are absolute, RangeSpec (gRPC only) starts at an offset, and extraHeaders rejects Range");

    feature("download.chunked", () -> {
      Blob o = bucket("down-chunked").create("o", DATA);
      ReadChannel chunked = o.reader();
      chunked.setChunkSize(256 * KB);
      eq(readAll(chunked), DATA);
      ReadChannel r = o.reader();
      r.setChunkSize(0);
      r.seek(MB + 5);
      var ten = ByteBuffer.allocate(10);
      eq(r.read(ten), 10);
      eq(ten.array(), slice(DATA, MB + 5, MB + 15));
      if (GRPC) { // has no capture
        eq(readAll(r), slice(DATA, MB + 15, DATA.length));
        seekable(o);
        return;
      }
      ReadChannel restored = transplant(r.capture()).restore();
      r.close();
      eq(readAll(restored), slice(DATA, MB + 15, DATA.length));
    });

    feature("download.generation", () -> {
      Bucket b = bucket(info("down-gen").setVersioningEnabled(true));
      Blob old = put(b, "o", "old");
      put(b, "o", "new");
      eq(tuple(text(old), text(gcs.readAllBytes(old.getBlobId())), text(b.get("o", old.getGeneration()))), tuple("old", "old", "old"));
      eq(text(readAll(gcs.reader(BlobId.of(b.getName(), "o", old.getGeneration())))), "old");
      eq(text(gcs.readAllBytes(b.getName(), "o")), "new");
    });

    feature("download.gzip_transcoded", GRPC ? "not the default over gRPC, needs shouldReturnRawInputStream(false)" : null, () -> {
      Bucket b = bucket("down-gz");
      Blob o = gcs.create(blob(b, "o").setContentEncoding("gzip").setContentType("text/plain").build(), gzip(DATA));
      Blob.BlobSourceOption[] options = GRPC ? new Blob.BlobSourceOption[] {Blob.BlobSourceOption.shouldReturnRawInputStream(false)} : new Blob.BlobSourceOption[0];
      eq(o.getContent(options), DATA);
      eq(download(o, options), DATA);
      eq(readAll(o.reader(Blob.BlobSourceOption.shouldReturnRawInputStream(false))), DATA);
    });

    feature("download.gzip_raw", () -> {
      Bucket b = bucket("down-gzraw");
      byte[] raw = gzip(DATA);
      Blob o = gcs.create(blob(b, "o").setContentEncoding("gzip").build(), raw);
      eq(download(o, Blob.BlobSourceOption.shouldReturnRawInputStream(true)), raw);
      eq(gcs.readAllBytes(o.getBlobId(), BlobSourceOption.shouldReturnRawInputStream(true)), raw);
      eq(readAll(o.reader()), raw);
    });

    feature("download.checksum", () -> {
      Blob o = bucket("down-sum").create("o", DATA);
      eq(o.getContent(), DATA);
      eq(readAll(o.reader()), DATA);
      Storage damaged = damaged();
      for (Body read : List.<Body>of(() -> damaged.readAllBytes(o.getBlobId()), () -> damaged.downloadTo(o.getBlobId(), new ByteArrayOutputStream()))) {
        try {
          read.run();
        } catch (Exception e) {
          check(String.valueOf(e).toLowerCase().contains("checksum"), "expected a checksum error, got " + e);
          continue;
        }
        throw new AssertionError("a wrong checksum was not noticed");
      }
    });

    feature("download.precondition", () -> {
      Bucket b = bucket("down-cond");
      Blob o = put(b, "o");
      long gen = o.getGeneration();
      eq(text(gcs.readAllBytes(o.getBlobId(), BlobSourceOption.generationMatch(gen), BlobSourceOption.metagenerationMatch(1))), "data");
      raises(412, () -> gcs.readAllBytes(b.getName(), "o", BlobSourceOption.generationMatch(1)));
      raises(304, () -> gcs.readAllBytes(b.getName(), "o", BlobSourceOption.generationNotMatch(gen)));
      raises(304, () -> gcs.readAllBytes(o.getBlobId(), BlobSourceOption.generationNotMatch()));
      raises(412, () -> gcs.readAllBytes(b.getName(), "o", BlobSourceOption.metagenerationMatch(9)));
      raises(304, () -> gcs.readAllBytes(b.getName(), "o", BlobSourceOption.metagenerationNotMatch(1)));
      raises(304, () -> download(o, Blob.BlobSourceOption.generationNotMatch()));
      raises(304, () -> o.getContent(Blob.BlobSourceOption.metagenerationNotMatch()));
      raises(412, () -> readAll(gcs.reader(b.getName(), "o", BlobSourceOption.generationMatch(1))));
    });

    feature("download.missing", () -> {
      BlobId id = BlobId.of(bucket("down-missing").getName(), "o");
      raises(404, () -> gcs.readAllBytes(id));
      raises(404, () -> readAll(gcs.reader(id)));
      raises(404, () -> gcs.downloadTo(id, new ByteArrayOutputStream()));
    });
  }
}
