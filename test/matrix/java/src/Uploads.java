import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Acl.Role;
import com.google.cloud.storage.Acl.User;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobWriteSession;
import com.google.cloud.storage.BlobWriteSessionConfig;
import com.google.cloud.storage.BlobWriteSessionConfigs;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.Storage.PredefinedAcl;
import com.google.cloud.storage.StorageClass;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

class Uploads extends Support {
  static final int CHUNK = 256 * KB;
  /** For the deprecated create methods with a stream. Over gRPC they set finish_write after 8 KiB, the size of their buffer. */
  static final byte[] STREAMED = GRPC ? slice(DATA, 0, 8 * KB) : DATA;

  static InputStream unseekable(byte[] data) {
    return new FilterInputStream(new ByteArrayInputStream(data)) {
      @Override
      public boolean markSupported() {
        return false;
      }
    };
  }

  static void write(WriteChannel w, byte[] data) throws Exception {
    try (w) {
      w.write(ByteBuffer.wrap(data));
    }
  }

  /** Uploads through BlobWriteSession with one of its storage strategies. */
  static BlobInfo writeSession(BlobWriteSessionConfig config, BlobInfo info, byte[] data, BlobWriteOption... options) throws Exception {
    BlobWriteSession session = options().setBlobWriteSessionConfig(config).build().getService().blobWriteSession(info, options);
    try (var w = session.open()) {
      for (var buf = ByteBuffer.wrap(data); buf.hasRemaining(); ) w.write(buf);
    }
    return session.getResult().get(20, TimeUnit.SECONDS);
  }

  static void register() {
    feature("upload.bytes", () -> {
      Bucket b = bucket("up");
      byte[] hello = bytes("hello");
      Blob o = b.create("o", hello);
      eq(tuple(o.getSize(), o.getMd5(), o.getCrc32c()), tuple(5L, base64(digest("MD5", hello)), base64(crc32c(hello))));
      eq(tuple(o.getMd5ToHexString(), o.getCrc32cToHexString()), tuple("5d41402abc4b2a76b9719d911017c592", "9a71bb4c"));
      eq(text(o), "hello");
      eq(text(gcs.create(blob(b, "part").build(), hello, 1, 3, BlobTargetOption.disableGzipContent())), "ell");
      eq(b.create("typed", hello, "a/b").getContentType(), "a/b");
      eq(gcs.create(blob(b, "detected.html").build(), hello, BlobTargetOption.detectContentType(), BlobTargetOption.extraHeaders(ImmutableMap.of("x-a", "b"))).getContentType(), "text/html");
    });

    feature("upload.empty", () -> {
      Bucket b = bucket("up-empty");
      Blob o = gcs.create(blob(b, "o").build());
      eq(tuple(o.getSize(), text(o)), tuple(0L, ""));
      gcs.writer(blob(b, "w").build()).close();
      eq(b.get("w").getSize(), 0L);
    });

    feature("upload.text_unicode", () -> {
      Bucket b = bucket("up-unicode");
      String n = "dir/ű név+100%?#&=日本.txt";
      Blob o = put(b, n, "szöveg");
      eq(tuple(names(b.list()), b.get(n).getName(), text(o)), tuple(List.of(n), n, "szöveg"));
      BlobId id = BlobId.fromGsUtilUri("gs://" + b.getName() + "/" + n);
      eq(tuple(id.getBucket(), id.getName(), id.getGeneration(), id.toGsUtilUri()), tuple(b.getName(), n, null, o.getBlobId().toGsUtilUri()));
      eq(o.getBlobId().toGsUtilUriWithGeneration(), id.toGsUtilUri() + "#" + o.getGeneration());
      write(gcs.writer(blob(b, n).build()), bytes("resumable"));
      eq(text(gcs.readAllBytes(id)), "resumable");
    });

    feature("upload.file", () -> {
      Bucket b = bucket("up-file");
      var f = tempFile(DATA);
      Blob o = gcs.createFrom(blob(b, f.getFileName().toString()).build(), f, BlobWriteOption.detectContentType(), BlobWriteOption.doesNotExist());
      eq(o.getContentType(), "text/plain");
      eq(o.getContent(), DATA);
      eq(gcs.createFrom(blob(b, "buffered").setContentType("a/b").build(), f, MB).getContent(), DATA);
      Files.delete(f);
    });

    feature("upload.stream", () -> {
      Bucket b = bucket("up-stream");
      eq(gcs.createFrom(blob(b, "o").build(), unseekable(DATA)).getContent(), DATA);
      WriteChannel w = gcs.writer(blob(b, "w").setContentType("a/b").build());
      for (int i = 0; i < DATA.length; i += 100_000) w.write(ByteBuffer.wrap(DATA, i, Math.min(100_000, DATA.length - i)));
      check(w.isOpen(), "open");
      w.close();
      check(!w.isOpen(), "closed");
      eq(b.get("w").getContent(), DATA);
      eq(b.create("legacy", unseekable(STREAMED), "a/b").getContent(), STREAMED);
      eq(b.create("legacy2", unseekable(STREAMED), Bucket.BlobWriteOption.doesNotExist()).getContent(), STREAMED);
      eq(gcs.create(blob(b, "legacy3").build(), unseekable(STREAMED), BlobWriteOption.disableGzipContent()).getContent(), STREAMED);
    });

    feature("upload.resumable_chunked", () -> {
      Bucket b = bucket("up-chunked");
      WriteChannel w = gcs.writer(blob(b, "o").build(), BlobWriteOption.expectedObjectSize(DATA.length));
      w.setChunkSize(CHUNK);
      write(w, DATA);
      eq(b.get("o").getContent(), DATA);
      eq(gcs.createFrom(blob(b, "stream").build(), unseekable(DATA), CHUNK).getContent(), DATA);
      BlobInfo info = blob(b, "session").setContentType("a/b").build();
      BlobInfo done = writeSession(BlobWriteSessionConfigs.getDefault().withChunkSize(CHUNK), info, DATA, BlobWriteOption.doesNotExist());
      eq(tuple(done.getSize(), done.getContentType(), BlobWriteSessionConfigs.getDefault().getChunkSize()), tuple((long) DATA.length, "a/b", 16 * MB));
      var dir = Files.createTempDirectory("buffer");
      var configs = new ArrayList<>(List.of(BlobWriteSessionConfigs.bufferToTempDirThenUpload(), BlobWriteSessionConfigs.bufferToDiskThenUpload(dir), BlobWriteSessionConfigs.bufferToDiskThenUpload(List.of(dir))));
      if (GRPC) {
        var bidi = BlobWriteSessionConfigs.bidiWrite().withBufferSize(CHUNK);
        eq(bidi.getBufferSize(), CHUNK);
        configs.addAll(List.of(bidi, BlobWriteSessionConfigs.journaling(List.of(dir))));
      }
      for (var config : configs) eq(gcs.readAllBytes(writeSession(config, info, DATA).getBlobId()), DATA);
    });

    httpOnly("upload.resume", () -> {
      Bucket b = bucket("up-resume");
      WriteChannel w = gcs.writer(blob(b, "o").setContentType("a/b").build());
      w.setChunkSize(CHUNK);
      w.write(ByteBuffer.wrap(DATA, 0, 2 * CHUNK + 5));
      WriteChannel restored = transplant(w.capture()).restore();
      restored.write(ByteBuffer.wrap(DATA, 2 * CHUNK + 5, DATA.length - 2 * CHUNK - 5));
      restored.close();
      eq(b.get("o").getContentType(), "a/b");
      eq(b.get("o").getContent(), DATA);
    });

    na("upload.session_uri", "WriteChannel does not expose the session URI; only StorageRpc.open returns it, which is annotated @InternalApi");

    feature("upload.metadata", () -> {
      Bucket b = bucket("up-meta");
      var when = OffsetDateTime.of(2024, 5, 6, 7, 8, 9, 0, ZoneOffset.UTC);
      BlobInfo want = blob(b, "o").setContentType("a/b").setCacheControl("no-cache").setContentDisposition("inline").setContentEncoding("identity").setContentLanguage("hu")
          .setMetadata(Map.of("k", "v")).setCustomTimeOffsetDateTime(when).build();
      gcs.create(want, bytes("x"));
      write(gcs.writer(want.toBuilder().setBlobId(BlobId.of(b.getName(), "w")).setCustomTime(when.toInstant().toEpochMilli()).build()), bytes("x"));
      for (String n : List.of("o", "w")) {
        Blob got = b.get(n);
        eq(tuple(got.getContentType(), got.getCacheControl(), got.getContentDisposition(), got.getContentEncoding(), got.getContentLanguage(), got.getMetadata()),
            tuple("a/b", "no-cache", "inline", "identity", "hu", Map.of("k", "v")));
        eq(tuple(got.getCustomTimeOffsetDateTime().toInstant(), got.getCustomTime()), tuple(when.toInstant(), when.toInstant().toEpochMilli()));
      }
    });

    feature("upload.storage_class", () -> {
      Bucket b = bucket("up-class");
      gcs.create(blob(b, "o").setStorageClass(StorageClass.COLDLINE).build(), bytes("x"));
      Blob got = b.get("o");
      eq(got.getStorageClass(), StorageClass.COLDLINE);
      check(got.getTimeStorageClassUpdated() != null && got.getTimeStorageClassUpdatedOffsetDateTime() != null, "timeStorageClassUpdated");
    });

    feature("upload.predefined_acl", () -> {
      Bucket b = bucket("up-acl");
      check(Buckets.grants(put(b, "o", "x", BlobTargetOption.predefinedAcl(PredefinedAcl.PUBLIC_READ)).listAcls(), User.ofAllUsers(), Role.READER), "create");
      write(gcs.writer(blob(b, "w").build(), BlobWriteOption.predefinedAcl(PredefinedAcl.PUBLIC_READ)), bytes("x"));
      check(Buckets.grants(b.get("w").getAcl(), User.ofAllUsers(), Role.READER), "writer");
      check(Buckets.grants(b.create("b", bytes("x"), Bucket.BlobTargetOption.predefinedAcl(PredefinedAcl.AUTHENTICATED_READ)).listAcls(), User.ofAllAuthenticatedUsers(), Role.READER), "bucket");
    });

    feature("upload.kms", () -> {
      Bucket b = bucket("up-kms");
      check(put(b, "o", "x", BlobTargetOption.kmsKeyName(KMS)).getKmsKeyName().startsWith(KMS), "create");
      write(gcs.writer(blob(b, "w").build(), BlobWriteOption.kmsKeyName(KMS)), bytes("x"));
      check(b.get("w").getKmsKeyName().startsWith(KMS), "writer");
      check(b.create("b", bytes("x"), Bucket.BlobTargetOption.kmsKeyName(KMS)).getKmsKeyName().startsWith(KMS), "bucket");
    });

    feature("upload.checksum_ok", () -> {
      Bucket b = bucket("up-sum");
      String md5 = base64(digest("MD5", DATA)), crc = base64(crc32c(DATA));
      write(gcs.writer(blob(b, "both").setMd5(md5).setCrc32c(crc).build(), BlobWriteOption.md5Match(), BlobWriteOption.crc32cMatch()), DATA);
      eq(tuple(b.get("both").getMd5(), b.get("both").getCrc32c()), tuple(md5, crc));
      BlobInfo hex = blob(b, "hex").setMd5FromHexString(b.get("both").getMd5ToHexString()).setCrc32cFromHexString(b.get("both").getCrc32cToHexString()).build();
      eq(tuple(hex.getMd5(), hex.getCrc32c()), tuple(md5, crc));
      gcs.createFrom(hex, unseekable(DATA), CHUNK, BlobWriteOption.crc32cMatch(), BlobWriteOption.md5Match());
      b.create("bucket", unseekable(STREAMED), Bucket.BlobWriteOption.md5Match(base64(digest("MD5", STREAMED))), Bucket.BlobWriteOption.crc32cMatch(base64(crc32c(STREAMED))));
      eq(names(b.list()), List.of("both", "bucket", "hex"));
    });

    feature("upload.checksum_mismatch", () -> {
      Bucket b = bucket("up-badsum");
      BlobInfo bad = blob(b, "o").setMd5(base64(new byte[16])).setCrc32c("AAAAAA==").build();
      raises(400, () -> write(gcs.writer(bad, BlobWriteOption.md5Match()), DATA));
      raises(400, () -> write(gcs.writer(bad, BlobWriteOption.crc32cMatch()), DATA));
      raises(400, () -> b.create("o", unseekable(STREAMED), Bucket.BlobWriteOption.md5Match(base64(new byte[16]))));
      raises(400, () -> b.create("o", unseekable(STREAMED), Bucket.BlobWriteOption.crc32cMatch("AAAAAA==")));
      eq(b.get("o"), null);
    });

    feature("upload.precondition_create", () -> {
      Bucket b = bucket("up-create");
      put(b, "o", "1", BlobTargetOption.doesNotExist());
      raises(412, () -> put(b, "o", "2", BlobTargetOption.doesNotExist()));
      raises(412, () -> b.create("o", bytes("2"), Bucket.BlobTargetOption.doesNotExist()));
      raises(412, () -> write(gcs.writer(blob(b, "o").build(), BlobWriteOption.doesNotExist()), DATA));
      eq(text(b.get("o")), "1");
    });

    feature("upload.precondition_overwrite", () -> {
      Bucket b = bucket("up-cas");
      Blob old = put(b, "o");
      Blob now = put(b, "o", "2", BlobTargetOption.generationMatch(old.getGeneration()), BlobTargetOption.metagenerationMatch(1));
      raises(412, () -> gcs.create(old, bytes("3"), BlobTargetOption.generationMatch()));
      raises(304, () -> put(b, "o", "3", BlobTargetOption.generationNotMatch(now.getGeneration())));
      raises(304, () -> gcs.create(now, bytes("3"), BlobTargetOption.generationNotMatch()));
      raises(412, () -> put(b, "o", "3", BlobTargetOption.metagenerationMatch(9)));
      raises(304, () -> put(b, "o", "3", BlobTargetOption.metagenerationNotMatch(1)));
      raises(412, () -> b.create("o", bytes("3"), Bucket.BlobTargetOption.generationMatch(old.getGeneration()), Bucket.BlobTargetOption.metagenerationMatch(1)));
      raises(304, () -> b.create("o", bytes("3"), Bucket.BlobTargetOption.generationNotMatch(now.getGeneration())));
      raises(304, () -> b.create("o", bytes("3"), Bucket.BlobTargetOption.metagenerationNotMatch(1)));
      // starting a resumable upload answers a failed "not match" with 304, see UploadObjectTest.cs of google-cloud-dotnet
      for (var option : List.of(BlobWriteOption.generationMatch(old.getGeneration()), BlobWriteOption.metagenerationMatch(9))) raises(412, () -> write(gcs.writer(blob(b, "o").build(), option), bytes("3")));
      for (var option : List.of(BlobWriteOption.generationNotMatch(now.getGeneration()), BlobWriteOption.metagenerationNotMatch(1))) raises(304, () -> write(gcs.writer(blob(b, "o").build(), option), bytes("3")));
      raises(412, () -> write(old.writer(BlobWriteOption.generationMatch()), bytes("3")));
      raises(304, () -> write(now.writer(BlobWriteOption.generationNotMatch()), bytes("3")));
      eq(text(b.get("o")), "2");
      write(now.writer(BlobWriteOption.generationMatch(), BlobWriteOption.metagenerationMatch()), bytes("4"));
      eq(text(b.get("o")), "4");
    });

    feature("upload.gzip", "no option to store compressed; compressed by the test", () -> {
      Bucket b = bucket("up-gzip");
      byte[] small = gzip(DATA);
      gcs.create(blob(b, "o").setContentEncoding("gzip").setContentType("text/plain").build(), small);
      Blob got = b.get("o");
      eq(tuple(got.getContentEncoding(), got.getSize()), tuple("gzip", (long) small.length));
    });

    feature("upload.overwrite", () -> {
      Bucket b = bucket("up-over");
      Blob first = put(b, "o", "1"), second = put(b, "o", "2");
      check(second.getGeneration() > first.getGeneration(), "generation");
      eq(text(gcs.readAllBytes(b.getName(), "o")), "2");
    });
  }
}
