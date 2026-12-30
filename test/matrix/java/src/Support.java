import com.google.api.gax.paging.Page;
import com.google.api.gax.retrying.RetrySettings;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.ServiceOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.Storage.BucketField;
import com.google.cloud.storage.Storage.BucketTargetOption;
import com.google.cloud.storage.StorageOptions;
import com.google.gson.Gson;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;
import java.util.zip.GZIPOutputStream;

/** The client under test and small helpers shared by the suites. */
class Support extends Harness {
  static final String HOST = System.getenv("STORAGE_EMULATOR_HOST");
  static final String PREFIX = GRPC ? "java-grpc-" : "java-";
  static final String PROJECT = "java-project";
  static final String KMS = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
  static final BucketInfo.IamConfiguration UNIFORM = BucketInfo.IamConfiguration.newBuilder().setIsUniformBucketLevelAccessEnabled(true).build();
  /** All fields; the gRPC transport has a wrong mask path for the object retention and leaves it out of its own defaults too. */
  static final BucketField[] BUCKET_FIELDS = Arrays.stream(BucketField.values()).filter(f -> !GRPC || f != BucketField.OBJECT_RETENTION).toArray(BucketField[]::new);
  static final int KB = 1 << 10, MB = 1 << 20;
  static final byte[] DATA = pattern(3 * MB + 4);
  static final Storage gcs = options().build().getService();
  static final ServiceAccountCredentials signer = signer();
  private static final HttpClient plain;

  static {
    System.setProperty("jdk.httpclient.allowRestrictedHeaders", "host");
    plain = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
  }

  static StorageOptions.Builder transport() {
    return GRPC ? StorageOptions.grpc() : StorageOptions.http();
  }

  static StorageOptions.Builder options() {
    RetrySettings fast = ServiceOptions.getDefaultRetrySettings().toBuilder().setInitialRetryDelayDuration(Duration.ofMillis(50)).build();
    return transport().setHost(HOST).setProjectId(PROJECT).setCredentials(NoCredentials.getInstance()).setRetrySettings(fast);
  }

  private static ServiceAccountCredentials signer() {
    try (var in = new FileInputStream("/fixtures/service-account.json")) {
      return ServiceAccountCredentials.fromStream(in);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  static BucketInfo.Builder info(String name) {
    return BucketInfo.newBuilder(PREFIX + name);
  }

  static Bucket bucket(String name) {
    return bucket(info(name));
  }

  static Bucket bucket(BucketInfo.Builder info, BucketTargetOption... options) {
    return gcs.create(info.build(), options);
  }

  static BucketInfo.Builder hnsInfo(String name) {
    return info(name).setHierarchicalNamespace(BucketInfo.HierarchicalNamespace.newBuilder().setEnabled(true).build()).setIamConfiguration(UNIFORM);
  }

  static Bucket hns(String name) {
    return bucket(hnsInfo(name));
  }

  static Bucket fresh(Bucket b) {
    return gcs.get(b.getName());
  }

  static Bucket filled(Bucket b, String... names) {
    for (String n : names) put(b, n);
    return b;
  }

  static Blob put(Bucket b, String name) {
    return put(b, name, "data");
  }

  static Blob put(Bucket b, String name, String data, BlobTargetOption... options) {
    return gcs.create(blob(b, name).build(), bytes(data), options);
  }

  static BlobInfo.Builder blob(Bucket b, String name) {
    return BlobInfo.newBuilder(b, name);
  }

  /** After the last page the gRPC transport returns an unusable one or starts again, not null. */
  static <T> Page<T> next(Page<T> page) {
    return page.hasNextPage() ? page.getNextPage() : null;
  }

  static List<String> names(Page<Blob> page) {
    return page.streamAll().map(Blob::getName).toList();
  }

  static List<String> pageNames(Page<Blob> page) {
    return page.streamValues().map(Blob::getName).toList();
  }

  static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static String text(byte[] b) {
    return new String(b, StandardCharsets.UTF_8);
  }

  static String text(Blob b) {
    return text(b.getContent());
  }

  static byte[] pattern(int size) {
    byte[] b = new byte[size];
    for (int i = 0; i < size; i++) b[i] = (byte) (i ^ i >> 8 ^ i >> 16);
    return b;
  }

  static byte[] slice(byte[] b, int from, int to) {
    return Arrays.copyOfRange(b, from, to);
  }

  static byte[] readAll(ReadChannel r) throws IOException {
    try (r) {
      return Channels.newInputStream(r).readAllBytes();
    }
  }

  static byte[] gzip(byte[] b) throws IOException {
    var out = new ByteArrayOutputStream();
    try (var z = new GZIPOutputStream(out)) {
      z.write(b);
    }
    return out.toByteArray();
  }

  static byte[] digest(String algorithm, byte[] b) throws Exception {
    return MessageDigest.getInstance(algorithm).digest(b);
  }

  static byte[] crc32c(byte[] b) {
    var c = new CRC32C();
    c.update(b);
    return java.nio.ByteBuffer.allocate(4).putInt((int) c.getValue()).array();
  }

  static String base64(byte[] b) {
    return Base64.getEncoder().encodeToString(b);
  }

  static Path tempFile(byte[] content) throws IOException {
    return Files.write(Files.createTempFile("matrix", ".txt"), content);
  }

  /** Sends state captured by the SDK through serialization, as if another process continued. */
  @SuppressWarnings("unchecked")
  static <T> T transplant(T state) throws Exception {
    var out = new ByteArrayOutputStream();
    new ObjectOutputStream(out).writeObject(state);
    return (T) new ObjectInputStream(new ByteArrayInputStream(out.toByteArray())).readObject();
  }

  /** Plain HTTP. */
  static HttpResponse<byte[]> http(String method, String url, byte[] body, Map<String, String> headers) throws Exception {
    var req = HttpRequest.newBuilder(URI.create(url)).method(method, body == null ? BodyPublishers.noBody() : BodyPublishers.ofByteArray(body));
    headers.forEach(req::header);
    return plain.send(req.build(), BodyHandlers.ofByteArray());
  }

  static HttpResponse<byte[]> http(String method, String url) throws Exception {
    return http(method, url, null, Map.of());
  }

  static void fault(Map<String, ?> spec) throws Exception {
    eq(http("POST", HOST + "/_emulator/faults", bytes(new Gson().toJson(spec)), Map.of()).statusCode(), 204);
  }
}
