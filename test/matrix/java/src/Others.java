import com.google.api.gax.retrying.ResultRetryAlgorithm;
import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.api.gax.tracing.BaseApiTracerFactory;
import com.google.cloud.BatchResult;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.storage.Acl;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobWriteSessionConfigs;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.GrpcStorageOptions;
import com.google.cloud.storage.HmacKey;
import com.google.cloud.storage.HmacKey.HmacKeyState;
import com.google.cloud.storage.HttpStorageOptions;
import com.google.cloud.storage.MultipartUploadClient;
import com.google.cloud.storage.MultipartUploadSettings;
import com.google.cloud.storage.Notification;
import com.google.cloud.storage.NotificationInfo;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.BufferAllocationStrategy;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.ExecutorSupplier;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.PartCleanupStrategy;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.PartMetadataFieldDecorator;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig.PartNamingStrategy;
import com.google.cloud.storage.RequestBody;
import com.google.cloud.storage.ServiceAccount;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.Storage.BucketTargetOption;
import com.google.cloud.storage.Storage.ComposeRequest;
import com.google.cloud.storage.Storage.CreateHmacKeyOption;
import com.google.cloud.storage.Storage.DeleteHmacKeyOption;
import com.google.cloud.storage.Storage.GetHmacKeyOption;
import com.google.cloud.storage.Storage.ListHmacKeysOption;
import com.google.cloud.storage.Storage.PredefinedAcl;
import com.google.cloud.storage.Storage.UpdateHmacKeyOption;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageClass;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.StorageRetryStrategy;
import com.google.cloud.storage.multipartupload.model.*;
import com.google.cloud.storage.transfermanager.DownloadResult;
import com.google.cloud.storage.transfermanager.ParallelDownloadConfig;
import com.google.cloud.storage.transfermanager.ParallelUploadConfig;
import com.google.cloud.storage.transfermanager.ParallelUploadConfig.UploadBlobInfoFactory;
import com.google.cloud.storage.transfermanager.TransferManager;
import com.google.cloud.storage.transfermanager.TransferManagerConfig;
import com.google.cloud.storage.transfermanager.TransferStatus;
import com.google.cloud.storage.transfermanager.UploadResult;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.io.ByteArrayOutputStream;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

/** Notifications, HMAC keys, batches, transfer helpers and the behaviour of the client itself. */
class Others extends Support {
  static void register() {
    resources();
    transfers();
    client();
  }

  private static void resources() {
    httpOnly("notification.crud", () -> {
      Bucket b = bucket("notif");
      String topic = "projects/java-project/topics/topic";
      Notification n = gcs.createNotification(b.getName(), NotificationInfo.newBuilder(topic).setEventTypes(NotificationInfo.EventType.OBJECT_FINALIZE).setObjectNamePrefix("p/")
          .setPayloadFormat(NotificationInfo.PayloadFormat.JSON_API_V1).setCustomAttributes(Map.of("a", "b")).build());
      Notification got = gcs.getNotification(b.getName(), n.getNotificationId());
      check(got.getTopic().endsWith(topic), got.getTopic());
      eq(tuple(got.getEventTypes(), got.getObjectNamePrefix(), got.getPayloadFormat(), got.getCustomAttributes()),
          tuple(List.of(NotificationInfo.EventType.OBJECT_FINALIZE), "p/", NotificationInfo.PayloadFormat.JSON_API_V1, Map.of("a", "b")));
      check(got.getEtag() != null && got.getSelfLink() != null, "etag, selfLink");
      gcs.createNotification(b.getName(), NotificationInfo.of(topic).toBuilder().setPayloadFormat(NotificationInfo.PayloadFormat.NONE).build());
      eq(gcs.listNotifications(b.getName()).stream().map(NotificationInfo::getPayloadFormat).toList(), List.of(NotificationInfo.PayloadFormat.JSON_API_V1, NotificationInfo.PayloadFormat.NONE));
      NotificationInfo moved = NotificationInfo.of(topic).toBuilder().setTopic("projects/java-project/topics/other").build();
      check(gcs.createNotification(b.getName(), moved).getTopic().endsWith("/topics/other"), "changed topic");
      eq(tuple(gcs.deleteNotification(b.getName(), n.getNotificationId()), gcs.getNotification(b.getName(), n.getNotificationId())), tuple(true, null));
    });

    httpOnly("hmac.crud", () -> {
      var account = ServiceAccount.of("java@x.iam.gserviceaccount.com");
      HmacKey key = gcs.createHmacKey(account, CreateHmacKeyOption.projectId(PROJECT));
      HmacKey.HmacKeyMetadata k = key.getMetadata();
      eq(tuple(key.getSecretKey().length(), k.getState(), k.getServiceAccount().getEmail(), k.getProjectId()), tuple(40, HmacKeyState.ACTIVE, account.getEmail(), PROJECT));
      check(k.getId() != null && k.getEtag() != null, "id, etag");
      eq(tuple(k.getCreateTime(), k.getUpdateTime()), tuple(k.getCreateTimeOffsetDateTime().toInstant().toEpochMilli(), k.getUpdateTimeOffsetDateTime().toInstant().toEpochMilli()));
      var mine = ListHmacKeysOption.serviceAccount(account);
      eq(gcs.listHmacKeys(mine, ListHmacKeysOption.projectId(PROJECT)).streamAll().map(HmacKey.HmacKeyMetadata::getAccessId).toList(), List.of(k.getAccessId()));
      raises(400, () -> gcs.deleteHmacKey(k));
      eq(gcs.updateHmacKeyState(k, HmacKeyState.INACTIVE).getState(), HmacKeyState.INACTIVE);
      var inactive = gcs.getHmacKey(k.getAccessId(), GetHmacKeyOption.projectId(PROJECT));
      eq(inactive.getState(), HmacKeyState.INACTIVE);
      gcs.deleteHmacKey(inactive);
      eq(gcs.listHmacKeys(mine).streamAll().toList(), List.of());
      eq(gcs.listHmacKeys(mine, ListHmacKeysOption.showDeletedKeys(true)).streamAll().map(HmacKey.HmacKeyMetadata::getState).toList(), List.of(HmacKeyState.DELETED));
      for (int i = 0; i < 2; i++) gcs.createHmacKey(account);
      var page = gcs.listHmacKeys(mine, ListHmacKeysOption.maxResults(1));
      // getNextPage and streamAll never end: the SDK's HmacKeyMetadataPageFetcher does not send the page token
      eq(tuple(page.streamValues().count(), page.hasNextPage()), tuple(1L, true));
      eq(gcs.listHmacKeys(mine, ListHmacKeysOption.pageToken(page.getNextPageToken())).streamAll().count(), 1L);
      HmacKey.HmacKeyMetadata other = gcs.createHmacKey(account, CreateHmacKeyOption.dedupe(CreateHmacKeyOption.projectId("x"), CreateHmacKeyOption.projectId(PROJECT))).getMetadata();
      eq(gcs.listHmacKeys(ListHmacKeysOption.dedupe(ListHmacKeysOption.maxResults(5), mine, ListHmacKeysOption.maxResults(1))).streamValues().count(), 1L);
      eq(gcs.getHmacKey(other.getAccessId(), GetHmacKeyOption.dedupe(GetHmacKeyOption.projectId("x"), GetHmacKeyOption.projectId(PROJECT))).getState(), HmacKeyState.ACTIVE);
      var off = gcs.updateHmacKeyState(other, HmacKeyState.INACTIVE, UpdateHmacKeyOption.dedupe(UpdateHmacKeyOption.userProject("x"), UpdateHmacKeyOption.userProject(PROJECT)));
      gcs.deleteHmacKey(off, DeleteHmacKeyOption.dedupe(DeleteHmacKeyOption.userProject("x"), DeleteHmacKeyOption.userProject(PROJECT)));
    });

    httpOnly("project.service_account", () -> check(gcs.getServiceAccount(PROJECT).getEmail().contains("@"), "e-mail"));

    httpOnly("batch.requests", () -> {
      Bucket b = filled(bucket("batch"), "a", "b", "c", "d");
      StorageBatch batch = gcs.batch();
      StorageBatchResult<Boolean> deleted = batch.delete(b.getName(), "a"), missing = batch.delete(b.getName(), "missing"), stale = batch.delete(BlobId.of(b.getName(), "b"), BlobSourceOption.generationMatch(1));
      StorageBatchResult<Blob> got = batch.get(b.getName(), "b"), updated = batch.update(blob(b, "c").setContentType("x/y").build(), BlobTargetOption.metagenerationMatch(1)), none = batch.get(b.getName(), "missing");
      var seen = new ArrayList<String>();
      got.notify(new BatchResult.Callback<>() {
        public void success(Blob result) { seen.add(result.getName()); }
        public void error(StorageException exception) { seen.add(exception.toString()); }
      });
      batch.submit();
      eq(tuple(deleted.get(), missing.get(), got.get().getSize(), updated.get().getContentType(), none.get(), seen, got.completed()), tuple(true, false, 4L, "x/y", null, List.of("b"), true));
      raises(412, stale::get);
      BlobId[] ids = {BlobId.of(b.getName(), "b"), BlobId.of(b.getName(), "missing")};
      eq(gcs.get(ids).stream().map(o -> o == null ? null : o.getName()).toList(), tuple("b", null));
      eq(b.get("b", "c", "missing").stream().map(o -> o == null ? null : o.getName()).toList(), tuple("b", "c", null));
      eq(gcs.update(blob(b, "b").setMetadata(Map.of("k", "v")).build(), blob(b, "missing").setMetadata(Map.of("k", "v")).build()).stream().map(o -> o == null ? null : o.getMetadata()).toList(),
          tuple(Map.of("k", "v"), null));
      eq(gcs.delete(ids), List.of(true, false));
      eq(names(b.list()), List.of("c", "d"));
    });
  }

  private static TransferManagerConfig.Builder transferConfig() {
    return TransferManagerConfig.newBuilder().setStorageOptions(gcs.getOptions()).setMaxWorkers(4).setPerWorkerBufferSize(256 * KB);
  }

  private static void transfers() {
    feature("transfer.upload_many", () -> {
      Bucket b = filled(bucket("tm-up"), "pre/f0");
      Path dir = Files.createTempDirectory("up");
      List<Path> files = IntStream.range(0, 5).mapToObj(i -> dir.resolve("f" + i)).toList();
      for (Path f : files) Files.writeString(f, f.getFileName().toString());
      var naming = UploadBlobInfoFactory.transformFileName(f -> "pre/" + Path.of(f).getFileName());
      var config = ParallelUploadConfig.newBuilder().setBucketName(b.getName()).setUploadBlobInfoFactory(naming).setSkipIfExists(true)
          .setWriteOptsPerRequest(List.of(BlobWriteOption.predefinedAcl(PredefinedAcl.PUBLIC_READ))).build();
      try (TransferManager tm = transferConfig().build().getService()) {
        var job = tm.uploadFiles(files, config);
        List<UploadResult> got = job.getUploadResults();
        var used = job.getParallelUploadConfig();
        eq(tuple(used.getBucketName(), used.isSkipIfExists(), used.getUploadBlobInfoFactory(), used.getWriteOptsPerRequest().size()), tuple(b.getName(), true, naming, 2)); // skipIfExists adds a precondition
        eq(got.stream().map(UploadResult::getStatus).toList(),
            List.of(TransferStatus.SKIPPED, TransferStatus.SUCCESS, TransferStatus.SUCCESS, TransferStatus.SUCCESS, TransferStatus.SUCCESS));
        eq(tuple(got.get(1).getInput().getName(), got.get(1).getUploadedBlob().getSize()), tuple("pre/f1", 2L));
        var prefixed = ParallelUploadConfig.newBuilder().setBucketName(b.getName()).setPrefix("abs").build();
        eq(prefixed.getPrefix(), "abs");
        tm.uploadFiles(files.subList(0, 1), prefixed).getUploadResults();
      }
      String first = files.get(0).toString();
      eq(b.get(UploadBlobInfoFactory.prefixObjectNames("abs").apply(b.getName(), first).getName()).getSize(), 2L);
      eq(UploadBlobInfoFactory.defaultInstance().apply(b.getName(), first).getName(), first);
      eq(names(b.list()), List.of("abs" + first, "pre/f0", "pre/f1", "pre/f2", "pre/f3", "pre/f4"));
      eq(tuple(text(b.get("pre/f0")), text(b.get("pre/f3"))), tuple("data", "f3"));
    });

    feature("transfer.download_many", () -> {
      Bucket b = filled(bucket("tm-down"), "pre/a", "pre/sub/b");
      Path dir = Files.createTempDirectory("down");
      var config = ParallelDownloadConfig.newBuilder().setBucketName(b.getName()).setDownloadDirectory(dir).setStripPrefix("pre/")
          .setOptionsPerRequest(List.of(BlobSourceOption.metagenerationMatch(1))).build();
      try (TransferManager tm = transferConfig().build().getService()) {
        var infos = List.of(b.get("pre/a").asBlobInfo(), blob(b, "pre/sub/b").build(), blob(b, "missing").build(), blob(b, "../../escape").build());
        var job = tm.downloadBlobs(infos, config);
        List<DownloadResult> got = job.getDownloadResults();
        var used = job.getParallelDownloadConfig();
        eq(tuple(used.getBucketName(), used.getDownloadDirectory(), used.getStripPrefix(), used.getOptionsPerRequest().size()), tuple(b.getName(), dir, "pre/", 1));
        eq(got.stream().map(DownloadResult::getStatus).toList(), List.of(TransferStatus.SUCCESS, TransferStatus.SUCCESS, TransferStatus.FAILED_TO_START, TransferStatus.FAILED_TO_START));
        eq(got.get(1).getOutputDestination(), dir.resolve("sub/b"));
        raises(404, () -> { throw got.get(2).getException(); });
      }
      eq(tuple(Files.readString(dir.resolve("a")), Files.readString(dir.resolve("sub/b"))), tuple("data", "data"));
    });

    feature("transfer.chunked_upload", GRPC ? "parallel composite upload; MultipartUploadClient is only for the HTTP transport" : null, () -> {
      Bucket b = bucket("tm-mpu");
      compositeUpload(b);
      if (!GRPC) multipartUpload(b);
    });

    feature("transfer.chunked_download", () -> {
      // the SDK splits downloads only above 128 MiB
      var noSoftDelete = com.google.cloud.storage.BucketInfo.SoftDeletePolicy.newBuilder().setRetentionDuration(Duration.ZERO).build();
      Bucket b = bucket(info("tm-ranges").setSoftDeletePolicy(noSoftDelete));
      byte[] part = pattern(8 * MB);
      b.create("part", part);
      Blob big = gcs.compose(ComposeRequest.newBuilder().addSource(Collections.nCopies(17, "part")).setTarget(blob(b, "big").build()).build());
      Path dir = Files.createTempDirectory("ranges");
      try (TransferManager tm = transferConfig().setAllowDivideAndConquerDownload(true).setPerWorkerBufferSize(16 * MB).build().getService()) {
        var got = tm.downloadBlobs(List.of(big.asBlobInfo()), ParallelDownloadConfig.newBuilder().setBucketName(b.getName()).setDownloadDirectory(dir).build()).getDownloadResults().get(0);
        eq(got.getStatus(), TransferStatus.SUCCESS);
      }
      big.delete();
      try (var in = Files.newInputStream(dir.resolve("big"))) {
        for (int i = 0; i < 17; i++) eq(in.readNBytes(part.length), part);
        eq(in.read(), -1);
      }
      Files.delete(dir.resolve("big"));
    });
  }

  private static void compositeUpload(Bucket b) throws Exception {
    Path f = tempFile(DATA);
    var config = transferConfig().setAllowParallelCompositeUpload(true).setParallelCompositeUploadPartNamingStrategy(PartNamingStrategy.prefix("parts")).build();
    eq(tuple(config.getMaxWorkers(), config.getPerWorkerBufferSize(), config.isAllowParallelCompositeUpload(), config.isAllowDivideAndConquerDownload(), config.getStorageOptions()),
        tuple(4, 256 * KB, true, false, gcs.getOptions()));
    check(config.getParallelCompositeUploadPartNamingStrategy() != null, "naming strategy");
    try (TransferManager tm = config.getService()) {
      var naming = UploadBlobInfoFactory.transformFileName(name -> "composite");
      var got = tm.uploadFiles(List.of(f), ParallelUploadConfig.newBuilder().setBucketName(b.getName()).setUploadBlobInfoFactory(naming).build()).getUploadResults().get(0);
      eq(got.getStatus(), TransferStatus.SUCCESS);
    }
    check(b.get("composite").getComponentCount() > 1, "components");
    eq(b.get("composite").getContent(), DATA);
    eq(names(b.list()), List.of("composite")); // the parts are deleted

    try (var pool = Executors.newFixedThreadPool(2)) {
      var session = BlobWriteSessionConfigs.parallelCompositeUpload().withExecutorSupplier(ExecutorSupplier.useExecutor(pool)).withBufferAllocationStrategy(BufferAllocationStrategy.fixedPool(4, 512 * KB))
          .withPartNamingStrategy(PartNamingStrategy.useObjectNameAsPrefix()).withPartCleanupStrategy(PartCleanupStrategy.never())
          .withPartMetadataFieldDecorator(PartMetadataFieldDecorator.setCustomTimeInFuture(Duration.ofHours(1)));
      BlobInfo done = Uploads.writeSession(session, blob(b, "session").setContentType("a/b").setMetadata(Map.of("k", "v")).build(), DATA, BlobWriteOption.doesNotExist());
      eq(tuple(done.getSize(), done.getContentType(), done.getMetadata()), tuple((long) DATA.length, "a/b", Map.of("k", "v")));
    }
    eq(b.get("session").getContent(), DATA);
    List<Blob> parts = b.list(Storage.BlobListOption.prefix("session")).streamAll().filter(o -> !o.getName().equals("session")).toList();
    check(parts.size() >= 7 && parts.get(0).getCustomTimeOffsetDateTime().isAfter(OffsetDateTime.now()), "kept parts " + parts);

    Bucket clean = bucket("tm-clean");
    for (var cleanup : List.of(PartCleanupStrategy.always(), PartCleanupStrategy.onlyOnSuccess())) {
      var session = BlobWriteSessionConfigs.parallelCompositeUpload().withExecutorSupplier(ExecutorSupplier.cachedPool()).withBufferAllocationStrategy(BufferAllocationStrategy.simple(MB))
          .withPartNamingStrategy(PartNamingStrategy.noPrefix()).withPartCleanupStrategy(cleanup).withPartMetadataFieldDecorator(PartMetadataFieldDecorator.noOp());
      Uploads.writeSession(session, blob(clean, "o").build(), DATA);
      eq(names(clean.list()), List.of("o"));
    }
    eq(clean.get("o").getContent(), DATA);
  }

  /** XML API multipart upload. */
  private static void multipartUpload(Bucket b) throws Exception {
    var mpu = MultipartUploadClient.create(MultipartUploadSettings.of((HttpStorageOptions) gcs.getOptions()));
    String bucket = b.getName(), key = "multi part/ű";
    var when = OffsetDateTime.of(2024, 1, 2, 3, 4, 5, 0, ZoneOffset.UTC);
    var started = mpu.createMultipartUpload(CreateMultipartUploadRequest.builder().bucket(bucket).key(key).contentType("a/b").contentDisposition("inline").contentLanguage("hu").cacheControl("no-cache")
        .contentEncoding("identity").metadata(Map.of("k", "v")).storageClass(StorageClass.NEARLINE).customTime(when).cannedAcl(PredefinedAcl.PUBLIC_READ).userProject(PROJECT).build());
    String id = started.uploadId();
    eq(tuple(started.bucket(), started.key()), tuple(bucket, key));
    byte[] first = pattern(5 * MB), last = bytes("tail");
    var one = mpu.uploadPart(UploadPartRequest.builder().bucket(bucket).key(key).uploadId(id).partNumber(1).build(), RequestBody.of(ByteBuffer.wrap(first)));
    var two = mpu.uploadPart(UploadPartRequest.builder().bucket(bucket).key(key).uploadId(id).partNumber(2).crc32c(base64(crc32c(last))).userProject(PROJECT).build(), RequestBody.of(tempFile(last)));
    eq(tuple(one.crc32c(), one.md5()), tuple(base64(crc32c(first)), base64(digest("MD5", first))));
    var badPart = UploadPartRequest.builder().bucket(bucket).key(key).uploadId(id).partNumber(3).crc32c("AAAAAA==").build();
    raises(400, () -> mpu.uploadPart(badPart, RequestBody.of(ByteBuffer.wrap(last))));
    var other = mpu.createMultipartUpload(CreateMultipartUploadRequest.builder().bucket(bucket).key("other/x").build());

    all(() -> {
      var parts = mpu.listParts(ListPartsRequest.builder().bucket(bucket).key(key).uploadId(id).build());
      eq(tuple(parts.bucket(), parts.key(), parts.uploadId(), parts.truncated()), tuple(bucket, key, id, false));
      eq(parts.parts().stream().map(p -> tuple(p.partNumber(), p.size(), p.eTag(), p.lastModified() != null)).toList(),
          List.of(tuple(1, (long) first.length, one.eTag(), true), tuple(2, 4L, two.eTag(), true)));
    }, () -> eq(mpu.listParts(ListPartsRequest.builder().bucket(bucket).key(key).uploadId(id).build()).storageClass(), StorageClass.NEARLINE), () -> {
      var page = mpu.listParts(ListPartsRequest.builder().bucket(bucket).key(key).uploadId(id).maxParts(1).build());
      eq(tuple(page.truncated(), page.maxParts(), page.nextPartNumberMarker(), page.parts().size()), tuple(true, 1, 1, 1));
    }, () -> {
      var rest = mpu.listParts(ListPartsRequest.builder().bucket(bucket).key(key).uploadId(id).partNumberMarker(1).build());
      eq(tuple(rest.partNumberMarker(), rest.parts().stream().map(Part::partNumber).toList()), tuple(1, List.of(2)));
    }, () -> {
      var uploads = mpu.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(bucket).build());
      eq(tuple(uploads.bucket(), uploads.truncated()), tuple(bucket, false));
      eq(uploads.uploads().stream().map(u -> tuple(u.key(), u.uploadId(), u.storageClass(), u.initiated() != null)).toList(),
          List.of(tuple(key, id, StorageClass.NEARLINE, true), tuple("other/x", other.uploadId(), StorageClass.STANDARD, true)));
    }, () -> {
      var page = mpu.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(bucket).maxUploads(1).build());
      eq(tuple(page.truncated(), page.maxUploads(), page.nextKeyMarker(), page.nextUploadIdMarker(), page.uploads().size()), tuple(true, 1, key, id, 1));
    }, () -> {
      var rest = mpu.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(bucket).keyMarker(key).uploadIdMarker(id).build());
      eq(tuple(rest.keyMarker(), rest.uploadIdMarker(), rest.uploads().stream().map(MultipartUpload::key).toList()), tuple(key, id, List.of("other/x")));
    }, () -> {
      var grouped = mpu.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(bucket).prefix("other").delimiter("/").build());
      eq(tuple(grouped.prefix(), grouped.delimiter(), grouped.uploads(), grouped.commonPrefixes()), tuple("other", "/", List.of(), List.of("other/")));
    }, () -> {
      var encoded = mpu.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(bucket).encodingType("url").build());
      String name = encoded.uploads().get(0).key();
      eq(tuple(name.equals(key), URLDecoder.decode(name, StandardCharsets.UTF_8), encoded.encodingType()), tuple(false, key, "url"));
    }, () -> {
      Bucket locked = bucket(com.google.cloud.storage.BucketInfo.newBuilder(PREFIX + "tm-lock"), BucketTargetOption.enableObjectRetention(true));
      var until = OffsetDateTime.now(ZoneOffset.UTC).plusHours(1).withNano(0);
      var request = CreateMultipartUploadRequest.builder().bucket(locked.getName()).key("o").objectLockMode(ObjectLockMode.valueOfStrict("GOVERNANCE")).objectLockRetainUntilDate(until).build();
      eq(tuple(request.objectLockMode(), request.objectLockRetainUntilDate()), tuple(ObjectLockMode.GOVERNANCE, until));
      String lockedId = mpu.createMultipartUpload(request).uploadId();
      var part = mpu.uploadPart(UploadPartRequest.builder().bucket(locked.getName()).key("o").uploadId(lockedId).partNumber(1).build(), RequestBody.of(ByteBuffer.wrap(last)));
      var manifest = CompletedMultipartUpload.builder().parts(List.of(CompletedPart.builder().partNumber(1).eTag(part.eTag()).build())).build();
      mpu.completeMultipartUpload(CompleteMultipartUploadRequest.builder().bucket(locked.getName()).key("o").uploadId(lockedId).multipartUpload(manifest).build());
      BlobInfo.Retention retention = locked.get("o").getRetention();
      check(retention != null, "x-goog-object-lock-mode ignored, the object has no retention");
      eq(tuple(retention.getMode(), retention.getRetainUntilTime().toInstant()), tuple(BlobInfo.Retention.Mode.UNLOCKED, until.toInstant()));
    }, () -> {
      mpu.abortMultipartUpload(AbortMultipartUploadRequest.builder().bucket(bucket).key("other/x").uploadId(other.uploadId()).userProject(PROJECT).build());
      raises(404, () -> mpu.listParts(ListPartsRequest.builder().bucket(bucket).key("other/x").uploadId(other.uploadId()).build()));
    }, () -> {
      var manifest = CompletedMultipartUpload.builder().parts(List.of(CompletedPart.builder().partNumber(1).eTag(one.eTag()).build(), CompletedPart.builder().partNumber(2).eTag(two.eTag()).build())).build();
      var done = mpu.completeMultipartUpload(CompleteMultipartUploadRequest.builder().bucket(bucket).key(key).uploadId(id).multipartUpload(manifest).build());
      Blob got = b.get(key);
      eq(tuple(done.bucket(), done.key(), done.location() != null, done.etag() != null, done.crc32c()), tuple(bucket, key, true, true, got.getCrc32c()));
      eq(tuple(got.getMetadata(), got.getContentType(), got.getContentDisposition(), got.getContentLanguage(), got.getCacheControl(), got.getStorageClass(), got.getCustomTimeOffsetDateTime().toInstant()),
          tuple(Map.of("k", "v"), "a/b", "inline", "hu", "no-cache", StorageClass.NEARLINE, when.toInstant()));
      check(Buckets.grants(got.getAcl(), Acl.User.ofAllUsers(), Acl.Role.READER), "canned ACL");
      byte[] content = got.getContent();
      eq(tuple(content.length, base64(crc32c(content))), tuple(first.length + last.length, got.getCrc32c()));
    });
  }

  /** Lets the next requests for objects of the bucket fail: the given kind of the JSON API, or a method of the gRPC API. */
  private static void unavailable(Bucket b, String method, String path, String rpc, int times) throws Exception {
    fault(GRPC ? Map.of("path", rpc + "?bucket=projects/_/buckets/" + b.getName(), "status", 503, "times", times) : Map.of("method", method, "path", path, "status", 503, "times", times));
  }

  private static void client() {
    feature("client.emulator_env", () -> {
      StorageOptions options = transport().setProjectId(PROJECT).setCredentials(NoCredentials.getInstance()).build();
      if (!options.getHost().startsWith(HOST)) throw new Verdict("na", "STORAGE_EMULATOR_HOST is not read, the host stays " + options.getHost() + "; setHost is needed");
      eq(options.getService().create(com.google.cloud.storage.BucketInfo.of(PREFIX + "env")).exists(), true);
    });

    feature("client.endpoint_option", () -> {
      var options = (GRPC ? transport() : StorageOptions.newBuilder()).setHost(HOST).setProjectId(PROJECT).setCredentials(GRPC ? NoCredentials.getInstance() : signer).setHeaderProvider(FixedHeaderProvider.create("User-Agent", "matrix"))
          .setClientLibToken("gccl").build();
      eq(tuple(options.getHost(), options.getProjectId(), options.getUniverseDomain()), tuple(HOST, PROJECT, null));
      try (Storage c = options.getService()) {
        eq(c.create(com.google.cloud.storage.BucketInfo.of(PREFIX + "endpoint")).create("o", bytes("data")).getContent(), bytes("data"));
      }
      eq(options.toBuilder().setHost(HOST + "/").build().getService().get(PREFIX + "endpoint").getName(), PREFIX + "endpoint");
      telemetry(fresh(gcs.get(PREFIX + "endpoint")));
      optionValues();
    });

    feature("client.error_details", GRPC ? "code and message; the reason would come from google.rpc.ErrorInfo, which the emulator does not send" : null, () -> {
      StorageException e = raises(404, () -> gcs.list(PREFIX + "nope"));
      eq(tuple(e.getCode(), e.getReason(), e.getMessage().contains("does not exist"), e.isRetryable()), tuple(404, GRPC ? null : "notFound", true, false));
      StorageException conflict = raises(412, () -> put(filled(bucket("errors"), "o"), "o", "x", BlobTargetOption.doesNotExist()));
      if (!GRPC) eq(tuple(conflict.getReason(), conflict.getLocation()), tuple("conditionNotMet", "If-Match"));
    });

    feature("client.retry", () -> {
      Bucket b = filled(bucket("retry"), "retry-me");
      unavailable(b, "GET", "java-retry/o/retry-me", "GetObject", 2);
      eq(b.get("retry-me").getSize(), 4L);
      unavailable(b, "POST", "java-retry/o?", "WriteObject", 2);
      put(b, "o", "x", BlobTargetOption.doesNotExist());
      unavailable(b, "PUT", "java-retry/o?", "WriteObject", 2);
      Uploads.write(gcs.writer(blob(b, "w").build(), BlobWriteOption.doesNotExist()), DATA);
      eq(b.get("w").getContent(), DATA);
      // without a precondition an upload is not idempotent
      unavailable(b, "POST", "java-retry/o?", "WriteObject", 1);
      raises(503, () -> put(b, "p"));
      Storage eager = options().setStorageRetryStrategy(StorageRetryStrategy.getUniformStorageRetryStrategy()).build().getService();
      unavailable(b, "POST", "java-retry/o?", "WriteObject", 2);
      eq(eager.create(blob(b, "p").build(), bytes("x")).getSize(), 1L);
      // a strategy put together from the handlers of the others
      var own = new StorageRetryStrategy() {
        public ResultRetryAlgorithm<?> getIdempotentHandler() { return StorageRetryStrategy.getLegacyStorageRetryStrategy().getIdempotentHandler(); }
        public ResultRetryAlgorithm<?> getNonidempotentHandler() { return StorageRetryStrategy.getDefaultStorageRetryStrategy().getIdempotentHandler(); }
      };
      Storage mixed = options().setStorageRetryStrategy(own).build().getService();
      unavailable(b, "POST", "java-retry/o?", "WriteObject", 1);
      eq(mixed.create(blob(b, "q").build(), bytes("x")).getSize(), 1L);
      unavailable(b, "GET", "java-retry/o/retry-me", "GetObject", 1);
      eq(mixed.get(b.getName(), "retry-me").getSize(), 4L);
      unavailable(b, "GET", "java-retry/o/retry-me", "GetObject", 1);
      Storage once = options().setRetrySettings(ServiceOptions.getNoRetrySettings()).build().getService();
      raises(503, () -> once.get(b.getName(), "retry-me"));
    });

    feature("client.retry_download", () -> {
      Blob o = bucket("broken").create("broken", DATA);
      Map<String, ?> cut = GRPC ? Map.of("path", "ReadObject?bucket=projects/_/buckets/java-grpc-broken", "truncate", MB) : Map.of("method", "GET", "path", "java-broken/o/broken", "truncate", MB);
      List<Callable<byte[]>> reads = List.of(o::getContent, () -> Downloads.download(o), () -> readAll(o.reader()));
      for (var read : reads) {
        fault(cut);
        eq(read.call(), DATA);
      }
    });

    feature("client.concurrency", () -> {
      Bucket b = bucket("parallel");
      try (var pool = Executors.newFixedThreadPool(20)) {
        var jobs = IntStream.range(0, 20).mapToObj(i -> pool.submit(() -> text(put(b, "o" + i, "" + i)))).toList();
        for (int i = 0; i < 20; i++) eq(jobs.get(i).get(), "" + i);
      }
    });
  }

  /** What the options builder accepts and derives. */
  private static void optionValues() throws Exception {
    var headers = FixedHeaderProvider.create("User-Agent", "matrix");
    var tracer = BaseApiTracerFactory.getInstance();
    var wire = GRPC ? GrpcStorageOptions.defaults().getDefaultTransportOptions() : StorageOptions.getDefaultHttpTransportOptions();
    var o = options().setCredentials(signer).setHeaderProvider(headers).setClientLibToken("gccl").setQuotaProjectId("payer-project").setUseJwtAccessWithScope(true).setApiTracerFactory(tracer)
        .setTransportOptions(wire).build();
    eq(tuple(o.getCredentials(), o.getClientLibToken(), o.getQuotaProjectId(), o.getUseJwtAccessWithScope(), o.getApiTracerFactory(), o.getTransportOptions(), o.hasExplicitHost()),
        tuple(signer, "gccl", "payer-project", true, tracer, wire, true));
    eq(tuple(o.getUserAgent(), o.getMergedHeaderProvider(FixedHeaderProvider.create("x-a", "b")).getHeaders()), tuple("matrix", Map.of("User-Agent", "matrix", "x-a", "b")));
    eq(tuple(o.getLibraryVersion(), o.getApplicationName().startsWith("matrix "), o.getApplicationName().contains(ServiceOptions.getLibraryName())), tuple(StorageOptions.version(), true, true));
    eq(tuple(o.getRetrySettings().getInitialRetryDelayDuration(), o.getScopedCredentials() != null, o.getResolvedHost("storage")), tuple(Duration.ofMillis(50), true, HOST));
    var open = GRPC ? ((GrpcStorageOptions.Builder) o.toBuilder()).setAttemptDirectPath(false).setAttemptDirectPathXdsOverInterconnect(false).setEnableGrpcClientMetrics(false)
        .setTerminationAwaitJavaTimeDuration(Duration.ofSeconds(1)).setCredentials(NoCredentials.getInstance()).build() : o; // no credentials over plain text
    eq(open.getService().list(Storage.BucketListOption.prefix(PREFIX + "endpoint")).streamAll().count(), 1L);
    var universe = transport().setProjectId(PROJECT).setCredentials(NoCredentials.getInstance()).setUniverseDomain("universe.test").build();
    eq(tuple(universe.getUniverseDomain(), universe.resolveUniverseDomain(), universe.getResolvedApiaryHost("storage")), tuple("universe.test", "universe.test", "https://storage.universe.test" + (GRPC ? "" : "/")));
    eq(options().setServiceFactory(ignored -> gcs).build().getService(), gcs);
  }

  /** Traces and metrics of the client through a user-supplied OpenTelemetry. The gRPC transport accepts the metric options, but records nothing. */
  private static void telemetry(Bucket b) {
    var spans = Collections.synchronizedList(new ArrayList<String>());
    var metrics = Collections.synchronizedList(new ArrayList<String>());
    var traces = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(new SpanExporter() {
      public CompletableResultCode export(Collection<SpanData> batch) {
        batch.forEach(s -> spans.add(s.getName()));
        return CompletableResultCode.ofSuccess();
      }
      public CompletableResultCode flush() { return CompletableResultCode.ofSuccess(); }
      public CompletableResultCode shutdown() { return CompletableResultCode.ofSuccess(); }
    })).build();
    var meters = SdkMeterProvider.builder().registerMetricReader(PeriodicMetricReader.create(new MetricExporter() {
      public CompletableResultCode export(Collection<MetricData> batch) {
        batch.forEach(m -> metrics.add(m.getName()));
        return CompletableResultCode.ofSuccess();
      }
      public AggregationTemporality getAggregationTemporality(InstrumentType type) { return AggregationTemporality.CUMULATIVE; }
      public CompletableResultCode flush() { return CompletableResultCode.ofSuccess(); }
      public CompletableResultCode shutdown() { return CompletableResultCode.ofSuccess(); }
    })).build();
    OpenTelemetry otel = OpenTelemetrySdk.builder().setTracerProvider(traces).build();
    StorageOptions options = options().setOpenTelemetry(otel).setMeterProvider(meters).setEnableOtelMetrics(true).setEnableOtelDebugMetrics(true).setMetricInterval(Duration.ofSeconds(1)).build();
    eq(tuple(options.getOpenTelemetry(), options.getMeterProvider(), options.isEnableOtelMetrics(), options.isEnableOtelDebugMetrics(), options.getMetricInterval()),
        tuple(otel, meters, true, true, Duration.ofSeconds(1)));
    var out = new ByteArrayOutputStream();
    options.getService().downloadTo(BlobId.of(b.getName(), "o"), out);
    meters.forceFlush().join(5, java.util.concurrent.TimeUnit.SECONDS);
    check(spans.stream().anyMatch(s -> s.contains("downloadTo")) && GRPC == metrics.isEmpty(), "spans " + spans + ", metrics " + metrics);
  }
}
