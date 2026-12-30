import com.google.api.gax.paging.Page;
import com.google.cloud.ReadChannel;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.Blob.BlobSourceOption;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobInfo.ObjectContexts;
import com.google.cloud.storage.BlobInfo.ObjectCustomContextPayload;
import com.google.cloud.storage.BlobInfo.Retention;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobField;
import com.google.cloud.storage.Storage.BlobGetOption;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.BlobRestoreOption;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.Storage.BucketField;
import com.google.cloud.storage.Storage.BucketTargetOption;
import com.google.cloud.storage.Storage.ComposeRequest;
import com.google.cloud.storage.Storage.CopyRequest;
import com.google.cloud.storage.Storage.MoveBlobRequest;
import com.google.cloud.storage.StorageClass;
import com.google.common.collect.ImmutableMap;
import com.google.storage.control.v2.Folder;
import com.google.storage.control.v2.ObjectFullContext;
import java.io.ByteArrayInputStream;
import java.security.Key;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.crypto.spec.SecretKeySpec;

/** Object metadata, listing, copies, versions, holds and customer-supplied keys. */
class Blobs extends Support {
  static final byte[] RAW_KEY = bytes("k".repeat(32));
  static final Key KEY = new SecretKeySpec(RAW_KEY, "AES256"), KEY2 = new SecretKeySpec(bytes("K".repeat(32)), "AES256"); // gRPC sends the name of the algorithm

  static BlobId id(Bucket b, String name) {
    return BlobId.of(b.getName(), name);
  }

  static ObjectContexts contexts(Map<String, String> values) {
    var custom = new HashMap<String, ObjectCustomContextPayload>();
    values.forEach((k, v) -> custom.put(k, ObjectCustomContextPayload.newBuilder().setValue(v).build()));
    return ObjectContexts.newBuilder().setCustom(custom).build();
  }

  static List<String> directories(Page<Blob> page) {
    return page.streamAll().filter(Blob::isDirectory).map(Blob::getName).toList();
  }

  static List<String> files(Page<Blob> page) {
    return page.streamAll().filter(o -> !o.isDirectory()).map(Blob::getName).toList();
  }

  /** Repeated options are an error on their own; after dedupe the last one is sent. */
  private static void dedupe(Blob o) throws Exception {
    Bucket b = o.getStorage().get(o.getBucket());
    long now = o.getGeneration();
    eq(gcs.get(o.getBlobId(), BlobGetOption.dedupe(BlobGetOption.generationMatch(1), BlobGetOption.generationMatch(now))).getSize(), 4L);
    raises(412, () -> gcs.get(o.getBlobId(), BlobGetOption.dedupe(List.of(BlobGetOption.generationMatch(now)), BlobGetOption.generationMatch(1))));
    eq(text(gcs.readAllBytes(o.getBlobId(), Storage.BlobSourceOption.dedupe(Storage.BlobSourceOption.generationMatch(1), Storage.BlobSourceOption.generationMatch(now)))), "data");
    raises(304, () -> o.reload(BlobSourceOption.dedupe(new BlobSourceOption[] {BlobSourceOption.generationMatch()}, BlobSourceOption.metagenerationNotMatch())));
    eq(names(b.list(BlobListOption.dedupe(BlobListOption.prefix("x"), BlobListOption.prefix("o")))), List.of("o"));
    BlobInfo next = blob(b, "o").build();
    long second = gcs.create(next, bytes("2"), BlobTargetOption.dedupe(BlobTargetOption.generationMatch(1), BlobTargetOption.generationMatch(now))).getGeneration();
    long third = b.create("o", bytes("3"), Bucket.BlobTargetOption.dedupe(Bucket.BlobTargetOption.generationMatch(1), Bucket.BlobTargetOption.generationMatch(second))).getGeneration();
    long fourth = b.create("o", new ByteArrayInputStream(bytes("4")), Bucket.BlobWriteOption.dedupe(Bucket.BlobWriteOption.generationMatch(1), Bucket.BlobWriteOption.generationMatch(third))).getGeneration();
    Uploads.write(gcs.writer(next, BlobWriteOption.dedupe(BlobWriteOption.generationMatch(1), BlobWriteOption.generationMatch(fourth))), bytes("5"));
    eq(text(b.get("o")), "5");
  }

  static void register() {
    metadata();
    listing();
    copies();
    versions();
    encryption();
  }

  private static void metadata() {
    feature("object.get", GRPC ? "the gRPC resource has no id, mediaLink and selfLink" : null, () -> {
      Bucket b = bucket("obj-get");
      put(b, "o");
      Blob o = b.get("o");
      eq(tuple(o.getMetageneration(), o.getSize(), o.getStorageClass(), o.getBucket()), tuple(1L, 4L, StorageClass.STANDARD, b.getName()));
      check(o.getEtag() != null && o.getOwner() != null && !o.getAcl().isEmpty(), "etag, owner, acl");
      if (!GRPC) {
        eq(o.getGeneratedId(), b.getName() + "/o/" + o.getGeneration());
        check(o.getSelfLink() != null && o.getMediaLink().contains("generation=" + o.getGeneration()), "selfLink, mediaLink");
        eq(b.get(List.of("o", "p")).stream().map(x -> x == null ? null : x.getName()).toList(), tuple("o", null)); // a batch
      }
      check(Duration.between(o.getCreateTimeOffsetDateTime(), OffsetDateTime.now()).abs().toSeconds() < 60, "timeCreated");
      eq(tuple(o.getCreateTime(), o.getUpdateTime()), tuple(o.getCreateTimeOffsetDateTime().toInstant().toEpochMilli(), o.getUpdateTimeOffsetDateTime().toInstant().toEpochMilli()));
      eq(tuple(o.reload(), o.asBlobInfo().getBlobId(), o.getStorage()), tuple(o, o.getBlobId(), gcs));
      Blob part = gcs.get(id(b, "o"), BlobGetOption.fields(BlobField.SIZE), BlobGetOption.generationMatch(o.getGeneration()), BlobGetOption.metagenerationMatch(1),
          BlobGetOption.extraHeaders(ImmutableMap.of("x-a", "b")));
      eq(tuple(part.getName(), part.getSize(), part.getEtag()), tuple("o", 4L, null));
      eq(gcs.get(b.getName(), "o", BlobGetOption.fields(BlobField.values())).getMd5(), o.getMd5());
    });

    feature("object.exists", () -> {
      Bucket b = bucket("obj-exists");
      Blob o = put(b, "o");
      eq(tuple(o.exists(), o.exists(BlobSourceOption.generationMatch()), b.get("p")), tuple(true, true, null));
      o.delete();
      eq(o.exists(), false);
    });

    feature("object.update", () -> {
      Bucket b = bucket("obj-update");
      Blob o = put(b, "o");
      o.toBuilder().setMetadata(Map.of("k", "v")).setCacheControl("no-store").setContentType("x/y").setContentDisposition("inline").setContentLanguage("hu").build().update();
      Blob got = b.get("o");
      eq(tuple(got.getMetadata(), got.getCacheControl(), got.getContentType(), got.getContentDisposition(), got.getContentLanguage(), got.getMetageneration()),
          tuple(Map.of("k", "v"), "no-store", "x/y", "inline", "hu", 2L));
      gcs.update(BlobInfo.newBuilder(b.getName(), "o").setCacheControl("private").setMetadata(Map.of("k2", "v2")).build());
      eq(tuple(b.get("o").getCacheControl(), b.get("o").getMetadata()), tuple("private", Map.of("k", "v", "k2", "v2")));
    });

    feature("object.metadata_remove", () -> {
      Bucket b = bucket("obj-unset");
      gcs.create(blob(b, "o").setMetadata(Map.of("a", "1", "b", "2")).build());
      var changed = new HashMap<>(b.get("o").getMetadata());
      changed.put("a", null);
      b.get("o").toBuilder().setMetadata(changed).build().update();
      eq(b.get("o").getMetadata(), Map.of("b", "2"));
      b.get("o").toBuilder().setMetadata(null).build().update();
      eq(b.get("o").getMetadata(), null);
    });

    feature("object.precondition", () -> {
      Blob o = put(bucket("obj-cond"), "o");
      BlobInfo change = o.toBuilder().setContentType("x/y").build();
      raises(412, () -> gcs.update(change, BlobTargetOption.metagenerationMatch(9)));
      raises(304, () -> gcs.update(change, BlobTargetOption.metagenerationNotMatch()));
      raises(412, () -> gcs.update(change, BlobTargetOption.generationMatch(1)));
      Blob now = gcs.update(change, BlobTargetOption.metagenerationMatch(), BlobTargetOption.generationMatch());
      eq(now.getMetageneration(), 2L);
      raises(412, () -> o.toBuilder().setContentType("z/z").build().update(BlobTargetOption.metagenerationMatch()));
      raises(304, () -> now.reload(BlobSourceOption.generationNotMatch()));
      raises(304, () -> gcs.get(now.getBlobId(), BlobGetOption.generationNotMatch()));
      raises(304, () -> gcs.get(now.getBlobId(), BlobGetOption.metagenerationNotMatch(2)));
      raises(412, () -> gcs.get(now.getBlobId(), BlobGetOption.metagenerationMatch(1)));
      dedupe(now);
    });

    feature("object.storage_class", () -> {
      Blob o = put(bucket("obj-class"), "o");
      gcs.copy(CopyRequest.newBuilder().setSource(o.getBlobId()).setTarget(BlobInfo.newBuilder(o.getBucket(), "o").setStorageClass(StorageClass.NEARLINE).build()).build()).getResult();
      eq(gcs.get(o.getBucket(), "o").getStorageClass(), StorageClass.NEARLINE);
    });

    feature("object.custom_time", () -> {
      Blob o = put(bucket("obj-time"), "o");
      var when = OffsetDateTime.of(2024, 1, 2, 0, 0, 0, 0, ZoneOffset.UTC);
      Blob set = gcs.update(o.toBuilder().setCustomTimeOffsetDateTime(when).build());
      eq(set.reload().getCustomTimeOffsetDateTime().toInstant(), when.toInstant());
      raises(400, () -> gcs.update(set.toBuilder().setCustomTimeOffsetDateTime(when.minusDays(1)).build()));
    });

    feature("object.contexts", () -> {
      Bucket b = bucket("obj-ctx");
      gcs.create(blob(b, "o").setContexts(contexts(Map.of("dept", "hr", "tier", "1"))).build(), bytes("x"));
      Map<String, ObjectCustomContextPayload> got = b.get("o").getContexts().getCustom();
      eq(tuple(got.size(), got.get("dept").getValue(), got.get("tier").getValue()), tuple(2, "hr", "1"));
      check(got.get("dept").getCreateTime() != null && got.get("dept").getUpdateTime() != null, "times");
      var changed = new HashMap<>(got);
      changed.put("dept", got.get("dept").toBuilder().setValue("it").build());
      b.get("o").toBuilder().setContexts(b.get("o").getContexts().toBuilder().setCustom(changed).build()).build().update();
      got = b.get("o").getContexts().getCustom();
      eq(tuple(got.get("dept").getValue(), got.get("tier").getValue()), tuple("it", "1"));
      if (GRPC) try (var c = Grpc.control()) {
        var full = c.viewObjectFullContext("projects/_/buckets/" + b.getName() + "/objects/o", "dept");
        eq(tuple(full.getType(), full.getKey(), full.getValue(), full.hasCreateTime()), tuple(ObjectFullContext.Type.CUSTOM, "dept", "it", true));
      }
      changed.put("tier", ObjectCustomContextPayload.newBuilder().build()); // omitting a key keeps it, a payload without value removes it
      b.get("o").toBuilder().setContexts(ObjectContexts.newBuilder().setCustom(changed).build()).build().update();
      eq(b.get("o").getContexts().getCustom().keySet(), java.util.Set.of("dept"));
      b.get("o").toBuilder().setContexts(null).build().update();
      ObjectContexts none = b.get("o").getContexts();
      check(none == null || none.getCustom() == null || none.getCustom().isEmpty(), "cleared, got " + none);
    });

    feature("object.delete", () -> {
      Bucket b = bucket("obj-del");
      Blob o = put(b, "o");
      eq(tuple(o.delete(), b.get("o"), o.delete(), gcs.delete(id(b, "o"))), tuple(true, null, false, false));
    });

    feature("object.delete_precondition", () -> {
      Blob o = put(bucket("obj-delcond"), "o");
      raises(412, () -> gcs.delete(o.getBucket(), "o", Storage.BlobSourceOption.generationMatch(1)));
      raises(412, () -> gcs.delete(o.getBucket(), "o", Storage.BlobSourceOption.metagenerationMatch(9)));
      raises(304, () -> o.delete(BlobSourceOption.metagenerationNotMatch()));
      eq(o.delete(BlobSourceOption.generationMatch(), BlobSourceOption.metagenerationMatch()), true);
    });
  }

  private static void listing() {
    feature("list.all", () -> {
      Bucket b = filled(bucket("ls"), "b", "a/2", "a/1", "A");
      eq(names(b.list()), List.of("A", "a/1", "a/2", "b"));
      eq(names(gcs.list(b.getName(), BlobListOption.extraHeaders(ImmutableMap.of("x-a", "b")))), List.of("A", "a/1", "a/2", "b"));
    });

    feature("list.prefix", () -> eq(names(filled(bucket("ls-prefix"), "a/1", "a/2", "b").list(BlobListOption.prefix("a/"))), List.of("a/1", "a/2")));

    feature("list.delimiter", () -> {
      Bucket b = filled(bucket("ls-delim"), "a/1", "a/2", "b", "c/d/e");
      for (var option : List.of(BlobListOption.currentDirectory(), BlobListOption.delimiter("/"))) {
        eq(tuple(files(b.list(option)), directories(b.list(option))), tuple(List.of("b"), List.of("a/", "c/")));
      }
    });

    feature("list.trailing_delimiter", () -> {
      Bucket b = filled(bucket("ls-trail"), "dir/", "dir/x", "z");
      Page<Blob> page = b.list(BlobListOption.currentDirectory(), BlobListOption.includeTrailingDelimiter());
      eq(tuple(files(page), directories(page)), tuple(List.of("dir/", "z"), List.of("dir/")));
    });

    feature("list.paged", () -> {
      Bucket b = filled(bucket("ls-page"), "a", "b", "c", "d", "e");
      Page<Blob> page = b.list(BlobListOption.pageSize(2));
      String token = page.getNextPageToken();
      var pages = new ArrayList<List<String>>();
      for (; page != null; page = next(page)) pages.add(pageNames(page));
      eq(pages, List.of(List.of("a", "b"), List.of("c", "d"), List.of("e")));
      eq(names(b.list(BlobListOption.pageToken(token))), List.of("c", "d", "e"));
    });

    feature("list.offsets", () -> eq(names(filled(bucket("ls-off"), "a", "b", "c", "d", "e").list(BlobListOption.startOffset("b"), BlobListOption.endOffset("d"))), List.of("b", "c")));

    feature("list.glob", () -> eq(names(filled(bucket("ls-glob"), "a.txt", "d/b.txt", "d/c.jpg").list(BlobListOption.matchGlob("**/*.txt"))), List.of("a.txt", "d/b.txt")));

    feature("list.versions", () -> {
      Bucket b = filled(bucket(info("ls-ver").setVersioningEnabled(true)), "o", "o");
      List<Blob> got = b.list(BlobListOption.versions(true)).streamAll().toList();
      eq(got.stream().map(Blob::getName).toList(), List.of("o", "o"));
      check(got.get(0).getDeleteTimeOffsetDateTime() != null && got.get(0).getDeleteTime() != null && got.get(1).getDeleteTimeOffsetDateTime() == null, "timeDeleted");
    });

    feature("list.soft_deleted", () -> {
      Bucket b = filled(bucket("ls-soft"), "o");
      b.get("o").delete();
      List<Blob> got = b.list(BlobListOption.softDeleted(true)).streamAll().toList();
      eq(got.stream().map(Blob::getName).toList(), List.of("o"));
      check(got.get(0).getSoftDeleteTime() != null && got.get(0).getHardDeleteTime().isAfter(got.get(0).getSoftDeleteTime()), "softDeleteTime");
    });

    feature("list.fields", () -> {
      Blob got = filled(bucket("ls-fields"), "o").list(BlobListOption.fields(BlobField.SIZE)).getValues().iterator().next();
      eq(tuple(got.getName(), got.getSize(), got.getMd5(), got.getGeneration()), tuple("o", 4L, null, GRPC ? 0L : null));
      // each selector must be a field the API knows
      if (GRPC) {
        eq(BlobField.TIME_CREATED.getGrpcName(), "create_time");
        eq(tuple(names(gcs.list(PREFIX + "ls-fields", BlobListOption.fields(BlobField.values()))), gcs.get(PREFIX + "ls-fields", Storage.BucketGetOption.fields(BUCKET_FIELDS)).getLocation()), tuple(List.of("o"), "US"));
        return;
      }
      for (BlobField f : BlobField.values()) eq(f.getSelector(), f.getApiaryName());
      String selectors = String.join(",", java.util.Arrays.stream(BlobField.values()).map(BlobField::getSelector).toList());
      eq(http("GET", HOST + "/storage/v1/b/java-ls-fields/o/o?fields=" + selectors).statusCode(), 200);
      eq(http("GET", HOST + "/storage/v1/b/java-ls-fields?fields=" + BucketField.LOCATION_TYPE.getSelector()).statusCode(), 200);
    });

    feature("list.folders_as_prefixes", GRPC ? null : "the folder is created with a plain HTTP call, folders need the gRPC control client", () -> {
      Bucket b = hns("ls-folders");
      if (GRPC) try (var c = Grpc.control()) {
        c.createFolder(Grpc.parent(b), Folder.getDefaultInstance(), "empty/");
      }
      else eq(http("POST", HOST + "/storage/v1/b/" + b.getName() + "/folders", bytes("{\"name\":\"empty/\"}"), Map.of("Content-Type", "application/json")).statusCode(), 200);
      Page<Blob> page = b.list(BlobListOption.currentDirectory(), BlobListOption.includeFolders(true));
      eq(tuple(files(page), directories(page)), tuple(List.of(), List.of("empty/")));
    });

    feature("list.context_filter", () -> {
      Bucket b = filled(bucket("ls-ctx"), "b");
      gcs.create(blob(b, "a").setContexts(contexts(Map.of("k", "v"))).build(), bytes("x"));
      eq(names(b.list(BlobListOption.filter("contexts.\"k\"=\"v\""))), List.of("a"));
    });
  }

  private static void copies() {
    feature("copy.same_bucket", () -> {
      Bucket b = bucket("cp");
      Blob o = gcs.create(blob(b, "o").setContentType("a/b").setMetadata(Map.of("k", "v")).build(), bytes("x"));
      Blob c = o.copyTo(id(b, "c"), BlobSourceOption.generationMatch()).getResult();
      eq(tuple(text(c), c.getMetadata(), c.getContentType()), tuple("x", Map.of("k", "v"), "a/b"));
      eq(text(gcs.copy(CopyRequest.of(b.getName(), "o", "d")).getResult()), "x");
      eq(text(gcs.copy(CopyRequest.of(o.getBlobId(), id(b, "e"))).getResult()), "x");
    });

    feature("copy.cross_bucket", () -> {
      Bucket a = bucket("cp-from"), b = bucket("cp-to");
      Blob o = put(a, "o");
      o.copyTo(b.getName()).getResult();
      o.copyTo(b.getName(), "p").getResult();
      eq(tuple(text(b.get("o")), text(b.get("p"))), tuple("data", "data"));
    });

    feature("copy.override_metadata", () -> {
      Bucket b = bucket("cp-meta");
      Blob o = gcs.create(blob(b, "o").setContentType("a/b").setMetadata(Map.of("old", "1")).build(), bytes("x"));
      var request = CopyRequest.newBuilder().setSource(b.getName(), "o").setTarget(blob(b, "c").setContentType("c/d").setMetadata(Map.of("new", "2")).build()).build();
      eq(tuple(request.getSource().getName(), request.getTarget().getName(), request.overrideInfo()), tuple("o", "c", true));
      gcs.copy(request).getResult();
      eq(tuple(b.get("c").getMetadata(), b.get("c").getContentType()), tuple(Map.of("new", "2"), "c/d"));
    });

    feature("copy.precondition", () -> {
      Bucket b = filled(bucket("cp-cond"), "o", "c");
      raises(412, () -> gcs.copy(CopyRequest.newBuilder().setSource(id(b, "o")).setTarget(id(b, "c"), BlobTargetOption.doesNotExist()).build()));
      raises(412, () -> gcs.copy(CopyRequest.newBuilder().setSource(id(b, "o")).setSourceOptions(Storage.BlobSourceOption.generationMatch(1)).setTarget(id(b, "d")).build()));
      raises(412, () -> gcs.copy(CopyRequest.newBuilder().setSource(id(b, "o")).setSourceOptions(List.of(Storage.BlobSourceOption.metagenerationMatch(9))).setTarget(id(b, "d")).build()));
      long gen = b.get("c").getGeneration();
      gcs.copy(CopyRequest.newBuilder().setSource(id(b, "o")).setTarget(blob(b, "c").build(), List.of(BlobTargetOption.generationMatch(gen))).build()).getResult();
      check(b.get("c").getGeneration() > gen, "copied");
    });

    feature("copy.generation", () -> {
      Bucket b = bucket(info("cp-gen").setVersioningEnabled(true));
      Blob old = put(b, "o", "old");
      put(b, "o", "new");
      gcs.copy(CopyRequest.of(old.getBlobId(), id(b, "o"))).getResult(); // Blob.copyTo ignores its generation
      eq(text(b.get("o")), "old");
    });

    feature("rewrite.multi_call", () -> {
      Bucket b = bucket("rewrite");
      Blob o = b.create("o", DATA);
      var request = CopyRequest.newBuilder().setSource(o.getBlobId()).setTarget(blob(b, "c").setStorageClass(StorageClass.NEARLINE).build()).setMegabytesCopiedPerChunk(1L).build();
      eq(request.getMegabytesCopiedPerChunk(), 1L);
      CopyWriter w = gcs.copy(request);
      eq(tuple(w.isDone(), w.getTotalBytesCopied(), w.getBlobSize()), tuple(false, (long) MB, (long) DATA.length));
      w.copyChunk();
      eq(tuple(w.isDone(), w.getTotalBytesCopied()), tuple(false, 2L * MB));
      CopyWriter restored = GRPC ? w : w.capture().restore(); // not in the gRPC transport; a serialized state fails with a NullPointerException in the SDK
      eq(restored.getResult().getContent(), DATA);
      eq(tuple(restored.isDone(), restored.getTotalBytesCopied()), tuple(true, (long) DATA.length));
    });

    feature("compose.basic", () -> {
      Bucket b = filled(bucket("compose"), "1", "2");
      var request = ComposeRequest.newBuilder().addSource("1").addSource(List.of("2")).setTarget(blob(b, "c").setContentType("a/b").build()).build();
      eq(tuple(request.getSourceBlobs().size(), request.getSourceBlobs().get(0).getName(), request.isDeleteSourceObjects()), tuple(2, "1", false));
      Blob c = gcs.compose(request).reload();
      eq(tuple(text(c), c.getComponentCount(), c.getMd5(), c.getContentType()), tuple("datadata", 2, null, "a/b"));
      eq(text(gcs.compose(ComposeRequest.of(b.getName(), List.of("c", "1"), "d"))), "datadatadata");
      eq(gcs.compose(ComposeRequest.of(List.of("d", "1"), blob(b, "e").build())).getComponentCount(), 4);
    });

    feature("compose.precondition", "the SDK sends generation and ifGenerationMatch of a source together, so a stale source is 404 instead of 412", () -> {
      Bucket b = bucket("compose-cond");
      Blob o = put(b, "o");
      Blob c = gcs.compose(ComposeRequest.newBuilder().addSource("o", o.getGeneration()).setTarget(blob(b, "c").build()).setTargetOptions(BlobTargetOption.doesNotExist()).build());
      raises(404, () -> gcs.compose(ComposeRequest.newBuilder().addSource("o", 1).setTarget(blob(b, "c").build()).build()));
      raises(412, () -> gcs.compose(ComposeRequest.newBuilder().addSource("o").setTarget(blob(b, "c").build()).setTargetOptions(BlobTargetOption.doesNotExist()).build()));
      raises(412, () -> gcs.compose(ComposeRequest.newBuilder().addSource("o").setTarget(blob(b, "c").build())
          .setTargetOptions(List.of(BlobTargetOption.generationMatch(c.getGeneration()), BlobTargetOption.metagenerationMatch(9))).build()));
    });

    feature("compose.delete_sources", () -> {
      Bucket b = filled(bucket("compose-del"), "1", "2");
      gcs.compose(ComposeRequest.newBuilder().addSource("1", "2").setTarget(blob(b, "c").build()).setDeleteSourceObjects(true).build());
      eq(names(b.list()), List.of("c"));
    });

    feature("move.object", () -> {
      Bucket b = filled(bucket("move"), "o", "p");
      var request = MoveBlobRequest.newBuilder().setSource(id(b, "o")).setTarget(id(b, "m")).setSourceOptions(Storage.BlobSourceOption.metagenerationMatch(1))
          .setTargetOptions(BlobTargetOption.doesNotExist()).build();
      eq(tuple(request.getSource().getName(), request.getTarget().getName(), request.getSourceOptions().size(), request.getTargetOptions().size()), tuple("o", "m", 1, 1));
      Blob m = gcs.moveBlob(request);
      eq(tuple(names(b.list()), text(m)), tuple(List.of("m", "p"), "data"));
      raises(412, () -> gcs.moveBlob(request.toBuilder().setSource(id(b, "p")).build()));
    });
  }

  private static void versions() {
    feature("version.lifecycle", () -> {
      Bucket b = bucket(info("ver").setVersioningEnabled(true));
      Blob o = put(b, "o");
      gcs.delete(b.getName(), "o");
      eq(b.get("o"), null);
      Blob old = b.get("o", o.getGeneration());
      eq(tuple(text(old), old.getDeleteTimeOffsetDateTime() != null), tuple("data", true));
      eq(gcs.delete(o.getBlobId()), true);
      eq(names(b.list(BlobListOption.versions(true))), List.of());
    });

    feature("soft.restore", () -> {
      Bucket b = bucket("soft");
      Blob o = put(b, "o");
      o.delete();
      Blob got = gcs.get(o.getBlobId(), BlobGetOption.softDeleted(true));
      check(got.getSoftDeleteTime() != null && got.getHardDeleteTime() != null, "softDeleteTime");
      Blob back = gcs.restore(o.getBlobId(), BlobRestoreOption.generationMatch(0), BlobRestoreOption.copySourceAcl(true));
      check(!back.getGeneration().equals(o.getGeneration()), "generation");
      eq(text(b.get("o")), "data");
      BlobId p = put(b, "p").getBlobId();
      gcs.delete(p);
      put(b, "p", "live");
      all(() -> raises(412, () -> gcs.restore(p, BlobRestoreOption.generationMatch(1))),
          () -> raises(412, () -> gcs.restore(p, BlobRestoreOption.metagenerationMatch(9))),
          () -> raises(304, () -> gcs.restore(p, BlobRestoreOption.metagenerationNotMatch(1))),
          // restoring copies, the soft-deleted version stays until it expires
          () -> eq(b.list(BlobListOption.softDeleted(true)).streamAll().map(Blob::getGeneration).toList().contains(o.getGeneration()), true),
          () -> check(gcs.restore(o.getBlobId()) != null, "second restore of a generation"));
    });

    feature("hold.temporary", () -> {
      Blob o = put(bucket("hold-t"), "o").toBuilder().setTemporaryHold(true).build().update();
      eq(o.reload().getTemporaryHold(), true);
      raises(403, o::delete);
      o.toBuilder().setTemporaryHold(false).build().update();
      eq(o.delete(), true);
    });

    feature("hold.event_based", () -> {
      Blob o = put(bucket("hold-e"), "o").toBuilder().setEventBasedHold(true).build().update();
      eq(o.reload().getEventBasedHold(), true);
      raises(403, o::delete);
      o.toBuilder().setEventBasedHold(false).build().update();
      eq(o.delete(), true);
    });

    feature("retention.object", () -> {
      Bucket b = bucket(info("retention"), BucketTargetOption.enableObjectRetention(true));
      var until = OffsetDateTime.now(ZoneOffset.UTC).plusHours(1);
      Blob o = gcs.create(blob(b, "o").setRetention(Retention.newBuilder().setMode(Retention.Mode.valueOfStrict("Unlocked")).setRetainUntilTime(until).build()).build(), bytes("x")).reload();
      if (GRPC && o.getRetention() == null) throw new Verdict("na", "BlobInfo.getRetention and overrideUnlockedRetention are only for the HTTP transport, the gRPC one drops the retention");
      eq(tuple(o.getRetention().getMode(), Duration.between(o.getRetention().getRetainUntilTime(), until).abs().toSeconds()), tuple(Retention.Mode.UNLOCKED, 0L));
      check(o.getRetentionExpirationTimeOffsetDateTime() != null, "retentionExpirationTime");
      raises(403, o::delete);
      BlobInfo cleared = o.toBuilder().setRetention(null).build();
      raises(403, () -> gcs.update(cleared));
      gcs.update(cleared, BlobTargetOption.overrideUnlockedRetention(true));
      eq(o.delete(), true);
      Blob p = put(b, "p").toBuilder().setRetention(Retention.newBuilder().setMode(Retention.Mode.LOCKED).setRetainUntilTime(until).build()).build().update();
      BlobInfo shorter = p.toBuilder().setRetention(p.getRetention().toBuilder().setRetainUntilTime(until.minusMinutes(30)).build()).build();
      raises(403, () -> gcs.update(shorter, BlobTargetOption.overrideUnlockedRetention(true)));
    });
  }

  private static void encryption() {
    feature("csek.roundtrip", () -> {
      Bucket b = bucket("csek");
      Blob o = put(b, "o", "secret", BlobTargetOption.encryptionKey(KEY));
      eq(text(o.getContent(BlobSourceOption.decryptionKey(KEY))), "secret");
      eq(text(gcs.readAllBytes(o.getBlobId(), Storage.BlobSourceOption.decryptionKey(base64(RAW_KEY)))), "secret");
      Blob got = b.get("o", BlobGetOption.decryptionKey(KEY));
      eq(tuple(got.getCustomerEncryption().getKeySha256(), got.getCustomerEncryption().getEncryptionAlgorithm()), tuple(base64(digest("SHA-256", RAW_KEY)), "AES256"));
      b.create("p", bytes("secret"), Bucket.BlobTargetOption.encryptionKey(base64(RAW_KEY)));
      eq(text(gcs.readAllBytes(id(b, "p"), Storage.BlobSourceOption.decryptionKey(KEY))), "secret");
    });

    feature("csek.wrong_key", () -> {
      Blob o = put(bucket("csek-wrong"), "o", "secret", BlobTargetOption.encryptionKey(KEY));
      raises(400, () -> o.getContent());
      raises(400, () -> o.getContent(BlobSourceOption.decryptionKey(KEY2)));
      raises(400, () -> readAll(o.reader()));
    });

    feature("csek.rotate", () -> {
      Bucket b = bucket("csek-rotate");
      Blob o = put(b, "o", "secret", BlobTargetOption.encryptionKey(KEY));
      gcs.copy(CopyRequest.newBuilder().setSource(id(b, "o")).setSourceOptions(Storage.BlobSourceOption.decryptionKey(KEY))
          .setTarget(id(b, "o"), BlobTargetOption.encryptionKey(KEY2)).build()).getResult();
      eq(text(gcs.readAllBytes(b.getName(), "o", Storage.BlobSourceOption.decryptionKey(KEY2))), "secret");
      raises(400, () -> gcs.readAllBytes(b.getName(), "o", Storage.BlobSourceOption.decryptionKey(KEY)));
      eq(o.getSize(), 6L);
    });

    feature("csek.resumable", () -> {
      Bucket b = bucket("csek-res");
      WriteChannel w = gcs.writer(blob(b, "o").build(), BlobWriteOption.encryptionKey(KEY));
      w.setChunkSize(256 * KB);
      Uploads.write(w, DATA);
      ReadChannel r = gcs.reader(id(b, "o"), Storage.BlobSourceOption.decryptionKey(KEY));
      r.seek(5);
      eq(readAll(r.limit(10)), slice(DATA, 5, 10));
      Uploads.write(put(b, "p").writer(BlobWriteOption.encryptionKey(base64(RAW_KEY))), DATA);
      b.create("q", Uploads.unseekable(Uploads.STREAMED), Bucket.BlobWriteOption.encryptionKey(KEY));
      eq(gcs.readAllBytes(id(b, "p"), Storage.BlobSourceOption.decryptionKey(KEY)), DATA);
      eq(gcs.readAllBytes(id(b, "q"), Storage.BlobSourceOption.decryptionKey(KEY)), Uploads.STREAMED);
    });

    feature("csek.compose_copy", () -> {
      Bucket b = bucket("csek-compose");
      Blob o = put(b, "o", "x", BlobTargetOption.encryptionKey(KEY));
      o.copyTo(id(b, "plain"), BlobSourceOption.decryptionKey(KEY)).getResult();
      eq(text(b.get("plain")), "x");
      Blob c = gcs.compose(ComposeRequest.newBuilder().addSource("o", "o").setTarget(blob(b, "c").build()).setTargetOptions(BlobTargetOption.encryptionKey(KEY)).build());
      eq(text(c.getContent(BlobSourceOption.decryptionKey(KEY))), "xx");
      raises(400, () -> c.getContent());
    });
  }
}
