import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.OutOfRangeException;
import com.google.api.gax.rpc.StatusCode.Code;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobAppendableUploadConfig;
import com.google.cloud.storage.BlobAppendableUploadConfig.CloseAction;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobReadSession;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo.CustomPlacementConfig;
import com.google.cloud.storage.FlushPolicy;
import com.google.cloud.storage.RangeSpec;
import com.google.cloud.storage.ReadProjectionConfigs;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.StorageClass;
import com.google.iam.v1.Binding;
import com.google.storage.control.v2.BucketName;
import com.google.storage.control.v2.CreateFolderRequest;
import com.google.storage.control.v2.DeleteManagedFolderRequest;
import com.google.storage.control.v2.Folder;
import com.google.storage.control.v2.FolderName;
import com.google.storage.control.v2.GetFolderRequest;
import com.google.storage.control.v2.ListFoldersRequest;
import com.google.storage.control.v2.ManagedFolder;
import com.google.storage.control.v2.ManagedFolderName;
import com.google.storage.control.v2.StorageControlClient;
import com.google.storage.control.v2.StorageControlSettings;
import com.google.storage.control.v2.StorageLayoutName;
import io.grpc.ManagedChannelBuilder;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.StreamSupport;

/** Appendable uploads, read sessions and the storage control client, which only exist for gRPC. */
class Grpc extends Support {
  interface Controlled {
    void run(StorageControlClient c) throws Throwable;
  }

  static StorageControlClient control() throws Exception {
    var channel = StorageControlSettings.defaultGrpcTransportProviderBuilder().setChannelConfigurator(ManagedChannelBuilder::usePlaintext).build();
    return StorageControlClient.create(StorageControlSettings.newBuilder().setEndpoint(URI.create(HOST).getAuthority()).setCredentialsProvider(NoCredentialsProvider.create())
        .setTransportChannelProvider(channel).build());
  }

  private static void controlled(String id, Controlled body) {
    grpcOnly(id, () -> {
      try (var c = control()) {
        body.run(c);
      }
    });
  }

  /** Expects an error of the control client, which does not translate codes. */
  private static void fails(Code code, Body body) throws Throwable {
    try {
      body.run();
    } catch (ApiException e) {
      eq(e.getStatusCode().getCode(), code);
      return;
    }
    throw new AssertionError("expected " + code + ", but the call succeeded");
  }

  static BucketName parent(Bucket b) {
    return BucketName.of("_", b.getName());
  }

  /** The kind of bucket appendable objects need. */
  private static Bucket zonal(String name) {
    return bucket(hnsInfo(name).setLocation("US-CENTRAL1").setStorageClass(StorageClass.valueOf("RAPID"))
        .setCustomPlacementConfig(CustomPlacementConfig.newBuilder().setDataLocations(List.of("US-CENTRAL1-A")).build()));
  }

  /** Appends to a new object or, if info has a generation, to an unfinalized one. */
  private static BlobInfo append(BlobInfo info, BlobAppendableUploadConfig config, byte[] data, BlobWriteOption... options) throws Exception {
    var upload = gcs.blobAppendableUpload(info, config, options);
    try (var w = upload.open()) {
      for (var buf = ByteBuffer.wrap(data); buf.hasRemaining(); ) w.write(buf);
    }
    return upload.getResult().get(20, TimeUnit.SECONDS);
  }

  static void register() {
    folders();
    appendable();
    ranges();
  }

  private static void folders() {
    controlled("folder.crud", c -> {
      Bucket b = hns("folders");
      Folder f = c.createFolder(CreateFolderRequest.newBuilder().setParent(parent(b).toString()).setFolderId("a/b/").setRecursive(true).build());
      var name = FolderName.of("_", b.getName(), "a/b/");
      eq(tuple(f.getName(), f.getMetageneration(), f.hasCreateTime()), tuple(name.toString(), 1L, true));
      eq(c.getFolder(name).getName(), f.getName());
      fails(Code.ALREADY_EXISTS, () -> c.createFolder(parent(b), Folder.getDefaultInstance(), "a/b/"));
      fails(Code.FAILED_PRECONDITION, () -> c.getFolder(GetFolderRequest.newBuilder().setName(f.getName()).setIfMetagenerationMatch(9).build()));
      var pages = c.listFolders(ListFoldersRequest.newBuilder().setParent(parent(b).toString()).setPageSize(1).build()).iteratePages();
      eq(StreamSupport.stream(pages.spliterator(), false).map(p -> StreamSupport.stream(p.getValues().spliterator(), false).map(x -> FolderName.parse(x.getName()).getFolder()).toList()).toList(),
          List.of(List.of("a/"), List.of("a/b/")));
      var top = FolderName.of("_", b.getName(), "a/");
      fails(Code.FAILED_PRECONDITION, () -> c.deleteFolder(top));
      c.deleteFolder(name);
      fails(Code.NOT_FOUND, () -> c.getFolder(name));
      c.createFolder(parent(b), Folder.getDefaultInstance(), "a/c/");
      c.deleteFolderRecursiveAsync(top).get(20, TimeUnit.SECONDS);
      eq(c.listFolders(parent(b)).iterateAll().iterator().hasNext(), false);
    });

    controlled("folder.rename", c -> {
      Bucket b = filled(hns("folder-rename"), "old/x", "old/sub/y");
      var op = c.renameFolderAsync(FolderName.of("_", b.getName(), "old/"), "new/");
      eq(op.get(20, TimeUnit.SECONDS).getName(), FolderName.of("_", b.getName(), "new/").toString());
      eq(tuple(op.getMetadata().get().getSourceFolderId(), op.getMetadata().get().getDestinationFolderId()), tuple("old/", "new/"));
      eq(names(b.list()), List.of("new/sub/y", "new/x"));
    });

    controlled("managed_folder.crud", c -> {
      Bucket b = bucket(info("managed").setIamConfiguration(UNIFORM));
      var name = ManagedFolderName.of("_", b.getName(), "m/");
      eq(c.createManagedFolder(parent(b), ManagedFolder.getDefaultInstance(), "m/").getName(), name.toString());
      eq(c.getManagedFolder(name).getMetageneration(), 1L);
      eq(StreamSupport.stream(c.listManagedFolders(parent(b)).iterateAll().spliterator(), false).map(ManagedFolder::getName).toList(), List.of(name.toString()));
      var viewer = Binding.newBuilder().setRole("roles/storage.objectViewer").addMembers("allUsers").build();
      c.setIamPolicy(name, c.getIamPolicy(name).toBuilder().addBindings(viewer).build());
      eq(c.getIamPolicy(name).getBindingsList(), List.of(viewer));
      eq(c.testIamPermissions(name, List.of("storage.managedFolders.get")).getPermissionsList(), List.of("storage.managedFolders.get"));
      put(b, "m/o");
      fails(Code.FAILED_PRECONDITION, () -> c.deleteManagedFolder(name));
      c.deleteManagedFolder(DeleteManagedFolderRequest.newBuilder().setName(name.toString()).setAllowNonEmpty(true).build());
      fails(Code.NOT_FOUND, () -> c.getManagedFolder(name));
    });

    controlled("folder.storage_layout", c -> {
      var name = StorageLayoutName.of("_", hns("layout").getName());
      var l = c.getStorageLayout(name);
      eq(tuple(l.getName(), l.getLocation(), l.getLocationType(), l.getHierarchicalNamespace().getEnabled()), tuple(name.toString(), "US", "multi-region", true));
    });
  }

  private static void appendable() {
    var config = BlobAppendableUploadConfig.of();
    var finalizing = config.withCloseAction(CloseAction.FINALIZE_WHEN_CLOSING);

    grpcOnly("append.upload", "BlobInfo has no finalize time; asserted is that only an unfinalized object can be opened again", () -> {
      Bucket b = zonal("append");
      BlobInfo log = blob(b, "log").setContentType("a/b").build();
      var upload = gcs.blobAppendableUpload(log, config, BlobWriteOption.doesNotExist());
      byte[] head = slice(DATA, 0, MB), tail = slice(DATA, MB, DATA.length);
      try (var w = upload.open()) {
        for (var buf = ByteBuffer.wrap(head); buf.hasRemaining(); ) w.write(buf);
        w.flush();
        eq(b.get("log").getSize(), (long) MB);
        eq(b.get("log").getContent(), head);
        for (var buf = ByteBuffer.wrap(tail); buf.hasRemaining(); ) w.write(buf);
        w.finalizeAndClose(base64(crc32c(DATA)));
      }
      BlobInfo done = upload.getResult().get(20, TimeUnit.SECONDS);
      eq(tuple(done.getSize(), done.getCrc32c(), done.getMd5(), done.getContentType()), tuple((long) DATA.length, base64(crc32c(DATA)), null, "a/b"));
      eq(b.get("log").getContent(), DATA);
      raises(412, () -> append(done, config, bytes("x")));

      var min = FlushPolicy.minFlushSize(4 * KB).withMinFlushSize(256 * KB).withMaxPendingBytes(MB);
      var max = FlushPolicy.maxFlushSize(4 * KB).withMaxFlushSize(256 * KB);
      eq(tuple(min.getMinFlushSize(), min.getMaxPendingBytes(), max.getMaxFlushSize()), tuple(256 * KB, (long) MB, 256 * KB));
      for (var policy : List.of(min, max)) {
        var c = finalizing.withFlushPolicy(policy);
        eq(tuple(c.getFlushPolicy(), c.getCloseAction()), tuple(policy, CloseAction.FINALIZE_WHEN_CLOSING));
        BlobInfo o = append(blob(b, "policy").build(), c, DATA);
        eq(gcs.readAllBytes(o.getBlobId()), DATA);
        raises(412, () -> append(o, config, bytes("x")));
      }
      raises(400, () -> append(blob(bucket("append-not"), "o").build(), config, bytes("x"))); // only zonal buckets have such objects
      raises(400, () -> {
        try (var w = gcs.blobAppendableUpload(blob(b, "bad").build(), config).open()) {
          w.write(ByteBuffer.wrap(DATA, 0, 5));
          w.finalizeAndClose("AAAAAA==");
        }
      });
    });

    grpcOnly("append.takeover", () -> {
      Bucket b = zonal("takeover");
      var upload = gcs.blobAppendableUpload(blob(b, "log").build(), finalizing);
      try (var w = upload.open()) {
        w.write(ByteBuffer.wrap(bytes("one")));
        w.closeWithoutFinalizing(); // overrides the close action
      }
      BlobInfo one = upload.getResult().get(20, TimeUnit.SECONDS);
      eq(append(one, config, new byte[0]).getSize(), 3L);
      BlobInfo two = append(one, finalizing, bytes("two"));
      eq(tuple(two.getGeneration(), two.getSize(), text(b.get("log"))), tuple(one.getGeneration(), 6L, "onetwo"));
      raises(412, () -> append(one, config, bytes("x")));
    });
  }

  private static void ranges() {
    grpcOnly("read.multi_range", "RangeSpec has no range from the end, it starts at an offset", () -> {
      Blob o = bucket("ranges").create("o", DATA);
      try (BlobReadSession s = gcs.blobReadSession(o.getBlobId(), BlobSourceOption.generationMatch()).get(20, TimeUnit.SECONDS)) {
        eq(tuple(s.getBlobInfo().getSize(), s.getBlobInfo().getGeneration()), tuple((long) DATA.length, o.getGeneration()));
        var head = ReadProjectionConfigs.asFutureBytes().withRangeSpec(RangeSpec.of(0, MB + 5));
        var middle = ReadProjectionConfigs.asFutureByteString().withRangeSpec(RangeSpec.beginAt(7).withMaxLength(3));
        var tail = ReadProjectionConfigs.asChannel().withRangeSpec(RangeSpec.beginAt(DATA.length - 4));
        eq(tuple(head.getRange().maxLength().getAsLong(), middle.getRange(), tail.getRange().begin()), tuple(MB + 5L, RangeSpec.of(7, 3), DATA.length - 4L));
        var first = s.readAs(head);
        var second = s.readAs(middle);
        try (var third = s.readAs(tail); var bytes = second.get(20, TimeUnit.SECONDS)) {
          eq(Channels.newInputStream(third).readAllBytes(), slice(DATA, DATA.length - 4, DATA.length));
          eq(bytes.byteString().toByteArray(), slice(DATA, 7, 10));
        }
        eq(first.get(20, TimeUnit.SECONDS), slice(DATA, 0, MB + 5));
        var beyond = ReadProjectionConfigs.asFutureBytes().withRangeSpec(RangeSpec.beginAt(DATA.length + 1));
        check(raises(400, () -> s.readAs(beyond).get(20, TimeUnit.SECONDS)).getCause() instanceof OutOfRangeException, "OUT_OF_RANGE");
        eq(s.readAs(ReadProjectionConfigs.asFutureBytes().withRangeSpec(RangeSpec.all())).get(20, TimeUnit.SECONDS), DATA);
      }
      raises(404, () -> gcs.blobReadSession(Blobs.id(bucket("ranges-missing"), "o")).get(20, TimeUnit.SECONDS));
    });
  }
}
