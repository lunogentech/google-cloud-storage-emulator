import com.google.cloud.storage.*;
import com.google.cloud.storage.multipartupload.model.*;
import com.google.cloud.storage.transfermanager.*;
import com.google.storage.control.v2.StorageControlClient;
import java.util.Map;

/** google-cloud-storage (Java, HTTP and gRPC transport) against the emulator. */
class Main {
  public static void main(String[] args) {
    Harness.emit("sdk", Map.of("name", "google-cloud-storage", "version", StorageOptions.version()));
    Harness.surface(Storage.class, Blob.class, BlobInfo.class, BlobId.class, Bucket.class, BucketInfo.class, CopyWriter.class, Cors.class, Acl.class, StorageRoles.class,
        HmacKey.class, Notification.class, NotificationInfo.class, ServiceAccount.class, PostPolicyV4.class, StorageBatch.class, StorageBatchResult.class,
        StorageException.class, StorageOptions.class, HttpStorageOptions.class, StorageRetryStrategy.class, StorageClass.class, Rpo.class, HttpMethod.class,
        BlobWriteSession.class, BlobWriteSessionConfigs.class, DefaultBlobWriteSessionConfig.class, BufferToDiskThenUpload.class, ParallelCompositeUploadBlobWriteSessionConfig.class,
        MultipartUploadClient.class, MultipartUploadSettings.class, RequestBody.class, AbortMultipartUploadRequest.class, CompleteMultipartUploadRequest.class,
        CompleteMultipartUploadResponse.class, CompletedMultipartUpload.class, CompletedPart.class, CreateMultipartUploadRequest.class, CreateMultipartUploadResponse.class,
        ListMultipartUploadsRequest.class, ListMultipartUploadsResponse.class, ListPartsRequest.class, ListPartsResponse.class, MultipartUpload.class, ObjectLockMode.class,
        Part.class, UploadPartRequest.class, UploadPartResponse.class, TransferManager.class, TransferManagerConfig.class, ParallelUploadConfig.class,
        ParallelDownloadConfig.class, UploadJob.class, UploadResult.class, DownloadJob.class, DownloadResult.class,
        GrpcStorageOptions.class, BidiBlobWriteSessionConfig.class, JournalingBlobWriteSessionConfig.class, BlobAppendableUpload.class, BlobAppendableUploadConfig.class,
        FlushPolicy.class, BlobReadSession.class, RangeSpec.class, RangeSpecFunction.class, LinearExponentialRangeSpecFunction.class, MaxLengthRangeSpecFunction.class,
        ReadProjectionConfigs.class, ReadAsChannel.class, ReadAsFutureBytes.class, ReadAsFutureByteString.class, ReadAsSeekableChannel.class, StorageControlClient.class);
    Buckets.register();
    Uploads.register();
    Downloads.register();
    Blobs.register();
    Access.register();
    Others.register();
    Grpc.register();
    Harness.runAll();
    System.exit(0); // executors of the SDK's write sessions keep running
  }
}
