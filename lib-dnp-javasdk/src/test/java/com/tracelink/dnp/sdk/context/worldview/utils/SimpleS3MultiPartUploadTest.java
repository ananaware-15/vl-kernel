package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/**
 * Test class is for unmodeled and modeled data without metadata in S3 using multipart upload.
 */
public class SimpleS3MultiPartUploadTest {

    String bucketName = "bucket-name";
    String objectKey = "object-key";
    Map<String, String> metadata = new HashMap<>();
    static S3AsyncClient s3AsyncClientMock = mock(S3AsyncClient.class);
    ContextLogger contextLoggerMock = mock(ContextLogger.class);

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createMocksForS3AyncClient() {

        var createMultipartUploadResponseCompletableFuture = CompletableFuture.supplyAsync(
                () -> CreateMultipartUploadResponse.builder().uploadId("uploadId").build());
        var uploadPartResponse = UploadPartResponse.builder().eTag("dummy-etag").build();
        var mockedUploadPartResponse = CompletableFuture.supplyAsync(() -> uploadPartResponse);
        var completeMultipartUploadResponse = CompletableFuture
                .supplyAsync(() -> CompleteMultipartUploadResponse
                        .builder()
                        .eTag("dummy-etag")
                        .serverSideEncryption("serverSideEncryption")
                        .versionId("dummy-versionId")
                        .bucketKeyEnabled(false)
                        .checksumCRC32("checksumCRC32")
                        .checksumCRC32C("checksumCRC32C")
                        .checksumSHA1("checksumSHA1")
                        .checksumSHA256("checksumSHA256")
                        .expiration("expiration")
                        .requestCharged("requestCharged")
                        .ssekmsKeyId("ssekmsKeyId")
                        .build());
        var copyObjectResponse = CompletableFuture
                .supplyAsync(() -> CopyObjectResponse.builder().build());
        doReturn(createMultipartUploadResponseCompletableFuture).when(s3AsyncClientMock)
                .createMultipartUpload(Mockito.any(CreateMultipartUploadRequest.class));
        doReturn(mockedUploadPartResponse).when(s3AsyncClientMock)
                .uploadPart(Mockito.any(UploadPartRequest.class),
                        Mockito.any(AsyncRequestBody.class));
        doReturn(completeMultipartUploadResponse).when(s3AsyncClientMock)
                .completeMultipartUpload(Mockito.any(
                        CompleteMultipartUploadRequest.class));
        doReturn(copyObjectResponse).when(s3AsyncClientMock).copyObject(Mockito.any(
                CopyObjectRequest.class));
    }

    @Test
    public void insertSimpleText() throws FileNotFoundException {
        File file = new File("src/test/resources/s3/data/simple-text.txt");
        InputStream inputStream = new FileInputStream(file);

        PutObjectResponse[] out = {null};
        Throwable[] err = {null};
        SimpleS3MultiPartUpload simpleS3MultiPartUpload = new SimpleS3MultiPartUpload(bucketName,
                objectKey, metadata, s3AsyncClientMock,
                inputStream, contextLoggerMock);
        var maybe = simpleS3MultiPartUpload.execute();
        maybe.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test()
                .awaitCount(1);

        if (out[0] != null) {
            Assert.assertEquals("dummy-etag", out[0].eTag());
            Assert.assertEquals("dummy-versionId", out[0].versionId());
            return;
        }

        Assert.fail("Failed to insert simple text inputstream");
    }

    @Test
    public void insertJson() throws FileNotFoundException {
        File file = new File("src/test/resources/s3/data/small-data.json");
        InputStream inputStream = new FileInputStream(file);

        PutObjectResponse[] out = {null};
        Throwable[] err = {null};
        SimpleS3MultiPartUpload simpleS3MultiPartUpload = new SimpleS3MultiPartUpload(bucketName,
                objectKey, metadata, s3AsyncClientMock,
                inputStream, contextLoggerMock);
        var maybe = simpleS3MultiPartUpload.execute();
        maybe.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test()
                .awaitCount(1);

        if (out[0] != null) {
            Assert.assertEquals("dummy-etag", out[0].eTag());
            Assert.assertEquals("dummy-versionId", out[0].versionId());
            return;
        }

        Assert.fail("Failed to insert json inputstream");
    }

}