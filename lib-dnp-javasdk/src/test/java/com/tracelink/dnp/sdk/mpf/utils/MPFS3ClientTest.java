/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.PARTITION_BY_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionObjectId;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.CONTENT_LENGTH;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.CONTENT_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.INVALID_VERSION_ID_SPECIFIED;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.KEY_RELATIVE_NOT_FOUND;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.NO_SUCH_KEY_EXCEPTION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.VERSION_DOES_NOT_EXIST;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.VERSION_ID_NOT_FOUND_FOR_KEY_RELATIVE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doAnswer;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test class for MPFS3Client.
 * <p>
 * Create 12APR2023
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, TLAuthzTokenFactory.class, VaultKeyLoader.class, DefaultMetricRegistry.class,
        S3AsyncClient.class, JsonSchemaManager.class, VertxUtils.class, S3Presigner.class, HttpClient.class})
public class MPFS3ClientTest extends MPFTestBaseHelper {

    public static final String DATASPACE = "dataspace";
    public static final String APP_NAME = "app-name";
    public static final String OWNER_ID = "ownerId";
    public static final String COPY_SRC_KEY = "/unknownS3Path/file";

    private static MPFS3Client mpfs3Client;
    private static S3AsyncClient s3AsyncClient;
    private static S3Presigner s3Presigner;
    private static PresignedGetObjectRequest presignedGetObjectRequest;
    private static ContextLogger logger;
    private static Vertx vertx;
    private ArgumentCaptor<CopyObjectRequest> copyObjectCaptor;
    private static final String STATIC_BUCKET_NAME = "devkubvir-devtest03-dnp-static";
    private static final String TRANSFER_BUCKET_NAME = "devkubvir-devtest03-dnp-transfer";
    private int maxMessageProcessingTimeInMIns = 60;
    private ArgumentCaptor<GetObjectPresignRequest> getPresignCaptor;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFS3ClientTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        vertx = Vertx.vertx();

        s3AsyncClient = mock(S3AsyncClient.class);
        S3AsyncClientBuilder s3ClientBuilder = mock(S3AsyncClientBuilder.class);
        when(s3ClientBuilder.build()).thenReturn(s3AsyncClient);
        when(s3ClientBuilder.credentialsProvider(any(AwsCredentialsProvider.class))).thenReturn(s3ClientBuilder);
        when(s3ClientBuilder.httpClientBuilder(any())).thenReturn(s3ClientBuilder);
        when(s3ClientBuilder.overrideConfiguration(any(ClientOverrideConfiguration.class))).thenReturn(s3ClientBuilder);
        when(s3ClientBuilder.region(any(Region.class))).thenReturn(s3ClientBuilder);
        mockStatic(S3AsyncClient.class);
        when(S3AsyncClient.builder()).thenReturn(s3ClientBuilder);

        s3Presigner = mock(S3Presigner.class);
        S3Presigner.Builder preSignBuilder = mock(S3Presigner.Builder.class);
        when(preSignBuilder.credentialsProvider(any(AwsCredentialsProvider.class))).thenReturn(preSignBuilder);
        when(preSignBuilder.region(any(Region.class))).thenReturn(preSignBuilder);
        when(preSignBuilder.build()).thenReturn(s3Presigner);
        mockStatic(S3Presigner.class);
        when(S3Presigner.builder()).thenReturn(preSignBuilder);

        logger = UnitTestUtils.createUnitTestLogger(MPFS3ClientTest.class);

        presignedGetObjectRequest = mock(PresignedGetObjectRequest.class);
        URL url = new URL(MOCK_MPF_LEGACY_PRESIGNED_URL);
        when(presignedGetObjectRequest.url()).thenReturn(url);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFS3ClientTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        reset(s3AsyncClient);
        reset(s3Presigner);
        init();

        copyObjectCaptor = ArgumentCaptor.forClass(CopyObjectRequest.class);
        getPresignCaptor = ArgumentCaptor.forClass(GetObjectPresignRequest.class);

        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        moduleContext.getConfigMap().put("bypassHealthCheckPause", false);

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        VertxUtils vertxUtils = mock(VertxUtils.class);
        mockStatic(VertxUtils.class);
        when(VertxUtils.getInstance()).thenReturn(vertxUtils);
        when(VertxUtils.getInstance().getVertx()).thenReturn(java.util.Optional.ofNullable(vertx));

        mpfs3Client = spy(new MPFS3Client(logger, moduleContext, maxMessageProcessingTimeInMIns));

        when(s3AsyncClient.getObjectAttributes(any(GetObjectAttributesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetObjectAttributesResponse.builder().objectSize(101L).build()));
        when(s3AsyncClient.copyObject(copyObjectCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(CopyObjectResponse.builder().build()));
    }

    @Test
    public void testReadV2MessageFromS3Success() {
        reset(s3AsyncClient);
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(new ResponseInputStream<>(GetObjectResponse.builder().build(),
                        AbortableInputStream.createEmpty())));
        mpfs3Client.readV2MessageFromS3(MPF_S3_URI, "s3VersionId", logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(s3AsyncClient, times(1)).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3ErrorEmptyKey() {
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(new ResponseInputStream<>(GetObjectResponse.builder().build(),
                        AbortableInputStream.createEmpty())));
        mpfs3Client.readV2MessageFromS3("", "s3VersionId", logger)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertErrorMessage("fullS3Key cannot be empty");
        verify(s3AsyncClient, never()).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3ErrorS3NotFound() {
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.failedFuture(NoSuchKeyException.builder().build()));
        mpfs3Client.readV2MessageFromS3(MPF_S3_URI, "s3VersionId", logger)
                .test()
                .awaitCount(1)
                .assertError(NotFoundException.class)
                .assertErrorMessage(String.format(KEY_RELATIVE_NOT_FOUND, MPF_S3_URI));
        verify(s3AsyncClient, times(1)).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3SuccessNoVersion() {
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(new ResponseInputStream<>(GetObjectResponse.builder().build(),
                        AbortableInputStream.createEmpty())));
        mpfs3Client.readV2MessageFromS3(MPF_S3_URI, null, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(s3AsyncClient, times(1)).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3TransferSuccess() {
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(createMockGetObjectResponse("", "1")));
        mpfs3Client.readV2MessageFromS3Transfer(MPF_S3_TRANSFER_URI, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(s3AsyncClient, times(1)).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3TransferErrorEmptyKey() {
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(new ResponseInputStream<>(GetObjectResponse.builder().build(),
                        AbortableInputStream.createEmpty())));
        mpfs3Client.readV2MessageFromS3Transfer("", logger)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertErrorMessage("fullS3Key cannot be empty");
        verify(s3AsyncClient, never()).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3TransferErrorS3() {
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.failedFuture(S3Exception.builder().message("S3 Exception").build()));
        mpfs3Client.readV2MessageFromS3Transfer(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class)
                .assertErrorMessage("S3 Exception");
        verify(s3AsyncClient, times(1)).getObject(any(GetObjectRequest.class),
                any(AsyncResponseTransformer.class));
    }

    @Test
    public void testCopyPresignedUrlSuccess() {

        String sourcePresignedUrl = "s3_url";
        String destinationFullKey = "destination_key";
        String ownerId = "owner_id";
        long contentLength = 150L;

        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<success>pre-signed url content</success>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<InputStream>(200,
                new ByteArrayInputStream(body.getBytes()))
                .withHeaders(Map.of(CONTENT_TYPE, List.of("application/xml"),
                        CONTENT_LENGTH, List.of(String.valueOf(contentLength))));
        when(mpfs3Client.readPresignedUrl(anyString())).thenReturn(Single.just(response));
        when(s3AsyncClient.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(CreateMultipartUploadResponse.builder().build()));
        when(s3AsyncClient.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(CompleteMultipartUploadResponse.builder().build()));
        when(s3AsyncClient.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(UploadPartResponse.builder().build()));

        mpfs3Client.copyPresignedUrl(sourcePresignedUrl, destinationFullKey, ownerId)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(contentLength);
    }

    @Test
    public void testCopyPresignedUrlRequestExpired() {

        String sourcePresignedUrl = "expired_s3_url";
        String destinationFullKey = "destination_key";
        String ownerId = "owner_id";

        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>AccessDenied</Code><Message>Request has expired</Message><X-Amz-Expires>60"
                + "</X-Amz-Expires><Expires>2024-08-29T20:57:15Z</Expires><ServerTime>2024-08-29T20:57:25Z</ServerTime>"
                + "<RequestId>7PFBZQSX58YGF1CX</RequestId><HostId>qrx7sQSIfJWu6zBNJuhptFcd6Zla2uq+11o0xATaYOTeAhXbnfc8a"
                + "roGyC4KdCRpVCyKKn0xRXo=</HostId></Error>";

        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(403, new ByteArrayInputStream(body.getBytes()));
        when(mpfs3Client.readPresignedUrl(anyString())).thenReturn(Single.just(response));

        mpfs3Client.copyPresignedUrl(sourcePresignedUrl, destinationFullKey, ownerId)
                .test()
                .assertError(BadRequestException.class)
                .assertError(err -> err.getMessage().contains(body));
    }

    @Test
    public void testCopyPresignedUrlRateLimit() {

        String sourcePresignedUrl = "s3_url";
        String destinationFullKey = "destination_key";
        String ownerId = "owner_id";

        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>SlowDown</Code></Error>";

        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(503, new ByteArrayInputStream(body.getBytes()));
        when(mpfs3Client.readPresignedUrl(anyString())).thenReturn(Single.just(response));

        mpfs3Client.copyPresignedUrl(sourcePresignedUrl, destinationFullKey, ownerId)
                .test()
                .assertError(MPFErrorHandlingUtil::isS3ThrottlingException);
    }

    @Test
    public void testCopyPresignedUrlServerError() {
        String sourcePresignedUrl = "s3_url";
        String destinationFullKey = "destination_key";
        String ownerId = "owner_id";

        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>InternalServerError</Code><Message>Try again.</Message></Error>";

        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(500, new ByteArrayInputStream(body.getBytes()));
        when(mpfs3Client.readPresignedUrl(anyString())).thenReturn(Single.just(response));

        mpfs3Client.copyPresignedUrl(sourcePresignedUrl, destinationFullKey, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertError(err -> err.getMessage().contains(body));
    }

    @Test
    public void testCopyObjectFromUriSuccess() {
        when(s3AsyncClient.copyObject(any(CopyObjectRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(CopyObjectResponse.builder().build()));

        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, COPY_SRC_KEY, S3TypeEnum.STATIC, MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
    }

    @Test
    public void testCopyObjectFromUriS3Exception() {
        reset(s3AsyncClient);
        CompletableFuture<CopyObjectResponse> future = CompletableFuture.failedFuture(S3Exception.builder().message("Connection Timeout").build());
        when(s3AsyncClient.copyObject(any(CopyObjectRequest.class)))
                .thenReturn(future);

        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, COPY_SRC_KEY, S3TypeEnum.STATIC, MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(S3Exception.class, "Connection Timeout");
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
    }

    @Test
    public void testCopyObjectFromUriNoSuchKeyException() {
        NoSuchKeyException exception = NoSuchKeyException.builder().message(NO_SUCH_KEY_EXCEPTION).build();
        when(s3AsyncClient.copyObject(any(CopyObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(exception));

        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, COPY_SRC_KEY, S3TypeEnum.STATIC, MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(NotFoundException.class, String.format(KEY_RELATIVE_NOT_FOUND, COPY_SRC_KEY));
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
    }

    @Test
    public void testCopyObjectFromUriNoSuchKeyExceptionMsgOnly() {
        AwsServiceException exception = S3Exception.builder().message(NO_SUCH_KEY_EXCEPTION).build();
        when(s3AsyncClient.copyObject(any(CopyObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(exception));

        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, COPY_SRC_KEY, S3TypeEnum.STATIC, MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(NotFoundException.class, String.format(KEY_RELATIVE_NOT_FOUND, COPY_SRC_KEY));
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
    }

    @Test
    public void testCopyObjectFromUriVersionNotFound() {
        AwsServiceException exception = S3Exception.builder().message(VERSION_DOES_NOT_EXIST).build();
        when(s3AsyncClient.copyObject(any(CopyObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(exception));

        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, COPY_SRC_KEY, S3TypeEnum.STATIC, MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(NotFoundException.class, String.format(VERSION_ID_NOT_FOUND_FOR_KEY_RELATIVE, null, COPY_SRC_KEY));
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
    }

    @Test
    public void testCopyObjectFromUriInvalidVersion() {
        AwsServiceException exception = S3Exception.builder().message(INVALID_VERSION_ID_SPECIFIED).build();
        when(s3AsyncClient.copyObject(any(CopyObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(exception));

        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, COPY_SRC_KEY, S3TypeEnum.STATIC, MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(NotFoundException.class, String.format(VERSION_ID_NOT_FOUND_FOR_KEY_RELATIVE, null, COPY_SRC_KEY));
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
    }

    @Test
    public void testGeneratePresignedUrlSuccess() {
        when(s3Presigner.presignGetObject(any(GetObjectPresignRequest.class))).thenReturn(presignedGetObjectRequest);

        mpfs3Client.generatePresignedUrl(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(s3Presigner, times(1)).presignGetObject(getPresignCaptor.capture());
        assertEquals(Duration.of(maxMessageProcessingTimeInMIns, ChronoUnit.MINUTES), getPresignCaptor.getValue().signatureDuration());
    }

    @Test
    public void testGeneratePresignedUrlNoExpiryProvided() {
        when(s3Presigner.presignGetObject(any(GetObjectPresignRequest.class))).thenReturn(presignedGetObjectRequest);

        mpfs3Client = spy(new MPFS3Client(logger, moduleContext, null));

        mpfs3Client.generatePresignedUrl(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(s3Presigner, times(1)).presignGetObject(getPresignCaptor.capture());
        assertEquals(Duration.of(1, ChronoUnit.MINUTES), getPresignCaptor.getValue().signatureDuration());
    }

    @Test
    public void testGeneratePresignedUrlError() {
        when(s3Presigner.presignGetObject(any(GetObjectPresignRequest.class)))
                .thenThrow(new RuntimeException("Error creating pre-signed URL"));

        mpfs3Client.generatePresignedUrl(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);

        verify(s3Presigner, times(1)).presignGetObject(any(GetObjectPresignRequest.class));
    }

    @Test
    public void testGeneratePresignedUrlTransferSuccess() {
        when(s3Presigner.presignGetObject(any(GetObjectPresignRequest.class))).thenReturn(presignedGetObjectRequest);

        mpfs3Client.generatePresignedUrlTransfer(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(s3Presigner, times(1)).presignGetObject(getPresignCaptor.capture());
        assertEquals(Duration.of(1, ChronoUnit.MINUTES), getPresignCaptor.getValue().signatureDuration());
    }

    @Test
    public void testGeneratePresignedUrlTransferError() {
        when(s3Presigner.presignGetObject(any(GetObjectPresignRequest.class)))
                .thenThrow(new RuntimeException("Error creating pre-signed URL"));

        mpfs3Client.generatePresignedUrlTransfer(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);

        verify(s3Presigner, times(1)).presignGetObject(any(GetObjectPresignRequest.class));
    }

    @Test
    public void testDoesObjectExistInTransferSuccess() {
        when(s3AsyncClient.getObjectAttributes(any(GetObjectAttributesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetObjectAttributesResponse.builder().build()));

        mpfs3Client.doesObjectExistInTransfer(MPF_S3_URI, logger)
                .test()
                .assertValue(val -> val)
                .awaitCount(1)
                .assertNoErrors();

        verify(s3AsyncClient, times(1)).getObjectAttributes(any(GetObjectAttributesRequest.class));
    }

    @Test
    public void testDoesObjectExistInTransferNotFound() {
        when(s3AsyncClient.getObjectAttributes(any(GetObjectAttributesRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(NoSuchKeyException.builder().build()));

        mpfs3Client.doesObjectExistInTransfer(MPF_S3_URI, logger)
                .test()
                .awaitCount(1)
                .assertValue(val -> !val)
                .assertNoErrors();

        verify(s3AsyncClient, times(1)).getObjectAttributes(any(GetObjectAttributesRequest.class));
    }

    @Test
    public void testCopyObjectFromUriAndGetContentLength() {
        String srcKey = "static/key/in/s3/file";
        String destKey = "transfer/key/in/s3/file";
        mpfs3Client.copyObjectFromUriAndGetContentLength(S3TypeEnum.STATIC, srcKey, S3TypeEnum.TRANSFER, destKey)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 101L == val);
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
        verify(s3AsyncClient, times(1)).getObjectAttributes(any(GetObjectAttributesRequest.class));
        assertEquals(srcKey, copyObjectCaptor.getValue().sourceKey());
        assertEquals(destKey, copyObjectCaptor.getValue().destinationKey());
        assertEquals(STATIC_BUCKET_NAME, copyObjectCaptor.getValue().sourceBucket());
        assertEquals(TRANSFER_BUCKET_NAME, copyObjectCaptor.getValue().destinationBucket());
    }

    @Test
    public void testGetTransactionWorkflowObject() {
        String transactionObjectId = getTransactionObjectId();
        ArgumentCaptor<GetObjectRequest> getObjectCaptor = ArgumentCaptor.forClass(GetObjectRequest.class);
        when(s3AsyncClient.getObject(getObjectCaptor.capture(), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(GetObjectResponse.builder().build()));

        mpfs3Client.getTransactionWorkflowObject(transactionObjectId, DATASPACE, APP_NAME, OWNER_ID)
                .test()
                .assertNoErrors();

        verify(s3AsyncClient).getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));

        String expectedKey = String.join("/", S3TypeEnum.STATIC.toString().toLowerCase(), DATASPACE,
                APP_NAME, PARTITION_BY_OWNER_ID + OWNER_ID, transactionObjectId);
        GetObjectRequest request = getObjectCaptor.getValue();
        assertEquals(STATIC_BUCKET_NAME, request.bucket());
        assertEquals(expectedKey, request.key());
    }

    @Test
    public void testGetTransactionWorkflowObjectError() {
        String transactionObjectId = getTransactionObjectId();
        when(s3AsyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.failedFuture(S3Exception.builder().build()));

        mpfs3Client.getTransactionWorkflowObject(transactionObjectId, DATASPACE, APP_NAME, OWNER_ID)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof S3Exception);

        verify(s3AsyncClient).getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
    }

    @Test
    public void testHttpClientReuse() throws ExecutionException, InterruptedException, TimeoutException {
        int repetitions = 5;
        String mockSourcePresignedUrl = "https://www.tracelink.com";
        List<HttpClient> capturedClients = Collections.synchronizedList(new ArrayList<>());

        doAnswer(invocation -> {
            HttpClient realClient = (HttpClient) invocation.callRealMethod();
            capturedClients.add(realClient);
            return realClient;
        }).when(mpfs3Client).getHttpClient();

        ExecutorService executor = Executors.newFixedThreadPool(8);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < repetitions; i++) {
            futures.add(executor.submit(() -> {
                mpfs3Client.readPresignedUrl(mockSourcePresignedUrl)
                        .test()
                        .assertNoErrors();
            }));
        }

        for (Future<?> f : futures) {
            f.get(5, TimeUnit.SECONDS);
        }

        executor.shutdown();

        verify(mpfs3Client, times(repetitions)).getHttpClient();

        HttpClient first = capturedClients.get(0);
        for (HttpClient client : capturedClients) {
            assertSame("Expected the same HttpClient reused on every call", first, client);
        }
    }

    @Test
    public void testGetObjectTagsSuccess() {
        ArgumentCaptor<GetObjectTaggingRequest> captor = ArgumentCaptor.forClass(GetObjectTaggingRequest.class);
        String outgoingMessageS3Key = "fullS3Key";
        String tagFileS3Key = "tagObjectS3Key";
        GetObjectTaggingResponse response = GetObjectTaggingResponse.builder().tagSet(List.of(Tag.builder()
                .key(MPFS3TagFile.MPF_MESSAGE_SENT_TAG).value(outgoingMessageS3Key).build())).build();
        when(s3AsyncClient.getObjectTagging(any(GetObjectTaggingRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(response));

        mpfs3Client.getObjectTags(tagFileS3Key, S3TypeEnum.DYNAMIC)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.tagSet().size() == 1)
                .assertValue(val -> MPFS3TagFile.MPF_MESSAGE_SENT_TAG.equals(val.tagSet().get(0).key()))
                .assertValue(val -> outgoingMessageS3Key.equals(val.tagSet().get(0).value()));

        verify(s3AsyncClient).getObjectTagging(captor.capture());
        GetObjectTaggingRequest request = captor.getValue();
        assertEquals(tagFileS3Key, request.key());
        assertEquals("devkubvir-devtest03-dnp-dynamic", request.bucket());
    }

    @Test
    public void testGetObjectTagsError() {
        ArgumentCaptor<GetObjectTaggingRequest> captor = ArgumentCaptor.forClass(GetObjectTaggingRequest.class);
        String tagFileS3Key = "tagObjectS3Key";
        when(s3AsyncClient.getObjectTagging(any(GetObjectTaggingRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(S3Exception.builder().build()));

        mpfs3Client.getObjectTags(tagFileS3Key, S3TypeEnum.STATIC)
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(s3AsyncClient).getObjectTagging(captor.capture());
        GetObjectTaggingRequest request = captor.getValue();
        assertEquals(tagFileS3Key, request.key());
        assertEquals("devkubvir-devtest03-dnp-static", request.bucket());
    }

    @Test
    public void testPutObjectTagsSuccess() {
        ArgumentCaptor<PutObjectTaggingRequest> captor = ArgumentCaptor.forClass(PutObjectTaggingRequest.class);
        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3AsyncClient.putObjectTagging(any(PutObjectTaggingRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(response));

        String outgoingMessageS3Key = "fullS3Key";
        String tagFileS3Key = "tagObjectS3Key";
        String tag1Key = "tag1Key";
        String tag1Value = "tag1Value";
        List<Tag> tags = new ArrayList<>();
        tags.add(Tag.builder().key(MPFS3TagFile.MPF_MESSAGE_SENT_TAG).value(outgoingMessageS3Key).build());
        tags.add(Tag.builder().key(tag1Key).value(tag1Value).build());
        Tagging tagging = Tagging.builder().tagSet(tags).build();
        mpfs3Client.putObjectTags(tagFileS3Key, S3TypeEnum.STATIC, tagging)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(Objects::nonNull);

        verify(s3AsyncClient).putObjectTagging(captor.capture());
        PutObjectTaggingRequest request = captor.getValue();
        assertEquals(tagging, request.tagging());
        assertEquals("devkubvir-devtest03-dnp-static", request.bucket());
        assertEquals(tagFileS3Key, request.key());
    }

    @Test
    public void testPutObjectTagsError() {
        ArgumentCaptor<PutObjectTaggingRequest> captor = ArgumentCaptor.forClass(PutObjectTaggingRequest.class);
        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(s3AsyncClient.putObjectTagging(any(PutObjectTaggingRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(S3Exception.builder().build()));

        String outgoingMessageS3Key = "fullS3Key";
        String tagFileS3Key = "tagObjectS3Key";
        String tag1Key = "tag1Key";
        String tag1Value = "tag1Value";
        List<Tag> tags = new ArrayList<>();
        tags.add(Tag.builder().key(MPFS3TagFile.MPF_MESSAGE_SENT_TAG).value(outgoingMessageS3Key).build());
        tags.add(Tag.builder().key(tag1Key).value(tag1Value).build());
        Tagging tagging = Tagging.builder().tagSet(tags).build();
        mpfs3Client.putObjectTags(tagFileS3Key, S3TypeEnum.STATIC, tagging)
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(s3AsyncClient).putObjectTagging(captor.capture());
        PutObjectTaggingRequest request = captor.getValue();
        assertEquals(tagging, request.tagging());
        assertEquals("devkubvir-devtest03-dnp-static", request.bucket());
        assertEquals(tagFileS3Key, request.key());
    }

    private static final String MOCK_MPF_LEGACY_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-static.s3.amazonaws.com/"
            + "static/default/mpf-system/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
            + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
            + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
            + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
            + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
            + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
            + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";
    public static final String MPF_S3_URI = "/static/default/mpf-system/date=20230627/ownerId=00000000-0000-0000-0000-"
            + "000000000000/mpf-test_lot-number-messageService-PROCESS-0f9fc6a9-1102-11ee-b8a0-05087ec38c06/"
            + "data|myPresignedUrl";
    public static final String MPF_S3_TRANSFER_URI = "/transfer/default/mpf-system/date=20230627/ownerId=00000000-0000-0000-0000-"
            + "000000000000/mpf-test_lot-number-messageService-PROCESS-0f9fc6a9-1102-11ee-b8a0-05087ec38c06/"
            + "data|myPresignedUrl";
}

