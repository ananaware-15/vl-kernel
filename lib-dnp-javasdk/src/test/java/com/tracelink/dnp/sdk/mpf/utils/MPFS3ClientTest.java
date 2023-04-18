/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import io.vertx.core.json.JsonObject;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_APPLICATION_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_BUILD_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_DEPLOYMENT_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_INITIAL_OUTBOUND_DATASPACE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_INITIAL_OWNER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_MODULE_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_PROVIDER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_S3_BUCKET;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_SEED_FILE_PATH;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;

/**
 * Test class for MPFS3Client.
 * <p>
 * Create 12APR2023
 *
 * @author Alex STucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({TLAuthzTokenFactory.class, VaultKeyLoader.class, DefaultMetricRegistry.class})
public class MPFS3ClientTest extends MPFTestBaseHelper {


    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Client mpfs3Client;
    private static S3AsyncClient s3AsyncClient;
    private static S3Presigner s3Presigner;
    private static S3Client s3Client;
    private ArgumentCaptor<GetObjectRequest> getObjectRequestCaptor;
    private ArgumentCaptor<GetObjectPresignRequest> presignGetObjectCaptor;
    private ArgumentCaptor<CopyObjectRequest> copyObjectCaptor;
    private static final String STATIC_BUCKET_NAME = "devkubvir-devtest03-dnp-static";
    private static final String TRANSFER_BUCKET_NAME = "devkubvir-devtest03-dnp-transfer";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFS3ClientTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFS3ClientTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.init();
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).build();
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        getObjectRequestCaptor = ArgumentCaptor.forClass(GetObjectRequest.class);
        presignGetObjectCaptor = ArgumentCaptor.forClass(GetObjectPresignRequest.class);
        copyObjectCaptor = ArgumentCaptor.forClass(CopyObjectRequest.class);

        MetricTestUtils.setupRegistry();

        s3AsyncClient = mock(S3AsyncClient.class);
        mpfs3Client = new MPFS3Client(contextLogger, moduleContext);

        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();
        when(s3AsyncClient.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(putObjectResponse));
        when(s3AsyncClient.getObject(getObjectRequestCaptor.capture(), any(AsyncResponseTransformer.class)))
                .thenReturn(CompletableFuture.completedFuture(GetObjectResponse.builder().build()));
        when(s3AsyncClient.getObjectAttributes(any(GetObjectAttributesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(GetObjectAttributesResponse.builder().objectSize(101L).build()));
        when(s3AsyncClient.copyObject(copyObjectCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(CopyObjectResponse.builder().build()));

        s3Presigner = mock(S3Presigner.class);
        when(s3Presigner.presignGetObject(presignGetObjectCaptor.capture()))
                .thenReturn(PresignedGetObjectRequest.builder()
                        .expiration(Instant.now())
                        .isBrowserExecutable(true)
                        .signedHeaders(Collections.singletonMap("key", Collections.EMPTY_LIST))
                        .httpRequest(SdkHttpRequest.builder()
                                .method(SdkHttpMethod.GET)
                                .host("tracelink.com")
                                .protocol("https")
                                .build())
                        .build());

        s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(putObjectResponse);

        Whitebox.setInternalState(mpfs3Client, "s3AsyncClient", s3AsyncClient);
        Whitebox.setInternalState(mpfs3Client, "s3Presigner", s3Presigner);
    }

    @Test
    public void testPutObjectAsBytes() {
        mpfs3Client.putObjectAsBytes("key/in/s3/file", "{}".getBytes(), S3TypeEnum.STATIC)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    public void testReadV2MessageFromS3() {
        String key = "key/in/s3/file";
        mpfs3Client.readV2MessageFromS3(key, null)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
        assertEquals(key, getObjectRequestCaptor.getValue().key());
        assertNull(getObjectRequestCaptor.getValue().versionId());
        assertEquals(STATIC_BUCKET_NAME, getObjectRequestCaptor.getValue().bucket());
    }

    @Test
    public void testReadV2MessageFromS3WithVersion() {
        String key = "key/in/s3/file";
        String versionId = "version1";
        mpfs3Client.readV2MessageFromS3(key, versionId)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
        assertEquals(key, getObjectRequestCaptor.getValue().key());
        assertEquals(versionId, getObjectRequestCaptor.getValue().versionId());
        assertEquals(STATIC_BUCKET_NAME, getObjectRequestCaptor.getValue().bucket());
    }

    @Test
    public void testReadV2MessageFromS3MissingKey() {
        mpfs3Client.readV2MessageFromS3("", null)
                .test().assertError(IllegalArgumentException.class);
        verify(s3AsyncClient, never())
                .getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3TransferMissingKey() {
        mpfs3Client.readV2MessageFromS3Transfer(null)
                .test().assertError(IllegalArgumentException.class);
        verify(s3AsyncClient, never())
                .getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
    }

    @Test
    public void testReadV2MessageFromS3Transfer() {
        String key = "key/in/s3/file";
        mpfs3Client.readV2MessageFromS3Transfer(key)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
        assertEquals(key, getObjectRequestCaptor.getValue().key());
        assertNull(getObjectRequestCaptor.getValue().versionId());
        assertEquals(TRANSFER_BUCKET_NAME, getObjectRequestCaptor.getValue().bucket());
    }

    @Test
    public void testGetObjectAttributes() {
        String key = "key/in/s3/file";
        mpfs3Client.getObjectAttributes(key, S3TypeEnum.STATIC)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .getObjectAttributes(any(GetObjectAttributesRequest.class));
    }

    @Test
    public void testGeneratePresignedUrl() throws Exception {
        String key = "key/in/s3/file";
        String url = mpfs3Client.generatePresignedUrl(key);
        verify(s3Presigner, times(1)).presignGetObject(any(GetObjectPresignRequest.class));
        assertEquals(key, presignGetObjectCaptor.getValue().getObjectRequest().key());
        assertEquals(STATIC_BUCKET_NAME, presignGetObjectCaptor.getValue().getObjectRequest().bucket());
    }

    @Test
    public void testGeneratePresignedUrlTransfer() throws Exception {
        String key = "key/in/s3/file";
        String url = mpfs3Client.generatePresignedUrlTransfer(key);
        verify(s3Presigner, times(1)).presignGetObject(any(GetObjectPresignRequest.class));
        assertEquals(key, presignGetObjectCaptor.getValue().getObjectRequest().key());
        assertEquals(TRANSFER_BUCKET_NAME, presignGetObjectCaptor.getValue().getObjectRequest().bucket());
    }

    @Test
    public void testCopyObjectFromUri() throws Exception {
        String srcKey = "static/key/in/s3/file";
        String destKey = "transfer/key/in/s3/file";
        mpfs3Client.copyObjectFromUri(S3TypeEnum.STATIC, srcKey, S3TypeEnum.TRANSFER, destKey)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1)).copyObject(any(CopyObjectRequest.class));
        verify(s3AsyncClient, never()).getObjectAttributes(any(GetObjectAttributesRequest.class));
        assertEquals(srcKey, copyObjectCaptor.getValue().sourceKey());
        assertEquals(destKey, copyObjectCaptor.getValue().destinationKey());
        assertEquals(STATIC_BUCKET_NAME, copyObjectCaptor.getValue().sourceBucket());
        assertEquals(TRANSFER_BUCKET_NAME, copyObjectCaptor.getValue().destinationBucket());
    }

    @Test
    public void testCopyObjectFromUriAndGetContentLength() throws Exception {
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

    /**************
     * Helper methods
     */

        private static Map<String, Object> getMockDefaultConfigMap() {
            Map<String, Object> defaultConfigMap = new HashMap<>();
            Map<String, Object> moduleConfigMap = new HashMap<>();
            moduleConfigMap.put("s3bucket", MOCK_S3_BUCKET);
            moduleConfigMap.put("seedFilePath", MOCK_SEED_FILE_PATH);
            moduleConfigMap.put("initialOutboundDataSpace", MOCK_INITIAL_OUTBOUND_DATASPACE);
            moduleConfigMap.put("initialOwner", MOCK_INITIAL_OWNER);
            defaultConfigMap.put("deploymentId", MOCK_DEPLOYMENT_ID);
            defaultConfigMap.put("moduleName", MOCK_MODULE_NAME);
            defaultConfigMap.put("provider", MOCK_PROVIDER);
            defaultConfigMap.put("buildName", MOCK_BUILD_NAME);
            defaultConfigMap.put("appName", MOCK_APPLICATION_NAME);
            defaultConfigMap.put("moduleConfigMap", moduleConfigMap);
            return defaultConfigMap;
        }
}

