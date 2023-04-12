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
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import javax.net.ssl.SSLSession;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;

/**
 * Test class for MPFS3Helper.
 * <p>
 * Create 10JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({TLAuthzTokenFactory.class, VaultKeyLoader.class, DefaultMetricRegistry.class, MPFS3Client.class,
        java.net.http.HttpClient.class})
public class MPFS3ClientTest extends MPFTestBaseHelper {


    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Client mpfs3Client;
    private static S3AsyncClient s3AsyncClient;
    private static S3Client s3Client;
    private static Vertx vertx;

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
        vertx = mock(Vertx.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        DnpContextRxImpl contextMock = mock(DnpContextRxImpl.class);


        vertx = mock(Vertx.class);

        MetricTestUtils.setupRegistry();

        HttpClient httpClient = mock(HttpClient.class);
//        mockStatic(HttpClient.class);
        HttpClient.Builder builder = mock(HttpClient.Builder.class);
        HttpResponse response = new HttpResponse() {
            @Override
            public int statusCode() {
                return 200;
            }

            @Override
            public HttpRequest request() {
                return null;
            }

            @Override
            public Optional<HttpResponse> previousResponse() {
                return Optional.empty();
            }

            @Override
            public HttpHeaders headers() {
                return null;
            }

            @Override
            public Object body() {
                return null;
            }

            @Override
            public Optional<SSLSession> sslSession() {
                return Optional.empty();
            }

            @Override
            public URI uri() {
                return null;
            }

            @Override
            public HttpClient.Version version() {
                return null;
            }
        };
        when(httpClient.sendAsync(any(HttpRequest.class), any()))
                .thenReturn(CompletableFuture.completedFuture(response));
        when(builder.build()).thenReturn(httpClient);

//        HttpRequest request = mock(HttpRequest.class);
//        when(request.)
//        HttpRequest.Builder builder = mock(HttpRequest.Builder.class);
//        when(builder.uri(any(URI.class))).thenReturn(builder);
//        when(builder.GET()).thenReturn(builder);
//        when(builder.build())
//        mockStatic(HttpRequest.class);
//        when(HttpRequest.newBuilder()).thenReturn(builder);

        s3AsyncClient = mock(S3AsyncClient.class);
        mpfs3Client = new MPFS3Client(contextLogger, moduleContext);
//        mpfs3Client = spy(mpfs3Client);

        PutObjectResponse putObjectResponse = PutObjectResponse.builder().build();
        when(s3AsyncClient.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(putObjectResponse));
//        whenNew(S3AsyncClient.class).withAnyArguments().thenReturn(asyncClient);
        s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(putObjectResponse);

        Whitebox.setInternalState(mpfs3Client, "s3AsyncClient", s3AsyncClient);
        Whitebox.setInternalState(mpfs3Client, "httpClient", httpClient);
    }

    @Test
    public void testPutObjectAsBytes() {
        mpfs3Client.putObjectAsBytes("key/in/s3/file", "{}".getBytes(), S3TypeEnum.STATIC)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    public void testCopyPresignedUrl() {
        mpfs3Client.copyPresignedUrl(MOCK_NON_MPF_PRESIGNED_URL, "key/in/s3/file", "ownerId", false)
                .test().assertNoErrors();
        verify(s3AsyncClient, times(1))
                .putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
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

    private static final String MOCK_NON_MPF_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-static.s3.amazonaws.com/"
            + "static/default/mpf-test/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
            + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
            + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
            + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
            + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
            + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
            + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";
}

