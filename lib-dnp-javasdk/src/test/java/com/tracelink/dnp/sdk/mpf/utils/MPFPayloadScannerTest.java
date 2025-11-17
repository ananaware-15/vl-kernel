/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev3.MetadataManagerGetModelObjectTreeResponseV3;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreev3.MetadataManagerGetModelObjectTreeV3;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner.SMDM_REDIS_HASH_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test class for MPFPayloadScanner.
 * <p>
 * Created 13OCT2022
 *
 * @author jpowell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({DefaultMetricRegistry.class, MPFRedisClient.class})
public class MPFPayloadScannerTest {
    private ContextLogger contextLogger;
    private DnpContextRx contextRx;
    private DnpContext context;
    private TransportClientRx transportClientRx;
    private TransportClient transportClient;
    private EventClientRx eventClientRx;
    private EventClientHolder eventClientRxHolder;
    private EventClient eventClient;
    private EventClientHolder eventClientNonRxHolder;
    private MPFRedisClient redisClient;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFPayloadScannerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        VertxUtils.getInstance().init(Vertx.vertx());
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFPayloadScannerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        contextLogger = UnitTestUtils.createUnitTestLogger(MPFPayloadScannerTest.class);
        contextRx = mock(DnpContextRx.class);
        transportClientRx = mock(TransportClientRx.class);
        eventClientRx = mock(EventClientRx.class);
        when(contextRx.log()).thenReturn(contextLogger);
        when(contextRx.transport()).thenReturn(transportClientRx);
        when(transportClientRx.events()).thenReturn(eventClientRx);
        eventClientRxHolder = new EventClientHolder(contextRx);
        context = mock(DnpContext.class);
        transportClient = mock(TransportClient.class);
        eventClient = mock(EventClient.class);
        when(context.log()).thenReturn(contextLogger);
        when(context.transport()).thenReturn(transportClient);
        when(transportClient.events()).thenReturn(eventClient);
        eventClientNonRxHolder = new EventClientHolder(context);
        redisClient = mock(MPFRedisClient.class);
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(redisClient);

        MPFTestBaseHelper.initMetricsMocks();

        MPFPayloadScanner.init(ModuleContext.builder().build());
    }

    @Test
    public void testFindPresignedUrlsSuccess() throws Exception {
        Path filePath = Path.of("src/test/resources/data/mpf/getModeledObjectTree.json");
        String jsonStr = Files.readString(filePath);
        MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
        when(eventClientRx.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Single.just(getModelObjectTreeResponseV1));
        when(redisClient.rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), anyString()))
                .thenReturn(Single.error(KeyNotFoundException::new));

        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, PAYLOAD_SCHEMA_NAME)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClientRx).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        verify(redisClient).rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), anyString());

        // Run scan again to confirm value is read from cache instead of event call to SMDM
        reset(eventClientRx, redisClient);
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, PAYLOAD_SCHEMA_NAME)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClientRx, never()).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        verify(redisClient, never()).rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), anyString());
    }

    @Test
    public void testFindPresignedUrlsRedisFallback() throws Exception {
        Path filePath = Path.of("src/test/resources/data/mpf/getModeledObjectTree.json");
        String jsonStr = Files.readString(filePath);
        String payloadSchemaName = "mpf-test:redisFallbackSuccess:v1.json";
        String[] split = payloadSchemaName.split(":");
        String formattedName = String.join(":", split[0], split[1]);
        System.out.println("Mock schema " + formattedName);
        when(redisClient.rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), eq(formattedName)))
                .thenReturn(Single.just(jsonStr));

        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, payloadSchemaName)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClientRx, never()).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        verify(redisClient).rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), eq(formattedName));

        // Run scan again to confirm value is read from cache instead of redis/event call to SMDM
        reset(eventClientRx, redisClient);
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, payloadSchemaName)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClientRx, never()).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        verify(redisClient, never()).rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), eq(formattedName));
    }

    @Test
    public void testFindPresignedUrlsRedisFallbackError() throws Exception {
        Path filePath = Path.of("src/test/resources/data/mpf/getModeledObjectTree.json");
        String jsonStr = Files.readString(filePath);
        MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
        when(redisClient.rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), anyString()))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("Error")));
        when(eventClientRx.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Single.just(getModelObjectTreeResponseV1));

        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, "mpf-test:redisFallbackErrorPayload:v1.json")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClientRx).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        verify(redisClient).rxGetHashFieldValue(eq(SMDM_REDIS_HASH_NAME), anyString());
    }

    @Test
    public void testFindPresignedUrlsMultiThreaded() throws Exception {
        Path filePath = Path.of("src/test/resources/data/mpf/getModeledObjectTree.json");
        String jsonStr = Files.readString(filePath);
        MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
        when(eventClientRx.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Single.just(getModelObjectTreeResponseV1));

        var runs = IntStream.range(0, 5).mapToObj(i -> ((Runnable) () -> {
            MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, "multi-threaded-schema")
                    .doOnError(Throwable::printStackTrace)
                    .doOnSuccess(val -> System.out.println(">>>> SUCCESS: " + val))
                    .test()
                    .awaitCount(1)
                    .assertNoErrors()
                    .assertValue(val -> val.size() == 3)
                    .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                    .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                    .assertValue(val -> val.contains("topLevelPreSignedUrl"));
        })).collect(Collectors.toList());

        runs.parallelStream().forEach(Runnable::run);

        verify(eventClientRx, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
    }

    @Test
    public void testFindPresignedUrlsError() {
        when(eventClientRx.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Single.error(new ServiceTemporaryUnavailableException("No handlers")));
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, "schema3")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
        verify(eventClientRx, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        // Run scan again to confirm value was not cached
        reset(eventClientRx);
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, "schema3")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
        verify(eventClientRx, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
    }

    @Test
    public void testFindPresignedUrlsTimeout() {
        when(eventClientRx.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Single.never());
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, "schemaTimeout")
                .timeout(1, TimeUnit.SECONDS)
                .test()
                .awaitCount(1);
        verify(eventClientRx, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        // Run scan again to confirm lock was released and event call can be made
        reset(eventClientRx);
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, "schemaTimeout")
                .timeout(1, TimeUnit.SECONDS)
                .test()
                .awaitCount(1);
        verify(eventClientRx, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
    }

    @Test
    public void testFindPresignedUrlsNonRxSuccess() throws Exception {
        Path filePath = Path.of("src/test/resources/data/mpf/getModeledObjectTree.json");
        String jsonStr = Files.readString(filePath);
        MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
        when(eventClient.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Try.success(getModelObjectTreeResponseV1));

        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientNonRxHolder, "schema2")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClient, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));

        // Run scan again to confirm value is read from cache instead of event call to SMDM
        reset(eventClient);
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientNonRxHolder, "schema2")
                .test()
                .assertNoErrors()
                .assertValue(val -> val.size() == 3)
                .assertValue(val -> val.contains("data|deploymentConfiguration|memory|thirdLevelPreSignedUrl"))
                .assertValue(val -> val.contains("data|dataLevelPreSignedUrl"))
                .assertValue(val -> val.contains("topLevelPreSignedUrl"));

        verify(eventClient, times(0)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
    }

    @Test
    public void testFindPresignedUrlsNonRxError() throws Exception {
        when(eventClient.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Try.failure(new ServiceTemporaryUnavailableException("No handlers")));
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientNonRxHolder, "schema4")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
        verify(eventClient, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        // Run scan again to confirm value was not cached
        reset(eventClient);
        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientNonRxHolder, "schema4")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
        verify(eventClient, times(1)).send(anyString(), anyString(),
                any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
    }

    @Test
    public void testFindPresignedUrlsNoneFoundSuccess() throws Exception {
        Path filePath = Path.of("src/test/resources/data/mpf/getModelObjectTreeNoUrls.json");
        String jsonStr = Files.readString(filePath);
        MetadataManagerGetModelObjectTreeResponseV3 getModelObjectTreeResponseV1 =
                io.vertx.core.json.Json.decodeValue(jsonStr, MetadataManagerGetModelObjectTreeResponseV3.class);
        when(eventClientRx.send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class),
                any(Class.class))).thenReturn(Single.just(getModelObjectTreeResponseV1));

        MPFPayloadScanner.getInstance().getPreSignedUrlFields(eventClientRxHolder, APP_NAME + ":payload:v4")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 0);
    }

    @Test
    public void testFindPresignedUrlsNoEventClient() {

        MPFPayloadScanner.getInstance().getPreSignedUrlFields(new EventClientHolder(), APP_NAME + ":payload:v4")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
        verify(eventClientRx, never()).send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
        verify(eventClient, never()).send(anyString(), anyString(), any(MetadataManagerGetModelObjectTreeV3.class), any(Class.class));
    }
}

