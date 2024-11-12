package com.tracelink.dnp.sdk.prefixlookup;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.RedisServerForTest;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import redis.clients.jedis.Jedis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.EVENT_ROUTING_HASH;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.REDIS_GLOBAL_MESSAGE_ROUTING_HASH;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.REDIS_GLOBAL_OLYMPUS_APPS_HASH;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.REDIS_HOME_REGION_ROUTING_HASH;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.REDIS_MESSAGE_ROUTING_HASH;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.REDIS_WORKFLOW_ROUTING_HASH;
import static com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex.WORKFLOW_ROUTING_HASH;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * The class for PrefixLookupManagerVertex
 */
@SuppressWarnings("deprecation")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({EnvironmentUtils.class, TLRedisClientRegistry.class})
public class PrefixLookupManagerVertexTest extends RedisServerForTest {

    private static final String SERVERADDR = "localhost";
    private static final String REDIS_REGION_MAPPINGS_HASH = "GLOBAL_REGION_MAPPINGS";
    private static final String KEY_NOT_FOUND_ERROR = "Key not found";
    private static final String PROMETHEUS_OWNER_ID = "00000000-0000-0000-0000-000000000000";
    private static final String NON_PROMETHEUS_OWNER_ID = "3d6dffa8-4063-4205-b60f-6637e60a087b";

    private final String targetPrefix4Prometheus = "104d5640-2327-4e22-9180-fb421d8c0387:55b20b91-78f8-46ec-90af-53bd9b092e2d:prom:module-mpf-test:integration-TL-19976-pause-while-batch-processing_1.0.0-7:mpf-test:";
    private final String targetPrefix4PrometheusTrimmed = "55b20b91-78f8-46ec-90af-53bd9b092e2d:prom:module-mpf-test:integration-TL-19976-pause-while-batch-processing_1.0.0-7:mpf-test:";
    private final String defaultPrefix4Prometheus = "104d5640-2327-4e22-9180-fb421d8c0387:55b20b91-78f8-46ec-90af-53bd9b092e2d:prom:module-mpf-test:integration-TL-19976-pause-while-batch-default_1.0.0-7:mpf-test:";
    private final String defaultPrefix4PrometheusTrimmed = "55b20b91-78f8-46ec-90af-53bd9b092e2d:prom:module-mpf-test:integration-TL-19976-pause-while-batch-default_1.0.0-7:mpf-test:";
    private final String targetPrefix4Traclink = "104d5640-2327-4e22-9180-fb421d8c0387:55b20b91-78f8-46ec-90af-53bd9b092e2d:tracelink:module-mpf-test:integration-TL-19976-pause-while-batch-processing_1.0.0-7:mpf-test:";
    private final String targetPrefix4TraclinkTrimmed = "55b20b91-78f8-46ec-90af-53bd9b092e2d:tracelink:module-mpf-test:integration-TL-19976-pause-while-batch-processing_1.0.0-7:mpf-test:";
    private final String defaultPrefix4Tracelink = "104d5640-2327-4e22-9180-fb421d8c0387:55b20b91-78f8-46ec-90af-53bd9b092e2d:tracelink:module-mpf-test:integration-TL-19976-pause-while-batch-default_1.0.0-7:mpf-test:";
    private final String defaultPrefix4TracelinkTrimmed = "55b20b91-78f8-46ec-90af-53bd9b092e2d:tracelink:module-mpf-test:integration-TL-19976-pause-while-batch-default_1.0.0-7:mpf-test:";

    private static final String REGION_CONFIG_KEY = "region";
    private static final String OLYMPUS_ENV_NAME_KEY = "olympus";
    private static final String OLYMPUS_ENV_NAME = "olymtest04";
    private static final String FWD_EVENT_PREFIX = "forward-event-";
    private static final String AWS_US_EAST_1 = "us-east-1";
    private static final String AWS_EU_CENTRAL_1 = "eu-central-1";
    private static final String TL_US_REGION = "tl-us-region";
    private static final String TL_EU_REGION = "tl-eu-region";
    private static final String APP_NAME_1 = "agile-process-teams";
    private static int PORT;

    private static PrefixLookupManagerVertex prefixLookupManager;
    private static TLRedisClient redisClient;
    private static ContextLogger contextLogger;
    private static ModuleContext moduleContext;

    @BeforeClass
    public static void before() throws Exception {

        Map<String, Object> configs = new HashMap<>();
        configs.put(REGION_CONFIG_KEY, AWS_US_EAST_1);
        configs.put(OLYMPUS_ENV_NAME_KEY, OLYMPUS_ENV_NAME);
        PORT = server.getBindPort();
        RedisEnvironment.setRedisPort(PORT);
        contextLogger = UnitTestUtils.createUnitTestLogger(PrefixLookupManagerVertexTest.class);
        prefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                SERVERADDR, PORT, vertx, contextLogger, configs);

        TLRedisClientConfig config = new TLRedisClientConfig()
                .withVertx(vertx)
                .withHost(server.getHost())
                .withPort(server.getBindPort())
                .withLogger(contextLogger);
        redisClient = TLRedisClientRegistry.getProvider().getClient(config).blockingGet();

        moduleContext = ModuleContext.builder()
                .withAppName(PrefixLookupManagerVertexTest.class.getName())
                .withModuleName(PrefixLookupManagerVertexTest.class.getSimpleName())
                .withDeploymentName(PrefixLookupManagerVertexTest.class.getSimpleName())
                .withManifestId(uuid())
                .withProvider("tracelink")
                .withBuildName("unit-test")
                .build();
    }

    @After
    public void afterEach() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.flushAll();
        }
    }

    @Test
    public void testResolvePrefix() throws InterruptedException {
        String app = "app1";
        String owner = "tl";
        String event = "event1";
        String prefixForPrometheus = "prefixForPrometheus";
        String prefixForOwner = "prefixForOwner";

        HeadersInternalRequestHeaderV2 headerV2 = new HeadersInternalRequestHeaderV2()
                .withEventName(event)
                .withContextualOwner(owner)
                .withContext(new HeaderContextV2().withAppName(app));

        prefixLookupManager.resolvePrefix(headerV2, contextLogger)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException);

        redisClient
                .rxSetHashWithKeyValue(EVENT_ROUTING_HASH + PROMETHEUS_OWNER_ID,
                        String.format("%s:%s", app, event), prefixForPrometheus)
                .flatMap(ign -> prefixLookupManager
                        .resolvePrefix(headerV2, contextLogger))
                .map(Pair::getRight)
                .doOnSuccess(prefix -> Assert.assertEquals(prefixForPrometheus, prefix))
                .test()
                .await()
                .assertNoErrors();

        redisClient
                .rxSetHashWithKeyValue(EVENT_ROUTING_HASH + owner,
                        String.format("%s:%s", app, event), prefixForOwner)
                .flatMap(ign -> prefixLookupManager
                        .resolvePrefix(headerV2, contextLogger))
                .map(Pair::getRight)
                .doOnSuccess(prefix -> Assert.assertEquals(prefixForOwner, prefix))
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void testResolveWorkflowPrefix() throws InterruptedException {
        String app = "app1";
        String owner = "tl";
        String event = "event1";
        String prefixForPrometheus = "prefixForPrometheus";
        String prefixForOwner = "prefixForOwner";

        HeadersInternalRequestHeaderV2 headerV2 = new HeadersInternalRequestHeaderV2()
                .withEventName(event)
                .withContextualOwner(owner)
                .withContext(new HeaderContextV2().withAppName(app));

        prefixLookupManager.resolvePrefix(headerV2, contextLogger)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException);

        redisClient
                .rxSetHashWithKeyValue(WORKFLOW_ROUTING_HASH + PROMETHEUS_OWNER_ID,
                        String.format("%s:%s", app, event), prefixForPrometheus)
                .flatMap(ign -> prefixLookupManager
                        .resolvePrefix(headerV2, contextLogger))
                .map(Pair::getRight)
                .doOnSuccess(prefix -> Assert.assertEquals(prefixForPrometheus, prefix))
                .test()
                .await()
                .assertNoErrors();

        redisClient
                .rxSetHashWithKeyValue(WORKFLOW_ROUTING_HASH + owner,
                        String.format("%s:%s", app, event), prefixForOwner)
                .flatMap(ign -> prefixLookupManager
                        .resolvePrefix(headerV2, contextLogger))
                .map(Pair::getRight)
                .doOnSuccess(prefix -> Assert.assertEquals(prefixForOwner, prefix))
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void testResolveWorkflowPrefixOldTableFallback() throws InterruptedException {
        String app = "app1";
        String owner = "tl";
        String event = "event1";
        String prefixForPrometheus = "prefixForPrometheus";

        HeadersInternalRequestHeaderV2 headerV2 = new HeadersInternalRequestHeaderV2()
                .withEventName(event)
                .withContextualOwner(owner)
                .withContext(new HeaderContextV2().withAppName(app));

        prefixLookupManager.resolvePrefix(headerV2, contextLogger)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException);

        redisClient
                .rxSetHashWithKeyValue(REDIS_WORKFLOW_ROUTING_HASH,
                        String.format("%s:%s:%s", app, owner, event), prefixForPrometheus)
                .flatMap(ign -> prefixLookupManager
                        .resolvePrefix(headerV2, contextLogger))
                .map(Pair::getRight)
                .doOnSuccess(prefix -> Assert.assertEquals(prefixForPrometheus, prefix))
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void testResolveTlRegionPrefixViaRedis_Success() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2().withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        redisClient.rxSetHashWithKeyValue(REDIS_HOME_REGION_ROUTING_HASH, NON_PROMETHEUS_OWNER_ID, TL_EU_REGION)
                .flatMap(ign -> redisClient.rxSetHashWithKeyValue(
                        REDIS_REGION_MAPPINGS_HASH, TL_EU_REGION, AWS_EU_CENTRAL_1))
                .flatMap(ign -> prefixLookupManager.resolveTlRegionPrefixViaRedis(header, contextLogger))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(headerAndPrefix ->
                        (FWD_EVENT_PREFIX + TL_EU_REGION + ":").equals(headerAndPrefix.getRight()));
    }

    @Test
    public void testResolveTlRegionPrefixViaRedis_SameRegion() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2().withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        redisClient.rxSetHashWithKeyValue(REDIS_HOME_REGION_ROUTING_HASH, NON_PROMETHEUS_OWNER_ID, TL_US_REGION)
                .flatMap(ign -> redisClient.rxSetHashWithKeyValue(
                        REDIS_REGION_MAPPINGS_HASH, TL_US_REGION, AWS_US_EAST_1))
                .flatMap(ign -> prefixLookupManager.resolveTlRegionPrefixViaRedis(header, contextLogger))
                .test()
                .await()
                .assertError(ex -> ex instanceof NotFoundException);
    }

    @Test
    public void testResolveTlRegionPrefixViaRedis_PrometheusCompany() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2().withOwnerId(PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        redisClient.rxSetHashWithKeyValue(REDIS_HOME_REGION_ROUTING_HASH, NON_PROMETHEUS_OWNER_ID, TL_EU_REGION)
                .flatMap(ign -> redisClient.rxSetHashWithKeyValue(
                        REDIS_REGION_MAPPINGS_HASH, TL_EU_REGION, AWS_EU_CENTRAL_1))
                .flatMap(ign -> prefixLookupManager.resolveTlRegionPrefixViaRedis(header, contextLogger))
                .test()
                .await()
                .assertError(ex -> ex instanceof NotFoundException);
    }

    @Test
    public void testResolveTlRegionPrefixViaRedis_TlRegionNotFound() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2().withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        redisClient.rxSetHashWithKeyValue(REDIS_REGION_MAPPINGS_HASH, TL_EU_REGION, AWS_EU_CENTRAL_1)
                .flatMap(ign -> prefixLookupManager.resolveTlRegionPrefixViaRedis(header, contextLogger))
                .test()
                .await()
                .assertError(ex -> ex instanceof KeyNotFoundException);
    }

    @Test
    public void testResolveTlRegionPrefixViaRedis_AwsRegionNotFound() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2().withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        redisClient.rxSetHashWithKeyValue(REDIS_HOME_REGION_ROUTING_HASH, NON_PROMETHEUS_OWNER_ID, TL_EU_REGION)
                .flatMap(ign -> prefixLookupManager.resolveTlRegionPrefixViaRedis(header, contextLogger))
                .test()
                .await()
                .assertError(ex -> ex instanceof KeyNotFoundException);
    }

    @Test
    public void testResolveOlympusPrefix_Success() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2()
                .withAppName(APP_NAME_1)
                .withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        List<String> olympusApps = new ArrayList<>();
        olympusApps.add(APP_NAME_1);
        redisClient.rxSetMultipleSetFields(REDIS_GLOBAL_OLYMPUS_APPS_HASH, olympusApps, contextLogger)
                .flatMap(ign -> prefixLookupManager.resolveOlympusPrefix(header, contextLogger))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(headerAndPrefix ->
                        (FWD_EVENT_PREFIX + OLYMPUS_ENV_NAME + ":").equals(headerAndPrefix.getRight()));
    }

    @Test
    public void testResolveOlympusPrefix_NotFound() throws Exception {
        HeaderContextV2 headerCtx = new HeaderContextV2()
                .withAppName(APP_NAME_1)
                .withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        prefixLookupManager.resolveOlympusPrefix(header, contextLogger)
                .test()
                .await()
                .assertError(ex -> ex instanceof KeyNotFoundException);
    }

    @Test
    public void testResolveOlympusPrefix_InOlympusEnvironment() throws Exception {
        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getNamespace()).thenReturn(OLYMPUS_ENV_NAME);

        HeaderContextV2 headerCtx = new HeaderContextV2()
                .withAppName(APP_NAME_1)
                .withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        prefixLookupManager.resolveOlympusPrefix(header, contextLogger)
                .test()
                .await()
                .assertError(ex -> ex instanceof NotFoundException);
    }

    @Test
    public void lookupMessageHandlerTest() throws Exception {
        String app = "app1";
        String owner = "tl";
        String messageService = "app1:service";
        String messageType = "app1:type:v1";
        MPFMessageClass messageClass = MPFMessageClass.FACT;
        String prefixForPrometheus = "prefixForPrometheus";
        String prefixForOwner = "prefix";

        TLRedisClient mockRedisClient = mock(TLRedisClient.class);

        TLRedisClientProvider clientProvider = mock(TLRedisClientProvider.class);
        when(clientProvider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(mockRedisClient));
        when(mockRedisClient.rxGetMultiHashFieldValue(anyString(), anyList(), any()))
                .thenAnswer(answer -> redisClient.rxGetMultiHashFieldValue(answer.getArgument(0), answer.getArgument(1), answer.getArgument(2)));

        mockStatic(TLRedisClientRegistry.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(clientProvider);

        Vertx vertx = Vertx.vertx();

        Map<String, Object> configs = new HashMap<>();
        configs.put(REGION_CONFIG_KEY, AWS_US_EAST_1);
        configs.put(OLYMPUS_ENV_NAME_KEY, OLYMPUS_ENV_NAME);

        contextLogger = UnitTestUtils.createUnitTestLogger(PrefixLookupManagerVertexTest.class);

        //test getPrefix with no entries in the table
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));
        //test getMsgHandlerPrefix() with owner prometheus. falls back to check legacy table
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, PROMETHEUS_OWNER_ID, messageService, messageType),
                prefixForPrometheus)
                .flatMap(ign -> {
                    // New lookup manager uses the mocked Redis client to verify
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager
                            .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(prefixForPrometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
        Mockito.verify(mockRedisClient, Mockito.times(4)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, owner, messageService, messageType),
                        prefixForOwner)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager
                            .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(prefixForOwner))
                .assertValue(value -> value.getRight().equals(owner));
        Mockito.verify(mockRedisClient, Mockito.times(6)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() without owner
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + owner,
                        String.format("%s:%s:%s", app, messageService, messageType),
                        prefixForOwner)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager
                            .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(prefixForOwner))
                .assertValue(value -> value.getRight().equals(owner));

        Mockito.verify(mockRedisClient, Mockito.times(7)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(prefixForPrometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
    }

    @Test
    public void lookupDeciderTest() throws Exception {
        String app = "app2";
        String owner = "tl";
        String messageService = "app2:service";
        String messageType = "app2:type:v1";
        MPFMessageClass messageClass = MPFMessageClass.DECIDER_REQUEST;

        String targetPrefix4Prometheus = "targetPrefix4Prometheus";
        String defaultPrefix4Prometheus = "defaultPrefix4Prometheus";
        String targetPrefix4Traclink = "targetPrefix4Traclink";
        String defaultPrefix4Tracelink = "defaultPrefix4Tracelink";

        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //test getMsgHandlerPrefix() for target decider with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + PROMETHEUS_OWNER_ID,
                String.format("%s:%s:%s", app, messageService, messageType),
                targetPrefix4Prometheus)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(targetPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));

        //negative test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //positive test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + PROMETHEUS_OWNER_ID,
                String.format("%s:%s:%s", app, messageService, "*"),
                defaultPrefix4Prometheus)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));

        //positive test getMsgHandlerPrefix() for default decider with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + owner,
                String.format("%s:%s:%s", app, messageService, messageType),
                targetPrefix4Traclink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(targetPrefix4Traclink))
                .assertValue(value -> value.getRight().equals(owner));

        //test getMsgHandlerPrefix() for default decider with owner tl with no default decider defined for tl
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));

        //test getMsgHandlerPrefix() for default decider with owner tl that has default decider
        redisClient
                .rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + owner,
                        String.format("%s:%s:%s", app, messageService, "*"),
                        defaultPrefix4Tracelink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Tracelink))
                .assertValue(value -> value.getRight().equals(owner));

        //test getMsgHandlerPrefix() for target decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(targetPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));

        //test getMsgHandlerPrefix() for default decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, "DoesNotExist", messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
    }

    @Test
    public void lookupDeciderLegacyTest() throws Exception {
        String app = "app2";
        String owner = "tl";
        String messageService = "app2:service";
        String messageType = "app2:type:v1";
        MPFMessageClass messageClass = MPFMessageClass.DECIDER_REQUEST;
        TLRedisClient mockRedisClient = mock(TLRedisClient.class);

        TLRedisClientProvider clientProvider = mock(TLRedisClientProvider.class);
        when(clientProvider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(mockRedisClient));
        when(mockRedisClient.rxGetMultiHashFieldValue(anyString(), anyList(), any()))
                .thenAnswer(answer -> redisClient.rxGetMultiHashFieldValue(answer.getArgument(0), answer.getArgument(1), answer.getArgument(2)));

        mockStatic(TLRedisClientRegistry.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(clientProvider);
        Map<String, Object> configs = new HashMap<>();
        configs.put(REGION_CONFIG_KEY, AWS_US_EAST_1);
        configs.put(OLYMPUS_ENV_NAME_KEY, OLYMPUS_ENV_NAME);

        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, messageClass)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //test getMsgHandlerPrefix() for target decider with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, PROMETHEUS_OWNER_ID, messageService, messageType),
                        targetPrefix4Prometheus)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getMsgHandlerPrefix(app, owner, messageService,
                            messageType, messageClass);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(targetPrefix4PrometheusTrimmed))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
        Mockito.verify(mockRedisClient, Mockito.times(4)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //negative test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass)
                .test()
                .await()
                .assertError(err -> err instanceof KeyNotFoundException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //positive test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, PROMETHEUS_OWNER_ID, messageService, "*"),
                        defaultPrefix4Prometheus)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getMsgHandlerPrefix(app, owner, messageService,
                            "DoesNotExist", messageClass);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4PrometheusTrimmed))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
        Mockito.verify(mockRedisClient, Mockito.times(8)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //positive test getMsgHandlerPrefix() for default decider with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, owner, messageService, messageType),
                        targetPrefix4Traclink)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getMsgHandlerPrefix(app, owner, messageService,
                            messageType, messageClass);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(targetPrefix4TraclinkTrimmed))
                .assertValue(value -> value.getRight().equals(owner));
        Mockito.verify(mockRedisClient, Mockito.times(10)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() for default decider with owner tl with no default decider defined for tl
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4PrometheusTrimmed))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));

        //test getMsgHandlerPrefix() for default decider with owner tl that has default decider
        redisClient
                .rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, owner, messageService, "*"),
                        defaultPrefix4Tracelink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", messageClass))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4TracelinkTrimmed))
                .assertValue(value -> value.getRight().equals(owner));

        //test getMsgHandlerPrefix() for target decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(targetPrefix4PrometheusTrimmed))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));

        //test getMsgHandlerPrefix() for default decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, "DoesNotExist", messageClass)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4PrometheusTrimmed))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
    }

    @Test
    public void lookupDeciderErrorMessageHandlerTest() throws Exception {
        String app = "app1";
        String owner = "tl";
        String defaultOwner = "owner";
        String messageService = "app1:service";
        TLRedisClient mockRedisClient = mock(TLRedisClient.class);

        TLRedisClientProvider clientProvider = mock(TLRedisClientProvider.class);
        when(clientProvider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(mockRedisClient));
        when(mockRedisClient.rxGetMultiHashFieldValue(anyString(), anyList(), any()))
                .thenAnswer(answer -> redisClient.rxGetMultiHashFieldValue(answer.getArgument(0), answer.getArgument(1), answer.getArgument(2)));

        mockStatic(TLRedisClientRegistry.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(clientProvider);

        Vertx vertx = Vertx.vertx();

        Map<String, Object> configs = new HashMap<>();
        configs.put(REGION_CONFIG_KEY, AWS_US_EAST_1);
        configs.put(OLYMPUS_ENV_NAME_KEY, OLYMPUS_ENV_NAME);

        //test getPrefix with no entries in the table
        prefixLookupManager
                .getErrorMsgHandlerPrefix(app, owner, messageService, moduleContext.getPrefix(), defaultOwner)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(defaultOwner));
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, PROMETHEUS_OWNER_ID, messageService, MPF_DECIDER_ERROR_MESSAGE_TYPE),
                        defaultPrefix4Prometheus)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getErrorMsgHandlerPrefix(app, owner, messageService,
                            moduleContext.getPrefix(), defaultOwner);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4PrometheusTrimmed))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
        Mockito.verify(mockRedisClient, Mockito.times(4)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + PROMETHEUS_OWNER_ID,
                        String.format("%s:%s:%s", app, messageService, MPF_DECIDER_ERROR_MESSAGE_TYPE),
                        defaultPrefix4Prometheus)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getErrorMsgHandlerPrefix(app, owner, messageService,
                            moduleContext.getPrefix(), defaultOwner);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
        Mockito.verify(mockRedisClient, Mockito.times(7)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        redisClient.rxSetHashWithKeyValue(REDIS_GLOBAL_MESSAGE_ROUTING_HASH,
                        String.format("%s:%s:%s:%s", app, owner, messageService, MPF_DECIDER_ERROR_MESSAGE_TYPE),
                        defaultPrefix4Tracelink)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getErrorMsgHandlerPrefix(app, owner, messageService,
                            moduleContext.getPrefix(), defaultOwner);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4TracelinkTrimmed))
                .assertValue(value -> value.getRight().equals(owner));
        Mockito.verify(mockRedisClient, Mockito.times(9)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTING_HASH + owner,
                String.format("%s:%s:%s", app, messageService, MPF_DECIDER_ERROR_MESSAGE_TYPE),
                defaultPrefix4Tracelink)
                .flatMap(ign -> {
                    PrefixLookupManagerVertex myPrefixLookupManager = PrefixLookupManagerVertex.blockingBuild(
                            SERVERADDR, PORT, vertx, contextLogger, configs);
                    return myPrefixLookupManager.getErrorMsgHandlerPrefix(app, owner, messageService,
                            moduleContext.getPrefix(), defaultOwner);
                })
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Tracelink))
                .assertValue(value -> value.getRight().equals(owner));
        Mockito.verify(mockRedisClient, Mockito.times(10)).rxGetMultiHashFieldValue(anyString(), anyList(), any());
        //test getMsgHandlerPrefix() with another owner Pfizer
        prefixLookupManager
                .getErrorMsgHandlerPrefix(app, "pfizer", messageService, moduleContext.getPrefix(), defaultOwner)
                .test()
                .await()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().equals(defaultPrefix4Prometheus))
                .assertValue(value -> value.getRight().equals(PROMETHEUS_OWNER_ID));
    }
}
