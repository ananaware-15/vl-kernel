package com.tracelink.dnp.sdk.prefixlookup;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.exception.KeyNotFoundException;
import com.tracelink.redisclient.exception.TLRedisClientException;
import com.tracelink.redisclient.impl.TLRedisClientVertxImpl;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;

/**
 * The class for PrefixLookupManagerVertex
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(EnvironmentUtils.class)
//@Ignore
// TODO Fix bug https://tracelink.jira.com/browse/TLNK-31413 and remove the ignore flag
// The mock redis server does not support hello operation, whereas vertx redis client on initialization sends a hello
// causing unsupported operation, we might have to look for another mock redis server
public class PrefixLookupManagerVertexTest {

    private static final String SERVERADDR = "localhost";
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTERING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static final String REDIS_HOME_REGION_ROUTING_HASH = "GLOBAL_HOME_REGION_ROUTING";
    private static final String REDIS_REGION_MAPPINGS_HASH = "GLOBAL_REGION_MAPPINGS";
    private static final String REDIS_GLOBAL_OLYMPUS_APPS_HASH = "GLOBAL_OLYMPUS_APPS";
    private static final String KEY_NOT_FOUND_ERROR = "Key not found";
    private static final String PROMETHEUS_OWNER_ID = "00000000-0000-0000-0000-000000000000";
    private static final String NON_PROMETHEUS_OWNER_ID = "3d6dffa8-4063-4205-b60f-6637e60a087b";
    private static final String REGION_CONFIG_KEY = "region";
    private static final String OLYMPUS_ENV_NAME_KEY = "olympusEnvName";
    private static final String OLYMPUS_ENV_NAME = "olymtest04";
    private static final String FWD_EVENT_PREFIX = "forward-event-";
    private static final String AWS_US_EAST_1 = "us-east-1";
    private static final String AWS_EU_CENTRAL_1 = "eu-central-1";
    private static final String TL_US_REGION = "tl-us-region";
    private static final String TL_EU_REGION = "tl-eu-region";
    private static final String APP_NAME_1 = "agile-process-teams";
    private static final String APP_NAME_2 = "solution-builder";

    private static final int PORT = 6379;

    private static PrefixLookupManagerVertex prefixLookupManager;
    private static Vertx vertx;

    @Mock
    private static ContextLogger contextLogger;

    @Mock
    private static ModuleContext moduleContext;

    private static DnpContextBuilder ctxBuilder;

    @BeforeClass
    public static void before() throws Exception {
        vertx = Vertx.vertx();
//        RedisServer redisServer = RedisServer.newRedisServer(PORT);
//        redisServer.start();
        Map<String, Object> configs = new HashMap<>();
        configs.put(REGION_CONFIG_KEY, AWS_US_EAST_1);
        configs.put(OLYMPUS_ENV_NAME_KEY, OLYMPUS_ENV_NAME);
        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleType("java")
                .withConfigMap(configs)
                .build();

        contextLogger =
                Utils.createLogger("", "", "", PrefixLookupManagerVertexTest.class, "[slos]", moduleContext);
        prefixLookupManager = new PrefixLookupManagerVertex
                .PrefixLookupManagerVertexBuilder(SERVERADDR, PORT, vertx, contextLogger, moduleContext)
                .build().initializeRedisClient(contextLogger).blockingGet();

        ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withLogger(contextLogger);
    }

    @Test
    public void lookupPositiveTest()
            throws InterruptedException {
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

        String app = "app1";
        String owner = "tl";
        String event = "event1";

        //test getPrefix with no entries in the table
        prefixLookupManager
                .getPrefix(app, owner, event, contextLogger)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));


        //test getPrefix with owner 00000000-0000-0000-0000-000000000000
        redisClient
                .rxSetHashWithKeyValue(REDIS_ROUTERING_HASH,
                        "app1:00000000-0000-0000-0000-000000000000:event1",
                        "prefixForPrometheus")
                .flatMap(ign -> prefixLookupManager
                        .getPrefix(app, "00000000-0000-0000-0000-000000000000", event, contextLogger))
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix))
                .test()
                .await()
                .assertNoErrors();

        //test getPrefix with owner prometheus
//        HeadersInternalRequestHeaderV2 headersInternalRequestHeaderV2 = new HeadersInternalRequestHeaderV2()
//                .withEventName(event)
//                .withContext(new HeaderContextV2().withAppName(app)
//                        .withOwnerId("ownerId"))
//                .withContextualOwner("contextualOwner");
//        new EventUtils(ctxBuilder)
//                .getPrefix(headersInternalRequestHeaderV2, prefixLookupManager, contextLogger)
//                .doOnSuccess(
//                        prefix -> {
//                            Assert.assertEquals("prefixForPrometheus", prefix.getValue());
//                            Assert.assertEquals(headersInternalRequestHeaderV2.getContext().getOwnerId(),
//                                    GlobalConstants.PROMETHEUS_OWNER_ID);
//                        })
//                .test()
//                .awaitDone(1, TimeUnit.SECONDS)
//                .assertNoErrors();

        //test getPrefix with owner tl
        redisClient
                .rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, "app1:tl:event1", "prefix")
                .flatMap(ign -> prefixLookupManager
                        .getPrefix(app, owner, event, contextLogger))
                .doOnSuccess(prefix -> {
                    Assert.assertEquals("prefix", prefix);
                })
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testResolveTlRegionPrefixViaRedis_Success() throws Exception {
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

        HeaderContextV2 headerCtx = new HeaderContextV2()
                .withAppName(APP_NAME_1)
                .withOwnerId(NON_PROMETHEUS_OWNER_ID);
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2().withContext(headerCtx);

        List<String> olympusApps = new ArrayList<>();
        olympusApps.add(APP_NAME_1);
        redisClient.rxSetMultipleSetFields(REDIS_GLOBAL_OLYMPUS_APPS_HASH, olympusApps)
                .flatMap(ign -> prefixLookupManager.resolveOlympusPrefix(header, contextLogger))
                .test()
                .await()
                .assertNoErrors()
                .assertValue(headerAndPrefix ->
                        (FWD_EVENT_PREFIX + OLYMPUS_ENV_NAME + ":").equals(headerAndPrefix.getRight()));
    }

    @Test
    public void testResolveOlympusPrefix_NotFound() throws Exception {
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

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
    public void lookupMessageHandlerTest()
            throws Exception {
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

        String app = "app1";
        String owner = "tl";
        String messageService = "app1:service";
        String messageType = "app1:type:v1";
        boolean isDecider = false;
        DNPMessageHeaderInternal messageHeader = new DNPMessageHeaderInternal();


        //test getPrefix with no entries in the table
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //test getMsgHandlerPrefix() with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH,
                "app1:00000000-0000-0000-0000-000000000000:app1:service:app1:type:v1", "prefixForPrometheus")
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader))
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix.getRight()))
                .test()
                .await()
                .assertNoErrors();

        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader)
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix.getRight()))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app1:tl:app1:service:app1:type:v1", "prefix")
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader))
                .doOnSuccess(prefix -> Assert.assertEquals("prefix", prefix.getRight()))
                .test()
                .await()
                .assertNoErrors();


        //test getMsgHandlerPrefix() with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, isDecider, messageHeader)
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix.getRight()))
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void lookupDeciderTest()
            throws Exception {
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxFlushDb().test().assertNoErrors();

        String app = "app2";
        String owner = "tl";
        String messageService = "app2:service";
        String messageType = "app2:type:v1";
        boolean isDecider = true;
        DNPMessageHeaderInternal messageHeader = new DNPMessageHeaderInternal();

        String targetPrefix4Prometheus = "targetPrefix4Prometheus";
        String defaultPrefix4Prometheus = "defaultPrefix4Prometheus";
        String targetPrefix4Traclink = "targetPrefix4Traclink";
        String defaultPrefix4Tracelink = "defaultPrefix4Tracelink";

        final AtomicReference<String> failMessage = new AtomicReference<>();

        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //test getMsgHandlerPrefix() for target decider with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH,
                "app2:00000000-0000-0000-0000-000000000000:app2:service:app2:type:v1", targetPrefix4Prometheus)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader))
                .doOnSuccess(prefix -> Assert.assertTrue(prefix.getRight().equals(targetPrefix4Prometheus)))
                .test()
                .await()
                .assertNoErrors();

        //negative test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider, messageHeader)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //positive test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH,
                "app2:00000000-0000-0000-0000-000000000000:app2:service:*", defaultPrefix4Prometheus)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider, messageHeader))
                .doOnSuccess(prefix -> Assert.assertTrue(prefix.getRight().equals(defaultPrefix4Prometheus)))
                .test()
                .await()
                .assertNoErrors();

        //positive test getMsgHandlerPrefix() for default decider with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:tl:app2:service:app2:type:v1",
                targetPrefix4Traclink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider, messageHeader))
                .doOnSuccess(prefix -> Assert.assertEquals(prefix.getRight(), targetPrefix4Traclink))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() for default decider with owner tl with no default decider defined for tl
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider, messageHeader)
                .doOnSuccess(prefix -> Assert.assertEquals(prefix.getRight(), defaultPrefix4Prometheus))
                .test()
                .await()
                .assertNoErrors();


        //test getMsgHandlerPrefix() for default decider with owner tl that has default decider
        redisClient
                .rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:tl:app2:service:*", defaultPrefix4Tracelink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider, messageHeader))
                .doOnSuccess(prefix -> Assert.assertEquals(prefix.getRight(), defaultPrefix4Tracelink))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() for target decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, isDecider, messageHeader)
                .doOnSuccess(prefix -> Assert.assertEquals(prefix.getRight(), targetPrefix4Prometheus))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() for default decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, "DoesNotExist", isDecider, messageHeader)
                .doOnSuccess(prefix -> Assert.assertEquals(prefix.getRight(), defaultPrefix4Prometheus))
                .test()
                .await()
                .assertNoErrors();
    }
}
