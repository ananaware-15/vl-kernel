package com.tracelink.dnp.sdk.prefixlookup;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.api.TLRedisClient;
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
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;

/**
 * The class for PrefixLookupManagerVertex
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@Ignore
// TODO Fix bug https://tracelink.jira.com/browse/TLNK-31413 and remove the ignore flag
public class PrefixLookupManagerVertexTest {
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTERING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static final String KEY_NOT_FOUND_ERROR = "Key not found";
    private static PrefixLookupManager prefixLookupManager;
    private static Vertx vertx;

    @Mock
    private static ContextLogger contextLogger;

    @Mock
    private static TLOpaClient opaClient;

    private static DnpContextBuilder ctxBuilder;

    @BeforeClass
    public static void before()
            throws Exception {
        vertx = Vertx.vertx();
        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
        ModuleContext moduleContext = ModuleContext.builder().withModuleType("java").build();

        contextLogger =
                Utils.createLogger("", "", "", PrefixLookupManagerVertexTest.class, "[slos]", moduleContext);
        prefixLookupManager = new PrefixLookupManagerVertex
                .PrefixLookupManagerVertexBuilder(SERVERADDR, PORT, vertx, contextLogger)
                .build().initializeRedisClient().blockingGet();
        opaClient = PowerMockito.mock(TLOpaClient.class);

        ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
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

        String app = "app1";
        String owner = "tl";
        String event = "event1";

        //test getPrefix with no entries in the table
        prefixLookupManager
                .getPrefix(app, owner, event)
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
                        .getPrefix(app, "00000000-0000-0000-0000-000000000000", event))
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
                        .getPrefix(app, owner, event))
                .doOnSuccess(prefix -> {
                    Assert.assertEquals("prefix", prefix);
                })
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertNoErrors();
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

        String app = "app1";
        String owner = "tl";
        String messageService = "app1:service";
        String messageType = "app1:type:v1";
        boolean isDecider = false;


        //test getPrefix with no entries in the table
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //test getMsgHandlerPrefix() with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH,
                "app1:00000000-0000-0000-0000-000000000000:app1:service:app1:type:v1", "prefixForPrometheus")
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider))
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix))
                .test()
                .await()
                .assertNoErrors();

        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app1:tl:app1:service:app1:type:v1", "prefix")
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider))
                .doOnSuccess(prefix -> Assert.assertEquals("prefix", prefix))
                .test()
                .await()
                .assertNoErrors();


        //test getMsgHandlerPrefix() with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, isDecider)
                .doOnSuccess(prefix -> Assert.assertEquals("prefixForPrometheus", prefix))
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

        String app = "app2";
        String owner = "tl";
        String messageService = "app2:service";
        String messageType = "app2:type:v1";
        boolean isDecider = true;

        String targetPrefix4Prometheus = "targetPrefix4Prometheus";
        String defaultPrefix4Prometheus = "defaultPrefix4Prometheus";
        String targetPrefix4Traclink = "targetPrefix4Traclink";
        String defaultPrefix4Tracelink = "defaultPrefix4Tracelink";

        final AtomicReference<String> failMessage = new AtomicReference<>();

        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //test getMsgHandlerPrefix() for target decider with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH,
                "app2:00000000-0000-0000-0000-000000000000:app2:service:app2:type:v1", targetPrefix4Prometheus)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider))
                .doOnSuccess(prefix -> Assert.assertTrue(prefix.equals(targetPrefix4Prometheus)))
                .test()
                .await()
                .assertNoErrors();

        //negative test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider)
                .test()
                .await()
                .assertError(err -> err instanceof TLRedisClientException)
                .assertError(err -> err.getMessage().startsWith(KEY_NOT_FOUND_ERROR));

        //positive test getMsgHandlerPrefix() for default decider with owner 00000000-0000-0000-0000-000000000000
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH,
                "app2:00000000-0000-0000-0000-000000000000:app2:service:*", defaultPrefix4Prometheus)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider))
                .doOnSuccess(prefix -> Assert.assertTrue(prefix.equals(defaultPrefix4Prometheus)))
                .test()
                .await()
                .assertNoErrors();

        //positive test getMsgHandlerPrefix() for default decider with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:tl:app2:service:app2:type:v1",
                targetPrefix4Traclink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider))
                .doOnSuccess(prefix -> Assert.assertEquals(prefix, targetPrefix4Traclink))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() for default decider with owner tl with no default decider defined for tl
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider)
                .doOnSuccess(prefix -> Assert.assertEquals(prefix, defaultPrefix4Prometheus))
                .test()
                .await()
                .assertNoErrors();


        //test getMsgHandlerPrefix() for default decider with owner tl that has default decider
        redisClient
                .rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:tl:app2:service:*", defaultPrefix4Tracelink)
                .flatMap(ign -> prefixLookupManager
                        .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider))
                .doOnSuccess(prefix -> Assert.assertEquals(prefix, defaultPrefix4Tracelink))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() for target decider with another owner Pfizer
        CountDownLatch latch8 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, isDecider)
                .doOnSuccess(prefix -> Assert.assertEquals(prefix, targetPrefix4Prometheus))
                .test()
                .await()
                .assertNoErrors();

        //test getMsgHandlerPrefix() for default decider with another owner Pfizer
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, "DoesNotExist", isDecider)
                .doOnSuccess(prefix -> Assert.assertEquals(prefix, defaultPrefix4Prometheus))
                .test()
                .await()
                .assertNoErrors();
    }
}
