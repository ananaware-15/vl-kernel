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
import com.tracelink.dnp.sdk.eventClient.TLEventBusClientTest;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.impl.TLRedisClientVertxImpl;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.powermock.api.mockito.PowerMockito.mock;

/**
 *  The class for PrefixLookupManagerVertex
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({})
public class PrefixLookupManagerVertexTest {
    private static PrefixLookupManager prefixLookupManager;
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTERING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static Vertx vertx;

    @Mock
    private static ContextLogger contextLogger;

    @Mock
    private static TLOpaClient opaClient;

    private static DnpContextBuilder ctxBuilder;

    @BeforeClass
    public static void before() throws Exception {
        vertx = Vertx.vertx();
        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
        contextLogger =
                Utils.createLogger("", "", "", TLEventBusClientTest.class, null, null);
        prefixLookupManager = new PrefixLookupManagerVertex
                .PrefixLookupManagerVertexBuilder(SERVERADDR, PORT, vertx, contextLogger)
                .build().initializeRedisClient().blockingGet();
        opaClient = PowerMockito.mock(TLOpaClient.class);

        ModuleContext moduleContext = ModuleContext.builder().withModuleType("java").build();
        ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .withLogger(contextLogger);
    }

    @Test
    public void lookupPositiveTest() throws Exception {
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

        final AtomicReference<String> failMessage = new AtomicReference<>();

        //test getPrefix with no entries in the table
        CountDownLatch latch1 = new CountDownLatch(1);
        prefixLookupManager
                .getPrefix(app, owner, event)
                .subscribe(
                        prefix -> {
                            failMessage.set("Test for no entries available failed");
                            latch1.countDown();
                        },
                        error -> {
                            Assert.assertNotNull(error);
                            latch1.countDown();
                        });
        latch1.await();

        //test getPrefix with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, "app1:prometheus:event1", "prefixForPrometheus")
                .blockingGet();
        CountDownLatch latch2 = new CountDownLatch(1);
        HeadersInternalRequestHeaderV2 headersInternalRequestHeaderV2 = new HeadersInternalRequestHeaderV2()
                .withEventName(event)
                .withContext(new HeaderContextV2().withAppName(app)
                        .withOwnerId("ownerId"))
                .withContextualOwner("contextualOwner");
        new EventUtils(ctxBuilder)
                .getPrefix(headersInternalRequestHeaderV2, prefixLookupManager, contextLogger)
                .subscribe(
                        prefix -> {
                            Assert.assertEquals("prefixForPrometheus", prefix);
                            Assert.assertEquals(headersInternalRequestHeaderV2.getContext().getOwnerId(), "prometheus");
                            latch2.countDown();
                        },
                        error -> {
                            failMessage.set("Test with owner prometheus failed");
                            latch2.countDown();
                        });
        latch2.await(1, TimeUnit.SECONDS);

        //test getPrefix with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, "app1:tl:event1", "prefix").blockingGet();
        CountDownLatch latch3 = new CountDownLatch(1);
        prefixLookupManager
                .getPrefix(app, owner, event)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals("prefix"));
                            latch3.countDown();
                        },
                        error -> {
                            failMessage.set("Test with owner " + owner + " failed");
                            latch3.countDown();
                        });
        latch3.await();

        if (!Objects.isNull(failMessage.get())) {
            Assert.fail(failMessage.get());
        }
    }

    @Test
    public void lookupMessageHandlerTest() throws Exception {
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


        final AtomicReference<String> failMessage = new AtomicReference<>();

        //test getPrefix with no entries in the table
        CountDownLatch latch1 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            failMessage.set(failMessage.get() + "#" + "Test for no entries available failed");
                            latch1.countDown();
                        },
                        error -> {
                            Assert.assertNotNull(error);
                            latch1.countDown();
                        });
        latch1.await();

        //test getMsgHandlerPrefix() with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app1:prometheus:app1:service:app1:type:v1", "prefixForPrometheus")
                .blockingGet();
        CountDownLatch latch2 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals("prefixForPrometheus"));
                            latch2.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner prometheus failed");
                            latch2.countDown();
                        });
        latch2.await(1, TimeUnit.SECONDS);

        //test getMsgHandlerPrefix() with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app1:tl:app1:service:app1:type:v1", "prefix").blockingGet();
        CountDownLatch latch3 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals("prefix"));
                            latch3.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner " + owner + " failed");
                            latch3.countDown();
                        });
        latch3.await();

        //test getMsgHandlerPrefix() with another owner Pfizer
        CountDownLatch latch4 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals("prefixForPrometheus"));
                            latch4.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner prometheus failed");
                            latch4.countDown();
                        });
        latch2.await(1, TimeUnit.SECONDS);

        if (!Objects.isNull(failMessage.get())) {
            Assert.fail(failMessage.get());
        }
    }

    @Test
    public void lookupDeciderTest() throws Exception {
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

        //test getPrefix with no entries in the table
        CountDownLatch latch1 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            failMessage.set(failMessage.get() + "#" + "Test for no entries available failed");
                            latch1.countDown();
                        },
                        error -> {
                            Assert.assertNotNull(error);
                            latch1.countDown();
                        });
        latch1.await();

        //test getMsgHandlerPrefix() for target decider with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:prometheus:app2:service:app2:type:v1", targetPrefix4Prometheus)
                .blockingGet();
        CountDownLatch latch2 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(targetPrefix4Prometheus));
                            latch2.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner prometheus failed");
                            latch2.countDown();
                        });
        latch2.await(1, TimeUnit.SECONDS);

        //negative test getMsgHandlerPrefix() for default decider with owner prometheus
        CountDownLatch latch3 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider)
                .subscribe(
                        prefix -> {
                            failMessage.set(failMessage.get() + "#" + "Test for no default decider available failed");
                            latch3.countDown();
                        },
                        error -> {
                            Assert.assertNotNull(error);
                            latch3.countDown();
                        });
        latch3.await(1, TimeUnit.SECONDS);


        //positive test getMsgHandlerPrefix() for default decider with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:prometheus:app2:service:*", defaultPrefix4Prometheus)
                .blockingGet();
        CountDownLatch latch4 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(defaultPrefix4Prometheus));
                            latch4.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner prometheus default decider failed");
                            latch4.countDown();
                        });
        latch4.await(1, TimeUnit.SECONDS);

        //positive test getMsgHandlerPrefix() for default decider with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:tl:app2:service:app2:type:v1", targetPrefix4Traclink).blockingGet();
        CountDownLatch latch5 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(targetPrefix4Traclink));
                            latch5.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner " + owner + " failed");
                            latch5.countDown();
                        });
        latch5.await();


        //test getMsgHandlerPrefix() for default decider with owner tl with no default decider defined for tl
        CountDownLatch latch6 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(defaultPrefix4Prometheus));
                            latch6.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner tracelink default decider failed");
                            latch6.countDown();
                        });
        latch6.await(1, TimeUnit.SECONDS);


        //test getMsgHandlerPrefix() for default decider with owner tl that has default decider
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app2:tl:app2:service:*", defaultPrefix4Tracelink).blockingGet();
        CountDownLatch latch7 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageService, "DoesNotExist", isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(defaultPrefix4Tracelink));
                            latch7.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner " + owner + " failed");
                            latch7.countDown();
                        });
        latch7.await();

        //test getMsgHandlerPrefix() for target decider with another owner Pfizer
        CountDownLatch latch8 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, messageType, isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(targetPrefix4Prometheus));
                            latch8.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner prometheus failed");
                            latch8.countDown();
                        });
        latch8.await(1, TimeUnit.SECONDS);

        //test getMsgHandlerPrefix() for default decider with another owner Pfizer
        CountDownLatch latch9 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, "Pfizer", messageService, "DoesNotExist", isDecider)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals(defaultPrefix4Prometheus));
                            latch9.countDown();
                        },
                        error -> {
                            failMessage.set(failMessage.get() + "#" + "Test with owner prometheus failed");
                            latch9.countDown();
                        });
        latch9.await(1, TimeUnit.SECONDS);

        if (!Objects.isNull(failMessage.get())) {
            Assert.fail(failMessage.get());
        }
    }
}
