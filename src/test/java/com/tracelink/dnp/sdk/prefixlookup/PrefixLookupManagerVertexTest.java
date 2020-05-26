package com.tracelink.dnp.sdk.prefixlookup;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.eventClient.TLEventBusClientTest;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.impl.TLRedisClientVertxImpl;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 *  The class for PrefixLookupManagerVertex
 */
public class PrefixLookupManagerVertexTest {
    private static PrefixLookupManager prefixLookupManager;
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTERING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static Vertx vertx;

    @BeforeClass
    public static void before() throws Exception {
        vertx = Vertx.vertx();
        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
        ContextLogger contextLogger =
                Utils.createLogger(vertx, "", "", "", TLEventBusClientTest.class, null, null);
        prefixLookupManager = new PrefixLookupManagerVertex
                .PrefixLookupManagerVertexBuilder(SERVERADDR, PORT, vertx, contextLogger)
                .build().initializeRedisClient().blockingGet();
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
        prefixLookupManager
                .getPrefix(app, owner, event)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals("prefixForPrometheus"));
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
    public void lookupMessageHandlerPositiveTest() throws Exception {
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        String app = "app1";
        String owner = "tl";
        String messageHandler = "app1:service:app1:type:v1";

        final AtomicReference<String> failMessage = new AtomicReference<>();

        //test getPrefix with no entries in the table
        CountDownLatch latch1 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageHandler)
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

        //test getMsgHandlerPrefix() with owner prometheus
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app1:prometheus:app1:service:app1:type:v1", "prefixForPrometheus")
                .blockingGet();
        CountDownLatch latch2 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageHandler)
                .subscribe(
                        prefix -> {
                            Assert.assertTrue(prefix.equals("prefixForPrometheus"));
                            latch2.countDown();
                        },
                        error -> {
                            failMessage.set("Test with owner prometheus failed");
                            latch2.countDown();
                        });
        latch2.await(1, TimeUnit.SECONDS);

        //test getMsgHandlerPrefix() with owner tl
        redisClient.rxSetHashWithKeyValue(REDIS_MESSAGE_ROUTERING_HASH, "app1:tl:app1:service:app1:type:v1", "prefix").blockingGet();
        CountDownLatch latch3 = new CountDownLatch(1);
        prefixLookupManager
                .getMsgHandlerPrefix(app, owner, messageHandler)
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
}
