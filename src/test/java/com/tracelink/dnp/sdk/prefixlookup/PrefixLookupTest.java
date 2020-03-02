package com.tracelink.dnp.sdk.prefixLookup;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.eventClient.TLEventBusClientTest;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.impl.TLRedisClientVertxImpl;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;

public class PrefixLookupTest {
    private static PrefixLookupManager prefixLookupManager;
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static Vertx vertx;

    @BeforeClass
    public static void before() throws Exception{
        vertx = Vertx.vertx();
        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
        ContextLogger contextLogger =
                Utils.createLogger(vertx, "", "", "", TLEventBusClientTest.class, null);
        prefixLookupManager = new PrefixLookupManagerVertex
                .PrefixLookupManagerVertexBuilder(SERVERADDR, PORT, vertx, contextLogger)
                .build().initializeRedisClient().blockingGet();

    }
    @Test
    public void lookupPostiveTest() throws Exception{
        TLRedisClient redisClient = TLRedisClientVertxImpl.builder(vertx)
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, "app1:tl:event1", "prefix").blockingGet();

        CountDownLatch latch = new CountDownLatch(1);
        prefixLookupManager
                .getPrefix("app1", "tl", "event1")
                .subscribe(
                prefix -> {
                    Assert.assertTrue(prefix.equals("prefix"));
                    latch.countDown();
                },
                error -> {
                    Assert.fail();
                    latch.countDown();
                });
        latch.await();
    }
}
