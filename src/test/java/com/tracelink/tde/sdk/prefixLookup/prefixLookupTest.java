package com.tracelink.tde.sdk.prefixLookup;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.redisclient.TLRedisClient;
import com.tracelink.redisclient.api.RedisClient;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.sdk.utils.PrefixLookupManagerVertex;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;

public class prefixLookupTest {
    private static PrefixLookupManager prefixLookupManager;
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;

    @BeforeClass
    public static void before() throws Exception{

        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
        prefixLookupManager = new PrefixLookupManagerVertex
                .PrefixLookupManagerVertexBuilder(SERVERADDR, PORT, Vertx.vertx())
                .build();
    }
    @Test
    public void lookupPostiveTest() throws Exception{
        RedisClient redisClient = TLRedisClient.builder(Vertx.vertx())
                .withHost(SERVERADDR)
                .withPort(PORT)
                .withDatabase(1)
                .build()
                .rxInit()
                .blockingGet();

        redisClient.rxSetKey("app1:tl:demo:hello-request:v1", "prefix").blockingGet();

        CountDownLatch latch = new CountDownLatch(1);
        prefixLookupManager.getPrefix("app1", "tl", "demo:hello-request:v1")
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
