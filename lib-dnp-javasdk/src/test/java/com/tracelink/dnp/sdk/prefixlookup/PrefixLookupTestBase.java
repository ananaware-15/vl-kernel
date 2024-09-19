package com.tracelink.dnp.sdk.prefixlookup;

import com.github.fppt.jedismock.RedisServer;
import com.github.fppt.jedismock.operations.server.MockExecutor;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.server.ServiceOptions;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import org.apache.commons.lang3.RandomUtils;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;

public class PrefixLookupTestBase {

    protected static RedisServer redisServer;
    private static final int PORT = 6379;

    @BeforeClass
    public static void beforeAll() throws IOException {
        TestUtils.setupMicrometerMetrics();
        VertxHelper.init();

        var serviceOptions = ServiceOptions.withInterceptor((state, name, params) -> {
            if ("wait".equalsIgnoreCase(name)) {
                return Response.integer(1);
            } else {
                return MockExecutor.proceed(state, name, params);
            }
        });

        redisServer = RedisServer.newRedisServer(PORT).setOptions(serviceOptions).start();
        System.out.printf("** Started Redis server at %s:%d\n", redisServer.getHost(), redisServer.getBindPort());
    }

    @AfterClass
    public static void afterAll() {
        VertxHelper.close();
        try {
            System.out.printf("** Stopping Redis server at %s:%d\n", redisServer.getHost(), redisServer.getBindPort());
            redisServer.stop();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
