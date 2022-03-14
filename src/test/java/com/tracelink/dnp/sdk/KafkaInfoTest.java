package com.tracelink.dnp.sdk;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverImpl;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.kafka.client.util.TLSystemUtils;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*", "javax.crypto.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TLSystemUtils.class, MPFConfigRetrieverRegistry.class, RedisEnvironment.class})
public class KafkaInfoTest {
    private static final String LOCALHOST = "127.0.0.1:9092";
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static Vertx vertx;

    @BeforeClass
    public static void before() throws Exception {
        vertx = mock(Vertx.class);
        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
    }

    @Before
    public void beforeEach() {
        mockStatic(RedisEnvironment.class);
        when(RedisEnvironment.getRedisAddr()).thenReturn(SERVERADDR);
        when(RedisEnvironment.getRedisPort()).thenReturn(PORT);
    }

    @Test
    public void testBootstrapAddressForLocalSuccess() {

        mockStatic(TLSystemUtils.class);
        when(TLSystemUtils.getSystemEnvKafkaClusterName()).thenReturn(LOCALHOST);

        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        MPFConfigRetrieverImpl mpfConfigRetriever = new MPFConfigRetrieverImpl(vertx, ModuleContext.builder().build());
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);
        MPFConfigRetrieverRegistry.getInstance()
                .getTlMpfConfigRetriever()
                .getKafkaBootstrapServerAddress()
                .test()
                .assertResult(LOCALHOST)
                .assertNoErrors();

    }

    @Test
    //TODO: Check it passes when addressed is returned successfully when run remotely
    public void testBootstrapAddressForClusterSuccess() {
    }

    @Test
    //TODO: Mock the redis client and test scenario when address is not returned.
    public void testBootstrapAddressClusterFailure() {

    }
}
