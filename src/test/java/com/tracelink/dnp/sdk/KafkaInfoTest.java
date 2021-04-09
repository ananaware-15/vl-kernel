package com.tracelink.dnp.sdk;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverImpl;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.kafka.client.util.TLSystemUtils;
import io.vertx.reactivex.core.Vertx;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.net.ssl.*", "javax.crypto.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TLSystemUtils.class, MPFConfigRetrieverRegistry.class})
public class KafkaInfoTest {
    private static final String LOCALHOST = "127.0.0.1:9092";
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTERING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static final String KEY_NOT_FOUND_ERROR = "Key not found";
    private static Vertx vertx;
    private static final String KAFKA_INFO = "KAFKA_INFO";
    private static final String BOOTSTRAP_SERVER_ADDRESS = "bootstrapserveraddress";
    private static final String ADDRESS = "b1:3422:aws";



    @BeforeClass
    public static void before() throws Exception {
        vertx = mock(Vertx.class);
        RedisServer redisServer = RedisServer.newRedisServer(PORT);
        redisServer.start();
    }

    @Test
    public void testBootstrapAddressForLocalSuccess() {

        PowerMockito.mockStatic(TLSystemUtils.class);
        when(TLSystemUtils.getSystemEnvKafkaClusterName()).thenReturn(LOCALHOST);
        //RedisWrapper redisWrapper = mock(RedisWrapper.class);
        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = PowerMockito.mock(MPFConfigRetrieverRegistry.class);
        PowerMockito.mockStatic(MPFConfigRetrieverRegistry.class);
        Mockito.when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);
        MPFConfigRetrieverImpl mpfConfigRetriever = new MPFConfigRetrieverImpl(SERVERADDR, PORT, vertx);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);


        //Whitebox.setInternalState(mpfConfigRetriever, "redisWrapper", PowerMockito.mock(RedisWrapper.class));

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
