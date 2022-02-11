package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({TLRedisClientRegistry.class})

public class TLKafkaListClusterSetRedisTest {

    @Test
    public void testStartKafkaListClusterPoller() {
        TLRedisClient client = PowerMockito.mock(TLRedisClient.class);

        TLRedisClientProvider provider = PowerMockito.mock(TLRedisClientProvider.class);
        PowerMockito.when(provider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(client));

        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider()).thenReturn(provider);

        Vertx vertx = PowerMockito.mock(Vertx.class);
        PowerMockito.when(vertx.setPeriodic(anyLong(), any())).thenReturn(0L);
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

        TLKafkaListClusterSetRedis clusterSetRedis = new TLKafkaListClusterSetRedis();
        clusterSetRedis.startKafkaListClusterPoller(vertx, logger);

        Mockito.verify(vertx).setPeriodic(anyLong(), any());
    }
}
