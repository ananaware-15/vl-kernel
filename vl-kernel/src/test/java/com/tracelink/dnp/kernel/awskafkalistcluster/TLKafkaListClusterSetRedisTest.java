package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.testutils.MockUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;

public class TLKafkaListClusterSetRedisTest {

    @Test
    public void testStartKafkaListClusterPoller() {
        MockUtils.runWithMockedStatic(TLRedisClientRegistry.class, (registryMock) -> {
            TLRedisClient client = Mockito.mock(TLRedisClient.class);
            Mockito.when(client.rxSetHashWithKeyValue(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                    .thenReturn(Single.just("Success"));

            TLRedisClientProvider provider = Mockito.mock(TLRedisClientProvider.class);
            Mockito.when(provider.getClient(any(TLRedisClientConfig.class))).thenReturn(Single.just(client));

            registryMock.when(TLRedisClientRegistry::getProvider).thenReturn(provider);

            try (MockedConstruction<AWSKafkaUtil> awsKafkaUtilMockedConstruction =
                         Mockito.mockConstruction(AWSKafkaUtil.class, (mock, mockContext) -> {
                             Mockito.when(mock.refreshBootstrapServerAddresses()).thenReturn(Single.just("bootstrapAddress"));
                         })) {
                Vertx vertx = Mockito.mock(Vertx.class);
                Mockito.when(vertx.setPeriodic(anyLong(), any())).thenReturn(0L);
                ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

                TLKafkaListClusterSetRedis clusterSetRedis = new TLKafkaListClusterSetRedis();
                clusterSetRedis.startKafkaListClusterPoller(vertx, logger);

                assertThat(awsKafkaUtilMockedConstruction.constructed().size(), is(1));
                Mockito.verify(vertx).setPeriodic(anyLong(), any());
                Mockito.verify(awsKafkaUtilMockedConstruction.constructed().get(0), Mockito.atLeastOnce()).refreshBootstrapServerAddresses();
                Mockito.verify(client, Mockito.atLeastOnce()).rxSetHashWithKeyValue(anyString(), anyString(), anyString(), any(ContextLogger.class));
            }
        });
    }
}
