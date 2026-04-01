package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.worldview.rx.LakehouseClientRxImpl;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLPool;
import io.vertx.sqlclient.PoolOptions;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

/**
 * Unit test for {@link LakehouseClientRxFactory}.
 */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({
        "javax.management.*",
        "javax.net.ssl.*",
        "com.sun.org.apache.xerces.*",
        "javax.xml.*",
        "org.xml.*"
})
@PrepareForTest({MySQLPool.class})
public class LakehouseClientRxFactoryTest {

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private DnpContextRx dnpContextRx;

    @Mock
    private io.vertx.reactivex.core.Vertx vertx;

    @Mock
    private Vertx coreVertx;

    @Mock
    private MySQLPool mysqlPool;

    private LakehouseClientRxFactory factory;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);

        factory = new LakehouseClientRxFactory(contextLogger, dnpContextRx);

        PowerMockito.mockStatic(MySQLPool.class);

        Mockito.when(vertx.getDelegate()).thenReturn(coreVertx);
    }

    @Test
    public void testCreateClient_withVertx_shouldCreateClientUsingMockedPool() {

        PowerMockito.when(
                MySQLPool.pool(
                        any(Vertx.class),
                        any(MySQLConnectOptions.class),
                        any(PoolOptions.class)
                )
        ).thenReturn(mysqlPool);

        LakehouseClientRxImpl client =
                factory.createClient(
                        vertx,
                        "localhost",
                        9030,
                        "root",
                        "password"
                );

        assertNotNull(client);
        assertTrue(client instanceof LakehouseClientRxImpl);

        verifyStatic(MySQLPool.class, times(1));
        MySQLPool.pool(
                any(Vertx.class),
                any(MySQLConnectOptions.class),
                any(PoolOptions.class)
        );
    }
}
