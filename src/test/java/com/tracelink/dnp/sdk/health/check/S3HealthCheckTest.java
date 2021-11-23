package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.utils.LocalFileSystem;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Unit test class for the {@link S3HealthCheck} class
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DefaultMetricRegistry.class})
public class S3HealthCheckTest {

    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(RedisHealthCheckTest.class);

    private S3HealthCheck s3HealthCheck;

    private static final Vertx vertx = mock(Vertx.class);
    private final S3ClientRx s3ClientRx = Mockito.mock(S3ClientRx.class);
    private final WorldviewClientRx worldviewClientRx = Mockito.mock(WorldviewClientRx.class);

    /**
     * To prepare test data for all UTs in once
     */
    @BeforeClass
    public static void beforeAll() {
        io.vertx.core.Vertx delegate = PowerMockito.mock(io.vertx.core.Vertx.class);
        when(delegate.fileSystem()).thenReturn(new LocalFileSystem());
        when(vertx.getDelegate()).thenReturn(delegate);
        VertxUtils.getInstance().init(vertx);
    }

    /**
     * To prepare test data for each UT
     */
    @Before
    public void beforeEach() {
        MetricTestUtils.setupRegistry();

        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRxImpl.class);
        Mockito.doReturn(worldviewClientRx).when(dnpContextRx).worldview();
        Mockito.doReturn(s3ClientRx).when(worldviewClientRx).s3();

        s3HealthCheck = new S3HealthCheck(vertx, LOGGER, dnpContextRx);
    }

    /**
     * To test the S3 Health - Positive Case
     */
    @Test
    public void testHealthy() {
        Mockito.when(s3ClientRx.doesObjectExist(any(), any())).thenReturn(Single.just(true));
        assertThat(this.checkHealth(), is(S3HealthCheck.PING_RESP));
    }

    /**
     * To test the S3 Health - Negative Case
     */
    @Test(expected = Exception.class)
    public void testUnhealthy() {
        Mockito.when(s3ClientRx.doesObjectExist(any(), any())).thenReturn(Single.error(new Exception()));
        this.checkHealth();
    }

    /**
     * Utility method to check S3 Health
     */
    private String checkHealth() {
        Promise<String> promiseResult = Promise.promise();
        Try.run(() -> s3HealthCheck.getCheckCommand().handle(promiseResult)).onFailure(promiseResult::tryFail);
        return promiseResult.future().toCompletionStage().toCompletableFuture().join();
    }
}
