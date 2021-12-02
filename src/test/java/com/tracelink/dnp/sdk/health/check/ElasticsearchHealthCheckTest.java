package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.factory.InternalElasticsearchClientFactory;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.utils.LocalFileSystem;
import com.tracelink.dnp.utils.functional.Try;
import io.reactiverse.elasticsearch.client.reactivex.ClusterClient;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.Single;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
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
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DefaultMetricRegistry.class, ElasticsearchHealthCheck.class})
public class ElasticsearchHealthCheckTest {
    private static final Vertx vertx = mock(Vertx.class);

    private final ContextLogger contextLogger = UnitTestUtils.createUnitTestLogger(ElasticsearchHealthCheckTest.class);
    private final ModuleContext moduleContext = mock(ModuleContext.class);
    private final InternalElasticsearchClientFactory internalElasticsearchClientFactory = mock(InternalElasticsearchClientFactory.class);
    private final RestHighLevelClient restHighLevelClient = mock(RestHighLevelClient.class);

    private ElasticsearchHealthCheck elasticsearchHealthCheck;

    /**
     * To prepare mock objects for all UTs in once
     */
    @BeforeClass
    public static void beforeAll() {
        io.vertx.core.Vertx delegate = PowerMockito.mock(io.vertx.core.Vertx.class);
        when(delegate.fileSystem()).thenReturn(new LocalFileSystem());
        when(vertx.getDelegate()).thenReturn(delegate);
        VertxUtils.getInstance().init(vertx);
    }

    /**
     * To prepare mock objects for each UT
     */
    @Before
    public void beforeEach() throws Exception {
        MetricTestUtils.setupRegistry();

        when(internalElasticsearchClientFactory.getRxClient()).thenReturn(restHighLevelClient);
        PowerMockito.whenNew(InternalElasticsearchClientFactory.class)
                .withArguments(contextLogger, vertx, moduleContext)
                .thenReturn(internalElasticsearchClientFactory);

        when(restHighLevelClient.cluster()).thenReturn(mock(ClusterClient.class));

        elasticsearchHealthCheck = new ElasticsearchHealthCheck(vertx, contextLogger, moduleContext);
    }

    /**
     * To Unit Test a positive case
     * when Elasticsearch cluster / service returns green (Up) status
     */
    @Test
    public void testHealthy() {
        Mockito.when(restHighLevelClient.cluster()
                        .rxHealthAsync(Mockito.any(ClusterHealthRequest.class), Mockito.any(RequestOptions.class)))
                .thenReturn(Single.just(TestDataGenerator.prepareClusterHealthResponseWithStatus(ClusterHealthStatus.GREEN)));
        assertThat(this.checkHealth(), is(ElasticsearchHealthCheck.PING_RESP));
    }

    /**
     * To Unit Test a negative case
     * when Elasticsearch cluster / service returns red (down) status
     */
    @Test(expected = Exception.class)
    public void testUnhealthy_basedOnESClusterStatus() {
        Mockito.when(restHighLevelClient.cluster()
                        .rxHealthAsync(Mockito.any(ClusterHealthRequest.class), Mockito.any(RequestOptions.class)))
                .thenReturn(Single.just(TestDataGenerator.prepareClusterHealthResponseWithStatus(ClusterHealthStatus.RED)));
        this.checkHealth();
    }

    /**
     * To Unit Test a negative case
     * when Elasticsearch cluster / service throws exception due to its unavailability
     */
    @Test(expected = Exception.class)
    public void testUnhealthy_basedOnESClusterThrowException() {
        Mockito.when(restHighLevelClient.cluster()
                        .rxHealthAsync(Mockito.any(ClusterHealthRequest.class), Mockito.any(RequestOptions.class)))
                .thenThrow(new Exception("Elasticsearch cluster is not available"));
        this.checkHealth();
    }

    /**
     * To call the health check
     */
    private String checkHealth() {
        Promise<String> promiseResult = Promise.promise();
        Try.run(() -> elasticsearchHealthCheck.getCheckCommand().handle(promiseResult)).onFailure(promiseResult::tryFail);
        return promiseResult.future().toCompletionStage().toCompletableFuture().join();
    }

    /**
     * This is a private nested class to prepare test data
     */
    private static class TestDataGenerator {

        /**
         * To prepare cluster health mock response with health status
         *
         * @param status : Cluster Health Status
         * @return ClusterHealthResponse : Mock Response
         */
        static ClusterHealthResponse prepareClusterHealthResponseWithStatus(ClusterHealthStatus status) {
            ClusterHealthResponse clusterHealthResponse = new ClusterHealthResponse();
            clusterHealthResponse.setStatus(status);
            return clusterHealthResponse;
        }
    }

}
