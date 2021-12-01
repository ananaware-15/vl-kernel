package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.factory.InternalElasticsearchClientFactory;
import com.tracelink.dnp.utils.functional.Try;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.cluster.health.ClusterHealthStatus;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * This class is an implementation of {@link HealthCheck} to checks the health of Elasticsearch service.
 */
public class ElasticsearchHealthCheck extends HealthCheck<String> {
    public static final String NAME = "ElasticsearchHealthCheck";
    public static final String PING_RESP = "PONG";
    public static final String ACQUIRED_ELASTICSEARCH_RX_CLIENT =
            "Acquired Elasticsearch Rx Client for the health check";
    public static final String CLUSTER_STATUS = "Cluster status is %s";
    public static final String ELASTICSEARCH_RX_CLIENT_IS_NOT_INITIALIZED =
            "Elasticsearch Rx Client is not initialized";
    public static final String HEALTH_CHECK_STATUS = "ElasticsearchHealthCheck status : {}";

    private final CountDownLatch initLatch = new CountDownLatch(1);

    private RestHighLevelClient restHighLevelClient;

    /**
     * To construct an Elasticsearch health check object
     *
     * @param vertx         Vertx instance
     * @param logger        contextLogger
     * @param moduleContext Module context
     */
    public ElasticsearchHealthCheck(Vertx vertx, ContextLogger logger, ModuleContext moduleContext) {
        super(new HealthCheck.HealthCheckConfigs<>()
                .withName(NAME)
                .withVertx(vertx.getDelegate())
                .withMillisecondsFrequency(60000L)
                .withLogger(logger));

        this.setElasticsearchClient(new InternalElasticsearchClientFactory(logger, vertx, moduleContext).getRxClient());
    }

    /**
     * Setter for {@link RestHighLevelClient}
     *
     * @param restHighLevelClient : Elasticsearch Rx Client
     */
    private void setElasticsearchClient(RestHighLevelClient restHighLevelClient) {
        if (Objects.nonNull(restHighLevelClient)) {
            this.restHighLevelClient = restHighLevelClient;
            logger.info(ACQUIRED_ELASTICSEARCH_RX_CLIENT);
            initLatch.countDown();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return promise -> Try.run(() -> {
            if (initLatch.await(5, TimeUnit.SECONDS)) {
                restHighLevelClient
                        .cluster()
                        .rxHealthAsync(new ClusterHealthRequest(), RequestOptions.DEFAULT)
                        .doOnSuccess(clusterHealthResponse -> {
                            ClusterHealthStatus clusterHealthStatus = clusterHealthResponse.getStatus();
                            logger.debug(HEALTH_CHECK_STATUS, clusterHealthStatus.toString());
                            if (clusterHealthStatus == ClusterHealthStatus.RED) {
                                promise.fail(String.format(CLUSTER_STATUS, ClusterHealthStatus.RED));
                            } else {
                                promise.complete(PING_RESP);
                            }
                        })
                        .doOnError(ex -> promise.fail(ex.getLocalizedMessage()))
                        .subscribeOn(Schedulers.io())
                        .subscribe();
            } else {
                promise.fail(ELASTICSEARCH_RX_CLIENT_IS_NOT_INITIALIZED);
            }
        }).onFailure(ex -> promise.fail(ex.getLocalizedMessage()));
    }
}
