package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.factory.InternalElasticsearchClientFactory;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.cluster.health.ClusterHealthStatus;

/**
 * This class is an implementation of {@link HealthCheck} to checks the health of Elasticsearch service.
 */
public class ElasticsearchHealthCheck extends HealthCheck<String> {
    public static final String NAME = "ElasticsearchHealthCheck";
    public static final String PING_RESP = "PONG";
    public static final String CLUSTER_STATUS = "Cluster status is %s";
    public static final String HEALTH_CHECK_STATUS = "ElasticsearchHealthCheck status : {}";
    public static final String ELASTICSEARCH_HEALTH_CHECK_IS_STARTED = "ElasticsearchHealthCheck is started";

    private final ModuleContext moduleContext;
    private final Vertx vertx;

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

        this.moduleContext = moduleContext;
        this.vertx = vertx;
        logger.info(ELASTICSEARCH_HEALTH_CHECK_IS_STARTED);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return promise -> Try.run(() ->
                        new InternalElasticsearchClientFactory(this.logger, this.vertx, this.moduleContext)
                                .getRxClient()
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
                                .doOnError(promise::fail)
                                .subscribeOn(Schedulers.io())
                                .subscribe())
                .onFailure(promise::fail);
    }
}
