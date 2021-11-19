package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.factory.InternalElasticsearchClientFactory;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.concurrent.CountDownLatch;


public class ElasticsearchHealthCheck extends HealthCheck<String> {
    public static final String NAME = "ElasticsearchHealthCheck";
    private final CountDownLatch initLatch = new CountDownLatch(1);
    private RestHighLevelClient restHighLevelClient;

    /**
     * Constructor for S3 health check.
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

        setElasticsearchClient(new InternalElasticsearchClientFactory(logger, vertx, moduleContext).getClient());

    }

    private void setElasticsearchClient(RestHighLevelClient client) {
        this.restHighLevelClient = client;
        logger.info("Acquired Elasticsearch RestHighLevelClientfor health check");
        initLatch.countDown();
    }

    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return null;
    }
}
