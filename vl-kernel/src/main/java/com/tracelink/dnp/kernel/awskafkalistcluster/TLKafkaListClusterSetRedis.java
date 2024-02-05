package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

public class TLKafkaListClusterSetRedis {

    private static final String REDIS_KAFKA_HASH = "KAFKA_INFO";
    private static final String REDIS_KAFKA_SUB_KEY = "bootstrapserveraddress";
    private static final Long KAFKA_LIST_CLUSTER_POLLING_TIME = 600000L;

    /**
     * Function for listing kafka clusters on periodic poller and storing the updates in redis
     *
     * @param vertx  Vertx instance
     * @param logger ContextLogger
     */
    public void startKafkaListClusterPoller(Vertx vertx, ContextLogger logger) {
        TLRedisClientConfig redisClientConfig = new TLRedisClientConfig()
                .withVertx(vertx)
                .withLogger(logger);

        TLRedisClientRegistry.getProvider().getClient(redisClientConfig)
                .doOnSuccess(tlRedisClient -> {
                    vertx.setPeriodic(KAFKA_LIST_CLUSTER_POLLING_TIME,
                            ar -> periodicPollAwsListKafkaCluster(logger, tlRedisClient)
                                    .subscribe());
                    periodicPollAwsListKafkaCluster(logger, tlRedisClient).subscribe();
                })
                .doOnError(err -> logger.error("Failed to initialize Redis Client"))
                .subscribe();
    }

    private Single<String> periodicPollAwsListKafkaCluster(ContextLogger logger, TLRedisClient redisClient) {
        return new AWSKafkaUtil(logger).refreshBootstrapServerAddresses()
                .doOnSuccess(address -> logger.info("List of cluster addresses: {}", address))
                .flatMap(address -> redisClient
                        .rxSetHashWithKeyValue(REDIS_KAFKA_HASH, REDIS_KAFKA_SUB_KEY, address, logger))
                .doOnSuccess(response -> logger.info("REDIS_KAFKA_HASH: {} updated ? {}", REDIS_KAFKA_HASH,
                        response));
    }
}
