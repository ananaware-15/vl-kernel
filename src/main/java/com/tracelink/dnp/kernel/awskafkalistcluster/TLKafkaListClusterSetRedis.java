package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.impl.TLRedisClientLettuceImpl;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

public class TLKafkaListClusterSetRedis {

    private static final String REDIS_KAFKA_HASH = "KAFKA_INFO";
    private static final String REDIS_KAFKA_SUB_KEY = "bootstrapserveraddress";
    private static final Long KAFKA_LIST_CLUSTER_POLLING_TIME = 600000L;
    private AWSKafkaUtil awsKafkaInstance;
    private TLRedisClient redisClient;
    private ContextLogger logger;
    private Vertx vertx;

    /**
     * Constructor for Setting up operation for listing kafka clusters and saving the bootstrap addresses in Redis
     * table
     *
     * @param vertx  Vertx instance
     * @param logger logger
     */
    public TLKafkaListClusterSetRedis(Vertx vertx, ContextLogger logger) {
        this.vertx = vertx;
        this.logger = logger;
        this.awsKafkaInstance = new AWSKafkaUtil(logger);
        this.redisClient = TLRedisClientLettuceImpl.builder()
                .withHost(RedisEnvironment.getRedisAddr())
                .withPort(RedisEnvironment.getRedisPort())
                .withDatabase(1)
                .build()
                .initializeLettuce();
    }

    /**
     * Sets up a periodic poller to list kafka cluster from AWS
     */
    public void listKafkaClusterAndSetBootStrapAddress() {
        periodicPollAwsListKafkaCluster().blockingAwait();
        vertx.setPeriodic(KAFKA_LIST_CLUSTER_POLLING_TIME, ar -> periodicPollAwsListKafkaCluster().blockingAwait());
    }

    private Completable periodicPollAwsListKafkaCluster() {
        return awsKafkaInstance.refreshBootstrapServerAddresses()
                .doOnSuccess(address -> logger.info("List of cluster addresses: {}", address))
                .flatMapCompletable(this::setUpRedisTable);
    }

    private Completable setUpRedisTable(String address) {
        return Completable.fromSingle(redisClient.rxSetHashWithKeyValue(REDIS_KAFKA_HASH, REDIS_KAFKA_SUB_KEY, address)
                .doOnSuccess(response -> logger.info("REDIS_KAFKA_HASH: {} updated ? {}", REDIS_KAFKA_HASH,
                        response)));
    }
}
