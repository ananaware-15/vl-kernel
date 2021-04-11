package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.impl.TLRedisClientLettuceImpl;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Single;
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
     * @return Result of the periodic poller
     */
    public Single<String> listKafkaClusterAndSetBootStrapAddress() {
        vertx.setPeriodic(KAFKA_LIST_CLUSTER_POLLING_TIME, ar -> periodicPollAwsListKafkaCluster()
                .subscribe());
        return periodicPollAwsListKafkaCluster();
    }

    private Single<String> periodicPollAwsListKafkaCluster() {
        return awsKafkaInstance.refreshBootstrapServerAddresses()
                .doOnSuccess(address -> logger.info("List of cluster addresses: {}", address))
                .flatMap(this::setUpRedisTable);
    }

    private Single<String> setUpRedisTable(String address) {
        return redisClient.rxSetHashWithKeyValue(REDIS_KAFKA_HASH, REDIS_KAFKA_SUB_KEY, address)
                .doOnSuccess(response -> logger.info("REDIS_KAFKA_HASH: {} updated ? {}", REDIS_KAFKA_HASH,
                        response));
    }
}
