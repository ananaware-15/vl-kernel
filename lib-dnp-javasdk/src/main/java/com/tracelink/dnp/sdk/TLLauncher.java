package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.JavaProxyUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.opus.clustermanager.redis.RedisClusterManager;
import com.tracelink.opus.clustermanager.redis.client.RedisClientConfig;
import com.tracelink.redisclient.impl.TLRedisClientRedissonImpl;
import com.tracelink.redisclient.metrics.RedissonMetricsProxy;
import com.uber.rxdogtag.RxDogTag;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.reactivex.Single;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;
import io.vertx.core.tracelink.TLLauncherInternal;
import io.vertx.micrometer.MicrometerMetricsFactory;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
import org.redisson.api.RedissonClient;

import java.util.concurrent.atomic.AtomicBoolean;

public class TLLauncher extends TLLauncherInternal {
    private static final AtomicBoolean SHUTDOWN_IN_PROGRESS = new AtomicBoolean(false);
    private RedisClusterManager clusterManager;
    private static final Logger LOGGER = LoggerFactory.getLogger(TLLauncher.class);
    private static final String OCM_REDIS_HOST = "ocm-general-ec-redis";

    /**
     * Main entrypoint for program
     *
     * @param args - CLI args
     */
    public static void main(String[] args) {
        RxDogTag.install();
        System.setProperty("vertx.logger-delegate-factory-class-name",
                "io.vertx.core.logging.SLF4JLogDelegateFactory");
        var argsList = Lists.newArrayList(args);
        argsList.add("-cluster");
        new TLLauncher().dispatch(argsList.toArray(new String[0]));
    }

    /**
     * Returns true if the program is being shutdown. False otherwise.
     *
     * @return true if the program is being shutdown. False otherwise.
     */
    public static boolean isShutdownInProgress() {
        return SHUTDOWN_IN_PROGRESS.get();
    }

    public static void setShutdownInProgress() {
        SHUTDOWN_IN_PROGRESS.set(true);
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        options.setEventLoopPoolSize(20);
        super.beforeStartingVertx(options);

        /*
        We need to set the metrics factory explicitly to the one
        from micrometer library (io.vertx.micrometer.impl.VertxMetricsFactoryImpl).
        Otherwise, if there is for example an application that has the DropWizard and Micrometer libraries
        available, Vertex loads factories from both libraries and picks the first one.
        Which happens to be the DropWizard one.
        Causing the io.vertx.micrometer.backends.BackendRegistries not loading the default registry.
        */
        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions();
        vertxPrometheusOptions.setEnabled(true);

        if (PropertiesUtils.isLocalMetrics()) {
            int port = PropertiesUtils.localMetricsPort();
            vertxPrometheusOptions
                    .setStartEmbeddedServer(true)
                    .setEmbeddedServerOptions(new HttpServerOptions().setPort(port))
                    .setEmbeddedServerEndpoint("/metrics");
        }

        MeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(vertxPrometheusOptions)
                        .setJvmMetricsEnabled(true)
                        .setEnabled(true)
                        .setFactory(new MicrometerMetricsFactory(registry));

        // Setup backend registry to use the micrometer metrics options for Vert.x metrics.
        // Needs to be done before creating the Redis client.
        BackendRegistries.setupBackend(micrometerMetricsOptions, registry);

        RedissonClientRegistry.getProvider().getBlockingClient(new TLRedisClientConfig().withOwner("ocm"))
                .flatMap(generalClient ->
                        RedissonClientRegistry.getProvider().getBlockingClient(new TLRedisClientConfig()
                                .withHost(OCM_REDIS_HOST))
                                .map(ocmClient -> Pair.of(generalClient, ocmClient))
                                .onErrorResumeNext(ex -> {
                                    LOGGER.warn("Failed to create Redis client for OCM dedicated instance", ex);
                                    return Single.just(Pair.of(generalClient, null));
                                }))
                .doOnSuccess(clientPair -> {
                    var generalClient = clientPair.getLeft();
                    var ocmClient = clientPair.getRight();

                    var generalRedisClientConfig = RedisClientConfig.getDefaultConfig();
                    var ocmRedisClientConfig = RedisClientConfig.getDefaultConfig().withHost(OCM_REDIS_HOST);

                    // run with default config
                    if (PropertiesUtils.isLocal()) {
                        generalRedisClientConfig.setLocal(true);
                    }

                    // Create general-ec-redis client for OCM
                    RedissonClient theGeneralClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                                    CircuitBreakerProxy.class,
                                    "target",
                                    generalClient,
                                    RedissonClient.class))
                            .getOrElseGet(ex -> {
                                LOGGER.warn(ex.getMessage(), ex);
                                return generalClient;
                            });

                    RedissonClient realGeneralClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                                    RedissonMetricsProxy.class,
                                    "target",
                                    theGeneralClient,
                                    RedissonClient.class))
                            .getOrElseGet(ex -> {
                                LOGGER.warn(ex.getMessage(), ex);
                                return theGeneralClient;
                            });

                    RedissonClient realOcmClient;
                    if (ocmClient != null) {
                        // Create ocm-general-ec-redis client for OCM
                        RedissonClient theOcmClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                                        CircuitBreakerProxy.class,
                                        "target",
                                        ocmClient,
                                        RedissonClient.class))
                                .getOrElseGet(ex -> {
                                    LOGGER.warn(ex.getMessage(), ex);
                                    return ocmClient;
                                });

                        realOcmClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                                        RedissonMetricsProxy.class,
                                        "target",
                                        theOcmClient,
                                        RedissonClient.class))
                                .getOrElseGet(ex -> {
                                    LOGGER.warn(ex.getMessage(), ex);
                                    return theOcmClient;
                                });
                    } else {
                        realOcmClient = null;
                    }

                    this.clusterManager = new RedisClusterManager(
                            realGeneralClient, realOcmClient, generalRedisClientConfig, ocmRedisClientConfig);
                })
                .subscribe(ign -> LOGGER.info("Redis Cluster Manager initialized successfully"),
                        ex -> LOGGER.error("Failed to initialize Redis Cluster Manager: ", ex));

        options.setMetricsOptions(micrometerMetricsOptions)
                .setClusterManager(clusterManager)
                .setHAEnabled(false)
                .setQuorumSize(20);
    }

    @Override
    public void afterStartingVertx(Vertx vertx) {
        VertxInternal vertxInternal = (VertxInternal) vertx;
        if (vertxInternal.haManager() != null) {
            ((VertxInternal) vertx).haManager().stop();
        }
    }

    @Override
    public void afterStoppingVertx() {
        RedissonClientRegistry.getProvider().getTLClient()
                .flatMapCompletable(tlRedissonClient -> ((TLRedisClientRedissonImpl) tlRedissonClient).shutdown())
                .doOnComplete(() -> LOGGER.info("Redis Client shut down successfully"))
                .doOnError(ex -> LOGGER.error("Failed to shut down Redis Client: ", ex))
                .subscribe();
        super.afterStoppingVertx();
    }
}
