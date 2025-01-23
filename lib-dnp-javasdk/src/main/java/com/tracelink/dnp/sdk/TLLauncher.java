package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedissonClient;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.opus.clustermanager.redis.RedisClusterManager;
import com.tracelink.opus.clustermanager.redis.client.RedisClientConfig;
import com.uber.rxdogtag.RxDogTag;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;
import io.vertx.core.tracelink.TLLauncherInternal;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import org.redisson.api.RedissonClient;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;

public class TLLauncher extends TLLauncherInternal {
    private static final AtomicBoolean SHUTDOWN_IN_PROGRESS = new AtomicBoolean(false);
    private RedisClusterManager clusterManager;
    private static final Logger LOGGER = LoggerFactory.getLogger(TLLauncher.class);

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

        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(vertxPrometheusOptions)
                        .setJvmMetricsEnabled(true)
                        .setEnabled(true);
        micrometerMetricsOptions.setFactory(new VertxMetricsFactoryImpl());

        // Setup backend registry to use the micrometer metrics options for Vert.x metrics.
        // Needs to be done before creating the Redis client.
        BackendRegistries.setupBackend(micrometerMetricsOptions);

        RedissonClientRegistry.getProvider().getBlockingClient()
                .doOnSuccess(client -> {
                    var redisClientConfig = RedisClientConfig.getDefaultConfig();
                    // run with default config
                    if (PropertiesUtils.isLocal()) {
                        redisClientConfig.setLocal(true);
                    }
                    RedissonClient theClient = client;
                    try {
                        // RedisClusterManager expects/requires a pure RedissonClient instance, not a proxy
                        InvocationHandler handler = Proxy.getInvocationHandler(client);
                        Field field = CircuitBreakerProxy.class.getDeclaredField("target");
                        field.setAccessible(true);
                        theClient = (RedissonClient) field.get(handler);
                    } catch (NoSuchFieldException | IllegalAccessException ex) {
                        LOGGER.warn("Failed to retrieve RedissonClient from CircuitBreakerProxy", ex);
                    }
                    this.clusterManager = new RedisClusterManager(theClient, redisClientConfig);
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
        LOGGER.info("Executing afterStoppingVertx");
        RedissonClientRegistry.getProvider().getTLClient()
                .flatMapCompletable(TLRedissonClient::shutdown)
                .doOnComplete(() -> LOGGER.info("afterStoppingVertx Redis Client shut down successfully"))
                .doOnError(ex -> LOGGER.error("afterStoppingVertx Failed to shut down Redis Client: ", ex))
                .subscribe();
        super.afterStoppingVertx();
    }
}
