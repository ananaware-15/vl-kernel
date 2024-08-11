package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;

import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.opus.clustermanager.redis.RedisClusterManager;
import com.tracelink.opus.clustermanager.redis.client.RedisClientConfig;
import com.tracelink.redisclient.utils.RedisEnvironment;
import com.uber.rxdogtag.RxDogTag;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;
import io.vertx.core.tracelink.TLLauncherInternal;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import org.redisson.Redisson;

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
        RedissonClientRegistry.getProvider().getBlockingClient(new TLRedisClientConfig())
                .flatMap(client -> {
                    var redissonBlockingClient = (Redisson) client;
                    if (PropertiesUtils.isLocal()) {
                        var redisClientConfig = RedisClientConfig.getDefaultConfig();
                        redisClientConfig.setLocal(true);
                        this.clusterManager = new RedisClusterManager(redissonBlockingClient, redisClientConfig);
                    } else { // run with default config
                        this.clusterManager = new RedisClusterManager(redissonBlockingClient);
                    }
                    return Single.just(client);
                })
                .flatMapCompletable(client -> {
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

                    options.setMetricsOptions(micrometerMetricsOptions)
                            .setClusterManager(clusterManager)
                            .setHAEnabled(false)
                            .setQuorumSize(20);
                    return Completable.complete();
                })
                .subscribe(() -> LOGGER.info("Redis Cluster Manager initialized successfully"),
                        ex -> LOGGER.error("Failed to initialize Redis Cluster Manager: ", ex));


    }

    @Override
    public void afterStartingVertx(Vertx vertx) {
        ((VertxInternal) vertx).haManager().stop();
    }
}
