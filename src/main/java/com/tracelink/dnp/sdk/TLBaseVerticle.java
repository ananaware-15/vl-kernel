package com.tracelink.dnp.sdk;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


public abstract class TLBaseVerticle extends AbstractVerticle {

    public static final String LOCAL_CONFIG_NAME = "localConfig.json";

    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
    protected static ContextLogger baseLogger;
    protected ExecutorService threadPool;
    // A thread pool to handle non-reactive message handlers
    protected ExecutorService messageHandlersThreadPool;

    protected abstract String getVerticleName();

    protected String getFQNVerticle() {
        return String.format("%s:%s", namespace, getVerticleName());
    }

    /**
     * Entry point for Verticle
     *
     * @return Completable
     */
    @Override
    public Completable rxStart() {
        return startupRoutine()
                .doOnComplete(() -> baseLogger.info("Completed start up routine"))
                .doOnError(ex -> baseLogger.error("Failed to start module ! ", ex))
                // if there is an error starting the app, call rxStop
                .onErrorResumeNext(ex -> rxStop())
                .onErrorComplete();
    }

    /**
     * Helper function to start the module
     *
     * @return Completable
     */
    private Completable startupRoutine() {

        // Create PrefixLookupManager and AWS client
        // To disable routing if people set both isLocal and disableRouting as true
        isLocal = propertiesUtils.isLocal();
        disableRouting = propertiesUtils.disableRouting();
        vertxContext = vertx.getOrCreateContext();
        config = vertxContext.config();
        loadLocalConfig();

        ModuleContext.initialize(config);

        baseLogger = Utils.createStartUpLogger(vertx, "default", "startup", "prometheus", this.getClass(), null);
        baseLogger.info("Loaded config: {}", config.toString());

        baseLogger.info(String.format("Library SDK Version: %s",
                TLBaseVerticle.class.getPackage().getImplementationVersion())
        );

        setupThreadPools();

        TLThreadHelper.setVertxEventLoopScheduler(RxHelper.scheduler(vertx.getDelegate()));
        TLThreadHelper.setThreadPoolExecutorService(threadPool);

        // create worker scheduler
        RxJavaPlugins.setComputationSchedulerHandler(scheduler -> TLThreadHelper.getVertxEventLoopScheduler());
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> TLThreadHelper.getVertxThreadPoolScheduler());

        if (isLocal && disableRouting) {
            return postBuildLookupMgrStage();
        } else {
            return registerPrefixLookupManager()
                    .flatMapCompletable(lookupManager -> postBuildLookupMgrStage());
        }
    }

    private static final int DEFAULT_POOL_SIZE = 20;

    /**
     * Method to setup thread pool to execute event handlers and message handlers
     * By default event handlers and message handlers will use the same pool,
     * but it can be configured to use different pool
     * TODO: Use singleton for thread pools, otherwise each module will create separate thread pools
     */
    protected void setupThreadPools() {
        var threadPoolSize = Integer.parseInt(config.getString("threadPoolSize", "20"));
        if (threadPoolSize <= 0) {
            baseLogger.warn("{} is invalid for threadPoolSize, will use the default value {}",
                    threadPoolSize, DEFAULT_POOL_SIZE);
            threadPoolSize = DEFAULT_POOL_SIZE;
        }
        threadPool = Executors.newFixedThreadPool(threadPoolSize);

        // Get configuration for message handlers threads pool
        int msgThreadPoolSize = Integer.parseInt(config.getString("msgThreadPoolSize", "0"));
        // Use a separate thread pool if configured, otherwise use the default thread pool
        if (msgThreadPoolSize > 0) {
            messageHandlersThreadPool = Executors.newFixedThreadPool(msgThreadPoolSize);
        } else {
            baseLogger.debug("Use the same thread pool for message handlers");
            messageHandlersThreadPool = threadPool;
        }
    }

    private Completable postBuildLookupMgrStage() {
        // NOTE: the use of defer here, since we want to chain completables
        // but wait for the previous one to complete
        return RxUtils.rxBlocking(this::registerConsumers, threadPool)
                .doOnError(err -> baseLogger.info("Failed to register consumers from rxBlocking"))
                .andThen(Completable.fromAction(() -> baseLogger.info("Completed registering of consumers")))
                .andThen(Completable.defer(this::onStartup));

        // TODO Setup Healthservice

        // TODO load configs

        // TODO Setup Metrics

        // TODO Register Healthchecks

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers
    }

    private void loadLocalConfig() {
        if (isLocal) {
            Try.of(() -> ResourceUtils.loadResource(LOCAL_CONFIG_NAME))
                    .filter(cfg -> !Strings.isNullOrEmpty(cfg))
                    .onSuccess(this::parseLocalConfig);
        }
    }

    private Try<com.tracelink.dnp.utils.parser.JsonObject> parseLocalConfig(String cfgStr) {
        return Try.ofNullable(cfgStr)
                .flatMap(cfg -> {
                    if (cfg.isEmpty()) {
                        return Try.failure(new NullPointerException("Got empty config"));
                    } else {
                        return Json.decodeValue(cfg, Map.class);
                    }
                })
                .map(s -> new com.tracelink.dnp.utils.parser.JsonObject(s))
                .onSuccess(configJson -> configJson.getMap()
                        .entrySet()
                        .forEach(entry -> config.put(entry.getKey(), entry.getValue()))
                );
    }

    @Override
    public Completable rxStop() {
        // NOTE: the use of defer here since we want to chain completables
        // but wait for the previous one to complete
        baseLogger.info("Shutting down verticle");
        return onStop()
                // unregister the consumers
                .andThen(Completable.defer(this::rxUnRegisterConsumers)
                        .doOnComplete(() -> baseLogger.info("Stopped app")))
                // close hazelcast instance cleanly
                .andThen(Completable.defer(this::shutdownInstance)
                        .timeout(10, TimeUnit.SECONDS))
                .doOnComplete(() -> baseLogger.info("Unregistered member from Hazelcast"))
                // we need to close the vertx even if there is an error raised
                .doOnError(ex -> shutdownInstance())
                .onErrorComplete();
    }

    /**
     * Attempting graceful shutdown for member instance from hazelcast network
     * Since HazelcastClusterManager is not created manually by the sdk or kernel
     * vertx.close() will internally closeClusterManager
     * https://github.com/eclipse-vertx/vert.x/blob/71c6cff74ab1bd7eb4641a1f6eb87ca90e199fe6/src/main/java/
     * io/vertx/core/impl/VertxImpl.java#L499
     * https://github.com/vert-x3/vertx-hazelcast/issues/38
     */
    private Completable shutdownInstance() {
        baseLogger.info("shutdown of base verticle triggered");
        // When a module is deployed locally with sdk
        // When Deployed in the cluster  shutdown will get  triggered in vl-kernel
        if (isLocal) {
            return Completable.fromAction(() -> vertx.close())
                    .andThen(Completable.defer(() -> Completable.fromAction(() -> {
                        baseLogger.info("Vertx instance has been closed");
                        TLThreadHelper.terminate();
                    })));
        }
        return Completable.complete();
    }

    protected synchronized Single<PrefixLookupManager> registerPrefixLookupManager() {

        if (PrefixLookupRegistry.getPrefixLookupManager() != null) {
            return Single.just(PrefixLookupRegistry.getPrefixLookupManager());
        }

        String redisAddr = RedisEnvironment.getRedisAddr();
        int redisPort = RedisEnvironment.getRedisPort();
        baseLogger.info("Redis Server address: {}, port: {}", redisAddr, redisPort);

        return createPrefixLookupManager(redisAddr, redisPort)
                .doOnSuccess(PrefixLookupRegistry::setPrefixLookupManager);
    }

    private Single<PrefixLookupManager> createPrefixLookupManager(String redisAddr, int redisPort) {
        return Single.fromCallable(() -> new PrefixLookupManagerVertex.PrefixLookupManagerVertexBuilder(
                redisAddr, redisPort, vertx, baseLogger)
                .build())
                .flatMap(PrefixLookupManagerVertex::initializeRedisClient);
    }

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to start the app
     *
     * @return Completable
     */
    protected abstract Completable onStartup();

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to shutdown the app
     *
     * @return Completable
     */
    protected abstract Completable onStop();

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to unregister services
     *
     * @return Completable
     */
    public abstract Completable rxUnRegisterConsumers();

    /**
     * Method to register consumers
     */
    public abstract void registerConsumers();

}
