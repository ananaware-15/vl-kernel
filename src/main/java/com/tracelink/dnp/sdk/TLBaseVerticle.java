package com.tracelink.dnp.sdk;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.schema.Schema;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


public abstract class TLBaseVerticle extends AbstractVerticle {

    public static final String LOCAL_CONFIG_NAME = "localConfig.json";

    protected TLEventClient tlEventClient;
    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
    protected ContextLogger baseLogger;
    protected ExecutorService threadPool;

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

        baseLogger = Utils.createLogger(vertx, "default", "startup", "prometheus", TLBaseVerticle.class, null);
        Json.encodePrettily(config)
                .onSuccess(c -> baseLogger.info("Loaded config: {}", c));

        var threadPoolSize = Integer.parseInt(config.getString("threadPoolSize", "20"));
        threadPool = Executors.newFixedThreadPool(threadPoolSize);
        TLThreadHelper.setVertxEventLoopScheduler(RxHelper.scheduler(vertx.getDelegate()));
        TLThreadHelper.setThreadPoolExecutorService(threadPool);

        String appName = config.getString("appName");

        // create worker scheduler
//        blockingScheduler = RxHelper.blockingScheduler(workerExecutor);

        // create event loop scheduler
//        eventScheduler = new DnpScheduler(vertx.getOrCreateContext().getDelegate(), false);
//        eventScheduler = new DnpScheduler(vertx.getDelegate(), false);
//        RxJavaPlugins.setNewThreadSchedulerHandler(scheduler -> eventScheduler);
//        RxJavaPlugins.setIoSchedulerHandler(scheduler -> eventScheduler);
//        RxJavaPlugins.setComputationSchedulerHandler(scheduler -> eventScheduler);
//        RxJavaPlugins.setSingleSchedulerHandler(scheduler -> eventScheduler);
//        RxJavaPlugins.setSingleSchedulerHandler(scheduler -> eventScheduler);
//        RxJavaPlugins.setComputationSchedulerHandler(scheduler -> eventScheduler);
//        RxJavaPlugins.setNewThreadSchedulerHandler(scheduler -> eventScheduler);
        ModuleContext.initialize(config);

        if (isLocal && disableRouting) {
            return postBuildLookupMgrStage();
        } else {
            return registerPrefixLookupManager()
                    .flatMapCompletable(lookupManager -> postBuildLookupMgrStage());
        }
    }

    private Completable postBuildLookupMgrStage() {
        // NOTE: the use of defer here, since we want to chain completables
        // but wait for the previous one to complete
        return this.initializeWorldViewClient()
                .andThen(Completable.defer(() ->
                        RxUtils.rxBlocking(this::registerConsumers, threadPool)
                                .doOnComplete(() -> baseLogger.info("Completed registering of consumers")))
                )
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

    private Completable initializeWorldViewClient() {
        return Completable.fromAction(() -> WorldviewClientsCache.getInstance().init(vertx));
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
                .andThen(Completable.defer(() ->
                        Completable.fromAction(this::shutdownInstance))
                    .timeout(10, TimeUnit.SECONDS))
                .doOnComplete(() -> baseLogger.info("Unregistered member from Hazelcast"))
                // we need to close the vertx even if there is an error raised
                .doOnError(ex -> shutdownInstance())
                .onErrorComplete();
    }

    /**
     * Attempting graceful shutdown for member instance from hazelcast network
     * https://hazelcast.zendesk.com/hc/en-us/articles/115004425363-How-do-I-safely-kill-a-cluster-member-
     */
    private void shutdownInstance() {
        vertx.close();
        TLThreadHelper.terminate();
        HazelcastClusterManager clusterManager =
                (HazelcastClusterManager) ((VertxInternal) vertx.getDelegate()).getClusterManager();
        clusterManager.getHazelcastInstance().shutdown();
    }

    protected Single<PrefixLookupManager> registerPrefixLookupManager() {

        if (PrefixLookupRegistry.getPrefixLookupManager() != null) {
            return Single.just(PrefixLookupRegistry.getPrefixLookupManager());
        }

        String redisAddr = System.getenv("REDIS_ADDR") != null
                ? System.getenv("REDIS_ADDR") : "localhost";

        String redisPort = System.getenv("REDIS_PORT") != null
                ? System.getenv("REDIS_PORT") : "6379";

        baseLogger.info(String.format("Redis Server address: %s, port: %s", redisAddr, redisPort));

        return createPrefixLookupManager(redisAddr, redisPort)
                .doOnSuccess(PrefixLookupRegistry::setPrefixLookupManager);
    }

    private Single<PrefixLookupManager> createPrefixLookupManager(String redisAddr, String redisPort) {
        return Single.fromCallable(() -> new PrefixLookupManagerVertex.PrefixLookupManagerVertexBuilder(
                redisAddr, Integer.parseInt(redisPort), vertx)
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
     *
     */
    public abstract void registerConsumers();

}
