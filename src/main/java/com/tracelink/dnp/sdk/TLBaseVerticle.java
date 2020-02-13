package com.tracelink.dnp.sdk;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.TLThreadHelper;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.CompletableObserver;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import io.vertx.reactivex.core.RxHelper;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;

import java.beans.EventHandler;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


public abstract class TLBaseVerticle extends AbstractVerticle {

    protected final Logger logger = LoggerFactory.getLogger(TLBaseVerticle.class);

    public static final String LOCAL_CONFIG_NAME = "localConfig.json";

    protected TLEventClient tlEventClient;
    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
    protected ExecutorService threadPool;
    private ModuleContext moduleContext;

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
                .doOnComplete(() -> logger.info("Completed start up routine"))
                .doOnError(ex -> logger.error("Failed to start module ! ", ex))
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
        var threadPoolSize = Integer.parseInt(config.getString("threadPoolSize", "20"));
        TLThreadHelper.setThreadPoolExecutorService(Executors.newFixedThreadPool(threadPoolSize));
        threadPool = TLThreadHelper.getThreadPoolExecutorService();

        // create event loop scheduler
        TLThreadHelper.setVertxEventLoopScheduler(RxHelper.scheduler(vertx));

        if (isLocal && disableRouting) {
            return postBuildLookupMgrStage();
        } else {
            return registerPrefixLookupManager()
                    .doOnSuccess(ign -> logger.info("Created Prefix Lookup Manager."))
                    .doOnError(error -> {
                        String errMsg = "Fail to create Prefix Lookup Manager.";
                        logger.error(errMsg, error);
                    })
                    .flatMapCompletable(lookupManager -> postBuildLookupMgrStage());
        }
    }

    private Completable postBuildLookupMgrStage() {
        // NOTE: the use of defer here, since we want to chain completables
        // but wait for the previous one to complete
        return loadLocalConfig()
                .andThen(Completable.defer(() -> ModuleContext.initialize(config)))
                .andThen(Completable.defer(this::initializeWorldViewClient))
                .andThen(Completable.defer(() -> RxUtils.rxBlocking(this::registerConsumers, threadPool))
                        .doOnComplete(() -> logger.info("Completed registering of consumers")))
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
        logger.info("Initializing WorldViewClient");
        return Completable.fromAction(() -> WorldviewClientsCache.getInstance().init(vertx));
    }

    private Completable loadLocalConfig() {
        if (isLocal) {
            return Single.fromCallable(() -> ResourceUtils.loadResource(LOCAL_CONFIG_NAME))
                    .filter(cfg -> !Strings.isNullOrEmpty(cfg))
                    .flatMapCompletable(this::parseLocalConfig)
                    .doOnError(error -> logger.info("no local config found, just skip."))
                    .onErrorComplete();
        }

        return Completable.complete();

    }

    private Completable parseLocalConfig(String cfgStr) {
        return Maybe.just(Optional.ofNullable(cfgStr))
                .flatMap(cfgStrOptional -> {
                    if (cfgStrOptional.isEmpty()) {
                        return Maybe.error(new NullPointerException("Got empty config"));
                    } else {
                        return Maybe.just(Json.decodeValue(cfgStrOptional.get(), Map.class).get());
                    }
                })
                .map(com.tracelink.dnp.utils.parser.JsonObject::new)
                .flatMapCompletable(configJson -> Observable.fromIterable(configJson.getMap().entrySet())
                        .doOnNext(entry -> config.put(entry.getKey(), entry.getValue()))
                        .ignoreElements()
                        .doOnComplete(() -> logger.info("Successfully got local config: " + config.encodePrettily())))
                .doOnError(ex -> logger.error("Local config is not valid", ex));
    }

    @Override
    public Completable rxStop() {
        // NOTE: the use of defer here since we want to chain completables
        // but wait for the previous one to complete
        logger.info("Shutting down verticle");
        return onStop()
                // unregister the consumers
                .andThen(Completable.defer(this::rxUnRegisterConsumers)
                        .doOnComplete(() -> logger.debug("Stopped app")))
                // close hazelcast instance cleanly
                .andThen(Completable.defer(() ->
                        Completable.fromAction(this::shutdownInstance))
                    .timeout(10, TimeUnit.SECONDS))
                .doOnComplete(() -> logger.debug("Unregistered member from Hazelcast"))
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

        logger.info(String.format("Redis Server address: %s, port: %s", redisAddr, redisPort));

        return createPrefixLookupManager(redisAddr, redisPort)
                .doOnSuccess(PrefixLookupRegistry::setPrefixLookupManager);
    }

    private Single<PrefixLookupManager> createPrefixLookupManager(String redisAddr, String redisPort) {
        return Single.fromCallable(() -> new PrefixLookupManagerVertex.PrefixLookupManagerVertexBuilder(
                redisAddr, Integer.parseInt(redisPort), vertx)
                .build())
                .doOnError(ex -> logger.error("Failed to initialize PrefixLookupManager", ex))
                .flatMap(PrefixLookupManagerVertex::initializeRedisClient)
                .doOnError(ex -> logger.error("Failed to initialize RedisClient", ex));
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
