package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.pubsub.messages.HotReloadConfigMessage;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class ContextPoolConductor {

    public static final String JAVASCRIPT_CLIENT_EXECUTE = "JS_CLIENT";

    // This field is set during unit test
    private static final List<Class<? extends Annotation>> ALLOW_ACCESS = null;

    private final Vertx vertx;
    private final ModuleContext moduleContext;
    private final VerticleMessenger messenger;
    private final String deployedAt;
    private final ContextLogger logger;
    private final String name;
    private final String appConfigSubId;
    private final String hotReloadConfigSubId;
    private final String debugConfigSubId;
    private final Map<String, GraalEngine> engines = Maps.newConcurrentMap();
    private JsPoolOptions jsPoolOptions = null;
    private List<String> debugHandlers = List.of();
    private final ContextBuildOptions buildOptions = new ContextBuildOptions();
    private GenericReferencedObjectPool<GraalContext> standardPool;
    private GenericReferencedObjectPool<GraalContext> debugPool;

    /**
     * Construct ModuleContextPool.
     *
     * @param vertx         - Vertx instance
     * @param moduleContext - Module context
     * @param messenger     - Verticle messenger
     * @param logger        - Context logger
     */
    public ContextPoolConductor(Vertx vertx,
                                ModuleContext moduleContext,
                                VerticleMessenger messenger,
                                ContextLogger logger) {
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.messenger = messenger;
        this.deployedAt = moduleContext.getDeployedAt();
        this.logger = logger;
        this.name = String.join("_", moduleContext.getModuleName(), moduleContext.getBuildName());

        appConfigSubId = messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::onConfigChange);
        hotReloadConfigSubId = messenger.subscribe(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, this::onHotReloadChange);
        debugConfigSubId = messenger.subscribe(VerticleTopic.REMOTE_DEBUG_CONFIG_CHANGE, this::onDebugConfigChange);

        processConfigChange(JsonObject.of(moduleContext.getConfigMap()));
    }

    /**
     * Shutdown the conductor.
     */
    public void shutdown() {
        messenger.unsubscribe(appConfigSubId);
        messenger.unsubscribe(hotReloadConfigSubId);
        messenger.unsubscribe(debugConfigSubId);
    }

    /**
     * Get the pool to be used for the given handler.
     *
     * @param handlerName - Handler name
     * @return Graal context pool
     */
    public GenericReferencedObjectPool<GraalContext> getPoolForHandler(String handlerName) {
        GenericReferencedObjectPool<GraalContext> pool;
        if (debugHandlers.contains(handlerName) && Objects.nonNull(debugPool)) {
            pool = debugPool;
        } else {
            pool = standardPool;
        }

        return pool;
    }

    /**
     * Log pool stats.
     *
     * @param logger - Logger to use
     */
    public void logStats(ContextLogger logger) {
        Optional.ofNullable(standardPool).ifPresent(pool -> logStats(logger, pool));
        Optional.ofNullable(debugPool).ifPresent(pool -> logStats(logger, pool));
    }

    private void logStats(ContextLogger logger, GenericReferencedObjectPool<GraalContext> pool) {
        logger.debug(() -> String.format("Context pool [%s]: %s",
                pool.name(), Json.encode(pool.getStats()).getOrElseGet(ex -> "?? " + ex.toString())));
    }

    /**
     * Get the current build options.  Called by the unit tests.
     *
     * @return Build options map
     */
    ContextBuildOptions getBuildOptions() {
        return buildOptions;
    }

    /**
     * Notification that the app config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onConfigChange(JsonObject data) {
        return Completable.fromAction(() -> processConfigChange(data));
    }

    private void processConfigChange(JsonObject data) {
        JsConfigOptions configOptions = new JsConfigOptions(data.getMap());
        buildOptions.setEnableHotReload(configOptions.isEnableHotReload());

        JsPoolOptions poolOptions = configOptions.getPoolOptions();
        if (!poolOptions.equals(jsPoolOptions)) {
            jsPoolOptions = poolOptions;
            var pool = createStandardPool(poolOptions);
            pool.preparePool()
                    .onSuccess(() -> standardPool = pool)
                    .onSuccess(() -> logger.info("Successfully prepared pool [{}]", pool.name()))
                    .onFailure(ex -> logger.error("Failed to prepare pool [" + pool.name() + "]", ex));
        }
    }

    /**
     * Notification that the hot reload config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onHotReloadChange(JsonObject data) {
        return Maybe.just(data)
                .map(HotReloadConfigMessage::fromData)
                .map(HotReloadConfigMessage::isEnable)
                .doOnSuccess(buildOptions::setEnableHotReload)
                .ignoreElement();
    }

    /**
     * Notification that the remote debugging config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onDebugConfigChange(JsonObject data) {
        return Completable.fromAction(() -> processDebugConfigChange(data));
    }

    private void processDebugConfigChange(JsonObject data) {
        if (!JsLanguageProvider.isUseNewJavaScript((DnpContextRx) null)) {
            logger.info("ContextPoolConductor notified of debug config change: {}", data.toString());
            JsContextOptions contextOptions = JsContextOptions.fromMap(data.getMap());

            if (contextOptions.isDebugEnabled()) {
                debugPool = createDebugPool(contextOptions.getInspectOptions());
                debugHandlers = contextOptions.getHandlers();
            } else {
                debugPool = null;
                debugHandlers = List.of();
                GraalEngine engine = engines.remove(debugPoolName(name));
                Optional.ofNullable(engine).ifPresent(GraalEngine::close);
            }
        }
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createStandardPool(JsPoolOptions poolOptions) {

        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(poolOptions.getMinIdle());
        poolConfig.setMaxIdle(poolOptions.getMaxIdle());
        poolConfig.setMaxTotal(poolOptions.getMaxTotal());
        poolConfig.setTimeBetweenEvictionRunsMillis(poolOptions.getTimeBetweenEvictionRunsMillis());
        poolConfig.setSoftMinEvictableIdleTimeMillis(poolOptions.getSoftMinEvictableIdleTimeMillis());
        poolConfig.setNumTestsPerEvictionRun(poolOptions.getNumTestsPerEvictionRun());

        return createPool(standardPoolName(name), ContextPoolType.STANDARD, poolConfig, null);
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createDebugPool(Map<String, String> debugOptions) {

        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxIdle(1);
        poolConfig.setMaxTotal(1);

        return createPool(debugPoolName(name), ContextPoolType.DEBUG, poolConfig, debugOptions);
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createPool(String name,
                                                                 ContextPoolType type,
                                                                 GenericObjectPoolConfig poolConfig,
                                                                 Map<String, String> debugOptions) {

        GraalEngine graalEngine = engines.compute(name, (key, engine) -> {
            if (Objects.nonNull(engine)) {
                engine.close();
            }
            return new GraalEngine(vertx, logger, ALLOW_ACCESS, debugOptions)
                    .withBuildOptions(buildOptions)
                    .withDeployedAt(deployedAt);
        });

        var pool = GenericReferencedObjectPool.<GraalContext>builder()
                .withName(name)
                .withType(GraalContext.class)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withObjectSupplier(graalEngine::newContext)
                .withPoolConfig(poolConfig)
                .build();

        ContextPoolCreatedMessage message = new ContextPoolCreatedMessage(name, type, poolConfig, debugOptions);
        messenger.publish(VerticleTopic.CONTEXT_POOL_CREATED, message);

        return pool;
    }

    private static String standardPoolName(String name) {
        return name + "_standard";
    }

    private static String debugPoolName(String name) {
        return name + "_debug";
    }
}
