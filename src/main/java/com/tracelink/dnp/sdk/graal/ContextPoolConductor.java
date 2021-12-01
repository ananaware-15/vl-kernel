package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.ContextLoggerOutputStream;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.pool2.impl.AbandonedConfig;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.io.PrintWriter;
import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;

public class ContextPoolConductor {

    public static final String JAVASCRIPT_CLIENT_EXECUTE = "JS_CLIENT";

    // This field is set during unit test
    private static final List<Class<? extends Annotation>> ALLOW_ACCESS = null;

    private final Vertx vertx;
    private final ModuleContext moduleContext;
    private final ModuleType moduleType;
    private final String deployedAt;
    private final ContextLogger logger;
    private final String name;
    private final Map<String, GraalEngine> engines = Maps.newHashMap();
    private JsPoolOptions jsPoolOptions;
    private JsContextOptions jsContextOptions;
    private List<String> debugHandlers;
    private GenericReferencedObjectPool<GraalContext> standardPool;
    private GenericReferencedObjectPool<GraalContext> bottomlessPool;
    private GenericReferencedObjectPool<GraalContext> debugPool;

    /**
     * Construct ModuleContextPool.
     *
     * @param vertx         - Vertx instance
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    public ContextPoolConductor(Vertx vertx,
                                ModuleContext moduleContext,
                                ContextLogger logger) {
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.moduleType = moduleContext.getModuleType();
        this.deployedAt = moduleContext.getDeployedAt();
        this.logger = logger;
        this.name = String.join("_", moduleContext.getModuleName(), moduleContext.getBuildName());

        handleConfigChange(moduleContext.getConfigMap());
        prepare();
    }

    /**
     * Notify of config change.
     *
     * @param configMap - New configMap
     * @return Completable
     */
    public Completable onConfigChange(Map<String, Object> configMap) {
        return Maybe.fromCallable(() -> handleConfigChange(configMap))
                .filter(PoolsConfig::isReqStandardPool)
                .doOnSuccess(poolsConfig -> prepare())
                .ignoreElement()
                .doOnError(ex -> logger.error("Failed to apply config change for pool [" + name + "]", ex))
                .onErrorComplete();
    }

    /**
     * Prepare the pools.
     */
    public void prepare() {
        Optional.ofNullable(standardPool).ifPresent(pool -> {
            long startTime = utcNow();
            pool.preparePool().toMaybe()
                    .doOnComplete(() -> logger.info("Successfully prepared pool [{}], took {} ms",
                            pool.name(), utcNow() - startTime))
                    .doOnError(ex -> logger.error("Failed to prepare pool [" + pool.name() + "]", ex))
                    .subscribeOn(Schedulers.io())
                    .subscribe();
        });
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
        } else if (JAVASCRIPT_CLIENT_EXECUTE.equals(handlerName)) {
            pool = bottomlessPool;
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
        Optional.ofNullable(bottomlessPool).ifPresent(pool -> logStats(logger, pool));
        Optional.ofNullable(debugPool).ifPresent(pool -> logStats(logger, pool));
    }

    private void logStats(ContextLogger logger, GenericReferencedObjectPool<GraalContext> pool) {
        logger.debug(() -> String.format("Context pool [%s]: %s",
                pool.name(), Json.encode(pool.getStats()).getOrElseGet(ex -> "?? " + ex.toString())));
    }

    private PoolsConfig handleConfigChange(Map<String, Object> configMap) {
        // Parse config map into PoolsConfig
        PoolsConfig poolsConfig = parseConfigMap(configMap);

        // Save configurations
        jsPoolOptions = poolsConfig.poolOptions;
        jsContextOptions = poolsConfig.contextOptions;
        debugHandlers = poolsConfig.handlers;

        // Create pools
        createPools(poolsConfig);
        engines.values().forEach(engine -> engine.withBuildOptions(jsContextOptions.getBuildOptions()));
        return poolsConfig;
    }

    private PoolsConfig parseConfigMap(Map<String, Object> configMap) {
        return new PoolsConfig(moduleType)
                .withConfigMap(configMap)
                .parse()
                .checkChangesForStandardPool(jsPoolOptions)
                .checkChangesForDebugPool(jsContextOptions);
    }

    private void createPools(PoolsConfig poolsConfig) {
        if (poolsConfig.isReqStandardPool()) {
            standardPool = createStandardPool(name + "_standard", poolsConfig.poolOptions);
        }

        if (poolsConfig.isReqDebugPool()) {
            debugPool = createDebugPool(name + "_debug", poolsConfig.contextOptions.getInspectOptions());
        }

        if (bottomlessPool == null) {
            bottomlessPool = createBottomlessPool(name + "_bottomless");
        }
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createStandardPool(String name,
                                                                         JsPoolOptions poolOptions) {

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

        AbandonedConfig abandonedConfig = new AbandonedConfig();
        abandonedConfig.setLogAbandoned(true);
        abandonedConfig.setLogWriter(new PrintWriter(new ContextLoggerOutputStream(logger)));
        abandonedConfig.setRequireFullStackTrace(true);
        abandonedConfig.setRemoveAbandonedOnMaintenance(true);
        abandonedConfig.setRemoveAbandonedTimeout(300);

        return createPool(name, poolConfig, abandonedConfig, null);
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createBottomlessPool(String name) {

        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxIdle(0);
        poolConfig.setMaxTotal(2000);

        return createPool(name, poolConfig, null, null);
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createDebugPool(String name,
                                                                      Map<String, String> debugOptions) {

        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxIdle(1);
        poolConfig.setMaxTotal(1);

        return createPool(name, poolConfig, null, debugOptions);
    }

    @SuppressWarnings("rawtypes")
    private GenericReferencedObjectPool<GraalContext> createPool(String name,
                                                                 GenericObjectPoolConfig poolConfig,
                                                                 AbandonedConfig abandonedConfig,
                                                                 Map<String, String> debugOptions) {

        GraalEngine graalEngine = engines.compute(name, (key, engine) -> {
            if (Objects.nonNull(engine)) {
                engine.close();
            }
            return new GraalEngine(vertx, logger, ALLOW_ACCESS, debugOptions)
                    .withBuildOptions(jsContextOptions.getBuildOptions())
                    .withDeployedAt(deployedAt);
        });

        return GenericReferencedObjectPool.<GraalContext>builder()
                .withName(name)
                .withType(GraalContext.class)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withObjectSupplier(graalEngine::newContext)
                .withPoolConfig(poolConfig)
                .withAbandonedConfig(abandonedConfig)
                .build();
    }

    static class PoolsConfig {
        private final ModuleType moduleType;
        private JsConfigOptions jsConfigOptions;
        private JsContextOptions contextOptions;
        private JsPoolOptions poolOptions;
        private List<String> handlers;
        private boolean enableHotReload;
        private boolean reqDebugPool = false;
        private boolean reqStandardPool = false;

        PoolsConfig(ModuleType moduleType) {
            this.moduleType = moduleType;
        }

        PoolsConfig withConfigMap(Map<String, Object> configMap) {
            this.jsConfigOptions = new JsConfigOptions(configMap);
            return this;
        }

        PoolsConfig parse() {
            contextOptions = jsConfigOptions.getContextOptions();
            poolOptions = jsConfigOptions.getPoolOptions();
            handlers = contextOptions.getHandlers();
            enableHotReload = jsConfigOptions.isEnableHotReload();

            contextOptions.setAdditionalProperty("_enableHotReload", enableHotReload);
            return this;
        }

        PoolsConfig checkChangesForStandardPool(JsPoolOptions existingPoolOptions) {
            reqStandardPool = existingPoolOptions == null || !existingPoolOptions.equals(poolOptions);
            return this;
        }

        PoolsConfig checkChangesForDebugPool(JsContextOptions existingContextOptions) {
            var existingInspectOptions = Optional.ofNullable(existingContextOptions)
                    .map(JsContextOptions::getInspectOptions)
                    .orElse(Maps.newHashMap());

            var inspectOptions = contextOptions.getInspectOptions();

            reqDebugPool = !inspectOptions.isEmpty() && !inspectOptions.equals(existingInspectOptions);
            return this;
        }

        JsContextOptions getContextOptions() {
            return contextOptions;
        }

        JsPoolOptions getPoolOptions() {
            return poolOptions;
        }

        boolean isEnableHotReload() {
            return enableHotReload;
        }

        boolean isReqStandardPool() {
            return reqStandardPool && moduleType == ModuleType.JAVASCRIPT;
        }

        boolean isReqDebugPool() {
            return reqDebugPool && moduleType == ModuleType.JAVASCRIPT;
        }
    }
}
