package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.ContextLoggerOutputStream;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.pool2.impl.AbandonedConfig;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.io.PrintWriter;
import java.util.Map;
import java.util.function.ToDoubleFunction;

import static org.apache.commons.collections4.MapUtils.getInteger;
import static org.apache.commons.collections4.MapUtils.getLong;

public class StandardContextPool extends ContextPoolBase implements GraalContextPool {

    public static final int DEFAULT_MAX_TOTAL = 30;
    public static final int DEFAULT_MIN_IDLE = 1;
    public static final int DEFAULT_MAX_IDLE = DEFAULT_MAX_TOTAL;
    public static final long DEFAULT_IDLE_TIME_MS = 30L * 60L * 1000L;          // 30 minutes
    private static final long EVICTION_RUNS_PERIOD_MS = 5L * 60L * 1000L;       // 5 minutes
    private static final long BORROW_BLOCK_TIMEOUT_MS = 1000;
    private static final int ABANDON_TIMEOUT_SEC = 2 * 60;

    private final GenericObjectPool<GraalContext> contextPool;
    private final Map<String, Object> configMap;

    /**
     * Construct a Graal Context pool.
     *
     * @param name       - Pool name
     * @param engine     - Graal engine
     * @param configMap  - Configuration
     * @param deployedAt - Location of the module's deployment
     * @param logger     - Context logger
     */
    public StandardContextPool(String name,
                               GraalEngine engine,
                               Map<String, Object> configMap,
                               String deployedAt,
                               ContextLogger logger) {
        super(logger);

        int maxTotal = getInteger(configMap, "jsContextMaxTotal", DEFAULT_MAX_TOTAL);

        GenericObjectPoolConfig<GraalContext> config = new GenericObjectPoolConfig<>();
        config.setBlockWhenExhausted(true);
        config.setLifo(false);
        config.setFairness(true);
        config.setTimeBetweenEvictionRunsMillis(EVICTION_RUNS_PERIOD_MS);
        config.setMinIdle(getInteger(configMap, "jsContextMinIdle", DEFAULT_MIN_IDLE));
        config.setMaxIdle(getInteger(configMap, "jsContextMaxIdle", DEFAULT_MAX_IDLE));
        config.setMaxTotal(maxTotal);
        config.setMinEvictableIdleTimeMillis(DEFAULT_IDLE_TIME_MS * 20L);
        config.setSoftMinEvictableIdleTimeMillis(
                getLong(configMap, "jsContextIdleEvictMs", DEFAULT_IDLE_TIME_MS));

        Map<String, String> contextOptions =
                Try.ofNullable(MapUtils.getString(configMap, "jsContextOptions"))
                        .filter(StringUtils::isNotEmpty)
                        .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_STRING))
                        .getOrElseGet(ex -> Maps.newHashMap());

        var factory = new GraalContextFactory(engine, contextOptions, deployedAt);

        this.contextPool = new GenericObjectPool<>(factory, config);
        this.configMap = Map.of(
                "type", GraalContextPoolBuilder.PoolType.STANDARD,
                "name", name,
                "poolConfig", JsonObject.mapFrom(config).getMap(),
                "contextOptions", contextOptions
        );

        AbandonedConfig abandonedConfig = new AbandonedConfig();
        abandonedConfig.setLogAbandoned(true);
        abandonedConfig.setLogWriter(new PrintWriter(new ContextLoggerOutputStream(logger)));
        abandonedConfig.setRequireFullStackTrace(true);
        abandonedConfig.setRemoveAbandonedOnMaintenance(true);
        abandonedConfig.setRemoveAbandonedTimeout(ABANDON_TIMEOUT_SEC);
        contextPool.setAbandonedConfig(abandonedConfig);

        addGauge(name, "numActive", GenericObjectPool::getNumActive);
        addGauge(name, "numIdle", GenericObjectPool::getNumIdle);
        addGauge(name, "numWaiters", GenericObjectPool::getNumWaiters);
        addCounter(name, "borrowedCount", GenericObjectPool::getBorrowedCount);
        addCounter(name, "returnedCount", GenericObjectPool::getReturnedCount);
        addCounter(name, "createdCount", GenericObjectPool::getCreatedCount);
        addCounter(name, "destroyedCount", GenericObjectPool::getDestroyedCount);
    }

    private void addGauge(String poolName, String metricName, ToDoubleFunction<GenericObjectPool<?>> valueFunction) {
        DefaultMetricRegistry.instance()
                .gauge(getClass(), metricName, contextPool, valueFunction, Pair.of("name", poolName));
    }

    private void addCounter(String poolName, String metricName, ToDoubleFunction<GenericObjectPool<?>> valueFunction) {
        DefaultMetricRegistry.instance()
                .counter(getClass(), metricName, contextPool, valueFunction, Pair.of("name", poolName));
    }

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    @Override
    public Try<GraalContext> borrowContext() {
        return Try.of(() -> contextPool.borrowObject(BORROW_BLOCK_TIMEOUT_MS))
                .mapException(ex -> new ServiceTemporaryUnavailableException("Unable to allocate JS context", ex));
    }

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    @Override
    public Try<Void> returnContext(GraalContext context) {
        return Try.run(() -> contextPool.returnObject(context));
    }

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    @Override
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", contextPool.getNumActive(),
                "numIdle", contextPool.getNumIdle(),
                "numWaiters", contextPool.getNumWaiters(),
                "borrowedCount", contextPool.getBorrowedCount(),
                "returnedCount", contextPool.getReturnedCount(),
                "createdCount", contextPool.getCreatedCount(),
                "destroyedCount", contextPool.getDestroyedCount()
        );
    }

    /**
     * Get a copy of the configuration used to create the pool.
     *
     * @return Pool configuration
     */
    @Override
    public Map<String, Object> getConfig() {
        return configMap;
    }
}
