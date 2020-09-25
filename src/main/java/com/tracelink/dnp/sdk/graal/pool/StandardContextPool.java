package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.util.Map;

import static org.apache.commons.collections4.MapUtils.getInteger;
import static org.apache.commons.collections4.MapUtils.getLong;

public class StandardContextPool implements GraalContextPool {

    public static final int DEFAULT_MAX_TOTAL = 30;
    public static final int DEFAULT_MIN_IDLE = 5;
    public static final int DEFAULT_MAX_IDLE = DEFAULT_MAX_TOTAL;
    public static final long DEFAULT_SOFT_IDLE_TIME_MS = 10L * 60L * 1000L;     // 10 minutes
    public static final long DEFAULT_IDLE_TIME_MS = 30L * 60L * 1000L;          // 30 minutes
    private static final long EVICTION_RUNS_PERIOD_MS = 5L * 60L * 1000L;       // 5 minutes
    private static final long BORROW_BLOCK_TIMEOUT_MS = 5000;

    private final GenericObjectPool<GraalContext> contextPool;
    private final Map<String, Object> configMap;
    private final int maxTotal;

    /**
     * Construct a Graal Context pool.
     *
     * @param engine     - Graal engine
     * @param configMap  - Configuration
     * @param deployedAt - Location of the module's deployment
     */
    @SuppressWarnings("unchecked")
    public StandardContextPool(GraalEngine engine, Map<String, Object> configMap, String deployedAt) {

        this.maxTotal = getInteger(configMap, "jsContextMaxTotal", DEFAULT_MAX_TOTAL);

        GenericObjectPoolConfig<GraalContext> config = new GenericObjectPoolConfig<>();
        config.setBlockWhenExhausted(true);
        config.setTimeBetweenEvictionRunsMillis(EVICTION_RUNS_PERIOD_MS);
        config.setMinIdle(getInteger(configMap, "jsContextMinIdle", DEFAULT_MIN_IDLE));
        config.setMaxIdle(getInteger(configMap, "jsContextMaxIdle", DEFAULT_MAX_IDLE));
        config.setMaxTotal(maxTotal);
        config.setSoftMinEvictableIdleTimeMillis(
                getLong(configMap, "jsContextSoftIdleEvictMs", DEFAULT_SOFT_IDLE_TIME_MS));
        config.setMinEvictableIdleTimeMillis(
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
                "poolConfig", JsonObject.mapFrom(config).getMap(),
                "contextOptions", contextOptions
        );

        MetricClient metricClient = DefaultMetricRegistry.instance();
        metricClient.gauge(getClass(), "numActive", contextPool, GenericObjectPool::getNumActive);
        metricClient.gauge(getClass(), "numIdle", contextPool, GenericObjectPool::getNumIdle);
        metricClient.gauge(getClass(), "numWaiters", contextPool, GenericObjectPool::getNumWaiters);
        metricClient.gauge(getClass(), "borrowedCount", contextPool, GenericObjectPool::getBorrowedCount);
        metricClient.gauge(getClass(), "returnedCount", contextPool, GenericObjectPool::getReturnedCount);
        metricClient.gauge(getClass(), "createdCount", contextPool, GenericObjectPool::getCreatedCount);
        metricClient.gauge(getClass(), "destroyedCount", contextPool, GenericObjectPool::getDestroyedCount);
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
                "maxTotal", maxTotal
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
