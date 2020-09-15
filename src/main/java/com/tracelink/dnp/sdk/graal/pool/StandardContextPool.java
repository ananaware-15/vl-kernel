package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.util.Map;

public class StandardContextPool implements GraalContextPool {

    public static final int DEFAULT_MIN_IDLE = 1;
    public static final int DEFAULT_MAX_IDLE = 4;
    public static final int DEFAULT_MAX_TOTAL = 20;

    private final GenericObjectPool<GraalContext> contextPool;
    private final Map<String, Object> configMap;

    /**
     * Construct a Graal Context pool.
     *
     * @param engine     - Graal engine
     * @param configMap  - Configuration
     * @param deployedAt - Location of the module's deployment
     */
    public StandardContextPool(GraalEngine engine, Map<String, Object> configMap, String deployedAt) {

        GenericObjectPoolConfig<GraalContext> config = new GenericObjectPoolConfig<>();
        config.setMinIdle(MapUtils.getInteger(configMap, "jsContextMinIdle", DEFAULT_MIN_IDLE));
        config.setMaxIdle(MapUtils.getInteger(configMap, "jsContextMaxIdle", DEFAULT_MAX_IDLE));
        config.setMaxTotal(MapUtils.getInteger(configMap, "jsContextMaxTotal", DEFAULT_MAX_TOTAL));
        config.setBlockWhenExhausted(false);

        Map<String, String> contextOptions =
                Try.ofNullable(MapUtils.getString(configMap, "jsContextOptions"))
                        .filter(StringUtils::isNotEmpty)
                        .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_STRING))
                        .getOrElseGet(ex -> Maps.newHashMap());

        var factory = new GraalContextFactory(engine, contextOptions, deployedAt);

        this.contextPool = new GenericObjectPool<>(factory, config);
        this.configMap = Map.of(
                "jsContextMinIdle", config.getMinIdle(),
                "jsContextMaxIdle", config.getMaxIdle(),
                "jsContextMaxTotal", config.getMaxTotal(),
                "jsContextOptions", contextOptions
        );
    }

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    @Override
    public Try<GraalContext> borrowContext() {
        return Try.of(() -> contextPool.borrowObject(0))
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
                "maxTotal", configMap.get("jsContextMaxTotal")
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
