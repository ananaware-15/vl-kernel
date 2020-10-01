package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class SingletonContextPool extends ContextPoolBase implements GraalContextPool {

    private final GraalEngine engine;
    private final Map<String, String> contextOptions;
    private final Map<String, Object> configMap;
    private final Object lock = new Object();
    private final String deployedAt;
    private Try<GraalContext> context = null;

    /**
     * Construct a GraalContextPool that creates a single Context that is never closed.
     * (Technically not a pool.)
     *
     * @param name       - Pool name
     * @param engine     - Graal engine used to create context
     * @param configMap  - Configuration
     * @param deployedAt - Location of the module's deployment
     * @param logger     - Context logger
     */
    public SingletonContextPool(String name,
                                GraalEngine engine,
                                Map<String, Object> configMap,
                                String deployedAt,
                                ContextLogger logger) {
        super(logger);

        this.engine = engine;
        this.contextOptions = Try.ofNullable(MapUtils.getString(configMap, "jsContextOptions"))
                .filter(StringUtils::isNotEmpty)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_STRING))
                .getOrElseGet(ex -> Maps.newHashMap());
        this.deployedAt = deployedAt;

        this.configMap = Map.of(
                "type", GraalContextPoolBuilder.PoolType.SINGLETON,
                "name", name,
                "contextOptions", contextOptions
        );
    }

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    @Override
    public Try<GraalContext> borrowContext() {
        if (context == null) {
            synchronized (lock) {
                if (context == null) {
                    context = Try.of(() -> engine.newContext(contextOptions, deployedAt));
                }
            }
        }
        return context;
    }

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    @Override
    public Try<Void> returnContext(GraalContext context) {
        return Try.success(null);
    }

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    @Override
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", 1,
                "numIdle", 0,
                "maxTotal", 1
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
