package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;

public class BottomlessContextPool extends ContextPoolBase implements GraalContextPool {

    private static final int DEFAULT_MAX_TOTAL = 2000;

    private final GraalEngine engine;
    private final int maxTotal;
    private final Map<String, String> contextOptions;
    private final Map<String, Object> configMap;
    private final AtomicInteger borrowCount;
    private final String deployedAt;

    /**
     * Construct a GraalContextPool that creates a new Context every time.
     * (Technically not a pool.)
     *
     * @param name       - Pool name
     * @param engine     - Graal engine used to create contexts
     * @param configMap  - Configuration
     * @param deployedAt - Location of the module's deployment
     * @param logger     - Context logger
     */
    public BottomlessContextPool(String name,
                                 GraalEngine engine,
                                 Map<String, Object> configMap,
                                 String deployedAt,
                                 ContextLogger logger) {
        super(logger);

        this.engine = engine;
        this.maxTotal = MapUtils.getInteger(configMap, "jsContextMaxTotal", DEFAULT_MAX_TOTAL);
        this.contextOptions = Try.ofNullable(MapUtils.getString(configMap, "jsContextOptions"))
                .filter(StringUtils::isNotEmpty)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_STRING))
                .getOrElseGet(ex -> Maps.newHashMap());
        this.deployedAt = deployedAt;

        this.configMap = Map.of(
                "type", GraalContextPoolBuilder.PoolType.BOTTOMLESS,
                "name", name,
                "poolConfig", Map.of("maxTotal", maxTotal),
                "contextOptions", contextOptions
        );

        borrowCount = DefaultMetricRegistry.instance()
                .gauge(getClass(), "numActive", new AtomicInteger(), AtomicInteger::doubleValue,
                        Pair.of("name", name));
    }

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    @Override
    public Try<GraalContext> borrowContext() {
        return Try.success(borrowCount.get())
                .filter(cnt -> cnt < maxTotal)
                .map(cnt -> engine.newContext(contextOptions, deployedAt))
                .onSuccess(borrowCount::incrementAndGet)
                .mapException(this::mapException);
    }

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    @Override
    public Try<Void> returnContext(GraalContext context) {
        return Try.run(context::close)
                .onSuccess(borrowCount::decrementAndGet);
    }

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    @Override
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", borrowCount.get(),
                "numIdle", 0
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

    private ServiceTemporaryUnavailableException mapException(Throwable ex) {
        final String msg = "Unable to allocate JS context";
        return ex instanceof NoSuchElementException
               ? new ServiceTemporaryUnavailableException(msg + ": Too many allocated")
               : new ServiceTemporaryUnavailableException(msg, ex);
    }
}
