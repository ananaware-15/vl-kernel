package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.graalvm.polyglot.Context;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class GraalContextPoolImpl implements GraalContextPool {

    static final int DEFAULT_MIN_IDLE = 1;
    static final int DEFAULT_MAX_IDLE = 4;
    static final int DEFAULT_MAX_TOTAL = 20;

    private final GenericObjectPool<Context> contextPool;
    private final Map<String, Object> configMap;

    /**
     * Construct a Graal Context pool.
     *
     * @param engine    - Graal engine
     * @param configMap - Configuration
     */
    GraalContextPoolImpl(GraalEngine engine, Map<String, Object> configMap) {

        GenericObjectPoolConfig<Context> config = new GenericObjectPoolConfig<>();
        config.setMinIdle(MapUtils.getInteger(configMap, "jsContextMinIdle", DEFAULT_MIN_IDLE));
        config.setMaxIdle(MapUtils.getInteger(configMap, "jsContextMaxIdle", DEFAULT_MAX_IDLE));
        config.setMaxTotal(MapUtils.getInteger(configMap, "jsContextMaxTotal", DEFAULT_MAX_TOTAL));
        config.setBlockWhenExhausted(false);

        List<Pair<String, String>> contextOptions;
        if (configMap.containsKey("jsContextOptions")) {
            String jsContextOptions = MapUtils.getString(configMap, "jsContextOptions");

            contextOptions = Json.decodeValue(jsContextOptions, TypeReferences.MAP_STRING_STRING)
                    .map(map -> map.entrySet().stream()
                            .map(entry -> Pair.of(entry.getKey(), entry.getValue()))
                            .collect(Collectors.toList()))
                    .orElse(Lists.newArrayList());
        } else {
            contextOptions = Lists.newArrayList();
        }

        var factory = new GraalContextFactory(engine, contextOptions);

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
    public Try<Context> borrowContext() {
        return Try.of(() -> contextPool.borrowObject(0))
                .mapException(ex -> new ServiceTemporaryUnavailableException("Unable to allocate JS context"));
    }

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    @Override
    public Try<Void> returnContext(Context context) {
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
                "numIdle", contextPool.getNumIdle()
        );
    }

    Map<String, Object> getConfig() {
        return configMap;
    }
}
