package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public interface GraalContextPool {

    /**
     * Get the pool name.
     *
     * @return Pool name
     */
    String getName();

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    Try<GraalContext> borrowContext();

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    Try<Void> returnContext(GraalContext context);

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    Map<String, Object> getStats();

    /**
     * Get a copy of the configuration used to create the pool.
     *
     * @return Pool configuration
     */
    Map<String, Object> getConfig();

    /**
     * Log the current pool stats.
     *
     * @param logger - Logger
     */
    void logInfo(ContextLogger logger);

    /**
     * Create a new pool builder.
     *
     * @return New context pool builder.
     */
    static GraalContextPoolBuilder builder() {
        return new GraalContextPoolBuilder();
    }

    /**
     * Extracts the JsContextOptions out of a configMap.
     *
     * @param configMap - the configMap to extract the js context options from.
     * @return a Map with keys and values as Strings representing the JsContextOptions.
     */
    static Map<String, String> getJsContextOptions(Map<String, Object> configMap) {
        return Try.ofNullable(MapUtils.getMap(configMap, "jsContextOptions"))
                .filter(MapUtils::isNotEmpty)
                .map(map -> map.entrySet().stream()
                        .filter(entry -> Objects.nonNull(entry.getKey()))
                        .collect(Collectors
                                .toMap(e -> e.getKey().toString(), e -> Objects.toString(e.getValue(), ""))))
                .getOrElseGet(ex -> Maps.newHashMap());
    }
}
