package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class BottomlessContextPool implements GraalContextPool {

    private final GraalEngine engine;
    private final Map<String, String> contextOptions;
    private final Map<String, Object> configMap;
    private final AtomicLong borrowCount = new AtomicLong();

    /**
     * Construct a GraalContextPool that creates a new Context every time.
     * (Technically not a pool.)
     *
     * @param engine    - Graal engine used to create contexts
     * @param configMap - Configuration
     */
    public BottomlessContextPool(GraalEngine engine, Map<String, Object> configMap) {

        this.engine = engine;
        this.contextOptions = Try.ofNullable(MapUtils.getString(configMap, "jsContextOptions"))
                .filter(StringUtils::isNotEmpty)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_STRING))
                .getOrElseGet(ex -> Maps.newHashMap());

        this.configMap = Map.of(
                "jsContextMinIdle", 0,
                "jsContextMaxIdle", 0,
                "jsContextMaxTotal", Integer.MAX_VALUE,
                "jsContextOptions", contextOptions
        );
    }

    @Override
    public Try<Context> borrowContext() {
        return Try.of(() -> engine.newContext(contextOptions))
                .onSuccess(borrowCount::incrementAndGet);
    }

    @Override
    public Try<Void> returnContext(Context context) {
        return Try.run(context::close)
                .onSuccess(borrowCount::decrementAndGet);
    }

    @Override
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", borrowCount.get(),
                "numIdle", 0,
                "maxTotal", configMap.get("jsContextMaxTotal")
        );
    }

    Map<String, Object> getConfig() {
        return configMap;
    }
}
