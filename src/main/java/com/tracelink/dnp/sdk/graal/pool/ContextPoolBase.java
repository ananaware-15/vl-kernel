package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.MapUtils;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

abstract class ContextPoolBase implements GraalContextPool {
    final ContextLogger logger;

    private long lastLogTime = 0;

    ContextPoolBase(ContextLogger logger) {
        this.logger = logger;
    }

    @Override
    public void logInfo(ContextLogger logger) {
        long now = Instant.now().getEpochSecond();
        if (now - lastLogTime > 60) {
            String info = new JsonObject()
                    .put("config", getConfig())
                    .put("stats", getStats())
                    .encode();

            logger = Optional.ofNullable(logger).orElse(this.logger);
            logger.info("ContextPool : " + info);
            lastLogTime = now;
        }
    }

    Map<String, String> getJsContextOptions(Map<String, Object> configMap) {
        return Try.ofNullable(MapUtils.getMap(configMap, "jsContextOptions"))
                .filter(MapUtils::isNotEmpty)
                .map(map -> map.entrySet().stream()
                        .filter(entry -> Objects.nonNull(entry.getKey()))
                        .collect(Collectors
                                .toMap(e -> e.getKey().toString(), e -> Objects.toString(e.getValue(), ""))))
                .getOrElseGet(ex -> Maps.newHashMap());
    }
}
