package com.tracelink.dnp.sdk.graal.pool;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import io.vertx.core.json.JsonObject;

import java.time.Instant;
import java.util.Optional;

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
}
