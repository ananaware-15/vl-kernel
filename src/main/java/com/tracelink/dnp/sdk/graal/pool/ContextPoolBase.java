package com.tracelink.dnp.sdk.graal.pool;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import io.vertx.core.json.JsonObject;

import java.time.Instant;

public abstract class ContextPoolBase implements GraalContextPool {
    private long lastLogTime = 0;

    @Override
    public void logInfo(ContextLogger logger) {
        long now = Instant.now().getEpochSecond();
        if (now - lastLogTime > 60) {
            String info = new JsonObject()
                    .put("config", getConfig())
                    .put("stats", getStats())
                    .encode();

            logger.info("ContextPool : " + info);
            lastLogTime = now;
        }
    }
}
