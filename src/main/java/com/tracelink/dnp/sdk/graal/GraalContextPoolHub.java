package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class GraalContextPoolHub {
    private static final Map<String, GraalContextPool> DEFAULT_POOLS_MAP = Maps.newConcurrentMap();

    /**
     * Gets the default ContextPool of a specific type for a specific module.
     *
     * @param vertx         Main vertx.
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @param poolType      The pool type.
     * @return ContextPool. Default context pool of a specific type.
     */
    public static GraalContextPool getDefault(Vertx vertx,
                                              ContextLogger contextLogger,
                                              ModuleContext moduleContext,
                                              GraalContextPoolBuilder.PoolType poolType) {

        String key = StringUtils.joinWith(":",
                moduleContext.getModuleName(),
                moduleContext.getBuildName(),
                poolType.name());

        return DEFAULT_POOLS_MAP.computeIfAbsent(key, k ->
                GraalContextPool.builder()
                        .withEngine(new GraalEngine(vertx, contextLogger))
                        .withModuleContext(moduleContext)
                        .withName(key)
                        .withLogger(contextLogger)
                        .build(poolType));
    }
}
