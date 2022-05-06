package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.Map;

public class CircuitBreakerRegistryCollection {

    private static final Map<Integer, CircuitBreakerRegistry> REGISTRY_MAP = Maps.newConcurrentMap();

    /**
     * Add a registry to the collection.
     *
     * @param moduleContext - Module context
     * @param registry      - Circuit breaker registry
     */
    static void add(ModuleContext moduleContext, CircuitBreakerRegistry registry) {
        REGISTRY_MAP.put(moduleContext.moduleHash(), registry);
    }

    /**
     * Remove the registry for the given module from the collection.
     *
     * @param context - Module context
     */
    static void remove(ModuleContext context) {
        REGISTRY_MAP.remove(context.moduleHash());
    }

    /**
     * Get the registry for the given module.
     *
     * @param context - Module context
     * @return Registry instance
     */
    public static CircuitBreakerRegistry get(ModuleContext context) {
        return REGISTRY_MAP.get(context.moduleHash());
    }
}
