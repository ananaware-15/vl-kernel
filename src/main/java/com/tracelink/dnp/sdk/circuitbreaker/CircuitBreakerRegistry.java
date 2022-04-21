package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

import java.util.Map;

public class CircuitBreakerRegistry {

    private static final Map<Integer, CircuitBreakerRegistry> REGISTRY_MAP = Maps.newConcurrentMap();

    private final ModuleContext moduleContext;
    private final Map<String, CircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();

    /**
     * Get the instance of the registry for the given module.
     *
     * @param context - Module context
     * @return Registry instance
     */
    public static CircuitBreakerRegistry getInstance(ModuleContext context) {
        return REGISTRY_MAP.computeIfAbsent(context.moduleHash(), ign -> new CircuitBreakerRegistry(context));
    }

    /**
     * Remove the instance of the registry for the given module.
     *
     * @param context - Module context
     */
    public static void removeInstance(ModuleContext context) {
        REGISTRY_MAP.remove(context.moduleHash());
    }

    private CircuitBreakerRegistry(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
    }

    /**
     * Get the circuit breaker for the target interface.  Will create a new circuit breaker if one does not exist.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return CircuitBreaker
     */
    public CircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        String key = getKey(targetInterface);
        return circuitBreakerMap.computeIfAbsent(key, ign ->
                CircuitBreakerFactory.createCircuitBreaker(targetInterface, moduleContext.getConfigMap()));
    }

    /**
     * Remove specific circuit breaker from the registry.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     */
    public void removeCircuitBreaker(Class<?> targetInterface) {
        circuitBreakerMap.remove(getKey(targetInterface));
    }

    private static String getKey(Class<?> targetInterface) {
        return targetInterface.getName();
    }
}
