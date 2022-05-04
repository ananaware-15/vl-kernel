package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.Map;

public class CircuitBreakerRegistry {

    private final ModuleContext moduleContext;
    private final Map<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();

    public CircuitBreakerRegistry(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        CircuitBreakerRegistryCollection.add(moduleContext, this);
    }

    /**
     * Get the circuit breaker for the target interface.  Will create a new circuit breaker if one does not exist.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        String key = getKey(targetInterface);
        return circuitBreakerMap.computeIfAbsent(key, ign ->
                CircuitBreakerFactory.createCircuitBreaker(targetInterface, moduleContext));
    }

    /**
     * Remove specific circuit breaker from the registry.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     */
    public void removeCircuitBreaker(Class<?> targetInterface) {
        circuitBreakerMap.remove(getKey(targetInterface));
    }

    /**
     * Close the registry.
     */
    public void close() {
        circuitBreakerMap.clear();
        CircuitBreakerRegistryCollection.remove(moduleContext);
    }

    private static String getKey(Class<?> targetInterface) {
        return targetInterface.getName();
    }
}
