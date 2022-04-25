package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.commons.collections4.SetUtils;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;


public class CircuitBreakerFactory {

    private static final Set<Class<? extends Throwable>> DEFAULT_EXCEPTIONS;
    private static final Map<Class<?>, Set<Class<? extends Throwable>>> CUSTOM_EXCEPTIONS;

    static {
        DEFAULT_EXCEPTIONS = Set.of(InternalServerErrorException.class, TimeoutException.class);
        CUSTOM_EXCEPTIONS = Map.of(
                TLDBClient.class, Set.of(TLDBServerBusyException.class),
                TLDBClientRx.class, Set.of(TLDBServerBusyException.class));
    }

    /**
     * Create a new circuit breaker.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @param configMap       - Module configuration map
     * @return New CircuitBreaker
     */
    @SuppressWarnings("unchecked")
    public static CircuitBreaker createCircuitBreaker(Class<?> targetInterface, Map<String, Object> configMap) {

        String circuitBreakerName = targetInterface.getSimpleName();
        Class<? extends Throwable>[] errorClasses =
                SetUtils.union(DEFAULT_EXCEPTIONS, SetUtils.emptyIfNull(CUSTOM_EXCEPTIONS.get(targetInterface)))
                        .toArray(Class[]::new);

        CircuitBreakerConfig circuitBreakerConfig =
                TLCircuitBreakerConfig.fromConfig(configMap, getConfigKey(targetInterface))
                        .toResilience4jConfigBuilder()
                        .recordExceptions(errorClasses)
                        .build();

        return CircuitBreaker.of(circuitBreakerName, circuitBreakerConfig);
    }

    /**
     * Get the key into the app configuration for a circuit breaker for the target interface.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return Configuration key
     */
    public static String getConfigKey(Class<?> targetInterface) {
        return "circuitBreaker." + targetInterface.getSimpleName();
    }
}
