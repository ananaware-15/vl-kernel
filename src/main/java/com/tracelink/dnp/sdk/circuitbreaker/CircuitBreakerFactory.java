package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;

import java.util.Map;
import java.util.Optional;

public class CircuitBreakerFactory {

    @FunctionalInterface
    private interface CreateCircuitBreakerCallback {
        TLCircuitBreaker apply(String name, CircuitBreakerConfig config, TLCircuitBreakerType type);
    }

    private static final Map<Class<?>, CreateCircuitBreakerCallback> BREAKER_FACTORIES;
    private static final String LOGGER_PACKAGE = CircuitBreakerFactory.class.getPackageName() + ".";

    static {
        BREAKER_FACTORIES = Map.of(
                TLDBClient.class, TLDBCircuitBreaker::new,
                TLDBClientRx.class, TLDBCircuitBreaker::new);
    }

    /**
     * Create a new circuit breaker.
     *
     * @param breakerName     - Circuit breaker name
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @param config          - Configuration
     * @param breakerType     - Circuit breaker type
     * @return New CircuitBreaker
     */
    public static TLCircuitBreaker createCircuitBreaker(String breakerName,
                                                        Class<?> targetInterface,
                                                        TLCircuitBreakerConfig config,
                                                        TLCircuitBreakerType breakerType) {

        CreateCircuitBreakerCallback callback = Optional.ofNullable(targetInterface)
                .map(BREAKER_FACTORIES::get)
                .orElse(TLCircuitBreaker::new);

        return createCircuitBreaker(breakerName, config, breakerType, callback);
    }

    /**
     * Create a new circuit breaker.
     *
     * @param breakerName - Circuit breaker name
     * @param config      - Configuration
     * @param breakerType - Circuit breaker type
     * @param callback    - Factory method to use
     * @return New CircuitBreaker
     */
    private static TLCircuitBreaker createCircuitBreaker(String breakerName,
                                                         TLCircuitBreakerConfig config,
                                                         TLCircuitBreakerType breakerType,
                                                         CreateCircuitBreakerCallback callback) {

        String logName;
        if (breakerName.contains(".")) {
            String[] parts = breakerName.split("\\.");
            logName = parts[parts.length - 1];
        } else {
            logName = breakerName;
        }
        ContextLogger logger = Utils.createStartUpLogger(LOGGER_PACKAGE + logName, null);

        CircuitBreakerConfig breakerConfig = config.toResilience4jConfigBuilder().build();
        TLCircuitBreaker circuitBreaker = callback.apply(breakerName, breakerConfig, breakerType);
        circuitBreaker.getEventPublisher()
                .onStateTransition(event -> {
                    if (event.getEventType() != CircuitBreakerEvent.Type.SUCCESS) {
                        logger.info("[{}] Circuit Breaker Event : {}, transition {} -> {}",
                                breakerName,
                                event.getEventType().name(),
                                event.getStateTransition().getFromState().name(),
                                event.getStateTransition().getToState().name());
                    }
                });
        return circuitBreaker;
    }
}
