package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import org.apache.commons.collections4.SetUtils;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;


public class CircuitBreakerFactory {

    @FunctionalInterface
    private interface CreateCircuitBreakerCallback {
        TLCircuitBreaker apply(String name, CircuitBreakerConfig config, TLCircuitBreakerType type);
    }

    private static final Set<Class<? extends Throwable>> DEFAULT_EXCEPTIONS;
    private static final Map<Class<?>, Set<Class<? extends Throwable>>> CUSTOM_EXCEPTIONS;
    private static final Map<Class<?>, CreateCircuitBreakerCallback> BREAKER_FACTORIES;
    private static final String LOGGER_PACKAGE = CircuitBreakerFactory.class.getPackageName() + ".";

    static {
        DEFAULT_EXCEPTIONS = Set.of(InternalServerErrorException.class, TimeoutException.class);
        CUSTOM_EXCEPTIONS = Map.of(
                TLDBClient.class, Set.of(TLDBServerBusyException.class),
                TLDBClientRx.class, Set.of(TLDBServerBusyException.class));

        BREAKER_FACTORIES = Map.of(
                TLDBClient.class, CircuitBreakerFactory::createTLDBBreaker,
                TLDBClientRx.class, CircuitBreakerFactory::createTLDBBreaker);
    }

    /**
     * Create a new circuit breaker.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @param moduleContext   - Module context
     * @return New CircuitBreaker
     */
    @SuppressWarnings("unchecked")
    public static TLCircuitBreaker createCircuitBreaker(Class<?> targetInterface, ModuleContext moduleContext) {

        String breakerName = targetInterface.getSimpleName();
        ContextLogger logger = Utils.createStartUpLogger(LOGGER_PACKAGE + breakerName, moduleContext);
        Class<? extends Throwable>[] errorClasses =
                SetUtils.union(DEFAULT_EXCEPTIONS, SetUtils.emptyIfNull(CUSTOM_EXCEPTIONS.get(targetInterface)))
                        .toArray(Class[]::new);

        CircuitBreakerConfig breakerConfig =
                TLCircuitBreakerConfig.fromConfig(moduleContext.getConfigMap(), getConfigKey(targetInterface))
                        .toResilience4jConfigBuilder()
                        .recordExceptions(errorClasses)
                        .build();

        var factory = BREAKER_FACTORIES.getOrDefault(targetInterface, CircuitBreakerFactory::createBreaker);
        TLCircuitBreaker circuitBreaker = factory.apply(breakerName, breakerConfig, TLCircuitBreakerType.RESOURCE);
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

    /**
     * Get the key into the app configuration for a circuit breaker for the target interface.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return Configuration key
     */
    public static String getConfigKey(Class<?> targetInterface) {
        return "circuitBreaker." + targetInterface.getSimpleName();
    }

    private static TLCircuitBreaker createBreaker(String name,
                                                  CircuitBreakerConfig circuitBreakerConfig,
                                                  TLCircuitBreakerType type) {
        return new TLCircuitBreaker(name, circuitBreakerConfig, type);
    }

    private static TLCircuitBreaker createTLDBBreaker(String name,
                                                      CircuitBreakerConfig circuitBreakerConfig,
                                                      TLCircuitBreakerType type) {
        return new TLDBCircuitBreaker(name, circuitBreakerConfig);
    }
}
