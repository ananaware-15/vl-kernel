package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.vertx.core.json.Json;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class CircuitBreakerFactory {

    private static final Map<Class<?>, Supplier<TLCircuitBreakerBuilder<?>>> BREAKER_BUILDERS;
    private static final String LOGGER_PACKAGE = CircuitBreakerFactory.class.getPackageName() + ".";

    static {
        BREAKER_BUILDERS = Map.of(
                TLDBClient.class, TLDBCircuitBreaker::builder,
                TLDBClientRx.class, TLDBCircuitBreaker::builder,
                AwsClient.class, AWSCircuitBreaker::builder);
    }

    /**
     * Create a new circuit breaker.
     *
     * @param breakerName     - Circuit breaker name
     * @param targetInterface - Target interface, for special circuit breakers (can be null)
     * @param config          - Circuit breaker configuration
     * @param breakerType     - Circuit breaker type
     * @param dependsOn       - List of circuit breakers this breaker depends on
     * @param closeCallback   - Callback to perform when closing the circuit breaker
     * @return New CircuitBreaker
     */
    public static TLCircuitBreaker createCircuitBreaker(String breakerName,
                                                        Class<?> targetInterface,
                                                        TLCircuitBreakerConfig config,
                                                        TLCircuitBreakerType breakerType,
                                                        Set<String> dependsOn,
                                                        Consumer<TLCircuitBreaker> closeCallback) {

        String logName;
        if (breakerName.contains(".")) {
            String[] parts = breakerName.split("\\.");
            logName = parts[parts.length - 1];
        } else {
            logName = breakerName;
        }
        ContextLogger logger = Utils.createStartUpLogger(LOGGER_PACKAGE + logName, null);

        TLCircuitBreakerBuilder<?> builder;
        if (Objects.nonNull(targetInterface)) {
            builder = BREAKER_BUILDERS.entrySet().stream()
                    .filter(entry -> entry.getKey().isAssignableFrom(targetInterface))
                    .map(Map.Entry::getValue)
                    .findFirst()
                    .orElse(TLCircuitBreaker::builder)
                    .get();
        } else {
            builder = TLCircuitBreaker.builder();
        }

        logger.info(() -> String.format("Creating circuit breaker [%s] : %s",
                breakerName, Json.encode(config)));

        TLCircuitBreaker circuitBreaker = builder
                .withConfigBuilder(config.toResilience4jConfigBuilder())
                .withDependsOn(dependsOn)
                .withLogger(logger)
                .withName(breakerName)
                .withType(breakerType)
                .withCloseCallback(closeCallback)
                .build();

        circuitBreaker.getEventPublisher()
                .onStateTransition(event -> {
                    if (event.getEventType() != CircuitBreakerEvent.Type.SUCCESS) {
                        logger.info("Circuit Breaker [{}] Event : {}, transition {} -> {}",
                                breakerName,
                                event.getEventType().name(),
                                event.getStateTransition().getFromState().name(),
                                event.getStateTransition().getToState().name());
                    }
                });
        return circuitBreaker;
    }
}
