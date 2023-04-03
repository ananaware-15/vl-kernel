package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnFailureRateExceededEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnSlowCallRateExceededEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;
import io.vertx.core.json.Json;

import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class CircuitBreakerFactory {

    private static final Map<Class<?>, Supplier<TLCircuitBreakerBuilder<?>>> BREAKER_BUILDERS;
    private static final String LOGGER_PACKAGE = CircuitBreakerFactory.class.getPackageName() + ".";

    static {
        BREAKER_BUILDERS = Map.of(
                TLDBClient.class, TLDBCircuitBreaker::builder,
                TLDBClientRx.class, TLDBCircuitBreaker::builder,
                TLOpaClient.class, OpaCircuitBreaker::builder,
                AwsClient.class, AWSCircuitBreaker::builder,
                TLToggleCircuitBreaker.class, TLToggleCircuitBreaker::builder);
    }

    /**
     * Create a new circuit breaker.
     *
     * @param breakerName     - Circuit breaker name
     * @param targetInterface - Target interface, for special circuit breakers (can be null)
     * @param config          - Circuit breaker configuration
     * @param breakerType     - Circuit breaker type
     * @param metricRegistry  - Metric registry
     * @param closeCallback   - Callback to perform when closing the circuit breaker
     * @return New CircuitBreaker
     */
    public static TLCircuitBreaker createCircuitBreaker(String breakerName,
                                                        Class<?> targetInterface,
                                                        TLCircuitBreakerConfig config,
                                                        TLCircuitBreakerType breakerType,
                                                        MetricRegistry metricRegistry,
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
                .withConfig(config)
                .withDependsOn(config.getDependsOnNames())
                .withLogger(logger)
                .withName(breakerName)
                .withType(breakerType)
                .withMetricRegistry(metricRegistry)
                .withCloseCallback(closeCallback)
                .build();

        circuitBreaker.getEventPublisher()
                .onStateTransition(event -> logger.info(formatEvent(breakerName, event)))
                .onFailureRateExceeded(event -> logger.warn(formatEvent(breakerName, event)))
                .onSlowCallRateExceeded(event -> logger.warn(formatEvent(breakerName, event)));
        return circuitBreaker;
    }

    private static String formatEvent(String breakerName, CircuitBreakerOnStateTransitionEvent event) {
        return formatEventBase(breakerName, event)
                + event.getStateTransition().getFromState().name()
                + " -> "
                + event.getStateTransition().getToState().name();
    }

    private static String formatEvent(String breakerName, CircuitBreakerOnFailureRateExceededEvent event) {
        return formatEventBase(breakerName, event) + "rate: " + event.getFailureRate();
    }

    private static String formatEvent(String breakerName, CircuitBreakerOnSlowCallRateExceededEvent event) {
        return formatEventBase(breakerName, event) + "rate: " + event.getSlowCallRate();
    }

    private static String formatEventBase(String breakerName, CircuitBreakerEvent event) {
        return String.format("Circuit Breaker Event %s [%s] : ", event.getEventType().name(), breakerName);
    }
}
