package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.Utils;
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
                TLToggleCircuitBreaker.class, TLToggleCircuitBreaker::builder,
                SecretClientRx.class, VaultCircuitBreaker::builder);
    }

    private final ModuleContext moduleContext;
    private final MetricRegistry metricRegistry;

    /**
     * Construct CircuitBreakerFactory.
     *
     * @param moduleContext  - Module context
     * @param metricRegistry - Metric registry
     */
    public CircuitBreakerFactory(ModuleContext moduleContext, MetricRegistry metricRegistry) {
        this.moduleContext = moduleContext;
        this.metricRegistry = metricRegistry;
    }

    /**
     * Create a new circuit breaker.
     *
     * @param breakerName     - Circuit breaker name
     * @param targetInterface - Target interface, for special circuit breakers (can be null)
     * @param config          - Circuit breaker configuration
     * @param breakerType     - Circuit breaker type
     * @param closeCallback   - Callback to perform when closing the circuit breaker
     * @return New CircuitBreaker
     */
    public TLCircuitBreaker createCircuitBreaker(String breakerName,
                                                 Class<?> targetInterface,
                                                 TLCircuitBreakerConfig config,
                                                 TLCircuitBreakerType breakerType,
                                                 Consumer<TLCircuitBreaker> closeCallback) {

        String logName;
        if (breakerName.contains(".")) {
            String[] parts = breakerName.split("\\.");
            logName = parts[parts.length - 1];
        } else {
            logName = breakerName;
        }
        ContextLogger logger = Utils.createStartUpLogger(LOGGER_PACKAGE + logName, moduleContext);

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

        return builder
                .withConfig(config)
                .withDependsOn(config.getDependsOnNames())
                .withLogger(logger)
                .withName(breakerName)
                .withType(breakerType)
                .withMetricRegistry(metricRegistry)
                .withCloseCallback(closeCallback)
                .build();
    }
}
