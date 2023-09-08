package com.tracelink.dnp.sdk.circuitbreaker.monitor;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerUtils;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;

public class ResourceCircuitBreakerMonitor {
    private static final ResourceCircuitBreakerMonitor INSTANCE = new ResourceCircuitBreakerMonitor();

    private final VerticleMessenger messenger;
    private final AtomicBoolean initialized = new AtomicBoolean();
    private final Map<String, Boolean> circuitBreakerOpenMap = Maps.newConcurrentMap();

    /**
     * Create a ExponentialRetryRx builder for monitoring resource circuit breakers.
     *
     * @return Partially configured ExponentialRetryRx.Builder
     */
    public static ExponentialRetryRx.Builder retryBuilder() {
        return ExponentialRetryRx.builder()
                .withExponentialDelay(500, 1.5)
                .withMaximumDelayInMilliseconds(4000);
    }

    public static ResourceCircuitBreakerMonitor getInstance() {
        return INSTANCE;
    }

    private ResourceCircuitBreakerMonitor() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withApplicationId(DNP_RUNTIME_APP_NAME)
                .withManifestId(DNP_RUNTIME_MODULE_NAME)
                .withModuleName("resource.monitor")
                .build();
        messenger = new VerticleMessenger(VertxUtils.getInstance().getVertx().orElseGet(Vertx::vertx), moduleContext);
    }

    /**
     * Initialize the monitor.
     */
    public void init() {
        if (initialized.compareAndSet(false, true)) {
            messenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::onTransitionEvent);
            ResourceCircuitBreakerRegistry.getInstance().registerMessenger(messenger);
        }
    }

    /**
     * Test whether all resource breakers are healthy.
     *
     * @return True if all breakers are healthy; false otherwise
     */
    public boolean isHealthy() {
        return circuitBreakerOpenMap.values().stream().noneMatch(isOpen -> isOpen);
    }

    /**
     * Get the list of unhealthy breakers.
     *
     * @return List of unhealthy breakers
     */
    public List<String> getUnhealthy() {
        return circuitBreakerOpenMap.entrySet().stream()
                .filter(Map.Entry::getValue)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    private Completable onTransitionEvent(JsonObject data) {
        return Completable.fromAction(() -> {
            CircuitBreakerTransitionMessage message = CircuitBreakerTransitionMessage.fromData(data);
            circuitBreakerOpenMap.put(message.getCircuitBreakerName(),
                    CircuitBreakerUtils.isOpenState(message.getCurrentState()));
        });
    }
}
