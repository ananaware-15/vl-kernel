package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.HandlerConfigurationHelper;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;
import io.github.resilience4j.core.EventConsumer;
import io.reactivex.Completable;

/**
 * Circuit Breaker Registry for Handlers
 */
public class HandlerCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

    private final VerticleMessenger verticleMessenger;
    private final HandlerConfigurationHelper configurationHelper;

    /**
     * Construct HandlerCircuitBreakerRegistry.
     *
     * @param moduleContext     - Module context
     * @param metricRegistry    - Metric registry
     * @param verticleMessenger - Verticle messenger
     */
    public HandlerCircuitBreakerRegistry(ModuleContext moduleContext,
                                         MetricRegistry metricRegistry,
                                         VerticleMessenger verticleMessenger) {
        super(metricRegistry);
        this.verticleMessenger = verticleMessenger;
        this.configurationHelper = new HandlerConfigurationHelper(moduleContext);

        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::handleBreakerTransitionEvent);
        verticleMessenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::handleAppConfigChangeEvent);
    }

    /**
     * Get the circuit breaker for the topic.  Will create a new circuit breaker if one does not exist.
     *
     * @param topicName - Topic name
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(String topicName) {
        TLCircuitBreakerConfig config = configurationHelper.getConfig(topicName);
        return getCircuitBreaker(topicName, null, config, TLCircuitBreakerType.HANDLER);
    }

    /**
     * If a circuit breaker for the topic does not exist, create a new breaker and register for events.
     *
     * @param topicName         - Topic name
     * @param onStateTransition - Event consumer for CircuitBreakerOnStateTransitionEvent event
     */
    public void registerCircuitBreaker(String topicName,
                                       EventConsumer<CircuitBreakerOnStateTransitionEvent> onStateTransition) {
        if (!hasBreaker(topicName)) {
            TLCircuitBreaker breaker = getCircuitBreaker(topicName);
            breaker.getEventPublisher().onStateTransition(onStateTransition);
        }
    }

    @Override
    protected void publishMessage(CircuitBreakerTransitionMessage message) {
        verticleMessenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
    }

    private Completable handleBreakerTransitionEvent(JsonObject data) {
        return Completable.fromAction(() -> {
            CircuitBreakerTransitionMessage message = CircuitBreakerTransitionMessage.fromData(data);
            getAllBreakers().forEach(breaker -> breaker.notifyStateChange(message));
        });
    }

    private Completable handleAppConfigChangeEvent(JsonObject data) {
        return Completable.fromAction(() -> {
            // Update configuration
            if (configurationHelper.updateConfig(data)) {
                // Remove current breakers so they get recreated with the new configuration
                getAllBreakers().forEach(TLCircuitBreaker::close);
            }
        });
    }
}
