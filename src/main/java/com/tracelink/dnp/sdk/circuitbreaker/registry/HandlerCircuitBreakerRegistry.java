package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.HandlerConfigurationHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Circuit Breaker Registry for Handlers
 */
public class HandlerCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

    private final VerticleMessenger verticleMessenger;
    private final HandlerConfigurationHelper configurationHelper;
    private final Set<String> dependsOnBreakers;

    /**
     * Construct HandlerCircuitBreakerRegistry.
     *
     * @param moduleContext     - Module context
     * @param verticleMessenger - Verticle messenger
     */
    public HandlerCircuitBreakerRegistry(ModuleContext moduleContext, VerticleMessenger verticleMessenger) {
        this.verticleMessenger = verticleMessenger;
        this.configurationHelper = new HandlerConfigurationHelper(moduleContext);

        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::handleBreakerTransitionEvent);
        verticleMessenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::handleAppConfigChangeEvent);

        // For now just depend on all Resource breakers
        dependsOnBreakers = Arrays.stream(ResourceCircuitBreakerType.values())
                .map(ResourceCircuitBreakerType::getInterfaceTypeNames)
                .flatMap(Set::stream)
                .collect(Collectors.toSet());
    }

    /**
     * Get the circuit breaker for the topic.  Will create a new circuit breaker if one does not exist.
     *
     * @param topicName - Topic name
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(String topicName) {
        TLCircuitBreakerConfig config = configurationHelper.getConfig(topicName);
        return getCircuitBreaker(topicName, null, config, TLCircuitBreakerType.HANDLER, dependsOnBreakers);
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
