package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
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
    private final Set<String> dependsOnBreakers;
    private TLCircuitBreakerConfig config;

    /**
     * Construct HandlerCircuitBreakerRegistry.
     *
     * @param moduleContext     - Module context
     * @param verticleMessenger - Verticle messenger
     */
    public HandlerCircuitBreakerRegistry(ModuleContext moduleContext, VerticleMessenger verticleMessenger) {
        this.verticleMessenger = verticleMessenger;

        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::handleBreakerTransitionEvent);

        // TODO: Get config as part of https://tracelink.jira.com/browse/TLNK-51638 from moduleContext.getConfigMap()
        config = new TLCircuitBreakerConfig();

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
        return getCircuitBreaker(topicName, null, config, TLCircuitBreakerType.HANDLER, dependsOnBreakers);
    }

    /**
     * Remove specific circuit breaker from the registry.
     *
     * @param topicName - Topic name
     */
    @Override
    public void removeCircuitBreaker(String topicName) {
        super.removeCircuitBreaker(topicName);
    }

    /**
     * Set the config.  Used by unit tests.
     *
     * @param config - New circuit breaker config
     */
    void setConfig(TLCircuitBreakerConfig config) {
        this.config = config;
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
}
