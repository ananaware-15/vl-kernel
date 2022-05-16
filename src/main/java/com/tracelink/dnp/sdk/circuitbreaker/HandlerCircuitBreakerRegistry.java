package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerStateChangeMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;

/**
 * Circuit Breaker Registry for Handlers
 */
public class HandlerCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

    private final VerticleMessenger verticleMessenger;

    /**
     * Construct HandlerCircuitBreakerRegistry.
     *
     * @param moduleContext     - Module context
     * @param verticleMessenger - Verticle messenger
     */
    public HandlerCircuitBreakerRegistry(ModuleContext moduleContext, VerticleMessenger verticleMessenger) {
        this.verticleMessenger = verticleMessenger;
    }

    /**
     * Get the circuit breaker for the topic.  Will create a new circuit breaker if one does not exist.
     *
     * @param topicName - Topic name
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(String topicName) {
        // TODO: Get resource config as part of https://tracelink.jira.com/browse/TLNK-51638
        TLCircuitBreakerConfig config = new TLCircuitBreakerConfig();

        return getCircuitBreaker(topicName, null, config, TLCircuitBreakerType.HANDLER);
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

    @Override
    protected void handleStateTransition(TLCircuitBreaker breaker, CircuitBreakerOnStateTransitionEvent event) {
        CircuitBreaker.StateTransition transition = event.getStateTransition();
        CircuitBreakerStateChangeMessage changeMessage =
                new CircuitBreakerStateChangeMessage(breaker.getName(),
                        transition.getFromState(),
                        transition.getToState());
        verticleMessenger.publish(VerticleTopic.HANDLER_CIRCUIT_BREAKER_EVENT, changeMessage);
    }
}
