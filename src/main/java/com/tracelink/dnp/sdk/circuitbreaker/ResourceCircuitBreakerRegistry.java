package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.ResourceCircuitBreakerStateChangeMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;

import java.util.List;

/**
 * Circuit Breaker Registry for Resources
 */
public class ResourceCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

    private static final List<CircuitBreaker.State> STATES = List.of(
            CircuitBreaker.State.CLOSED, CircuitBreaker.State.HALF_OPEN, CircuitBreaker.State.OPEN);

    private static final ResourceCircuitBreakerRegistry INSTANCE = new ResourceCircuitBreakerRegistry();
    private final List<VerticleMessenger> messengers = Lists.newArrayList();
    private TLCircuitBreakerConfig defaultConfig;

    private ResourceCircuitBreakerRegistry() {
        defaultConfig = new TLCircuitBreakerConfig();
    }

    public static ResourceCircuitBreakerRegistry getInstance() {
        return INSTANCE;
    }

    /**
     * Register a VerticleMessenger to receive resource circuit breaker state change messages.
     *
     * @param messenger - VerticleMessenger for ResourceCircuitBreakerStateChangeMessage messages
     */
    public void registerMessenger(VerticleMessenger messenger) {
        messengers.add(messenger);
    }

    /**
     * Unregister the VerticleMessenger.
     *
     * @param messenger - VerticleMessenger
     */
    public void unregisterMessenger(VerticleMessenger messenger) {
        messengers.remove(messenger);
    }

    /**
     * Get the circuit breaker for the target interface.  Will create a new circuit breaker if one does not exist.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        String breakerName = getBreakerName(targetInterface);

        // TODO: Get resource config as part of https://tracelink.jira.com/browse/TLNK-51638

        // Create breaker
        return getCircuitBreaker(breakerName, targetInterface, defaultConfig, TLCircuitBreakerType.RESOURCE);
    }

    /**
     * Remove specific circuit breaker from the registry.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     */
    public void removeCircuitBreaker(Class<?> targetInterface) {
        String breakerName = getBreakerName(targetInterface);
        super.removeCircuitBreaker(breakerName);
    }

    /**
     * Set the config.  Used by unit tests.
     *
     * @param config - New circuit breaker config
     */
    void setConfig(TLCircuitBreakerConfig config) {
        defaultConfig = config;
    }

    @Override
    protected void handleStateTransition(TLCircuitBreaker breaker, CircuitBreakerOnStateTransitionEvent event) {
        CircuitBreaker.StateTransition transition = event.getStateTransition();

        CircuitBreaker.State culminationState = calculateResourceState();
        ResourceCircuitBreakerStateChangeMessage changeMessage =
                new ResourceCircuitBreakerStateChangeMessage(breaker.getName(),
                        transition.getFromState(),
                        transition.getToState(),
                        culminationState);

        messengers.forEach(messenger -> messenger.publish(VerticleTopic.RESOURCE_CIRCUIT_BREAKER_EVENT, changeMessage));
    }

    private CircuitBreaker.State calculateResourceState() {
        int maxStateIndex = getAllBreakers().stream()
                .filter(breaker -> breaker.getType() == TLCircuitBreakerType.RESOURCE)
                .map(TLCircuitBreaker::getState)
                .map(STATES::indexOf)
                .mapToInt(Integer::intValue)
                .max()
                .orElse(0);

        return STATES.get(maxStateIndex);
    }

    private static String getBreakerName(Class<?> targetInterface) {
        return targetInterface.getName();
    }
}
