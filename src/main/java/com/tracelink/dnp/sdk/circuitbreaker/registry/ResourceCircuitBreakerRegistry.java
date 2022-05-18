package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;

import java.util.List;
import java.util.Set;

/**
 * Circuit Breaker Registry for Resources
 */
public class ResourceCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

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
        return getCircuitBreaker(breakerName, targetInterface, defaultConfig, TLCircuitBreakerType.RESOURCE, Set.of());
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
    public void setConfig(TLCircuitBreakerConfig config) {
        defaultConfig = config;
    }

    @Override
    protected void publishMessage(CircuitBreakerTransitionMessage message) {
        messengers.forEach(messenger -> messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message));
    }

    private static String getBreakerName(Class<?> targetInterface) {
        return targetInterface.getName();
    }
}
