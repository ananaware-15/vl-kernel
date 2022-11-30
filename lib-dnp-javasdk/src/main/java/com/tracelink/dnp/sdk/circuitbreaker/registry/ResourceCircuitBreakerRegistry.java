package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.ResourceConfigurationCollection;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import io.reactivex.Completable;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Circuit Breaker Registry for Resources
 */
public class ResourceCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

    private static final ResourceCircuitBreakerRegistry INSTANCE = new ResourceCircuitBreakerRegistry();
    private final List<VerticleMessenger> messengers = Lists.newArrayList();
    private final ResourceConfigurationCollection resourceConfigCollection = new ResourceConfigurationCollection();
    private final Map<String, CircuitBreakerTransitionMessage> lastMessages = Maps.newConcurrentMap();

    private ResourceCircuitBreakerRegistry() {
        super(new MetricRegistry());

        // Parse the current config
        Optional.ofNullable(KernelConfigMonitor.getCurrentConfig()).ifPresent(resourceConfigCollection::updateConfig);

        // Register for any changes
        KernelConfigMonitor.register(this::updateConfiguration);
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
     * Replay the last transition message of each circuit breaker.
     *
     * @param messenger - VerticleMessenger to publish messages on
     */
    public void replayTransitionMessages(VerticleMessenger messenger) {
        lastMessages.values()
                .forEach(message -> messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message));
    }

    /**
     * Get the circuit breaker for the target interface.  Will create a new circuit breaker if one does not exist.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        String breakerName = getBreakerName(targetInterface);
        TLCircuitBreakerConfig config = resourceConfigCollection.getConfig(targetInterface);

        // Create breaker
        return getCircuitBreaker(breakerName, targetInterface, config, TLCircuitBreakerType.RESOURCE);
    }

    /**
     * Update configuration.
     *
     * @param config - Kernel configuration
     */
    private Completable updateConfiguration(KernelConfigurationSettingsTypeDefinition config) {
        return Completable.fromAction(() -> {
            // Update configuration
            resourceConfigCollection.updateConfig(config);

            // Remove current breakers so they get recreated with the new configuration
            getAllBreakers().forEach(TLCircuitBreaker::close);
        });
    }

    @Override
    protected void publishMessage(CircuitBreakerTransitionMessage message) {
        lastMessages.put(message.getCircuitBreakerName(), message);
        messengers.forEach(messenger -> messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message));
    }

    private static String getBreakerName(Class<?> targetInterface) {
        return targetInterface.getName();
    }
}
