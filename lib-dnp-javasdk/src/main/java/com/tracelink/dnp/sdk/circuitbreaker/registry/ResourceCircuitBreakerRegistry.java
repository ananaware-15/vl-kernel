package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.ResourceConfigurationCollection;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.ContainerMetricRegistry;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import io.reactivex.Completable;

import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;

/**
 * Circuit Breaker Registry for Resources
 */
public class ResourceCircuitBreakerRegistry extends BaseCircuitBreakerRegistry {

    private static final ResourceCircuitBreakerRegistry INSTANCE = new ResourceCircuitBreakerRegistry();
    private final CopyOnWriteArrayList<VerticleMessenger> messengers = new CopyOnWriteArrayList<>();
    private final ResourceConfigurationCollection resourceConfigCollection = new ResourceConfigurationCollection();

    private ResourceCircuitBreakerRegistry() {
        super(createModuleContext(), ContainerMetricRegistry.getInstance());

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
     * Get the circuit breaker for the target interface.  Will create a new circuit breaker if one does not exist.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        String breakerName = targetInterface.getName();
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
        messengers.forEach(messenger -> messenger.publish(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, message));
    }

    private static ModuleContext createModuleContext() {
        return ModuleContext.builder()
                .withApplicationId(DNP_RUNTIME_APP_NAME)
                .withAppName(DNP_RUNTIME_APP_NAME)
                .withModuleName(DNP_RUNTIME_MODULE_NAME)
                .build();
    }
}
