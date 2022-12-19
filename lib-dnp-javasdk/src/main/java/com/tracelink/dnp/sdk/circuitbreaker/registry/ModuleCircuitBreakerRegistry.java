package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.HandlerConfigurationHelper;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;

import java.io.Closeable;

/**
 * Circuit Breaker Registry for Modules (handlers and custom)
 */
public class ModuleCircuitBreakerRegistry extends BaseCircuitBreakerRegistry implements Closeable {

    private final VerticleMessenger verticleMessenger;
    private final HandlerConfigurationHelper configurationHelper;
    private final String kernelConfigRegistrationId;

    /**
     * Construct HandlerCircuitBreakerRegistry.
     *
     * @param moduleContext     - Module context
     * @param metricRegistry    - Metric registry
     * @param verticleMessenger - Verticle messenger
     */
    public ModuleCircuitBreakerRegistry(ModuleContext moduleContext,
                                        MetricRegistry metricRegistry,
                                        VerticleMessenger verticleMessenger) {
        super(metricRegistry);
        this.verticleMessenger = verticleMessenger;
        this.configurationHelper = new HandlerConfigurationHelper(moduleContext);
        this.kernelConfigRegistrationId = KernelConfigMonitor.register(this::handleKernelConfigChange);

        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::handleBreakerTransitionEvent);
        verticleMessenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::handleAppConfigChangeEvent);
    }

    /**
     * Close the registry.
     */
    public void close() {
        KernelConfigMonitor.unregister(kernelConfigRegistrationId);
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
     * Get the custom circuit breaker by name.  Will create a new circuit breaker if one does not exist.
     *
     * @param name                     - Circuit breaker name
     * @param circuitBreakerType       - Circuit breaker class type
     * @param addToHandlerDependencies - True to make this breaker a dependency of all handler breakers
     * @param <T>                      - Circuit breaker class type
     * @return CircuitBreaker
     */
    public <T extends TLCircuitBreaker> T getCustomCircuitBreaker(String name,
                                                                  Class<T> circuitBreakerType,
                                                                  boolean addToHandlerDependencies) {
        if (addToHandlerDependencies) {
            configurationHelper.addGlobalDependency(name);
            getAllBreakers().forEach(breaker -> {
                if (breaker.getType() == TLCircuitBreakerType.HANDLER) {
                    breaker.getDependsOn().add(name);
                }
            });
        }

        TLCircuitBreakerConfig config = configurationHelper.getConfig(name);
        TLCircuitBreaker breaker = getCircuitBreaker(name, circuitBreakerType, config, TLCircuitBreakerType.CUSTOM);
        return circuitBreakerType.cast(breaker);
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

    private Completable handleKernelConfigChange(KernelConfigurationSettingsTypeDefinition config) {
        return Completable.fromAction(() -> {
            // Update configuration
            if (configurationHelper.updateKernelConfig(config)) {
                // Remove current breakers so they get recreated with the new configuration
                getAllBreakers().forEach(TLCircuitBreaker::close);
            }
        });
    }
}
