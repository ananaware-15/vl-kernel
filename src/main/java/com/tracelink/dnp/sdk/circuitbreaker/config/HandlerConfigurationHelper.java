package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Objects;
import java.util.Optional;

public class HandlerConfigurationHelper {

    static final String CFG_KEY = "circuitBreakers";
    private static final String ANY_TOPIC_KEY = "default";
    private HandlerCircuitBreakerConfigurationTypeDefinition defaultHandlerConfig;
    private JsonObject config;

    /**
     * Construct HandlerConfigurationHelper.
     *
     * @param moduleContext - Module context
     */
    public HandlerConfigurationHelper(ModuleContext moduleContext) {
        JsonObject configMap = JsonObject.of(moduleContext.getConfigMap());
        this.config = configMap.getJsonObject(CFG_KEY, new JsonObject());
        this.defaultHandlerConfig = Optional.ofNullable(moduleContext.getKernelConfiguration())
                .map(KernelConfigurationSettingsTypeDefinition::getDefaultHandlerCircuitBreaker)
                .orElse(createDefaultHandlerConfig());
    }

    /**
     * Get the circuit breaker configuration for the given topic.
     *
     * @param topicName - Topic name
     * @return TLCircuitBreakerConfig
     */
    public TLCircuitBreakerConfig getConfig(String topicName) {
        return TLCircuitBreakerConfig.fromConfig(getHandlerConfigForTopic(topicName));
    }

    /**
     * Updated application configuration.
     *
     * @param data - New config data
     * @return true if config has changed; false otherwise
     */
    public boolean updateConfig(JsonObject data) {
        boolean changed = false;
        if (data.containsKey(CFG_KEY)) {
            JsonObject cfg = data.getJsonObject(CFG_KEY);
            if (!cfg.equals(config)) {
                this.config = cfg;
                changed = true;
            }
        }

        return changed;
    }

    /**
     * Updated kernel configuration.
     *
     * @param config - New config data
     * @return true if config has changed; false otherwise
     */
    public boolean updateKernelConfig(KernelConfigurationSettingsTypeDefinition config) {
        boolean changed = false;
        var handlerConfig = config.getDefaultHandlerCircuitBreaker();
        if (Objects.nonNull(handlerConfig) && !handlerConfig.equals(defaultHandlerConfig)) {
            defaultHandlerConfig = handlerConfig;
            changed = true;
        }

        return changed;
    }

    private HandlerCircuitBreakerConfigurationTypeDefinition getHandlerConfigForTopic(String topicName) {
        return Try.ofNullable(getTopicConfig(topicName))
                .flatMap(obj -> Json.convertValue(obj.getMap(), HandlerCircuitBreakerConfigurationTypeDefinition.class))
                .orElse(defaultHandlerConfig);
    }

    private JsonObject getTopicConfig(String topicName) {
        if (config.containsKey(topicName)) {
            return config.getJsonObject(topicName);
        }

        String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
        if (config.containsKey(nonVersionTopicName)) {
            return config.getJsonObject(nonVersionTopicName);
        }

        return config.getJsonObject(ANY_TOPIC_KEY);
    }

    private static HandlerCircuitBreakerConfigurationTypeDefinition createDefaultHandlerConfig() {
        return new HandlerCircuitBreakerConfigurationTypeDefinition()
                .withRecordExceptions(TLCircuitBreakerConfig.getDefaultRecordExceptions());
    }
}
