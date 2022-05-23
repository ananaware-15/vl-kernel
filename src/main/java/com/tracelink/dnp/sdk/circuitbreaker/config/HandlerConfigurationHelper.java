package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

public class HandlerConfigurationHelper {

    static final String CFG_KEY = "circuitbreakers";
    private static final String ANY_TOPIC_KEY = "default";
    private JsonObject config;

    public HandlerConfigurationHelper(ModuleContext moduleContext) {
        JsonObject configMap = JsonObject.of(moduleContext.getConfigMap());
        this.config = configMap.getJsonObject(CFG_KEY, new JsonObject());
    }

    /**
     * Get the circuit breaker configuration for the given topic.
     *
     * @param topicName - Topic name
     * @return TLCircuitBreakerConfig
     */
    public TLCircuitBreakerConfig getConfig(String topicName) {
        return Try.ofNullable(getTopicConfig(topicName))
                .flatMap(obj -> Json.convertValue(obj.getMap(), HandlerCircuitBreakerConfigurationTypeDefinition.class))
                .map(TLCircuitBreakerConfig::fromConfig)
                .orElse(new TLCircuitBreakerConfig().withDependsAllResources());
    }

    /**
     * Update configuration.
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
}
