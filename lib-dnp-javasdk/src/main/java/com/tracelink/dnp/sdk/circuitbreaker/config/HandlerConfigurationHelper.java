package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Sets;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

public class HandlerConfigurationHelper {

    static final String CFG_KEY = "circuitBreakers";
    private static final String ANY_TOPIC_KEY = "default";
    private final Set<String> globalDependencies = Sets.newConcurrentHashSet();
    private JsonObject topicsConfig;
    private JsonObject baseConfig;

    /**
     * Construct HandlerConfigurationHelper.
     *
     * @param moduleContext - Module context
     */
    public HandlerConfigurationHelper(ModuleContext moduleContext) {
        JsonObject configMap = JsonObject.of(moduleContext.getConfigMap());
        this.topicsConfig = configMap.getJsonObject(CFG_KEY, new JsonObject());
        this.baseConfig = getBaseConfig(moduleContext.getKernelConfiguration());
    }

    public void addGlobalDependency(String name) {
        globalDependencies.add(name);
    }

    /**
     * Get the circuit breaker configuration for the given topic.
     *
     * @param breakerType - Circuit breaker type
     * @param topicName   - Topic name
     * @return TLCircuitBreakerConfig
     */
    public TLCircuitBreakerConfig getConfig(TLCircuitBreakerType breakerType, String topicName) {
        Set<String> depends = Sets.newHashSet(globalDependencies);
        depends.remove(topicName);

        JsonObject config = getConfigForTopic(breakerType, topicName);
        return TLCircuitBreakerConfig.fromHandlerConfig(config).addDependsOn(depends);
    }

    /**
     * Get the circuit breaker configuration for the given topic & custom CB.
     * This function will avoid adding handler configs, if overridden via deployment configuration, to module CBs
     *
     * @param breakerType - Circuit breaker type
     * @param topicName   - Topic name
     * @return TLCircuitBreakerConfig
     */
    public TLCircuitBreakerConfig getConfigForCustomCB(TLCircuitBreakerType breakerType, String topicName) {
        Set<String> depends = Sets.newHashSet(globalDependencies);
        depends.remove(topicName);

        JsonObject topicConfig = Optional.ofNullable(getTopicConfig(topicName)).orElse(new JsonObject());
        var config = DefaultConfiguration.getConfigForType(breakerType).mergeIn(topicConfig);
        return TLCircuitBreakerConfig.fromHandlerConfig(config).addDependsOn(depends);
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
            if (!cfg.equals(topicsConfig)) {
                this.topicsConfig = cfg;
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
        JsonObject newConfig = getBaseConfig(config);
        if (Objects.nonNull(newConfig) && !newConfig.equals(baseConfig)) {
            baseConfig = newConfig;
            changed = true;
        }

        return changed;
    }

    private JsonObject getBaseConfig(KernelConfigurationSettingsTypeDefinition config) {
        return Try.ofNullable(config)
                .mapNullable(KernelConfigurationSettingsTypeDefinition::getDefaultHandlerCircuitBreaker)
                .flatMap(JsonObject::mapFrom)
                .orElse(new JsonObject());
    }

    private JsonObject getConfigForTopic(TLCircuitBreakerType breakerType, String topicName) {
        JsonObject topicConfig = Optional.ofNullable(getTopicConfig(topicName)).orElse(new JsonObject());
        return DefaultConfiguration.getConfigForType(breakerType).mergeIn(baseConfig).mergeIn(topicConfig);
    }

    private JsonObject getTopicConfig(String topicName) {
        if (topicsConfig.containsKey(topicName)) {
            return topicsConfig.getJsonObject(topicName);
        }

        String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
        if (topicsConfig.containsKey(nonVersionTopicName)) {
            return topicsConfig.getJsonObject(nonVersionTopicName);
        }

        return topicsConfig.getJsonObject(ANY_TOPIC_KEY);
    }
}
