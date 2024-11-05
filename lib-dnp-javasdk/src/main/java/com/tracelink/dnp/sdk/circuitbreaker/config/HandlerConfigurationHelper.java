package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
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
    private ContextLogger logger;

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

    /**
     * Construct HandlerConfigurationHelper.
     * @param logger - Context logger
     * @param moduleContext - Module context
     */
    public HandlerConfigurationHelper(ContextLogger logger, ModuleContext moduleContext) {
        this.logger = logger;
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
        logger.info("Getting circuit breaker config for topic '{}' of type '{}'", topicName, breakerType);
        Set<String> depends = Sets.newHashSet(globalDependencies);
        depends.remove(topicName);
        logger.info("Getting circuit breaker config for topic '{}' with dependencies '{}'",
                topicName, globalDependencies);

        JsonObject config = getConfigForTopic(breakerType, topicName);
        logger.info("Getconfig for topic '{}': {}", topicName, config);

        var handlerConfig = TLCircuitBreakerConfig.fromHandlerConfig(config);
        logger.info("HandlerConfig for topic '{}': {}", topicName, handlerConfig);
        handlerConfig.addDependsOn(depends);
        logger.info("HandleConfigWithDepends for topic '{}': {}", topicName, handlerConfig);
        return handlerConfig;
    }

    /**
     * Get the circuit breaker configuration for the given topic & custom CB.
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
        logger.info("TopicConfig for topic '{}': {}", topicName, topicConfig);

        var defaultConfig = DefaultConfiguration.getConfigForType(breakerType);
        logger.info("Default config for topic '{}': {}", topicName, defaultConfig);
        logger.info("Base config for topic '{}': {}", topicName, baseConfig);
        defaultConfig.mergeIn(baseConfig).mergeIn(topicConfig);
        logger.info("Merged config for topic '{}': {}", topicName, defaultConfig);
        return defaultConfig;
    }

    private JsonObject getTopicConfig(String topicName) {
        if (topicsConfig.containsKey(topicName)) {
            var temp = topicsConfig.getJsonObject(topicName);
            logger.info("versionedTopicsConfig for topic '{}': {}", topicName, temp);
            return temp;
        }
        String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
        if (topicsConfig.containsKey(nonVersionTopicName)) {
            var temp = topicsConfig.getJsonObject(nonVersionTopicName);
            logger.info("nonVersiontopicsConfig for topic '{}': {}", topicName, temp);
            return temp;
        }

        var temp = topicsConfig.getJsonObject(ANY_TOPIC_KEY);
        logger.info("Default for topic '{}': {}", topicName, temp);
        return temp;
    }
}
