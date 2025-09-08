package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Maps;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.ResourceCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;
import java.util.Optional;

public class ResourceConfigurationCollection {

    private final Map<String, TLCircuitBreakerConfig> configMap = Maps.newHashMap();

    public ResourceConfigurationCollection() {
        // Use an empty config to initialize the defaults
        updateConfig(new KernelConfigurationSettingsTypeDefinition());
    }

    /**
     * Get the circuit breaker configuration for the given target interface.
     *
     * @param targetInterface - Resource interface
     * @return TLCircuitBreakerConfig
     */
    public TLCircuitBreakerConfig getConfig(Class<?> targetInterface) {
        return Optional.ofNullable(configMap.get(targetInterface.getName()))
                .orElse(new TLCircuitBreakerConfig());
    }

    /**
     * Update configuration.
     *
     * @param config - Kernel configuration
     */
    public void updateConfig(KernelConfigurationSettingsTypeDefinition config) {
        TLCircuitBreakerConfig tldbConfig =
                createConfig(ResourceCircuitBreakerType.TLDB, config.getTldbCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.TLDB, tldbConfig);

        TLCircuitBreakerConfig opaConfig =
                createConfig(ResourceCircuitBreakerType.OPA, config.getOpaCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.OPA, opaConfig);

        TLCircuitBreakerConfig redisConfig =
                createConfig(ResourceCircuitBreakerType.REDIS, config.getRedisCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.REDIS, redisConfig);

        TLCircuitBreakerConfig s3Config =
                createConfig(ResourceCircuitBreakerType.S3, config.getS3CircuitBreaker());
        setConfig(ResourceCircuitBreakerType.S3, s3Config);

        TLCircuitBreakerConfig esConfig =
                createConfig(ResourceCircuitBreakerType.ELASTICSEARCH, config.getElasticsearchCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.ELASTICSEARCH, esConfig);

        TLCircuitBreakerConfig kafkaConfig =
                createConfig(ResourceCircuitBreakerType.KAFKA, config.getKafkaCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.KAFKA, kafkaConfig);
    }

    private TLCircuitBreakerConfig createConfig(ResourceCircuitBreakerType type,
                                                ResourceCircuitBreakerConfigurationTypeDefinition config) {
        JsonObject resourceConfig = DefaultConfiguration.getResourceConfig(type)
                .mergeIn(Try.ofNullable(config).flatMap(JsonObject::mapFrom).orElse(new JsonObject()));
        return TLCircuitBreakerConfig.fromResourceConfig(resourceConfig);
    }

    private void setConfig(ResourceCircuitBreakerType type, TLCircuitBreakerConfig config) {
        type.getInterfaceTypeNames().forEach(name -> configMap.put(name, config));
    }
}
