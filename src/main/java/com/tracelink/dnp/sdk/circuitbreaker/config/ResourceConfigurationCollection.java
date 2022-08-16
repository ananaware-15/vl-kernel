package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.redis.exception.RedisTimeoutException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.ResourceCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import org.apache.commons.collections4.ListUtils;
import org.apache.kafka.common.KafkaException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

public class ResourceConfigurationCollection {

    private static final List<String> DEFAULT_RECORD_EXCEPTIONS = Lists.newArrayList(
            InternalServerErrorException.class.getName(),
            TimeoutException.class.getName());

    private final Map<String, TLCircuitBreakerConfig> configMap = Maps.newHashMap();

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
        TLCircuitBreakerConfig tldbConfig = getTldbConfig(config.getTldbCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.TLDB, tldbConfig);

        TLCircuitBreakerConfig opaConfig = TLCircuitBreakerConfig.fromConfig(config.getOpaCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.OPA, opaConfig);

        TLCircuitBreakerConfig redisConfig = getRedisConfig(config.getRedisCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.REDIS, redisConfig);

        TLCircuitBreakerConfig s3Config = getAwsConfig(config.getS3CircuitBreaker());
        setConfig(ResourceCircuitBreakerType.S3, s3Config);

        TLCircuitBreakerConfig esConfig = getAwsConfig(config.getElasticsearchCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.ELASTICSEARCH, esConfig);

        TLCircuitBreakerConfig kafkaConfig = getKafkaConfig(config.getKafkaCircuitBreaker());
        setConfig(ResourceCircuitBreakerType.KAFKA, kafkaConfig);
    }

    private TLCircuitBreakerConfig getTldbConfig(ResourceCircuitBreakerConfigurationTypeDefinition config) {
        return Optional.ofNullable(config)
                .map(TLCircuitBreakerConfig::fromConfig)
                .orElse(new TLCircuitBreakerConfig()
                        .withRecordExceptions(recordExceptions(TLDBServerBusyException.class)));
    }

    private TLCircuitBreakerConfig getRedisConfig(ResourceCircuitBreakerConfigurationTypeDefinition config) {
        return Optional.ofNullable(config)
                .map(TLCircuitBreakerConfig::fromConfig)
                .orElse(new TLCircuitBreakerConfig()
                        .withRecordExceptions(recordExceptions(RedisTimeoutException.class)));
    }

    private TLCircuitBreakerConfig getAwsConfig(ResourceCircuitBreakerConfigurationTypeDefinition config) {
        return Optional.ofNullable(config)
                .map(TLCircuitBreakerConfig::fromConfig)
                .orElse(new TLCircuitBreakerConfig()
                        .withRecordExceptions(recordExceptions(ApiCallTimeoutException.class)));
    }

    private TLCircuitBreakerConfig getKafkaConfig(ResourceCircuitBreakerConfigurationTypeDefinition config) {
        return Optional.ofNullable(config)
                .map(TLCircuitBreakerConfig::fromConfig)
                .orElse(new TLCircuitBreakerConfig()
                        .withRecordExceptions(recordExceptions(KafkaException.class)));
    }

    private void setConfig(ResourceCircuitBreakerType type, TLCircuitBreakerConfig config) {
        type.getInterfaceTypeNames().forEach(name -> configMap.put(name, config));
    }

    @SafeVarargs
    private static List<String> recordExceptions(Class<? extends Throwable>... classes) {
        List<String> newExceptions = Arrays.stream(classes).map(Class::getName).collect(Collectors.toList());
        return ListUtils.union(DEFAULT_RECORD_EXCEPTIONS, newExceptions);
    }
}
