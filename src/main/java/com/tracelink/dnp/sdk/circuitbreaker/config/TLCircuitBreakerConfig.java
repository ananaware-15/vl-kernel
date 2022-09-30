package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.ResourceCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.SetUtils;
import org.apache.commons.lang3.StringUtils;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

@SuppressWarnings("unused")
public class TLCircuitBreakerConfig {

    private float failureRateThreshold = 30.0F;
    private float slowCallRateThreshold = 30.0F;
    private int minimumNumberOfCalls = 50;
    private long slowCallDurationThresholdMs = 60000;
    private int permittedNumberOfCallsInHalfOpenState = 10;
    private int slidingWindowSize = 50;
    private long waitDurationInOpenStateMs = 5000;
    private long maxWaitDurationInHalfOpenStateMs = 120000;
    private List<String> recordExceptions = getDefaultRecordExceptions();
    private Set<String> dependsOn = getDefaultDependsOn();

    /**
     * Create a circuit breaker config from a ResourceCircuitBreakerConfigurationTypeDefinition.
     *
     * @param config - ResourceCircuitBreakerConfigurationTypeDefinition
     * @return A new TLCircuitBreakerConfig
     */
    public static TLCircuitBreakerConfig fromConfig(ResourceCircuitBreakerConfigurationTypeDefinition config) {
        return Try.ofNullable(config)
                .flatMap(cfg -> Json.IMPL.convertValueRelaxed(cfg, TLCircuitBreakerConfig.class))
                .orElse(new TLCircuitBreakerConfig());
    }

    /**
     * Create a circuit breaker config from a HandlerCircuitBreakerConfigurationTypeDefinition.
     *
     * @param config - HandlerCircuitBreakerConfigurationTypeDefinition
     * @return A new TLCircuitBreakerConfig
     */
    public static TLCircuitBreakerConfig fromConfig(HandlerCircuitBreakerConfigurationTypeDefinition config) {
        return Try.ofNullable(config)
                .map(cfg -> {
                    if (CollectionUtils.isEmpty(config.getRecordExceptions())) {
                        config.setRecordExceptions(getDefaultRecordExceptions());
                    }
                    return config;
                })
                .flatMap(cfg -> Json.IMPL.convertValueRelaxed(cfg, TLCircuitBreakerConfig.class))
                .map(cfg -> {
                    Set<ResourceCircuitBreakerType> allTypes =
                            new HashSet<>(Arrays.asList(ResourceCircuitBreakerType.values()));

                    Set<ResourceCircuitBreakerType> optOut = config.getOptOutResourceBreakers().stream()
                            .map(ResourceCircuitBreakerType::fromOptOutResourceBreaker)
                            .collect(Collectors.toSet());

                    Set<String> dependsOn = SetUtils.difference(allTypes, optOut).stream()
                            .map(ResourceCircuitBreakerType::name)
                            .collect(Collectors.toSet());

                    return cfg.withDependsOn(dependsOn)
                            .withMaxWaitDurationInHalfOpenStateMs(0L);
                })
                .orElse(new TLCircuitBreakerConfig().withDependsAllResources());
    }

    public TLCircuitBreakerConfig() {
    }

    public float getFailureRateThreshold() {
        return failureRateThreshold;
    }

    public void setFailureRateThreshold(float failureRateThreshold) {
        this.failureRateThreshold = failureRateThreshold;
    }

    public TLCircuitBreakerConfig withFailureRateThreshold(float failureRateThreshold) {
        this.failureRateThreshold = failureRateThreshold;
        return this;
    }

    public float getSlowCallRateThreshold() {
        return slowCallRateThreshold;
    }

    public void setSlowCallRateThreshold(float slowCallRateThreshold) {
        this.slowCallRateThreshold = slowCallRateThreshold;
    }

    public TLCircuitBreakerConfig withSlowCallRateThreshold(float slowCallRateThreshold) {
        this.slowCallRateThreshold = slowCallRateThreshold;
        return this;
    }

    public int getMinimumNumberOfCalls() {
        return minimumNumberOfCalls;
    }

    public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
        this.minimumNumberOfCalls = minimumNumberOfCalls;
    }

    public TLCircuitBreakerConfig withMinimumNumberOfCalls(int minimumNumberOfCalls) {
        this.minimumNumberOfCalls = minimumNumberOfCalls;
        return this;
    }

    public long getSlowCallDurationThresholdMs() {
        return slowCallDurationThresholdMs;
    }

    @JsonIgnore
    public Duration getSlowCallDurationThreshold() {
        return Duration.of(slowCallDurationThresholdMs, ChronoUnit.MILLIS);
    }

    public void setSlowCallDurationThresholdMs(long slowCallDurationThresholdMs) {
        this.slowCallDurationThresholdMs = slowCallDurationThresholdMs;
    }

    public TLCircuitBreakerConfig withSlowCallDurationThresholdMs(long slowCallDurationThresholdMs) {
        this.slowCallDurationThresholdMs = slowCallDurationThresholdMs;
        return this;
    }

    public int getPermittedNumberOfCallsInHalfOpenState() {
        return permittedNumberOfCallsInHalfOpenState;
    }

    public void setPermittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) {
        this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState;
    }

    public TLCircuitBreakerConfig withPermittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) {
        this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState;
        return this;
    }

    public int getSlidingWindowSize() {
        return slidingWindowSize;
    }

    public void setSlidingWindowSize(int slidingWindowSize) {
        this.slidingWindowSize = slidingWindowSize;
    }

    public TLCircuitBreakerConfig withSlidingWindowSize(int slidingWindowSize) {
        this.slidingWindowSize = slidingWindowSize;
        return this;
    }

    public long getWaitDurationInOpenStateMs() {
        return waitDurationInOpenStateMs;
    }

    @JsonIgnore
    public Duration getWaitDurationInOpenState() {
        return Duration.of(waitDurationInOpenStateMs, ChronoUnit.MILLIS);
    }

    public void setWaitDurationInOpenStateMs(long waitDurationInOpenStateMs) {
        this.waitDurationInOpenStateMs = waitDurationInOpenStateMs;
    }

    public TLCircuitBreakerConfig withWaitDurationInOpenStateMs(long waitDurationInOpenStateMs) {
        this.waitDurationInOpenStateMs = waitDurationInOpenStateMs;
        return this;
    }

    public long getMaxWaitDurationInHalfOpenStateMs() {
        return maxWaitDurationInHalfOpenStateMs;
    }

    @JsonIgnore
    public Duration getMaxWaitDurationInHalfOpenState() {
        return Duration.of(maxWaitDurationInHalfOpenStateMs, ChronoUnit.MILLIS);
    }

    public void setMaxWaitDurationInHalfOpenStateMs(long maxWaitDurationInHalfOpenStateMs) {
        this.maxWaitDurationInHalfOpenStateMs = maxWaitDurationInHalfOpenStateMs;
    }

    public TLCircuitBreakerConfig withMaxWaitDurationInHalfOpenStateMs(long maxWaitDurationInHalfOpenStateMs) {
        this.maxWaitDurationInHalfOpenStateMs = maxWaitDurationInHalfOpenStateMs;
        return this;
    }

    public List<String> getRecordExceptions() {
        return recordExceptions;
    }

    public void setRecordExceptions(List<String> recordExceptions) {
        this.recordExceptions = recordExceptions;
    }

    public TLCircuitBreakerConfig withRecordExceptions(List<String> recordExceptions) {
        this.recordExceptions = recordExceptions;
        return this;
    }

    public Set<String> getDependsOn() {
        return dependsOn;
    }

    public void setDependsOn(Set<String> dependsOn) {
        this.dependsOn = dependsOn;
    }

    public TLCircuitBreakerConfig withDependsOn(Set<String> dependsOn) {
        this.dependsOn = dependsOn;
        return this;
    }

    /**
     * Returns getDependsOn() but full interface names for each dependency.
     *
     * @return Interface dependencies
     */
    @JsonIgnore
    public Set<String> getDependsOnInterfaceNames() {
        return dependsOn.stream()
                .map(ResourceCircuitBreakerType::valueOf)
                .map(ResourceCircuitBreakerType::getInterfaceTypeNames)
                .flatMap(Set::stream)
                .collect(Collectors.toSet());
    }

    /**
     * Set that this breaker depends on all resourece breakers.
     *
     * @return The current TLCircuitBreakerConfig, for chaining
     */
    @JsonIgnore
    public TLCircuitBreakerConfig withDependsAllResources() {
        return withDependsOn(Arrays.stream(ResourceCircuitBreakerType.values())
                .map(ResourceCircuitBreakerType::name)
                .collect(Collectors.toSet()));
    }

    /**
     * Convert list of record exceptions class names to an array of Class objects.
     *
     * @return Array of Class objects
     */
    @SuppressWarnings("unchecked")
    @JsonIgnore
    public Class<? extends Throwable>[] getErrorClasses() {
        return recordExceptions.stream()
                .filter(StringUtils::isNotEmpty)
                .map(name -> Try.success(name)
                        .mapTry(Class::forName)
                        .filter(Throwable.class::isAssignableFrom)
                        .getOrElseGet(ex -> null))
                .filter(Objects::nonNull)
                .toArray(Class[]::new);
    }

    /**
     * Create a CircuitBreakerConfig.Builder and initialize with the current values.
     *
     * @return New CircuitBreakerConfig.Builder object
     */
    @JsonIgnore
    public CircuitBreakerConfig.Builder toResilience4jConfigBuilder() {
        var builder = CircuitBreakerConfig.custom()
                .failureRateThreshold(this.getFailureRateThreshold())
                .slowCallRateThreshold(this.getSlowCallRateThreshold())
                .minimumNumberOfCalls(this.getMinimumNumberOfCalls())
                .slowCallDurationThreshold(this.getSlowCallDurationThreshold())
                .permittedNumberOfCallsInHalfOpenState(this.getPermittedNumberOfCallsInHalfOpenState())
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(this.getSlidingWindowSize())
                .waitDurationInOpenState(this.getWaitDurationInOpenState())
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordExceptions(this.getErrorClasses());

        if (maxWaitDurationInHalfOpenStateMs > 0) {
            builder.maxWaitDurationInHalfOpenState(this.getMaxWaitDurationInHalfOpenState());
        }
        return builder;
    }

    static List<String> getDefaultRecordExceptions() {
        return Lists.newArrayList(
                InternalServerErrorException.class.getName(),
                TimeoutException.class.getName());
    }

    private static Set<String> getDefaultDependsOn() {
        return Sets.newHashSet();
    }
}
