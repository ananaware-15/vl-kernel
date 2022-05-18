package com.tracelink.dnp.sdk.models;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.redis.exception.RedisTimeoutException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.commons.lang3.StringUtils;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

@SuppressWarnings("unused")
public class TLCircuitBreakerConfig {
    private static final String CONFIG_KEY = "eventCircuitBreakerConfig";

    private float failureRateThreshold = 30.0F;
    private float slowCallRateThreshold = 30.0F;
    private int minimumNumberOfCalls = 50;
    private long slowCallDurationThresholdMs = 30000;
    private int permittedNumberOfCallsInHalfOpenState = 10;
    private int slidingWindowSize = 50;
    private long waitDurationInOpenStateMs = 5000;
    private List<String> recordExceptions = Lists.newArrayList(
            InternalServerErrorException.class.getName(),
            TimeoutException.class.getName(),
            TLDBServerBusyException.class.getName(),
            RedisTimeoutException.class.getName());

    /**
     * Converts a JsonObject to a TLCircuitBreakerConfig.
     *
     * @param config - Configuration object with properties that match a TLCircuitBreakerConfig
     * @return A new TLCircuitBreakerConfig
     */
    public static TLCircuitBreakerConfig fromConfig(Map<String, Object> config) {
        return fromConfig(config, CONFIG_KEY);
    }

    /**
     * Converts a JsonObject to a TLCircuitBreakerConfig.
     *
     * @param config    - Configuration object with properties that match a TLCircuitBreakerConfig
     * @param configKey - Key in the configuration that points to the TLCircuitBreakerConfig
     * @return A new TLCircuitBreakerConfig
     */
    public static TLCircuitBreakerConfig fromConfig(Map<String, Object> config, String configKey) {
        if (config.containsKey(configKey)) {
            String json;
            Object cbConfig = config.get(configKey);
            if (cbConfig instanceof String) {
                json = (String) cbConfig;
            } else {
                json = Json.encode(cbConfig).orElse(StringUtils.EMPTY);
            }

            return Json.IMPL.decodeValueRelaxed(json, TLCircuitBreakerConfig.class)
                    .orElse(new TLCircuitBreakerConfig());
        } else {
            return new TLCircuitBreakerConfig();
        }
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
        return CircuitBreakerConfig.custom()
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
    }
}
