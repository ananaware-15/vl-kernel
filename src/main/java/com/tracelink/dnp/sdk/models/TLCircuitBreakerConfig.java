package com.tracelink.dnp.sdk.models;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

import java.time.Duration;
import java.time.temporal.ChronoUnit;

@SuppressWarnings("unused")
public class TLCircuitBreakerConfig {
    private float failureRateThreshold = 30.0F;
    private float slowCallRateThreshold = 30.0F;
    private int minimumNumberOfCalls = 50;
    private long slowCallDurationThresholdMs = 30000;
    private int permittedNumberOfCallsInHalfOpenState = 10;
    private int slidingWindowSize = 50;
    private long waitDurationInOpenStateMs = 5000;

    public TLCircuitBreakerConfig() {
    }

    /**
     * Converts a JsonObject to a TLCircuitBreakerConfig.
     *
     * @param config - Configuration object with properties that match a TLCircuitBreakerConfig
     * @return A new TLCircuitBreakerConfig
     */
    public static TLCircuitBreakerConfig fromConfig(JsonObject config) {
        return Try.ofNullable(config)
                .map(JsonObject::toString)
                .flatMap(json -> Json.IMPL.decodeValueRelaxed(json, TLCircuitBreakerConfig.class))
                .orElse(new TLCircuitBreakerConfig());
    }

    public float getFailureRateThreshold() {
        return failureRateThreshold;
    }

    public void setFailureRateThreshold(float failureRateThreshold) {
        this.failureRateThreshold = failureRateThreshold;
    }

    public float getSlowCallRateThreshold() {
        return slowCallRateThreshold;
    }

    public void setSlowCallRateThreshold(float slowCallRateThreshold) {
        this.slowCallRateThreshold = slowCallRateThreshold;
    }

    public int getMinimumNumberOfCalls() {
        return minimumNumberOfCalls;
    }

    public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
        this.minimumNumberOfCalls = minimumNumberOfCalls;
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

    public int getPermittedNumberOfCallsInHalfOpenState() {
        return permittedNumberOfCallsInHalfOpenState;
    }

    public void setPermittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) {
        this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState;
    }

    public int getSlidingWindowSize() {
        return slidingWindowSize;
    }

    public void setSlidingWindowSize(int slidingWindowSize) {
        this.slidingWindowSize = slidingWindowSize;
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
                .automaticTransitionFromOpenToHalfOpenEnabled(true);
    }
}
