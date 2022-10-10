package com.tracelink.dnp.sdk.circuitbreaker.metrics.impl;

import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLSnapshot;
import com.tracelink.dnp.utils.parser.Json;

import java.time.Duration;

public class TLSnapshotImpl implements TLSnapshot {

    private final long totalNumberOfCalls;
    private final long successfulCalls;
    private final long slowSuccessfulCalls;
    private final long failedCalls;
    private final long slowFailedCalls;
    private final long durationInMillis;

    private TLSnapshotImpl(Builder builder) {
        this.totalNumberOfCalls = builder.successfulCalls + builder.failedCalls;
        this.successfulCalls = builder.successfulCalls;
        this.slowSuccessfulCalls = builder.slowSuccessfulCalls;
        this.failedCalls = builder.failedCalls;
        this.slowFailedCalls = builder.slowFailedCalls;
        this.durationInMillis = builder.durationInMillis;
    }

    @Override
    public Duration getTotalDuration() {
        return Duration.ofMillis(durationInMillis);
    }

    @Override
    public Duration getAverageDuration() {
        return totalNumberOfCalls == 0
                ? Duration.ZERO
                : Duration.ofMillis(durationInMillis / totalNumberOfCalls);
    }

    @Override
    public long getTotalNumberOfSlowCalls() {
        return slowSuccessfulCalls + slowFailedCalls;
    }

    @Override
    public long getNumberOfSlowSuccessfulCalls() {
        return slowSuccessfulCalls;
    }

    @Override
    public long getNumberOfSlowFailedCalls() {
        return slowFailedCalls;
    }

    @Override
    public double getSlowCallRate() {
        return totalNumberOfCalls == 0
                ? 0f
                : getTotalNumberOfSlowCalls() * 100.0f / totalNumberOfCalls;
    }

    @Override
    public long getNumberOfSuccessfulCalls() {
        return successfulCalls;
    }

    @Override
    public long getNumberOfFailedCalls() {
        return failedCalls;
    }

    @Override
    public long getTotalNumberOfCalls() {
        return totalNumberOfCalls;
    }

    @Override
    public double getFailureRate() {
        return totalNumberOfCalls == 0
                ? 0.0f
                : failedCalls * 100f / totalNumberOfCalls;
    }

    @Override
    public String toString() {
        return Json.encode(this).orElse("{}");
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private long successfulCalls;
        private long slowSuccessfulCalls;
        private long failedCalls;
        private long slowFailedCalls;
        private long durationInMillis;

        public Builder withSuccessfulCalls(long successfulCalls) {
            this.successfulCalls = successfulCalls;
            return this;
        }

        public Builder withSlowSuccessfulCalls(long slowSuccessfulCalls) {
            this.slowSuccessfulCalls = slowSuccessfulCalls;
            return this;
        }

        public Builder withFailedCalls(long failedCalls) {
            this.failedCalls = failedCalls;
            return this;
        }

        public Builder withSlowFailedCalls(long slowFailedCalls) {
            this.slowFailedCalls = slowFailedCalls;
            return this;
        }

        public Builder withDurationInMillis(long durationInMillis) {
            this.durationInMillis = durationInMillis;
            return this;
        }

        public TLSnapshot build() {
            return new TLSnapshotImpl(this);
        }
    }
}
