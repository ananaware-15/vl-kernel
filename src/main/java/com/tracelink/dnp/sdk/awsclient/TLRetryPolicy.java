package com.tracelink.dnp.sdk.awsclient;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.retry.backoff.BackoffStrategy;
import software.amazon.awssdk.core.retry.conditions.RetryCondition;

import java.time.Duration;
import java.util.Optional;

import static java.time.temporal.ChronoUnit.MILLIS;

public class TLRetryPolicy {


    private static final int DEFAULT_MAX_ERROR_RETRY = 10;

    public static MsRetryPolicyBuilder builder(ContextLogger contextLogger) {
        return new MsRetryPolicyBuilder(contextLogger);
    }

    public static class MsRetryPolicyBuilder {

        private final RetryCondition tlRetryCondition;
        private final BackoffStrategy tlBackoffStrategy;

        private RetryCondition customRetryCondition = null;
        private BackoffStrategy customBackoffStrategy = null;
        private Integer maxError = null;
        private Duration baseDelay = null;
        private Duration throttledBaseDelay = null;
        private Duration maxBackoff = null;

        private MsRetryPolicyBuilder(ContextLogger contextLogger) {
            tlRetryCondition = new TLRetryCondition(contextLogger);
            tlBackoffStrategy = new TLBackoffStrategy();
        }

        /**
         * Create retry policy.
         * @return RetryPolicy
         */
        public RetryPolicy build() {
            RetryCondition buildRetryCondition = Optional.ofNullable(customRetryCondition).orElse(tlRetryCondition);
            int buildMaxError = Optional.ofNullable(maxError).orElse(DEFAULT_MAX_ERROR_RETRY);
            Duration buildBaseDelay = Optional.ofNullable(baseDelay)
                    .orElse(TLBackoffStrategy.TL_DEFAULT_BASE_DELAY);
            Duration buildThrottledBaseDelay = Optional.ofNullable(throttledBaseDelay)
                    .orElse(TLBackoffStrategy.TL_DEFAULT_THROTTLED_BASE_DELAY);
            Duration buildMaxBackoff = Optional.ofNullable(maxBackoff)
                    .orElse(TLBackoffStrategy.TL_DEFAULT_MAX_BACKOFF_IN_MILLISECONDS);
            BackoffStrategy buildBackoffStrategy = Optional.ofNullable(customBackoffStrategy)
                    .orElse(new TLBackoffStrategy(buildBaseDelay, buildThrottledBaseDelay, buildMaxBackoff));

            return RetryPolicy.builder()
                    .retryCondition(buildRetryCondition)
                    .numRetries(buildMaxError)
                    .backoffStrategy(buildBackoffStrategy)
                    .build();
        }

        public void setCustomRetryCondition(RetryCondition customRetryCondition) {
            this.customRetryCondition = customRetryCondition;
        }

        public void setCustomBackoffStrategy(BackoffStrategy customBackoffStrategy) {
            this.customBackoffStrategy = customBackoffStrategy;
        }

        public void setMaxError(Integer maxError) {
            this.maxError = maxError;
        }

        public void setBaseDelay(Integer baseDelay) {
            this.baseDelay = Duration.of(baseDelay, MILLIS);
        }

        public void setThrottledBaseDelay(Integer throttledBaseDelay) {
            this.throttledBaseDelay = Duration.of(throttledBaseDelay, MILLIS);
        }

        public void setMaxBackoff(Integer maxBackoff) {
            this.maxBackoff = Duration.of(maxBackoff, MILLIS);
        }

        public MsRetryPolicyBuilder withCustomRetryCondition(RetryCondition retryCondition) {
            setCustomRetryCondition(retryCondition);
            return this;
        }

        public MsRetryPolicyBuilder withCustomBackoffStrategy(BackoffStrategy customBackoffStrategy) {
            setCustomBackoffStrategy(customBackoffStrategy);
            return this;
        }

        public MsRetryPolicyBuilder withMaxError(Integer maxError) {
            setMaxError(maxError);
            return this;
        }

        public MsRetryPolicyBuilder withBaseDelay(Integer baseDelay) {
            setBaseDelay(baseDelay);
            return this;
        }

        public MsRetryPolicyBuilder withThrottledBaseDelay(Integer throttledBaseDelay) {
            setThrottledBaseDelay(throttledBaseDelay);
            return this;
        }

        public MsRetryPolicyBuilder withMaxBackoff(Integer maxBackoff) {
            setMaxBackoff(maxBackoff);
            return this;
        }

    }
}

