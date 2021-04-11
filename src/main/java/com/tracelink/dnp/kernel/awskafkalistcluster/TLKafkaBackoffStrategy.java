package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import software.amazon.awssdk.core.retry.RetryPolicyContext;
import software.amazon.awssdk.core.retry.RetryUtils;
import software.amazon.awssdk.core.retry.backoff.BackoffStrategy;
import software.amazon.awssdk.core.retry.backoff.EqualJitterBackoffStrategy;
import software.amazon.awssdk.core.retry.backoff.FullJitterBackoffStrategy;

import java.time.Duration;

import static java.time.temporal.ChronoUnit.MILLIS;

public class TLKafkaBackoffStrategy implements BackoffStrategy {

    /**
     * Default base sleep time (milliseconds) for non-throttled exceptions.
     **/
    static final Duration TL_DEFAULT_BASE_DELAY = Duration.of(100, MILLIS);

    /**
     * Default base sleep time (milliseconds) for throttled exceptions.
     **/
    static final Duration TL_DEFAULT_THROTTLED_BASE_DELAY = Duration.of(100, MILLIS);

    /**
     * Default maximum back-off time before retrying a request.
     */
    static final Duration TL_DEFAULT_MAX_BACKOFF_IN_MILLISECONDS = Duration.of(20 * 1000, MILLIS);

    /**
     * Maximum retry limit. Avoids integer overflow issues.
     * If the value is greater than 30, there can be integer overflow issues during delay calculation.
     **/
    private static final int MAX_RETRIES = 30;
    private static ContextLogger logger;

    private final BackoffStrategy fullJitterBackoffStrategy;
    private final BackoffStrategy equalJitterBackoffStrategy;

    TLKafkaBackoffStrategy() {
        fullJitterBackoffStrategy = FullJitterBackoffStrategy.builder()
                .baseDelay(TL_DEFAULT_BASE_DELAY)
                .maxBackoffTime(TL_DEFAULT_MAX_BACKOFF_IN_MILLISECONDS)
                .build();

        equalJitterBackoffStrategy = EqualJitterBackoffStrategy.builder()
                .baseDelay(TL_DEFAULT_THROTTLED_BASE_DELAY)
                .maxBackoffTime(TL_DEFAULT_MAX_BACKOFF_IN_MILLISECONDS)
                .build();
    }

    TLKafkaBackoffStrategy(final Duration baseDelay, final Duration throttledBaseDelay, final Duration maxBackoff) {
        fullJitterBackoffStrategy = FullJitterBackoffStrategy.builder()
                .baseDelay(baseDelay)
                .maxBackoffTime(maxBackoff)
                .build();

        equalJitterBackoffStrategy = EqualJitterBackoffStrategy.builder()
                .baseDelay(throttledBaseDelay)
                .maxBackoffTime(maxBackoff)
                .build();
    }

    @Override
    public Duration computeDelayBeforeNextRetry(RetryPolicyContext context) {
        /*
         * We use the full jitter scheme for non-throttled exceptions and the
         * equal jitter scheme for throttled exceptions.  This gives a preference
         * to quicker response and larger retry distribution for service errors
         * and guarantees a minimum delay for throttled exceptions.
         */
        var uri = context.request().getUri().toString() + context.request().encodedPath();
        logger.debug("AWS Request URI: {}, Number of retries: {}, Exception: {}", uri,
                context.retriesAttempted(), context.exception());
        if (RetryUtils.isThrottlingException(context.exception())) {
            return equalJitterBackoffStrategy.computeDelayBeforeNextRetry(context);
        } else {
            return fullJitterBackoffStrategy.computeDelayBeforeNextRetry(context);
        }
    }

    @Override
    public int calculateExponentialDelay(int retriesAttempted, Duration baseDelay, Duration maxBackoffTime) {
        int retries = Math.min(retriesAttempted, MAX_RETRIES);
        return (int) Math.min((1L << retries) * baseDelay.toMillis(), maxBackoffTime.toMillis());
    }

}
