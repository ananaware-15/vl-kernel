package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.powermock.api.mockito.PowerMockito;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.retry.RetryPolicyContext;
import software.amazon.awssdk.core.retry.backoff.BackoffStrategy;
import software.amazon.awssdk.http.SdkHttpFullRequest;

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.time.temporal.ChronoUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class TLKafkaBackoffStrategyTest {

    private Duration baseDelay;
    private Duration throttledBaseDelay;
    private Duration maxBackoff;
    private ContextLogger logger;

    @BeforeEach
    public void beforeEach() {
        baseDelay = Duration.of(1, ChronoUnit.SECONDS);
        throttledBaseDelay = Duration.of(2, ChronoUnit.SECONDS);
        maxBackoff = Duration.of(10, ChronoUnit.SECONDS);
        logger = UnitTestUtils.createUnitTestLogger(getClass());
    }

    @Test
    public void testComputeDelayBeforeNextRetry() throws URISyntaxException {
        URI uri = new URI("https://localhost:9000");
        String encodedPath = "/foo/bar";

        SdkHttpFullRequest request = PowerMockito.mock(SdkHttpFullRequest.class);
        PowerMockito.when(request.getUri()).thenReturn(uri);
        PowerMockito.when(request.encodedPath()).thenReturn(encodedPath);

        SdkException ex = SdkException.builder().message("Test exception").cause(new IllegalStateException()).build();

        RetryPolicyContext context = RetryPolicyContext.builder()
                .request(request)
                .exception(ex)
                .build();

        BackoffStrategy strategy = createStrategy();
        Duration duration = strategy.computeDelayBeforeNextRetry(context);
        assertThat(duration, is(notNullValue()));
    }

    @Test
    public void testCalculateExponentialDelay() {
        BackoffStrategy strategy = createStrategy();
        long delay = strategy.calculateExponentialDelay(0, baseDelay, maxBackoff);
        assertThat(delay, is(baseDelay.toMillis()));
    }

    private BackoffStrategy createStrategy() {
        return new TLKafkaBackoffStrategy(baseDelay, throttledBaseDelay, maxBackoff, logger);
    }
}
