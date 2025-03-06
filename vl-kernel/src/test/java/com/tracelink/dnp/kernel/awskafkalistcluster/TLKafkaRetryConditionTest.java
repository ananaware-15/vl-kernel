package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.powermock.api.mockito.PowerMockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.core.retry.RetryPolicyContext;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.http.SdkHttpFullRequest;

import java.io.IOException;
import java.net.URI;
import java.util.NoSuchElementException;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class TLKafkaRetryConditionTest {

    private TLKafkaRetryCondition retryCondition;

    @BeforeEach
    public void beforeEach() {
        retryCondition = new TLKafkaRetryCondition(UnitTestUtils.createUnitTestLogger(getClass()));
    }

    @Test
    public void testShouldRetryIOException() {
        SdkException ex = SdkException.builder().message("testShouldRetryIOException")
                .cause(new IOException())
                .build();
        runTest(ex, true);
    }

    @Test
    public void testShouldRetryServiceException() {
        SdkServiceException ex = SdkServiceException.builder().message("testShouldRetryServiceException")
                .statusCode(HttpStatusCode.INTERNAL_SERVER_ERROR)
                .build();
        runTest(ex, true);
    }

    @Test
    public void testShouldRetryThrottlingException() {
        SdkServiceException ex = SdkServiceException.builder().message("testShouldRetryThrottlingException")
                .statusCode(HttpStatusCode.THROTTLING)
                .build();
        runTest(ex, true);
    }

    @Test
    public void testShouldRetryClockSkewException() {
        AwsErrorDetails errorDetails = AwsErrorDetails.builder().errorCode("RequestTimeTooSkewed").build();
        AwsServiceException ex = AwsServiceException.builder().message("testShouldRetryClockSkewException")
                .awsErrorDetails(errorDetails)
                .build();
        runTest(ex, true);
    }

    @Test
    public void testShouldRetryFalse() {
        SdkException ex = SdkException.builder().message("Test IOException")
                .cause(new NoSuchElementException())
                .build();
        runTest(ex, false);
    }

    private void runTest(SdkException ex, boolean expectedResult) {
        RetryPolicyContext context = createContext(ex);

        boolean retry = retryCondition.shouldRetry(context);
        assertThat(retry, is(expectedResult));
    }

    private RetryPolicyContext createContext(SdkException ex) {
        URI uri = Try.of(() -> new URI("https://localhost:9000")).orElseThrow(RuntimeException::new);
        String encodedPath = "/foo/bar";

        SdkHttpFullRequest request = PowerMockito.mock(SdkHttpFullRequest.class);
        PowerMockito.when(request.getUri()).thenReturn(uri);
        PowerMockito.when(request.encodedPath()).thenReturn(encodedPath);

        return RetryPolicyContext.builder()
                .request(request)
                .retriesAttempted(0)
                .exception(ex)
                .build();
    }
}
