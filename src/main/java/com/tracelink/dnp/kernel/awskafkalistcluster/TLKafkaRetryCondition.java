package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.retry.RetryPolicyContext;
import software.amazon.awssdk.core.retry.RetryUtils;
import software.amazon.awssdk.core.retry.conditions.RetryCondition;

import java.io.IOException;

/**
 * The default implementation of RetryCondition used by the microservices. User could
 * extend this class to provide additional custom conditions.
 * The default implementation checks for various conditions in
 * the following order:
 * <ul>
 *   <li>Retry on client exceptions caused by IOException;
 *   <li>Retry on service exceptions that are either 500 internal server
 *       errors, 503 service unavailable errors, service throttling errors or
 *       clock skew errors.
 * </ul>
 */
public class TLKafkaRetryCondition implements RetryCondition {

    private ContextLogger logger;

    public TLKafkaRetryCondition(ContextLogger logger) {
        this.logger = logger;
    }

    @Override
    public boolean shouldRetry(RetryPolicyContext context) {

        var uri = context.request().getUri().toString() + context.request().encodedPath();
        var exception = context.exception();
        var retriesAttempted = context.retriesAttempted();

        logger.debug("AWS Request URI: {}, number of retries: {}, exception: {}", uri, retriesAttempted, exception);
        // Always retry on client exceptions caused by IOException
        if (exception.getCause() instanceof IOException) {
            return true;
        }

        // Only retry on a subset of service exceptions
        if (exception instanceof SdkException) {
            SdkException ase = (SdkException) exception;
            /*
             * For 500 internal server errors and 503 service
             * unavailable errors, we want to retry, but we need to use
             * an exponential back-off strategy so that we don't overload
             * a server with a flood of retries.
             */
            if (RetryUtils.isServiceException(ase)) {
                return true;
            }

            /*
             * Throttling is reported as a 400 error from newer services. To try
             * and smooth out an occasional throttling error, we'll pause and
             * retry, hoping that the pause is long enough for the request to
             * get through the next time.
             */
            if (RetryUtils.isThrottlingException(ase)) {
                return true;
            }

            /*
             * Clock skew exception. If it is then we will get the time offset
             * between the device time and the server time to set the clock skew
             * and then retry the request.
             */
            if (RetryUtils.isClockSkewException(ase)) {
                return true;
            }
        }

        return false;
    }

}
