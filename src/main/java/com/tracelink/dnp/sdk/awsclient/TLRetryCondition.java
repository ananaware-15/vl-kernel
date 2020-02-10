package com.tracelink.dnp.sdk.awsclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.retry.RetryPolicyContext;
import software.amazon.awssdk.core.retry.RetryUtils;
import software.amazon.awssdk.core.retry.conditions.RetryCondition;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

import java.io.IOException;

import static com.tracelink.dnp.sdk.utils.Utils.createLogger;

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
public class TLRetryCondition implements RetryCondition {

    private ContextLogger contextLogger;

    public TLRetryCondition(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
    }

    @Override
    public boolean shouldRetry(RetryPolicyContext context) {

        var uri = context.request().getUri().toString() + context.request().encodedPath();
        var exception = context.exception();
        var retriesAttempted = context.retriesAttempted();

        // Always retry on client exceptions caused by IOException
        if (exception.getCause() instanceof IOException) {
            contextLogger.debug(
                    String.format("IOException executing AWS call [%s]. Retries attempted [%s]",
                            uri, retriesAttempted));
            return true;
        }

        // Only retry on a subset of service exceptions
        if (exception instanceof SdkException) {
            SdkException ase = (SdkException) exception;

            // Never retry on no such key
            if (ase instanceof NoSuchKeyException) {
                return false;
            }

            /*
             * For 500 internal server errors and 503 service
             * unavailable errors, we want to retry, but we need to use
             * an exponential back-off strategy so that we don't overload
             * a server with a flood of retries.
             */
            if (RetryUtils.isServiceException(ase)) {
                contextLogger.debug(
                        String.format("Retryable Service Exception executing AWS call [%s]. Retries attempted [%s]",
                                uri, retriesAttempted));
                return true;
            }

            /*
             * Throttling is reported as a 400 error from newer services. To try
             * and smooth out an occasional throttling error, we'll pause and
             * retry, hoping that the pause is long enough for the request to
             * get through the next time.
             */
            if (RetryUtils.isThrottlingException(ase)) {
                contextLogger.debug(
                        String.format("Throttling Exception executing AWS call. [%s]. Retries attempted [%s]",
                                uri, retriesAttempted));
                return true;
            }

            /*
             * Clock skew exception. If it is then we will get the time offset
             * between the device time and the server time to set the clock skew
             * and then retry the request.
             */
            if (RetryUtils.isClockSkewException(ase)) {
                contextLogger.debug(
                        String.format("Clock Skew Error executing AWS call. [%s]. Retries attempted [%s]",
                                uri, retriesAttempted));
                return true;
            }
        }

        return false;
    }

}