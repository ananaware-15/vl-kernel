package com.tracelink.dnp.sdk.circuitbreaker;

public interface TLCircuitBreakerMetrics {
    /**
     * Returns the total number of calls that have passed through the circuit breaker.
     *
     * @return the total number of calls that have passed through the circuit breaker
     */
    long getTotalNumberOfCalls();

    /**
     * Returns the current number of successful calls.
     *
     * @return the current number of successful calls
     */
    long getNumberOfSuccessfulCalls();

    /**
     * Returns the current number of successful calls which were slower than a certain threshold.
     *
     * @return the current number of successful calls which were slower than a certain threshold
     */
    long getNumberOfSlowSuccessfulCalls();

    /**
     * Returns the current number of failed buffered calls.
     *
     * @return the current number of failed buffered calls
     */
    long getNumberOfFailedCalls();

    /**
     * Returns the current number of failed calls which were slower than a certain threshold.
     *
     * @return the current number of failed calls which were slower than a certain threshold
     */
    long getNumberOfSlowFailedCalls();

    /**
     * Returns the current number of not permitted calls, when the state is OPEN.
     *
     * @return the current number of not permitted calls
     */
    long getNumberOfNotPermittedCalls();

    /**
     * Returns the current failure rate in percentage.
     *
     * @return the failure rate in percentage
     */
    double getFailureRate();

    /**
     * Returns the current percentage of calls which were slower than a certain threshold.
     *
     * @return the slow call rate in percentage
     */
    double getSlowCallRate();
}
