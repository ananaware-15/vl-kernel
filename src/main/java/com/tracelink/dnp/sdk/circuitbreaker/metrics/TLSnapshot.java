package com.tracelink.dnp.sdk.circuitbreaker.metrics;

import com.tracelink.dnp.sdk.circuitbreaker.metrics.impl.TLSnapshotImpl;

import java.time.Duration;

public interface TLSnapshot {

    /**
     * Returns the current total duration of all calls.
     *
     * @return the current total duration of all calls
     */
    Duration getTotalDuration();

    /**
     * Returns the current average duration of all calls.
     *
     * @return the current average duration of all calls
     */
    Duration getAverageDuration();

    /**
     * Returns the current number of calls which were slower than a certain threshold.
     *
     * @return the current number of calls which were slower than a certain threshold
     */
    long getTotalNumberOfSlowCalls();

    /**
     * Returns the current number of successful calls which were slower than a certain threshold.
     *
     * @return the current number of successful calls which were slower than a certain threshold
     */
    long getNumberOfSlowSuccessfulCalls();

    /**
     * Returns the current number of failed calls which were slower than a certain threshold.
     *
     * @return the current number of failed calls which were slower than a certain threshold
     */
    long getNumberOfSlowFailedCalls();

    /**
     * Returns the current percentage of calls which were slower than a certain threshold.
     *
     * @return the current percentage of calls which were slower than a certain threshold
     */
    double getSlowCallRate();

    /**
     * Returns the current number of successful calls.
     *
     * @return the current number of successful calls
     */
    long getNumberOfSuccessfulCalls();

    /**
     * Returns the current number of failed calls.
     *
     * @return the current number of failed calls
     */
    long getNumberOfFailedCalls();

    /**
     * Returns the current total number of all calls.
     *
     * @return the current total number of all calls
     */
    long getTotalNumberOfCalls();

    /**
     * Returns the current failure rate in percentage.
     *
     * @return the current failure rate in percentage
     */
    double getFailureRate();

    static TLSnapshotImpl.Builder builder() {
        return new TLSnapshotImpl.Builder();
    }
}
