/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

/**
 * Configuration for backoff retry algorithm in case request fails
 * Created by jpowell on 24Mar2022
 */
public class MessageRetrialConfiguration {
    private int maxRetryCount;
    private long parkBackOffInSeconds;

    /**
     * Gets maximum retry count.
     *
     * @return the maximum retry count
     */
    public int getMaxRetryCount() {
        return maxRetryCount;
    }

    /**
     * Sets maximum retry count.
     *
     * @param maxRetryCount the maximum retry count
     */
    public void setMaxRetryCount(int maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
    }

    /**
     * With maximum retry count.
     *
     * @param maxRetryCount the maximum retry count.
     * @return the message retrial configuration
     */
    public MessageRetrialConfiguration withMaxRetryCount(int maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
        return this;
    }

    /**
     * Gets park backoff in seconds for backoff retry algorithm
     *
     * @return the park backoff in seconds for backoff retry algorithm
     */
    public long getParkBackOffInSeconds() {
        return parkBackOffInSeconds;
    }

    /**
     * Sets park backoff in seconds for backoff retry algorithm.
     *
     * @param parkBackOffInSeconds the park backoff in seconds for backoff retry algorithm
     */
    public void setParkBackOffInSeconds(long parkBackOffInSeconds) {
        this.parkBackOffInSeconds = parkBackOffInSeconds;
    }

    /**
     * With park backoff in seconds for backoff retry algorithm.
     *
     * @param parkBackOffInSeconds the park backoff in seconds for backoff retry algorithm
     * @return the message retrial configuration
     */
    public MessageRetrialConfiguration withParkBackOffInSeconds(long parkBackOffInSeconds) {
        this.parkBackOffInSeconds = parkBackOffInSeconds;
        return this;
    }
}
