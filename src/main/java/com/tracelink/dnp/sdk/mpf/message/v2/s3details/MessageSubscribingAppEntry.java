/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details;

/**
 * Subscribing app entry for message for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageSubscribingAppEntry {
    private String appName;
    private long consumedTime;
    private long processedTime;

    /**
     * Gets app name.
     *
     * @return the app name
     */
    public String getAppName() {
        return appName;
    }

    /**
     * Sets app name.
     *
     * @param appName the app name
     */
    public void setAppName(String appName) {
        this.appName = appName;
    }

    public MessageSubscribingAppEntry withAppName(String appName) {
        this.appName = appName;
        return this;
    }

    /**
     * Gets consumed time.
     *
     * @return the consumed time
     */
    public long getConsumedTime() {
        return consumedTime;
    }

    /**
     * Sets consumed time.
     *
     * @param consumedTime the consumed time
     */
    public void setConsumedTime(long consumedTime) {
        this.consumedTime = consumedTime;
    }

    public MessageSubscribingAppEntry withConsumedTime(long consumedTime) {
        this.consumedTime = consumedTime;
        return this;
    }

    /**
     * Gets processed time.
     *
     * @return the processed time
     */
    public long getProcessedTime() {
        return processedTime;
    }

    /**
     * Sets processed time.
     *
     * @param processedTime the processed time
     */
    public void setProcessedTime(long processedTime) {
        this.processedTime = processedTime;
    }

    public MessageSubscribingAppEntry withProcessedTime(long processedTime) {
        this.processedTime = processedTime;
        return this;
    }
}
