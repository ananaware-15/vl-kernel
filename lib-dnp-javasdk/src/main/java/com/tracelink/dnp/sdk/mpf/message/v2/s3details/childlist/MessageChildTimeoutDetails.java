/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist;

/**
 * Child timeout details for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageChildTimeoutDetails {
    private long timeoutInMilliSecsFromEpoch;
    private String timeOutMessageType;
    private String timeOutMessagePayload;

    /**
     * Gets timeout in milli secs from epoch.
     *
     * @return the timeout in milli secs from epoch
     */
    public long getTimeoutInMilliSecsFromEpoch() {
        return timeoutInMilliSecsFromEpoch;
    }

    /**
     * Sets timeout in milli secs from epoch.
     *
     * @param timeoutInMilliSecsFromEpoch the timeout in milli secs from epoch
     */
    public void setTimeoutInMilliSecsFromEpoch(long timeoutInMilliSecsFromEpoch) {
        this.timeoutInMilliSecsFromEpoch = timeoutInMilliSecsFromEpoch;
    }

    /**
     * With timeout in milli secs from epoch message child timeout details.
     *
     * @param timeoutInMilliSecsFromEpoch the timeout in milli secs from epoch
     * @return the message child timeout details
     */
    public MessageChildTimeoutDetails withTimeoutInMilliSecsFromEpoch(long timeoutInMilliSecsFromEpoch) {
        this.timeoutInMilliSecsFromEpoch = timeoutInMilliSecsFromEpoch;
        return this;
    }

    /**
     * Gets time out message type.
     *
     * @return the time out message type
     */
    public String getTimeOutMessageType() {
        return timeOutMessageType;
    }

    /**
     * Sets time out message type.
     *
     * @param timeOutMessageType the time out message type
     */
    public void setTimeOutMessageType(String timeOutMessageType) {
        this.timeOutMessageType = timeOutMessageType;
    }

    /**
     * With time out message type message child timeout details.
     *
     * @param timeOutMessageType the time out message type
     * @return the message child timeout details
     */
    public MessageChildTimeoutDetails withTimeOutMessageType(String timeOutMessageType) {
        this.timeOutMessageType = timeOutMessageType;
        return this;
    }

    /**
     * Gets time out message payload.
     *
     * @return the time out message payload
     */
    public String getTimeOutMessagePayload() {
        return timeOutMessagePayload;
    }

    /**
     * Sets time out message payload.
     *
     * @param timeOutMessagePayload the time out message payload
     */
    public void setTimeOutMessagePayload(String timeOutMessagePayload) {
        this.timeOutMessagePayload = timeOutMessagePayload;
    }

    /**
     * With time out message payload message child timeout details.
     *
     * @param timeOutMessagePayload the time out message payload
     * @return the message child timeout details
     */
    public MessageChildTimeoutDetails withTimeOutMessagePayload(String timeOutMessagePayload) {
        this.timeOutMessagePayload = timeOutMessagePayload;
        return this;
    }
}
