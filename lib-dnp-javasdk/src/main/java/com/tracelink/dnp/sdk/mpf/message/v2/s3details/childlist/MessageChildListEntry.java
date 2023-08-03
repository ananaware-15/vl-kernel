/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist;

import com.tracelink.dnp.sdk.mpf.message.v2.BaseMessageDetail;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;

/**
 * Child list entry for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageChildListEntry extends BaseMessageDetail<MessageChildListEntry> {
    private String s3MessageKey;
    private long responseReceivedTime;
    private long requestTimedOutTime;
    private MessageChildTimeoutDetails timeoutDetails;
    private MessageChildResponseDetails response;

    /**
     * Gets response received time.
     *
     * @return the response received time
     */
    public long getResponseReceivedTime() {
        return responseReceivedTime;
    }

    /**
     * Sets response received time.
     *
     * @param responseReceivedTime the response received time
     */
    public void setResponseReceivedTime(long responseReceivedTime) {
        this.responseReceivedTime = responseReceivedTime;
    }

    /**
     * With response received time message child list entry.
     *
     * @param responseReceivedTime the response received time
     * @return the message child list entry
     */
    public MessageChildListEntry withResponseReceivedTime(long responseReceivedTime) {
        this.responseReceivedTime = responseReceivedTime;
        return this;
    }

    /**
     * Gets request timed out time.
     *
     * @return the request timed out time
     */
    public long getRequestTimedOutTime() {
        return requestTimedOutTime;
    }

    /**
     * Sets request timed out time.
     *
     * @param requestTimedOutTime the request timed out time
     */
    public void setRequestTimedOutTime(long requestTimedOutTime) {
        this.requestTimedOutTime = requestTimedOutTime;
    }

    /**
     * With request timed out time message child list entry.
     *
     * @param requestTimedOutTime the request timed out time
     * @return the message child list entry
     */
    public MessageChildListEntry withRequestTimedOutTime(long requestTimedOutTime) {
        this.requestTimedOutTime = requestTimedOutTime;
        return this;
    }

    /**
     * Gets timeout details.
     *
     * @return the timeout details
     */
    public MessageChildTimeoutDetails getTimeoutDetails() {
        return timeoutDetails;
    }

    /**
     * Sets timeout details.
     *
     * @param timeoutDetails the timeout details
     */
    public void setTimeoutDetails(MessageChildTimeoutDetails timeoutDetails) {
        this.timeoutDetails = timeoutDetails;
    }

    /**
     * With timeout details message child list entry.
     *
     * @param timeoutDetails the timeout details
     * @return the message child list entry
     */
    public MessageChildListEntry withTimeoutDetails(MessageChildTimeoutDetails timeoutDetails) {
        this.timeoutDetails = timeoutDetails;
        return this;
    }

    /**
     * Gets response.
     *
     * @return the response
     */
    public MessageChildResponseDetails getResponse() {
        return response;
    }

    /**
     * Sets response.
     *
     * @param response the response
     */
    public void setResponse(MessageChildResponseDetails response) {
        this.response = response;
    }

    /**
     * With response message child list entry.
     *
     * @param response the response
     * @return the message child list entry
     */
    public MessageChildListEntry withResponse(MessageChildResponseDetails response) {
        this.response = response;
        return this;
    }

    /**
     * Get the s3MessageKey.
     *
     * @return String s3MessageKey
     */
    public String getS3MessageKey() {
        return s3MessageKey;
    }

    /**
     * Set the value for s3MessageKey.
     *
     * @param s3MessageKey String s3MessageKey
     */
    public void setS3MessageKey(String s3MessageKey) {
        this.s3MessageKey = s3MessageKey;
    }

    /**
     * With the s3MessageKey.
     *
     * @param s3MessageKey String s3MessageKey
     * @return the message child list entry
     */
    public MessageChildListEntry withS3MessageKey(String s3MessageKey) {
        this.s3MessageKey = s3MessageKey;
        return this;
    }

    /**
     * Creates a MessageChildListEntry with all the values from the original message
     *
     * @param message The message to copy
     * @return MessageChildListEntry with the same values as the original
     */
    public static MessageChildListEntry convertToChildListEntry(Message message) {
        return BaseMessageDetail.clone(message, new MessageChildListEntry()
                .withS3MessageKey(message.getS3MessageKey()));
    }
}
