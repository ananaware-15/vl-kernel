/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist;

import com.tracelink.dnp.sdk.mpf.message.v2.BaseMessageDetail;

/**
 * Child response details for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageChildResponseDetails extends BaseMessageDetail<MessageChildResponseDetails> {

    private long subscribingAppConsumedTime;
    private long subscribingAppProcessedTime;
    private MessageErrorDetails errorDetails;

    /**
     * Gets subscribing app consumed time.
     *
     * @return the subscribing app consumed time
     */
    public long getSubscribingAppConsumedTime() {
        return subscribingAppConsumedTime;
    }

    /**
     * Sets subscribing app consumed time.
     *
     * @param subscribingAppConsumedTime the subscribing app consumed time
     */
    public void setSubscribingAppConsumedTime(long subscribingAppConsumedTime) {
        this.subscribingAppConsumedTime = subscribingAppConsumedTime;
    }

    /**
     * With subscribing app consumed time message child response details.
     *
     * @param subscribingAppConsumedTime the subscribing app consumed time
     * @return the message child response details
     */
    public MessageChildResponseDetails withSubscribingAppConsumedTime(long subscribingAppConsumedTime) {
        this.subscribingAppConsumedTime = subscribingAppConsumedTime;
        return this;
    }

    /**
     * Gets subscribing app processed time.
     *
     * @return the subscribing app processed time
     */
    public long getSubscribingAppProcessedTime() {
        return subscribingAppProcessedTime;
    }

    /**
     * Sets subscribing app processed time.
     *
     * @param subscribingAppProcessedTime the subscribing app processed time
     */
    public void setSubscribingAppProcessedTime(long subscribingAppProcessedTime) {
        this.subscribingAppProcessedTime = subscribingAppProcessedTime;
    }

    /**
     * With subscribing app processed time message child response details.
     *
     * @param subscribingAppProcessedTime the subscribing app processed time
     * @return the message child response details
     */
    public MessageChildResponseDetails withSubscribingAppProcessedTime(long subscribingAppProcessedTime) {
        this.subscribingAppProcessedTime = subscribingAppProcessedTime;
        return this;
    }

    /**
     * Gets error details.
     *
     * @return the error details
     */
    public MessageErrorDetails getErrorDetails() {
        return errorDetails;
    }

    /**
     * Sets error details.
     *
     * @param errorDetails the error details
     */
    public void setErrorDetails(MessageErrorDetails errorDetails) {
        this.errorDetails = errorDetails;
    }

    /**
     * With error details message child response details.
     *
     * @param errorDetails the error details
     * @return the message child response details
     */
    public MessageChildResponseDetails withErrorDetails(MessageErrorDetails errorDetails) {
        this.errorDetails = errorDetails;
        return this;
    }

    /**
     * Create a MessageChildResponseDetails obj from an existing message.
     *
     * @param <T>     BaseMessageDetail sub-type of message to convert to response details
     * @param message Message to clone
     * @return MessageChildResponseDetails
     */
    public static <T extends BaseMessageDetail<T>> MessageChildResponseDetails convertToMessageResponseDetail(
            T message) {
        return BaseMessageDetail.clone(message, new MessageChildResponseDetails());
    }
}
