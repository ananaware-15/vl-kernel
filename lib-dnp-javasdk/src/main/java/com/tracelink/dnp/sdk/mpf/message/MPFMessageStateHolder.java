/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;

/**
 * Message State Holder object to hold message state information to set in REDIS
 * Created by hpham on 19Jul2024
 */
public class MPFMessageStateHolder {

    public static final String MESSAGE_STATE_PREFIX = "MPFMessageState:";
    private final String messageProcessingIdKey;
    private MPFMessageState messageState;
    private String awaitingResponseMessageProcessingId;

    /**
     * Creating message state holder for all states besides AWAITING_RESPONSE
     *
     * @param messageProcessingIdKey    messageProcessingId key to update message state
     * @param messageState              message state to set update to
     */
    public MPFMessageStateHolder(String messageProcessingIdKey, MPFMessageState messageState) {
        this.messageProcessingIdKey = messageProcessingIdKey;
        this.messageState = messageState;
    }

    /**
     * Creating message state holder for AWAITING_RESPONSE state
     *
     * @param messageProcessingIdKey    messageProcessingId key to update message state
     * @param childProcessingId         child processing id to set for AWAITING_RESPONSE state
     */
    public MPFMessageStateHolder(String messageProcessingIdKey, String childProcessingId) {
        this.messageProcessingIdKey = messageProcessingIdKey;
        this.messageState = MPFMessageState.AWAITING_RESPONSE;
        this.awaitingResponseMessageProcessingId = childProcessingId;
    }

    /**
     * Get message state key for redis update
     *
     * @return messageStateKey
     */
    public String getMessageStateKeyForRedis() {
        return MESSAGE_STATE_PREFIX + messageProcessingIdKey;
    }

    /**
     * Get message state value for redis update
     *
     * @return message state value
     */
    public String getMessageStateValueForRedis() {
        if (messageState.equals(MPFMessageState.AWAITING_RESPONSE)) {
            return this.messageState + ":" + awaitingResponseMessageProcessingId;
        } else {
            return messageState.name();
        }
    }

    /**
     * Set message state to ERROR state
     */
    public void setErrorMessageState() {
        this.messageState = MPFMessageState.ERROR;
    }

}
