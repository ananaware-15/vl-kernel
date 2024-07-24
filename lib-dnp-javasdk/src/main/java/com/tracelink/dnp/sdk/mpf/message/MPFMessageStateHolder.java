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
    private String messageProcessingIdKey;
    private MPFMessageState messageState;
    private String childProcessingId;

    public MPFMessageStateHolder() {}

    /**
     * Gets message processing id key.
     *
     * @return the message processing id key
     */
    public String getMessageProcessingIdKey() {
        return messageProcessingIdKey;
    }

    /**
     * Sets message processing id key.
     *
     * @param messageProcessingIdKey the message processing id key
     */
    public void setMessageProcessingIdKey(String messageProcessingIdKey) {
        this.messageProcessingIdKey = messageProcessingIdKey;
    }

    /**
     * Gets message state.
     *
     * @return the message state
     */
    public MPFMessageState getMessageState() {
        return messageState;
    }

    /**
     * Gets awaiting response message processing id.
     *
     * @return the awaiting response message processing id
     */
    public String getChildProcessingId() {
        return childProcessingId;
    }

    /**
     * Creating message state holder for all states besides AWAITING_RESPONSE
     *
     * @param messageState              message state to set update to
     */
    public void setMessageState(MPFMessageState messageState) {
        this.messageState = messageState;
    }

    /**
     * Creating message state holder for AWAITING_RESPONSE state
     *
     * @param childProcessingId         child processing id to set for AWAITING_RESPONSE state
     */
    public void setMessageState(String childProcessingId) {
        this.messageState = MPFMessageState.AWAITING_RESPONSE;
        this.childProcessingId = childProcessingId;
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
            return this.messageState + ":" + childProcessingId;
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
