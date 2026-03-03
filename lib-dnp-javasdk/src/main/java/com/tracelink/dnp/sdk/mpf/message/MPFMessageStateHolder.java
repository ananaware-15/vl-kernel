/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;

/**
 * Message State Holder object to hold message state information to set in REDIS
 * Created by hpham on 19Jul2024
 */
public class MPFMessageStateHolder {

    public static final String MESSAGE_STATE_PREFIX = "MPFMessageState:";
    private String messageProcessingIdKey;
    private MPFMessageState messageState;
    private String childProcessingId;
    private long childProcessingStartedTime;
    private String targetMessageService;

    public MPFMessageStateHolder() {}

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
     * Gets awaiting response message processing started time.
     *
     * @return the awaiting response message processing started time
     */
    public long getChildProcessingStartedTime() {
        return childProcessingStartedTime;
    }

    /**
     * Gets target message service
     *
     * @return the target message service
     */
    public String getTargetMessageService() {
        return targetMessageService;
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
     * @param childProcessingId          child processing id to set for AWAITING_RESPONSE state
     * @param childProcessingStartedTime messageProcessingStartedTime of child message
     */
    public void setMessageState(String childProcessingId, long childProcessingStartedTime) {
        this.messageState = MPFMessageState.AWAITING_RESPONSE;
        this.childProcessingId = childProcessingId;
        this.childProcessingStartedTime = childProcessingStartedTime;
    }

    /**
     * Creating message state holder for AWAITING_RESPONSE state
     *
     * @param targetMessageService      target message service to set for AWAITING_RESPONSE state
     */
    public void setMessageState(String targetMessageService) {
        this.messageState = MPFMessageState.AWAITING_RESPONSE;
        this.targetMessageService = targetMessageService;
    }

    /**
     * Get message state key for redis update
     *
     * @return messageStateKey
     */
    public String getMessageStateKeyForMemcached() {
        return MESSAGE_STATE_PREFIX + messageProcessingIdKey;
    }

    /**
     * Get message state value for redis update
     *
     * @return message state value
     */
    public String getMessageStateValueForMemcached() {
        if (messageState.equals(MPFMessageState.AWAITING_RESPONSE)) {
            return String.join(COLON_DELIMITER, this.messageState.toString(), targetMessageService);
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
