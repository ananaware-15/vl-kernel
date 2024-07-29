/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Set;

/**
 * Class that represents a message and its processors inside the OffsetTracker
 */
public class MessageTracker {

    private int pendingHandlerCounter = -1;
    private Boolean isReadyToCommit = false;
    private Set<TLMessageProcessor> messageProcessors;
    private final Pair<String, String> messageProcessingIdTypePair;
    private MessageAdapter messageAdapter;

    private boolean isSkipped;

    public MessageTracker(Pair<String, String> messageProcessingIdTypePair) {
        this.messageProcessingIdTypePair = messageProcessingIdTypePair;
    }

    public Set<TLMessageProcessor> getHandlers() {
        return messageProcessors;
    }

    public void setHandlers(Set<TLMessageProcessor> messageProcessors) {
        this.messageProcessors = messageProcessors;
    }

    public int getPendingHandlerCounter() {
        return pendingHandlerCounter;
    }

    public void setPendingHandlerCounter(int pendingHandlerCounter) {
        this.pendingHandlerCounter = pendingHandlerCounter;
    }

    public Pair<String, String> getMessageProcessingIdTypePair() {
        return messageProcessingIdTypePair;
    }

    public boolean isSkipped() {
        return isSkipped;
    }

    public void setSkipped(boolean skipped) {
        isSkipped = skipped;
    }

    public Boolean isReadyToCommit() {
        return isReadyToCommit;
    }

    public void setReadyToCommit(Boolean readyToCommit) {
        isReadyToCommit = readyToCommit;
    }

    public MessageAdapter getMessageAdapter() {
        return messageAdapter;
    }

    public void setMessageAdapter(MessageAdapter messageAdapter) {
        this.messageAdapter = messageAdapter;
    }
}
