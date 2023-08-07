/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details;

import com.tracelink.dnp.sdk.mpf.message.v2.BaseMessageDetail;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;

import java.util.List;

/**
 * Message history for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageHistoryEntry extends MessageChildListEntry {

    private List<MessageHistoryEntry> childHistoryList;
    private boolean isDecoupledRequest = false;

    /**
     * Gets child history list.
     *
     * @return the child history list
     */
    public List<MessageHistoryEntry> getChildHistoryList() {
        return childHistoryList;
    }

    /**
     * Sets child history list.
     *
     * @param childHistoryList the child history list
     */
    public void setChildHistoryList(List<MessageHistoryEntry> childHistoryList) {
        this.childHistoryList = childHistoryList;
    }

    /**
     * With child history list message history entry.
     *
     * @param childHistoryList the child history list
     * @return the message history entry
     */
    public MessageHistoryEntry withChildHistoryList(List<MessageHistoryEntry> childHistoryList) {
        this.childHistoryList = childHistoryList;
        return this;
    }

    /**
     * Get the value for isDecoupledRequest.
     *
     * @return true if request is decoupled, else false
     */
    public boolean isDecoupledRequest() {
        return isDecoupledRequest;
    }

    /**
     * Set the value for isDecoupledRequest.
     *
     * @param decoupledRequest value to set
     */
    public void setDecoupledRequest(boolean decoupledRequest) {
        isDecoupledRequest = decoupledRequest;
    }

    /**
     * Set the value for isDecoupledRequest and return this MessageHistoryEntry.
     *
     * @param isDecoupledRequest value to set
     * @return the message history entry
     */
    public MessageHistoryEntry withIsDecoupledRequest(boolean isDecoupledRequest) {
        this.isDecoupledRequest = isDecoupledRequest;
        return this;
    }

    /**
     *
     * Populates a new instance of MessageHistoryEntry class with the supplied MessageChildList instance
     * @param childListEntry childListEntry from s3Details
     * @return new instance of MessageHistoryEntry
     */
    public static MessageHistoryEntry convertToHistoryEntry(MessageChildListEntry childListEntry) {
        MessageHistoryEntry messageHistoryEntry = (MessageHistoryEntry) BaseMessageDetail.clone(childListEntry,
                new MessageHistoryEntry());
        messageHistoryEntry.setResponseReceivedTime(System.currentTimeMillis());
        messageHistoryEntry.setRequestTimedOutTime(childListEntry.getRequestTimedOutTime());
        messageHistoryEntry.setTimeoutDetails(childListEntry.getTimeoutDetails());
        messageHistoryEntry.setResponse(childListEntry.getResponse());
        messageHistoryEntry.setS3MessageKey(childListEntry.getS3MessageKey());
        return messageHistoryEntry;
    }

    /**
     *
     * Populates a new instance of MessageHistoryEntry class with the supplied MessageChildList instance
     * @param message message to use to create history entry
     * @return new instance of MessageHistoryEntry
     */
    public static MessageHistoryEntry convertToHistoryEntry(Message message) {
        MessageHistoryEntry messageHistoryEntry = (MessageHistoryEntry) BaseMessageDetail.clone(message,
                new MessageHistoryEntry());
        messageHistoryEntry.setS3MessageKey(message.getS3MessageKey());
        return messageHistoryEntry.withIsDecoupledRequest(message.isDecoupledRequest());
    }
}
