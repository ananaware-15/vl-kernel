/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details;

import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;

import java.util.List;

/**
 * Message history for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageHistoryEntry extends MessageChildListEntry {
    private List<MessageHistoryEntry> childHistoryList;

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
     *
     * Populates a new instance of MessageHistoryEntry class with the supplied MessageChildList instance
     * @param childListEntry childListEntry from s3Details
     * @return new instance of MessageHistoryEntry
     */
    public static MessageHistoryEntry convertToHistoryEntry(MessageChildListEntry childListEntry) {
        MessageHistoryEntry messageHistoryEntry =  new MessageHistoryEntry();
        messageHistoryEntry.setResponseReceivedTime(System.currentTimeMillis());
        messageHistoryEntry.setRequestTimedOutTime(childListEntry.getRequestTimedOutTime());
        messageHistoryEntry.setTimeoutDetails(childListEntry.getTimeoutDetails());
        messageHistoryEntry.setResponse(childListEntry.getResponse());
        messageHistoryEntry.setMessageProcessingId(childListEntry.getMessageProcessingId());
        messageHistoryEntry.setMessageType(childListEntry.getMessageType());
        messageHistoryEntry.setMessageService(childListEntry.getMessageService());
        messageHistoryEntry.setMessagePublishedTime(childListEntry.getMessagePublishedTime());
        messageHistoryEntry.setMessageProcessingStartedTime(childListEntry.getMessageProcessingStartedTime());
        messageHistoryEntry.setPaused(childListEntry.isPaused());
        messageHistoryEntry.setDestinationTLRegion(childListEntry.getDestinationTLRegion());
        messageHistoryEntry.setOriginatingTLRegion(childListEntry.getOriginatingTLRegion());
        messageHistoryEntry.setContextVariables(childListEntry.getContextVariables());
        messageHistoryEntry.setMessageClass(childListEntry.getMessageClass());
        messageHistoryEntry.setPayloadSchemaName(childListEntry.getPayloadSchemaName());
        messageHistoryEntry.setPayloadFile(childListEntry.getPayloadFile());
        messageHistoryEntry.setPayload(childListEntry.getPayload());
        return messageHistoryEntry;
    }
}
