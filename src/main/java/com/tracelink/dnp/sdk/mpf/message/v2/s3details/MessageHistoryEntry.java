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
    private List<MessageSubscribingAppEntry> subscribingApps;
    private List<MessageHistoryEntry> childHistoryList;

    /**
     * Gets subscribing apps.
     *
     * @return the subscribing apps
     */
    public List<MessageSubscribingAppEntry> getSubscribingApps() {
        return subscribingApps;
    }

    /**
     * Sets subscribing apps.
     *
     * @param subscribingApps the subscribing apps
     */
    public void setSubscribingApps(List<MessageSubscribingAppEntry> subscribingApps) {
        this.subscribingApps = subscribingApps;
    }

    /**
     * With subscribing apps message history entry.
     *
     * @param subscribingApps the subscribing apps
     * @return the message history entry
     */
    public MessageHistoryEntry withSubscribingApps(List<MessageSubscribingAppEntry> subscribingApps) {
        this.subscribingApps = subscribingApps;
        return this;
    }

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
}
