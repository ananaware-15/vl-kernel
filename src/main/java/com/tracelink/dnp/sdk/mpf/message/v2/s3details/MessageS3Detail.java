/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details;

import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;

import java.util.ArrayList;
import java.util.List;

/**
 * Message details for S3 storage.
 * Created by alyman on 18Nov2021
 */
public class MessageS3Detail {
    private List<MessageSubscribingAppEntry> subscribingApps;
    private List<MessageHistoryEntry> history;
    private List<MessageChildListEntry> childList;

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
     * With subscribing apps message s 3 detail.
     *
     * @param subscribingApps the subscribing apps
     * @return the message s 3 detail
     */
    public MessageS3Detail withSubscribingApps(List<MessageSubscribingAppEntry> subscribingApps) {
        this.subscribingApps = subscribingApps;
        return this;
    }

    /**
     * With subscribing app details message s 3 detail.
     *
     * @param subscribingApp a single subscribing app
     * @return the message s 3 detail
     */
    public MessageS3Detail withSubscribingAppDetails(MessageSubscribingAppEntry subscribingApp) {
        if (null == subscribingApps) {
            subscribingApps = new ArrayList<>();
        }
        this.subscribingApps.add(subscribingApp);
        return this;
    }

    /**
     * Gets history.
     *
     * @return the history
     */
    public List<MessageHistoryEntry> getHistory() {
        return history;
    }

    /**
     * Sets history.
     *
     * @param history the history
     */
    public void setHistory(List<MessageHistoryEntry> history) {
        this.history = history;
    }

    /**
     * With history message s 3 detail.
     *
     * @param history the history
     * @return the message s 3 detail
     */
    public MessageS3Detail withHistory(List<MessageHistoryEntry> history) {
        this.history = history;
        return this;
    }

    /**
     * Gets child list.
     *
     * @return the child list
     */
    public List<MessageChildListEntry> getChildList() {
        return childList;
    }

    /**
     * Sets child list.
     *
     * @param childList the child list
     */
    public void setChildList(List<MessageChildListEntry> childList) {
        this.childList = childList;
    }

    /**
     * With child list message s 3 detail.
     *
     * @param childList the child list
     * @return the message s 3 detail
     */
    public MessageS3Detail withChildList(List<MessageChildListEntry> childList) {
        this.childList = childList;
        return this;
    }

    /**
     * With child list entry message s 3 detail.
     *
     * @param childListEntry the child list entry
     * @return the message s 3 detail
     */
    public MessageS3Detail withChildListEntry(MessageChildListEntry childListEntry) {
        if (null == childList) {
            childList = new ArrayList<>();
        }
        this.childList.add(childListEntry);
        return this;
    }
}
