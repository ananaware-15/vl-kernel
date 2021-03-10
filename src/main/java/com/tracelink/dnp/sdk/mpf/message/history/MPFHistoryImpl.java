/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.history;

import com.tracelink.dnp.api.context.messages.MPFHistory;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import org.graalvm.polyglot.HostAccess;

import java.util.Comparator;
import java.util.List;

/**
 * Implementation class for MPFHistory.
 * Created on 09JUN2020
 * @author Alex Stucki
 */
public class MPFHistoryImpl implements MPFHistory {
    private final List<MPFHistoryEntry> history;

    /**
     * Constructor.
     *
     * @param builder Object to build from.
     */
    private MPFHistoryImpl(MPFHistoryBuilder builder) {
        this.history = builder.history;
        this.history.sort(Comparator.comparingInt(MPFHistoryEntry::sequenceNumber));
    }

    @Override
    @HostAccess.Export
    public List<MPFHistoryEntry> history() {
        return history;
    }

    /**
     * Get the builder object.
     * @return MPFHistoryBuilder
     */
    public static MPFHistoryBuilder builder() {
        return new MPFHistoryBuilder();
    }

    /**
     * Builder class for MPFHistoryImpl.
     */
    public static class MPFHistoryBuilder {
        private List<MPFHistoryEntry> history;

        public MPFHistoryBuilder withHistory(List<MPFHistoryEntry> history) {
            this.history = history;
            return this;
        }

        public MPFHistoryImpl build() {
            return new MPFHistoryImpl(this);
        }
    }
}
