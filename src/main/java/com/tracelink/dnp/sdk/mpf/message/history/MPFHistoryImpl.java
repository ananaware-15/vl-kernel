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

import java.util.ArrayList;
import java.util.List;

/**
 * The class for MPF history
 */
public class MPFHistoryImpl implements MPFHistory {
    private final List<MPFHistoryEntry> history;

    private MPFHistoryImpl (MPFHistoryBuilder builder) {
        this.history = builder.history;
    }

    @Override
    public List<MPFHistoryEntry> history() {
        return history;
    }

    public static MPFHistoryBuilder builder() {
        return new MPFHistoryBuilder();
    }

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
