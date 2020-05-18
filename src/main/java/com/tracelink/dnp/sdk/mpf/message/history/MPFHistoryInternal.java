/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.history;

import java.util.List;

public class MPFHistoryInternal {
    private List<MPFHistoryEntryInternal> history;

    public List<MPFHistoryEntryInternal> getHistory() {
        return history;
    }

    public void setHistory(List<MPFHistoryEntryInternal> history) {
        this.history = history;
    }
}
