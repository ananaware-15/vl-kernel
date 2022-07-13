/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.v1;

import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackInternal;

/**
 * The class for MPF context content
 */
public class MPFContextInternal {
    private String messageProcessingId;
    private int version = 1;
    private MPFHistoryInternal mpfHistoryInternal;
    private MPFStackInternal mpfStackInternal;
    // TODO: Add extended object for MAT

    public String getMessageProcessingId() {
        return messageProcessingId;
    }

    public void setMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
    }

    public MPFHistoryInternal getMpfHistoryInternal() {
        return mpfHistoryInternal;
    }

    public void setMpfHistoryInternal(MPFHistoryInternal mpfHistoryInternal) {
        this.mpfHistoryInternal = mpfHistoryInternal;
    }

    public MPFStackInternal getMpfStackInternal() {
        return mpfStackInternal;
    }

    public void setMpfStackInternal(MPFStackInternal mpfStackInternal) {
        this.mpfStackInternal = mpfStackInternal;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }
}
