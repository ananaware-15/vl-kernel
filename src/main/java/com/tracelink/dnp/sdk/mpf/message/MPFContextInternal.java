/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;

public class MPFContextInternal {
    private String messageProcessingId;
    private String inputMessageType;
    private MPFHistoryInternal mpfHistoryInternal;
    private MPFStackInternal mpfStackInternal;
    // TODO: Add extended object for MAT

    public String getMessageProcessingId() {
        return messageProcessingId;
    }

    public void setMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
    }

    public String getInputMessageType() {
        return inputMessageType;
    }

    public void setInputMessageType(String inputMessageType) {
        this.inputMessageType = inputMessageType;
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
}
