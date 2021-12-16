/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.v1.stack;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;

/**
 * The class for MPF stack entry
 */
public class MPFStackEntryInternal {

    private int sequenceNumber;
    private MPFMessageClass messageClass;
    private String inputMessgeType;
    private String returnMessageService;

    public int getSequenceNumber() {
        return sequenceNumber;
    }

    public void setSequenceNumber(int sequenceNumber) {
        this.sequenceNumber = sequenceNumber;
    }

    public MPFMessageClass getMessageClass() {
        return messageClass;
    }

    public void setMessageClass(MPFMessageClass messageClass) {
        this.messageClass = messageClass;
    }

    public String getInputMessgeType() {
        return inputMessgeType;
    }

    public void setInputMessgeType(String inputMessgeType) {
        this.inputMessgeType = inputMessgeType;
    }

    public String getReturnMessageService() {
        return returnMessageService;
    }

    public void setReturnMessageService(String returnMessageService) {
        this.returnMessageService = returnMessageService;
    }
}
