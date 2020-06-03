/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.stack;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;

/**
 * The class for MPF stack entry
 */
public class MPFStackEntryImpl implements MPFStackEntry {

    private final MPFMessageClass messageClass;
    private final String inputMessgeType;
    private final String returnMessageService;

    private MPFStackEntryImpl(MPFStackEntryBuilder builder) {
        this.messageClass = builder.messageClass;
        this.inputMessgeType = builder.inputMessageType;
        this.returnMessageService = builder.returnMessageService;
    }

    @Override
    public MPFMessageClass messageClass() {
        return messageClass;
    }

    @Override
    public String inputMessgeType() {
        return inputMessgeType;
    }

    @Override
    public String returnMessageService() {
        return returnMessageService;
    }

    public static MPFStackEntryBuilder builder() {
        return new MPFStackEntryBuilder();
    }

    public static class MPFStackEntryBuilder {
        private MPFMessageClass messageClass;
        private String inputMessageType;
        private String returnMessageService;

        public MPFStackEntryBuilder withMessageClass(MPFMessageClass messageClass) {
            this.messageClass = messageClass;
            return this;
        }

        public MPFStackEntryBuilder withInputMessageType(String inputMessageType) {
            this.inputMessageType = inputMessageType;
            return this;
        }

        public MPFStackEntryBuilder withReturnMessageService(String returnMessageService) {
            this.returnMessageService = returnMessageService;
            return this;
        }

        public MPFStackEntryImpl build() {
            return new MPFStackEntryImpl(this);
        }
    }
}
