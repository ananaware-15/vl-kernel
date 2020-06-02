/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFHistory;
import com.tracelink.dnp.api.context.messages.MPFStack;

/**
 * Created on 6/2/20
 *
 * @author Alex Stucki
 */
public class MPFContextImpl implements MPFContext {

    private final String messageProcessingId;
    private final String inputMessageType;
    private final MPFHistory mpfHistory;
    private final MPFStack mpfStack;

    private MPFContextImpl(MPFContextBuilder builder) {
        this.messageProcessingId = builder.messageProcessingId;
        this.inputMessageType = builder.inputMessageType;
        this.mpfHistory = builder.mpfHistory;
        this.mpfStack = builder.mpfStack;
    }

    public static MPFContextBuilder builder() {
        return new MPFContextBuilder();
    }

    @Override
    public String messageProcessingId() {
        return null;
    }

    @Override
    public String inputMessageType() {
        return null;
    }

    @Override
    public MPFHistory mpfHistory() {
        return null;
    }

    @Override
    public MPFStack mpfStack() {
        return null;
    }

    @Override
    public void setMATExtendedObject(TLObject tlObject) {

    }

    public static class MPFContextBuilder {

        private String messageProcessingId;
        private String inputMessageType;
        private MPFHistory mpfHistory;
        private MPFStack mpfStack;

        public MPFContextBuilder withMessageProcessingId(String messageProcessingId) {
            this.messageProcessingId = messageProcessingId;
            return this;
        }

        public MPFContextBuilder withInputMessageType(String inputMessageType) {
            this.inputMessageType = inputMessageType;
            return this;
        }

        public MPFContextBuilder withMpfHistory(MPFHistory mpfHistory) {
            this.mpfHistory = mpfHistory;
            return this;
        }

        public MPFContextBuilder withMpfStack(MPFStack mpfStack) {
            this.mpfStack = mpfStack;
            return this;
        }

        public MPFContextImpl build() {
            return new MPFContextImpl(this);
        }
    }
}
