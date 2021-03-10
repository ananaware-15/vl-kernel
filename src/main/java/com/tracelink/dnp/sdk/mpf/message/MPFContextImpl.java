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
import org.graalvm.polyglot.HostAccess;

/**
 * Implementation class for MPFContext.
 * Created on 6/2/20
 * @author Alex Stucki
 */
public class MPFContextImpl implements MPFContext {

    private final String messageProcessingId;
    private final String inputMessageType;
    private final MPFHistory mpfHistory;
    private final MPFStack mpfStack;
    private TLObject matExtendedObject;

    /**
     * Constructor.
     *
     * @param builder Builder to construct from.
     */
    private MPFContextImpl(MPFContextBuilder builder) {
        this.messageProcessingId = builder.messageProcessingId;
        this.inputMessageType = builder.inputMessageType;
        this.mpfHistory = builder.mpfHistory;
        this.mpfStack = builder.mpfStack;
        this.matExtendedObject = builder.matExtendedObject;
    }

    /**
     * Get a builder object.
     *
     * @return MPFContextBuilder
     */
    public static MPFContextBuilder builder() {
        return new MPFContextBuilder();
    }

    @Override
    @HostAccess.Export
    public String messageProcessingId() {
        return messageProcessingId;
    }

    @Override
    @HostAccess.Export
    public String inputMessageType() {
        return inputMessageType;
    }

    @Override
    @HostAccess.Export
    public MPFHistory mpfHistory() {
        return mpfHistory;
    }

    @Override
    @HostAccess.Export
    public MPFStack mpfStack() {
        return mpfStack;
    }

    @Override
    public void setMATExtendedObject(TLObject tlObject) {
        this.matExtendedObject = tlObject;
    }

    /**
     * Builder for MPFContext.
     */
    public static class MPFContextBuilder {

        private String messageProcessingId;
        private String inputMessageType;
        private MPFHistory mpfHistory;
        private MPFStack mpfStack;
        private TLObject matExtendedObject;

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

        public MPFContextBuilder withMatExtendedObject(TLObject object) {
            this.matExtendedObject = object;
            return this;
        }

        public MPFContextImpl build() {
            return new MPFContextImpl(this);
        }
    }
}
