/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v1;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFHistory;
import com.tracelink.dnp.api.context.messages.MPFStack;

/**
 * Implementation class for MPFContext.
 * Created on 6/2/20
 * @author Alex Stucki
 */
public class MPFContextImpl implements MPFContext {

    private final String messageProcessingId;
    private final String inputMessageType;
    private final String publishingAppName;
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
        this.publishingAppName = builder.publishingAppName;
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
    public String messageProcessingId() {
        return messageProcessingId;
    }

    @Override
    public String inputMessageType() {
        return inputMessageType;
    }

    @Override
    public String publishingAppName() {
        return publishingAppName;
    }

    @Override
    public MPFHistory mpfHistory() {
        return mpfHistory;
    }

    @Override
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
        private String publishingAppName;
        private MPFHistory mpfHistory;
        private MPFStack mpfStack;
        private TLObject matExtendedObject;

        public MPFContextBuilder withMessageProcessingId(String messageProcessingId) {
            this.messageProcessingId = messageProcessingId;
            return this;
        }

        /**
         * Constructor.
         *
         * @param mpfContext Builder to construct from mpfContext.
         * @return MPFContextBuilder
         */
        public MPFContextBuilder fromMPFContext(MPFContext mpfContext) {
            this.messageProcessingId = mpfContext.messageProcessingId();
            this.inputMessageType = mpfContext.inputMessageType();
            this.publishingAppName = mpfContext.publishingAppName();
            this.mpfHistory = mpfContext.mpfHistory();
            this.mpfStack = mpfContext.mpfStack();
            return this;
        }

        public MPFContextBuilder withInputMessageType(String inputMessageType) {
            this.inputMessageType = inputMessageType;
            return this;
        }

        public MPFContextBuilder withPublishingAppName(String publishingAppName) {
            this.publishingAppName = publishingAppName;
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
