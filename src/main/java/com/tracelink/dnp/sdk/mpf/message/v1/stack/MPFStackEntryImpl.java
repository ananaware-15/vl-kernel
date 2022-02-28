/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.v1.stack;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import org.graalvm.polyglot.HostAccess;

/**
 * Implementation class for MPF stack entry.
 * Created on 09JUN2020
 * @author Alex Stucki
 */
public class MPFStackEntryImpl implements MPFStackEntry {

    private final MPFMessageClass messageClass;
    private final String inputMessgeType;
    private final String returnMessageService;
    private final int sequenceNumber;

    /**
     * Constructor.
     *
     * @param builder Object to build from.
     */
    private MPFStackEntryImpl(MPFStackEntryBuilder builder) {
        this.sequenceNumber = builder.sequenceNumber;
        this.messageClass = builder.messageClass;
        this.inputMessgeType = builder.inputMessageType;
        this.returnMessageService = builder.returnMessageService;
    }

    @Override
    @HostAccess.Export
    public int sequenceNumber() {
        return sequenceNumber;
    }

    @Override
    @HostAccess.Export
    public MPFMessageClass messageClass() {
        return messageClass;
    }

    @Override
    @HostAccess.Export
    public String inputMessgeType() {
        return inputMessgeType;
    }

    @Override
    @HostAccess.Export
    public String returnMessageService() {
        return returnMessageService;
    }

    /**
     * Get a builder object.
     *
     * @return MPFStackEntryBuilder
     */
    public static MPFStackEntryBuilder builder() {
        return new MPFStackEntryBuilder();
    }

    /**
     * Builder class for MPFStackEntryImpl.
     */
    public static class MPFStackEntryBuilder {
        private MPFMessageClass messageClass;
        private String inputMessageType;
        private String returnMessageService;
        private int sequenceNumber;

        public MPFStackEntryBuilder withSequenceNumber(int sequenceNumber) {
            this.sequenceNumber = sequenceNumber;
            return this;
        }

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
