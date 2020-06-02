/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.messages.MPFHeader;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;

/**
 * The class for MPF header
 */
public class MPFHeaderImpl implements MPFHeader {
    private final String inputMessageType;
    private final MPFMessageClass messageClass;
    private final String destinationMessageService;
    private final TLObject payload;

    private MPFHeaderImpl(MPFHeaderBuilder builder) {
        this.inputMessageType = builder.inputMessageType;
        this.messageClass = builder.mpfMessageClass;
        this.destinationMessageService = builder.destinationMessageService;
        this.payload = builder.payload;
    }

    @Override
    public String inputMessageType() {
        return inputMessageType;
    }

    @Override
    public MPFMessageClass messageClass() {
        return messageClass;
    }

    @Override
    public String destinationMessageService() {
        return destinationMessageService;
    }

    @Override
    public TLObject payload() {
        return payload;
    }

    public static MPFHeaderBuilder builder() {
        return new MPFHeaderBuilder();
    }

    public static class MPFHeaderBuilder {

        private String inputMessageType;
        private String destinationMessageService;
        private MPFMessageClass mpfMessageClass;
        private TLObject payload;

        public MPFHeaderBuilder withInputMessageType(String inputMessageType) {
            this.inputMessageType = inputMessageType;
            return this;
        }

        public MPFHeaderBuilder withDestinationMessageService(String destinationMessageService) {
            this.destinationMessageService = destinationMessageService;
            return this;
        }

        public MPFHeaderBuilder withMpfMessageClass(MPFMessageClass mpfMessageClass) {
            this.mpfMessageClass = mpfMessageClass;
            return this;
        }

        public MPFHeaderBuilder withPayload(TLObject payloadType) {
            this.payload = payloadType;
            return this;
        }

        public MPFHeaderImpl build() {
            return new MPFHeaderImpl(this);
        }
    }
}
