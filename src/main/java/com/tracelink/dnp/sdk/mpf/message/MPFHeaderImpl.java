/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.messages.MPFHeader;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;

/**
 * Implementation class for MPFHeader.
 * Created on 09JUN2020
 * @author Alex Stucki
 */
public class MPFHeaderImpl implements MPFHeader {
    private final String inputMessageType;
    private final MPFMessageClass messageClass;
    private final String destinationMessageService;
    private final String payload;

    /**
     * Constructor.
     *
     * @param builder Builder object to build from.
     */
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
    public String payload() {
        return payload;
    }

    /**
     * Get the builder object.
     *
     * @return MPFHeaderBuilder
     */
    public static MPFHeaderBuilder builder() {
        return new MPFHeaderBuilder();
    }

    /**
     * Builder class for MPFHeaderImpl.
     */
    public static class MPFHeaderBuilder {

        private String inputMessageType;
        private String destinationMessageService;
        private MPFMessageClass mpfMessageClass;
        private String payload;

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

        public MPFHeaderBuilder withPayload(String payloadType) {
            this.payload = payloadType;
            return this;
        }

        public MPFHeaderImpl build() {
            return new MPFHeaderImpl(this);
        }
    }
}
