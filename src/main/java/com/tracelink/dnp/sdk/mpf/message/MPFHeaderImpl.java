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
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import org.graalvm.polyglot.HostAccess;

/**
 * Implementation class for MPFHeader.
 * Created on 09JUN2020
 *
 * @author Alex Stucki
 */
@JsClass(displayName = "MPFHeader", description = "MPF header")
public class MPFHeaderImpl implements MPFHeader {
    private final String inputMessageType;
    private final MPFMessageClass messageClass;
    private final String destinationMessageService;

    /**
     * Constructor.
     *
     * @param builder Builder object to build from.
     */
    private MPFHeaderImpl(MPFHeaderBuilder builder) {
        this.inputMessageType = builder.inputMessageType;
        this.messageClass = builder.mpfMessageClass;
        this.destinationMessageService = builder.destinationMessageService;
    }

    @Override
    @JsFunction(description = "Get the input message type",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Input message type"))
    @HostAccess.Export
    public String inputMessageType() {
        return inputMessageType;
    }

    @Override
    @JsFunction(description = "Get the message class",
            parameters = {},
            returnType = @JsReturnType(type = JsMPFMessageClass.class, description = "Message class"))
    @HostAccess.Export
    public MPFMessageClass messageClass() {
        return messageClass;
    }

    @Override
    @JsFunction(description = "Get the destination message service",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Destination message service"))
    @HostAccess.Export
    public String destinationMessageService() {
        return destinationMessageService;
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

        public MPFHeaderImpl build() {
            return new MPFHeaderImpl(this);
        }
    }

    @JsEnum(displayName = "MPFMessageClass",
            values = {
                    @JsEnumValue(name = "FACT", value = "FACT"),
                    @JsEnumValue(name = "REQUEST", value = "REQUEST"),
                    @JsEnumValue(name = "RESPONSE", value = "RESPONSE"),
                    @JsEnumValue(name = "ERR_RESPONSE", value = "ERR_RESPONSE"),
                    @JsEnumValue(name = "START_MESSAGE_PROCESSING", value = "START_MESSAGE_PROCESSING"),
                    @JsEnumValue(name = "END_MESSAGE_PROCESSING", value = "END_MESSAGE_PROCESSING")
            })
    private static class JsMPFMessageClass {
    }
}
