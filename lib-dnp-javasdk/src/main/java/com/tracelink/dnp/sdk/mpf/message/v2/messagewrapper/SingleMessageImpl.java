/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import java.util.Map;

/**
 * Single Message implementation for passing messages to v2 message handlers.
 * Created by itopping on 13Dec2021
 */
public class SingleMessageImpl<T extends TLObject> implements SingleMessage<T> {
    String messageProcessingId;
    String parentProcessingId;
    Map<String, String> contextVariables;
    PayloadWrapper<T> payloadWrapper;

    /**
     * Constructor
     *
     * @param intermediateMessageV2 Intermediate message
     * @param payload               Decoded payload for the message
     */
    public SingleMessageImpl(MPFIntermediateMessageV2 intermediateMessageV2, T payload) {
        payloadWrapper = new PayloadWrapperImpl<>(intermediateMessageV2.getMessage(), payload,
                intermediateMessageV2.getContextLogger());
        messageProcessingId = intermediateMessageV2.getMessage().getMessageProcessingId();
        parentProcessingId = intermediateMessageV2.getMessage().getParentProcessingId();
        contextVariables = intermediateMessageV2.getMessage().getContextVariables();
    }

    @Override
    public String getMessageProcessingId() {
        return messageProcessingId;
    }

    @Override
    public String getParentProcessingId() {
        return parentProcessingId;
    }

    @Override
    public Map<String, String> getContextVariables() {
        return contextVariables;
    }

    @Override
    public T getPayload() {
        return payloadWrapper.getPayload();
    }

    @Override
    public PayloadWrapper<T> getPayloadWrapper() {
        return payloadWrapper;
    }
}
