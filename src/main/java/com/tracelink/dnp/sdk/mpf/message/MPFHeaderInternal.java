/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.utils.parser.Json;

/**
 * The class for MPF header
 */
public class MPFHeaderInternal {
    private String inputMessageType;
    private String messageKeyId;
    private MPFMessageClass messageClass;
    private String destinationMessageService;
    private String payloadSchemaName;
    private long publishTime;
    private long consumedTime;
    private boolean needSkip = false;
    private String payload;

    public boolean getNeedSkip() {
        return needSkip;
    }

    public void setNeedSkip(boolean needSkip) {
        this.needSkip = needSkip;
    }

    public String getInputMessageType() {
        return inputMessageType;
    }

    public void setInputMessageType(String inputMessageType) {
        this.inputMessageType = inputMessageType;
    }

    public String getMessageKeyId() {
        return messageKeyId;
    }

    public void setMessageKeyId(String messageKeyId) {
        this.messageKeyId = messageKeyId;
    }

    public MPFMessageClass getMessageClass() {
        return messageClass;
    }

    public void setMessageClass(MPFMessageClass messageClass) {
        this.messageClass = messageClass;
    }

    public String getDestinationMessageService() {
        return destinationMessageService;
    }

    public void setDestinationMessageService(String destinationMessageService) {
        this.destinationMessageService = destinationMessageService;
    }

    public String getPayloadSchemaName() {
        return payloadSchemaName;
    }

    public void setPayloadSchemaName(String payloadSchemaName) {
        this.payloadSchemaName = payloadSchemaName;
    }

    public long getPublishTime() {
        return publishTime;
    }

    public void setPublishTime(long publishTime) {
        this.publishTime = publishTime;
    }

    /**
     * Get the consumedTime.
     *
     * @return the consumedTime
     */
    public long getConsumedTime() {
        return consumedTime;
    }

    /**
     * Sets consumedTime.
     *
     * @param consumedTime the consumedTime
     */
    public void setConsumedTime(long consumedTime) {
        this.consumedTime = consumedTime;
    }

    /**
     * Get the payload.
     *
     * @return the payload
     */
    public String getPayload() {
        return payload;
    }

    /**
     * Sets payload.
     *
     * @param payload the payload
     */
    public void setPayload(String payload) {
        this.payload = payload;
    }

    /**
     * The clone method to create a new instance of MPFHeaderInternal that has the same content
     * @return  - a new object that has the same content for this MPFHeaderInternal instance
     */
    public MPFHeaderInternal clone() {
        return Json.encode(this)
                .flatMap(jsonStr -> Json.decodeValue(jsonStr, MPFHeaderInternal.class))
                .orElseThrow(err -> new IllegalStateException("fail to clone MPFHeaderInternal", err));
    }
}
