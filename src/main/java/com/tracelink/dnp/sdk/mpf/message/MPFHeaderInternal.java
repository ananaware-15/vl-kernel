/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;

public class MPFHeaderInternal {
    private String inputMessageType;
    private String messageKeyId;
    private MPFMessageClass messageClass;
    private String destinationMessageService;
    private String payloadType;
    private long publishTime;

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

    public String getPayloadType() {
        return payloadType;
    }

    public void setPayloadType(String payloadType) {
        this.payloadType = payloadType;
    }

    public long getPublishTime() {
        return publishTime;
    }

    public void setPublishTime(long publishTime) {
        this.publishTime = publishTime;
    }
}
