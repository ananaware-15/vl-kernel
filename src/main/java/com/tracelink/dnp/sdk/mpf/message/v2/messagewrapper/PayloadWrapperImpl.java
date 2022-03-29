/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;

import org.apache.commons.lang3.NotImplementedException;

import io.reactivex.Completable;

/**
 * Single Message implementation for passing messages to v2 message handlers.
 * Created by itopping on 13Dec2021
 */
public class PayloadWrapperImpl<T extends TLObject> implements PayloadWrapper<T> {
    T decodedPayload;
    Message message;
    ResponseType responseType;
    MessageError messageError;


    /**
     * Constructor
     *
     * @param message Message
     * @param payload Decoded payload for the message
     */
    public PayloadWrapperImpl(Message message, T payload) {
        this.message = message;
        decodedPayload = payload;
        responseType = ResponseType.SUCCESS;
        messageError = message.getMessageError();
    }

    /**
     * Constructor to make a message for errors/timeouts
     *
     * @param message      Message
     * @param payload      Decoded payload for the message
     * @param responseType Type of the incoming response message
     * @param messageError Error for the incoming response message
     */
    public PayloadWrapperImpl(Message message, T payload, ResponseType responseType,
                              MessageError messageError) {
        this.message = message;
        decodedPayload = payload;
        this.responseType = responseType;
        this.messageError = messageError;
    }


    @Override
    public T getPayload() {
        return decodedPayload;
    }

    @Override
    public Completable copyPayload(S3TypeEnum bucketType, String relativeS3FileLocation) {
        return Completable.error(new NotImplementedException("Payload copying not yet implemented"));
    }

    @Override
    public String getSignedURL() {
        throw new NotImplementedException("Signed URL retrieval not yet implemented");
    }

    @Override
    public String getMessageType() {
        return message.getMessageType();
    }

    @Override
    public String getStepName() {
        return message.getStepName();
    }

    @Override
    public String getPublishingAppName() {
        return message.getContext().getHeaders().getContext().getAppName();
    }

    @Override
    public ResponseType getResponseType() {
        return responseType;
    }

    @Override
    public MessageError getMessageError() {
        return messageError;
    }

    @Override
    public String getRequestId() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @Override
    public String getRequestMessageType() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @Override
    public MessageRetrialConfiguration getRetryConfiguration() {
        return message.getRetrialConfiguration();
    }

//    private void setMessageError() {
//        if (null != message.getMessageError()) {
//            messageError = new MessageError();
//            messageError.setErrorMessage(message.getMessageError().getErrorMessage());
//            //        messageError.setErrorArgs(errorDetail.getErrorArgs().stream().map(arg -> {
//            //
//            //        }));
//            messageError.setErrorLocalizationKey(message.getMessageError().getErrorLocalizationKey());
//            messageError.setTime(message.getMessageError().getTime());
//            messageError.setErrorCode(message.getMessageError().getErrorCode());
//        }
//    }
}
