/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;

import java.util.Map;

import io.reactivex.Completable;

/**
 * Single Message implementation for passing messages to v2 message handlers.
 * Created by itopping on 13Dec2021
 */
public class SingleMessageImpl<T extends TLObject> implements SingleMessage<T> {


    @Override
    public String getMessageProcessingId() {
        return null;
    }

    @Override
    public Map<String, String> getContextVariables() {
        return null;
    }

    @Override
    public T getPayload() {
        return null;
    }

    @Override
    public Completable copyPayload(S3TypeEnum bucketType, String relativeS3FileLocation) {
        return null;
    }

    @Override
    public String getSignedURL() {
        return null;
    }

    @Override
    public PayloadWrapper<T> getPayloadWrapper() {
        return null;
    }
}
