/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseActivityProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImplJs;
import com.tracelink.dnp.utils.functional.Try;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;

/**
 * The class for V2 Javascript activity message processor
 * Created by itopping 22Dec2021
 */
public class DnpActivityProcessorJsV2 extends DnpBaseActivityProcessorV2 implements DnpMessageProcessorJsV2 {
    private final JsMessageHandlerEntityV2<TLActivityReturnV2> messageHandler;

    /**
     * The constructor method for DnpActivityProcessorJsV2
     *
     * @param builder - Builder
     */
    public DnpActivityProcessorJsV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
        this.messageHandler = new JsMessageHandlerEntityV2<>(moduleContext, jsMessageHandlerInfo,
                jsContextPoolSupplier);
        initMessageServiceAndType();
    }

    @Override
    public JsEntity getEntity() {
        return messageHandler;
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    @Override
    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return makePayloadForJsHandler(mpfIntermediateMessage);
    }

    @Override
    protected <T extends TLObject> Single<TLActivityReturnV2> handleMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger, mpfIntermediateMessage,
                mpfIntermediateMessage.getDecodedPayload())
                .flatMap(verifyResult -> {
                    Timer.Sample sample = Timer.start();
                    return messageHandler.processMessage((DnpContextJs) mpfIntermediateMessage.getContext(),
                                    new SingleMessageImplJs(mpfIntermediateMessage,
                                            (TLObject) ((GenericTLObject) payload).get(PAYLOAD_KEY)),
                                    TLActivityReturnV2.class)
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(mpfIntermediateMessage,
                                    MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE,
                                    MESSAGE_HANDLER_CODE_TYPE_JS_TIMER_TAG_VALUE)))
                            .flatMap(response -> response == null
                                    ? Single.error(new MPFBadRequestException("TLActivityReturnV2 is empty"))
                                    : Single.just(response));
                });
    }
}
