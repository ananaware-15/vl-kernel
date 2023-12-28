/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.JavaScriptHandlerEntity;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.MPFMessageJs;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImplJs;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntity;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_HANDLER_CODE_TYPE_JS_TAG;

/**
 * The class for V2 Javascript decider error processor
 * Created by Astucki 14Mar2022
 */
public class DnpDeciderErrorMessageMessageProcessorJsV2 extends DnpBaseDeciderErrorMessageProcessorV2
        implements DnpMessageProcessorJsV2 {

    private final JavaScriptHandlerEntity<TLDeciderReturnV2> entity;
    private final JsMessageHandlerEntityV2<TLDeciderReturnV2> messageHandler;

    /**
     * The constructor method for DnpDeciderErrorMessageMessageProcessorJsV2
     *
     * @param builder - Builder
     */
    public DnpDeciderErrorMessageMessageProcessorJsV2(DnpMessageProcessorV2Builder builder) {
        super(builder);

        this.entity = new JavaScriptHandlerEntity<>(moduleContext, jsMessageHandlerInfo,
                DEFAULT_EXPORTS, TLDeciderReturnV2.class);

        this.messageHandler = new JsMessageHandlerEntityV2<>(moduleContext, jsMessageHandlerInfo,
                builder.getPipelineManager(), jsContextPoolSupplier);
        initMessageServiceAndType();
    }

    @Override
    public JsEntity getEntity() {
        return messageHandler;
    }

    @Override
    public ApplicationEntity<?> getApplicationEntity() {
        return entity;
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    @Override
    protected Single<MPFIntermediateMessageV2> decodeAndValidatePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessage, String payload) {
        return makePayloadForJsHandler(mpfIntermediateMessage, payload);
    }

    @Override
    protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
        return verifyPolicy(moduleConfig, getName(),
                mpfIntermediateMessage.getContextLogger(), mpfIntermediateMessage,
                mpfIntermediateMessage.getDecodedPayload())
                .flatMap(verifyResult -> {
                    Timer.Sample sample = Timer.start();
                    return processMessage((DnpContextJs) mpfIntermediateMessage.getContext(),
                                    new SingleMessageImplJs(mpfIntermediateMessage, payload))
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(mpfIntermediateMessage,
                                    MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE,
                                    MESSAGE_HANDLER_CODE_TYPE_JS_TAG)))
                            .flatMap(response -> response == null
                                    ? Single.error(new MPFBadRequestException("TL Decider Error return is empty"))
                                    : Single.just(response));
                });
    }

    @Override
    public Completable preCommitHook(DnpContextRx dnpContextRx,
                                     List<Pair<String, String>> messageProcessingIdTypePairs) {
        return Completable.complete();
    }

    private Single<TLDeciderReturnV2> processMessage(DnpContextJs context, MPFMessageJs payloadWrapper) {
        long timeout = getExecuteTimeout();
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return coordinator.executeEntity(entity, context, timeout, HANDLER_FUNC, context, payloadWrapper);
        } else {
            return messageHandler.processMessage(context, payloadWrapper, TLDeciderReturnV2.class);
        }
    }
}
