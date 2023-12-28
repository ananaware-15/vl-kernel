/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.JavaScriptHandlerEntity;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseNotificationProcessorV2;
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
 * The class for V2 Javascript notification message processor
 * Created by itopping 22Dec2021
 */
public class DnpNotificationProcessorJsV2 extends DnpBaseNotificationProcessorV2 implements DnpMessageProcessorJsV2 {

    private final JavaScriptHandlerEntity<TLNotificationReturnV2> entity;
    private final JsMessageHandlerEntityV2<TLNotificationReturnV2> messageHandler;

    /**
     * The constructor method for DnpNotificationProcessorJsV2
     *
     * @param builder - Builder
     */
    public DnpNotificationProcessorJsV2(DnpMessageProcessorV2Builder builder) {
        super(builder);

        this.entity = new JavaScriptHandlerEntity<>(moduleContext, jsMessageHandlerInfo,
                DEFAULT_EXPORTS, TLNotificationReturnV2.class);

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
    protected <T extends TLObject> Single<TLNotificationReturnV2> handleMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
        return verifyPolicy(moduleConfig, getName(),
                mpfIntermediateMessage.getContextLogger(), mpfIntermediateMessage,
                mpfIntermediateMessage.getDecodedPayload())
                .flatMap(verifyResult -> {
                    Timer.Sample sample = Timer.start();
                    return processMessage((DnpContextJs) mpfIntermediateMessage.getContext(),
                                    new SingleMessageImplJs(mpfIntermediateMessage, payload))
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(mpfIntermediateMessage,
                                    MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE,
                                    MESSAGE_HANDLER_CODE_TYPE_JS_TAG)))
                            .flatMap(response -> response == null
                                    ? Single.error(new MPFBadRequestException("TLNotificationReturnV2 is empty"))
                                    : Single.just(response));
                });
    }

    @Override
    public Completable preCommitHook(DnpContextRx dnpContextRx,
                                     List<Pair<String, String>> messageProcessingIdTypePairs) {
        return Completable.complete();
    }

    private Single<TLNotificationReturnV2> processMessage(DnpContextJs context, MPFMessageJs payloadWrapper) {
        long timeout = getExecuteTimeout();
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return coordinator.executeEntity(entity, context, timeout, HANDLER_FUNC, context, payloadWrapper);
        } else {
            return messageHandler.processMessage(context, payloadWrapper, TLNotificationReturnV2.class);
        }
    }
}
