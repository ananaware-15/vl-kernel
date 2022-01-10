/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;

/**
 * Base class for all V2 Javascript message processors
 * Created by itopping 17Dec2021
 */
public interface DnpMessageProcessorJsV2 {

    DnpContextBuilder.BuilderType BUILDER_TYPE = DnpContextBuilder.BuilderType.JS;

    JsEntity getEntity();

    /**
     * When policy enforcement is enabled for the module, it verifies message payload for all JS messages
     * against policy defined for message handler and returns a boolean value, true indicating
     * success and false indicating failure
     *
     * @param moduleConfig  moduleConfig
     * @param handlerName   Name of the message handler
     * @param defaultLogger defaultLogger
     * @param input         input
     * @param request       request
     * @return boolean that determines if policy was successfully verified
     */
    default Single<Boolean> verifyPolicy(JsonObject moduleConfig, String handlerName, ContextLogger defaultLogger,
                                         MPFIntermediateMessageV2 input, TLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (this.isEnableHandlerEnforcement(moduleConfig)) {
            return getContext(input.getContext(), defaultLogger)
                    .flatMap(ctx -> ctx.policy().nativeClient()
                            .verify(PolicyVerifyUtils.normalizeForHandler(handlerName), payload))
                    .doOnError(ex ->
                            defaultLogger.error("Policy verification failed for [" + handlerName + "]", ex))
                    .flatMap(isAllowed -> PolicyVerifyUtils.toForbiddenExceptionIfDenied(
                            isAllowed, moduleConfig.getString("appName"), handlerName, false));
        } else {
            return Single.just(true);
        }
    }

    /**
     * Tries casting TLContext to DnpContextJs and returns the result.
     *
     * @param context       TLContext
     * @param defaultLogger defaultLogger
     * @return DnpContextJs
     */
    private Single<DnpContextJs> getContext(TLContext context, ContextLogger defaultLogger) {
        return Single.just(context)
                .map(DnpContextJs.class::cast)
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("Failed to get DnpContextJs", ex)))
                .doOnError(ex -> defaultLogger.error("Failed to convert TLContext to DnpContextJs", ex));
    }

    /**
     * Checks if handler enforcement is enabled for the module from configMap with default set to false
     *
     * @param moduleConfig moduleConfig
     * @return boolean that returns if handler enforcement is enabled
     */
    private boolean isEnableHandlerEnforcement(JsonObject moduleConfig) {
        return MapUtils.getBoolean(moduleConfig.getMap(), "enableHandlerEnforcement", false);
    }
}
