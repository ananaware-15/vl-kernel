/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Single;

import org.apache.commons.collections4.MapUtils;

/**
 * Base class for all V2 reactive message processors
 * Created by itopping 17Dec2021
 */
public interface DnpMessageProcessorRxV2 {

    DnpContextBuilder.BuilderType BUILDER_TYPE = DnpContextBuilder.BuilderType.RX;

    /**
     * When policy enforcement is enabled for the module, it verifies message payload for all rx messages
     * against policy defined for message handler and returns a boolean value, true indicating
     * success and false indicating failure
     *
     * @param moduleConfig  moduleConfig
     * @param handlerName   Name of the message handler
     * @param defaultLogger defaultLogger
     * @param input         input
     * @param request       request
     * @return Boolean to determine if policy was verified successfully
     */
    default Single<Boolean> verifyPolicy(JsonObject moduleConfig, String handlerName, ContextLogger defaultLogger,
                                         MPFIntermediateMessageV2 input, TLObject request) {
        if (this.isEnableHandlerEnforcement(moduleConfig)) {
            return getContext(input.getContext(), defaultLogger)
                    .flatMap(context -> context.policy().verify(PolicyVerifyUtils.normalizeForHandler(handlerName),
                            JsonObject.mapFrom(request).orElse(new JsonObject())))
                    .doOnError(ex -> defaultLogger.error("Policy verification failed for [" + handlerName + "]", ex))
                    .flatMap(isAllowed -> PolicyVerifyUtils.toForbiddenExceptionIfDenied(
                            isAllowed, moduleConfig.getString("appName"), handlerName, false));
        } else {
            return Single.just(true);
        }
    }

    /**
     * Tries casting TLContext to DnpContextRx and returns the result.
     *
     * @param context       context
     * @param defaultLogger defaultLogger
     * @return DnpContextRx
     */
    private Single<DnpContextRx> getContext(TLContext context, ContextLogger defaultLogger) {
        return Single.just(context)
                .map(DnpContextRx.class::cast)
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("Failed to get DnpContextRx", ex)))
                .doOnError(ex -> defaultLogger.error("Failed to convert TLContext to DnpContextRx", ex));
    }

    /**
     * Checks if handler enforcement is enabled for the module from configMap with default set to false
     *
     * @param moduleConfig moduleConfig
     * @return boolean determining handler enforcement
     */
    private boolean isEnableHandlerEnforcement(JsonObject moduleConfig) {
        return MapUtils.getBoolean(moduleConfig.getMap(), "enableHandlerEnforcement", false);
    }
}
