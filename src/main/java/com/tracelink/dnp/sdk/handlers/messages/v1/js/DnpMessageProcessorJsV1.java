/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorJsBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Single;

/**
 * Base class for all V1 Javascript message processors
 * Created by itopping 17Dec2021
 */
public interface DnpMessageProcessorJsV1 extends DnpMessageProcessorJsBase {
    /**
     * When policy enforcement is enabled for the module, it verifies message payload for all JS messages
     * against policy defined for message handler and returns a boolean value, true indicating
     * success and false indicating failure
     *
     * @param moduleConfig  moduleConfig
     * @param topic         topic
     * @param defaultLogger defaultLogger
     * @param input         input
     * @param request       request
     * @return boolean that determines if policy was successfully verified
     */
    default Single<Boolean> verifyPolicy(JsonObject moduleConfig, String topic, ContextLogger defaultLogger,
                                         MPFIntermediateMessageV1 input, TLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (this.isEnableHandlerEnforcement(moduleConfig)) {
            return getContext(input.getContext(), defaultLogger)
                    .flatMap(ctx -> ctx.policy().nativeClient()
                            .verify(PolicyVerifyUtils.normalizeForHandler(topic), payload))
                    .doOnError(ex ->
                            defaultLogger.error("Policy verification failed for [" + topic + "]", ex))
                    .flatMap(isAllowed -> PolicyVerifyUtils.toForbiddenExceptionIfDenied(
                            isAllowed, moduleConfig.getString("appName"), topic, false));
        } else {
            return Single.just(true);
        }
    }
}
