/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorJsBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.List;

/**
 * Base class for all V2 Javascript message processors
 * Created by itopping 17Dec2021
 */
public interface DnpMessageProcessorJsV2 extends DnpMessageProcessorJsBase {

    /**
     * JavaScript message handler function name.
     */
    String HANDLER_FUNC = "handleMessage";

    /**
     * List of default functions exported by JavaScript message handler files.
     */
    List<String> DEFAULT_EXPORTS = Lists.newArrayList(HANDLER_FUNC);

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
}
