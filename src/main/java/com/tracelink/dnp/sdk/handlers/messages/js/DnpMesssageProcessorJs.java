package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

public interface DnpMesssageProcessorJs {

    /**
     * When policy enforcement is enabled for the module, it verifies message payload for all JS messages
     * against policy defined for message handler and returns a boolean value, true indicating
     * success and false indicating failure
     * @param moduleConfig  moduleConfig
     * @param topic topic
     * @param defaultLogger defaultLogger
     * @param input input
     * @param request   request
     * @return boolean that determines if policy was successfully verified
     */
    default Single<Boolean> verifyPolicy(JsonObject moduleConfig, String topic,
                                         ContextLogger defaultLogger, MPFIntermidateMessage input, TLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (this.isEnableHandlerEnforcement(moduleConfig)) {
            return getContext(input.getContext(), defaultLogger)
                .flatMap(ctx -> ctx.policy().nativeClient().verify(getPolicyName(ctx.contextRx().solution().id(),
                   topic), payload))
                .doOnError(ex ->
                    defaultLogger.error("Policy verification failed for [" + topic + "]", ex));
        } else {
            return Single.just(true);
        }
    }

    /**
     * Tries casting TLContext to DnpContextJs and returns the result.
     * @param context TLContext
     * @param defaultLogger defaultLogger
     * @return  DnpContextJs
     */
    private Single<DnpContextJs> getContext(Maybe<TLContext> context, ContextLogger defaultLogger) {
        return Try.of(context::blockingGet)
            .mapException(ex -> new IllegalArgumentException("Failed to get context", ex))
            .mapTry(DnpContextJs.class::cast)
            .toSingle()
            .doOnError(ex -> defaultLogger.error("Failed to convert TLContext to DnpContextRx", ex));
    }

    /**
     * Checks if handler enforcement is enabled for the module from configMap with default set to false
     * @param moduleConfig moduleConfig
     * @return  boolean that returns if handler enforcement is enabled
     */
    private boolean isEnableHandlerEnforcement(JsonObject moduleConfig) {
        return MapUtils.getBoolean(moduleConfig.getMap(), "enableHandlerEnforcement", false);
    }

    /**
     * Constructs and returns the policy name given solutionId and topic
     * @param solutionId solutionId
     * @param topic topic
     * @return policyName
     */
    private String getPolicyName(String solutionId, String topic) {
        if (StringUtils.isEmpty(solutionId)) {
            throw new IllegalArgumentException("The solution Id cannot be empty");
        }
        return StringUtils.joinWith(".", solutionId, topic, "handler.ep");
    }
}
