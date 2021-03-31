package com.tracelink.dnp.sdk.handlers.messages.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

public interface DnpMessageProcessorRx {

    /**
     * When policy enforcement is enabled for the module, it verifies message payload for all rx messages
     * against policy defined for message handler and returns a boolean value, true indicating
     * success and false indicating failure
     * @param moduleConfig moduleConfig
     * @param topic topic
     * @param defaultLogger defaultLogger
     * @param input input
     * @param request   request
     * @return Boolean to determine if policy was verified successfully
     */
    default  Single<Boolean> verifyPolicy(JsonObject moduleConfig, String topic,
                                          ContextLogger defaultLogger, MPFIntermidateMessage input, TLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (this.isEnableHandlerEnforcement(moduleConfig)) {
            return getContext(input.getContext(), defaultLogger)
                .flatMap(ctx ->  ctx.policy().verify(getPolicyName(ctx.solution().id(), topic), payload))
                .doOnError(ex ->
                    defaultLogger.error("Policy verification failed for [" + topic + "]", ex));
        } else {
            return Single.just(true);
        }
    }

    /**
     * Tries casting TLContext to DnpContextRx and returns the result.
     * @param context   context
     * @param defaultLogger defaultLogger
     * @return DnpContextRx
     */
    private Single<DnpContextRx> getContext(Maybe<TLContext> context, ContextLogger defaultLogger) {
        return Try.of(context::blockingGet)
            .mapException(ex -> new IllegalArgumentException("Failed to get context", ex))
            .mapTry(DnpContextRx.class::cast)
            .toSingle()
            .doOnError(ex -> defaultLogger.error("Failed to convert TLContext to DnpContextRx", ex));
    }

    /**
     * Checks if handler enforcement is enabled for the module from configMap with default set to false
     * @param moduleConfig  moduleConfig
     * @return boolean determining handler enforcement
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
