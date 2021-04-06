package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

public interface DnpMessageProcessor {

    /**
     * When policy enforcement is enabled for the module, it verifies message payload for all non rx messages
     * against policy defined for message handler and returns a boolean value, true indicating
     * success and false indicating failure
     * @param moduleConfig  moduleConfig
     * @param topic topic
     * @param defaultLogger defaultLogger
     * @param input input
     * @param request   request payload
     * @return boolean that determines if policy verification succeeded
     */
    default  Single<Boolean> verifyPolicy(JsonObject moduleConfig, String topic,
                                          ContextLogger defaultLogger, MPFIntermidateMessage input, TLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (this.isEnableHandlerEnforcement(moduleConfig)) {
            return getContext(input.getContext(), defaultLogger)
                .flatMap(ctx ->
                    ctx.policy().verify(getPolicyName(ctx.solution().id(), topic),
                        payload))
                .onFailure(ex -> defaultLogger.error("Policy verification failed [" + topic + "]", ex))
                .toSingle();

        } else {
            return Single.just(true);
        }
    }

    /**
     * Tries casting TLContext to DnpContext and returns the result.
     * @param context TLContext
     * @param contextLogger contextLogger
     * @return DnpContext
     */
    private Try<DnpContext> getContext(Maybe<TLContext> context, ContextLogger contextLogger) {
        return Try.of(context::blockingGet)
                .mapException(ex -> new IllegalArgumentException("Failed to get context:", ex))
                .mapTry(DnpContext.class::cast)
                .onFailure(ex -> contextLogger.error("Failed to convert TLContext to DnpContext", ex));
    }

    /**
     * Checks if handler enforcement is enabled for the module from configMap with default set to false
     * @param moduleConfig moduleConfig
     * @return boolean
     */
    private boolean isEnableHandlerEnforcement(JsonObject moduleConfig) {
        return MapUtils.getBoolean(moduleConfig.getMap(), "enableHandlerEnforcement", false);
    }

    /**
     * Constructs and returns the policy name given solutionId and topic
     * @param solutionId solutionId
     * @param topic topic name
     * @return policy name
     */
    private String getPolicyName(String solutionId, String topic) {
        if (StringUtils.isEmpty(solutionId)) {
            throw new IllegalArgumentException("The solution Id cannot be empty");
        }
        return StringUtils.joinWith(".", solutionId, topic, "handler.ep");
    }
}
