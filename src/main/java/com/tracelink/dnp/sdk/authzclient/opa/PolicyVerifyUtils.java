package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.exceptions.ForbiddenException;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

public class PolicyVerifyUtils {
    private static final String SUFFIX = "handler.ep";
    private static final String SEPARATOR = ".";

    public static String normalizeForHandler(String topic) {
        return StringUtils.joinWith(SEPARATOR, topic, SUFFIX);
    }

    /**
     * @param verificationResult the verification result
     * @param appName            the application name
     * @param topic              the topic invoked aka event handler name or message messageService:messageType
     * @param isEventHandler     is this method invoked from an event handler
     * @return the original passed in verificationResult if true, otherwise a Single with forbidden exception.
     */
    public static Single<Boolean> toForbiddenExceptionIfDenied(boolean verificationResult,
                                                               String appName,
                                                               String topic,
                                                               boolean isEventHandler) {
        String handlerType = isEventHandler ? "event" : "message";
        return verificationResult
               ? Single.just(verificationResult)
               : Single.error(new ForbiddenException("Unauthorized to execute " + appName + " "
                + handlerType + " handler " + topic));
    }
}
