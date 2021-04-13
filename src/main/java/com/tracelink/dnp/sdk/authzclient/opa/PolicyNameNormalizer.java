package com.tracelink.dnp.sdk.authzclient.opa;

import org.apache.commons.lang3.StringUtils;

public class PolicyNameNormalizer {
    private static final String SUFFIX = "handler.ep";
    private static final String SEPARATOR = ".";

    public static String normalizeForHandler(String topic) {
        return StringUtils.joinWith(SEPARATOR, topic, SUFFIX);
    }
}
