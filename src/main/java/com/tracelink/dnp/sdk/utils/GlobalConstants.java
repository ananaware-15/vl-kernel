package com.tracelink.dnp.sdk.utils;

import java.util.Arrays;
import java.util.List;

/**
 * Class to hold global constants.
 * Created on 07JUL2020
 *
 * @author jlaske
 */
public class GlobalConstants {
    public static final String CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED = "Cross Region has not been implemented";
    public static final String MPF_SYSTEM_NAME = "mpf-system";
    public static final String DEFAULT_JS_APP_MODULE = "module.js";
    public static final String OPUS_MODULE_DEF_YML = "opus-module-def.yml";
    public static final String PAYLOAD_KEY = "PAYLOAD";
    public static final String PROMETHEUS = "prometheus";
    public static final List<String> COMMON_EVENT_TOPICS = Arrays.asList(
            "common:condition:v1",
            "common:transition:v1"
    );
    public static final String DELIMITER = ":";
}
