package com.tracelink.dnp.sdk.utils;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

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
    public static final String OPUS_MODULE_DEF_JSON = "opus-module-def.json";
    public static final String PAYLOAD_KEY = "PAYLOAD";
    public static final List<String> COMMON_EVENT_TOPICS = Arrays.asList(
            "common:condition:v1",
            "common:transition:v1"
    );
    public static final String STARTUP_DATASPACE = "default";
    public static final String STARTUP_EVENTNAME = "startup";
    public static final String PROMETHEUS_OWNER_ID = new UUID(0, 0).toString();
    public static final String LOGGER_OWNER_ID = "prometheus";
    public static final String COLON_DELIMITER = ":";
    public static final String DISABLE_SOLUTION_ID_LOOKUP_KEY = "disableSolutionIdLookup";
    public static final String SOLUTION_ID_KEY = "solutionId";
}
