package com.tracelink.tde.sdk.utils;

import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

public class PropertiesUtils {

    /**
     * Check if its running in local mode
     * @return isLocal
     */
    public static boolean isLocal() {
        return Optional.ofNullable(System.getProperty("local", "false"))
                 .filter(StringUtils::isNotEmpty)
                 .map(Boolean::valueOf)
                 .orElse(false);
    }

    /**
     * Check if disabled dynamic routing
     * @return disableRouting
     */
    public static boolean disableRouting() {
        // disableRouting can be set as true if both islocal and disableRouting are set as true
        return Optional.ofNullable(System.getProperty("disableRouting", "false"))
                 .filter(StringUtils::isNotEmpty)
                 .map(d -> Boolean.valueOf(d) && isLocal())
                .orElse(false);
    }
}
