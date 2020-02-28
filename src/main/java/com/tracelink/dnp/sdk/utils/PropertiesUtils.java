package com.tracelink.dnp.sdk.utils;

import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

public class PropertiesUtils {

    /**
     * Check if its running in local mode
     * @return isLocal
     */
    public boolean isLocal() {
        return BooleanUtils.toBoolean(System.getProperty("local", "false"));
    }

    /**
     * Check if disabled dynamic routing
     * @return disableRouting
     */
    public boolean disableRouting() {
        // disableRouting can be set as true if both islocal and disableRouting are set as true
        return BooleanUtils.toBoolean(System.getProperty("disableRouting", "false"));
    }
}
