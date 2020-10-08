package com.tracelink.dnp.sdk.utils;

import org.apache.commons.lang3.BooleanUtils;

public class PropertiesUtils {

    /**
     * Check if it's running in local mode
     * @return isLocal
     */
    public static boolean isLocal() {
        return getBooleanProperty("local", "false");
    }

    /**
     * Check if disabled dynamic routing
     * @return disableRouting
     */
    public static boolean disableRouting() {
        // disableRouting can be set as true if both islocal and disableRouting are set as true
        return getBooleanProperty("disableRouting", "false");
    }

    /**
     * Check if workflow should be enabled
     * @return workflowEnabledLocal
     */
    public static boolean workflowEnabledLocal() {
        return getBooleanProperty("workflowEnabledLocal", "false");
    }

    /**
     * Check if workflow should be enabled
     * @return workflowEnabledRemote
     */
    public static boolean workflowEnabledRemote() {
        return getBooleanProperty("workflowEnabledRemote", "true");
    }

    /**
     * Check if disabled shutdown of kernel verticle (special local debug flag)
     * @return disableShutdown
     */
    public boolean disableShutdown() {
        return getBooleanProperty("disableShutdown", "false");
    }

    /**
     * Check if to skip vault initialization
     * @return skipVaultInit
     */
    public boolean skipVaultInit() {
        return isLocal() || getBooleanProperty("skipVaultInit", "false");
    }

    /**
     * Check if debug vault key loader instance is provided
     * @return debugVaultInst
     */
    public boolean debugVaultInst() {
        return isLocal() && getBooleanProperty("debugVaultInst", "false");
    }

    @SuppressWarnings("SameParameterValue")
    private static boolean getBooleanProperty(String key, String def) {
        return BooleanUtils.toBoolean(System.getProperty(key, def));
    }
}
