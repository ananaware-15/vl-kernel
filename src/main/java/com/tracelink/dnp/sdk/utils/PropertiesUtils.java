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
     * Check if running local ignite for testing ignite changes.
     * @return isLocalIgnite
     */
    public static boolean isLocalIgnite() {
        return getBooleanProperty("localIgnite", "false");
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
     * @return workflowEnabled
     */
    public static boolean workflowEnabledLocal() {
        return getBooleanProperty("workflowEnabled", "false");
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

    /**
     * Check if enableSecretClient is provided
     * @return enableSecretClient
     */
    public static boolean enableSecretClient() {
        return !isLocal() || getBooleanProperty("enableSecretClient", "false");
    }

    @SuppressWarnings("SameParameterValue")
    private static boolean getBooleanProperty(String key, String def) {
        return BooleanUtils.toBoolean(System.getProperty(key, def));
    }
}
