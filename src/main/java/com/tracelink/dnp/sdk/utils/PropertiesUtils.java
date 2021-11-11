package com.tracelink.dnp.sdk.utils;

import org.apache.commons.lang3.BooleanUtils;

public class PropertiesUtils {

    /**
     * Check if it's running in local mode
     *
     * @return isLocal
     */
    public static boolean isLocal() {
        return getBooleanProperty("local", "false");
    }

    /**
     * Check if running local ignite for testing ignite changes.
     *
     * @return isLocalIgnite
     */
    public static boolean isLocalIgnite() {
        return getBooleanProperty("localIgnite", "false");
    }

    /**
     * Check if disabled dynamic routing
     *
     * @return disableRouting
     */
    public static boolean disableRouting() {
        // disableRouting can be set as true if both islocal and disableRouting are set as true
        return getBooleanProperty("disableRouting", "false");
    }

    /**
     * Gets the config value that determines if the message handlers should be disabled or not when running locally.
     *
     * @return disableLocalMessageHandlers
     */
    public static boolean disableLocalMessageHandlers() {
        return isLocal() && getBooleanProperty("disableLocalMessageHandlers", "false");
    }

    /**
     * Check if local metrics are enabled (must be local)
     *
     * @return true if isLocal and localMetricsEnabled is true
     */
    public static boolean isLocalMetrics() {
        return isLocal() && getBooleanProperty("localMetrics", "false");
    }

    /**
     * If enableLocalMetrics, this is the port on which to expose the metrics
     *
     * @return port for local metrics
     */
    public static int localMetricsPort() {
        return getIntegerProperty("localMetricsPort", "8181");
    }

    /**
     * Check if workflow should be enabled
     *
     * @return workflowEnabled
     */
    public static boolean workflowEnabledLocal() {
        return getBooleanProperty("workflowEnabled", "false");
    }

    /**
     * Check if enableSecretClient is provided
     *
     * @return enableSecretClient
     */
    public static boolean enableSecretClient() {
        return !isLocal() || getBooleanProperty("enableSecretClient", "false");
    }

    /**
     * Get the configured local solution id or "localId" by default.
     *
     * @return the configured local solution id.
     */
    public static String getLocalSolutionId() {
        return System.getProperty("localSolutionId", "localId");
    }

    public static boolean enableRedisHealthCheck() {
        return !isLocal() || getBooleanProperty("enableRedisHealthCheck", "false");
    }

    public static boolean enableKafkaHealthCheck() {
        return !isLocal() || getBooleanProperty("enableKafkaHealthCheck", "false");
    }

    public static boolean enableS3HealthCheck() {
        return !isLocal() && getBooleanProperty("enableS3HealthCheck", "false");
    }

    @SuppressWarnings("SameParameterValue")
    private static boolean getBooleanProperty(String key, String def) {
        return BooleanUtils.toBoolean(System.getProperty(key, def));
    }

    @SuppressWarnings("SameParameterValue")
    private static int getIntegerProperty(String key, String def) {
        return Integer.parseInt(System.getProperty(key, def));
    }

    /**
     * Check if disabled shutdown of kernel verticle (special local debug flag)
     *
     * @return disableShutdown
     */
    public boolean disableShutdown() {
        return getBooleanProperty("disableShutdown", "false");
    }

    /**
     * Check if to skip vault initialization
     *
     * @return skipVaultInit
     */
    public boolean skipVaultInit() {
        return isLocal() || getBooleanProperty("skipVaultInit", "false");
    }

    /**
     * Check if debug vault key loader instance is provided
     *
     * @return debugVaultInst
     */
    public boolean debugVaultInst() {
        return isLocal() && getBooleanProperty("debugVaultInst", "false");
    }
}
