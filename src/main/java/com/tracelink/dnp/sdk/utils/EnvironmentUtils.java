package com.tracelink.dnp.sdk.utils;

public class EnvironmentUtils {

    private static final boolean WV_ENABLE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("WV_ENABLE", false);
    private static final int EVENT_RETRIES =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("EVENT_RETRIES", 5);
    private static final int MESSAGE_RETRIES =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MESSAGE_RETRIES", 5);
    private static final int EVENT_PROCESSOR_BUFFER_SIZE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("EVENT_PROCESSOR_BUFFER_SIZE", 256);
    private static final boolean PUBLISH_HEALTH_ENABLE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("PUBLISH_HEALTH_ENABLE", false);

    private static final long DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_COUNT =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("DEFAULT_APPCONFIG_EXCEPTION_RETRY_COUNT", 5L);
    private static final long DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_INITIAL_DELAY_MS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue(
                    "DEFAULT_APPCONFIG_EXCEPTION_RETRY_INITIAL_DEALY_MS", 2000L);

    /**
     * Gets the default number of retries for exception thrown by app-config not found in redis
     * @return  appConfigExceptionRetryCount
     */
    public static long getDefaultAppConfigExceptionRetryCount() {
        return DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_COUNT;
    }

    /**
     * Gets the default initial delay before retrying the exception caused by app-config not found in redis
     * @return  initial delay for retying for exception thrown by app-config not found in redis
     */
    public static long getDefaultAppConfigExceptionRetryInitialDelayMs() {
        return DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_INITIAL_DELAY_MS;
    }

    /**
     * Get the current namespace (aka environment).
     *
     * @return Namespace
     */
    public static String getNamespace() {
        return com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getNamespace();
    }

    /**
     * Determines if the worldview sidecar in enabled.
     *
     * @return true if the app is deployed with worldview sidecar. False otherwise.
     */
    public static boolean isWvEnabled() {
        return WV_ENABLE;
    }

    /**
     * Gets the number of retries the event bus should use before passing ServiceTempUnavailable up the stack
     *
     * @return Number of retry
     */
    public static int getEventRetries() {
        return EVENT_RETRIES;
    }

    /**
     * Gets the number of retries the MPF should use before putting message with TRANSIENT_ERROR to
     * the dead letter queue topic
     *
     * @return Number of retry
     */
    public static int getMessageRetries() {
        return MESSAGE_RETRIES;
    }

    /**
     * Gets the size of the event buffer for the processors
     *
     * @return Size of buffers
     */
    public static int getEventProcessorBufferSize() {
        return EVENT_PROCESSOR_BUFFER_SIZE;
    }

    /**
     * Determines if the publishing of health status is enabled.
     *
     * @return true if the publishing of health status is enabled. False otherwise.
     */
    public static boolean isPublishHealthEnabled() {
        return PUBLISH_HEALTH_ENABLE;
    }

    /**
     * Get a String value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    @Deprecated(since = "Use com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue() instead")
    public static String getValue(String name, String def) {
        return com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue(name, def);
    }

    /**
     * Get an integer value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    @Deprecated(since = "Use com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue() instead")
    public static int getValue(String name, int def) {
        return com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue(name, def);
    }
}
