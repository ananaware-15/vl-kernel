package com.tracelink.dnp.sdk.utils;

import java.util.ArrayList;
import java.util.List;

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
    private static final List<String> MPF_RETRYABLE_EXCEPTIONS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MPF_RETRYABLE_EXCEPTIONS", new ArrayList<>());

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
     * Gets the list of MPF Retryable exceptions
     *
     * @return List of canonical exception classes
     */
    public static List<String> getMpfRetryableExceptions() {
        return MPF_RETRYABLE_EXCEPTIONS;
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
