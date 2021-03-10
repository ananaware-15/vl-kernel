package com.tracelink.dnp.sdk.utils;

import static com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue;

public class EnvironmentUtils {

    private static final boolean WV_ENABLE = getValue("WV_ENABLE", false);
    private static final int EVENT_RETRIES = getValue("EVENT_RETRIES", 5);
    private static final int MESSAGE_RETRIES = getValue("MESSAGE_RETRIES", 5);
    private static final int EVENT_PROCESSOR_BUFFER_SIZE = getValue("EVENT_PROCESSOR_BUFFER_SIZE", 256);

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
}
