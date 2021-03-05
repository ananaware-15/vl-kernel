package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;

public class EnvironmentUtils {

    private static final String NAMESPACE = getValue("NAMESPACE", "local");
    private static final boolean WV_ENABLE = getValue("WV_ENABLE", false);
    private static final int EVENT_RETRIES = getValue("EVENT_RETRIES", 5);
    private static final int MESSAGE_RETRIES = getValue("MESSAGE_RETRIES", 5);
    private static final int EVENT_PROCESSOR_BUFFER_SIZE = getValue("EVENT_PROCESSOR_BUFFER_SIZE", 256);
    private static final int THREAD_POOL_SIZE = getValue("THREAD_POOL_SIZE", 300);
    private static final int KERNEL_THREAD_POOL_SIZE = getValue("KERNEL_THREAD_POOL_SIZE", 100);

    /**
     * Get the current namespace (aka environment).
     *
     * @return Namespace
     */
    public static String getNamespace() {
        return NAMESPACE;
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
     * Gets the size of the thread pool shared among modules running in the container.
     *
     * @return Thread pool size
     */
    public static int getThreadPoolSize() {
        return THREAD_POOL_SIZE;
    }

    /**
     * Gets the size of the kernel thread pool shared among modules running in the container.
     *
     * @return Thread pool size
     */
    public static int getKernelThreadPoolSize() {
        return KERNEL_THREAD_POOL_SIZE;
    }

    /**
     * Get a String value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    public static String getValue(String name, String def) {
        return StringUtils.defaultIfEmpty(System.getenv(name), def);
    }

    /**
     * Get a boolean value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    public static boolean getValue(String name, boolean def) {
        return getValue(name).mapTry(BooleanUtils::toBoolean).orElse(def);
    }

    /**
     * Get an integer value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    public static int getValue(String name, int def) {
        return getValue(name).mapTry(Integer::parseInt).orElse(def);
    }

    /**
     * Get a long value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    public static long getValue(String name, long def) {
        return getValue(name).mapTry(Long::parseLong).orElse(def);
    }

    private static Try<String> getValue(String name) {
        return Try.ofNullable(System.getenv(name));
    }
}
