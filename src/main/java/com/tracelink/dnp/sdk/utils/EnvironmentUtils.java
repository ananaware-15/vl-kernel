package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;

public class EnvironmentUtils {

    private static final String NAMESPACE = getValue("NAMESPACE", "local");
    private static final boolean WV_ENABLE = getValue("WV_ENABLE", false);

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
