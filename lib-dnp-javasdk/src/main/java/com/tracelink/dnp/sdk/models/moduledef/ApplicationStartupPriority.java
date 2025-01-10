package com.tracelink.dnp.sdk.models.moduledef;

import com.tracelink.dnp.utils.functional.Try;

/**
 * Enum for application startup priority.
 */
public enum ApplicationStartupPriority {
    CRITICAL(0),
    HIGH(1),
    MEDIUM(2),
    LOW(3),
    NO_PRIORITY(4);

    private final int priority;
    ApplicationStartupPriority(int priority) {
        this.priority = priority;
    }

    public int getPriority() {
        return priority;
    }

    /**
     * Parse a string to ApplicationStartupPriority enum.
     *
     * @param value - String value of ApplicationStartupPriority enum.
     * @return ApplicationStartupPriority enum or NO_PRIORITY if value is not found.
     */
    public static ApplicationStartupPriority fromValue(String value) {
        return Try.ofNullable(value)
                .map(String::toUpperCase)
                .map(ApplicationStartupPriority::valueOf)
                .orElse(NO_PRIORITY);
    }
}
