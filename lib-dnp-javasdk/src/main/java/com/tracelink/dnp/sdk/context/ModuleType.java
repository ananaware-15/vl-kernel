package com.tracelink.dnp.sdk.context;

import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;

public enum ModuleType {
    JAVA,
    JAVASCRIPT;

    /**
     * Find ModuleType by name.
     *
     * @param name - Name
     * @return ModuleType
     */
    public static ModuleType fromName(String name) {
        String safeName = StringUtils.defaultIfEmpty(name, JAVA.name());
        return Arrays.stream(values())
                .filter(mt -> mt.name().equalsIgnoreCase(safeName))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Invalid ModuleType: " + safeName));
    }
}
