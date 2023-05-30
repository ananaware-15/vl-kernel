package com.tracelink.dnp.sdk.featureflags;

import org.apache.commons.lang3.StringUtils;

public class FeatureFlagUtils {

    private static final String NAMESPACE = "NAMESPACE";
    private static final String CLUSTER = "CLUSTER";

    /**
     * Returns the system environment variable namespace if set.
     *
     * @return the system environment variable namespace, otherwise local.
     */
    public static String getEnvironmentNamespace() {
        return StringUtils.defaultString(System.getenv().get(NAMESPACE), "local");
    }

    /**
     * Returns the system environment variable cluster name if set.
     *
     * @return the system environment variable cluster name, otherwise local.
     */
    public static String getEnvironmentCluster() {
        return StringUtils.defaultString(System.getenv().get(CLUSTER), "local");
    }
}
