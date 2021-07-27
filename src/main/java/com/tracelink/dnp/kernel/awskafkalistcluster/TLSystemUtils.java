/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.google.common.base.Strings;

/**
 * Tracelink system utility wrapper class.
 * Wraps the Java's System class.
 * <p>
 * Created on 2/10/20
 *
 * @author jlaske
 */
public class TLSystemUtils {
    public static final String LOCALHOST = "127.0.0.1:9092";
    public static final String REGION = "REGION";
    public static final String DEFAULT_REGION = "us-east-1";
    public static final String KAFKA_CLUSTER_NAME = "KAFKA_CLUSTER_NAME";

    /**
     * Returns the system environment variable kafka cluster name if set.
     *
     * @return the system environment variable kafka cluster name, otherwise localhost.
     */
    public static String getSystemEnvKafkaClusterName() {
        return !Strings.isNullOrEmpty(System.getenv().get(KAFKA_CLUSTER_NAME))
                ? System.getenv().get(KAFKA_CLUSTER_NAME) : LOCALHOST;
    }

    /**
     * Returns the system environment variable region if set.
     *
     * @return the system environment variable region, otherwise the default region.
     */
    public static String getSystemEnvRegion() {
        return !Strings.isNullOrEmpty(System.getenv().get(REGION))
                ? System.getenv().get(REGION) : DEFAULT_REGION;
    }
}

