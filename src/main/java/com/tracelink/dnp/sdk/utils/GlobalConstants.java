package com.tracelink.dnp.sdk.utils;

import java.util.UUID;

/**
 * Class to hold global constants.
 * Created on 07JUL2020
 *
 * @author jlaske
 */
public class GlobalConstants {
    public static final String CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED = "Cross Region has not been implemented";
    public static final String MPF_SYSTEM_NAME = "mpf-system";
    public static final String OPUS_MODULE_DEF_YML = "opus-module-def.yml";
    public static final String OPUS_MODULE_DEF_JSON = "opus-module-def.json";
    public static final String PAYLOAD_KEY = "PAYLOAD";
    public static final String STARTUP_DATASPACE = "default";
    public static final String STARTUP_EVENTNAME = "startup";
    public static final String PROMETHEUS_OWNER_ID = new UUID(0, 0).toString();
    public static final String LOGGER_OWNER_ID = "prometheus";
    public static final String COLON_DELIMITER = ":";
    public static final String DISABLE_SOLUTION_ID_LOOKUP_KEY = "disableSolutionIdLookup";
    public static final String SOLUTION_ID_KEY = "solutionId";

    public static final String MODULE_MESSAGING_CLUSTER_ADMIN = "module-messaging-cluster-admin";
    public static String ENVIRONMENT_MANAGER = "environment-manager";
    // EM startup MPF data to initialize in Redis
    public static String MESSAGE_TYPE_CONFIG_TABLE = "MESSAGE_TYPES_TABLE";
    public static String STARTUP_MESSAGE_TYPE_KEY = "environment-manager:msg-runtime-startup-complete:v1";
    public static String STARTUP_MESSAGE_TYPE_VALUE = "{\"messageTypeFqn\":\"environment-manager:msg-runtime-startup-"
            + "complete:v1\",\"applicationName\":\"environment-manager\",\"messageTypeVersion\":1,\"objectTypeId\":\""
            + "5b88ac88-b8d7-4edb-a21a-18d35baa7ea4\",\"payloadSchemaName\":\"environment-manager:"
            + "runtimeDeploymentDefinition:v1.json\",\"defaultTopicFqn\":\"environment-manager:runtime-startup-complete"
            + "\",\"readAccess\":\"public\",\"writeAccess\":\"public\",\"isDeleted\":false}";

    // EM startup MPF data to initialize in Kafka
    public static String STARTUP_TOPIC_NAME = "environment-manager.runtime-startup-complete";
    public static int STARTUP_TOPIC_PARTITIONS = 2;
    public static short STARTUP_TOPIC_REPLICATION_FACTOR = 2;
}
