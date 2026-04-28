package com.tracelink.dnp.sdk.utils;

import com.fasterxml.jackson.annotation.JsonValue;

import java.util.HashMap;
import java.util.Map;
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
    public static final String S3_SOLUTION_ID_FALLBACK = "s3SolutionIdFallback";
    public static final String INITIAL_LP = null;
    public static final String DNP_RUNTIME_APP_NAME = "opus";
    public static final String DNP_RUNTIME_MODULE_NAME = "runtime";
    public static final String DEFAULT_AUTHZ_TOKEN = "Authz";

    public static final String ENV_MANAGER_APP_NAME = "environment-manager";
    public static final String MESSAGE_TYPE_CONFIG_TABLE = "MESSAGE_TYPES_TABLE";
    public static final String MESSAGE_TOPICS_TABLE = "MESSAGE_TOPICS_TABLE";
    public static final String DEFAULT_DECIDER_MESSAGE_TYPE = "*";
    public static final String DEFAULT_TRANSACTION_SERVICE = "*";
    public static final String DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE = "*";
    public static final String TRANSACTION_WORKFLOW_MESSAGE_SERVICE = "workflow-manager:TwrTransitionDecider";
    public static final String TRANSACTION_WORKFLOW_PAUSE_TYPE = "workflow-manager:transaction-workflow-is-pausing:v1";
    public static final String TL_902_DISABLE_MPFMESSAGE_THROTTLING = "TL_902_DisableMPFMessageThrottling";
    public static final String TL_4717_OPENSEARCH_BATCH_PROCESSING = "TL_4717_Opensearch_Batch_Processing";
    public static final String TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE
            = "TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE";

    public static final String TL_44514_MPFDLQ_MANAGER_SUPPORT = "TL_44514_MPFDLQManagerSupport";
    public static final boolean DEFAULT_MPFDLQ_MANAGER_SUPPORT = false;
    public static final String TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_CREATE
            = "TL_73449_WVESEnableDocExistenceCheckOnCreate";
    public static final String TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_UPDATE
            = "TL_73449_WVESEnableDocExistenceCheckOnUpdate";
    public static final String TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING
            = "TL_89156_WVDslQueryParsing";
    public static final String TL_13854_NEW_MPF_S3_PREFIX = "TL_13854_NewMpfS3Prefix";
    public static final String TL_59440_MPF_REDIS_OFFSET_MANAGEMENT = "TL_59440_MPFRedisOffsetManagement";
    public static final boolean TL_59440_MPF_REDIS_OFFSET_MANAGEMENT_DEFAULT = true;
    public static final String TL_59440_DEDICATED_MPF_REDIS_CLIENT = "TL_59440_DedicatedMPFRedisClient";
    public static final String TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT =
            "TL_102584_RevokePartitionBeforeReassignment";
    public static final boolean TL_102584_REVOKE_PARTITION_BEFORE_REASSIGNMENT_DEFAULT = true;
    public static final String TL_79873_MPF_BLOCK_CONSUMPTION_ON_SQS_ERROR = "TL_79873_MPFBlockConsumptionOnSqsError";
    public static final boolean TL_79873_MPF_BLOCK_CONSUMPTION_ON_SQS_ERROR_DEFAULT = true;
    public static final String TL_28356_REDIS_READ_WRITE_MESSAGE_STATE = "TL_28356_RedisReadWriteMessageState";
    public static final boolean TL_28356_REDIS_READ_WRITE_MESSAGE_STATE_DEFAULT = true;
    public static final String TL_39147_MESSAGE_TIMER_SERVICE_ID_SUPPORT = "TL_39147_Message_Timer_Service_ID_Support";
    public static final int DEFAULT_MPF_MESSAGE_STATE_EXPIRY = 720;
    public static final String MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY = "messageType or payload is empty";
    public static final String MESSAGE_CLASS_MISSING = "messageType %s is missing messageClass";
    public static final String INVALID_DESTINATION_REGION = "destinationRegion [%s] is not a valid TL region";
    public static final String INVALID_ORIGINATING_REGION_FOR_REQUEST = "current region must be known when sending a"
            + " cross-region request from a decider";
    public static final String FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE = "forwarding:outbound-fact-messageType:v1";
    public static final String FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE = "forwarding:outbound-request-messageType:v1";
    public static final String FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE =
            "forwarding:outbound-request-messageService";
    public static final String DEFAULT_PARTITION_GROUP = "DEFAULT_PARTITION_GROUP";
    public static final String ERROR_RETRY_PARTITION_GROUP = "ERROR_RETRY_PARTITION_GROUP";
    public static final String PARTITIONER_CLASS = "partitioner.class";
    public static final int MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT = 5;
    public static final String EXPECTED_TIMEOUT_ERROR_MESSAGE = "Timeout executing %s:handleMessage";
    public static final String SEPARATE_CONSUMERS_PER_TOPIC = "separateConsumerPerTopic";
    public static final boolean SEPARATE_CONSUMERS_PER_TOPIC_DEFAULT = false;
    public static final String TL_23634_STRIP_OFF_NON_INDEXED_FIELDS = "TL_23634_strip_off_non_indexed_fields";
    public static final String MPF_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_TYPE =
            "opensearch-manager:document-object-message-type:v1";
    public static final String CURRENT_STATE = "currentState";
    public static final String WAS_TRANSACTION_IN_ERROR_STATE = "wasTransactionInErrorState";

    public enum WorkflowType {
        INTERACTIVE("interactive workflow"),
        MESSAGE_FLOW("message flow");

        private static Map<String, WorkflowType> CONSTANTS = new HashMap<String, WorkflowType>();
        private final String value;


        static {
            for (WorkflowType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        WorkflowType(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }
    }

    public static final String TIMER_MESSAGE_TYPE_V6 = "message-service-manager:submit-message-timer:v6";
    public static final String TIMER_MESSAGE_TYPE_V5 = "message-service-manager:submit-message-timer:v5";
}
