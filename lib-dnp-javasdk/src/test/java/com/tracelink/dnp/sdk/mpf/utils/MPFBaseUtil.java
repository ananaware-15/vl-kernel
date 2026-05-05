/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageSubscribingAppEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ThrottlingOptOutTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.utils.pojos.NestedArrayField;
import com.tracelink.dnp.sdk.mpf.utils.pojos.NestedField;
import com.tracelink.dnp.sdk.mpf.utils.pojos.NestedNoUrlField;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.mpf.utils.pojos.TestData;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Single;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.MPFTestBaseHelper.MOCK_TRANSACTION_SERVICE_FQN;
import static com.tracelink.dnp.sdk.context.MPFTestBaseHelper.MOCK_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.INITIAL_DELAY_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.QUEUE_URL_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.S3_THROTTLING_ERROR_CODE;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_FQN;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_MESSAGE_SERVICE;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Base Test class for MPF Test classes that share common helper methods, configs and constants.
 * <p>
 * Create 08JUL2020
 *
 * @author jlaske
 */
public class MPFBaseUtil {
    public static final String APP_NAME = "app-name";
    public static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    public static final String MOCK_MANIFEST_ID = "mockManifestId";
    public static final String MOCK_MODULE_NAME = "ammodule";
    public static final String MOCK_PROVIDER = "tracelink";
    public static final String MOCK_BUILD_NAME = "ambuild";
    public static final String MOCK_APPLICATION_NAME = "application-manager";

    public static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    public static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    public static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    public static final String MOCK_INITIAL_OWNER = GlobalConstants.PROMETHEUS_OWNER_ID;

    public static final String FACT_MESSAGE_TYPE = APP_NAME + ":fact:v1";
    public static final String FACT_MESSAGE_TYPE_BYPASS_S3 = APP_NAME + ":fact-bypass-s3:v1";
    public static final String FACT_MESSAGE_TYPE_NO_MESSAGE_CLASS = APP_NAME + ":factNoMessageClass:v1";
    public static final String FACT_V1_MESSAGE_TYPE = APP_NAME + ":v1fact:v1";
    public static final String DECIDER_MESSAGE_TYPE = APP_NAME + ":decider:v1";
    public static final String DECIDER_MESSAGE_TYPE_NO_MESSAGE_CLASS = APP_NAME + ":deciderNoMessageClass:v1";
    public static final String ACTIVITY_MESSAGE_TYPE = APP_NAME + ":activity:v1";
    public static final String ACTIVITY_MESSAGE_TYPE_BYPASS_S3 = APP_NAME + ":activity-bypass-s3:v1";
    public static final String ACTIVITY_MESSAGE_TYPE_NO_MESSAGE_CLASS = APP_NAME + ":activityNoMessageClass:v1";

    public static final String FACT_MESSAGE_TYPE_PRESIGNED_URL = APP_NAME + ":presignedUrlFact:v1";
    public static final String DECIDER_MESSAGE_TYPE_PRESIGNED_URL = APP_NAME + ":presignedUrlDecider:v1";

    public static final String DECIDER_RESPONSE_MESSAGE_TYPE = APP_NAME + ":decider-response:v1";
    public static final String DECIDER_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS = APP_NAME +
            ":decider-responseNoMessageClass:v1";
    public static final String DECIDER_RESPONSE_MESSAGE_TYPE_BYPASS_S3 = APP_NAME + ":decider-response-bypass-s3:v1";
    public static final String ACTIVITY_RESPONSE_MESSAGE_TYPE = APP_NAME + ":activity-response:v1";
    public static final String ACTIVITY_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS = APP_NAME +
            ":activity-responseNoMessageClass:v1";

    public static final String FACT_MESSAGE_SERVICE = APP_NAME + ":fact-service:v1";
    public static final String DECIDER_MESSAGE_SERVICE = APP_NAME + ":decider-service:v1";
    public static final String DECIDER_MESSAGE_SERVICE_ONE = APP_NAME + ":decider-service-one:v1";
    public static final String ACTIVITY_MESSAGE_SERVICE = APP_NAME + ":activity-service:v1";

    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE =
            "message-service-manager:submit-message-timer:v1";
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6 =
            "message-service-manager:submit-message-timer:v6";
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V5 =
            "message-service-manager:submit-message-timer:v5";

    public static final String PAYLOAD_SCHEMA_NAME = APP_NAME + ":payload:v1";
    public static final String PRESIGNED_URL_PAYLOAD_SCHEMA_NAME = APP_NAME + ":presignedUrlPayload:v1.json";

    public static final String DATASPACE = "dataspace";
    public static final String LICENSE_PLATE = "licens-ePlate";
    public static final String LOCALIZATION_CODE = "localizationCode";
    public static final String OWNER_ID = "ownerId";
    public static final String OWNER_ID_2 = "ownerId2";
    public static final String CONTEXTUAL_OWNER_ID = "contextualOwnerId";
    public static final String NETWORK_NODE_ID = "networkNodeId";
    public static final String PROCESS_NETWORK_ID = "processNetworkId";
    public static final String SERVICE_ID = "serviceId";
    public static final String AUTHZ_TOKEN = "authzToken";
    public static final String AUTHZ_TOKEN_2 = "authzToken2";
    public static final String PUBLISHER = "publisher";
    public static final String EVENT_ID = "eventId";
    public static final String PAYLOAD_URI = "payloadUri";
    public static final String MESSAGE_PAYLOAD_ID = "messageId";
    public static final String RESPONSE_PAYLOAD_ID = "responseId";
    public static final String PARENT_PAYLOAD_ID = "parentId";
    public static final String PARENT_RESPONSE_PAYLOAD_ID = "parentResponseId";
    public static final long TIMESTAMP = 1000L;
    public static final String EVENT_NAME = "eventName";
    public static final String CORRELATION_ID = "correlationId";
    public static final String FROM_METHOD = "fromMethod";
    public static final String VERSION_ID = "versionId";
    public static final String OTHER_REGION = "tl-eu-region";
    public static final String CURRENT_TL_REGION = "tl-us-region";
    public static final String PARTITION_GROUP_NAME = "partitionGroupName";
    public static final String PARTITION_GROUP_NAME2 = "partitionGroupName2";
    public static final String PARTITION_KEY = "partitionKey";
    public static final String PARTITION_KEY2 = "partitionKey2";
    public static final String PARENT_PARTITION_GROUP_NAME = "parentPartitionGroupName";
    public static final String PARENT_PARTITION_KEY = "parentPartitionKey";
    public static final String PARENT_RESPONSE_PARTITION_GROUP_NAME = "parentResponsePartitionGroupName";
    public static final String PARENT_RESPONSE_PARTITION_KEY = "parentResponsePartitionKey";
    public static final boolean MOCK_FAIL_INVALID_PG = true;
    public static final String CURRENT_AWS_REGION = Region.US_EAST_1.id();
    public static final boolean IS_MOCK = true;
    public static final String DEAD_LETTER_QUEUE = "deadLetterQueue";
    public static final String PROVIDER = "provider";
    public static final ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType APPLICATION_TYPE =
            ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.USER_APPLICATION;
    public static final String TOPIC = "topic";
    public static final String OUTBOUND_TOPIC = "forwarding:outbound-topic";
    public static final String MESSAGE_PIPELINE_NAME = "messagePipelineName";
    public static final int MAX_MESSAGE_PROCESSING_TIME_IN_MINS = 5;
    public static final int BATCH_CONSUMER_MAX_POLL_RECORDS = 500;
    public static final int CONSUMER_MAX_POLL_RECORDS = 100;
    public static final int BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES = 5;
    public static final int CONSUMER_POLL_INTERVAL_MS = 5000;
    public static final Integer BATCH_MAX_SIZE = 100;
    public static final Integer BATCH_INTERVAL_MILLISEC = 20000;
    public static final Integer TRACKER_PAUSE_SIZE = 50;
    public static final Boolean BATCH_PROCESSING_ENABLED = true;


    public static final int NUMBER_OF_CONSUMERS = 2;
    public static final boolean IS_DELETED = false;
    public static final String OBJECT_TYPE_ID = "objectTypeId";
    public static final String PUBLIC = "public";
    public static final int MESSAGE_TYPE_VERSION = 1;
    public static final String CONSUMER_GROUP_NAME = "ConsumerGroupName";
    public static final int PARTITION = 0;
    public static final long OFFSET = 0L;
    public static final String KEY = "key";
    public static final String KAFKA_ERROR_THROWN = "Kafka error thrown";
    public static final String MPF_DELIMITER = ":";
    public static final String MPF_DEFAULT_DECIDER_NOTATION = ":*";
    public static final String ENVIRONMENT_MANAGER_MPF_ERROR_PAYLOAD = "environment-manager:mpfErrorPayload:v1";
    public static String messageProcessingId = "123456789";
    public static final String PARENT_PROCESSING_ID = "parentProcessingId-" + Guid.type1();
    public static final String STACK_ENTRY_MP_ID = "stackEntryId-" + Guid.type1();
    public static final long MESSAGE_PROCESSING_STARTED_TIME = 1765915365L;

    public static final long HEALTH_CHECK_FREQUENCY_MS = 1000;
    public static final String EXPECTED_ERROR_MESSAGE = "expected error";
    public static final String MPF_TEST_TOPIC = "mpf-test:default-topic";
    public static final String MPF_TEST_TOPIC2 = "mpf-test:default-topic2";

    public static final String EXPECTED_IO_THREAD_PREFIX = "RxCachedThreadScheduler";

    /**************
     * Helper methods
     */

    public static Map<String, Object> getMockDefaultConfigMap() {
        Map<String, Object> defaultConfigMap = new HashMap<>();
        Map<String, Object> moduleConfigMap = new HashMap<>();
        moduleConfigMap.put("s3bucket", MOCK_S3_BUCKET);
        moduleConfigMap.put("seedFilePath", MOCK_SEED_FILE_PATH);
        moduleConfigMap.put("initialOutboundDataSpace", MOCK_INITIAL_OUTBOUND_DATASPACE);
        moduleConfigMap.put("initialOwner", MOCK_INITIAL_OWNER);
        moduleConfigMap.put("moduleHealthcheck", new ModuleHealthCheckConfig()
                .withMilliSecondFrequency(HEALTH_CHECK_FREQUENCY_MS));
        defaultConfigMap.put("deploymentName", MOCK_DEPLOYMENT_ID);
        defaultConfigMap.put("manifestId", MOCK_MANIFEST_ID);
        defaultConfigMap.put("moduleName", MOCK_MODULE_NAME);
        defaultConfigMap.put("provider", MOCK_PROVIDER);
        defaultConfigMap.put("buildName", MOCK_BUILD_NAME);
        defaultConfigMap.put("appName", MOCK_APPLICATION_NAME);
        defaultConfigMap.put("applicationId", uuid());
        defaultConfigMap.put("moduleConfigMap", moduleConfigMap);
        return defaultConfigMap;
    }

    public static RecordMetadata getMockRecordMetadata() {
        RecordMetadata recordMetadata = new RecordMetadata();
        recordMetadata.setPartition(PARTITION);
        recordMetadata.setOffset(0);
        recordMetadata.setTopic(TOPIC);
        recordMetadata.setTimestamp(0);
        //recordMetadata.setChecksum(0);
        return recordMetadata;
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getFactV1MessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(FACT_V1_MESSAGE_TYPE);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getFactMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(FACT_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.FACT);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getFactMessageTypeNoMessageClass() {
        return getMockMessageType()
                .withMessageTypeFqn(FACT_MESSAGE_TYPE_NO_MESSAGE_CLASS);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getTimerMessageTypeV1() {
        return getMockMessageType()
                .withMessageTypeFqn(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE)
                .withPayloadSchemaName(MessageUtils.TIMER_MESSAGE_PAYLOAD_SCHEMA + "v1.json");
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getTimerMessageTypeV6() {
        return getMockMessageType()
                .withMessageTypeFqn(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6)
                .withPayloadSchemaName(MessageUtils.TIMER_MESSAGE_PAYLOAD_SCHEMA + "v5.json")
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.FACT);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getTimerMessageTypeV5() {
        return getMockMessageType()
                .withMessageTypeFqn(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V5)
                .withPayloadSchemaName(MessageUtils.TIMER_MESSAGE_PAYLOAD_SCHEMA + "v4.json")
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.FACT);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getOutboundFactMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.FACT)
                .withDefaultTopicFqn(OUTBOUND_TOPIC)
                .withPayloadSchemaName(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_FQN);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getActivityMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(ACTIVITY_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_REQUEST);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getActivityMessageTypeNoMessageClass() {
        return getMockMessageType()
                .withMessageTypeFqn(ACTIVITY_MESSAGE_TYPE_NO_MESSAGE_CLASS);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getActivityResponseMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_RESPONSE);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getActivityResponseMessageTypeNoMessageClass() {
        return getMockMessageType()
                .withMessageTypeFqn(ACTIVITY_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getOutboundRequestMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_REQUEST)
                .withDefaultTopicFqn(OUTBOUND_TOPIC)
                .withPayloadSchemaName(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_FQN);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getDeciderMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(DECIDER_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_REQUEST);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getDeciderMessageTypeNoMessageClass() {
        return getMockMessageType()
                .withMessageTypeFqn(DECIDER_MESSAGE_TYPE_NO_MESSAGE_CLASS);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getDeciderResponseMessageType() {
        return getMockMessageType()
                .withMessageTypeFqn(DECIDER_RESPONSE_MESSAGE_TYPE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getDeciderResponseMessageTypeNoMessageClass() {
        return getMockMessageType()
                .withMessageTypeFqn(DECIDER_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS);
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getMockMessageType() {
        return new ActionFetchMessageTypeMessageTypeTypeDef()
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME)
                .withDefaultTopicFqn(TOPIC)
                .withMessageTypeVersion(MESSAGE_TYPE_VERSION)
                .withObjectTypeId(OBJECT_TYPE_ID)
                .withIsDeleted(IS_DELETED)
                .withReadAccess(PUBLIC)
                .withWriteAccess(PUBLIC).withDefaultTopicFqn("myTopic");
    }

    public static ActionFetchMessageTypeMessageTypeTypeDef getErrorDeciderMessageType() {
        return new ActionFetchMessageTypeMessageTypeTypeDef()
                .withPayloadSchemaName(ENVIRONMENT_MANAGER_MPF_ERROR_PAYLOAD)
                .withDefaultTopicFqn(TOPIC)
                .withMessageTypeVersion(MESSAGE_TYPE_VERSION)
                .withObjectTypeId(OBJECT_TYPE_ID)
                .withIsDeleted(IS_DELETED)
                .withReadAccess(PUBLIC)
                .withWriteAccess(PUBLIC)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ERROR_RESPONSE).withDefaultTopicFqn("myTopic");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getFactMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(FACT_MESSAGE_SERVICE)
                .withMessageServiceType("notification");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getActivityMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(ACTIVITY_MESSAGE_SERVICE)
                .withMessageServiceType("activity");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getOutboundRequestMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE)
                .withMessageServiceType("activity")
                .withDefaultTopicFqn(OUTBOUND_TOPIC);
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getDeciderMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(DECIDER_MESSAGE_SERVICE)
                .withMessageServiceType("decider");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getDeciderMessageServiceOne() {
        return getMockMessageService()
                .withMessageServiceFqn(DECIDER_MESSAGE_SERVICE_ONE)
                .withMessageServiceType("decider");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getTransactionWorkflowMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(TRANSACTION_WORKFLOW_MESSAGE_SERVICE)
                .withMessageServiceType("decider");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getWorldviewDocumentObjectMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(MOCK_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_SERVICE)
                .withMessageServiceType("decider");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getMockTransactionWorkflowMessageService() {
        return getMockMessageService()
                .withMessageServiceFqn(MOCK_TRANSACTION_SERVICE_FQN)
                .withMessageServiceType("decider");
    }

    public static ActionFetchMessageServiceMessageServiceTypeDef getMockMessageService() {
        return new ActionFetchMessageServiceMessageServiceTypeDef()
                .withMessagePipeLineFqn(MESSAGE_PIPELINE_NAME)
                .withApplicationName(APP_NAME)
                .withDefaultTopicFqn(TOPIC)
                .withReadAccess(ActionFetchMessageServiceMessageServiceTypeDef.ReadAccess.fromValue(PUBLIC))
                .withWriteAccess(ActionFetchMessageServiceMessageServiceTypeDef.WriteAccess.fromValue(PUBLIC))
                .withIsDeleted(IS_DELETED).withDefaultTopicFqn("myTopic");
    }

    public static ActionFetchAppMessageInfoAppMessageInfoTypeDef getMockAppMessageInfo() {
        List<ActionFetchAppMessageInfoMessagePipelineTypeDef> messagePipelines = new ArrayList<>();
        messagePipelines.add(getMockMessagePipeline());

        return new ActionFetchAppMessageInfoAppMessageInfoTypeDef()
                .withMessagePipelineList(messagePipelines)
                .withApplicationName(APP_NAME)
                .withDeadLetterQueue(DEAD_LETTER_QUEUE)
                .withProvider(PROVIDER)
                .withApplicationType(APPLICATION_TYPE);
    }

    public static ActionFetchAppMessageInfoAppMessageInfoTypeDef getMockAppMessageInfo(
            ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline) {
        List<ActionFetchAppMessageInfoMessagePipelineTypeDef> messagePipelines = new ArrayList<>();
        messagePipelines.add(messagePipeline);

        return new ActionFetchAppMessageInfoAppMessageInfoTypeDef()
                .withMessagePipelineList(messagePipelines)
                .withApplicationName(APP_NAME)
                .withDeadLetterQueue(DEAD_LETTER_QUEUE)
                .withProvider(PROVIDER)
                .withApplicationType(APPLICATION_TYPE);
    }

    public static ActionFetchAppMessageInfoAppMessageInfoTypeDef getMockAppMessageInfoNoSqs() {
        List<ActionFetchAppMessageInfoMessagePipelineTypeDef> messagePipelines = new ArrayList<>();
        messagePipelines.add(getMockMessagePipeline().withMpfSqsConfiguration(null));

        return new ActionFetchAppMessageInfoAppMessageInfoTypeDef()
                .withMessagePipelineList(messagePipelines)
                .withApplicationName(APP_NAME)
                .withDeadLetterQueue(DEAD_LETTER_QUEUE)
                .withProvider(PROVIDER)
                .withApplicationType(APPLICATION_TYPE);
    }

    public static ActionFetchAppMessageInfoMessagePipelineTypeDef getMockMessagePipeline() {
        List<String> topicsList = new ArrayList<>();
        topicsList.add("mpf-test:default-topic");
        return new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMessagePipelineName(MESSAGE_PIPELINE_NAME)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withNumberOfConsumers(NUMBER_OF_CONSUMERS)
                .withTopicsToPoll(topicsList)
                .withThrottlingOptOuts(List.of(new ThrottlingOptOutTypeDefinition()
                        .withTopicName("mpf-test:default-topic")
                        .withPartitionGroupNames(List.of("pg1", "pg2"))))
                .withIsDeleted(IS_DELETED)
                .withIsBatchProcessingEnabled(BATCH_PROCESSING_ENABLED)
                .withBatchMaxSize(BATCH_MAX_SIZE)
                .withTrackerPauseSize(TRACKER_PAUSE_SIZE)
                .withBatchIntervalMillisec(BATCH_INTERVAL_MILLISEC)
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                        .withMpfSqsPollIntervalInMs(1000L)
                        .withMpfSqsResumeAfterEmptyPolls(3))
                .withIsParallelConsumerEnabled(false);
    }

    public static ActionFetchAppMessageInfoMessagePipelineTypeDef getMockMessagePipelineWithPCEnabled() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        messagePipelineConfig.setIsParallelConsumerEnabled(true);
        int partitionQueueSize = 20;
        ParallelConsumer parallelConsumerConfig = new ParallelConsumer()
                .withPartitionQueueSize(partitionQueueSize)
                .withPartitionQueueResumePercentage(50)
                .withDefaultNumberOfProcessors(25)
                .withWorkQueuePollingDelayMs(500)
                .withProcessorPollingDelayMs(500)
                .withWaitCycleInterval(5000)
                .withMaxMessageProcessingTimeInMins(7)
                .withIsBatchProcessingEnabled(false)
                .withClassificationType("SIMPLE");
        messagePipelineConfig.setParallelConsumer(parallelConsumerConfig);
        return messagePipelineConfig;
    }

    public static HeadersInternalRequestHeaderV2 createMockHeadersInternalRequestHeaderV2() {
        HeaderContextV2 headerContextV2 = new HeaderContextV2();
        headerContextV2.setAppName(APP_NAME);
        headerContextV2.setOwnerId(OWNER_ID);
        headerContextV2.setAuthzToken(AUTHZ_TOKEN);
        headerContextV2.setPublisher(PUBLISHER);
        headerContextV2.setTimestamp(TIMESTAMP);
        headerContextV2.setEventId(EVENT_ID);
        headerContextV2.setPayloadUri(PAYLOAD_URI);

        HeadersInternalRequestHeaderV2 headersInternalRequestHeaderV2 = new HeadersInternalRequestHeaderV2();
        headersInternalRequestHeaderV2.setDataspace(DATASPACE);
        headersInternalRequestHeaderV2.setLicensePlate(LICENSE_PLATE);
        headersInternalRequestHeaderV2.setLocalizationCode(LOCALIZATION_CODE);
        headersInternalRequestHeaderV2.setContext(headerContextV2);
        headersInternalRequestHeaderV2.setEventName(EVENT_NAME);
        headersInternalRequestHeaderV2.setCorrelationId(CORRELATION_ID);
        headersInternalRequestHeaderV2.setFromMethod(FROM_METHOD);
        headersInternalRequestHeaderV2.setIsMock(IS_MOCK);
        headersInternalRequestHeaderV2.setContextualOwner(CONTEXTUAL_OWNER_ID);
        headersInternalRequestHeaderV2.setStack(new HashMap<>(Map.of(
                "0", "plattest03|eventgateway|module-eventgateway|mpf-test:create-helloWorld-rx:v1",
                "1", "plattest03|mpf-test|module-mpf-test|mpf-test:create-helloWorld-rx:v1")));
        return headersInternalRequestHeaderV2;
    }

    public static Throwable getMockS3ThrottlingException() {
        return S3Exception.builder()
                .statusCode(503)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode(S3_THROTTLING_ERROR_CODE)
                        .build())
                .build();
    }

    public static Message createMockV2Message(ContextLogger contextLogger) {
        Message message = new Message();
        MessageS3Detail s3Detail = new MessageS3Detail();
        MessageChildListEntry childListEntry = new MessageChildListEntry().withS3MessageKey("s3Key");
        childListEntry.withPayload(getPayload(contextLogger, "Decider createStartMessageInternal"));
        s3Detail.withChildListEntry(childListEntry)
                .withSubscribingAppDetails(new MessageSubscribingAppEntry().withAppName(APP_NAME));
        message.withMessageProcessingId(messageProcessingId);
        message.withContext(new MessageContext()
                .withHeaders(createMockHeadersInternalRequestHeaderV2())
                .withPublishingOwnerId(OWNER_ID));
        message.withOwnerId(OWNER_ID);
        message.withPayloadSchemaName(
                        MessageUtils.getPayloadSchemaNameForMessageType(DECIDER_MESSAGE_TYPE).blockingGet())
                .withPayload(getPayload(contextLogger, "Decider createStartMessageInternal"));
        message.withS3MessageFile(message.getMessageProcessingId())
                .withS3Details(s3Detail)
                .withS3VersionId(VERSION_ID)
                .withMessageClass(MPFMessageClass.DECIDER_REQUEST)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withPublishedToPartitionGroup(PARTITION_GROUP_NAME)
                .withConsumedFromTopic(TOPIC)
                .withConsumedFromPartition(2);
        return message;
    }

    public static String createMockV2MessageJsonStringWithAdditionalFields(Message message) {
        JsonObject jsonObject = JsonObject.fromJson(Json.encode(message).get()).get();
        jsonObject.put("additionalMessageField", "full/path/of/message/file/in/s3");
        jsonObject.getJsonArray("stack").getJsonObject(0).put("additionalStackEntryField", "some-new-value");
        if (Objects.isNull(jsonObject.getJsonObject("s3Details"))) {
            jsonObject.put("s3Details", JsonObject.fromJson(Json.encode(new MessageS3Detail()).get()).get());
        }
        jsonObject.getJsonObject("s3Details").put("additionalS3DetailsField", new JsonObject().put("new", "object"));

        return jsonObject.encode().get();
    }

    public static Message createMockErrorMessage(ContextLogger contextLogger) {
        Message message = new Message();
        MessageS3Detail s3Detail = new MessageS3Detail();
        MessageChildListEntry childListEntry = new MessageChildListEntry().withS3MessageKey("s3Key");
        childListEntry.withPayload(getPayload(contextLogger, "Decider createStartMessageInternal"));
        s3Detail.withChildListEntry(childListEntry)
                .withSubscribingAppDetails(new MessageSubscribingAppEntry().withAppName(APP_NAME))
                .withHistory(new ArrayList<>());
        message.withS3MessageFile(Guid.type1())
                .withS3VersionId(VERSION_ID)
                .withMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ERROR_RESPONSE)
                .withMessageProcessingId(messageProcessingId)
                .withMessageProcessingStartedTime(MessageUtils.getTimeNow())
                .withContext(new MessageContext()
                        .withHeaders(createMockHeadersInternalRequestHeaderV2())
                        .withPublishingOwnerId(OWNER_ID))
                .withPayloadSchemaName("environment-manager:mpfErrorPayload:v2")
                .withPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV2()
                        .withData(new Data()
                                .withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                                .withMessageProcessingId(message.getMessageProcessingId())
                                .withInitiatingMessageType(DECIDER_MESSAGE_TYPE)
                                .withCurrentRetryCount(1)
                                .withInitiatingPayload(Json.encode(new MessagePayload().withId("id")).get()))).get())
                .withRetrialConfiguration(new MessageRetrialConfiguration()
                        .withParkBackOffInSeconds(EnvironmentUtils.getDefaultParkMessageBackoffSeconds())
                        .withMaxRetryCount(EnvironmentUtils.getDefaultParkMessageMaxRetryCount()));
        MessageKeyUtils.populateS3MessageKeyForSelf(message)
                .withS3Details(s3Detail);
        List<MessageStackEntry> stack = new ArrayList<>();
        stack.add(new MessageStackEntry().withMessageProcessingId("grand-parent-id")
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID_2)
                .withS3VersionId(VERSION_ID).withMessageProcessingStartedTime(MessageUtils.getTimeNow()));
        stack.add(new MessageStackEntry().withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE)
                .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID_2)
                .withS3VersionId(VERSION_ID).withMessageProcessingStartedTime(MessageUtils.getTimeNow()));
        message.setStack(stack);
        message.setParentProcessingId(message.getStack().get(message.getStack().size() - 1).getMessageProcessingId());
        message.setTotalMessageSize(Json.encode(message).orElse("").length());
        return message;
    }

    /**
     * Create a mock error payload string that has the given number of nested error payloads as initiatingPaylaods.
     *
     * @param numNestedErrorPayloads        Number of error initiatingPayloads nested in the error payload
     * @param finalInitiatingPayload     Payload to use as innermost initiatingPayload
     * @param finalInitiatingMessageType Innermost initiatingMessageType FQN.
     * @return Error payload string with specified initiating payload(s) and message types.
     */
    public static String createMockNestedErrorPayload(int numNestedErrorPayloads, String finalInitiatingPayload,
                                                      String finalInitiatingMessageType) {
        boolean isNestedErrorPayloadNext = numNestedErrorPayloads > 0;
        return Json.encode(new EnvironmentManagerMpfErrorPayloadV2()
                .withData(new Data()
                        .withInitiatingMessageType(isNestedErrorPayloadNext
                                ? MPF_DECIDER_ERROR_MESSAGE_TYPE : finalInitiatingMessageType)
                        .withInitiatingPayload(isNestedErrorPayloadNext
                                ? createMockNestedErrorPayload(numNestedErrorPayloads - 1, finalInitiatingPayload,
                                finalInitiatingMessageType)
                                : finalInitiatingPayload)))
                .get();
    }

    public static Message createMockTransactionWorkflowMessage(ContextLogger contextLogger) {
        Message message = new Message();
        MessageS3Detail s3Detail = new MessageS3Detail();
        MessageChildListEntry childListEntry = new MessageChildListEntry().withS3MessageKey("s3Key");
        childListEntry.withPayload(getPayload(contextLogger, "Decider createStartMessageInternal"));
        s3Detail.withChildListEntry(childListEntry)
                .withSubscribingAppDetails(new MessageSubscribingAppEntry().withAppName(APP_NAME));
        message.withMessageProcessingId(messageProcessingId);
        message.withContext(new MessageContext()
                .withHeaders(createMockHeadersInternalRequestHeaderV2())
                .withPublishingOwnerId(OWNER_ID));
        message.withOwnerId(OWNER_ID);
        message.withPayloadSchemaName("somePayloadSchemaName");
        message.withS3MessageFile(message.getMessageProcessingId())
                .withS3Details(s3Detail)
                .withMessageClass(MPFMessageClass.TRANSACTION_REQUEST)
                .withMessageService(TRANSACTION_WORKFLOW_MESSAGE_SERVICE)
                .withMessageType(MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE);
        return message;
    }

    private static String getPayload(ContextLogger logger, String method) {
        return getPayload(logger, null, method, null);
    }

    public static String getPayload(ContextLogger logger, TLObject tlObject, String method, TranslateClient translateClient) {
        TLObject payload = Optional.ofNullable(tlObject).orElse(new MPFBaseUtil.MessagePayload());
        return Try.of(() -> MessageUtils.getPayload(logger, payload, method, Optional.ofNullable(translateClient)))
                .orElseThrow(err -> new RuntimeException("Error getting payload", err));
    }

    /**
     * Get the initiating payload nested in the given number of error payloads.
     *
     * @param numNestedErrorPayloads Number of error payloads that the initiatingPayload is nested within
     * @param errorPayloadString  Error payload string to get initiatingPayload from.
     * @return InitiatingPayload at the specified level of nesting in the given error payload.
     */
    public static String getNestedInitiatingPayload(int numNestedErrorPayloads, String errorPayloadString) {
        String initiatingPayload = Json.decodeValue(errorPayloadString, EnvironmentManagerMpfErrorPayloadV2.class).get()
                .getData().getInitiatingPayload();
        return numNestedErrorPayloads > 0
                ? getNestedInitiatingPayload(numNestedErrorPayloads - 1, initiatingPayload)
                : initiatingPayload;
    }

    public static class MessagePayload implements TLObject {
        String id;
        String name;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public MessagePayload withId(String id) {
            this.id = id;
            return this;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }
    }

    public static class TransactionPayload extends MessagePayload {

        private String id;
        private boolean wasTransactionInErrorState;
        private String transactionDetails;
        private String data;

        public String getId() {
            return id;
        }

        public TransactionPayload withId(String id) {
            this.id = id;
            return this;
        }

        public boolean isWasTransactionInErrorState() {
            return wasTransactionInErrorState;
        }

        public TransactionPayload withWasTransactionInErrorState(boolean wasTransactionInErrorState) {
            this.wasTransactionInErrorState = wasTransactionInErrorState;
            return this;
        }

        public String getTransactionDetails() {
            return transactionDetails;
        }

        public TransactionPayload withTransactionDetails(String transactionDetails) {
            this.transactionDetails = transactionDetails;
            return this;
        }

        public String getData() {
            return data;
        }

        public TransactionPayload withData(String data) {
            this.data = data;
            return this;
        }
    }

    public static TransactionPayload createTransactionPayload() {
        return new TransactionPayload().withTransactionDetails(
                "{\"processStatus\":\"ERROR\",\"errorMessage\":\"ExceptionBTPABeginOriginal Flag Detected, exception being thrown in BTPA\"}")
                .withId("mockId")
                .withData("{\"testDocumentType\":\"hld\",\"currentState\":\"original\"}")
                .withWasTransactionInErrorState(false);
    }


    //********************************
    //* V2 MESSAGE HELPERS DOWN HERE
    //********************************

    public static Message createMockParentDeciderMessage(ContextLogger logger, Message childMessage,
                                                         boolean shouldRemoveLastStackEntry) {
        int endStackIndex = childMessage.getStack().size() - (shouldRemoveLastStackEntry ? 2 : 1);
        MessageStackEntry parentStackEntry = childMessage.getStack().get(endStackIndex);
        Message parentMessage = createMockDeciderMessage(logger, new MessagePayload().withId(PARENT_PAYLOAD_ID))
                .withS3MessageFile(parentStackEntry.getMessageProcessingId())
                .withStack(new ArrayList<>(childMessage.getStack().subList(0, endStackIndex)))
                .withMessageProcessingId(parentStackEntry.getMessageProcessingId())
                .withMessageProcessingStartedTime(parentStackEntry.getMessageProcessingStartedTime())
                .withMessageType(parentStackEntry.getMessageType())
                .withMessageService(parentStackEntry.getMessageService())
                .withMessagePublishedTime(parentStackEntry.getMessagePublishedTime())
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                        .withPartitionKey(PARENT_PARTITION_KEY)
                        .withResponsePartitionGroupName(PARENT_RESPONSE_PARTITION_GROUP_NAME)
                        .withResponsePartitionKey(PARENT_RESPONSE_PARTITION_KEY));
        parentMessage.getS3Details().getChildList().add(MessageChildListEntry
                .convertToChildListEntry(childMessage).withContextVariables(new HashMap<>()));
        parentMessage.getContext().getHeaders().withDataspace(parentStackEntry.getDataspace())
                .getContext().setOwnerId(parentStackEntry.getOwnerId());
        return MessageKeyUtils.populateS3MessageKeyForSelf(parentMessage);
    }

    public static Message createMockParentDeciderResponseMessage(ContextLogger logger, Message childMessage) {
        MessageStackEntry parentStackEntry = childMessage.getStack().get(childMessage.getStack().size() - 1);
        Message parentMessage = createMockDeciderResponseMessage(logger, new MessagePayload().withId(PARENT_RESPONSE_PAYLOAD_ID))
                .withS3MessageFile(parentStackEntry.getMessageProcessingId())
                .withStack(new ArrayList<>(childMessage.getStack()))
                .withMessageProcessingId(parentStackEntry.getMessageProcessingId())
                .withMessageProcessingStartedTime(parentStackEntry.getMessageProcessingStartedTime())
                .withMessageService(parentStackEntry.getMessageService())
                .withMessagePublishedTime(parentStackEntry.getMessagePublishedTime());
        parentMessage.getStack().get(childMessage.getStack().size() - 1).setMessageType(parentMessage.getMessageType());
        parentMessage.getS3Details().getChildList().add(MessageChildListEntry
                .convertToChildListEntry(childMessage).withContextVariables(new HashMap<>()));
        parentMessage.getContext().getHeaders().withDataspace(parentStackEntry.getDataspace())
                .getContext().setOwnerId(parentStackEntry.getOwnerId());
        return MessageKeyUtils.populateS3MessageKeyForSelf(parentMessage);
    }

    public static Message createMockDeciderMessage(ContextLogger logger) {
        return createMockDeciderMessage(logger, new MessagePayload().withId(MESSAGE_PAYLOAD_ID));
    }

    public static Message createMockTransactionMessage(ContextLogger logger) {
        return createMockDeciderMessage(logger, createTransactionPayload());
    }

    public static Message createMockDeciderMessage(ContextLogger logger, TLObject messagePayload) {
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("MockKey1", "MockValue1");
        contextVariables.put("MockKey2", "MockValue2");
        List<MessageStackEntry> stack = new ArrayList<>();
        MessageStackEntry entry = new MessageStackEntry().withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID)
                .withS3VersionId(VERSION_ID).withOriginatingTLRegion(CURRENT_TL_REGION);
        stack.add(entry);
        return RequestMessageUtils.createRequestMessage(logger, DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE,
                        messagePayload, createMockHeadersInternalRequestHeader(), Optional.empty(), stack,
                        new MessageOptions().withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(PARENT_PARTITION_GROUP_NAME)), null, false,
                        entry.getMessageProcessingId()).blockingGet()
                .withContextVariables(contextVariables)
                .withS3VersionId(VERSION_ID)
                .withPublishedToPartitionGroup(DEFAULT_PARTITION_GROUP);
    }

    public static Message createMockDeciderMessage(ContextLogger logger, TLObject messagePayload,
                                                   String messageProcessingId) {
        return createMockDeciderMessage(logger, messagePayload).withMessageProcessingId(messageProcessingId);
    }

    public static Message createMockDeciderMessageWithTransactionObjectId(
            ContextLogger logger, TLObject messagePayload, boolean isPaused) {
        return createMockDeciderMessage(logger, messagePayload)
                .withTransactionObjectId("new transaction workflow (shiny)");
    }

    public static Message createMockDeciderResponseMessage(ContextLogger logger) {
        return createMockDeciderResponseMessage(logger, new MessagePayload()
                .withId(RESPONSE_PAYLOAD_ID));
    }

    public static Message createMockDeciderResponseMessage(ContextLogger logger, TLObject messagePayload) {
        List<MessageStackEntry> stack = new ArrayList<>();
        MessageStackEntry entry = new MessageStackEntry().withMessageProcessingId("top-id")
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID).withDataspace(DATASPACE)
                .withS3VersionId(VERSION_ID).withMessageProcessingStartedTime(MessageUtils.getTimeNow());
        stack.add(entry);
        stack.add(new MessageStackEntry().withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE)
                .withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID).withDataspace(DATASPACE)
                .withS3VersionId(VERSION_ID).withOriginatingTLRegion(CURRENT_TL_REGION)
                .withMessageProcessingStartedTime(MessageUtils.getTimeNow()));
        String messageProcessingId = "child-id";
        long messageProcessingStartedTime = MessageUtils.getTimeNow();
        return RequestMessageUtils.createResponseMessage(logger, DECIDER_RESPONSE_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, messagePayload, messageProcessingId, messageProcessingStartedTime,
                        createMockHeadersInternalRequestHeader(), new PartitionGroupConfiguration(), Optional.empty(),
                        stack, createMockDeciderMessage(logger).createMessageRequestDetailForSelf(),
                        MPFS3Helper.generateStaticS3KeyForV2Message(messageProcessingId, OWNER_ID, messageProcessingStartedTime,
                                DATASPACE), null, new MessageOptions(), new MessageRetrialConfiguration(),
                        stack.get(stack.size() - 1).getMessageProcessingId(), null)
                .map(message -> message.withDestinationTLRegion(CURRENT_TL_REGION)
                            .withOriginatingTLRegion(CURRENT_TL_REGION)
                            .withS3VersionId(VERSION_ID))
                .blockingGet();
    }

    public static Message createMockDeciderResponseMessage(ContextLogger logger, TLObject messagePayload,
                                                           String messageProcessingId) {
        return createMockDeciderResponseMessage(logger, messagePayload).withMessageProcessingId(messageProcessingId)
                .withS3MessageKey("mpf-system/" + MessageUtils.getGuidFirst2CharsFromId(messageProcessingId)
                        + "/dataspace=default/ownerid=00000000-0000-0000-0000-000000000000/" + messageProcessingId);
    }

    public static Message createMockDeciderResponseMessage(ContextLogger logger, Message requestMessage) {
        List<MessageStackEntry> stack = requestMessage.getStack();
        String messageProcessingId = requestMessage.getMessageProcessingId();
        long messageProcessingStartedTime = requestMessage.getMessageProcessingStartedTime();
        return RequestMessageUtils.createResponseMessage(logger, DECIDER_RESPONSE_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MessagePayload(), messageProcessingId,
                        messageProcessingStartedTime, createMockHeadersInternalRequestHeader(),
                        new PartitionGroupConfiguration(), Optional.empty(), stack,
                        requestMessage.createMessageRequestDetailForSelf(),
                        requestMessage.getS3MessageKey(), null, new MessageOptions(),
                        new MessageRetrialConfiguration(),
                        stack.get(stack.size() - 1).getMessageProcessingId(), null)
                .blockingGet();
    }

    public static Message createMockActivityMessage(ContextLogger logger) {
        return createMockActivityMessage(logger, new MessagePayload());
    }

    public static Message createMockActivityMessage(ContextLogger logger, MessagePayload messagePayload) {
        List<MessageStackEntry> stack = new ArrayList<>();
        MessageStackEntry entry = new MessageStackEntry().withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE)
                .withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID).withDataspace(DATASPACE)
                .withS3VersionId(VERSION_ID).withMessageProcessingStartedTime(MessageUtils.getTimeNow());
        stack.add(entry);
        HeadersInternalRequestHeaderV2 headers = createMockHeadersInternalRequestHeader();
        headers.getContext().setOwnerId(OWNER_ID_2);
        headers.setContextualOwner(OWNER_ID_2);
        headers.getContext().setAuthzToken(AUTHZ_TOKEN_2);
        return RequestMessageUtils.createRequestMessage(logger, ACTIVITY_MESSAGE_TYPE, ACTIVITY_MESSAGE_SERVICE,
                messagePayload, headers, Optional.empty(), stack,
                new MessageOptions(), null, false,
                stack.get(0).getMessageProcessingId())
                .map(message -> message.withS3VersionId(VERSION_ID))
                .blockingGet();
    }

    public static Message createMockActivityMultiRegionMessage(ContextLogger logger) {
        Message message = createMockActivityMessage(logger)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION);
        MessageUtils.getLatestMessageStackEntry(message).setOriginatingTLRegion(OTHER_REGION);
        return message;
    }

    public static Message createMockActivityMultiRegionResponseMessage(ContextLogger logger,
                                                                       String messageProcessingId) {
        Message message = createMockActivityResponseMessage(logger, messageProcessingId)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION);
        MessageUtils.getLatestMessageStackEntry(message).setOriginatingTLRegion(OTHER_REGION);
        return message;
    }

    public static Message createMockActivityOutboundMessage(Message requestMessage,
                                                            ForwardingOutboundMpfMessageV1 outboundMessagePayload,
                                                            ContextLogger logger) {
        return RequestMessageUtils.createOutboundMpfRequestMessage(
                requestMessage, outboundMessagePayload, logger, Optional.empty()
        ).map(message -> message.withS3VersionId(VERSION_ID))
                .blockingGet();
    }

    public static Message createMockActivityResponseMessage(ContextLogger logger, String messageProcessingId) {
        return createMockActivityResponseMessage(logger, messageProcessingId, new MessagePayload());
    }

    public static Message createMockActivityResponseMessage(ContextLogger logger, String messageProcessingId,
                                                            MessagePayload messagePayload) {
        List<MessageStackEntry> stack = new ArrayList<>();
        MessageStackEntry entry = new MessageStackEntry().withMessageProcessingId("id")
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE)
                .withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID).withDataspace(DATASPACE)
                .withS3VersionId(VERSION_ID);
        stack.add(entry);
        HeadersInternalRequestHeaderV2 headers = createMockHeadersInternalRequestHeader();
        headers.getContext().setOwnerId(OWNER_ID_2);
        headers.setContextualOwner(OWNER_ID_2);
        headers.getContext().setAuthzToken(AUTHZ_TOKEN_2);
        Message activityResponse = RequestMessageUtils.createRequestMessage(logger, ACTIVITY_RESPONSE_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, messagePayload, headers, Optional.empty(), stack, new MessageOptions(),
                        null, false, stack.get(stack.size() - 1).getMessageProcessingId())
                .blockingGet();
        activityResponse.setMessageProcessingId(messageProcessingId);
        return activityResponse;
    }

    public static Message createMockNotificationMessage(ContextLogger logger) {
        return createMockNotificationMessage(logger, new MessagePayload());
    }

    public static Message createMockNotificationMessage(ContextLogger logger, MessagePayload messagePayload) {
        return RequestMessageUtils.createRequestMessage(logger, FACT_MESSAGE_TYPE, FACT_MESSAGE_SERVICE,
                        messagePayload, createMockHeadersInternalRequestHeader(), Optional.empty(),
                        new MessageOptions().withRetrialConfiguration(new MessageRetrialConfiguration()
                                .withMaxRetryCount(2).withParkBackOffInSeconds(11))).blockingGet()
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.FACT)
                .withS3VersionId(VERSION_ID);
    }

    public static Message createMockNotificationMultiRegionMessage(
            ContextLogger logger, Message factMessage, ForwardingOutboundMpfMessageV1 payload) {
        return NotificationMessageUtils.createOutboundMpfFactMessage(
                payload, factMessage.getContext().getHeaders(), logger, Optional.empty(),
                new MessageRetrialConfiguration().withParkBackOffInSeconds(11).withMaxRetryCount(2),
                factMessage.getParentProcessingId()).blockingGet();
    }

    public static Message createMockMultiRegionResponseMessage(Message responseMessage) {
        responseMessage.withDestinationTLRegion(OTHER_REGION).withOriginatingTLRegion(CURRENT_TL_REGION);
        MessageUtils.getLatestMessageStackEntry(responseMessage).setOriginatingTLRegion(OTHER_REGION);
        return responseMessage;
    }

    public static Message createMockTimerMessage(ContextLogger logger, TLObject messagePayload) {
        return MessageTimerUtils.createTimerMessage(createMockHeadersInternalRequestHeader(), "unitTestTimer",
                FACT_MESSAGE_TYPE, messagePayload, 1000, 0, null, new MessageOptions(),logger)
                .blockingGet();
    }

    public static Message createMockTimerRequestMessage(ContextLogger logger, TLTimerMessageV2 timerMessageV2) {
        Message parentDecider = createMockDeciderMessage(logger);
        return MessageTimerUtils.validateAndCreateTimerMessages(Single.just(mock(TranslateClient.class)), List.of(timerMessageV2),
                        new MPFIntermediateMessageV2(parentDecider).withUpdatedHeader(parentDecider.getContext().getHeaders()),
                        false, logger, parentDecider.getMessageProcessingId())
                .blockingGet().get(0);
    }

    public static Message createMockTimerMessageError(ContextLogger logger, String payload, TranslateClient translateClient) {
        Message errorResponseMessage = createMockErrorMessage(logger).withPayload(payload);
        return MessageTimerUtils.createTimerMessageForReplay(new MPFIntermediateMessageV2(errorResponseMessage)
                        .withUpdatedHeader(errorResponseMessage.getContext().getHeaders())
                        .withContextLogger(logger),1000, false, translateClient, null)
                .blockingGet();
    }

    /**
     * Creates a clone of the given message without any recently added fields
     *
     * @param message Message to base the legacy message on.
     * @return Clone of the given message with null values for any recently added fields.
     */
    public static Message createMockLegacyMessage(Message message) {
        Message legacyMessage = message.clone()
                .withS3MessageKey(null);
        legacyMessage.getStack().forEach(messageStackEntry -> {
            messageStackEntry.setOwnerId(OWNER_ID);
            messageStackEntry.setApplicationOwnerId(null);
            messageStackEntry.setDataspace(DATASPACE);
            messageStackEntry.setS3VersionId(null);
        });
        legacyMessage.getContext().setPublishingOwnerId(null);
        legacyMessage.setS3VersionId(null);
        if (Objects.nonNull(legacyMessage.getS3Details())
                && Objects.nonNull(legacyMessage.getS3Details().getRequestDetails())) {
            legacyMessage.getS3Details().getRequestDetails().setRequestMessageContext(null);
            legacyMessage.getS3Details().getRequestDetails().setRequestPartitionGroupConfiguration(null);
        }
        return legacyMessage;
    }

    public static PartitionGroupConfiguration createMockPartitionGroupConfiguration() {
        return new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_NAME)
                .withPartitionKey(PARTITION_KEY)
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY)
                .withFailOnInvalidPartitionGroup(MOCK_FAIL_INVALID_PG);
    }

    public static TLDeciderReturnV2 createMockReturnWithDeciderResponse() {
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));
        return returnSuccess;
    }

    public static HeadersInternalRequestHeaderV2 createMockHeadersInternalRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withDataspace(DATASPACE)
                .withContext(new HeaderContextV2()
                        .withAppName(APP_NAME)
                        .withOwnerId(OWNER_ID)
                        .withEventId(EVENT_ID)
                        .withAuthzToken("a".repeat(100)))
                .withLicensePlate(LICENSE_PLATE)
                .withLocalizationCode(LOCALIZATION_CODE)
                .withPartnerNetworkNodeId(NETWORK_NODE_ID)
                .withContextualOwner(CONTEXTUAL_OWNER_ID)
                .withEnableTracing(false)
                .withServiceId(SERVICE_ID)
                .withStack(Map.ofEntries(Map.entry("0","header|Stack|Entry|0"),
                        Map.entry("1", "header|Stack|Entry|1"),
                        Map.entry("2", "header|Stack|Entry|2"),
                        Map.entry("3", "header|Stack|Entry|3"),
                        Map.entry("4", "header|Stack|Entry|4"),
                        Map.entry("5", "header|Stack|Entry|5"),
                        Map.entry("6", "header|Stack|Entry|6"),
                        Map.entry("7", "header|Stack|Entry|7"),
                        Map.entry("8", "header|Stack|Entry|8"),
                        Map.entry("9", "header|Stack|Entry|9"),
                        Map.entry("10", "header|Stack|Entry|10"),
                        Map.entry("11", "header|Stack|Entry|11"),
                        Map.entry("12", "header|Stack|Entry|12")));
    }

    public static MPFIntermediateMessageV2 updateIntermediateMessageHeadersForDecoupled(MPFIntermediateMessageV2 message) {
        String lp = "qwerty-qwertz-qzerty-zxcvb-azerty";
        Map<String, Object> stack = Map.ofEntries(
                Map.entry("0", "headerStackEntry0"),
                Map.entry("1", "headerStackEntry1"),
                Map.entry("2", "headerStackEntry2"),
                Map.entry("3", "headerStackEntry3"),
                Map.entry("4", "headerStackEntry4"),
                Map.entry("5", "headerStackEntry5"),
                Map.entry("6", "headerStackEntry6"),
                Map.entry("7", "headerStackEntry7"),
                Map.entry("8", "headerStackEntry8"),
                Map.entry("9", "headerStackEntry9"),
                Map.entry("10", "headerStackEntry10"),
                Map.entry("11", "headerStackEntry11"),
                Map.entry("12", "headerStackEntry12"));

        message.getUpdatedHeader().setLicensePlate(lp);
        message.getUpdatedHeader().setStack(stack);
        return message;
    }

    public static ResponseBytes<GetObjectResponse> createMockGetObjectResponse(String responseString,
                                                                               String versionId) {
        GetObjectResponse response = GetObjectResponse.builder().versionId(versionId).build();
        return ResponseBytes.fromByteArray(response, responseString.getBytes());
    }

    public static List<PresignedUrlTestClass> createMockTlObjectsWithPresignedUrls(int numObjects) {
        List<PresignedUrlTestClass> presignedUrlObjects = new ArrayList<>();
        for(int i = 0; i < numObjects; i++) {
            presignedUrlObjects.add(createMockTlObjectWithPresignedUrls("presignedUrl" + i));
        }
        return presignedUrlObjects;
    }

    public static PresignedUrlTestClass createMockTlObjectWithPresignedUrls(String presignedUrlValue) {
        NestedField nestedField = new NestedField()
                .withTestPresignedurl(presignedUrlValue)
                .withField2("value")
                .withAnotherPresignedUrl(presignedUrlValue)
                .withMacpresignedUrl(presignedUrlValue)
                .withUspresignedurl(presignedUrlValue);
        NestedField nestedField2 = new NestedField()
                .withTestPresignedurl(presignedUrlValue)
                .withField2("value")
                .withAnotherPresignedUrl(presignedUrlValue)
                .withMacpresignedUrl(presignedUrlValue)
                .withUspresignedurl(presignedUrlValue);
        NestedNoUrlField noUrlField = new NestedNoUrlField()
                .withName("name")
                .withAddress("address");
        TestData testData = new TestData()
                .withField1("fillerField")
                .withTestPRESIGNEDURL(presignedUrlValue)
                .withYourPresignedURL(presignedUrlValue)
                .withPresignedUrlNot("shouldn't appear")
                .withNestedField(nestedField)
                .withNestedField2(nestedField2)
                .withNestedNoUrlField(noUrlField)
                .withNestedFieldArray(getNestedFields(presignedUrlValue))
                .withDoubleNestedFieldArray(getDoubleNestedFieldArray(presignedUrlValue));

        return new PresignedUrlTestClass()
                .withData(testData)
                .withId("id")
                .withDmPresignedURL(presignedUrlValue)
                .withMypresignedurl(presignedUrlValue)
                .withWfpresignedUrl(presignedUrlValue)
                .withObjectType(PAYLOAD_SCHEMA_NAME);
    }

    private static List<NestedArrayField> getDoubleNestedFieldArray(String presignedUrlValue) {
        List<NestedArrayField> nestedArrayFields = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            nestedArrayFields.add(new NestedArrayField()
                    .withField2("field2")
                    .withNestedFields(getNestedFields(presignedUrlValue)));
        }
        return nestedArrayFields;
    }

    private static List<NestedField> getNestedFields(String presignedUrlValue) {
        List<NestedField> nestedFields = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            nestedFields.add(new NestedField()
                            .withTestPresignedurl(presignedUrlValue)
                            .withField2("value")
                            .withAnotherPresignedUrl(presignedUrlValue)
                            .withMacpresignedUrl(presignedUrlValue)
                            .withUspresignedurl(presignedUrlValue));
        }
        return nestedFields;
    }

    public static List<String> getPresignedUrlTestClassFieldNames() {
        return Stream.of("mypresignedurl", "wfpresignedUrl", "dmPresignedURL",
                        "data|testPRESIGNEDURL", "data|yourPresignedURL",
                        "data|nestedField|testPresignedUrl", "data|nestedField|anotherPresignedUrl",
                        "data|nestedField|macpresignedUrl", "data|nestedField|us_presignedurl",
                        "data|nestedField2|testPresignedUrl", "data|nestedField2|anotherPresignedUrl",
                        "data|nestedField2|macpresignedUrl", "data|nestedField2|us_presignedurl",
                        "data|nestedFieldArray|testPresignedUrl", "data|nestedFieldArray|anotherPresignedUrl",
                        "data|nestedFieldArray|macpresignedUrl", "data|nestedFieldArray|us_presignedurl",
                        "data|doubleNestedFieldArray|nestedFields|testPresignedUrl",
                        "data|doubleNestedFieldArray|nestedFields|anotherPresignedUrl",
                        "data|doubleNestedFieldArray|nestedFields|macpresignedUrl",
                        "data|doubleNestedFieldArray|nestedFields|us_presignedurl")
                .collect(Collectors.toList());
    }

    public static ForwardingOutboundMpfMessageV1 createMockOutboundAppS3MessagePayload(Message multiRegionMessage) {
        return new ForwardingOutboundMpfMessageV1()
                .withData(new com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withAppS3Message(Json.encode(multiRegionMessage).get()));
    }

    public static ForwardingOutboundMpfMessageV1 createMockOutboundPresignedFilePayload(Message multiRegionMessage,
                                                                                        MPFS3Helper mpfs3Helper) {
        String transferMessageUri = MessageKeyUtils.createS3TransferMessageKeyForSelf(multiRegionMessage);
        when(mpfs3Helper.getMPFMessageFromS3Transfer(eq(transferMessageUri), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(multiRegionMessage).get()));
        return new ForwardingOutboundMpfMessageV1()
                .withData(new com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withPresignedS3MessageFile(transferMessageUri));
    }

    public static MessageServiceManagerTimerMessagePayloadV5 decodeSubmitTimerPayloadV5(String encodedTimerPayload) {
        return Json.decodeValueRelaxed(encodedTimerPayload, MessageServiceManagerTimerMessagePayloadV5.class).get();
    }

    public static MessageServiceManagerTimerMessagePayloadV5 decodeSubmitTimerPayloadV5(Message message) {
        return Json.decodeValueRelaxed(message.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class).get();
    }

    public static TimerJsonData decodeTimerJsonBlob(String encodedJson) {
        return Json.decodeValueRelaxed(encodedJson, TimerJsonData.class).get();
    }

    public static ForwardingOutboundMpfMessageV1 decodeOutboundPayload(String encodedOutboundPayload) {
        return Json.decodeValueRelaxed(encodedOutboundPayload, ForwardingOutboundMpfMessageV1.class).get();
    }

    public static Message decodeOutboundAppS3Message(String encodedOutboundPayload) {
        return Json.decodeValueRelaxed(decodeOutboundPayload(encodedOutboundPayload).getData().getAppS3Message(),
                Message.class).get();
    }

    public static String decodeOutboundPresignedS3MessageFile(String encodedOutboundPayload) {
        return decodeOutboundPayload(encodedOutboundPayload).getData().getPresignedS3MessageFile();
    }

    public static List<KafkaOutboundMessageWrapper> getMockKafkaOutboundMessageWrappers(int numMessages) {
        List<KafkaOutboundMessageWrapper> messages = new ArrayList<>();
        IntStream.range(0, numMessages).forEach(ign -> messages.add(getMockKafkaOutboundMessageWrapper()));
        return messages;
    }

    private static KafkaOutboundMessageWrapper getMockKafkaOutboundMessageWrapper() {
        return KafkaOutboundMessageWrapper.builder()
                .withTopicName("topicName")
                .withKafkaMessageJson("kafkaMessageJson")
                .withMessageType("messageType")
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .build();
    }

    public static List<KafkaConsumerRecord<String, String>> getMockKafkaConsumerRecords(ContextLogger logger) {
        return getMockKafkaConsumerRecords(logger, null, null, null);
    }

    public static List<KafkaConsumerRecord<String, String>> getMockKafkaConsumerRecords(ContextLogger logger, String apiKey,
                                                                                        String apiSecret, String authZToken) {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2().withLicensePlate("licensePlate")
                .withApiTokenKey(apiKey)
                .withApiTokenSecret(apiSecret)
                .withContext(new HeaderContextV2().withAuthzToken(authZToken));
        MessageContext messageContext = new MessageContext().withHeaders(headers);
        String key = io.vertx.core.json.Json.encode(new PartitionGroupConfiguration());
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, 0L, key,
                io.vertx.core.json.Json.encode(createMockDeciderMessage(logger).withContext(messageContext)
                        .withTotalMessageSize(500L)));
        io.vertx.kafka.client.consumer.KafkaConsumerRecord<String, String> kafkaConsumerRecordImpl =
                new io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl<>(consumerRecord);

        KafkaConsumerRecord<String, String> kafkaConsumerRecord = new KafkaConsumerRecord<>(kafkaConsumerRecordImpl);

        return List.of(kafkaConsumerRecord);
    }

    public static List<KafkaConsumerRecord<String, String>> getMockKafkaConsumerRecordsWithReceiveCount(ContextLogger logger, String receiveCount) {
        String receiptHandle = "ReceiptHandle";
        String messageId = "MessageID:" + uuid();
        return getMockKafkaConsumerRecords(logger).stream()
                .peek(record -> {
                    Headers headers = record.getDelegate().record().headers();
                    headers.add(INITIAL_DELAY_HEADER, "2".getBytes(StandardCharsets.UTF_8));
                    headers.add(QUEUE_URL_HEADER, "queueUrl".getBytes(StandardCharsets.UTF_8));
                    headers.add(RECEIPT_HANDLE_HEADER, receiptHandle.getBytes());
                    headers.add(MESSAGE_ID_HEADER, messageId.getBytes());
                    headers.add(RECEIVE_COUNT_HEADER, receiveCount.getBytes());
                }).collect(Collectors.toList());
    }

    public static KafkaConsumerRecord<String, String> getKafkaConsumerRecord(String topic, int partition) {
        return getMessageHolder(topic, partition).getConsumerRecord();
    }

    public static KafkaConsumerRecord<String, String> getKafkaConsumerRecord(String topic, int partition, long offset) {
        return getMessageHolder(topic, partition, offset).getConsumerRecord();
    }

    public static MessageHolder getMessageHolder(String topic, int partition) {
        return getMessageHolder(topic, partition, 0L);
    }

    public static MessageHolder getMessageHolder(String topic, int partition, long offset) {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(topic, partition, offset, "{}", "{}");
        KafkaConsumerRecordImpl<String, String> kc = new KafkaConsumerRecordImpl<>(consumerRecord);
        return new MessageHolder(new KafkaConsumerRecord<>(kc));
    }

    public static KafkaConsumerRecord<String, String> getConsumerRecord(String topic, int partition, long offset,
                                                 boolean isSqsMessage, boolean wasMessageSentToSqs) {
        return getMessageHolder(topic, partition, offset, isSqsMessage, wasMessageSentToSqs).getConsumerRecord();
    }


    public static KafkaConsumerRecord<String, String> getConsumerRecord(String topic, int partition) {
        return getMessageHolder(topic, partition).getConsumerRecord();
    }

    public static MessageHolder getMessageHolder(String topic, int partition, long offset,
                                                 boolean isSqsMessage, boolean wasMessageSentToSqs) {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(topic, partition, offset, "{}", "{}");
        KafkaConsumerRecordImpl<String, String> kc = new KafkaConsumerRecordImpl<>(consumerRecord);
        KafkaConsumerRecord<String, String> record = new KafkaConsumerRecord<>(kc);
        if (isSqsMessage) {
            record.getDelegate().record().headers().add(RECEIPT_HANDLE_HEADER, "receiptHandle".getBytes());
        }
        if (wasMessageSentToSqs) {
            record.getDelegate().record().headers().add(S3_EXCEPTION_ENCOUNTERED_HEADER, Boolean.TRUE.toString().getBytes());
        }
        return new MessageHolder(record);
    }

    public static KafkaConsumerRecord<String, String> getKafkaConsumerRecordWithMessageSize(String topic, int partition, long messageSize) {
        return getMessageHolderWithMessageSize(topic, partition, 0L, messageSize).getConsumerRecord();
    }

    public static MessageHolder getMessageHolderWithMessageSize(String topic, int partition, long offset, long messageSize) {
        MessageHolder holder = getMessageHolder(topic, partition, offset);
        holder.getConsumerRecord().getDelegate().record().headers().add(SizeBasedWorkQueueManager.MPF_TOTAL_MESSAGE_SIZE_HEADER, String.valueOf(messageSize).getBytes(StandardCharsets.UTF_8));
        return holder;
    }

    public static Try<JsonObject> getTransactionWorkflowObject() {
        return JsonObject.fromJson(TWR_TEST_JSON);
    }

    public static Try<JsonObject> getTransactionWorkflowObjectHavingErrorMessage() {
        return JsonObject.fromJson(TWR_TEST_WITH_JSON_ERROR_MESSAGE);
    }

    public static final String TRANSACTION_SCHEMA = "{\n" +
            "  \"$schema\" : \"http://json-schema.org/draft-04/schema#\",\n" +
            "  \"type\" : \"object\",\n" +
            "  \"schemaType\" : \"TLDB\",\n" +
            "  \"typeOfSchema\" : \"type\",\n" +
            "  \"id\" : \"test-workflow-js:testDocumentJs\",\n" +
            "  \"schemaId\" : \"masterSchema\",\n" +
            "  \"schemaVersion\" : 1,\n" +
            "  \"dataVersion\" : 1,\n" +
            "  \"objectTypeSchemaVersion\" : 1,\n" +
            "  \"objectTypeSchemaSubversion\" : 1730472478430,\n" +
            "  \"objectType\" : \"test-workflow:tlqeStaticBaseTransactionDocument\",\n" +
            "  \"javaInterfaces\" : [ \"com.tracelink.dnp.api.TLObject\" ],\n" +
            "  \"display\" : {\n" +
            "    \"name\" : \"TLQE Static Base Transaction Workflow Test Document\",\n" +
            "    \"description\" : \"TLQE Static Base Transaction Workflow Test Document\",\n" +
            "    \"icon\" : \"\"\n" +
            "  },\n" +
            "  \"definitions\" : {\n" +
            "    \"dateTimeType\" : {\n" +
            "      \"$id\" : \"#dateTimeType\",\n" +
            "      \"type\" : \"integer\",\n" +
            "      \"format\" : \"utc-millisec\",\n" +
            "      \"description\" : \"date created in Epoch time format\"\n" +
            "    },\n" +
            "    \"displayAttributesType\" : {\n" +
            "      \"$id\" : \"#displayAttributesType\",\n" +
            "      \"javaType\" : \"com.tracelink.metadata.model.TLDisplayAttributesV1\",\n" +
            "      \"type\" : \"object\",\n" +
            "      \"properties\" : {\n" +
            "        \"name\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"description\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"icon\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        }\n" +
            "      },\n" +
            "      \"required\" : [ \"name\" ],\n" +
            "      \"additionalProperties\" : false\n" +
            "    },\n" +
            "    \"transactionDetails\" : {\n" +
            "      \"type\" : \"object\",\n" +
            "      \"properties\" : {\n" +
            "        \"processStatus\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"pausedMessageProcessingId\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"messageService\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"baseTransitionPostAction\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"customTransitionPostAction\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"transitionPostActionStatus\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"errorMessage\" : {\n" +
            "          \"type\" : \"string\"\n" +
            "        },\n" +
            "        \"isResponseSent\" : {\n" +
            "          \"type\" : \"boolean\"\n" +
            "        }\n" +
            "      },\n" +
            "      \"required\" : [ \"processStatus\" ],\n" +
            "      \"additionalProperties\" : false\n" +
            "    },\n" +
            "    \"data\" : {\n" +
            "      \"type\" : \"object\",\n" +
            "      \"properties\" : {},\n" +
            "      \"required\" : []\n" +
            "    },\n" +
            "    \"testPersonTypeDefinition\" : {},\n" +
            "    \"tlqeqaworkflowtestpersonTypeDefinition\" : {},\n" +
            "    \"testFieldTypeDefinition\" : {},\n" +
            "    \"tlqeqaworkflowtestapproverTypeDefinition\" : {}\n" +
            "  },\n" +
            "  \"properties\" : {},\n" +
            "  \"required\" : [],\n" +
            "  \"indexes\" : []\n" +
            "}";

    public static final String TWR_TEST_JSON = "{    \n" +
            "\t\t\"id\": \"eff65b36-4d15-4b1f-ad35-fc6e0948fdf9\",\n" +
            "\t\t\"dataVersion\": 1,\n" +
            "\t\t\"ownerId\": \"b2db5557-41c8-499a-90a3-6736294a2e18\",\n" +
            "\t\t\"objectType\": \"test-workflow-js:testDocumentJs\",\n" +
            "\t\t\"currentBaseState\": \"new\",\n" +
            "\t\t\"currentSubState\": \"newsub1\",\n" +
            "\t\t\"transactionDetails\": {\n" +
            "\t\t\t\"processStatus\": \"ACTIVE\",\n" +
            "\t\t\t\"pausedMessageProcessingId\": null,\n" +
            "\t\t\t\"messageService\": \"test-workflow-js:automaticJsWorkflows\",\n" +
            "\t\t\t\"baseTransitionPostAction\": \"test-workflow-js:created-processing-js-BTPA:v1|test-workflow-js:automaticJsWorkflowsActivity\",\n" +
            "\t\t\t\"customTransitionPostAction\": \"original,null:new,newsub1\",\n" +
            "\t\t\t\"transactionProcessingStartTime\": 1000,\n" +
            "\t\t\t\"isResponseSent\": false,\n" +
            "\t\t\t\"transactionProcessingDuration\": 200\n" +
            "\t\t},\n" +
            "\t\t\"schemaId\": \"test-workflow-js:testDocumentJs\",\n" +
            "\t\t\"lastUpdatedByUserId\": \"ea8d8950-f922-11ea-a12a-0242ac110009\",\n" +
            "\t\t\"contextualOwnerId\": \"b2db5557-41c8-499a-90a3-6736294a2e18\",\n" +
            "\t\t\"lastUpdatedDateTime\": 1694449196617,\n" +
            "\t\t\"creationDateTime\": 1694449196617,\n" +
            "\t\t\"createdByUserId\": \"ea8d8950-f922-11ea-a12a-0242ac110009\",\n" +
            "\t\t\"schemaVersion\": 1,\n" +
            "\t\t\"data\": {\n" +
            "\t\t\t\"testDocumentTitle\": \"Doc20\",\n" +
            "\t\t\t\"testDocumentName\": \"test\",\n" +
            "\t\t\t\"testDocumentType\": \"hld\",\n" +
            "\t\t\t\"testDocumentFields\": [\n" +
            "\t\t\t\t{\n" +
            "\t\t\t\t\t\"testFieldImageUrl\": \"field1\",\n" +
            "\t\t\t\t\t\"testFieldTitle\": \"Title One\",\n" +
            "\t\t\t\t\t\"testFieldDescription\": \"field1 description\"\n" +
            "\t\t\t\t},\n" +
            "\t\t\t\t{\n" +
            "\t\t\t\t\t\"testFieldImageUrl\": \"field2\",\n" +
            "\t\t\t\t\t\"testFieldTitle\": \"Title two\",\n" +
            "\t\t\t\t\t\"testFieldDescription\": \"field2 description\"\n" +
            "\t\t\t\t}\n" +
            "\t\t\t],\n" +
            "\t\t\t\"testDocumentAuthor\": {\n" +
            "\t\t\t\t\"testPersonName\": \"Author1\",\n" +
            "\t\t\t\t\"testPersonEmail\": \"\"\n" +
            "\t\t\t}\n" +
            "\t\t}\n" +
            "}";

    public static final String TWR_TEST_WITH_JSON_ERROR_MESSAGE = "{    \n" +
            "\t\t\"id\": \"eff65b36-4d15-4b1f-ad35-fc6e0948fdf9\",\n" +
            "\t\t\"dataVersion\": 1,\n" +
            "\t\t\"ownerId\": \"b2db5557-41c8-499a-90a3-6736294a2e18\",\n" +
            "\t\t\"objectType\": \"test-workflow-js:testDocumentJs\",\n" +
            "\t\t\"currentBaseState\": \"new\",\n" +
            "\t\t\"currentSubState\": \"newsub1\",\n" +
            "\t\t\"transactionDetails\": {\n" +
            "\t\t\t\"processStatus\": \"ACTIVE\",\n" +
            "\t\t\t\"pausedMessageProcessingId\": null,\n" +
            "\t\t\t\"messageService\": \"test-workflow-js:automaticJsWorkflows\",\n" +
            "\t\t\t\"baseTransitionPostAction\": \"test-workflow-js:created-processing-js-BTPA:v1|test-workflow-js:automaticJsWorkflowsActivity\",\n" +
            "\t\t\t\"customTransitionPostAction\": \"original,null:new,newsub1\",\n" +
            "\t\t\t\"errorMessage\": \"[license-plate] [errorDetails]\"\n"+
            "\t\t},\n" +
            "\t\t\"schemaId\": \"test-workflow-js:testDocumentJs\",\n" +
            "\t\t\"lastUpdatedByUserId\": \"ea8d8950-f922-11ea-a12a-0242ac110009\",\n" +
            "\t\t\"contextualOwnerId\": \"b2db5557-41c8-499a-90a3-6736294a2e18\",\n" +
            "\t\t\"lastUpdatedDateTime\": 1694449196617,\n" +
            "\t\t\"creationDateTime\": 1694449196617,\n" +
            "\t\t\"createdByUserId\": \"ea8d8950-f922-11ea-a12a-0242ac110009\",\n" +
            "\t\t\"schemaVersion\": 1,\n" +
            "\t\t\"data\": {\n" +
            "\t\t\t\"testDocumentTitle\": \"Doc20\",\n" +
            "\t\t\t\"testDocumentName\": \"test\",\n" +
            "\t\t\t\"testDocumentType\": \"hld\",\n" +
            "\t\t\t\"testDocumentFields\": [\n" +
            "\t\t\t\t{\n" +
            "\t\t\t\t\t\"testFieldImageUrl\": \"field1\",\n" +
            "\t\t\t\t\t\"testFieldTitle\": \"Title One\",\n" +
            "\t\t\t\t\t\"testFieldDescription\": \"field1 description\"\n" +
            "\t\t\t\t},\n" +
            "\t\t\t\t{\n" +
            "\t\t\t\t\t\"testFieldImageUrl\": \"field2\",\n" +
            "\t\t\t\t\t\"testFieldTitle\": \"Title two\",\n" +
            "\t\t\t\t\t\"testFieldDescription\": \"field2 description\"\n" +
            "\t\t\t\t}\n" +
            "\t\t\t],\n" +
            "\t\t\t\"testDocumentAuthor\": {\n" +
            "\t\t\t\t\"testPersonName\": \"Author1\",\n" +
            "\t\t\t\t\"testPersonEmail\": \"\"\n" +
            "\t\t\t}\n" +
            "\t\t}\n" +
            "}";

    public static String getTransactionObjectId() {
        String guid = Guid.type1();
        String objectSchema = "objectType=test-workflow-js:testDocumentJs";
        return String.join("/", "tracelink_twf", StringUtils.substring(guid, 0, 2), objectSchema, guid);
    }
}
