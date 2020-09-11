/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import io.vertx.kafka.client.producer.RecordMetadata;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Base Test class for MPF Test classes that share common helper methods, configs and constants.
 *
 * Create 08JUL2020
 * @author jlaske
 */
public class MPFBaseTest {
    protected static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    protected static final String MOCK_MODULE_NAME = "ammodule";
    protected static final String MOCK_PROVIDER = "tracelink";
    protected static final String MOCK_BUILD_NAME = "ambuild";
    protected static final String MOCK_APPLICATION_NAME = "application-manager";

    protected static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    protected static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    protected static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    protected static final String MOCK_INITIAL_OWNER = "prometheus";

    protected static final String MESSAGE_SERVICE = "application-manager:messageService1";
    protected static final String MESSAGE_TYPE = "application-manager:messageType1:v1";
    protected static final String PAYLOAD_SCHEMA_NAME = "application-manager:fetchAppMessageInfoResponse:v1";

    protected static final String DATASPACE = "dataspace";
    protected static final String APP_NAME = "app-name";
    protected static final String LICENSE_PLATE = "licensePlate";
    protected static final String LOCALIZATION_CODE = "localizationCode";
    protected static final String OWNER_ID = "ownerId";
    protected static final String NETWORK_NODE_ID = "networkNodeId";
    protected static final String MOCK_S3_OBJECT_ID = "mockS3ObjectId";
    protected static final String MOCK_S3_OBJECT_VERSION = "mockS3ObjectVersion";
    protected static final String AUTHZ_TOKEN = "authzToken";
    protected static final String PUBLISHER = "publisher";
    protected static final String EVENT_ID = "eventId";
    protected static final String PAYLOAD_URI = "payloadUri";
    protected static final long TIMESTAMP = 1000l;
    protected static final String EVENT_NAME = "eventName";
    protected static final String CORRELATION_ID = "correlationId";
    protected static final String FROM_METHOD = "fromMethod";
    protected static final boolean IS_MOCK = true;
    protected static final String DEAD_LETTER_QUEUE = "deadLetterQueue";
    protected static final String PROVIDER = "provider";
    protected static final String APPLICATION_TYPE = "applicationType";
    protected static final String TOPIC = "topic";
    protected static final String MESSAGE_PIPELINE_NAME = "messagePipelineName";
    protected static final int MAX_MESSAGE_PROCESSING_TIME_IN_MINS = 5;
    protected static final int CONSUMER_MAX_POLL_RECORDS = 100;
    protected static final int CONSUMER_POLL_INTERVAL_MS = 5000;
    protected static final int NUMBER_OF_CONSUMERS = 2;
    protected static final boolean IS_DELETED = false;
    protected static final String OBJECT_TYPE_ID = "objectTypeId";
    protected static final String PUBLIC = "public";
    protected static final int MESSAGE_TYPE_VERSION = 1;
    protected static final String MESSAGE_SERVICE_TYPE = "messageServiceType";
    protected static final String AWS_SERVICE_EXCEPTION = "AwsServiceException thrown";
    protected static final String CONSUMER_GROUP_NAME = "ConsumerGroupName";
    protected static final int PARTITION = 0;
    protected static final String KEY = "key";
    protected static final String KAFKA_ERROR_THROWN = "Kafka error thrown";
    protected static final long CONSUMED_TIME = 1L;
    protected static final long PROCESS_TIME = 1L;
    protected static final long PUBLISH_TIME = 1L;
    protected static final String MPF_DELIMITER = ":";
    protected static final String MPF_DEFAULT_DECIDER_NOTATION = ":*";
    protected static String messageProcessingId = "123456789";
    protected int historySize = 2;
    protected int stackSize = 2;
    protected static final String PAYLOAD = "{\n"
            + "  \"$schema\" : \"http://json-schema.org/draft-04/schema#\",\n"
            + "  \"title\" : \"analytics:browse-analyticsTransactionIdentifierType-response:v1\",\n"
            + "  \"type\" : \"object\",\n"
            + "  \"javaInterfaces\" : [ \"com.tracelink.dnp.api.TLObject\" ],\n"
            + "  \"properties\" : {\n"
            + "    \"result\" : {\n"
            + "      \"title\" : \"Result\",\n"
            + "      \"description\" : \"String result\",\n"
            + "      \"type\" : \"string\"\n"
            + "    }\n"
            + "  },\n"
            + "  \"required\" : [ \"result\" ]\n"
            + "}";

    protected static final String kafkaMessageInternal = "{\n"
            + "\"s3ObjectId\": \"123\",\n"
            + "\"s3ObjectVersion\": \"v1\",\n"
            + "\"mpfHeaderInternal\": {\n"
            + "        \"inputMessageType\": \"mpf-test:lot-number-request-messageType:v1\",\n"
            + "        \"messageKeyId\": \"mpf-test:create-compliance-report-messageService-PROCESS-1592591603498\",\n"
            + "        \"messageClass\": \"REQUEST\",\n"
            + "        \"destinationMessageService\": \"mpf-test:lot-number-messageService\",\n"
            + "        \"payloadSchemaName\": \"brazil-compliance:complianceReport:v1\",\n"
            + "        \"publishTime\": 1592591604816,\n"
            + "        \"consumedTime\": 1592591604636,\n"
            + "        \"needSkip\": false\n"
            + "},\n"
            + "\"dnpMessageHeaderInternal\": {\n"
            + "        \"licensePlate\": \"8sHfmP\",\n"
            + "        \"localizationCode\": \"en\",\n"
            + "        \"ownerId\": \"prometheus\",\n"
            + "        \"networkNodeId\": null,\n"
            + "        \"appName\": \"mpf-test\",\n"
            + "        \"dataSpace\": \"default\"\n"
            + "}\n"
            + "}";

    /**************
     * Helper methods
     */

    protected static Map<String, Object> getMockDefaultConfigMap() {
        Map<String, Object> defaultConfigMap = new HashMap<>();
        Map<String, Object> moduleConfigMap = new HashMap<>();
        moduleConfigMap.put("s3bucket", MOCK_S3_BUCKET);
        moduleConfigMap.put("seedFilePath", MOCK_SEED_FILE_PATH);
        moduleConfigMap.put("initialOutboundDataSpace", MOCK_INITIAL_OUTBOUND_DATASPACE);
        moduleConfigMap.put("initialOwner", MOCK_INITIAL_OWNER);
        defaultConfigMap.put("deploymentId", MOCK_DEPLOYMENT_ID);
        defaultConfigMap.put("moduleName", MOCK_MODULE_NAME);
        defaultConfigMap.put("provider", MOCK_PROVIDER);
        defaultConfigMap.put("buildName", MOCK_BUILD_NAME);
        defaultConfigMap.put("appName", MOCK_APPLICATION_NAME);
        defaultConfigMap.put("moduleConfigMap", moduleConfigMap);
        return defaultConfigMap;
    }

    protected RecordMetadata getMockRecordMetadata() {
        RecordMetadata recordMetadata = new RecordMetadata();
        recordMetadata.setPartition(0);
        recordMetadata.setOffset(0);
        recordMetadata.setTopic(TOPIC);
        recordMetadata.setTimestamp(0);
        recordMetadata.setChecksum(0);
        return recordMetadata;
    }

    protected MessageType getMockMessageType() {
        MessageType messageType = new MessageType()
                .withMessageTypeFqn(MESSAGE_TYPE)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME)
                .withDefaultTopicFqn(TOPIC)
                .withMessageTypeVersion(MESSAGE_TYPE_VERSION)
                .withObjectTypeId(OBJECT_TYPE_ID)
                .withIsDeleted(IS_DELETED)
                .withReadAccess(PUBLIC)
                .withWriteAccess(PUBLIC);
        return messageType;
    }

    protected MessageService getMockMessageService() {
        MessageService messageService = new MessageService()
                .withMessageServiceFqn(MESSAGE_SERVICE)
                .withMessageServiceType(MESSAGE_SERVICE_TYPE)
                .withMessagePipeLineFqn(MESSAGE_PIPELINE_NAME)
                .withApplicationName(APP_NAME)
                .withDefaultTopicFqn(TOPIC)
                .withReadAccess(PUBLIC)
                .withWriteAccess(PUBLIC)
                .withIsDeleted(IS_DELETED);
        return messageService;
    }

    protected AppMessageInfo getMockAppMessageInfo(){
        List<MessagePipeline> messagePipelines = new ArrayList<>();
        messagePipelines.add(getMockMessagePipeline());

        AppMessageInfo appMessageInfo = new AppMessageInfo()
                .withMessagePipelineList(messagePipelines)
                .withApplicationName(APP_NAME)
                .withDeadLetterQueue(DEAD_LETTER_QUEUE)
                .withProvider(PROVIDER)
                .withApplicationType(APPLICATION_TYPE);
        return appMessageInfo;
    }

    protected MessagePipeline getMockMessagePipeline() {
        List<String> topicsList = new ArrayList<>();
        topicsList.add(TOPIC);
        MessagePipeline messagePipeline = new MessagePipeline()
                .withMessagePipelineName(MESSAGE_PIPELINE_NAME)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withNumberOfConsumers(NUMBER_OF_CONSUMERS)
                .withTopicsToPoll(topicsList)
                .withIsDeleted(IS_DELETED);
        return messagePipeline;
    }

    protected HeadersInternalRequestHeaderV2 createMockHeadersInternalRequestHeaderV2() {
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
        return headersInternalRequestHeaderV2;
    }

    protected MPFKafkaMessageInternal createMockMPFKafkaMessageInternal() {
        MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createMockDNPMessageHeaderInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setS3ObjectId(MOCK_S3_OBJECT_ID);
        kafkaMessageInternal.setS3ObjectVersion(MOCK_S3_OBJECT_VERSION);
        kafkaMessageInternal.setMpfHeaderInternal(mpfHeaderInternal);
        kafkaMessageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);

        return kafkaMessageInternal;
    }

    protected MessageInternal createMockMessageInternal() {
        MPFContextInternal mpfContextInternal = createMockMPFContextInternal();
        MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createMockDNPMessageHeaderInternal();

        MessageInternal messageInternal = new MessageInternal();
        messageInternal.setMpfContextInternal(mpfContextInternal);
        messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
        messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
        messageInternal.setPayload(PAYLOAD);
        return messageInternal;
    }

    protected MPFContextInternal createMockMPFContextInternal() {
        MPFHistoryInternal mpfHistoryInternal = createMockMPFHistoryInternal();
        MPFStackInternal mpfStackInternal = createMockMPFStackInternal();

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMpfHistoryInternal(mpfHistoryInternal);
        mpfContextInternal.setMpfStackInternal(mpfStackInternal);
        mpfContextInternal.setMessageProcessingId(messageProcessingId);
        return mpfContextInternal;
    }

    protected MPFHistoryInternal createMockMPFHistoryInternal() {
        List<MPFHistoryEntryInternal> historyList = createMockMPFHistoryEntryInternalList();
        MPFHistoryInternal mpfHistoryInternal = new MPFHistoryInternal();
        mpfHistoryInternal.setHistory(historyList);
        return mpfHistoryInternal;
    }

    protected List<MPFHistoryEntryInternal> createMockMPFHistoryEntryInternalList() {

        List<MPFHistoryEntryInternal> historyList = new ArrayList<>();
        for(int i = 0; i < historySize; i++) {
            MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
            MPFHistoryEntryInternal mpfHistoryEntryInternal = new MPFHistoryEntryInternal();
            mpfHistoryEntryInternal.setMpfHeader(mpfHeaderInternal);
            mpfHistoryEntryInternal.setSequenceNumber(i + 1);
            mpfHistoryEntryInternal.setConsumedTime(CONSUMED_TIME);
            mpfHistoryEntryInternal.setProcessTime(PROCESS_TIME);
            mpfHistoryEntryInternal.setPublishTime(PUBLISH_TIME);
            historyList.add(mpfHistoryEntryInternal);
        }
        return historyList;
    }

    protected MPFStackInternal createMockMPFStackInternal() {
        List<MPFStackEntryInternal> stackInternalList = createMockMPFStackEntryInternalList();
        MPFStackInternal mpfStackInternal = new MPFStackInternal();
        mpfStackInternal.setStack(stackInternalList);
        return mpfStackInternal;
    }

    protected List<MPFStackEntryInternal> createMockMPFStackEntryInternalList() {

        List<MPFStackEntryInternal> stackEntryInternalList = new ArrayList<>();
        MPFStackEntryInternal mpfStackEntryInternal = new MPFStackEntryInternal();
        mpfStackEntryInternal.setMessageClass(MPFMessageClass.START_MESSAGE_PROCESSING);
        mpfStackEntryInternal.setSequenceNumber(1);
        mpfStackEntryInternal.setInputMessgeType(MESSAGE_TYPE);
        mpfStackEntryInternal.setReturnMessageService(MESSAGE_SERVICE);
        stackEntryInternalList.add(mpfStackEntryInternal);
        for(int i = 1; i < stackSize; i++) {
            mpfStackEntryInternal = new MPFStackEntryInternal();
            mpfStackEntryInternal.setMessageClass(MPFMessageClass.FACT);
            mpfStackEntryInternal.setSequenceNumber(i + 1);
            mpfStackEntryInternal.setInputMessgeType(MESSAGE_TYPE);
            mpfStackEntryInternal.setReturnMessageService(MESSAGE_SERVICE);
            stackEntryInternalList.add(mpfStackEntryInternal);
        }
        return stackEntryInternalList;
    }

    protected MPFHeaderInternal createMockMPFHeaderInternal() {
        MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
        mpfHeaderInternal.setMessageClass(MPFMessageClass.START_MESSAGE_PROCESSING);
        mpfHeaderInternal.setInputMessageType(MESSAGE_TYPE);
        mpfHeaderInternal.setMessageKeyId("1");
        mpfHeaderInternal.setDestinationMessageService(MESSAGE_SERVICE);
        mpfHeaderInternal.setPayloadSchemaName(PAYLOAD_SCHEMA_NAME);
        mpfHeaderInternal.setPublishTime(1l);
        mpfHeaderInternal.setNeedSkip(false);
        return mpfHeaderInternal;
    }

    protected DNPMessageHeaderInternal createMockDNPMessageHeaderInternal() {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = new DNPMessageHeaderInternal();
        dnpMessageHeaderInternal.setDataSpace(DATASPACE);
        dnpMessageHeaderInternal.setAppName(APP_NAME);
        dnpMessageHeaderInternal.setLicensePlate(LICENSE_PLATE);
        dnpMessageHeaderInternal.setLocalizationCode(LOCALIZATION_CODE);
        dnpMessageHeaderInternal.setOwnerId(OWNER_ID);
        dnpMessageHeaderInternal.setNetworkNodeId(NETWORK_NODE_ID);
        return dnpMessageHeaderInternal;
    }
}
