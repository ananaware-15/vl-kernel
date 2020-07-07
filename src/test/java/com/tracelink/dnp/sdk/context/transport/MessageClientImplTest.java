/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.Producer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

import static com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;
import static com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImplTest.KAFKA_ERROR_THROWN;
import static jdk.jshell.spi.ExecutionControl.NotImplementedException;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MessageClientRxImpl.
 *
 * Create 30JUN2020
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, MPFS3HelperImpl.class, MessageClientBase.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, Producer.class, Object.class})
public class MessageClientImplTest {

    private static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    private static final String MOCK_MODULE_NAME = "ammodule";
    private static final String MOCK_PROVIDER = "tracelink";
    private static final String MOCK_BUILD_NAME = "ambuild";
    private static final String MOCK_APPLICATION_NAME = "application-manager";

    private static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    private static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    private static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    private static final String MOCK_INITIAL_OWNER = "prometheus";

    public static final String MESSAGE_SERVICE = "application-manager:messageService1";
    public static final String MESSAGE_TYPE = "application-manager:messageType1:v1";
    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:objectType:v1";
    public static final String DATASPACE = "dataspace";
    public static final String APP_NAME = "app-name";
    public static final String LICENSE_PLATE = "licensePlate";
    public static final String LOCALIZATION_CODE = "localizationCode";
    public static final String OWNER_ID = "ownerId";
    public static final String NETWORK_NODE_ID = "networkNodeId";
    public static final String MOCK_S3_OBJECT_ID = "mockS3ObjectId";
    public static final String MOCK_S3_OBJECT_VERSION = "mockS3ObjectVersion";
    public static final String AUTHZ_TOKEN = "authzToken";
    public static final String PUBLISHER = "publisher";
    public static final String EVENT_ID = "eventId";
    public static final String PAYLOAD_URI = "payloadUri";
    public static final long TIMESTAMP = 1000l;
    public static final String EVENT_NAME = "eventName";
    public static final String CORRELATION_ID = "correlationId";
    public static final String FROM_METHOD = "fromMethod";
    public static final boolean IS_MOCK = true;
    public static final String DEAD_LETTER_QUEUE = "deadLetterQueue";
    public static final String PROVIDER = "provider";
    public static final String APPLICATION_TYPE = "applicationType";
    public static final String TOPIC = "topic";
    public static final String MESSAGE_PIPELINE_NAME = "messagePipelineName";
    public static final int MAX_MESSAGE_PROCESSING_TIME_IN_MINS = 5;
    public static final int CONSUMER_MAX_POLL_RECORDS = 100;
    public static final int CONSUMER_POLL_INTERVAL_MS = 5000;
    public static final int NUMBER_OF_CONSUMERS = 2;
    public static final boolean IS_DELETED = false;
    public static final String OBJECT_TYPE_ID = "objectTypeId";
    public static final String PUBLIC = "public";
    public static final int MESSAGE_TYPE_VERSION = 1;
    public static final String MESSAGE_SERVICE_TYPE = "messageServiceType";
    public static final String AWS_SERVICE_EXCEPTION = "AwsServiceException thrown";
    private static String messageProcessingId = "123456789";
    int historySize = 2;
    int stackSize = 2;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3HelperImpl;
    private static ProducerRegistry producerRegistry;
    private static KafkaProducer kafkaProducer;
    private static io.vertx.kafka.client.producer.KafkaProducer kafkaProducerDelegate;
    private static Producer producer;
    private static MessageClientImpl messageClient;
    private static MessageClientImpl spiedMessageClient;
    private static MPFConfigRetriever mpfConfigRetriever;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MessageClientImplTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MessageClientImplTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.fromConfig(config);
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        mpfs3HelperImpl = mock(MPFS3HelperImpl.class);
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class))).thenReturn(Single.just(createMockMPFKafkaMessageInternal()));
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class))).thenReturn(Single.just(createMockMessageInternal()));

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(kafkaProducer);
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(anyString())).thenReturn(Single.just(getMockAppMessageInfo()));
        when(mpfConfigRetriever.getConfigForMessageType(anyString())).thenReturn(Single.just(getMockMessageType()));
        when(mpfConfigRetriever.getConfigForMessageService(anyString())).thenReturn(Single.just(getMockMessageService()));

        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);

        messageClient = new MessageClientImpl(contextLogger, createMockHeadersInternalRequestHeaderV2(), moduleContext);
        spiedMessageClient = spy(messageClient);
    }

    @Test
    public void publishFactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.publishFact("someMessageType", tlObject)
                    .orElseThrow(e -> {
                        System.out.println("publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("publish fact succeeded.");
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }
        verify(kafkaProducer, times(1)).rxBeginTransaction();
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, times(1)).rxCommitTransaction();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void startMessageProcessingSuccessTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.startProcessing("someMessageType", tlObject, "someMessageService")
                    .orElseThrow(e -> {
                        System.out.println("start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("start message processing succeeded.");
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }

        verify(kafkaProducer, times(1)).rxBeginTransaction();
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, times(1)).rxCommitTransaction();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void publishFactS3FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class))).thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));
        try {
            spiedMessageClient.publishFact("someMessageType", tlObject)
                    .orElseThrow(e -> {
                        System.out.println("publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("publish fact succeeded.");
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }

        verify(kafkaProducer, times(1)).rxBeginTransaction();
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, times(0)).rxCommitTransaction();
        verify(kafkaProducer, times(1)).rxAbortTransaction();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void publishFactKafkaTransactionFailureTest() {
        TLObject tlObject = new HelloRequest();
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));
        try {
            spiedMessageClient.publishFact("someMessageType", tlObject)
                    .orElseThrow(e -> {
                        System.out.println("publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("publish fact succeeded.");
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }

        verify(kafkaProducer, times(1)).rxBeginTransaction();
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, times(0)).rxCommitTransaction();
        verify(kafkaProducer, times(1)).rxAbortTransaction();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void startMessageProcessingS3FailureTest() throws InterruptedException {
        TLObject tlObject = new HelloRequest();
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class))).thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));
//        doNothing().when(spiedMessageClient).wait();

        try {
            System.out.println("startMessageProcessingS3FailureTest: " + Thread.currentThread().getName());
            spiedMessageClient.startProcessing("someMessageType", tlObject, "someMessageService")
                    .orElseThrow(e -> {
                        System.out.println("start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("start message processing succeeded.");
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }

        verify(kafkaProducer, times(1)).rxBeginTransaction();
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, times(0)).rxCommitTransaction();
        verify(kafkaProducer, times(1)).rxAbortTransaction();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void startMessageProcessingKafkaTransactionFailureTest() throws InterruptedException {
        TLObject tlObject = new HelloRequest();
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));
//        doNothing().when(spiedMessageClient).wait();

        try {
            System.out.println("startMessageProcessingS3FailureTest: " + Thread.currentThread().getName());
            spiedMessageClient.startProcessing("someMessageType", tlObject, "someMessageService")
                    .orElseThrow(e -> {
                        System.out.println("start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("start message processing succeeded.");
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }

        verify(kafkaProducer, times(1)).rxBeginTransaction();
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, times(0)).rxCommitTransaction();
        verify(kafkaProducer, times(1)).rxAbortTransaction();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void multiRegionPublishFactSuccessTest() {
        TLObject tlObject = new HelloRequest();

        try {
            spiedMessageClient.publishFact("someMessageType", tlObject, "someEnvironment")
                    .orElseThrow(e -> {
                        System.out.println("multi region publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("multi region publish fact succeeded.");
        } catch (Throwable throwable) {
            assertTrue(throwable instanceof NotImplementedException);
            assertEquals(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED, throwable.getMessage());
        }
    }

    @Test
    public void multiRegionStartMessageProcessingSuccessTest() {
        TLObject tlObject = new HelloRequest();

        try {
            spiedMessageClient.startProcessing("someMessageType", tlObject, "someMessageService", "someEnvironment")
                    .orElseThrow(e -> {
                        System.out.println("multi region start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("multi region start message processing succeeded.");
        } catch (Throwable throwable) {
            assertTrue(throwable instanceof NotImplementedException);
            assertEquals(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED, throwable.getMessage());
        }
    }

    /**************
     * Helper methods
     */

    private static Map<String, Object> getMockDefaultConfigMap() {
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

    private RecordMetadata getMockRecordMetadata() {
        RecordMetadata recordMetadata = new RecordMetadata();
        recordMetadata.setPartition(0);
        recordMetadata.setOffset(0);
        recordMetadata.setTopic(TOPIC);
        recordMetadata.setTimestamp(0);
        recordMetadata.setChecksum(0);
        return recordMetadata;
    }

    private MessageType getMockMessageType() {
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

    private MessageService getMockMessageService() {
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

    private AppMessageInfo getMockAppMessageInfo(){

        getMockMessagePipeline();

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

    private MessagePipeline getMockMessagePipeline() {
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

    private HeadersInternalRequestHeaderV2 createMockHeadersInternalRequestHeaderV2() {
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

    private MPFKafkaMessageInternal createMockMPFKafkaMessageInternal() {
        MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createMockDNPMessageHeaderInternal();

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setS3ObjectId(MOCK_S3_OBJECT_ID);
        kafkaMessageInternal.setS3ObjectVersion(MOCK_S3_OBJECT_VERSION);
        kafkaMessageInternal.setMpfHeaderInternal(mpfHeaderInternal);
        kafkaMessageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);

        return kafkaMessageInternal;
    }

    private MessageInternal createMockMessageInternal() {
        MPFContextInternal mpfContextInternal = createMockMPFContextInternal();
        MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createMockDNPMessageHeaderInternal();

        MessageInternal messageInternal = new MessageInternal();
        messageInternal.setMpfContextInternal(mpfContextInternal);
        messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
        messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
        messageInternal.setPayload("{\n"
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
                + "}");
        return messageInternal;
    }

    private MPFContextInternal createMockMPFContextInternal() {
        MPFHistoryInternal mpfHistoryInternal = createMockMPFHistoryInternal();
        MPFStackInternal mpfStackInternal = createMockMPFStackInternal();

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMpfHistoryInternal(mpfHistoryInternal);
        mpfContextInternal.setMpfStackInternal(mpfStackInternal);
        mpfContextInternal.setMessageProcessingId(messageProcessingId);
        return mpfContextInternal;
    }

    private MPFHistoryInternal createMockMPFHistoryInternal() {
        List<MPFHistoryEntryInternal> historyList = createMockMPFHistoryEntryInternalList();
        MPFHistoryInternal mpfHistoryInternal = new MPFHistoryInternal();
        mpfHistoryInternal.setHistory(historyList);
        return mpfHistoryInternal;
    }

    private List<MPFHistoryEntryInternal> createMockMPFHistoryEntryInternalList() {

        List<MPFHistoryEntryInternal> historyList = new ArrayList<>();
        for(int i = 0; i < historySize; i++) {
            MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
            MPFHistoryEntryInternal mpfHistoryEntryInternal = new MPFHistoryEntryInternal();
            mpfHistoryEntryInternal.setMpfHeader(mpfHeaderInternal);
            mpfHistoryEntryInternal.setSequenceNumber(i + 1);
            mpfHistoryEntryInternal.setConsumedTime(1l);
            mpfHistoryEntryInternal.setProcessTime(1l);
            mpfHistoryEntryInternal.setPublishTime(1l);
            historyList.add(mpfHistoryEntryInternal);
        }
        return historyList;
    }

    private MPFStackInternal createMockMPFStackInternal() {
        List<MPFStackEntryInternal> stackInternalList = createMockMPFStackEntryInternalList();
        MPFStackInternal mpfStackInternal = new MPFStackInternal();
        mpfStackInternal.setStack(stackInternalList);
        return mpfStackInternal;
    }

    private List<MPFStackEntryInternal> createMockMPFStackEntryInternalList() {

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

    private MPFHeaderInternal createMockMPFHeaderInternal() {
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

    private DNPMessageHeaderInternal createMockDNPMessageHeaderInternal() {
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

