/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.AwsHubRx;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

//import io.vertx.core.json.JsonObject;

/**
 * Test class for MPFConsumer.
 *
 * Create 30JUN2020
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, MPFS3HelperImpl.class, MPFConsumer.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, WorldviewClientRxImpl.class,
        TLDBClientsRxCache.class, AwsHubRx.class, ClassLoader.class,
        KafkaProducer.class, KafkaConsumer.class, Producer.class, PrefixLookupRegistry.class})
public class MPFConsumerTest {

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
//    TLObject tlObject = new HelloRequest();
//    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:objectType:v1";
//    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:helloRequest:v1";
    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:fetchAppMessageInfoResponse:v1";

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
    public static final String CONSUMER_GROUP_NAME = "ConsumerGroupName";
    public static final int PARTITION = 0;
    public static final String KEY = "key";
    public static final String VALUE = "value";
    public static final String PAYLOAD = "{\n"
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
    public static final String KAFKA_ERROR_THROWN = "Kafka error thrown";
    private static String messageProcessingId = "123456789";
    int historySize = 2;
    int stackSize = 2;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3HelperImpl;
    private static MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry;
    private static MPFConfigRetriever mpfConfigRetriever;

    private static ProducerRegistry producerRegistry;
    private static PrefixLookupRegistry prefixLookupRegistry;
    private static PrefixLookupManager prefixLookupManager;
    private static TLDecidersRepo decidersRepo;
    private static DnpDeciderProcessorRx deciderRx;
    private static TLDeciderMessageHandlerRx messageHandlerRx;
    private static WorldviewClientRxImpl worldviewClientRxImpl;
    private static WorldviewClientRxImpl.WALRxClientBuilder walRxClientBuilder;
    private static TLDBClientsRxCache tldbClientsRxCache;
    private static TLDBClientRx tldbClientRx;
    private static S3ClientRx s3ClientRx;
    private static AwsHubRx awsHubRx;

    private static KafkaConsumer kafkaConsumer;
    private static KafkaProducer kafkaProducer;
    private static io.vertx.kafka.client.producer.KafkaProducer kafkaProducerDelegate;
    private static Producer producer;
    private static MPFConsumer mpfConsumer;
    private static MPFConsumer spiedMpfConsumer;

    private static ClassLoader classLoader;

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext, TLObject payload) {
            System.out.println("processMessage.");

            return null;
        }
    }

    public static class DeciderTestProcessor extends DnpDeciderProcessorRx {

        String name;
        public DeciderTestProcessor(Vertx vertx, ExecutorService threadPool, JsonObject moduleConfig, ModuleContext moduleContext, String licensePlate, String name) {
            super(vertx, threadPool, moduleConfig, moduleContext, new TLDeciderTest(), licensePlate);
            this.name = name;
        }

//        @Override
//        protected Try<TLMessageHandler> getAnnotationInformation() {
//            messageHandlerRx
//            return messageHandlerRx;
//        }

        @Override
        protected Single<TLDeciderMessageReturn> handleMessage(MPFIntermidateMessage intermidateMessage) {
            System.out.println("DeciderTestProcessor.handleMessage.");
            TLFactMessage factMessage =  new TLFactMessage();
            factMessage.setMessageType(MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());
            List<TLFactMessage> facts = new ArrayList<>();
            facts.add(factMessage);
            TLDeciderMessage deciderMessage = new TLEndProcessingMessage();
            deciderMessage.setMessageType(MESSAGE_TYPE);
            deciderMessage.setMessageService(MESSAGE_SERVICE);
            deciderMessage.setPayload(new HelloResponse());
            TLDeciderMessageReturnSuccess deciderMessageReturn = new TLDeciderMessageReturnSuccess();
            deciderMessageReturn.setFacts(facts);
            deciderMessageReturn.setDeciderMessage(deciderMessage);
            return Single.just(deciderMessageReturn);
//            return null;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public String getFQN() {
            return name;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFConsumerTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

//        messageHandlerRx = mock(TLDeciderMessageHandlerRx.class);
//        when(messageHandlerRx.processMessage(
//                any(DnpContextRx.class), any(MPFContext.class), any(TLObject.class)))
//                .thenReturn(Single.just(getMockDeciderReturn()));

//        deciderRx = Mockito.mock(DnpDeciderProcessorRx.class);
//        when(deciderRx.processMessage(any(MPFIntermidateMessage.class))).thenReturn(Single.just(getMockListOfInternalMessages()));

//        Mockito.when(deciderRx.getFQN()).thenReturn("decider-processor-rx");

//        TLContext tlContext = Mockito.mock(TLContext.class);
        Vertx vertx = Vertx.vertx();

//        MPFConfigRetrieverRegistry.getInstance().init(vertx);

        decidersRepo = TLDecidersRepo.getInstance();
        ExecutorService threadPool = Executors.newFixedThreadPool(1);
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        JsonObject moduleConfig = new JsonObject(moduleContext.getConfigMap());

        DnpBaseDeciderProcessor dnpBaseDeciderProcessor1 =
                new MPFConsumerTest.DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, LICENSE_PLATE, "prefixapplication-manager:messageService1:application-manager:messageType1:v1");
        DnpBaseDeciderProcessor dnpBaseDeciderProcessor2 =
                new MPFConsumerTest.DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, LICENSE_PLATE, "prefixapplication-manager:messageService1:*");

        decidersRepo.addDecider(dnpBaseDeciderProcessor1);
        decidersRepo.addDecider(dnpBaseDeciderProcessor2);

    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFConsumerTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        ModuleContext configModuleContext = ModuleContext.fromConfig(config);
        moduleContext = ModuleContext.builder(configModuleContext)
                .withModuleClassLoader(classLoader).build();

        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        worldviewClientRxImpl = mock(WorldviewClientRxImpl.class);

        walRxClientBuilder = mock(WorldviewClientRxImpl.WALRxClientBuilder.class);
        when(walRxClientBuilder.withTLDB(any(TLDBClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withS3(any(S3ClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.build()).thenReturn(worldviewClientRxImpl);

        mockStatic(WorldviewClientRxImpl.class);
        when(WorldviewClientRxImpl.builder()).thenReturn(walRxClientBuilder);

        tldbClientRx = mock(TLDBClientRx.class);
        tldbClientsRxCache = mock(TLDBClientsRxCache.class);
        when(tldbClientsRxCache.getClient(any(DbConfig.class))).thenReturn(Try.of(() -> tldbClientRx));

        mockStatic(TLDBClientsRxCache.class);
        when(TLDBClientsRxCache.getInstance()).thenReturn(tldbClientsRxCache);

        s3ClientRx = mock(S3ClientRxImpl.class);

        awsHubRx = mock(AwsHubRx.class);
        when(awsHubRx.getS3ClientRx(any(EventHeaders.class))).thenReturn(s3ClientRx);
        mockStatic(AwsHubRx.class);
        when(AwsHubRx.getInstance(any(ContextLogger.class), any(ModuleContext.class))).thenReturn(awsHubRx);

        prefixLookupManager = mock(PrefixLookupManager.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString())).thenReturn(Single.just("prefix"));

        mockStatic(PrefixLookupRegistry.class);
        when(PrefixLookupRegistry.getPrefixLookupManager()).thenReturn(prefixLookupManager);

        mpfs3HelperImpl = mock(MPFS3HelperImpl.class);
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class))).thenReturn(Single.just(createMockMPFKafkaMessageInternal()));
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class))).thenReturn(Single.just(createMockMessageInternal()));

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        kafkaConsumer = mock(KafkaConsumer.class);
        when(kafkaConsumer.rxPoll(any(Duration.class))).thenReturn(Single.just(getMockKafkaConsumerRecords()));
        when(kafkaConsumer.rxSubscribe(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxCommit()).thenReturn(Completable.complete());

        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.create(any(Vertx.class), anyMap())).thenReturn(kafkaConsumer);

        producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxInitTransactions()).thenReturn(Completable.complete());
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(kafkaProducer);
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(anyString())).thenReturn(Single.just(getMockAppMessageInfo()));
        when(mpfConfigRetriever.getConfigForMessageType(anyString())).thenReturn(Single.just(getMockMessageType()));
        when(mpfConfigRetriever.getConfigForMessageService(anyString())).thenReturn(Single.just(getMockMessageService()));

        mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);

        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFConsumer.MPFConsumerConfig consumerConfig = new MPFConsumer.MPFConsumerConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        mpfConsumer = new MPFConsumer(Vertx.vertx(), moduleContext, contextLogger, consumerConfig);
        spiedMpfConsumer = spy(mpfConsumer);
    }

    @Test
    public void startPollSuccessTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());

        spiedMpfConsumer.startPoll()
                .test()
                .assertResult()
                .await(10L, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(10000);

        verify(kafkaConsumer, atLeastOnce()).rxPoll(any(Duration.class));
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class));
        verify(kafkaProducer, times(1)).rxInitTransactions();
        verify(kafkaProducer, atLeastOnce()).rxBeginTransaction();
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, atLeastOnce()).rxCommitTransaction();
    }

    @Test
    public void stopPollSuccessTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());

        spiedMpfConsumer.startPoll()
                .andThen(spiedMpfConsumer.stopPoll())
                .test()
                .assertResult()
                .await();
        assertTrue(spiedMpfConsumer.isShuttingdown());
    }

    @Test
    public void kafkaTransactionFailureTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMpfConsumer.startPoll()
                .test()
                .assertResult()
                .await(10L, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(10000);

        verify(kafkaConsumer, atLeastOnce()).rxPoll(any(Duration.class));
//        verify(kafkaConsumer, times(1)).rxCommit();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class));
        verify(kafkaProducer, times(1)).rxInitTransactions();
        verify(kafkaProducer, atLeastOnce()).rxBeginTransaction();
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, atLeastOnce()).rxAbortTransaction();
        verify(kafkaProducer, never()).rxCommitTransaction();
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

    protected static class TestTLObject implements TLObject {

    }

    private static TLDeciderMessageReturn getMockDeciderReturn() {
        TLFactMessage factMessage = new TLFactMessage();
        factMessage.setMessageType(MESSAGE_TYPE);
        factMessage.setPayload(new TestTLObject());
        List<TLFactMessage> factMessages = new ArrayList<>();
        factMessages.add(factMessage);
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        returnSuccess.setFacts(factMessages);
        return returnSuccess;
    }

//    private static List<MessageInternal> getMockListOfInternalMessages() {
//        List<MessageInternal> messageInternals = new ArrayList<>();
//        messageInternals.add(createMockMessageInternal());
//        return messageInternals;
//    }

    private KafkaConsumerRecords getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0l, KEY, kafkaMessageInternal);
//        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0l, KEY, createMockMPFKafkaMessageInternal());
        List<ConsumerRecord> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords consumerRecords = new ConsumerRecords(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords records = new KafkaConsumerRecordsImpl(consumerRecords);
        KafkaConsumerRecords kafkaConsumerRecords = new KafkaConsumerRecords(records);
        return kafkaConsumerRecords;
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
        messageInternal.setPayload(PAYLOAD);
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

    static String messageInternalAsString = "{\n"
            + "\t\"mpfContextInternal\": {\n"
            + "\t\t\"messageProcessingId\": \"123456789\",\n"
            + "\t\t\"mpfHistoryInternal\": {\n"
            + "\t\t\t\"history\": [{\n"
            + "\t\t\t\t\"sequenceNumber\": 1,\n"
            + "\t\t\t\t\"mpfHeader\": {\n"
            + "\t\t\t\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\t\"messageKeyId\": \"1\",\n"
            + "\t\t\t\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\t\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
            + "\t\t\t\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
            + "\t\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\t\"consumedTime\": 0,\n"
            + "\t\t\t\t\t\"needSkip\": false\n"
            + "\t\t\t\t},\n"
            + "\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\"consumedTime\": 1,\n"
            + "\t\t\t\t\"processTime\": 1\n"
            + "\t\t\t}, {\n"
            + "\t\t\t\t\"sequenceNumber\": 2,\n"
            + "\t\t\t\t\"mpfHeader\": {\n"
            + "\t\t\t\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\t\"messageKeyId\": \"1\",\n"
            + "\t\t\t\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\t\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
            + "\t\t\t\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
            + "\t\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\t\"consumedTime\": 0,\n"
            + "\t\t\t\t\t\"needSkip\": false\n"
            + "\t\t\t\t},\n"
            + "\t\t\t\t\"publishTime\": 1,\n"
            + "\t\t\t\t\"consumedTime\": 1,\n"
            + "\t\t\t\t\"processTime\": 1\n"
            + "\t\t\t}]\n"
            + "\t\t},\n"
            + "\t\t\"mpfStackInternal\": {\n"
            + "\t\t\t\"stack\": [{\n"
            + "\t\t\t\t\"sequenceNumber\": 1,\n"
            + "\t\t\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\t\t\"inputMessgeType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\"returnMessageService\": \"application-manager:messageService1\"\n"
            + "\t\t\t}, {\n"
            + "\t\t\t\t\"sequenceNumber\": 2,\n"
            + "\t\t\t\t\"messageClass\": \"FACT\",\n"
            + "\t\t\t\t\"inputMessgeType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\t\t\"returnMessageService\": \"application-manager:messageService1\"\n"
            + "\t\t\t}]\n"
            + "\t\t}\n"
            + "\t},\n"
            + "\t\"mpfHeaderInternal\": {\n"
            + "\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
            + "\t\t\"messageKeyId\": \"1\",\n"
            + "\t\t\"messageClass\": \"START_MESSAGE_PROCESSING\",\n"
            + "\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
            + "\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
            + "\t\t\"publishTime\": 1,\n"
            + "\t\t\"consumedTime\": 0,\n"
            + "\t\t\"needSkip\": false\n"
            + "\t},\n"
            + "\t\"dnpMessageHeaderInternal\": {\n"
            + "\t\t\"licensePlate\": \"licensePlate\",\n"
            + "\t\t\"localizationCode\": \"localizationCode\",\n"
            + "\t\t\"ownerId\": \"ownerId\",\n"
            + "\t\t\"networkNodeId\": \"networkNodeId\",\n"
            + "\t\t\"appName\": \"app-name\",\n"
            + "\t\t\"dataSpace\": \"dataspace\"\n"
            + "\t},\n"
            + "\t\"payload\": \"{\\n  \\\"$schema\\\" : \\\"http://json-schema.org/draft-04/schema#\\\",\\n  \\\"title\\\" : \\\"analytics:browse-analyticsTransactionIdentifierType-response:v1\\\",\\n  \\\"type\\\" : \\\"object\\\",\\n  \\\"javaInterfaces\\\" : [ \\\"com.tracelink.dnp.api.TLObject\\\" ],\\n  \\\"properties\\\" : {\\n    \\\"result\\\" : {\\n      \\\"title\\\" : \\\"Result\\\",\\n      \\\"description\\\" : \\\"String result\\\",\\n      \\\"type\\\" : \\\"string\\\"\\n    }\\n  },\\n  \\\"required\\\" : [ \\\"result\\\" ]\\n}\"\n"
            + "}";




    static String kafkaMessageInternal = "{\n"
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
}

