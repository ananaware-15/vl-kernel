/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.controller;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseDeciderProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TLMessageFlowRuntimeHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpMessageFlowProcessorRx;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV1Impl;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.repo.TLDeciderHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DEAD_LETTER_QUEUE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DEFAULT_DECIDER_NOTATION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockMessageFlowMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFController.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({WorldviewClientRxImpl.class,
        TLDBDelegatorsCache.class, ClassLoader.class, TLAuthzTokenFactory.class, TimerClientRxImpl.class,
        TransportClientRxImpl.class, MPFKafkaProducer.class, MPFController.class, MessageAdapterV1Impl.class,
        MessageAdapterV2Impl.class, VaultKeyLoader.class, TLDeciderHandlersRepo.class, SolutionIdCache.class,
        SMClientRxFactory.class, JsonSchemaManager.class, MPFErrorHandlingUtil.class, RedisClientHolder.class,
        MPFS3Client.class, DnpBaseMessageProcessorV2.class
})
public class MPFControllerTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";
    private static final String MESSAGEFLOW_SERVICE_FQN = "[mockedMessageServiceFQN]";

    private static ContextLogger contextLogger;

    private static MPFController spiedController;
    private static MPFKafkaProducer kafkaProducer;
    private static MessageAdapterV1Impl adapterV1;
    private static MessageAdapterV2Impl adapterV2;
    private static MessageAdapterV2Impl adapterErrorV2;
    private static MPFS3Client mpfs3Client;
    private static OffsetTracker offsetTracker;

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = MESSAGEFLOW_SERVICE_FQN
    )
    public static class TLMessageFlowTest implements TLMessageFlowRuntimeHandlerRx<SingleMessage<? extends TLObject>> {
        @Override
        public Single<TLDeciderReturnV2> processMessage(
                DnpContextRx dnpContextRx, SingleMessage<? extends TLObject> singleMessage) {
            return null;
        }
    }

    @TLMPFDeciderErrorHandler(
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLErrorDeciderTest implements TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage mpfMessage) {
            return null;
        }
    }

    public static class DeciderTestProcessorV1 extends DnpDeciderProcessorRxV1 {

        String name;

        public DeciderTestProcessorV1(DnpMessageProcessorV1Builder messageProcessorBuilder, String name) {
            super(messageProcessorBuilder);
            this.name = name;
        }

        @Override
        protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1 intermediateMessage) {
            TLFactMessage factMessage = new TLFactMessage();
            factMessage.setMessageType(FACT_MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());
            List<TLFactMessage> facts = new ArrayList<>();
            facts.add(factMessage);
            TLDeciderMessage deciderMessage = new TLEndProcessingMessage();
            deciderMessage.setMessageType(DECIDER_MESSAGE_TYPE);
            deciderMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
            deciderMessage.setPayload(new HelloResponse());
            TLDeciderMessageReturnSuccess deciderMessageReturn = new TLDeciderMessageReturnSuccess();
            deciderMessageReturn.setFacts(facts);
            deciderMessageReturn.setDeciderMessage(deciderMessage);
            return Single.just(deciderMessageReturn);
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

    public static class MessageFlowTestProcessorV1 extends DnpMessageFlowProcessorRx {

        String name;

        public MessageFlowTestProcessorV1(DnpMessageProcessorV2Builder messageProcessorBuilder, String name) {
            super(messageProcessorBuilder);
            this.name = name;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
                MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
            TLFactMessageV2 factMessage = new TLFactMessageV2();
            factMessage.setMessageType(FACT_MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());
            List<TLFactMessageV2> facts = new ArrayList<>();
            facts.add(factMessage);
            TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
            deciderMessage.setMessageType(DECIDER_MESSAGE_TYPE);
            deciderMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
            deciderMessage.setPayload(new HelloResponse());
            TLDeciderReturnV2 deciderMessageReturn = new TLDeciderReturnV2();
            deciderMessageReturn.setFactList(facts);
            deciderMessageReturn.withRequest(deciderMessage);
            return Single.just(deciderMessageReturn);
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

    public static class ErrorDeciderTestProcessorV2 extends DnpBaseDeciderErrorMessageProcessorV2 {

        String name;
        String fqn;

        public ErrorDeciderTestProcessorV2(DnpMessageProcessorV2Builder messageProcessorBuilder, String name, String fqn) {
            super(messageProcessorBuilder);
            this.name = name;
            this.fqn = fqn;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public DnpContextBuilder.BuilderType getBuilderType() {
            return null;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(MPFIntermediateMessageV2 intermediateMessage, T payload) {
            return Single.just(new TLDeciderReturnV2()
                    .withFact(new TLFactMessageV2()
                            .withMessageType(FACT_MESSAGE_TYPE)
                            .withPayload(new HelloResponse()))
                    .withRequest(new TLRequestMessageV2()
                            .withMessageType(DECIDER_MESSAGE_TYPE)
                            .withPayload(new HelloResponse()))
                    .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE));
        }

        @Override
        public String getFQN() {
            return fqn;
        }

        @Override
        public boolean disableRouting() {
            return super.disableRouting();
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFControllerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFControllerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
        Vertx vertx = Vertx.vertx();

        offsetTracker = mock(OffsetTracker.class);
        doReturn(Completable.complete()).when(offsetTracker).updateRecordWithMessageId(any(), any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any(), anyBoolean());
        doAnswer(i -> Single.just(i.getArgument(1))).when(offsetTracker).setHandlers(any(), anyMap());
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        JsonObject moduleConfig = new JsonObject(moduleContext.getConfigMap());

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(any(ModuleContext.class))).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        TLDeciderTest handler = new TLDeciderTest();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(handler));
        DnpBaseDeciderProcessorV1 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV1(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE);
        DnpBaseDeciderProcessorV1 dnpBaseDeciderProcessor2 =
                new DeciderTestProcessorV1(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DEFAULT_DECIDER_NOTATION);
        TLMessageFlowTest mfHandler = new TLMessageFlowTest();
        DnpMessageProcessorV2Builder v2Builder = (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                .withMessageHandler(mfHandler)
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withLicensePlate(LICENSE_PLATE)
                .withScanRecord(createScanRecord(mfHandler));

        mpfs3Client = mock(MPFS3Client.class);
        whenNew(MPFS3Client.class).withArguments(any()).thenReturn(mpfs3Client);
        DnpMessageFlowProcessorRx messageFlowDecider = new MessageFlowTestProcessorV1(v2Builder,
                        "null::tracelink:ammodule:ambuild:application-manager:[mockedMessageServiceFQN]:app-name:decider:v1");

        TLMessageHandlerRegistry handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor1);
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor2);
        handlerRegistry.getMessageFlowHandlers().addMessageFlowHandler(messageFlowDecider);
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        TLMessagePipelineManager pipelineManager = new TLMessagePipelineManager(moduleContext, vertx, handlerRegistry);
        pipelineManager.setContextReqs(contextReqs);
        TLErrorDeciderTest errorDeciderHandler = new TLErrorDeciderTest();
        DnpMessageProcessorV2Builder messageProcessorV2Builder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(errorDeciderHandler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(errorDeciderHandler))
                        .withPipelineManager(pipelineManager);
        DnpBaseDeciderErrorMessageProcessorV2 dnpBaseDeciderErrorMessageProcessorV2 =
                new ErrorDeciderTestProcessorV2(messageProcessorV2Builder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DECIDER_ERROR_MESSAGE_TYPE,
                        PREFIX + DECIDER_MESSAGE_SERVICE);
        handlerRegistry.getErrorHandlers().addErrorHandler(dnpBaseDeciderErrorMessageProcessorV2);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        TLAuthzTokenClient tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        TLAuthzTokenFactory tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        TimerClientRxImpl timerClientRx = mock(TimerClientRxImpl.class);
        mockStatic(TimerClientRxImpl.class);
        whenNew(TimerClientRxImpl.class).withAnyArguments().thenReturn(timerClientRx);

        TransportClientRxImpl transportClientRx = mock(TransportClientRxImpl.class);
        EventClientRxImpl eventClientRx = mock(EventClientRxImpl.class);
        when(transportClientRx.events()).thenReturn(eventClientRx);
        mockStatic(TransportClientRxImpl.class);
        whenNew(TransportClientRxImpl.class).withAnyArguments().thenReturn(transportClientRx);

        VaultClient vaultClient = mock(VaultClient.class);
        mockStatic(SMClientRxFactory.class);
        when(SMClientRxFactory.getInstance(any(), any(), any())).thenReturn(Maybe.just(vaultClient));
        when(vaultClient.initialize()).thenReturn(Completable.complete());

        WorldviewClientRxImpl worldviewClientRxImpl = mock(WorldviewClientRxImpl.class);

        WorldviewClientRxImpl.WALRxClientBuilder walRxClientBuilder = mock(WorldviewClientRxImpl.WALRxClientBuilder.class);
        when(walRxClientBuilder.withTLDB(any(TLDBClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withMemcached(any(MemcachedClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withS3(any(S3ClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withElasticsearch(any(ElasticsearchClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.build()).thenReturn(worldviewClientRxImpl);

        mockStatic(WorldviewClientRxImpl.class);
        when(WorldviewClientRxImpl.builder()).thenReturn(walRxClientBuilder);

        TLDBDelegator tldbDelegator = mock(TLDBDelegator.class);
        TLDBDelegatorsCache tldbDelegatorCache = mock(TLDBDelegatorsCache.class);
        when(tldbDelegatorCache.getClient(any(Vertx.class), any(ModuleContext.class), any(DbConfig.class)))
                .thenReturn(Maybe.just(tldbDelegator));

        mockStatic(TLDBDelegatorsCache.class);
        when(TLDBDelegatorsCache.getInstance()).thenReturn(tldbDelegatorCache);

        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal(contextLogger);
        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFKafkaConfig consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll)
                .withDeadletterQueueTopicName(DEAD_LETTER_QUEUE);

        mockStatic(MPFKafkaProducer.class);
        kafkaProducer = mock(MPFKafkaProducer.class);
        Mockito.when(MPFKafkaProducer.getInstance()).thenReturn(kafkaProducer);
        Mockito.when(kafkaProducer.createKafkaProducer(anyString())).thenReturn(Completable.complete());
        PowerMockito.doNothing().when(MPFKafkaProducer.class, "init", any(Vertx.class), any(ModuleContext.class));

        MPFController mpfController = new MPFController(pipelineManager, consumerConfig, mpfs3Client);
        spiedController = spy(mpfController);
        Map<String, MPFPayloadBase> s3Resp = new HashMap<>();
        s3Resp.put("s3ID1", messageInternal);
        s3Resp.put("s3ID2", messageInternal);
        mockAdapterV1(vertx, kafkaMessageInternal, s3Resp);

        mockAdapterV2(vertx, s3Resp);

        mockStatic(RedisClientHolder.class);
        redisClient = PowerMockito.mock(RedisClient.class);
        when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just(MESSAGEFLOW_SERVICE_FQN));
    }

    private void mockAdapterV1(Vertx vertx, MPFKafkaMessageInternal kafkaMessageInternal,
                               Map<String, MPFPayloadBase> s3Resp) throws Exception {
        MessageAdapterV1Impl adapterV1Object = (MessageAdapterV1Impl) MessageAdapterV1Impl.createAdapter(vertx,
                kafkaMessageInternal, moduleContext, contextLogger, contextReqs, mpfs3Client).blockingGet();
        adapterV1 = spy(adapterV1Object);

        mockStatic(MessageAdapterV1Impl.class);
        PowerMockito.when(MessageAdapterV1Impl.class, "createAdapter",
                any(Vertx.class), any(MPFKafkaMessageInternal.class), any(ModuleContext.class),
                any(ContextLogger.class), any(MPFContextReqsCarrier.class), any(MPFS3Client.class)).thenReturn(Single.just(adapterV1));

        doReturn(Single.just(new ArrayList<>())).when(adapterV1)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(new HashMap<>())).when(adapterV1).uploadMessagesToS3(anyList());
        doReturn(Single.just(
                List.of(new KafkaOutboundMessageWrapper("topicName", "kafkaMessageJson", "messageType",
                        new PartitionGroupConfiguration())))).when(
                adapterV1).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        when(adapterV1.uploadMessagesToS3(anyList())).thenReturn(Single.just(s3Resp));
    }

    private void mockAdapterV2(Vertx vertx, Map<String, MPFPayloadBase> s3Resp) throws Exception {
        MessageAdapterV2Impl adapterV2Object = (MessageAdapterV2Impl) MessageAdapterV2Impl.createAdapter(vertx,
                        createMockV2Message(contextLogger), moduleContext, contextLogger, contextReqs, mpfs3Client)
                .blockingGet();
        adapterV2 = spy(adapterV2Object);

        mockStatic(MessageAdapterV2Impl.class);
        PowerMockito.when(MessageAdapterV2Impl.class, "createAdapter",
                any(Vertx.class), any(Message.class), any(ModuleContext.class),
                any(ContextLogger.class), any(MPFContextReqsCarrier.class), any(MPFS3Client.class)).thenReturn(Single.just(adapterV2));

        doReturn(Single.just(new ArrayList<>())).when(adapterV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(new HashMap<>())).when(adapterV2).uploadMessagesToS3(anyList());
        doReturn(Single.just(
                List.of(new KafkaOutboundMessageWrapper("topicName", "kafkaMessageJson", "messageType",
                        new PartitionGroupConfiguration())))).when(
                adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        when(adapterV2.uploadMessagesToS3(anyList())).thenReturn(Single.just(s3Resp));
    }

    private void mockErrorAdapterV2(Vertx vertx) throws Exception {
        MessageAdapterV2Impl adapterV2Object = (MessageAdapterV2Impl) MessageAdapterV2Impl.createAdapter(vertx,
                        createMockErrorMessage(contextLogger), moduleContext, contextLogger, contextReqs, mpfs3Client)
                .blockingGet();
        adapterErrorV2 = spy(adapterV2Object);

        mockStatic(MessageAdapterV2Impl.class);
        PowerMockito.when(MessageAdapterV2Impl.class, "createAdapter",
                any(Vertx.class), any(Message.class), any(ModuleContext.class),
                any(ContextLogger.class), any(MPFContextReqsCarrier.class), any(MPFS3Client.class)).thenReturn(Single.just(adapterErrorV2));

        doReturn(Single.just(new ArrayList<>())).when(adapterErrorV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(new HashMap<>())).when(adapterErrorV2).uploadMessagesToS3(anyList());
        doReturn(Single.just(
                List.of(new KafkaOutboundMessageWrapper("topicName", "kafkaMessageJson", "messageType",
                        new PartitionGroupConfiguration())))).when(
                adapterErrorV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        when(adapterErrorV2.uploadMessagesToS3(anyList())).thenReturn(Single.just(Maps.newHashMap()));
    }

    @Test
    public void processConsumerRecordSuccess_v1() {
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        spiedController.processConsumerRecord(getMockKafkaConsumerRecord(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(false);

        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV1).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1).uploadMessagesToS3(anyList());
        verify(kafkaProducer).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));

        String value = "{\"messageProcessingId\":\"mpf-test:sub-decider-one-messageService-PROCESS-3188e73a-af76-11ec-a7b6-b5ca16e34be7\",\"messageType\":\"mpf-decider-error-message\",\"messageService\":\"mpf-test:top-level-decider-messageService\",\"stepName\":null,\"messagePublishedTime\":1648568278134,\"messageProcessingStartedTime\":1648568271370,\"destinationTLRegion\":null,\"originatingTLRegion\":null,\"contextVariables\":{},\"messageClass\":\"ERROR_RESPONSE\",\"payloadSchemaName\":\"environment-manager:MPFErrorPayload:v2\",\"payloadFile\":null,\"payload\":\"{\\\"data\\\":{\\\"initiatingPayload\\\":\\\"{\\\\\\\"id\\\\\\\":\\\\\\\"4112ffa4-1a71-45d7-b9b3-c9fae68b9ef2\\\\\\\",\\\\\\\"schemaId\\\\\\\":\\\\\\\"mpf-test:mpfTestPayload:v1.json\\\\\\\",\\\\\\\"schemaVersion\\\\\\\":1,\\\\\\\"objectType\\\\\\\":\\\\\\\"mpf-test:mpfTestPayload:v1\\\\\\\",\\\\\\\"data\\\\\\\":{\\\\\\\"MPF_TEST_TRACKER\\\\\\\":\\\\\\\"{\\\\\\\\\\\\\\\"id\\\\\\\\\\\\\\\":\\\\\\\\\\\\\\\"MPF_TEST_TRACKER-0c103a63-9ab4-42ee-b796-393e116149a6\\\\\\\\\\\\\\\",\\\\\\\\\\\\\\\"steps\\\\\\\\\\\\\\\":[\\\\\\\\\\\\\\\"MessagePublishEventHandlerRx\\\\\\\\\\\\\\\",\\\\\\\\\\\\\\\"TopLevelDeciderRx\\\\\\\\\\\\\\\"]}\\\\\\\",\\\\\\\"lotNumber\\\\\\\":\\\\\\\"lotNumber\\\\\\\",\\\\\\\"SCENARIO\\\\\\\":\\\\\\\"SCENARIO_SUB_DECIDERS\\\\\\\",\\\\\\\"packagingCode\\\\\\\":\\\\\\\"12345678901234\\\\\\\",\\\\\\\"createDate\\\\\\\":726857878}}\\\",\\\"errorMessage\\\":\\\"\\\",\\\"errorCode\\\":\\\"\\\",\\\"exceptionClass\\\":\\\"com.tracelink.dnp.api.exceptions.MPFRetryableException\\\",\\\"initiatingMessageService\\\":\\\"mpf-test:sub-decider-one-messageService\\\",\\\"currentRetryCount\\\":1,\\\"errorLocalizationKey\\\":\\\"\\\",\\\"messageProcessingId\\\":\\\"mpf-test:sub-decider-one-messageService-PROCESS-3188e73a-af76-11ec-a7b6-b5ca16e34be7\\\",\\\"failedAtTime\\\":1648568278131,\\\"initiatingMessageType\\\":\\\"mpf-test:sub-decider-one-messageType:v1\\\",\\\"errorArgs\\\":[]}}\",\"s3MessageFile\":\"mpf-test:sub-decider-one-messageService-PROCESS-3188e73a-af76-11ec-a7b6-b5ca16e34be7\",\"retrialConfiguration\":{\"maxRetryCount\":3,\"parkBackOffInSeconds\":10},\"messageError\":{\"time\":0,\"errorCode\":null,\"errorMessage\":\"\",\"errorLocalizationKey\":null,\"exceptionClass\":\"com.tracelink.dnp.api.exceptions.MPFRetryableException\",\"errorArgs\":null,\"retryableError\":true},\"currentRetryCount\":1,\"messageDelay\":0,\"s3Details\":{\"subscribingApps\":[],\"history\":[],\"childList\":[]},\"messageFlow\":null,\"context\":{\"headers\":{\"headerVersion\":1,\"eventName\":\"mpf-test:top-level-decider-messageService:*\",\"correlationId\":\"\",\"licensePlate\":\"XMs66F-BKWIdE-iQjUb4\",\"localizationCode\":\"en-US\",\"dataspace\":\"default\",\"fromMethod\":\"\",\"isMock\":false,\"stack\":{\"0\":\"olympus|eventgateway|module-eventgateway|mpf-test:create-helloWorld-rx:v1\",\"1\":\"local|mpf-test|module-mpf-test|mpf-test:create-helloWorld-rx:v1\",\"2\":\"local|mpf-test|module-mpf-test|mpf-test:top-level-decider-messageType:v1|mpf-test:top-level-decider-messageService\",\"3\":\"local|mpf-test|module-mpf-test|mpf-test:sub-decider-one-messageType:v1|mpf-test:sub-decider-one-messageService\",\"4\":\"local|mpf-test|module-mpf-test|mpf-test:sub-decider-one-messageType:v1|mpf-test:sub-decider-one-messageService\",\"5\":\"local|mpf-test|module-mpf-test|mpf-test:sub-decider-one-messageType:v1|mpf-test:sub-decider-one-messageService\",\"6\":\"local|mpf-test|module-mpf-test|mpf-test:sub-decider-one-messageType:v1|mpf-test:sub-decider-one-messageService\",\"7\":\"local|mpf-test|module-mpf-test|mpf-test:sub-decider-one-messageType:v1|mpf-test:sub-decider-one-messageService\",\"8\":\"local|mpf-test|module-mpf-test|mpf-test:sub-decider-one-messageType:v1|mpf-test:sub-decider-one-messageService\"},\"contextualOwner\":\"00000000-0000-0000-0000-000000000000\",\"processNetworkId\":\"\",\"context\":{\"publisher\":\"5305fa5d-3c5a-452c-b896-3b3c20ea9f74\",\"timestamp\":1648568271338,\"ownerId\":\"00000000-0000-0000-0000-000000000000\",\"appName\":\"mpf-test\",\"eventId\":\"82991616-5041-4beb-886b-f59385d56ae5\",\"authzToken\":\"[CENSORED]\"},\"inputMessageType\":\"*\"}},\"stack\":[{\"messageProcessingId\":\"mpf-test:top-level-decider-messageService-PROCESS-30722009-af76-11ec-a7b6-fb3ae08c4b7c\",\"messageType\":\"mpf-test:top-level-decider-messageType:v1\",\"messageService\":\"mpf-test:top-level-decider-messageService\",\"messagePublishedTime\":1648568269543,\"messageProcessingStartedTime\":1648568269543,\"originatingTLRegion\":null,\"originatingApplication\":\"mpf-test\"}],\"schemaVersion\":\"2\",\"paused\":false}";
        com.tracelink.dnp.utils.parser.Json.decodeValue(value, Message.class).toMaybe().flatMapSingle(dec -> {
            System.out.println("Message decoded");
            return Single.just("");
        }).blockingGet();
    }

    @Test
    public void processConsumerRecordSuccess_v2() {
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordV2(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(false);

        verify(adapterV1, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1, never()).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecordSuccess_v2WithAdditionalFields() {
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordAdditionalFieldsV2(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(false);

        verify(adapterV1, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1, never()).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processErrorMessageSuccess_v2() {
        try {
            mockErrorAdapterV2(Vertx.vertx());
        } catch (Exception e) {
            Assert.fail("Failed to mock error adapter. Error: " + e.getMessage());
        }
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        when(adapterErrorV2.getMessageClass()).thenReturn(MPFMessageClass.ERROR_RESPONSE);
        when(adapterErrorV2.getDefaultMessageHandlerOwner()).thenReturn(OWNER_ID_2);
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordErrorMessageV2(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(false);

        verify(adapterV1, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1, never()).uploadMessagesToS3(anyList());
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterErrorV2, atLeastOnce()).getDefaultMessageHandlerOwner();
        verify(adapterErrorV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterErrorV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_messageServiceNotExist() {
        doReturn("wrong-message-service").when(adapterV1).getMessageService();
        spiedController.processConsumerRecord(getMockKafkaConsumerRecord(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV1, times(1)).getMessage();
        verify(adapterV1, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1, never()).uploadMessagesToS3(anyList());
        verify(kafkaProducer, never()).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_FactMissingService() {
        doReturn("").when(adapterV1).getMessageService();
        doReturn(MPFMessageClass.FACT).when(adapterV1).getMessageClass();
        spiedController.processConsumerRecord(getMockKafkaConsumerRecord(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV1, times(1)).getMessage();
        verify(adapterV1, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1, never()).uploadMessagesToS3(anyList());
        verify(kafkaProducer, never()).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_MissingS3MessageFile() {
        try {
            mockErrorAdapterV2(Vertx.vertx());
        } catch (Exception e) {
            Assert.fail("Failed to mock error adapter. Error: " + e.getMessage());
        }
        ((Message) adapterErrorV2.getMessage()).setS3MessageFile("");
        when(adapterErrorV2.getMessageClass()).thenReturn(MPFMessageClass.ERROR_RESPONSE);
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordV2(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterErrorV2, never()).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        verify(adapterErrorV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterErrorV2, never()).uploadMessagesToS3(anyList());
        verify(kafkaProducer, never()).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_EmptyOutgoingMessages() {
        doReturn(Single.just(new ArrayList<>())).when(adapterV1).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(getMockKafkaConsumerRecord(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV1, times(1)).getMessage();
        verify(adapterV1).uploadMessagesToS3(anyList());
        verify(adapterV1).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_ErrorTypeOutgoingMessage() {
        List<Triple<String, String, String>> retVal = new ArrayList<>();
        retVal.add(Triple.of("", "", MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName())));
        doReturn(Single.just(retVal)).when(adapterV1).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        doReturn(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()))
                .when(adapterV1).getMessageType();
        spiedController.processConsumerRecord(getMockKafkaConsumerRecord(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV1, times(1)).getMessage();
        verify(adapterV1).uploadMessagesToS3(anyList());
        verify(adapterV1).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_NoDLQOutgoingMessage() {
        when(adapterV2.getMessageType())
                .thenReturn(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        List<KafkaOutboundMessageWrapper> retVal = List.of(new KafkaOutboundMessageWrapper("",
                Json.encode(MessageUtils.getPayload(contextLogger, new MPFBaseUtil.MessagePayload(),
                "Decider createStartMessageInternal",
                Optional.empty())), MPF_DECIDER_ERROR_MESSAGE_TYPE, new PartitionGroupConfiguration()));
        doReturn(Single.just(retVal)).when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordV2(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_DontSkipMessage_messageServiceForMessageFlowExistsNotDefinedInApp() {
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        doReturn(MESSAGEFLOW_SERVICE_FQN).when(adapterV2).getMessageService();
        doReturn(MPFMessageClass.MESSAGEFLOW_REQUEST).when(adapterV2).getMessageClass();
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordMessageFlow(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(false);

        verify(adapterV1, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV1, never()).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class),
                any(ContextLogger.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_messageServiceForMessageFlowNotExist() {
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        doReturn(MPFMessageClass.MESSAGEFLOW_REQUEST).when(adapterV2).getMessageClass();
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        spiedController.processConsumerRecord(getMockKafkaConsumerRecordMessageFlow(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV2, times(2)).getMessage();
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
    }

    @Test
    public void processConsumerRecord_SkipMessage_errorRetrivingMessageServiceForMessageFlow() {
        when(kafkaProducer.handleKafkaTransaction(anyList(), any(KafkaConsumerRecord.class), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        doReturn(MPFMessageClass.MESSAGEFLOW_REQUEST).when(adapterV2).getMessageClass();
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException()));

        spiedController.processConsumerRecord(getMockKafkaConsumerRecordMessageFlow(), offsetTracker)
                .test()
                .awaitCount(1)
                .assertResult(true);

        verify(adapterV2, times(2)).getMessage();
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternal(contextLogger)));
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<>(records);
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecord() {
        return getMockKafkaConsumerRecords().recordAt(0);
    }

    public static KafkaConsumerRecords<String, String> getMockKafkaConsumerRecordV2(String messageString,
                                                                                     long offset) {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, KEY,
                messageString);
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<>(records);
    }

    private static KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordV2(String encodedMessage) {
        return getMockKafkaConsumerRecordV2(encodedMessage, 0L).recordAt(0);
    }

    public static KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordV2() {
        return getMockKafkaConsumerRecordV2(Json.encode(createMockV2Message(contextLogger)));
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordErrorMessageV2() {
        return getMockKafkaConsumerRecordV2(Json.encode(createMockErrorMessage(contextLogger)));
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordAdditionalFieldsV2() {
        return getMockKafkaConsumerRecordV2(createMockV2MessageJsonStringWithAdditionalFields(createMockErrorMessage(contextLogger)));
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordMessageFlow() {
        return getMockKafkaConsumerRecordV2(Json.encode(createMockMessageFlowMessage(contextLogger)));
    }
}
