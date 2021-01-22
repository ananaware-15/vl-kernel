/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.*;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.authzclient.TLAuthzClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageController;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.SolutionIdService;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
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
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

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

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AWS_SERVICE_EXCEPTION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DEFAULT_DECIDER_NOTATION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static org.hamcrest.Matchers.*;
import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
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

/**
 * Test class for MPFConsumer.
 * <p>
 * Create 30JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, MPFS3HelperImpl.class, MPFConsumer.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, WorldviewClientRxImpl.class,
        TLDBDelegatorsCache.class, ClassLoader.class, TLAuthzTokenFactory.class,
        TLAuthzClient.class, EventUtils.class, DnpContextRxImpl.class, TimerClientRxImpl.class,
        TransportClientRxImpl.class, KafkaProducer.class, KafkaConsumer.class, Producer.class,
        PrefixLookupRegistry.class, SolutionIdService.class})
public class MPFConsumerTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";
    public static final int TIME_TO_SLEEP = 2000;
    public static final long TIME_TO_AWAIT = 6L;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3HelperImpl;

    private static ProducerRegistry producerRegistry;
    private static PrefixLookupManager prefixLookupManager;
    private static TLDecidersRepo decidersRepo;
    private static WorldviewClientRxImpl worldviewClientRxImpl;
    private static WorldviewClientRxImpl.WALRxClientBuilder walRxClientBuilder;
    private static TLDBDelegatorsCache tldbDelegatorCache;
    private static TLDBDelegator tldbDelegator;
    private static S3ClientRx s3ClientRx;
    private static TLAuthzTokenFactory tlAuthzTokenFactory;
    private static TLAuthzClient tlAuthzClient;
    private static TLAuthzTokenClient tlAuthzTokenClient;
    private static TimerClientRxImpl timerClientRx;
    private static TransportClientRxImpl transportClientRx;

    private static KafkaConsumer kafkaConsumer;
    private static KafkaProducer kafkaProducer;
    private static io.vertx.kafka.client.producer.KafkaProducer kafkaProducerDelegate;
    private static Producer producer;
    private static MPFConsumer mpfConsumer;
    private static MPFConsumer spiedMpfConsumer;
    private Observable<KafkaConsumerRecord> consumerRecordObservable;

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

    public static class TLDeciderTest2 extends TLDeciderMessageHandler { // todo rename if it works

        @Override
        public TLDeciderMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject payload) {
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

        @Override
        protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage) {
            System.out.println("DeciderTestProcessor.handleMessage.");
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

    public static class DeciderTestProcessor2 extends DnpDeciderProcessor { // todo rename

        String name;

        public DeciderTestProcessor2(Vertx vertx, ExecutorService threadPool, JsonObject moduleConfig, ModuleContext moduleContext, String licensePlate, String name) {
            super(vertx, threadPool, moduleConfig, moduleContext, new TLDeciderTest2(), licensePlate);
            this.name = name;
        }

        @Override
        protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage) {
            System.out.println("DeciderTestProcessor.handleMessage.");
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

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFConsumerTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFConsumerTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {

        init();

        Vertx vertx = Vertx.vertx();

        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        ModuleContext configModuleContext = ModuleContext.fromConfig(config);
        moduleContext = ModuleContext.builder(configModuleContext)
                .withModuleClassLoader(classLoader).build();

        decidersRepo = TLDecidersRepo.getInstance();
        ExecutorService threadPool = Executors.newFixedThreadPool(1);

        JsonObject moduleConfig = new JsonObject(moduleContext.getConfigMap());

        DnpBaseDeciderProcessor dnpBaseDeciderProcessor1 =
                new MPFConsumerTest.DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, LICENSE_PLATE, PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE);
        DnpBaseDeciderProcessor dnpBaseDeciderProcessor2 =
                new MPFConsumerTest.DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, LICENSE_PLATE, PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DEFAULT_DECIDER_NOTATION);

        decidersRepo.addDecider(dnpBaseDeciderProcessor1);
        decidersRepo.addDecider(dnpBaseDeciderProcessor2);
        decidersRepo.addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        tlAuthzClient = mock(TLAuthzClient.class);
        when(tlAuthzClient.initialize(anyString(), anyString())).thenReturn(Maybe.just(tlAuthzClient));

        mockStatic(TLAuthzClient.class);
        whenNew(TLAuthzClient.class).withAnyArguments().thenReturn(tlAuthzClient);

        tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class))).thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        timerClientRx = mock(TimerClientRxImpl.class);
        mockStatic(TimerClientRxImpl.class);
        whenNew(TimerClientRxImpl.class).withAnyArguments().thenReturn(timerClientRx);

        transportClientRx = mock(TransportClientRxImpl.class);
        mockStatic(TransportClientRxImpl.class);
        whenNew(TransportClientRxImpl.class).withAnyArguments().thenReturn(transportClientRx);

        worldviewClientRxImpl = mock(WorldviewClientRxImpl.class);

        walRxClientBuilder = mock(WorldviewClientRxImpl.WALRxClientBuilder.class);
        when(walRxClientBuilder.withTLDB(any(TLDBClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withMemcached(any(MemcachedClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withS3(any(S3ClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withElasticsearch(any(ElasticsearchClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.build()).thenReturn(worldviewClientRxImpl);

        mockStatic(WorldviewClientRxImpl.class);
        when(WorldviewClientRxImpl.builder()).thenReturn(walRxClientBuilder);

        tldbDelegator = mock(TLDBDelegator.class);
        tldbDelegatorCache = mock(TLDBDelegatorsCache.class);
        when(tldbDelegatorCache.getClient(any(Vertx.class), any(DbConfig.class))).thenReturn(Maybe.just(tldbDelegator));

        mockStatic(TLDBDelegatorsCache.class);
        when(TLDBDelegatorsCache.getInstance()).thenReturn(tldbDelegatorCache);

        s3ClientRx = mock(S3ClientRxImpl.class);

        prefixLookupManager = mock(PrefixLookupManager.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyBoolean())).thenReturn(Single.just(PREFIX));

        mockStatic(PrefixLookupRegistry.class);
        when(PrefixLookupRegistry.getPrefixLookupManager()).thenReturn(prefixLookupManager);

        mpfs3HelperImpl = mock(MPFS3HelperImpl.class);
        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal();
        MessageInternal messageInternal = createMockDeciderMessageInternal();
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class)))
                .thenReturn(Single.just(kafkaMessageInternal));
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class)))
                .thenReturn(Single.just(messageInternal));

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));

        kafkaConsumer = mock(KafkaConsumer.class);
        when(kafkaConsumer.rxSubscribe(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxUnsubscribe()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxCommit()).thenReturn(Completable.complete());
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);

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
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFConsumer.MPFConsumerConfig consumerConfig = new MPFConsumer.MPFConsumerConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        mpfConsumer = new MPFConsumer(vertx, moduleContext, contextLogger, consumerConfig);
        spiedMpfConsumer = spy(mpfConsumer);
    }

    @Test
    public void startPollSuccessTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());

        spiedMpfConsumer.startPoll()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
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
    public void kafkaTransactionS3RetrievalFailureTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class))).thenReturn(
                Single.error(AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMpfConsumer.startPoll()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(any(MessageInternal.class));
        verify(kafkaProducer, times(1)).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, never()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxAbortTransaction();
        verify(kafkaProducer, never()).rxCommitTransaction();
    }

    @Test
    public void kafkaTransactionS3SaveFailureTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class))).thenReturn(
                Single.error(AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMpfConsumer.startPoll()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class));
        verify(kafkaProducer, times(1)).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, never()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxAbortTransaction();
        verify(kafkaProducer, never()).rxCommitTransaction();
    }

    @Test
    public void kafkaTransactionFailureTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingdown());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMpfConsumer.startPoll()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class));
        verify(kafkaProducer, times(1)).rxInitTransactions();
        verify(kafkaProducer, atLeastOnce()).rxBeginTransaction();
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, atLeastOnce()).rxAbortTransaction();
        verify(kafkaProducer, never()).rxCommitTransaction();
    }

    private KafkaConsumerRecords getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternal()));
        List<ConsumerRecord> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords consumerRecords = new ConsumerRecords(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords records = new KafkaConsumerRecordsImpl(consumerRecords);
        KafkaConsumerRecords kafkaConsumerRecords = new KafkaConsumerRecords(records);
        return kafkaConsumerRecords;
    }

    private KafkaConsumerRecord getMockKafkaConsumerRecord() {
        return getMockKafkaConsumerRecords().recordAt(0);
    }

    @Test
    public void testBuildMPFMessageController() {
        PowerMockito.mockStatic(SolutionIdService.class);
        String solutionId = "xyz";
        PowerMockito.when(SolutionIdService.getSolutionId(any(), any(), any()))
                .thenReturn(Try.success(solutionId));

        ContextTestHelper.mockAWSClientRx();
        MessageInternal messageInternal = createMockDeciderMessageInternal();
        messageInternal.getDnpMessageHeaderInternal().setProcessNetworkId("TL_Network");
        messageInternal.getDnpMessageHeaderInternal().setContextualOwner("TL_Owner");

        TLMessageProcessor messageProcessor = new DeciderTestProcessor(Vertx.vertx(),
                Executors.newFixedThreadPool(1),
                new JsonObject(moduleContext.getConfigMap()),
                moduleContext,
                LICENSE_PLATE,
                PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE) {

            @Override
            public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
                return mpfIntermidateMessage.getContext()
                        .flatMapSingle(context -> {
                            if (context.headers().message().processNetworkId().equals("TL_Network")
                                    && context.headers().message().contextualOwner().equals("TL_Owner")) {
                                return Single.just(Lists.newArrayList(mpfIntermidateMessage.getMessageInternal()));
                            } else {
                                return Single.error(new AssertionError(
                                        "The message headers do not contain processNetworkId and contextualOwner"));
                            }
                        });
            }
        };

        mpfConsumer.buildMPFMessageController(messageInternal, messageProcessor)
                .doOnSuccess(controller -> {
                    MPFIntermidateMessage intermediateMessage =
                            Whitebox.getInternalState(controller, "inputIntermidateMessage");
                    TLContext tlContext = intermediateMessage.getContext().blockingGet();
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext.log(), is(not(nullValue())));
                    assertThat(tlContext.headers(), is(not(nullValue())));

                    DnpContextRx dnpContext = (DnpContextRx) tlContext;
                    assertThat(dnpContext.configuration(), is(not(nullValue())));
                    assertThat(dnpContext.policy(), is(not(nullValue())));
                    assertThat(dnpContext.timer(), is(not(nullValue())));
                    assertThat(dnpContext.transport(), is(not(nullValue())));
                    assertThat(dnpContext.instanceCache(), is(not(nullValue())));
                    assertThat(dnpContext.worldview(), is(not(nullValue())));
                    assertThat(dnpContext.metric(), is(not(nullValue())));
                    assertThat(dnpContext.solution(), is(not(nullValue())));
                    assertThat(dnpContext.solution().id(), is(solutionId));
                })
                .flatMap(MPFMessageController::processMessage)
                .test()
                .assertNoErrors();
    }

    /*@Test
    public void testBuildMPFMessageController_NonRx() {
        PowerMockito.mockStatic(SolutionIdService.class);
        String solutionId = "xyz";
        PowerMockito.when(SolutionIdService.getSolutionId(any(), any(), any()))
                .thenReturn(Try.success(solutionId));

        ContextTestHelper.mockAWSClient();
        MessageInternal messageInternal = createMockDeciderMessageInternal();
        messageInternal.getDnpMessageHeaderInternal().setProcessNetworkId("TL_Network");
        messageInternal.getDnpMessageHeaderInternal().setContextualOwner("TL_Owner");

        TLMessageProcessor messageProcessor = new DeciderTestProcessor2(Vertx.vertx(),
                Executors.newFixedThreadPool(1),
                new JsonObject(moduleContext.getConfigMap()),
                moduleContext,
                LICENSE_PLATE,
                PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE) {

            @Override
            public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
                return mpfIntermidateMessage.getContext()
                        .flatMapSingle(context -> {
                            if (context.headers().message().processNetworkId().equals("TL_Network")
                                    && context.headers().message().contextualOwner().equals("TL_Owner")) {
                                return Single.just(Lists.newArrayList(mpfIntermidateMessage.getMessageInternal()));
                            } else {
                                return Single.error(new AssertionError(
                                        "The message headers do not contain processNetworkId and contextualOwner"));
                            }
                        });
            }
        };

        mpfConsumer.buildMPFMessageController(messageInternal, messageProcessor)
                .doOnSuccess(controller -> {
                    MPFIntermidateMessage intermediateMessage =
                            Whitebox.getInternalState(controller, "inputIntermidateMessage");
                    TLContext tlContext = intermediateMessage.getContext().blockingGet();
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext.log(), is(not(nullValue())));
                    assertThat(tlContext.headers(), is(not(nullValue())));

                    DnpContextRx dnpContext = (DnpContextRx) tlContext;
                    assertThat(dnpContext.configuration(), is(not(nullValue())));
                    assertThat(dnpContext.policy(), is(not(nullValue())));
                    assertThat(dnpContext.timer(), is(not(nullValue())));
                    assertThat(dnpContext.transport(), is(not(nullValue())));
                    assertThat(dnpContext.instanceCache(), is(not(nullValue())));
                    assertThat(dnpContext.worldview(), is(not(nullValue())));
                    assertThat(dnpContext.metric(), is(not(nullValue())));
                    assertThat(dnpContext.solution(), is(not(nullValue())));
                    assertThat(dnpContext.solution().id(), is(solutionId));
                })
                .flatMap(MPFMessageController::processMessage)
                .test()
                .assertNoErrors();
    }*/
}

