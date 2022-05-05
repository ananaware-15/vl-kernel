/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseDeciderProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLDeciderHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.impl.future.FailedFuture;
import io.vertx.core.impl.future.SucceededFuture;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternalLargePayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doThrow;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFKafkaConsumer.
 * <p>
 * Create 30JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFKafkaConsumer.class, ProducerRegistry.class, MPFConfigRetriever.class, WorldviewClientRxImpl.class,
        ClassLoader.class, EventUtils.class, DnpContextRxImpl.class, TimerClientRxImpl.class,
        TransportClientRxImpl.class, KafkaConsumer.class, PrefixLookupManagerVertex.class, VaultKeyLoader.class,
        TLDeciderHandlersRepo.class, SolutionIdCache.class, SMClientRxFactory.class, JsonSchemaManager.class,
        MPFController.class, MPFKafkaProducer.class, TLAuthzTokenFactory.class})
public class MPFKafkaConsumerTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";
    public static final int TIME_TO_SLEEP = 5000;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;

    private static PrefixLookupManagerVertex prefixLookupManager;
    private static TLMessageHandlerRegistry handlerRegistry;
    private static WorldviewClientRxImpl worldviewClientRxImpl;
    private static WorldviewClientRxImpl.WALRxClientBuilder walRxClientBuilder;

    private static TLAuthzTokenFactory tlAuthzTokenFactory;
    private static TLAuthzTokenClient tlAuthzTokenClient;
    private static TimerClientRxImpl timerClientRx;
    private static TransportClientRxImpl transportClientRx;
    private static EventClientRxImpl eventClientRx;
    private static VaultClient vaultClient;

    private static KafkaConsumer kafkaConsumer;
    private static io.vertx.kafka.client.consumer.KafkaConsumer kafkaConsumerDelegate;
    private static io.vertx.kafka.client.consumer.KafkaConsumer vertxKafkaConsumer;
    private static MPFKafkaConsumer mpfKafkaConsumer;
    private static MPFKafkaConsumer spiedMpfKafkaConsumer;
    private Observable<KafkaConsumerRecord> consumerRecordObservable;
    private static MPFContextReqsCarrier contextReqs;
    private static MPFController controller;
    private static MPFS3Client mpfs3Client;
    private static Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;

    private static Timer.Sample timerSample;
    private static ClassLoader classLoader;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>>>> assignmentCallbackCaptor =
            ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>> assignmentSuccessResponse;
    private static Set<io.vertx.kafka.client.common.TopicPartition> assignmentSuccessResult;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<OffsetAndMetadata>>> committedCallbackCaptor =
            ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<OffsetAndMetadata> committedSuccessResponse;
    private static OffsetAndMetadata committedSuccessResult;
    private static final long COMMITTED_OFFSET = 2;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<Void>>> seekCallbackCaptor = ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<Void> seekSuccessResponse;

    @Captor
    ArgumentCaptor<io.vertx.kafka.client.common.TopicPartition> seekPartitionCaptor =
            ArgumentCaptor.forClass(io.vertx.kafka.client.common.TopicPartition.class);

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

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFKafkaConsumerTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFKafkaConsumerTest.class));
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
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        memcachedClientDelegateMap = Maps.newConcurrentMap();

        JsonObject moduleConfig = new JsonObject(moduleContext.getConfigMap());

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        var handler = new TLDeciderTest();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                        .withScanRecord(createScanRecord(handler))
                        .withLicensePlate(LICENSE_PLATE);
        DnpBaseDeciderProcessorV1 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV1(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE);
        DnpBaseDeciderProcessorV1 dnpBaseDeciderProcessor2 =
                new DeciderTestProcessorV1(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DEFAULT_DECIDER_NOTATION);

        handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor1);
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor2);
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        timerClientRx = mock(TimerClientRxImpl.class);
        mockStatic(TimerClientRxImpl.class);
        whenNew(TimerClientRxImpl.class).withAnyArguments().thenReturn(timerClientRx);

        transportClientRx = mock(TransportClientRxImpl.class);
        eventClientRx = mock(EventClientRxImpl.class);
        when(transportClientRx.events()).thenReturn(eventClientRx);
        mockStatic(TransportClientRxImpl.class);
        whenNew(TransportClientRxImpl.class).withAnyArguments().thenReturn(transportClientRx);

        vaultClient = mock(VaultClient.class);
        mockStatic(SMClientRxFactory.class);
        when(SMClientRxFactory.getInstance(any(), any(), any())).thenReturn(Maybe.just(vaultClient));
        when(vaultClient.initialize()).thenReturn(Completable.complete());

        worldviewClientRxImpl = mock(WorldviewClientRxImpl.class);

        walRxClientBuilder = mock(WorldviewClientRxImpl.WALRxClientBuilder.class);
        when(walRxClientBuilder.withTLDB(any(TLDBClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withMemcached(any(MemcachedClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withS3(any(S3ClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withElasticsearch(any(ElasticsearchClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.build()).thenReturn(worldviewClientRxImpl);

        mockStatic(WorldviewClientRxImpl.class);
        when(WorldviewClientRxImpl.builder(any(ModuleContext.class))).thenReturn(walRxClientBuilder);

        prefixLookupManager = mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyBoolean())).thenReturn(
                Single.just(Pair.of("ownerId", PREFIX)));
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));

        mockStatic(MPFKafkaProducer.class);
        MPFKafkaProducer kafProducer = mock(MPFKafkaProducer.class);
        Mockito.when(MPFKafkaProducer.getInstance()).thenReturn(kafProducer);
        Mockito.when(kafProducer.createKafkaProducer(anyString())).thenReturn(Completable.complete());
        PowerMockito.doNothing().when(MPFKafkaProducer.class, "init", any(Vertx.class), any(ModuleContext.class),
                any(MPFKafkaConfig.class));


        mockStatic(MPFController.class);
        controller = mock(MPFController.class);
        Mockito.when(MPFController.getInstance()).thenReturn(controller);
        PowerMockito.doNothing().when(MPFController.class, "init", any(Vertx.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(TLMessageHandlerRegistry.class), any(MPFKafkaConfig.class),
                any(MPFS3Client.class));

        kafkaConsumer = mock(KafkaConsumer.class);

        kafkaConsumerDelegate = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumerDelegate.commit(anyMap())).thenReturn(Future.succeededFuture());

        when(kafkaConsumer.getDelegate()).thenReturn(kafkaConsumerDelegate);
        vertxKafkaConsumer = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumer.rxSubscribe(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxUnsubscribe()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxCommit()).thenReturn(Completable.complete());
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(kafkaConsumer.getDelegate()).thenReturn(vertxKafkaConsumer);
        when(vertxKafkaConsumer.commit(anyMap())).thenReturn(Future.succeededFuture());

        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.create(any(Vertx.class), anyMap())).thenReturn(kafkaConsumer);

        assignmentSuccessResult = new HashSet<>();
        assignmentSuccessResult.add(new io.vertx.kafka.client.common.TopicPartition(TOPIC,0));
        assignmentSuccessResult.add(new io.vertx.kafka.client.common.TopicPartition(TOPIC, 1));
        assignmentSuccessResponse = new SucceededFuture(assignmentSuccessResult);

        committedSuccessResult = new OffsetAndMetadata(COMMITTED_OFFSET,"");
        committedSuccessResponse = new SucceededFuture<>(committedSuccessResult);

        seekSuccessResponse = new SucceededFuture<>(null);

        contextReqs = new MPFContextReqsCarrier(mock(VaultKeyLoader.class), prefixLookupManager,
                mock(PolicyVerifier.class), ContextPoolHelper::getGraalContextPoolForHandler);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFKafkaConfig consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        mpfKafkaConsumer = new MPFKafkaConsumer(vertx, moduleContext, handlerRegistry, consumerConfig,
                contextReqs, mpfs3Client);
        spiedMpfKafkaConsumer = spy(mpfKafkaConsumer);
    }

    @Test
    public void startPollTrueSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }

        spiedMpfKafkaConsumer.stopPoll();

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void startPollFalseSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);

        spiedMpfKafkaConsumer.stopPoll();

        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void stopPollSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .test()
                .assertResult()
                .awaitCount(1);
        ;
        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
    }

    @Test
    public void kafkaTransactionFailureTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Single.just(true));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }

        spiedMpfKafkaConsumer.stopPoll();

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class));
        verify(kafkaConsumer.getDelegate()).commit(anyMap());
    }

    @Test
    public void isMessageConsumptionPausedNoProcessingTest() {
        Set<io.vertx.kafka.client.common.TopicPartition> noPausedPartitionResult = new HashSet<>();
        Set<io.vertx.kafka.client.common.TopicPartition> somePausedPartitionResult = new HashSet<>();
        somePausedPartitionResult.add(new io.vertx.kafka.client.common.TopicPartition());

        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);

        spiedMpfKafkaConsumer.init().test().assertResult().awaitCount(1);

        when(kafkaConsumer.rxPaused())
                .thenReturn(Single.just(noPausedPartitionResult))
                .thenReturn(Single.just(somePausedPartitionResult));

        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(true);
    }

    @Test
    public void isMessageConsumptionPausedWithProcessingTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        Set<io.vertx.kafka.client.common.TopicPartition> noPausedPartitionResult = new HashSet<>();
        Set<io.vertx.kafka.client.common.TopicPartition> somePausedPartitionResult = new HashSet<>();
        somePausedPartitionResult.add(new io.vertx.kafka.client.common.TopicPartition());
        when(kafkaConsumer.rxPaused())
                .thenReturn(Single.just(noPausedPartitionResult))
                .thenReturn(Single.just(somePausedPartitionResult));

        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(Completable.fromAction(() -> {
                    spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
                    spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
                }))
                .test()
                .assertResult()
                .awaitCount(1);

        spiedMpfKafkaConsumer.stopPoll().test().assertResult().awaitCount(1);
    }

    @Test
    public void resumeKafkaConsumerWhileProcessingTest() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Single.just(false));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        spiedMpfKafkaConsumer.pauseMessageConsumption()
                .andThen(spiedMpfKafkaConsumer.resumeMessageConsumption())
                .test()
                .assertResult()
                .awaitCount(1);

        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }

        spiedMpfKafkaConsumer.stopPoll();

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(2)).pause();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class));
    }

    @Test
    public void setKafkaOffsetsSuccessTest() throws InterruptedException {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler handler = seekCallbackCaptor.getValue();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, never()).resume();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentException() throws InterruptedException {
        when(kafkaConsumer.assignment(any()))
                .thenThrow(new RuntimeException(KAFKA_ERROR_THROWN));
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentNull() throws InterruptedException {
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(new FailedFuture("Failed assignment"));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentFailed() throws InterruptedException {
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(new SucceededFuture<>(null));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedExceptionSeekSuccess() throws InterruptedException {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer).committed(any(), any());
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        seekCallbackCaptor.getAllValues().forEach(handler -> handler.handle(seekSuccessResponse));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedAllNullSeekException() throws InterruptedException {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer)
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new SucceededFuture(null));
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        committedHandler.handle(new SucceededFuture(null));
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedAllFailedSeekFailed() throws InterruptedException {
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new FailedFuture<>("Committed failed"));
        verify(kafkaConsumer, never()).resume();
        committedHandler.handle(new FailedFuture<>("Committed failed"));
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        Handler<AsyncResult<Void>> seekHandler = seekCallbackCaptor.getValue();
        seekHandler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        seekHandler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedPartialNull() throws InterruptedException {
        resumeKafkaConsumer();
        callAssignmentSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new SucceededFuture(null));
        verify(kafkaConsumer, never()).resume();
        committedHandler.handle(committedSuccessResponse);
        verify(kafkaConsumer, times(1))
                .seek(any(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        seekCallbackCaptor.getValue().handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        seekCallbackCaptor.getValue().handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekException() throws InterruptedException {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer).seek(any(), anyLong(), any());
        resumeKafkaConsumer();
        callCommittedSuccessfully();
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekFailure() throws InterruptedException {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler handler = seekCallbackCaptor.getValue();
        handler.handle(new FailedFuture("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        handler.handle(new FailedFuture("Failed seek"));
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekPartialFailure() throws InterruptedException {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler handler = seekCallbackCaptor.getValue();
        handler.handle(new FailedFuture("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    private void resumeKafkaConsumer() throws InterruptedException {
        spiedMpfKafkaConsumer.init()
                .test()
                .assertResult()
                .awaitCount(1);

        spiedMpfKafkaConsumer.pauseMessageConsumption()
                .test()
                .assertResult()
                .awaitCount(1);

        spiedMpfKafkaConsumer.resumeMessageConsumption()
                .test()
                .assertResult()
                .awaitCount(1);
    }

    private void callAssignmentSuccessfully() {
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(assignmentSuccessResponse);
    }

    private void callCommittedSuccessfully() {
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        committedCallbackCaptor.getAllValues().forEach(handler -> handler.handle(committedSuccessResponse));
    }


    @Test
    public void testOffsetMapCalculation() throws Exception {
        KafkaConsumerRecord kafkaConsumerRecord = new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1", 1, 10, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord1 = new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1", 1, 1, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord2 = new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1", 1, 6, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord3 = new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1", 2, 3, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord4 = new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1", 2, 4, "key", "val")));
        Map<io.vertx.kafka.client.common.TopicPartition, OffsetAndMetadata> res =
                Whitebox.invokeMethod(mpfKafkaConsumer, "sortedOffsetMap",
                        List.of(kafkaConsumerRecord, kafkaConsumerRecord1, kafkaConsumerRecord2, kafkaConsumerRecord3,
                                kafkaConsumerRecord4));
        assertEquals(2, res.size());
        assertTrue(res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 1)).getOffset() == 11);
        assertTrue(res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 2)).getOffset() == 5);
    }

    @Test
    public void testConsumerRecreateOnCommitFailedException() throws InterruptedException {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Single.just(true));

        when(kafkaConsumer.getDelegate().commit(anyMap()))
                .thenThrow(new CommitFailedException())
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer.getDelegate(), times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxUnsubscribe();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);

        spiedMpfKafkaConsumer.stopPoll();
    }

    @Test
    public void testConsumerRecreateOnCommitFailedFuture() throws InterruptedException {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Single.just(true));

        when(kafkaConsumer.getDelegate().commit(anyMap()))
                .thenReturn(Future.failedFuture(new CommitFailedException()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer.getDelegate(), times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxUnsubscribe();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);

        spiedMpfKafkaConsumer.stopPoll();
    }

    private KafkaConsumerRecords getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternal(contextLogger)));
        List<ConsumerRecord> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords consumerRecords = new ConsumerRecords(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords records = new KafkaConsumerRecordsImpl(consumerRecords);
        KafkaConsumerRecords kafkaConsumerRecords = new KafkaConsumerRecords(records);
        return kafkaConsumerRecords;
    }

    private KafkaConsumerRecords getMockLargeKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternalLargePayload(contextLogger)));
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

    private KafkaConsumerRecord getMockLargeKafkaConsumerRecord() {
        return getMockLargeKafkaConsumerRecords().recordAt(0);
    }
}

