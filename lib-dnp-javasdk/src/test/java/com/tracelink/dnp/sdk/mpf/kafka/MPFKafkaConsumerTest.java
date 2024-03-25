/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev3.ApplicationManagerFetchAppMessageInfoResponseV3;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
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
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.record.TimestampType;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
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
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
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
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFKafkaConsumer.class, WorldviewClientRxImpl.class, ClassLoader.class, TimerClientRxImpl.class,
        TransportClientRxImpl.class, KafkaConsumer.class, SMClientRxFactory.class, JsonSchemaManager.class,
        MPFController.class, MPFKafkaProducer.class, TLAuthzTokenFactory.class, LivenessManager.class,
        TLLauncher.class, RedisClientHolder.class, Instant.class, MessageUtils.class})
public class MPFKafkaConsumerTest extends MPFTestBaseHelper {

    @Rule
    public TestName name = new TestName();

    private static final String PREFIX = "prefix";
    public static final int TIME_TO_SLEEP = 5000;

    private static ContextLogger contextLogger;

    private static KafkaConsumer<String, String> kafkaConsumer;
    private static io.vertx.kafka.client.consumer.KafkaConsumer<String, String> kafkaConsumerDelegate;
    private TLMessagePipelineManager spiedPipelineManager;
    private TLMessagePipeline messagePipeline;
    private MPFSqsClient mpfSqsClient;
    private static MPFKafkaConsumer mpfKafkaConsumer;
    private static MPFKafkaConsumer spiedMpfKafkaConsumer;
    private static MPFController controller;
    private LivenessManager livenessManager;
    private LivenessStatus livenessStatus;
    private static TestScheduler testScheduler;
    private static Vertx vertx;
    private static volatile AtomicInteger numHealthCheckFailures;
    private AtomicReference<Handler<Long>> healthCheckHandler;
    private Clock clock;
    private static final long POLLING_INTERVAL_SEC = MAX_MESSAGE_PROCESSING_TIME_IN_MINS * 30;
    private static final long HEALTH_CHECK_TIMER_ID = 1L;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>>>> assignmentCallbackCaptor =
            ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>> assignmentSuccessResponse;
    private static Set<io.vertx.kafka.client.common.TopicPartition> assignmentSuccessResult;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<OffsetAndMetadata>>> committedCallbackCaptor =
            ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<OffsetAndMetadata> committedSuccessResponse;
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

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFKafkaConsumerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        numHealthCheckFailures = new AtomicInteger(0);
        System.setProperty("local", "false");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFKafkaConsumerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
        OffsetTracker offsetTracker = Mockito.mock(OffsetTracker.class);
        doNothing().when(offsetTracker).updateRecordWithMessageId(any(), any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any(), anyBoolean());
        doAnswer(i -> Single.just(i.getArgument(1))).when(offsetTracker).setHandlers(any(), anyMap());
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV3.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        ModuleContext.ModuleContextBuilder builder = ModuleContext.builder(config).withModuleClassLoader(classLoader);

        ModuleContext moduleContext = MPFTestBaseHelper.moduleContext;
        // Special case
        if (name.getMethodName().contains("MaxWaitCycles")) {
            builder = builder.withKernelConfiguration(new KernelConfigurationSettingsTypeDefinition()
                    .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition()
                            .withMaxWaitCycles(6)));
            moduleContext = builder.build();
        }

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        TLMessageHandlerRegistry handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());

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

        PrefixLookupManager prefixLookupManager = mock(PrefixLookupManager.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any())).thenReturn(
                Single.just(Pair.of("ownerId", PREFIX)));
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));

        mockStatic(MPFKafkaProducer.class);
        MPFKafkaProducer kafProducer = mock(MPFKafkaProducer.class);
        Mockito.when(MPFKafkaProducer.getInstance()).thenReturn(kafProducer);
        Mockito.when(kafProducer.createKafkaProducer(anyString())).thenReturn(Completable.complete());
        PowerMockito.doNothing().when(MPFKafkaProducer.class, "init", any(Vertx.class), any(ModuleContext.class));

        mockStatic(MPFController.class);
        controller = mock(MPFController.class);

        KafkaConsumer mockKafkaConsumer = mock(KafkaConsumer.class);
        kafkaConsumer = mockKafkaConsumer;

        kafkaConsumerDelegate = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumerDelegate.commit(anyMap())).thenReturn(Future.succeededFuture());

        when(kafkaConsumer.getDelegate()).thenReturn(kafkaConsumerDelegate);
        when(kafkaConsumer.rxSubscribe(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxClose()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxCommit()).thenReturn(Completable.complete());
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(kafkaConsumerDelegate.commit(anyMap())).thenReturn(Future.succeededFuture());

        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.create(any(Vertx.class), anyMap())).thenReturn(mockKafkaConsumer);

        livenessManager = mock(LivenessManager.class);
        mockStatic(LivenessManager.class);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);
        livenessStatus = mock(LivenessStatus.class);
        when(livenessStatus.getIsAlive()).thenReturn(true);
        when(livenessManager.getLivenessStatus()).thenReturn(livenessStatus);

        mockStatic(TLLauncher.class);
        when(TLLauncher.isShutdownInProgress()).thenReturn(false);

        assignmentSuccessResult = new HashSet<>();
        assignmentSuccessResult.add(new io.vertx.kafka.client.common.TopicPartition(TOPIC,0));
        assignmentSuccessResult.add(new io.vertx.kafka.client.common.TopicPartition(TOPIC, 1));
        assignmentSuccessResponse = new SucceededFuture<>(assignmentSuccessResult);

        OffsetAndMetadata committedSuccessResult = new OffsetAndMetadata(COMMITTED_OFFSET, "");
        committedSuccessResponse = new SucceededFuture<>(committedSuccessResult);

        seekSuccessResponse = new SucceededFuture<>(null);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFKafkaConfig consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        vertx = mock(Vertx.class);
        spiedPipelineManager = spy(new TLMessagePipelineManager(moduleContext, vertx, handlerRegistry));
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);
        when(spiedPipelineManager.isPausedForSqsProcessing()).thenReturn(false);
        messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getPipelineManager()).thenReturn(spiedPipelineManager);

        mpfKafkaConsumer = new MPFKafkaConsumer(messagePipeline, consumerConfig, controller);
        spiedMpfKafkaConsumer = spy(mpfKafkaConsumer);

        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.sendMessageBatchToSqs(any(), anyBoolean())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(any())).thenReturn(Completable.complete());
        when(spiedPipelineManager.getMpfSqsClient()).thenReturn(mpfSqsClient);

        mockStatic(RedisClientHolder.class);
        redisClient = PowerMockito.mock(RedisClient.class);
        when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just("[mockedMessageServiceFQN]"));

        healthCheckHandler = new AtomicReference<>();
        doAnswer(invocation -> {
            healthCheckHandler.compareAndSet(null, invocation.getArgument(1));
            return HEALTH_CHECK_TIMER_ID;
        }).when(vertx).setPeriodic(anyLong(), any());
        doAnswer(invocation -> {
            Handler<Long> handler = invocation.getArgument(1);
            handler.handle(0L);
            return 0L;
        }).when(vertx).setTimer(anyLong(), any());
        doReturn(true).when(vertx).cancelTimer(anyLong());
        clock = Clock.fixed(Instant.ofEpochMilli(0), ZoneId.systemDefault());
        mockStatic(Instant.class);
        when(Instant.now()).thenAnswer(inv -> clock.instant());
    }

    @Test
    public void startPollTrueSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void startPollFalseSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);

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

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void stopPollCloseWhileProcessingTest_liveness() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(livenessStatus.getIsAlive()).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Single.just(true).delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .test()
                .assertResult()
                .awaitCount(1);

        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
    }

    @Test
    public void stopPollCloseWhileProcessingTest_shuttingDown() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(TLLauncher.isShutdownInProgress()).thenReturn(true);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Single.just(true).delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .test()
                .assertResult()
                .awaitCount(1);

        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
    }

    @Test
    public void stopPollCloseAfterProcessingTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Single.fromCallable(() -> {
                    testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
                    return true;
                }));
        when(kafkaConsumerDelegate.commit(anyMap())).thenAnswer(invocation -> {
            verify(kafkaConsumer, times(1)).rxClose();
            return Future.succeededFuture();
        });

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .doOnComplete(() -> {
                    assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
                    verify(kafkaConsumer, never()).rxClose();
                    verify(kafkaConsumer, atLeastOnce()).toObservable();
                    verify(kafkaConsumer, times(1)).pause();
                    verify(kafkaConsumer, never()).resume();
                    verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
                    verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
                })
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void kafkaTransactionFailureTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumerDelegate).commit(anyMap());
    }

    @Test
    public void isMessageConsumptionPausedNoProcessingTest() {
        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Single.just(true).delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));


        spiedMpfKafkaConsumer.init().test().assertResult().awaitCount(1);

        when(kafkaConsumer.demand())
                .thenReturn(Long.MAX_VALUE)
                .thenReturn(0L);

        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(true);
    }

    @Test
    public void isMessageConsumptionPausedWithProcessingTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Single.just(true).delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));
        when(kafkaConsumer.demand())
                .thenReturn(Long.MAX_VALUE)
                .thenReturn(0L);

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

    @Ignore // TODO TL-6297 - Fix flaky unit test
    @Test
    public void resumeKafkaConsumerWhileProcessingTest() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(false));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        spiedMpfKafkaConsumer.pauseMessageConsumption()
                .andThen(spiedMpfKafkaConsumer.resumeMessageConsumption())
                .doOnComplete(() -> {
                    verify(kafkaConsumer, atLeastOnce()).toObservable();
                    verify(kafkaConsumer, times(2)).pause();
                    verify(kafkaConsumer, times(1)).resume();
                    verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
                    verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
                })
                .test()
                .assertResult()
                .awaitCount(1);
    }

    @Test
    public void setKafkaOffsetsSuccessTest() {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler<AsyncResult<Void>> handler = seekCallbackCaptor.getValue();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, never()).resume();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentException() {
        when(kafkaConsumer.assignment(any()))
                .thenThrow(new RuntimeException(KAFKA_ERROR_THROWN));
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentNull() {
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(new FailedFuture<>("Failed assignment"));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentFailed() {
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(new SucceededFuture<>(null));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedExceptionSeekSuccess() {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer).committed(any(), any());
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        seekCallbackCaptor.getAllValues().forEach(handler -> handler.handle(seekSuccessResponse));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedAllNullSeekException() {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer)
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler<AsyncResult<OffsetAndMetadata>> committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new SucceededFuture<>(null));
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        committedHandler.handle(new SucceededFuture<>(null));
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedAllFailedSeekFailed() {
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler<AsyncResult<OffsetAndMetadata>> committedHandler = committedCallbackCaptor.getValue();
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
    public void setKafkaOffsetsFailureTest_committedPartialNull() {
        resumeKafkaConsumer();
        callAssignmentSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler<AsyncResult<OffsetAndMetadata>> committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new SucceededFuture<>(null));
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
    public void setKafkaOffsetsFailureTest_seekException() {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer).seek(any(), anyLong(), any());
        resumeKafkaConsumer();
        callCommittedSuccessfully();
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekFailure() {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler<AsyncResult<Void>> handler = seekCallbackCaptor.getValue();
        handler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        handler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekPartialFailure() {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler<AsyncResult<Void>> handler = seekCallbackCaptor.getValue();
        handler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    private void resumeKafkaConsumer() {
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
        KafkaConsumerRecord<String, String> kafkaConsumerRecord = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 1, 10, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord1 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 1, 1, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord2 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 1, 6, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord3 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 2, 3, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord4 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 2, 4, "key", "val")));
        Map<io.vertx.kafka.client.common.TopicPartition, OffsetAndMetadata> res =
                Whitebox.invokeMethod(mpfKafkaConsumer, "sortedOffsetMap",
                        List.of(kafkaConsumerRecord, kafkaConsumerRecord1, kafkaConsumerRecord2, kafkaConsumerRecord3,
                                kafkaConsumerRecord4));
        assertEquals(2, res.size());
        assertEquals(11, res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 1)).getOffset());
        assertEquals(5, res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 2)).getOffset());
    }

    @Test
    public void testVertxPollingClosedOnConsumerRecreation() {
        List<Long> expectedTimerIds = List.of(90L, 91L);
        when(vertx.setPeriodic(anyLong(), any()))
                .thenReturn(expectedTimerIds.get(0))
                .thenReturn(expectedTimerIds.get(1));
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenThrow(new CommitFailedException())
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertNoErrors();
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(2)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        verify(vertx, times(2)).setPeriodic(anyLong(), any());
        verify(vertx).cancelTimer(expectedTimerIds.get(0));
        verify(vertx).cancelTimer(expectedTimerIds.get(1));
    }

    @Test
    public void testConsumerRecreateOnCommitFailedException() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenThrow(new CommitFailedException())
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
    }

    @Test
    public void testConsumerRecreateOnCommitFailedFuture() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenReturn(Future.failedFuture(new CommitFailedException()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
    }

    @Test
    public void testConsumerRecreateOnTimeoutException() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(kafkaConsumer.resume())
                .thenThrow(new TimeoutException())
                .thenReturn(kafkaConsumer);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
    }

    @Test
    public void testConsumerCreationFailureRecovery() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress())
                .thenReturn(Single.error(new KeyNotFoundException("bootstrapserveraddress")))
                .thenReturn(Single.just("localhost"));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        mockHealthCheckPolls(1);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(0)).rxClose();
    }

    @Test
    public void testConsumerRecreateFailureRecovery() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(kafkaConsumer.resume())
                .thenThrow(new TimeoutException())
                .thenReturn(kafkaConsumer);

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress())
                .thenReturn(Single.just("localhost"))
                .thenReturn(Single.error(new KeyNotFoundException("bootstrapserveraddress")))
                .thenReturn(Single.just("localhost"));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(2);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(1);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(3)).startPoll(true);
    }

    @Test
    public void testConsumerHealthCheckSetLivenessFalse() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        when(kafkaConsumer.resume())
                .thenThrow(new TimeoutException())
                .thenReturn(kafkaConsumer);

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress())
                .thenReturn(Single.just("localhost"))
                .thenReturn(Single.error(new KeyNotFoundException("bootstrapserveraddress")));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(2);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(6);
        assertAndIncrementHealthCheckFailureCounter(6);
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(7)).startPoll(true);
        verify(livenessManager, times(1))
                .setAliveStatusFalse(contains("Message consumer has failed health check"));
        // verify that if there is a poll, such as from another consumer, after liveness is set to false,
        // it doesn't execute the poll again.
        when(livenessStatus.getIsAlive()).thenReturn(false);
        mockHealthCheckPolls(1);
        assertAndIncrementHealthCheckFailureCounter(0);
    }

    @Test
    public void testConsumerHealthCheckSuccess() {
        when(kafkaConsumer.toObservable()).thenReturn(Observable.never());
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        clock = Clock.offset(clock, Duration.ofSeconds(POLLING_INTERVAL_SEC * 3));
        testScheduler.advanceTimeBy(TIME_TO_SLEEP * 5, TimeUnit.MILLISECONDS);
        healthCheckHandler.get().handle(0L);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        clock = Clock.offset(clock, Duration.ofSeconds(POLLING_INTERVAL_SEC * 3));
        testScheduler.advanceTimeBy(TIME_TO_SLEEP * 5, TimeUnit.MILLISECONDS);
        healthCheckHandler.get().handle(0L);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(0);
        verify(kafkaConsumer, times(0)).rxClose();
        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertResult();
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void testNoRestartUntilStartupComplete() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));
        when(spiedPipelineManager.isPausedForStartup())
                .thenReturn(true, true, true, true, false);
        when(spiedPipelineManager.isPausedForSqsProcessing())
                .thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        mockHealthCheckPolls(4);
        verify(spiedMpfKafkaConsumer, times(0)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(0);
        mockHealthCheckPolls(1);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(kafkaConsumer, times(0)).rxClose();
        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertResult();
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void testNoRestartUntilSqsBackOffComplete() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Single.just(true));
        when(spiedPipelineManager.isPausedForSqsProcessing())
                .thenReturn(true, true, true, true, false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        mockHealthCheckPolls(4);
        verify(spiedMpfKafkaConsumer, times(0)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(0);
        mockHealthCheckPolls(1);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(kafkaConsumer, times(0)).rxClose();
        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertResult();
        verify(kafkaConsumer, times(1)).rxClose();
    }

    /**
     * Mock a poll of the consumer health check
     *
     * @param numPolls Number of polls to mock
     */
    private void mockHealthCheckPolls(int numPolls) {
        for(int poll = 0; poll < numPolls; poll++) {
            clock = Clock.offset(clock, Duration.ofSeconds(POLLING_INTERVAL_SEC));
            healthCheckHandler.get().handle(0L);
            testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        }
    }

    private void assertAndIncrementHealthCheckFailureCounter(int numFailures) {
        assertEquals(numHealthCheckFailures.addAndGet(numFailures), DefaultMetricRegistry.instance(moduleContext)
                .counter(MPFKafkaConsumer.class, MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT).count(), 0.0);
    }

    @Test
    public void throttleSuccessTest() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                // First iteration one is let through, one is not
                .thenReturn(false)
                .thenReturn(true)
                // Second iteration, remaining record is not let through
                .thenReturn(false)
                // Final iteration record is let through
                .thenReturn(true);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(4)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    /**
     * Ensure that the throttling respects the configured maxWaitCycles setting which is set to 6 in the above
     * beforeEach section.
     */
    @Test
    public void throttleSuccessTest_MaxWaitCycles() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable3 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable())
                .thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2, consumerRecordObservable3))
                .thenReturn(Observable.fromIterable(new ArrayList<>()));
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                // First iteration one out of three is let through, one is not
                .thenReturn(false, true, false)
                // waitCycle == 1
                // Second iteration, one out of 2 remaining records is let through
                .thenReturn(true, false)
                // waitCycle == 2
                // Iterations 3-7 remaining record is not let through
                .thenReturn(false, false, false, false, false);
                // waitCycle == 6


        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(kafkaConsumer, times(2)).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void throttleWaitCyclesExceededTest() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2))
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void throttleMessageTooBigForAllocationTest() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable)
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void throttleOptOutAllPgs() {
        when(messagePipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(new HashSet<>()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, never()).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(msgPipelineManagerRegistry, never()).getMaxConfiguredMemory();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
    }

    @Test
    public void throttleOptOutPgExists() {
        Set<String> optOuts = new HashSet<>();
        optOuts.add("PG1");
        when(messagePipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(optOuts));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecord(new PartitionGroupConfiguration().withPartitionGroupName("PG1"))));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(msgPipelineManagerRegistry, never()).getMaxConfiguredMemory();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
    }

    @Test
    public void throttleOptOutDefaultGroup() {
        Set<String> optOuts = new HashSet<>();
        optOuts.add(DEFAULT_PARTITION_GROUP);
        when(messagePipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(optOuts));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecord(new PartitionGroupConfiguration().withPartitionGroupName("PG1"))));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        // First record with PG1 will be throttled, second record without group specified will be because default group is opted out
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(msgPipelineManagerRegistry, never()).getMaxConfiguredMemory();
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void incrementConsumerPartitionCounter() {
        Counter counter = mock(Counter.class);
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(counter);
        Whitebox.setInternalState(spiedMpfKafkaConsumer, "defaultMetricRegistry", metricRegistry);
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(metricRegistry).counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, DEFAULT_PARTITION_GROUP),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(0)))));
        verify(counter).increment();
    }

    @Test
    public void incrementConsumerPartitionCounterNullPartitionGroup() {
        Counter counter = mock(Counter.class);
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(counter);
        Whitebox.setInternalState(spiedMpfKafkaConsumer, "defaultMetricRegistry", metricRegistry);
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecords(null, false).recordAt(0)));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(metricRegistry).counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, "null"),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(0)))));
        verify(counter).increment();
    }

    @Test
    public void processSqsMessageSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Single.just(false))
                .thenReturn(Single.just(true));

        spiedMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(2, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS), 1000)
                .assertValue(processedRecords -> processedRecords.stream()
                        .noneMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> S3_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))));

        verify(controller, times(2)).processConsumerRecord(any(), any());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageS3ErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Single.error(S3Exception.builder().build()))
                .thenReturn(Single.error(new MPFException("Error")));

        spiedMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(2, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> S3_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))));
        verify(controller, times(2)).processConsumerRecord(any(), any());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageThrottlingErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Single.just(true))
                .thenReturn(Single.just(true));

        spiedMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(2, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER.equals(header.key()))));
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    private KafkaConsumerRecord<String, String> createMockKafkaConsumerRecord() {
        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        consumerRecord.headers().add(RECEIVE_COUNT_HEADER, "1".getBytes(StandardCharsets.UTF_8));
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<String, String>(records).recordAt(0);
    }

    @Test
    public void processSqsMessageErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);

        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord =
                new KafkaConsumerRecords<String, String>(records).recordAt(0);

        when(spiedMpfKafkaConsumer.processRecords(anyList(), anyBoolean(), anyInt()))
                .thenReturn(Single.error(S3Exception.builder().build()));

        spiedMpfKafkaConsumer.processSqsMessages(new ArrayList<>(Arrays.asList(mockKafkaConsumerRecord)))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))));


        verify(controller, never()).processConsumerRecord(any(), any());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageTooBigForAllocationErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);
        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord =
                new KafkaConsumerRecords<String, String>(records).recordAt(0);

        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable)
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.processSqsMessages(new ArrayList<>(Arrays.asList(mockKafkaConsumerRecord)))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors();


        verify(controller, never()).processConsumerRecord(any(), any());
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(any(), anyBoolean());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageWaitCyclesErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);

        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord =
                new KafkaConsumerRecords<String, String>(records).recordAt(0);

        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2))
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Single.just(false));

        spiedMpfKafkaConsumer.processSqsMessages(new ArrayList<>(Arrays.asList(mockKafkaConsumerRecord)))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors();


        verify(controller, never()).processConsumerRecord(any(), any());
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(any(), anyBoolean());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords(PartitionGroupConfiguration pgConfig) {
        return getMockKafkaConsumerRecords(pgConfig, true);
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords(PartitionGroupConfiguration pgConfig,
                                                                             boolean setPublishedToPartitionGroup) {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2().withLicensePlate("licensePlate");
        MessageContext messageContext = new MessageContext().withHeaders(headers);
        PartitionGroupConfiguration partitionGroupConfiguration = Optional.ofNullable(pgConfig)
                .orElse(new PartitionGroupConfiguration());
        String key = Json.encode(partitionGroupConfiguration);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, 0L, key,
                Json.encode(createDeciderMessage(contextLogger, setPublishedToPartitionGroup).withContext(messageContext)
                        .withTotalMessageSize(500L)));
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
        return getMockKafkaConsumerRecords(null).recordAt(0);
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecord(PartitionGroupConfiguration pgConfig) {
        return getMockKafkaConsumerRecords(pgConfig).recordAt(0);
    }

    private Message createDeciderMessage(ContextLogger logger, boolean setPublishedToPartitionGroup) {
        Message message = createMockDeciderMessage(logger);
        if (!setPublishedToPartitionGroup) {
            message.setPublishedToPartitionGroup(null);
        }
        return message;
    }
}

